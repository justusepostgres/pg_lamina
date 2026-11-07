# pg_analytics — experimental PostgreSQL-hosted columnar engine

A Rust/pgrx extension that **converts an existing PostgreSQL heap table** into
Parquet segments and queries them with DataFusion. The source heap is dropped at
successful cutover. This is an offline conversion, not a continuously replicated
mirror. Applications switch to the analytical API after migration.

**Research prototype, not production-ready or ClickHouse-performance-equivalent.**
The initial experiment tests conversion, columnar execution, and PostgreSQL-managed
durability. It deliberately does not implement a table access method.

The DataFusion 55 ARM64 candidate is built and deployed on Oracle with CNPG.
The packed-sort/NaN-safeguard build passed independent result validation for all
43 ClickBench queries over 99,997,497 rows, plus replication, failover, and
point-in-time recovery checks. Its full three-engine timing run is complete; performance parity remains unproven.

The latest completed full comparison uses the packed-sort/NaN-safeguard build:
pg_lamina was faster than TimescaleDB on 37/40 comparable queries and faster than
ClickHouse on 4/40. The median per-query runtime ratio was 2.88 times ClickHouse's
runtime. See the [completed comparison](benchmarks/clickbench/oracle-arm64-full/persistent-packed-sort-three-engine-v1-summary.json).
Experimental native-prepass gains compare against our own diagnostic baseline
on synthetic local Parquet data; they do not establish ClickHouse parity or
end-to-end PostgreSQL gains. The native prepass is not in the published extension.

## Example

```sql
CREATE EXTENSION pg_analytics;
CREATE TABLE events_source (id bigint, tenant integer, amount bigint, region text);
INSERT INTO events_source VALUES (1, 10, 125, 'west'), (2, 10, 200, 'west');

BEGIN;
SELECT analytics.convert_table('events_source', 'events'); -- returns 2
SELECT * FROM analytics.query(
  'SELECT region, sum(amount) AS total FROM events GROUP BY region'
);
COMMIT;
```

`events_source` no longer exists after conversion; `events` is a DataFusion catalog
name, not a PostgreSQL relation. Roll back the transaction to retain the original
table and discard the conversion. `analytics.query` returns one JSONB value per
result row. Its SQL is interpreted by DataFusion and can join analytical tables.

## Conversion contract

- Superuser only for this prototype. No application-facing privilege model yet.
- Destination names: lowercase ASCII identifiers, maximum 63 bytes.
- Supports ordinary logged heap tables, including empty tables. Rejects partitions,
  inheritance, temporary/unlogged tables, and non-heap access methods.
- Supported types: `boolean`, `smallint`, `integer`, `bigint`, `double precision`,
  `text`, `varchar`, `char`, `date`, and `timestamp without time zone`.
  Timestamps retain microsecond precision. Infinite dates/timestamps and timestamp
  values outside Arrow's microsecond range are rejected transactionally.
  `char` values use PostgreSQL's text cast, removing fixed-width trailing padding.
  Other types, including `numeric`, `timestamptz`, arrays and domains, are rejected
  before cutting over. No implicit lossy numeric conversion.
- Takes an `ACCESS EXCLUSIVE` lock for the entire operation, blocking reads/writes
  until transaction end. Use a maintenance window. NOT an online migration.
- Fetches 8,192 rows per SPI session into owned Arrow arrays. Produces independent
  Parquet segments of up to 131,072 rows, using Zstd. Preserves input scan order;
  no automatic sort/cluster selection yet.
- Stores segments in `analytics.segments.data` (`bytea`, TOAST compression disabled)
  and metadata in `analytics.tables`. Both are WAL-logged PostgreSQL relations.
- Creates metadata and segments and drops the source in the same transaction.
  Failure rolls everything back. No `CASCADE`: dependent views/FKs cause failure.
- Source indexes, constraints, triggers, permissions, defaults, and relation OID
  are not transferred. Ordinary source-owned objects disappear with the source.
  Consumers must explicitly migrate their application contract.
- Requires temporary space for BOTH source and columnar data plus WAL until commit.
- Converted data is currently immutable through the public API. Direct ingest,
  updates/deletes, compaction, and analytical table lifecycle APIs are future work.

## Execution and known bottlenecks

The SQL AST identifies referenced tables, including joins and CTE bodies. The
backend loads their segment descriptors and up to 8 KiB of each file's tail in
one catalog query. A custom object store serves metadata from those owned buffers
and requests remaining Parquet byte ranges through a channel to the backend.
PostgreSQL reads only those bytea slices, using uncompressed external TOAST storage.
Projection and row-group pruning now reduce backend payload reads as well as decode
work. No full-catalog copy or 512 MiB catalog-size ceiling remains.

No PostgreSQL pointers, SPI calls, or memory contexts enter DataFusion threads.
Four executor workers process the query. The backend polls PostgreSQL interrupts
while execution runs. DDL, DML, COPY, and session mutation statements are rejected.
`analytics.partial_aggregation_probe_rows` defaults to 100000 (range 1–1000000),
and `analytics.partial_aggregation_probe_percent` defaults to 80 (range 0–100).
These experimental controls bypass ineffective partial aggregation earlier;
100 percent disables bypass. Earlier bypass can increase downstream memory use.
Local tests show improvements on selected grouping queries, but the overall
median is unchanged and full-scale validation remains pending. These controls
are in the local candidate, not the currently published ARM image.

`analytics.batch_size` defaults to 32768 (range 1024–131072), based on the checked-in
batch sweep. `analytics.parquet_filter_pushdown` defaults to `on`; switch it off
per session to compare decoder-level filtering. Both are read on the backend before
launching workers.

Version 0.2.0 adds optional ordered conversion:

```sql
ALTER EXTENSION pg_analytics UPDATE TO '0.2.0'; -- existing installations
SELECT analytics.convert_table_sorted('raw_events', 'events', ARRAY['eventtime', 'userid']);
```

The key list contains exact column names, not SQL expressions. Keys use ascending
order with nulls last; text uses PostgreSQL's bytewise `C` collation, matching the
analytical engine. Boolean, integer, date, timestamp and text keys are supported;
floating-point keys are rejected. Conversion sorts under the source table's
exclusive lock, can spill through PostgreSQL's sort machinery, then writes
immutable Parquet segments and atomically drops the source. It can take more time
and temporary disk space than unordered conversion. `work_mem` controls the
PostgreSQL sort, separately from the analytical query's configurable tracked pool (256 MiB by default).

The sort declaration travels inside each segment's Arrow schema metadata. Readers
use it to advertise per-file ordering; unsorted legacy segments remain supported.
This is an extension-maintained invariant: direct mutation of segment bytes is
not a supported way to append or change a sorted table. The 0.1.0→0.2.0 SQL
upgrade only adds the new function and does not rewrite existing data.
Use `SELECT * FROM analytics.query('EXPLAIN SELECT ...')` to inspect plans.

`analytics.storage_compression` selects the codec for new conversions: `zstd`
(default) or `lz4` (Parquet LZ4_RAW). For example, run
`SET analytics.storage_compression='lz4'` before `analytics.convert_table`.
The codec is stored in each Parquet segment; changing the setting does not
rewrite existing tables, and both codecs can be read in the same query.
For per-column overrides, set a JSON object before conversion:
`SET analytics.column_compression='{"url":"lz4"}'`. Unlisted columns use
`analytics.storage_compression`. Names are exact source column names (including
case and literal dots); values must be `zstd` or `lz4`. Invalid JSON, unknown
columns, and unsupported codecs fail conversion without dropping the source.
The default is `{}`; `RESET analytics.column_compression` clears overrides.
Both sorted and unsorted conversion support this setting, including empty tables.
With the current engine, identical sorting, and 8 MiB dictionaries, a paired
1M-row run found 4.9% lower median latency for LZ4 at 22.5% more storage;
substring queries improved 11–14%. Both tables passed all 43 correctness checks.
It remains optional: larger reads may offset faster decoding at scale.

`analytics.dictionary_limit_kb` sets the Parquet dictionary cap per column for
new conversions (default 1024, range 64–16384). Set it to 8192 before conversion
to try larger dictionaries. Existing segments retain their encoding. On one
million ClickBench rows, a paired 1 MiB/8 MiB test reduced storage by 9.8% and
improved Q21–Q23 by 31–53%, with only 1% median improvement across all queries.
The setting remains optional: conversion memory can grow across many columns,
and this test does not establish a safe default for arbitrary schemas.

`analytics.regex_reuse` defaults to `on`. When `regexp_replace` has scalar
pattern/replacement/flags and a repeated StringView input, it evaluates unique
views within the batch and restores the original row order and nulls. Reuse is
limited to 16,384 unique views and 131,072 rows; a cheap initial check and a
cardinality limit send unsuitable batches through DataFusion's original path.
Nothing is retained across batches or queries. Set the option to `off` for
paired comparisons. This is execution reuse, not a query-result cache.
Run `python3 scripts/test-regex-reuse.py` for differential kernel tests against
the production DataFusion artifacts.

`analytics.prepared_reads` defaults to `on`. The backend retains just two
PostgreSQL SPI plans: catalog lookup and segment range read. PostgreSQL handles
plan dependency invalidation; each execution reads its current snapshot. No
arguments, result tuples or worker references are retained. An interleaved
43-query test measured only about 1% median improvement, so this is a small
read-path optimization rather than evidence of parity. Set it to `off` for A/B
measurements. Integration tests cover extension recreation, relation rewrite,
DDL rollback, planning-error recovery and concurrent snapshots.

`analytics.metadata_cache` defaults to `on`. Each backend can retain up to
`analytics.metadata_cache_mb` of decoded Parquet metadata (32 MiB by default,
range 1–1024) for its last referenced catalog, plus an 8 MiB
inferred-schema cache, an accounted file-statistics cache (8 MiB by default),
and separate 8 MiB budgets for catalog identity strings and footer tails. Set
`analytics.statistics_cache_mb` (1–1024) to tune statistics retention per backend;
both budgets are separate from the query execution memory pool. Changing either budget
invalidates the retained caches, including when reducing it.
Statistics include scalar heap sizes; exceeding the budget clears old entries,
and oversized entries are not retained. All caches share catalog invalidation. Every query rereads the visible catalog and compares
segment tuple identities, relation file identities, logical identities and lengths.
Unchanged identities reuse retained footer tails; otherwise the current snapshot's
footers are reloaded. Any identity difference replaces the cache. Footer tails
that exceed their budget are not retained; range reads supply them on decoded
metadata cache misses. Large footer catalogs therefore still reuse metadata and
plans. Catalogs whose identity strings alone exceed 8 MiB use a query-local cache.
Table providers, query results, and runtime threads are not
retained. Disable the setting for paired measurements.

`analytics.row_group_rows` controls row-group size for new conversions (1024–131072,
default 131072); it does not rewrite existing segments. Smaller groups increase
metadata and may reduce compression efficiency. `analytics.row_group_scan` defaults
to `off`. When enabled, filtered scans use individual row-group ranges where the
existing bounded metadata cache has a valid footer. Missing metadata falls back to
ordinary scans. Scans whose optimized parents rely on an input ordering also
retain native scanning, because splitting cannot currently preserve the necessary
file-ordering proof. Combined with `analytics.condition_cache`, this permits finer-grained
negative-filter skipping. Both settings are experimental; warm selective-query gains
must be weighed against uncached scans and metadata overhead.

`analytics.condition_cache` is experimental and defaults to `off`. When enabled,
it retains up to 8 MiB of accounted keys for file ranges that completed a static
Parquet filter scan without emitting rows. It stores no matching rows or query
results. Every descendant scan task must finish successfully; cancellation,
errors, dynamic filters, unknown expressions, custom access plans and source
limits prevent learning or reuse. Entries share catalog/snapshot invalidation
with the metadata caches. `profile_query` reports hits, entries and accounted
bytes under `condition_cache`. This initially operates at file-range granularity,
not ClickHouse's smaller mark granularity.

`analytics.plan_cache` defaults to `on`. Each backend retains at most one
serialized optimized logical plan, with SQL/configuration key and plan payload
limited to 1 MiB combined, plus fixed entry overhead. Catalog generation changes
invalidate it alongside metadata; execution settings are part of its key.
Decoded table references are replaced with current providers, and physical
planning, execution memory pools, and query results remain query-local.
Stable/volatile functions (including nested expressions), unsupported plan
shapes, serialization failures, and oversized entries use normal planning.
Disabling `analytics.metadata_cache` also prevents cross-query plan retention.
Set `analytics.plan_cache=off` for comparisons. `analytics.profile_query` reports
`plan_cache_hit` and `plan_cache_bytes`. Integration tests cover data/schema
replacement, rollback, settings, oversized plans, fresh clock/random values,
and cache hits across concurrent commits and repeatable-read snapshots.
On the sorted 1M-row local ClickBench table, a paired same-binary run measured
6.3% lower median latency with caching, including Q30 falling from 17.95 to
7.56 ms. These are repeated-query results, not evidence of full-scale parity.

`analytics.late_materialization` defaults to `off`. This experimental path
finds physical row references before fetching complete rows for eligible
single-table ordered queries with LIMIT 1–10. Both passes share the statement's
catalog and object store. Unsupported shapes use normal execution. Profiles
report `late_materialization` and `late_retained_bytes`; retained fetch buffers
use the query memory pool, which is not a total RSS bound. Local integration
tests pass, but the current sorted PostgreSQL benchmark regresses with this
setting enabled, despite gains on a different exported-file layout. Keep it
off pending further validation and read-path work.
Concurrent replacement stress also checks that each two-pass statement returns
one complete version and that repeatable-read results remain fixed, with
server timestamps confirming commits overlap the read statements.

The engine uses DataFusion 55. A separate, minimal physical-plan patch enables
`analytics.packed_spill_sort`, which defaults to `off`. It packs nullable
Int32/Int64 grouping keys in either column order when sorting final aggregate
spills. Scratch space is reserved from the query memory pool; unsupported keys
or insufficient space use the ordinary sorter. The setting is captured per
query, and profiles report attempts and accepted sorts under `packed_spill_sort`.
Standalone ARM tests show gains at 20M and 100M rows; PostgreSQL integration and
full-workload performance validation are still pending. See the
[patch manifest](vendor/packed-spill-extension-manifest-v1.json).

The optional experimental `analytics.fair_spill_pool` setting changes memory
scheduling and defaults to `off`. Batch size remains 32768.

`SET analytics.memory_limit_mb = 2048` gives each subsequent analytical query
in that session a 2 GiB tracked execution budget. The default is 256 MiB; the
accepted range is 1–65536 MiB. Both memory-pool implementations use this budget.
The setting is captured on the PostgreSQL backend before workers start and does
not control conversion memory. Benchmarks must record the chosen budget and
use explicit comparison-engine budgets; increasing it is not itself an
algorithmic optimization.

`analytics.reclaim_memory` defaults to `on`. On Linux/glibc it releases unused
allocator pages after analytical query workers and query-owned data are dropped,
including error cleanup. This prevents freed arena pages from accumulating in
long-lived backends; it does not free live objects or impose an RSS limit. It is
a no-op on other platforms. After the first reclamation, subsequent calls scan
allocator arenas only when anonymous resident memory has grown by at least
64 MiB since the previous reclamation. If procfs metrics are unavailable, each
query reclaims unconditionally. This is a best-effort growth check, not a memory
limit. `analytics.profile_query` includes worker cleanup and reclamation in
`elapsed_ms`, and reports the check and any reclamation separately as
`phases_ms.allocator_reclaim`. Set it to `off` for controlled overhead comparisons.

Bounds are experimental safeguards, **not a strict process RSS limit**:

Builds with the `diagnostics` Cargo feature attach allocation-failure stacks and
the largest tracked consumers to execution-pool errors. Error variants remain
unchanged so normal spill retries still work. Stack capture changes scheduling
and adds overhead: use these builds to investigate failures, not for published
performance measurements or deployment images.

- Segment descriptors and footer buffers scale with referenced segment count.
- Configurable tracked DataFusion execution memory pool (256 MiB default); input buffers, some operators,
  PostgreSQL allocations and result serialization are outside that pool.
- Maximum 10,000 output rows. Use aggregations or explicit LIMIT. Results are
  collected before JSONB delivery; not a streaming Arrow API.
- Runtime/catalog creation and footer loading occur on every call. Footer buffers
  are shared across readers. Bounded backend-local metadata/statistics caches
  survive queries and are invalidated when the catalog snapshot changes.
  JSON output adds overhead and does not preserve every SQL type distinction.
- Analytical SQL semantics, collation and NULL behavior follow DataFusion, not a
  promise of full PostgreSQL compatibility.

## Build and run locally

Pinned engine versions: pgrx 0.16.1, DataFusion core 55.0.0 (55.2.0 component
crates), Arrow/Parquet 59.3.2. `Cargo.lock` pins the full dependency graph.
`rust-toolchain.toml` selects Rust 1.99.1. Target: PostgreSQL 17, ARM64. The pgrx CLI is not needed: SQL wrappers are registered by the
checked-in extension installation script.

```sh
export PGRX_PG_CONFIG_PATH=/opt/homebrew/opt/postgresql@17/bin/pg_config
export LIBCLANG_PATH=/Library/Developer/CommandLineTools/usr/lib
cargo build --release --locked -j 4
bash scripts/install-local.sh
bash scripts/dev-cluster.sh start
bash scripts/test.sh
bash scripts/recovery-test.sh
python3 scripts/benchmark.py --rows 1000000 --repeats 5
bash scripts/dev-cluster.sh stop
```

Installation writes three extension files to the chosen PostgreSQL installation.
Set `PG_BIN` and `PGRX_PG_CONFIG_PATH` for other installations. The scripts use a
workspace-owned cluster in `.local/pgdata`, a private Unix socket, port 55437, data
checksums, and no TCP listener. They do not start a system service. Tests recreate
only their dedicated `pg_analytics_test`, `pg_analytics_restore`, and
`pg_analytics_bench` databases. Recovery tests stop/restart this cluster and create
a temporary physical replica; do not point these scripts at a production cluster.

The original Colima VM failed to start on the development machine; native tests
do not establish Linux/container compatibility.

`analytics.profile_query(sql)` returns rows plus `read_bytes`, `read_requests`, and
`elapsed_ms`. Bytes include the eagerly fetched footer tails and requested payload
ranges, not PostgreSQL page-level physical I/O. Requests count only individual
payload reads after the batched catalog query. Profiling includes execution but
does not include final JSONB conversion in its elapsed time.
`phases_ms` separates catalog loading, executor setup, logical planning, physical
planning, execution and serialization. Runtime teardown is outside these timers.

## Validation and benchmarks

`tests/integration.sql` exercises values, NULLs, Unicode, bigint precision, joins,
batch/segment boundaries, rollback, dependency failures, unsupported types,
permissions, query restrictions, output limits, and cancellation.

`scripts/recovery-test.sh` checks immediate-stop crash recovery, logical
dump/restore, physical streaming replication, and replica promotion. Storage
tables are registered with `pg_extension_config_dump` so logical dumps include
their contents. Extension binaries must be installed on restored/replica servers.

`scripts/benchmark.py` creates a deterministic dataset, keeps a heap copy only as
a benchmark baseline, converts a second copy, validates query results, and records
server execution times, conversion wall time, emitted WAL, Parquet bytes and total
storage relation sizes. Timings include extension loading/serialization work.
One warm-up is followed by alternating execution order and repeated samples.
Raw reports are in `benchmarks/`. They are local smoke benchmarks, not ClickBench,
cold-cache, out-of-memory-scale, concurrency, or ClickHouse comparisons.
See [measured results and recovery validation](benchmarks/README.md).
To isolate source hint-bit WAL effects, the benchmark also accepts
`--freeze-source --conversion-only`; source freezing is outside its timed window.
`scripts/compare.py` additionally compares identical data with TimescaleDB 2.31.0
columnstore and native ClickHouse MergeTree. `--reuse` retains the loaded data;
`--label` preserves separate reports. `--include-planning` adds PostgreSQL planning
time to execution time; without it, EXPLAIN execution time is used, while DataFusion
planning remains inside the extension call. The reports state layouts and limits.

### Local competitor setup used for the direct comparison

TimescaleDB 2.31.0 was compiled against the same PostgreSQL 17 installation, with
the TSL columnstore included. The downloaded source SHA256 is
`7a0135283240abb64c87713e3280d70461954028d6426374b7e4e59f7dca6a56`.

```sh
curl -fL https://github.com/timescale/timescaledb/archive/refs/tags/2.31.0.tar.gz \
  -o .local/vendor/timescaledb-2.31.0.tar.gz
tar -xzf .local/vendor/timescaledb-2.31.0.tar.gz -C .local/vendor
cmake -S .local/vendor/timescaledb-2.31.0 -B .local/vendor/timescaledb-build \
  -DCMAKE_BUILD_TYPE=Release -DPG_CONFIG="$PGRX_PG_CONFIG_PATH" \
  -DREGRESS_CHECKS=OFF -DTAP_CHECKS=OFF -DWARNINGS_AS_ERRORS=OFF
cmake --build .local/vendor/timescaledb-build -j 4
cmake --install .local/vendor/timescaledb-build
```

The workspace test cluster preloads `timescaledb`; no system PostgreSQL service
was started. ClickHouse's official native ARM64 binary is in
`.local/bin/clickhouse`, version 26.11.1.1001, SHA256
`bd47ec68b24d401544a871f11cb7f6a29510d527dca6abd5a5ed526d49f4bfd5`.
It was fetched from `https://builds.clickhouse.com/master/macos-aarch64/clickhouse`.
That URL is mutable: a later download is not automatically the same benchmark
competitor. Reports record its version and checksum. A stable Linux release and
long-running server comparison are still required before claiming parity.

```sh
python3 scripts/compare.py --label my-comparison --include-planning
python3 scripts/sweep-batches.py
python3 scripts/sweep-batches.py --pushdown
```

Comparison setup recreates only the dedicated benchmark's Timescale table and
workspace-local ClickHouse table. It exports the common PostgreSQL dataset as TSV.
`--reuse` skips those setup steps. It assumes `benchmark.py` has already populated
`pg_analytics_bench` and that both extension libraries are installed.

## CNPG direction

WAL-logged PostgreSQL storage is intended to fit physical replication and CNPG's
backup/failover model without an external segment publication protocol.
The ARM64 candidate now runs under CNPG 1.30.1 on Oracle Kubernetes. Existing-table
conversion, replica data/segment hashes, controlled switchover, post-promotion
conversion and automatic failover after primary-pod deletion passed. A Barman
base backup and a separate-cluster point-in-time restore also passed: committed
and rolled-back conversions, exclusion of later transactions, Unicode/null
results, and exact segment hashes were checked. The private
current image is `ghcr.io/justusepostgres/pg_lamina:17.11-packed-sort-5353ddc2`;
[the deployment manifest](infra/cnpg/cluster.yaml) pins its immutable digest.
[CNPG evidence](benchmarks/cnpg/summary-v8.json) records checks and limitations,
including automatic failover, fresh conversion after promotion, and named-point
recovery of this image. Restored engine results and segment hashes match their
references; PostgreSQL timeline history confirms the named recovery target.
The 0.1.0-to-0.2.0 SQL catalog upgrade also passed rollback, segment preservation,
replica and post-switchover checks using the current binary on both versions.
A controlled binary image rollout from the column-codecs build to the partial-aggregation build also passed old-data queries and exact segment hashes on both instances. Subsequent rollout checks cover the current packed-sort image.
This is not full production certification. Still needed:

1. AMD64 image builds and validation; the published image is ARM64 only.
2. Broader CNPG recovery testing at scale with production backup storage.
3. Broader historical-format compatibility and an on-disk format migration policy.
4. Admission/resource controls for analytical CPU and memory use.

## Next architectural experiments

1. Reduce measured remaining execution/planning overhead against ClickHouse and
   TimescaleDB, including stable connection workloads and larger-than-RAM datasets.
2. Evaluate persistent metadata/segment caching versus direct PG-buffer-backed storage;
   quantify WAL/TOAST overhead before committing to the format.
3. Add a direct ingestion API, sort keys, statistics and compaction.
4. Expand type coverage with explicit mapping contracts.
5. Benchmark ClickBench and joins against ClickHouse on identical resources,
   then add concurrent ingestion and data larger than RAM.

The pure Rust statistics-cache identity, eviction, replacement, and oversized-entry
tests use production Cargo artifacts: `python3 scripts/test-statistics-cache.py`.

On macOS, local server launch scripts and benchmark drivers clear inherited
background scheduling for their own processes. Benchmark reports record engine
priorities and host-load observations; priority normalization is not isolation.
Use `bash scripts/cargo-local.sh build --release --locked -j 4` for the same
scheduling treatment when building from a background task. Current v0.2.0
shared-host ClickBench measurements and encoding findings are in
[the ClickBench report](benchmarks/clickbench/README.md).


Blaze development builds have an isolated wrapper, `bash scripts/blaze-local.sh`,
with `BLAZE_VARIANT=canary` selecting the separately installed canary. Both tested
versions currently fail on dependencies before producing this extension: stable
0.20261027.0 in `cee-scape`/`jobserver`, and canary 0.20261030.1 in the
`datafusion-macros` target-specific proc-macro graph. See
[the measured compatibility outcomes](benchmarks/builds/blaze-evaluation.json).
No Blaze speedup has been established; the wrapper does not replace Cargo or
write benchmark artifacts. Cargo with Rust 1.99.1 is the validated local build for the upgraded engine.

For operator diagnostics, enable `analytics.profile_execution` before calling
`analytics.profile_query`. The profile then includes the physical plan and operator
metrics; it is off by default, and rendering is included in elapsed time. Profiles
also report decoded metadata and statistics cache entries, retained bytes, and
budgets under `cache_usage`. These cache budgets are separate from execution memory.
