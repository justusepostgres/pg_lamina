# ClickBench benchmark work

The latest v0.2.0 run, using larger dictionaries and batch-local regex reuse,
is documented in [the current comparison](#batch-local-regex-reuse). Across
40 comparable queries, median latency is 2.21x ClickHouse and 0.208x TimescaleDB;
37/40 queries beat TimescaleDB and none beat ClickHouse. These are shared-host,
1M-row results, not full-scale parity. Paired measurements separately show
roughly 2.1x faster regex Q29 on the larger-dictionary layout.

## Earlier statistics-cache comparison

The [clean persistent-session run](persistent-partition-0-statistics-cache-clean.json)
completed all 43 queries, with two warmups and six measured runs per engine,
rotating engine order. On the 40 comparable queries (excluding original Q4,
Q28, Q29 for the documented semantic differences), pg_analytics is faster than
TimescaleDB on **35/40**, with median per-query latency ratio **0.274**. It is
slower than ClickHouse on **40/40**, with median ratio **2.71**. See the
[machine-readable summary](persistent-partition-0-statistics-cache-clean-summary.json).
These are native macOS, warm-cache, 1M-row partition results, not full-scale parity.

A new per-backend statistics cache avoids repeatedly deriving whole-file
statistics from decoded Parquet metadata. It uses the same catalog/snapshot
invalidation as the existing footer cache, and bounds accounted statistics to
8 MiB, including scalar heap storage. An over-budget insertion clears prior
entries; an individually oversized entry is not retained. ListingTable providers
remain query-local and use this explicitly shared statistics cache.

Compared with the preceding [corrected engine run](persistent-partition-0-corrected.json),
the median per-query speedup is **1.16x** across those 40 queries. Q1 decreased
from 5.052 ms to 2.373 ms; its profiled physical-planning phase decreased from
3.406 ms to 0.792 ms. Median planning savings across all 43 profiles were 2.62 ms.
These before/after runs are separate measurements using the same harness, not
interleaved binary A/B trials. The [preliminary run](persistent-partition-0-statistics-cache.json)
overlapped test/build work and is retained only as diagnostic evidence.

All 43 independently adapted validation queries matched. Integration tests
covered replacement, rollback, extension recreation and concurrent repeatable-read
snapshots; two pure Rust tests covered identity checking, eviction, replacement
accounting and oversized entries using production Cargo dependencies. Release
build, formatting and clippy passed. Reproduce the cache tests with
`python3 scripts/test-statistics-cache.py`; run the benchmark with
`python3 scripts/clickbench-persistent.py --label NAME` and summarize it with
`scripts/clickbench-summarize.py REPORT` via Python.

A separate [pushdown sweep](filter-pushdown-partition-0.json) completed all 43
queries with both settings. Disabling pushdown improved some queries but notably
regressed Q24, so the default remains enabled. The largest absolute ClickHouse
gaps remain Q23 (86.10 vs 14.65 ms), Q38 (62.73 vs 13.72 ms), and Q40
(88.53 vs 43.88 ms), dominated by execution rather than planning. Q24, Q25,
Q27, Q38 and Q42 still lose to TimescaleDB. Further work must address scan and
string/grouping execution, as well as full-scale loading and testing.

The sections below preserve the history and limitations of earlier experiments.

Upstream: [ClickHouse/ClickBench](https://github.com/ClickHouse/ClickBench), pinned
to the commit and SHA256 file checksums in [upstream-manifest.json](upstream-manifest.json).
The vendored files are unchanged and retain the upstream
[CC BY-NC-SA 4.0 license](upstream/LICENSE). Adaptations are performed by our scripts
and the executed SQL is recorded alongside original SQL.

This uses **partition zero only**, not the full ClickBench dataset or a publishable
full-scale performance result. The official Parquet file is 14,779,976,446 bytes,
already larger than the roughly 11 GiB free when setup started. The official
partition-zero file is 122,446,530 bytes and contains 1,000,000 rows, 105 columns.
Loading all engines and retaining conversion workspace requires additional disk.
No unrelated user data was removed to make space.

Storage follow-up: user-authorized cleanup of rebuildable developer caches,
application updater caches, unused Docker build cache and three downloadable
images increased free space from about 9.9 GiB to 36 GiB. Source repositories,
Docker containers/volumes and custom images were preserved. The dataset download
itself now fits, but full-scale loading/conversion and three-engine storage still
need a capacity plan; the original 11 GiB observation above is historical.

`scripts/clickbench-prepare.py` creates a new dedicated `pg_analytics_clickbench`
database and refuses to overwrite an existing one. It streams the downloaded
Parquet partition through ClickHouse-local into the official PostgreSQL schema,
then converts that heap through `analytics.convert_table`. It does not bypass
the conversion API by importing Parquet directly into analytical storage.
The input file must be at `.local/clickbench/hits_0.parquet`; its source is
`https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_0.parquet`.

Timestamp seconds are interpreted as UTC, then stored as timezone-free PostgreSQL
timestamps; date epoch days become PostgreSQL dates. All 105 columns are loaded.
The loader requires a working local PostgreSQL cluster and ClickHouse binary as
described in the parent benchmark documentation. Load timing and data hash are
recorded in `load-partition-0.json` after successful conversion.

`scripts/clickbench-compatibility.py` attempts all 43 upstream DataFusion queries.
It folds quoted column names to lowercase to match the PostgreSQL schema and
removes `to_timestamp_seconds` around columns already converted to timestamps.
Each query has a 60-second statement timeout. Errors remain in the report; no
query is silently dropped. The current report checks execution only, with
independent result comparison still pending. Timings are diagnostic single-run
profiles, not comparative benchmark scores.

## First run

All **43/43 queries executed** on partition zero after adding smallint, date,
timestamp, and CHAR conversion support. [Loading and conversion](load-partition-0.json)
took 9.40 and 28.51 seconds respectively. The
[compatibility report](compatibility-partition-0.json) includes original/adapted
SQL, output rows, errors, timing phases, I/O counts, and implementation hashes.
Results are explicitly marked `executed_unverified`: independent comparison,
repeated three-engine timings, and the full dataset remain outstanding.

Release build, clippy with warnings denied, and integration tests passed. New
tests cover signed smallint bounds, pre-1970 epochs, leap-day timestamps,
microsecond precision, NULLs, CHAR decoding, and rollback on infinite dates and
timestamps. Storage backup/recovery tests have not yet been rerun with these types.

## Independent ClickHouse comparison

`scripts/clickbench-compare.py --prepare` loads the same partition into a separate
ClickHouse `clickbench.hits` MergeTree using the pinned official schema and primary
key, then merges parts. Subsequent runs omit `--prepare`. The report is
[comparison-partition-0.json](comparison-partition-0.json). Three measured runs
follow a warm-up, with engine order alternated; PG uses fresh backends and
planning+execution time, ClickHouse uses a running server and HTTP elapsed time.
ClickHouse uses four threads with memory-based thread reduction disabled, no
query-result cache, UTC session timezone, and 256 MiB query memory. Both engines
have warm OS caches. This is not an equivalent client latency measurement.

The original queries have **26 direct output matches**, with a median per-query
slowdown of **5.64x** for pg_analytics (range 2.53x–15.25x among those 26). This
contradicts any broad parity inference from the earlier synthetic workload.
Timings of mismatching queries are retained but must not support parity claims.
The subsequent TimescaleDB comparison is described below.

`scripts/clickbench-validate.py` separately adds positional tie-breaks before
LIMIT, normalizes timestamp separators based on output types, and compares row
multisets. This avoids treating arbitrary ordering/tied LIMIT membership as an
engine bug. The wrapper used for positional aliases can itself discard ordering
of a derived table, which explains Q8's initial order-only mismatch.
Before the TopK patch described below, deterministic Q33 intermittently exceeded
the extension's 256 MiB pool. The current [validation report](validation-partition-0.json)
records the subsequent patched run; historical comparison summaries below retain
their original exclusions and do not represent a rerun of the patched engine.

Two explicit dialect adjustments are confined to validation:

- Q4: ClickHouse's integer AVG returned approximately -2.66e12, whereas its
  Decimal128 sum/count witness and both engines' floating-point averages agree
  near 1.948e18. Validation uses ClickHouse Float64 AVG and 1e-9 tolerance. This
  does not make the original integer-AVG timings semantically comparable.
- Q29: 16 Referer strings contain newlines. Explicit `(?s)` dotall on DataFusion
  makes the regex group counts and averages agree with ClickHouse. Original SQL
  differed by three rows in one group. Original timing SQL remains unchanged.

The validation variants are not benchmark replacements: their tie-break sorting
adds work. No result here establishes full-scale ClickBench parity or production
readiness. Raw reports preserve original SQL, executed validation SQL, outputs,
and errors for further investigation.

## TimescaleDB and three-engine summary

`scripts/clickbench-timescale.py --prepare` loads the same 105-column partition
into TimescaleDB 2.31.0. It uses 6-hour `eventtime` chunks, `segmentby=counterid`,
and `orderby=eventtime,userid`; all five chunks were verified compressed.
Loading plus compression took 21.32 seconds. The official PostgreSQL query dialect
is timed unchanged with one warm-up and three measured repetitions, using fresh
backends and planning plus execution time. Plans and outputs are retained in
[timescale-partition-0.json](timescale-partition-0.json).

`scripts/clickbench-validate.py --timescale` independently matched all 43 validation
variants against ClickHouse. [The validation report](timescale-validation-partition-0.json)
records deterministic tie-breaks and dialect changes. In particular, PostgreSQL
`length(text)` in Q28/Q29 counts characters; validation substitutes `octet_length`
to match ClickHouse's byte counts. The original timing SQL is not changed.

The [three-engine summary](three-engine-summary-partition-0.json) excludes Q4,
Q28, Q29 (original SQL semantic differences), and Q33 (our latest deterministic
validation hit the memory cap). Of the remaining **39 queries**:

- pg_analytics is faster than TimescaleDB on **31**, slower on 8. The median
  per-query latency ratio is **0.57x**.
- pg_analytics is slower than ClickHouse on **all 39**. The median per-query
  latency ratio is **5.40x**.

These are separate warm runs, not a single interleaved three-engine experiment;
hardware state and execution layouts may affect comparisons. TimescaleDB's
default planner and indexes benefit some ordered lookups while adding parallel
worker startup overhead to small aggregates. This is one configuration, not proof
of optimal competitor tuning or broad TimescaleDB superiority/inferiority.

Capacity measurements for this partition: 95,277,601 bytes of our Parquet payload,
123,562,857 ClickHouse on-disk bytes, and 227,868,672 TimescaleDB compressed bytes.
Timescale's precompression table/index/TOAST footprint was 753,393,664 bytes.
Linear extrapolation from this single partition is only a planning estimate,
but implies roughly 75 GB of source storage at 100M rows before conversion space
and WAL. The current full-heap migration path therefore still cannot be tested
at full scale with 36 GiB free. More storage or a bounded-space migration path is
needed; downloading the entire dataset alone would not solve that constraint.

## Bounded metadata cache experiment

The implementation now retains decoded Parquet metadata across queries in one
backend, with a 32 MiB metadata limit and an 8 MiB catalog-signature limit. It
rechecks visible segment and relation identities plus footer tails on every call;
a changed catalog replaces the cache. No result caching is involved.

`scripts/clickbench-cache-sweep.py` ran all 43 queries with the cache off/on in a
persistent backend per query, alternating which setting was tested first. Each
setting had one warm-up and four measured runs. The
[paired report](metadata-cache-partition-0.json) shows a median **2.55 ms saved**
and a median **1.16x speedup**. Count and date min/max fell from about 5.8 ms to
3.4 ms. Regex-heavy Q29 did not benefit measurably.

These are internal profile elapsed times, excluding runtime teardown and final
PostgreSQL result conversion. They must not be compared directly to earlier
fresh-backend three-engine totals. Original-query ties still require the separate
validation reports. This demonstrates reduced metadata overhead, not ClickHouse
parity. The largest remaining gaps need execution and storage improvements.

Release build and clippy passed. Integration coverage now includes cache warm-up,
segment replacement, rollback, extension/storage recreation in the same backend,
and a two-session repeatable-read/concurrent-commit test. The recovery run also
passed committed/uncommitted crash recovery, logical dump/restore, physical
standby replay, promotion, and subsequent conversion with the new cache enabled.

## TopK memory-pressure investigation

Fair memory sharing did not resolve the Q33 failure. At the original 32768-row
batch size, [the first trial](memory-policy-q33.json) failed once in 20 runs.
Reducing batch size made matters worse: 8192 rows failed 86/100 trials and 16384
rows failed 60/100 across the two memory policies. The separate full-workload
batch sweeps also encountered Q40 repartitioning allocation failures. Neither
smaller batches nor the fair pool became the default.

The pinned DataFusion TopK implementation can retain large backing allocations
for sliced batches even when only ten rows survive. Its ordinary compaction
threshold depends on visible row counts. The local patch compacts surviving rows
on a failed memory reservation, then retries once. Budget remains 256 MiB and a
second failure still propagates. Source and regression test are documented in
[vendor notes](../../vendor/README.md).

With the patch, [100/100 Q33 trials](memory-policy-q33-batch-32768-patched-correctness.json)
matched the independent deterministic result. These were correctness trials while
test dependencies compiled; their timings must not be used as speedup evidence.
The subsequent full validation matched 42/43, including Q33, but Q40 failed in
`RepartitionExec` under the same memory cap. That separate issue remains open.
This patch improves robustness; it does not establish memory stability for the
whole workload or ClickHouse performance parity.

The focused sliced-buffer regression and both existing TopK unit tests passed,
as did extension integration/snapshot tests and clippy. The patch preserves the
upstream license and is maintained as a narrow local dependency override, not
represented as an upstream release.

## Q40 repartition and string-emission fixes

The Q40 baseline produced 12 failures in 40 trials across greedy/fair memory
policies. A repartition retry now compacts StringView/BinaryView backing buffers
when a reservation fails, avoiding retention of unrelated input bytes. Its
focused regression and all 15 repartition unit tests pass.

That exposed a separate grouped-string partial-emission bug under the fair
policy: after draining preceding buffers, the original code still used the old
buffer index. A deterministic five-string test returned the fifth value instead
of the third before the fix. Correcting the index eliminates that test failure;
all six related string-view tests pass.

The combined patches passed
[100/100 Q40 trials](memory-policy-q40-batch-32768-compacted-fixed-emission.json)
at the unchanged 256 MiB cap, 50 under each policy. The current
[full validation](validation-partition-0.json) matches **43/43 adapted queries**.
Integration and concurrent-snapshot tests and clippy passed. The intermediate
[compaction-only report](memory-policy-q40-batch-32768-compacted-views.json)
retains its 16 panic failures to show why the string-emission correction was
needed. Both patches and regression tests are in the vendored dependency with
original/patched checksums.

Batch size remains 32768 and the default memory policy remains greedy. This
resolves the observed Q40 correctness/resource failures on partition zero.
It does not establish arbitrary-query memory stability, full-scale ClickBench
parity, or a new performance comparison; the three-engine timing tables above
remain historical measurements of earlier implementations.

## Optional LZ4 storage experiment

CPU sampling of repeated Q23 execution showed Zstd decompression and UTF-8
validation among the largest active stacks; the raw macOS sample is retained at
`.local/q23-sample.txt`. This suggested testing compression before modifying
string kernels. `analytics.storage_compression` now accepts `zstd` (unchanged
default) and `lz4` (Parquet LZ4_RAW), affecting new conversions only.

`scripts/clickbench-codec.py --prepare` reloads the original partition into a
new heap, copies that heap with parallelism disabled to preserve row order,
and converts both copies through `analytics.convert_table` in one transaction.
It refuses existing source/destination objects rather than overwriting them.
The existing `hits` table remains unchanged. The
[paired codec report](codec-partition-0.json) uses separate persistent sessions
(to retain each table's metadata cache), two warmups per codec, and six measured
runs alternating codec order. Its 43 queries use original timing SQL.

Zstd segments total **95,187,184 bytes** and LZ4 segments **118,961,462 bytes**,
a **25.0% increase**. Median per-query speedup across all 43 is **1.059x**.
Q24 improves from 71.06 to 58.98 ms and Q40 from 88.22 to 78.99 ms, but
Q23 only changes from 85.23 to 83.72 ms and Q38 from 61.42 to 61.29 ms.
This is not enough to justify a default codec change or a parity claim.

Both [Zstd validation](validation-partition-0-hits_codec_zstd.json) and
[LZ4 validation](validation-partition-0-hits_codec_lz4.json) pass all **43/43**
adapted queries against ClickHouse. Integration checks cover NULL/empty/Unicode
values in LZ4 and a join mixing existing Zstd and LZ4 data; the snapshot suite
also passed. The initial new assertion expected a lowercase GUC display value;
pgrx displays `Zstd`, so the assertion was corrected to compare case-insensitively.
Release build, formatting and clippy passed.

To validate another analytical table, use
`python3 scripts/clickbench-validate.py --table TABLE`. To repeat the three-engine
comparison, use `python3 scripts/clickbench-persistent.py --label LABEL
--analytics-table TABLE`. Table selection is recorded in the timing report and
the TimescaleDB and ClickHouse comparison tables remain the same.

The completed [LZ4 three-engine run](persistent-partition-0-codec-lz4.json)
uses the same warmups, six repetitions and rotating engine order as the default
codec comparison. Across the 40 comparable queries, LZ4 is faster than
TimescaleDB on **35/40**, with median latency ratio **0.253**, and faster than
ClickHouse on **1/40**, with median ratio **2.48**. The
[summary](persistent-partition-0-codec-lz4-summary.json) records the same semantic
exclusions (Q4, Q28, Q29). These figures describe the optional LZ4 table and must
not be attributed to the unchanged default Zstd table. Broad ClickHouse parity
and full-scale results remain unproven.

## Rejected dictionary-string scan experiment

An all-string dictionary mode was tested first through schema adaptation, then
with a Parquet reader patch. The adapter-only path regressed string queries.
The direct-reader attempt hit a Q40 RepartitionExec allocation failure at the
unchanged 256 MiB budget; unrelated CPU/memory load also invalidated its timing
comparison. Neither experimental mode is retained in the active build.
[Implementation archive and findings](../experiments/dictionary-reader/README.md)
include reproduction details, raw reports and the distinction between resource
failure evidence and unusable performance measurements. This does not revise the
latest validated Zstd/LZ4 comparison above.

## Ordered conversion (0.2.0): structural evidence

`analytics.convert_table_sorted(source, destination, sort_keys)` adds a fixed
ascending, nulls-last layout to conversion of an existing heap. Text keys use
bytewise C collation. The sort declaration is embedded in each Parquet segment's
schema metadata and used for per-file ordering. The upgrade from 0.1.0 adds only
the function; existing tables are not rewritten.

The [ordered table](load-partition-0-sorted.json) contains the same validated 1M
rows and 105 columns, copied from TimescaleDB into a heap and converted through
the public API with one key for every query: `(eventtime, searchphrase)`.
It uses Zstd, as does the original `hits` table. It occupies **119,909,680 bytes**
versus **95,277,601 bytes** for the original layout—about 26% more storage.
This layout is optional and is not a new default.

Initial plans still sorted eight files: generic file grouping could not prove
ordering across adjacent file boundaries. Enabling DataFusion's statistics-based
file grouping preserves ordering with four groups of non-overlapping files,
rather than opening an unbounded number of scan partitions. The initial
[plans and I/O](ordered-plan-evidence-before-grouping-partition-0.json) are retained.

The final [plans and I/O](ordered-plan-evidence-partition-0.json) show
`SortPreservingMergeExec` with no `SortExec` for Q24, Q25 and Q27. Recorded
backend range-read volumes (including metadata) are:

| Query | Original layout | Ordered layout | Reduction |
|---|---:|---:|---:|
| Q24 | 78,189,949 bytes | 67,559,136 bytes | 13.6% |
| Q25 | 5,163,513 bytes | 690,467 bytes | 86.6% |
| Q27 | 5,163,513 bytes | 690,467 bytes | 86.6% |

These are recorded I/O observations, not a latency score. Concurrent host
activity prevented a clean performance comparison; raw phase timings are
retained only as diagnostics. The earlier latency tables describe earlier
builds and must not be attributed to 0.2.0. Full-scale parity remains unproven.

All [43 adapted validation queries](validation-partition-0-hits_sorted.json)
match ClickHouse. Tests include a 600,000-row scrambled fixture spanning five
segments (more than the four target scan partitions), ascending and descending
reads, quoted identifiers, Unicode, nulls, invalid/empty keys, rollback, empty
input, extension upgrade and concurrent snapshots. Sorted metadata also survived
crash recovery, dump/restore, physical replication and promotion. Release build,
formatting and clippy passed. The [summary](ordered-summary-partition-0.json)
records source/test hashes and limitations.

Reproduce with `scripts/test.sh`, `scripts/recovery-test.sh`, then
`python3 scripts/clickbench-prepare-sorted.py` (refuses existing objects),
`python3 scripts/clickbench-validate.py --table hits_sorted`, and
`python3 scripts/clickbench-order-evidence.py`. Preparation requires the previously
validated `timescale_hits` table. Run all shell scripts through Bash.

## Normal-scheduling v0.2.0 timing and encoding diagnosis

The first new timing attempt was interrupted after discovering both native test
servers at macOS scheduling priority **4** (background). Its
[partial report](persistent-partition-0-ordered-v020-observed.json) is diagnostic
only and must not be summarized as a completed comparison. Moving the dedicated
PostgreSQL parent and ClickHouse server to normal scheduling produced priority
**31**, verified in each subsequent report's actual query backend/server records.

The local PostgreSQL and ClickHouse launch scripts now avoid inherited background
scheduling on macOS. The benchmark driver does the same and rejects a server
observed at background priority. `bash scripts/cargo-local.sh build --release
--locked -j 4` provides the same scheduling treatment for local builds. This
changes only task-owned processes, not other applications. Running older server
instances may require `taskpolicy -B -p PID` with their verified server PIDs.

Both new runs completed all 43 original timing queries, with two warmups and six
rotating-order samples per engine. The 40-query comparison retains the same Q4,
Q28 and Q29 semantic exclusions:

| Layout | Faster than TimescaleDB | Median PG/TimescaleDB | Faster than ClickHouse | Median PG/ClickHouse |
|---|---:|---:|---:|---:|
| [Original](persistent-partition-0-unordered-v020-normal-summary.json) | 35/40 | 0.276 | 0/40 | 2.65 |
| [Time ordered](persistent-partition-0-ordered-v020-normal-summary.json) | 34/40 | 0.214 | 0/40 | 2.33 |

These are shared-host native measurements, not isolated or full-scale results.
Non-engine CPU estimates reached about two cores during the runs. Median
within-query max/min sample ratios were roughly 1.03–1.06 across engines. Host
snapshots and raw samples are retained; scheduling normalization does not prove
absence of interference. The two layouts ran separately, so their before/after
numbers are not a paired layout experiment. Within each run the three engines
were interleaved.

For context, Q25 measured 11.00 ms on the original layout and 4.44 ms on the
ordered layout; Q27 measured 12.10 vs 4.47 ms. There are tradeoffs: Q41 measured
17.41 vs 26.72 ms and Q42 17.53 vs 28.04 ms. The ordered layout therefore remains
optional; neither layout achieves the performance goal.

A [first-segment encoding inspection](encoding-inspection-hits-0.json) gives a
concrete next optimization target. The 131,072-row segment's Title dictionary
stops at 4,204 values and about 1.07 MB. Only two data pages remain dictionary
encoded; 22 fall back to plain encoding. Its total uncompressed column data is
25.69 MB. Decoding the projected column and counting exact distinct strings
shows that all 17,053 titles need only **4,349,713 bytes** in a plain dictionary.
URL and Referer also fall back despite their complete dictionaries needing only
2,250,626 and 2,603,020 bytes. SearchPhrase stays dictionary encoded; its measured
4,631 unique values and 282,433 dictionary bytes exactly match its dictionary
page, providing a useful cross-check of the inspection.

This evidence supports testing a larger writer dictionary limit, while retaining
normal StringView execution. It does not establish a performance win yet and
must be checked across more segments, all queries and the existing memory cap.
The rejected broad dictionary-array execution mode is a separate experiment.
Build the standalone inspector with `python3 scripts/build-parquet-inspector.py`,
then run `.local/inspect-parquet FILE --cardinality`. It uses production Cargo
artifacts and reads a copied Parquet file without changing stored data.


## Optional larger writer dictionaries

`dictionary-cap-partition-0.json` compares 1 MiB and 8 MiB per-column Parquet
writer limits using the same materialized heap and a serial heap copy, Zstd,
two warmups and six alternating measured runs in persistent backends. Both
variants use the unchanged StringView execution path. All 43 queries completed.
The row order is different from the original `hits` table, so comparisons with
older tables are not controlled dictionary-cap measurements.

Storage fell from 112,730,675 to 101,730,545 bytes (9.8%). Median query speedup
was 1.010x. Q21/Q22/Q23 improved 1.31x/1.34x/1.53x; Q28 improved 1.26x,
Q34/Q35/Q38 approximately 1.13x. Q29 stayed near 296 ms. No query median
regressed by more than 10% in this run. These are shared-host, partition-zero
measurements, not full-scale parity evidence.

`encoding-dictionary-{small,large}.json` inspects the first segment of each
variant. The larger limit retained dictionaries for Title, URL and Referer
without plain data-page fallback. Both variants passed all 43 independently
adapted correctness checks. The larger variant also passed 50 repetitions each
of Q33 and Q40, split between greedy and fair 256 MiB execution memory policies.
Integration, sorted conversion and concurrent metadata snapshot tests passed.
Conversion memory is separate from the execution pool and has not been bounded
by this experiment; the default therefore remains 1 MiB.

Reproduce with `python3 scripts/clickbench-dictionary-cap.py --prepare` in a
fresh benchmark database, or omit `--prepare` to time the existing variants.
Preparation refuses name collisions and does not modify the baseline tables.

The subsequent three-engine run,
`persistent-partition-0-dictionary-large-v020-normal.json`, completed all 43
queries with both engine processes at normal priority. Among the 40 comparable
queries (excluding Q4/Q28/Q29 for documented semantic differences), this layout
beat TimescaleDB on 37 and ClickHouse on zero. Median latency ratios were 0.205x
TimescaleDB and 2.162x ClickHouse. Other host processes consumed approximately
190–275% CPU during observations; this is not an isolated-machine result.
The result does not establish full-scale parity or a controlled improvement
relative to earlier three-engine runs with different row order and host load.

The next target identified at that point was DataFusion 50.3.0's static-pattern `regexp_replace`
StringView path calls `re.replacen` independently for every non-null row and
appends each output. A bounded per-batch reuse mechanism for repeated views is
a candidate, requiring semantic tests and mixed-cardinality benchmarks before
adoption. It is not implemented by the dictionary-cap change.


## Batch-local regex reuse

`src/regex_reuse.rs` wraps DataFusion's `regexp_replace` only for StringView
arrays with scalar pattern, replacement and optional flags. It selects unique
views, invokes the original function, and gathers the output into the original
row order with the input nulls. View identities never escape their source array.
No pattern syntax or regex semantics are reimplemented. Dynamic parameters,
other input types, tiny/oversized batches, an unpromising initial sample, or
excessive cardinality use the original function directly.

Bookkeeping is bounded to 16,384 unique view identities and 131,072 indices.
The unique non-null view count cannot exceed half the batch row count. This is bounded
kernel scratch space, not a cross-query cache; it does not claim that all Arrow
kernel allocations are tracked by the 256 MiB execution pool. The default is
on, with `analytics.regex_reuse=off` available for controlled comparisons.

The final paired run in `regex-reuse-partition-0.json` uses two persistent
backends, the same table/SQL, two warmups and eight alternating measured runs.
All eight cases produced equal on/off output:

| Layout | Case | Off (ms) | On (ms) | Speedup |
| --- | --- | ---: | ---: | ---: |
| Original | Q29 | 436.178 | 366.584 | 1.19x |
| Original | Q29 dot-all adaptation | 427.164 | 359.582 | 1.19x |
| Original | Constructed unique strings | 150.643 | 147.937 | 1.02x |
| Original | Cheap pattern | 59.931 | 61.649 | 0.97x |
| Larger dictionary | Q29 | 302.013 | 146.120 | 2.07x |
| Larger dictionary | Q29 dot-all adaptation | 296.943 | 144.140 | 2.06x |
| Larger dictionary | Constructed unique strings | 113.979 | 112.720 | 1.01x |
| Larger dictionary | Cheap pattern | 44.957 | 34.529 | 1.30x |

These are warm-cache, 1M-row, shared-host results. The cheap-pattern original
layout regressed by 2.9% in this run; unique-string cases were approximately
unchanged. Earlier 8,192-entry and unsampled 16,384-entry experiments are kept
in separate JSON reports. The early fallback reduced the overhead observed
for non-repeating inputs in the unsampled experiment.

Three differential Rust tests (many cases each) compare production DataFusion
results/errors for Unicode, captures, replacement backreferences, flags,
invalid regexes, null arguments, sliced nullable arrays, source cardinalities,
scalar input and dynamic pattern arrays. Both storage layouts passed all 43
independent ClickBench validation queries on the final build. Integration,
sorted conversion, concurrent snapshot tests, formatting and clippy passed.
Reproduce with `python3 scripts/test-regex-reuse.py` and
`python3 scripts/clickbench-regex-reuse.py`.


The final three-engine report,
`persistent-partition-0-regex-reuse-v020-normal.json`, completed all 43 queries
with normal engine scheduling. On the 40 comparable queries it beat TimescaleDB
on 37 and ClickHouse on zero; median latency ratios were 0.208x and 2.213x,
respectively. The original Q29 remains excluded from the comparable summary
because of the documented regex semantic difference; the separate paired test
also measures the dot-all adaptation. This change does not establish ClickHouse
parity. Other host processes ranged from approximately 15–206% CPU during
observations. The complete summary records sample spread and measurement scope.


## Prepared PostgreSQL read plans

The phase survey in `phases-regex-reuse-partition-0.json` found approximately
0.5 ms session setup on short queries, plus catalog and SQL planning overhead.
Reusing whole mutable DataFusion sessions was not adopted. A smaller change
retains the two fixed SPI read plans in the PostgreSQL backend instead.

`prepared-reads-partition-0.json` records all 43 queries with plan reuse on/off,
identical storage/settings, two warmups and eight alternating measured samples.
37/43 medians were lower with reuse; median speedup was only 1.010x. No query
regressed by more than 5%. This is a modest shared-host measurement and does
not establish ClickHouse parity. Profile snapshots are diagnostic single samples.

All 43 independent validation queries passed. Integration coverage now includes
actual range reads after extension recreation, VACUUM FULL, ALTER TABLE,
planning-error recovery after rolled-back DDL, and concurrent repeatable-read
snapshots. Release compilation and clippy passed after removing two redundant
Rust borrows; these lint-only edits do not alter the measured algorithm.
Reproduce with `python3 scripts/clickbench-prepared-reads.py`.
