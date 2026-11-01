# Local prototype results — 2026-11-01

## Persistent server comparison

Both servers running, one persistent psql backend and one HTTP connection, two
warm-ups and nine measured repetitions with engine order rotated. Every result
matches the source heap. Same five-million-row data and layouts described below.
Medians include PG planning plus execution versus ClickHouse `statistics.elapsed`.

| Query | pg_analytics | TimescaleDB | ClickHouse |
|---|---:|---:|---:|
| Full sum | 9.18 ms | 20.72 ms | 10.27 ms |
| Filter + group | 15.70 ms | 21.19 ms | 16.42 ms |
| Narrow ID range | 6.86 ms | 4.33 ms | 1.69 ms |
| Group into 1,000 keys | 18.60 ms | 21.17 ms | 13.74 ms |
| Nullable count + sum | 10.55 ms | 21.04 ms | 2.33 ms |
| Substring text filter | 70.56 ms | 142.90 ms | 60.78 ms |
| Group into 100,000 keys, top 100 | 43.30 ms | 204.64 ms | 29.65 ms |

We beat TimescaleDB on six of seven cases and ClickHouse on two. **The performance
goal remains unmet.** Narrow ranges and nullable aggregates are roughly four times
slower than ClickHouse; the small wins do not establish broad parity.

The first persistent report (`persistent-5000000-baseline.json`) is superseded:
ClickHouse silently reduced scans to one thread under the server's 2 GiB limit.
Setting `max_threads_min_free_memory_per_thread=0` restores four scan threads,
verified using EXPLAIN PIPELINE and recorded with effective settings in
[the corrected report](persistent-5000000-four-threads.json). Per-query ClickHouse
memory remains 256 MiB. DataFusion also has a 256 MiB tracked pool, but neither
setting is a directly comparable total-process RSS limit.

Reproduce after preparing data using `scripts/compare.py`: run
`python3 scripts/clickhouse-server.py` in a separate terminal, then
`python3 scripts/persistent-compare.py --label four-threads`.
Stop the server before running ClickHouse-local against the same data directory.
The Python server launcher preserves existing data and binds only to localhost.

The client timings in the report are diagnostic: PostgreSQL returns EXPLAIN
output while ClickHouse returns actual results, so these are not equivalent
end-to-end result latencies. This is warm-cache macOS evidence on a dataset smaller
than RAM, using a ClickHouse master build. Stable Linux, larger workloads,
concurrency and CNPG remain unvalidated.

## Rejected setup optimizations

Two follow-up experiments used the same persistent-server harness, verified all
query results, and passed integration tests (including timeout recovery):

- [Runtime reuse](persistent-5000000-runtime-reuse.json): retained four Tokio workers
  per backend after successful queries, destroying the runtime on error/cancellation.
  Range latency was 6.96 ms versus 6.86 ms baseline; nullable aggregation was
  10.57 ms versus 10.55 ms. No meaningful benefit justified the idle workers and
  added lifecycle complexity, so this change was reverted.
- [Single-segment schema inference](persistent-5000000-single-schema.json): used
  the first segment's schema instead of merging schemas from all segments.
  Setup fell from about 1.2–1.3 ms to 0.2 ms, but physical planning grew from
  about 1.3–1.7 ms to 2.4–2.8 ms as metadata processing moved to that phase.
  Overall changes were small and mixed, so this change was also reverted.

Source hashes in each report identify the experimental implementation. The current
implementation remains the four-thread-comparison baseline. These experiments
point toward eliminating repeated metadata work across queries, with snapshot-safe
cache invalidation, rather than merely moving work between setup and planning.

## Earlier fresh-process comparison (range reads + footer batching + tuned execution)

The latest code reads selected Parquet byte ranges through the PostgreSQL backend,
loads footer tails once per query, uses 32768-row Arrow batches, and enables
Parquet decoder filter pushdown. The original full-copy measurements below are
retained as the baseline, not the current implementation.

Five million identical rows, five measured repetitions after warm-up, all results
verified against the heap source. TimescaleDB 2.31.0 uses compressed integer-ID
chunks, `segmentby=tenant`, `orderby=id`. ClickHouse 26.11.1.1001 uses MergeTree
`ORDER BY id`, merged before measurement. These are different documented physical
layouts, not a claim of identical optimizer behavior.

| Query | pg_analytics | TimescaleDB | ClickHouse |
|---|---:|---:|---:|
| Full sum | 15.74 ms | 19.71 ms | 13.39 ms |
| Filter + group | 22.50 ms | 20.25 ms | 20.78 ms |
| Narrow ID range | 13.39 ms | 6.60 ms | 5.16 ms |
| Group into 1,000 keys | 25.24 ms | 21.22 ms | 17.37 ms |
| Nullable count + sum | 16.88 ms | 19.82 ms | 5.72 ms |
| Substring text filter | 77.42 ms | 131.88 ms | 63.65 ms |
| Group into 100,000 keys, top 100 | 49.77 ms | 203.41 ms | 43.28 ms |

**The goal is not achieved.** We beat TimescaleDB on four of seven queries, lose
on three, and remain slower than ClickHouse on all seven. The largest gaps are
the narrow range and nullable aggregate. More representative workloads, data larger
than RAM, ingestion, concurrency, and stable Linux server comparisons remain needed.

This table uses PostgreSQL **planning plus execution** time and ClickHouse JSON
`statistics.elapsed`. Earlier comparison reports use PostgreSQL execution time
only, which excludes Timescale planning while DataFusion planning stays inside
the extension call. Do not mix those timing scopes. Each measurement uses a fresh
psql backend or ClickHouse-local process; startup is outside the server timer, but
in-process initialization/cache behavior can still differ. These preliminary
native-macOS comparisons do not replace a persistent-connection server benchmark.

The ClickHouse binary is an official mutable-master build; its exact version and
SHA256, our Rust source hashes, all samples, settings, I/O profiles, and Timescale
plans are recorded in [the latest raw report](comparison-5000000-tuned-total.json).

Evidence from the optimization steps:

- Before range reads, five-million-row queries took 61–76 ms. After range reads,
  the original five-query smoke workload took 12–28 ms.
- Full-sum backend payload reads fell from the full 124.6 MB catalog payload to
  approximately 5.2 MB. A selective range query reads approximately 0.75 MB including
  eager footer tails. These are bytea payload counts, not physical disk block counts.
- Footer batching reduced individual requests from 156 to 39; the range query
  requires one and the nullable aggregate zero additional payload requests. Latency
  improved modestly, so round trips are not the only bottleneck.
- [Batch sweep](batch-sweep-5000000.json): 32768 improved measured execution relative
  to 8192; 131072 gave no consistent benefit.
- [Pushdown sweep](pushdown-sweep-5000000.json): filtered grouping fell from 22.5 to
  18.2 ms in the internal profile; identical results were verified.
- Current profiles separate catalog, setup, logical/physical planning, execution,
  and serialization. They exclude runtime teardown and final PostgreSQL JSONB
  conversion, unlike the outer comparison timings.

The new reader passed integration tests including CTE discovery, uppercase names,
actual projected-byte savings and unreadable unrelated-table isolation. Crash,
logical restore, streaming replication and promotion tests passed with the range
reader/footer implementation. Final batch/pushdown defaults passed the integration
suite; changing these execution settings did not change the storage format.

Next evidence to gather: persistent-connection server measurements, planning versus
execution regressions at higher segment counts, and larger-than-RAM/join workloads.

## Original full-copy prototype baseline

Environment: macOS ARM64, 8 logical CPUs, 16 GiB RAM, PostgreSQL 17.11,
Rust 1.92.0 release build, DataFusion 50.3.0. PostgreSQL has 128 MiB shared buffers,
4 MiB work_mem, and up to 4 parallel workers per gather. DataFusion targets four
partitions/workers and uses a 256 MiB tracked execution-memory pool.

These are synthetic smoke benchmarks, **not evidence of ClickHouse parity**.
Neither dataset exceeds RAM. The heap baseline has no indexes, and input is in ID
order. Each reported median has five samples after warm-up. Every query's results
were compared with PostgreSQL. Extension segment loading and JSON output costs
are included. The benchmark creates a fresh backend for every sample.

| Query | Heap, 1M rows | Columnar, 1M rows | Heap, 5M rows | Columnar, 5M rows |
|---|---:|---:|---:|---:|
| Full sum | 24.43 ms | 18.30 ms | 89.60 ms | 61.71 ms |
| Filter + group | 21.33 ms | 22.00 ms | 78.34 ms | 76.15 ms |
| Narrow ID range | 18.14 ms | 19.32 ms | 64.18 ms | 60.53 ms |
| Group into 1,000 keys | 35.08 ms | 21.22 ms | 134.83 ms | 76.00 ms |
| Nullable count + sum | 27.94 ms | 18.81 ms | 107.12 ms | 69.73 ms |

The 1M raw report calls the 1,000-key query `high_cardinality_group`; the harness
now uses the more accurate name `group_1000_keys`. The queries are identical.
The first run occurred during the tail of static lint checking; the 5M run had no
concurrent compiler. These small local results should be remeasured on dedicated
hardware before drawing performance conclusions.

| Storage / conversion | 1M rows | 5M rows |
|---|---:|---:|
| Heap relation incl. TOAST | 117.5 MB | 585.8 MB |
| Parquet payload | 24.8 MB | 124.6 MB |
| Columnar storage + metadata relations | 25.9 MB | 129.4 MB |
| Segment count | 8 | 39 |
| Fresh-source conversion wall time | 1.24 s | 11.59 s |
| Cluster WAL during conversion window | 26.6 MB | 716.9 MB |

MB is decimal. Relation sizes include their indexes but exclude the small metadata
sequence. Conversion time includes the client command; query times are PostgreSQL
EXPLAIN ANALYZE execution times. Data setup is outside the conversion timer.

## WAL amplification follow-up

The fresh 5M source produced unexpectedly high WAL. A separate conversion-only run
with `VACUUM FREEZE to_convert` **before** measurement produced:

- Identical 124.6 MB Parquet payload and 129.4 MB storage relation size.
- Conversion wall time: **7.02 seconds**.
- Cluster WAL during conversion: **133.5 MB**.

The approximately 583 MB reduction is consistent with first-read hint-bit
full-page images on the freshly created source with checksums enabled. This is an
inference from the controlled preconditioning change, not a WAL-record audit.
Freezing itself costs I/O and WAL outside the measured window; these numbers do
not establish that freezing reduces total migration work. LSN differences measure
cluster-wide WAL, not records exclusively attributed to this extension.

## Interpretation

Storage reduction is approximately 4.5x on this dataset. Analytical speedups are
modest (about 1.0–1.8x at 5M rows). The current engine loads every segment in the
analytical catalog before execution. Parquet pruning therefore saves decoding
work but cannot avoid those initial PostgreSQL reads. Selective/range queries
show little benefit. A native heap B-tree would change the range-query comparison.

The next performance experiment should remove that full-catalog loading path and
measure referenced-table/column/range reads before pursuing compression tweaks.
Actual ClickBench/ClickHouse, large joins, concurrency, and out-of-memory-scale
tests remain outstanding.

## Validation completed

- Release build and `cargo clippy --release --locked -- -D warnings` passed.
- SQL integration suite passed, including rollback, failed cutover due to a view,
  type rejection, Unicode, NULLs, bigint precision, joins, segment boundaries,
  privilege rejection, output limit and statement timeout cancellation.
- Immediate-stop recovery preserved committed analytical data.
- Crash after conversion but before commit restored the source heap and removed
  the uncommitted analytical representation.
- Logical dump/restore preserved data and allowed subsequent conversion. This test
  found and drove a fix for metadata sequence state missing from the dump.
- Physical standby replayed a new conversion after base backup. Queries worked on
  the standby, after promotion, and a new conversion worked after promotion.
- Native PostgreSQL only: Linux containers, actual CNPG and PITR were not tested.

Raw reports: [1M](local-1000000.json), [5M](local-5000000.json),
[5M frozen-source conversion](local-5000000-frozen-conversion.json).
