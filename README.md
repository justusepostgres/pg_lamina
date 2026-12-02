<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/pg-lamina-logo-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/pg-lamina-logo.svg">
    <img alt="pg_lamina" src="assets/pg-lamina-logo.svg" width="520">
  </picture>
</p>

<p align="center">
  <a href="https://github.com/justusepostgres">
    <img alt="justusepostgres" src="assets/justusepostgres/justusepostgres-avatar.svg" width="28">
  </a><br>
  <sub>A justusepostgres project</sub>
</p>

# pg_lamina

Columnar analytics for PostgreSQL. Convert existing tables into columnar storage
and run analytical SQL from your PostgreSQL connection.

## ClickBench performance

On the full 99,997,497-row, 105-column ClickBench workload, the published ARM64 PostgreSQL 17.11 image beat ClickHouse on **27 of 43 queries** and TimescaleDB 2.31.0 on **all 43**. The median per-query Lamina/ClickHouse latency ratio was **0.422**. The warm query medians summed to **41.17 s for Lamina, 90.42 s for ClickHouse and 3,609.52 s for TimescaleDB**. All 43 results passed independent checks. The image binary replayed five shuffled passes on the same Oracle worker and immutable table used by the sequential three-engine trial. TimescaleDB had all 73 chunks compressed. On the first shuffled pass, all 43 queries together took 86.96 s in Lamina and 95.87 s in ClickHouse, while the median individual query took 1.64× as long in Lamina. The runs did not reset the OS page cache. [Paired assessment](benchmarks/research/q10-pair-runs-paired-three-engine-assessment-v1.json) · [Image and CNPG deployment](infra/cnpg/README.md)

This result used search phrase and phone model as the sort keys in both Lamina and MergeTree, with additional summaries in Lamina. Sorted conversion took 143 minutes after heap and index preparation and produced 13.43 GB across 763 segments. The matching ClickHouse part used 9.73 GB. The conversion script accepts psql variables `source` and `destination`. The query settings apply per session. Q29, Q10 and Q24 remained slower than ClickHouse by 2.36 s, 1.39 s and 0.58 s respectively. [Runnable ClickBench profile](benchmarks/clickbench/profiles/README.md) · [Full conversion and comparator measurements](benchmarks/research/phrase-model-wide-43-oracle-100m-v1.json.gz)

Sorting both engines by `searchphrase` brought the median per-query
Lamina/ClickHouse latency ratio to **1.047** across all 43 queries on
99,997,497 rows and 105 columns. Lamina was faster on 21 queries. The 43
warm medians summed to **50.20 s for Lamina and 91.96 s for ClickHouse**.
Both engines ran five shuffled passes on the same four-CPU Oracle ARM64
worker. All 43 deterministic result checks passed. Q29, Q9 and Q10 had
the largest remaining gaps, adding 2.99, 1.74 and 1.57 seconds respectively
over ClickHouse. The one-time sorted heap conversion with selected summaries
took 107 minutes and stored 12.93 GB in 763 segments. The merged
ClickHouse part occupied 9.45 GB. [Per-query medians](benchmarks/research/combined-phrase-wide-43-oracle-assessment-v1.json) · [Settings, conversion, checks and timings](benchmarks/research/combined-phrase-wide-43-oracle-100m-v1.json.gz)

The CNPG image tagged `17.11-q10-pair-runs-0fde3c06` completed another
43-query comparison on an existing 100M-row converted table. Q9 took
0.990 s against 1.297 s for ClickHouse, and Q10 took 1.379 s against 1.543 s.
All 43 answers passed validation. Across the suite Lamina won 18 queries
and its median per-query latency was 43.3% higher. Q14, Q28 and Q29 had the
largest absolute gaps on this layout. This worker and table also hosted the
earlier `318223df` comparison. [Per-query medians](benchmarks/research/q10-pair-runs-direct-full-43-oracle-assessment-v1.json) · [430 timings and validation](benchmarks/research/q10-pair-runs-direct-full-43-oracle-100m-v1.json.gz) · [CNPG switchover](benchmarks/cnpg/q10-pair-runs-switchover-v1.json)

The `17.11-mixed-physical-bf9df7e5` CNPG image has a separate three-engine
comparison on 99,997,497 rows and 105 columns. Lamina beat TimescaleDB 2.31.0
on all 43 queries with all 73 hypertable chunks compressed. Its median
per-query latency was 1.29% of TimescaleDB's. Against ClickHouse it won 19
queries and had 16.4% higher median per-query latency. All 43 answer checks
passed for both PostgreSQL engines. The benchmark binary matches the binary
in the image that passed the two-node CNPG switchover.
[Three-engine medians](benchmarks/research/mixed-physical-sorted-three-engine-assessment-v1.json) · [All 645 timings](benchmarks/research/mixed-physical-sorted-three-engine-100m-v1.json.gz) · [Image](infra/cnpg/image-mixed-physical-v1.json) · [Switchover](benchmarks/cnpg/mixed-physical-switchover-v1.json)

An earlier three-engine run on build `318223df` also passed all 43 answer
checks. It beat TimescaleDB on all 43 queries and ClickHouse on 14.
[Earlier three-engine medians](benchmarks/research/q19-parent-three-engine-43-100m-assessment-v1.json)

With both engines sorted by `(counterid, searchphrase)`, the 43 warm query
medians summed to **50.85 s for Lamina and 90.18 s for ClickHouse** on one
four-CPU Oracle ARM64 worker. This run used the full 99,997,497 rows and 105
columns, five shuffled passes, and Lamina's conversion-time summaries. Lamina
won 20 of 43 queries. Q33 and Q19 accounted for 28.30 s of its aggregate
advantage. The median per-query Lamina/ClickHouse latency ratio was **1.95**.
Q9 had the largest remaining gap at 3.89 s for Lamina and 1.26 s for
ClickHouse. The one-time heap conversion produced 763 segments containing
12.52 GB, compared with 9.18 GB for the merged ClickHouse part. Conversion
elapsed time was unavailable after the controller recovered.
[Per-query medians](benchmarks/research/counter-phrase-wide-43-oracle-assessment-v1.json) · [Conversion settings, SQL and all 430 timings](benchmarks/research/counter-phrase-wide-43-oracle-100m-v1.json.gz)

On that same converted table, a subsequent build narrowed Q15 to 26 search
phrases before grouping by search engine and phrase. The tenth group had
11,946 rows and every omitted group had at most 6,448 rows. Warm Q15 took
**1.015 s with this optimization, 2.865 s with it disabled and 0.971 s
in ClickHouse**. All 36 executions returned the same ordered top ten.
[Q15 samples and execution profiles](benchmarks/research/q15-integrated-subgroups-oracle-100m-v1.json)

On a single Oracle ARM64 worker, the shuffled three-engine comparison
checked all 43 queries over 99,997,497 rows and 105 columns. Warm query
medians summed to **86.15 s for Lamina, 102.60 s for ClickHouse and 3,663.50 s
for TimescaleDB**. Lamina won 43 of 43 queries against TimescaleDB with all
73 chunks compressed. It won 13 of 43 against ClickHouse, with a median
per-query latency ratio of 1.86. This run used the earlier `d02863b7` image.
The worker exhausted memory during the subsequent answer checks. Validation
resumed on the retained volume and completed using the original timings.
[Per-query results](benchmarks/research/certificate-three-mixed-43-100m-assessment-v1.json) · [Engine layouts](benchmarks/research/certificate-three-physical-layouts-100m-v1.json)

With the published `318223df` image, a heap converted in `searchphrase`
order took **57.59 s** summed across the 43 warm query medians. ClickHouse
took **97.47 s** on a MergeTree ordered by the same key. Lamina won 19 of 43
queries. Its median per-query latency was 1.16 times ClickHouse's. The
conversion included phrase and integer frequency summaries and grouped URL
lengths. Both engines used four workers and their answers matched on all 43
queries. [Converted table and settings](benchmarks/research/q28-overflow-sorted-oracle-100m-v1.json) · [Full-suite timings](benchmarks/research/q19-parent-sorted-suite-oracle-assessment-v1.json)

### Earlier comparisons

All three engines ran 43 ClickBench queries over 99,997,497 rows and 105
columns on Oracle ARM64. Summing the warm median for each query gave
**73.37 s for Lamina, 104.22 s for ClickHouse 26.10, and 2,659.31 s for
TimescaleDB 2.31**. Lamina was faster on 15 of 43 queries against ClickHouse
and 41 of 43 against TimescaleDB. The median per-query Lamina/ClickHouse
latency ratio was 1.21. TimescaleDB was faster on Q24 and Q25.

Q1–32 ran on one worker and Q33–43 on a volume clone on another worker of the
same shape. Both benchmark pods had limits of 3.5 CPUs and 15 GiB. The harness
verified the candidate binary and the converted segments on the clone.
[Three-engine timings](benchmarks/research/subgroup-three-resumed-100m-v1.json)
and [suite summary](benchmarks/research/subgroup-three-complete-assessment-100m-v1.json).

Each engine ran two warmups followed by three timed executions per query.
Lamina used a 1,792 MiB execution pool with a separate selection cache.
ClickHouse used a 2,048 MiB query limit. Lamina and ClickHouse each allowed
four workers. TimescaleDB used PostgreSQL’s per-operation memory settings.
The correctness run checked each query three times against native ClickHouse.
The conversion took 28.4 minutes after loading the heap in ClickHouse key
order. The timed candidate read the existing 763 segments.
[Conversion](benchmarks/research/subgroup-isolated-pair-conversion-100m-v1.json),
[validation](benchmarks/research/subgroup-isolated-pair-validation-100m-v1.json)
and [tested CNPG image](infra/cnpg/image-group-count-proof-v1.json).

A second run measured both engines on one isolated worker with the same binary and segments. Each engine ran the suite twice, once with consecutive repetitions of each query and once with a different seeded query order on each pass.

| Warm query schedule | Sum of Lamina medians | Sum of ClickHouse medians | Lamina wins | Median Lamina / ClickHouse latency |
| --- | ---: | ---: | ---: | ---: |
| Consecutive repetitions | 72.89 s | 97.32 s | 15/43 | 1.19 |
| Shuffled full-suite passes | 93.60 s | 104.33 s | 11/43 | 2.12 |

Q21–Q23 accounted for 10.59 seconds of Lamina’s 20.71-second increase under shuffled execution. The benchmark used two warmups and three timed passes for each schedule. [Per-query comparisons](benchmarks/research/mixed-order-two-engine-assessment-100m-v1.json) and [all 860 timings](benchmarks/research/mixed-order-two-engine-100m-v1.json.gz).

Two subsequent selection-cache builds ran the same five shuffled passes on
the original 763 segments. The build with recency-based eviction summed to
95.58 s and the build with compact schema identities summed to 103.71 s,
against 105.02 s for native ClickHouse. Both won 11 of 43 queries. The median
per-query Lamina/ClickHouse ratios were 2.11 and 1.84, respectively. Both
builds reproduced all 43 native reference results in an independent check.
[Per-query results](benchmarks/research/selection-schema-mixed-43-100m-assessment-v1.json)
and [645 server timings](benchmarks/research/selection-schema-mixed-43-100m-v1.json.gz).

### Planning short queries

The pinned CNPG image can reuse physical plans for alternating analytical queries.
Set `analytics.physical_plan_cache = on` and
`analytics.physical_plan_cache_entries = 4` in the session. The default
entry count is one. Entries share a 64 MiB budget and belong to the visible
segment catalog. Each execution creates fresh operators. On the 99,997,497-row
Oracle table, rotating through Q1, Q2, Q7 and Q20 produced 40 hits in 40
measured executions with four entries and zero with one entry. Warm Q1 fell
from 14.96 to 3.24 ms and Q2 from 25.96 to 9.74 ms. [Paired measurements](benchmarks/research/mixed-physical-plan-cache-oracle-100m-v1.json)

## Install

### Build from source

You need PostgreSQL 17 with development headers, Rust installed through
[rustup](https://rustup.rs/), a C/C++ build toolchain, Clang/libclang, pkg-config,
and OpenSSL development libraries. The repository selects its Rust toolchain
through `rust-toolchain.toml` and pins dependencies in `Cargo.lock`.

```sh
git clone https://github.com/justusepostgres/pg_lamina.git
cd pg_lamina

# Use the pg_config belonging to your PostgreSQL 17 installation.
export PGRX_PG_CONFIG_PATH=/usr/lib/postgresql/17/bin/pg_config

cargo build --release --locked
bash scripts/install-local.sh
```

The install command needs write access to PostgreSQL's library and extension
folders. If those folders require administrator privileges, run the install step
with `sudo`, explicitly passing the selected PostgreSQL installation:

```sh
sudo env PGRX_PG_CONFIG_PATH="$PGRX_PG_CONFIG_PATH" bash scripts/install-local.sh
```

On macOS with Homebrew PostgreSQL 17, use these settings before building:

```sh
export PGRX_PG_CONFIG_PATH="$(brew --prefix postgresql@17)/bin/pg_config"
export LIBCLANG_PATH=/Library/Developer/CommandLineTools/usr/lib
```

Connect to your database as a PostgreSQL superuser and enable the extension:

```sql
CREATE EXTENSION pg_analytics;
```

The project is named **pg_lamina**; its SQL extension name is `pg_analytics`,
and its functions are in the `analytics` schema. Install it in each database
where you want to use it. The current API requires a superuser.

### CloudNativePG

This ARM64 PostgreSQL 17 image passed a two-instance CloudNativePG switchover.
On 99,997,497 rows, all 43 ClickBench queries matched their native reference.
With one cached plan, the sum of warm query medians was 79.63 seconds for Lamina and
97.15 seconds for ClickHouse. Lamina won 8 of 43 queries. Its median per-query
latency was 2.16 times ClickHouse's. With sixteen cached plans the sum was
79.60 seconds. [Switchover verification](benchmarks/cnpg/mixed-physical-switchover-v1.json) · [Benchmark results](benchmarks/research/mixed-physical-plan-suite-oracle-assessment-v1.json)

```text
ghcr.io/justusepostgres/pg_lamina:17.11-mixed-physical-bf9df7e5@sha256:5b9d6e55b2275c38d45c730854364d73826287fe33fe780bab61051cca55a156
```

Set your CloudNativePG Cluster's `spec.imageName` to this image. The package is
private, so configure `spec.imagePullSecrets` with a registry credential that has
pull access. Schedule the cluster on ARM64 nodes, and enable `pg_analytics` in
your database after deployment.

See the [CloudNativePG deployment guide](infra/cnpg/README.md) for configuration
and upgrade details. The repository's cluster manifest includes test-environment
settings; adapt its namespace, storage, scheduling, and backup configuration to
your cluster.

## Convert an existing table

Conversion replaces the source table with an analytical table. It holds an
exclusive lock until the transaction ends, so schedule it during a maintenance
window. Allow disk space for the source, the converted data, and WAL during the
operation.

```sql
-- Example source table; use your existing table in its place.
CREATE TABLE public.events_source (
    event_id bigint,
    region text,
    amount double precision,
    occurred_at timestamp
);

INSERT INTO public.events_source VALUES
    (1, 'west', 25.0, '2026-01-01 10:00:00'),
    (2, 'east', 40.0, '2026-01-01 11:00:00'),
    (3, 'west', 15.0, '2026-01-02 09:00:00');

BEGIN;

SELECT analytics.convert_table('public.events_source', 'events');

-- Check the converted data before committing.
SELECT * FROM analytics.query('SELECT COUNT(*) AS row_count FROM events');

COMMIT;
```

After commit, `public.events_source` no longer exists. Use `ROLLBACK` instead of
`COMMIT` to discard the conversion and retain the source table.

The destination name, `events`, belongs to the analytical catalog; it is not a
PostgreSQL relation. Access it through `analytics.query`, rather than directly
with `SELECT ... FROM events` in PostgreSQL. Destination names must be lowercase
ASCII identifiers of at most 63 bytes.

The current source build reads PostgreSQL heap tuples in groups of 32 and copies
inline text directly into Arrow. On two 105-column, one-million-row ClickBench
heaps on Apple ARM64, median conversion time fell from 7.66 to 6.25 seconds
and from 8.37 to 7.14 seconds. Both readers produced identical SHA-256 hashes
for all eight stored segments on each heap. These timings cover conversion
with default storage options. Loading and sorting the source heap are separate
costs. The narrower controls ranged from 2.4% lower latency on a single integer
column to 4.4% higher latency on the small compressed-text fixture.
[Full-width conversion measurements](benchmarks/research/heap-tiled-inline-conversion-1m-shards-v1.json) · [Narrow controls](benchmarks/research/heap-tiled-inline-conversion-width-control-v1.json)

### Exact distinct counts on a text column

Source builds support an optional per-segment index for `COUNT(DISTINCT column)`.
To build it, set `analytics.distinct_column` to the source column name in the
conversion transaction. This example uses an existing heap named `page_views`.

```sql
BEGIN;
SET LOCAL analytics.distinct_column = 'searchphrase';
SELECT analytics.convert_table('public.page_views', 'views');
SELECT * FROM analytics.query('SELECT count(DISTINCT searchphrase) AS n FROM views');
COMMIT;
```

Conversion stores the index inside each WAL-logged Parquet segment. The index
adds storage and conversion work. A filtered count or a table with any missing
index uses the ordinary scan. Set `analytics.sealed_distinct = off` to measure
the ordinary scan on the same converted data. The pinned CNPG image includes this feature.

### Exact distinct counts on a leading integer sort key

Source builds of `analytics.convert_table_sorted` record the first value, last
value, and distinct count for each segment when the first sort key is a
PostgreSQL `smallint`, `integer`, or `bigint`. For example, converting with
`ARRAY['userid','eventtime']` enables the summary for `COUNT(DISTINCT userid)`.
The summary occupies 104 bytes per segment, in addition to the schema marker.
Queries skip NULLs and count a value shared by adjacent segments once.
Filtered counts, overlapping ranges, and older conversions use ordinary query
execution. Set `analytics.sealed_distinct = off` for a same-table comparison.

Source builds also summarize a leading text sort key. The conversion counts changes
between successive non-null strings in byte order, including across segment boundaries.
Each segment stores a 104-byte record with its count, ordinal, column identity, and
conversion identifier. New conversions enable this automatically. Earlier conversions
can still use their existing distinct index or scan.

On the full ClickBench search-phrase column, all three paths counted 6,019,103
distinct values in 99,997,497 rows. On one Oracle ARM worker, warm median Q6
latency was 4.85 ms with the summary, 2,537 ms for the same Lamina table with
the summary disabled, and 1,128 ms for ClickHouse on a single MergeTree part
ordered by phrase. Both engines used four workers and a 2 GiB query budget.
The one-column heap conversion took 482 seconds, and a warm summary query
read 79,352 bytes across 763 segments. [Q6 benchmark](benchmarks/research/sorted-text-count-oracle-100m-v1.json)

With equivalent preparation on the same Oracle worker, ClickHouse took 1.90 ms
to sum 763 stored distinct-count increments. A second ClickHouse query that
checked segment boundaries at read time took 3.97 ms. Both returned 6,019,103.
Building the ClickHouse boundary summaries from the sorted table took 6.39 s,
and materializing the increments took another 0.40 s. The 482 s Lamina
conversion time above includes sorting and writing the table itself.
[Prepared ClickHouse measurements](benchmarks/research/q6-native-prepared-oracle-100m-v1.json)

### Exact distinct counts on an unsorted integer column

Set `analytics.distinct_column` to a PostgreSQL `smallint`, `integer`, or
`bigint` column before converting the heap. This preserves the chosen row
order. Each segment stores its non-null distinct integers, partitioned by high
byte. At query time Lamina takes the union across the segments visible to the
statement, counting values shared by several segments once. Filtered queries,
missing indexes, and queries with insufficient workspace use the ordinary scan.

```sql
BEGIN;
SET LOCAL analytics.distinct_column = 'userid';
SELECT analytics.convert_table('public.hits_heap', 'hits');
COMMIT;
SELECT * FROM analytics.query('SELECT count(DISTINCT userid) FROM hits');
```

On a local ARM64 machine, a 99,997,497-row heap containing ClickBench UserID
converted into 763 segments totaling 429 MB. The index added approximately
175 MB. Warm Q5 took 143 ms with the index, 801 ms scanning the same table
with the index disabled, and 138 ms on an input-order ClickHouse MergeTree.
Each engine returned 17,630,976 users. These measurements used one column,
four workers and a 1.5 GiB query budget. [Full-scale timings](benchmarks/research/q5-integer-sets-batch-100m-mac-v1.json)

On a two-CPU Oracle CNPG primary with a 1 GiB query budget, indexed Q5 was
sensitive to the preceding query. Across three measured pairs, its median was
9.32 s immediately after an ordinary scan and 0.96 s immediately after
another indexed count. ClickHouse warm medians were 12.16 s on the input-order
MergeTree and 3.93 s using prepared distinct states. [CNPG samples and read volumes](benchmarks/cnpg/q5-int-sets-100m-v1.json)

### Exact bigint distinct counts on an existing conversion

For a converted table with repeated adjacent bigint values, enable the scan
optimization in the querying session. It works with existing segments and
requires no additional storage or table conversion.

```sql
SET analytics.distinct_run_filter = on;
SELECT * FROM analytics.query('SELECT count(DISTINCT userid) FROM hits');
```

For a single unfiltered bigint distinct count, Lamina samples each batch and
can pass one value from each consecutive run to the exact aggregate. Batches
containing nulls pass through in full. A usable sealed distinct index takes
precedence. The setting defaults to off.

On an unindexed 99,997,497-row ClickBench UserID projection in PostgreSQL 17,
the warm median fell from 802 ms to 480 ms. Both settings returned 17,630,976
users from the same 763 segments. The local ARM64 run used four workers and
a 1.5 GiB query budget. With the same IDs shuffled within each input file,
the median rose from 1.90 s to 1.95 s. [Shuffled input](benchmarks/research/q5-integrated-scan-run-permuted-100m-mac-v1.json) · [Paired scan timings](benchmarks/research/q5-integrated-scan-run-filter-100m-mac-v1.json)

On a two-CPU Oracle CNPG primary with a 1 GiB query budget, the same
unindexed query took 2.12 s with the filter and 3.65 s with it disabled.
Native ClickHouse took 11.39 s on a single-part input-order MergeTree in the
same pod. These are warm block medians for the one-column projection.
[CNPG settings and samples](benchmarks/cnpg/q5-run-filter-100m-v1.json)

### Earliest matching rows without changing the primary sort order

Source builds can store an additional timestamp and text ordering during conversion.

```sql
BEGIN;
SET LOCAL analytics.ordered_prefix_columns = '["eventtime","searchphrase"]';
SELECT analytics.convert_table('public.page_views', 'views');
COMMIT;

SELECT * FROM analytics.query($$
    SELECT searchphrase FROM views WHERE searchphrase <> ''
    ORDER BY eventtime, searchphrase LIMIT 10
$$);
```

Each segment keeps up to 32 earliest tuples, including duplicates, in a 2 KiB block.
For a supported ascending top-K query, Lamina compares the last winning tuple
with the earliest possible omitted tuple across all visible segments. When it
can prove the answer it returns the winning rows. Unsupported predicates, NULL
keys, and inconclusive bounds use the ordinary scan. The first eligible query
loads the summaries into a bounded backend-local cache. Source builds also support
tables above 1,024 segments by retaining the earliest qualifying rows for the
requested filter and limit. Smaller limits can reuse those rows in the same
snapshot. Limits above 1,024 rows use the ordinary scan. Check
`cache_usage.ordered_prefix` in `analytics.profile_query` to see which path ran.
Set `analytics.ordered_prefix = off` to measure the same table with ordinary scans.
For this feature on ARM64 PostgreSQL 17, set `spec.imageName` in your CNPG Cluster to the candidate below.

```yaml
spec:
  imageName: ghcr.io/justusepostgres/pg_lamina:17.11-ordered-prefix-79e5b1a6@sha256:60775a77aaaa65856b0b564ae4b025c4ecdd365e1e569010f45c9953aa0ddbc5
```


### Frequent values in a text column

Choose a text column during conversion to accelerate exact top-frequency queries.

```sql
BEGIN;
SET LOCAL analytics.frequency_column = 'searchphrase';
SELECT analytics.convert_table('public.page_views', 'views');
COMMIT;

SELECT * FROM analytics.query($$
    SELECT searchphrase, count(*) AS n FROM views WHERE searchphrase <> ''
    GROUP BY searchphrase ORDER BY n DESC, searchphrase LIMIT 10
$$);
```

Lamina samples the heap to choose up to 128 candidate values, then counts every
occurrence during conversion. Source builds sample individual rows and track the
remaining values in 4,096 hash buckets with eight counters per bucket. Each
segment stores the largest counter per bucket. This still bounds every value
in the bucket and can be merged with earlier segment summaries. If the tenth
candidate has a higher count than every residual bucket across the visible segments, the ten winners are exact. A tie
at that boundary, missing summaries, or an unsupported query triggers a scan.
The summary occupies 32 KiB within each indexed segment. Inspect
`exact_top_count.strategy` in `analytics.profile_query` for
`frequency_summary`. Use `SET analytics.frequency_summary = off` to time a scan
on the same table.

The [text distinct ARM64 image](infra/cnpg/image-text-distinct-v1.json) and
source builds also use this summary for top groups ranked by distinct users.

```sql
SELECT * FROM analytics.query($$
    SELECT searchphrase, count(DISTINCT userid) AS visitors
    FROM views WHERE searchphrase <> ''
    GROUP BY searchphrase ORDER BY visitors DESC, searchphrase LIMIT 10
$$);
```

Lamina counts distinct values for up to 32 candidate groups. Each omitted
group's row count bounds its distinct count. Lamina returns the restricted
result only if every winner exceeds the bound, and runs the full aggregate
when a tie or an incomplete summary leaves the result uncertain. The query
profile reports `text_frequency_distinct` when the proof succeeds.

The [ARM64 CNPG candidate](infra/cnpg/image-decoded-owner-v1.json) and source
builds can also store the distinct user IDs for frequent phrases. Set
`analytics.frequency_distinct_column = 'userid'` alongside
`analytics.frequency_column = 'searchphrase'` before converting the heap.
The distinct column must be a PostgreSQL `bigint`. When
`analytics.frequency_summary = on`, the reader merges the sets across segments
and uses them when the winners exceed the upper bound for omitted groups.
The query profile reports `frequent_group_distinct_sets` on this path.

On a CNPG primary with two CPUs, the top ten phrases by distinct users took
54.47 ms warm over 99,997,497 rows with the optional sets. Ordinary Lamina
frequency summaries took 2.15 s. ClickHouse took 9.64 s on the input-order
MergeTree, 6.48 s merging stored exact states, and 2.47 ms reading finalized
counts in rank order. Enabling the Lamina sets added 4,544,628 bytes and
36 seconds to conversion of the two-column heap. All 150 ordered results
matched across limits 1, 3 and 10. Timed queries used a 1 GiB limit in each
engine. ClickHouse used a 3 GiB limit to build its derived layouts after the
rollup exceeded 1 GiB. [CNPG timings and layout sizes](benchmarks/cnpg/q14-frequent-set-100m-v1.json)

Source builds also retain up to 32 exact candidate counts after merging the
sets for a visible table version. A later query can change the limit or output
aliases and reuse the counts. It still checks the omitted-group bound before
returning rows. The profile reports `distinct_counts_hit` when it reuses them.

On two full-width, one-million-row ClickBench partitions, warm Q14 latency
fell from 8.00 to 1.42 ms and from 12.91 to 1.30 ms. Each comparison used
the same converted segments with the previous and new readers. These are
PostgreSQL timings. [Partition 0](benchmarks/research/q14-indexed-sets-fullwidth-partition-0-v1.json) · [Partition 57](benchmarks/research/q14-indexed-sets-fullwidth-partition-57-v1.json)

New conversions also use the frequency column for ascending lexical top-N
queries on nonempty text.

```sql
SELECT * FROM analytics.query($$
    SELECT searchphrase FROM views WHERE searchphrase <> ''
    ORDER BY searchphrase LIMIT 10
$$);
```

Each newly indexed segment uses 1 KiB of its 32 KiB summary to retain up to
eight early strings, including duplicates. The executor can return up to 32
rows when the smallest possible omitted value across all visible segments is
at least as large as the last returned value. A longer string can contribute a
lower bound without being returned as a truncated result. Check
`exact_top_count.strategy` for `ordered_text_summary`. Older converted segments
continue to support frequency queries and use an ordinary scan for lexical order.

The following ARM64 PostgreSQL 17 image supports text and bigint frequency
queries, timestamp and text ordering, and opt-in grouped distinct counts.
A fresh CNPG cluster pulled the image, converted 300,000 heap rows and
checked all four summary and aggregation paths.

```yaml
spec:
  imageName: ghcr.io/justusepostgres/pg_lamina:17.11-tuple-deform-4c36d0a2@sha256:5d79272254f8226e954827647c1ce0d3c31edbe4334f376ddf80809b581585db
```

In development builds after the pinned CNPG release, for a three-key `GROUP BY` ordered by descending `COUNT(*)`, the experimental
`analytics.parent_bucket_topk` setting can reduce how many text values are
read. It accepts a leading bigint, a signed integer or a minute extracted from
a timestamp, and a text key. On first use it counts buckets of the first two
keys with a 24 MiB histogram. It then executes the requested grouping and
ordering on candidate rows. If the last winner could tie an excluded group,
it executes the full query. A backend can reuse the candidate predicate for
the same SQL, settings and visible catalog. The option defaults to off.

## Exact top counts for a signed integer column

Select a frequency column before converting the heap. The PostgreSQL 17 ARM64
image supports `smallint`, `integer`, and `bigint`. Use the pinned image in
the [CloudNativePG deployment guide](infra/cnpg/README.md#signed-integer-frequency-index).

```sql
BEGIN;
SET LOCAL analytics.integer_frequency_column = 'user_id';
SELECT analytics.convert_table('visits', 'visits');
COMMIT;

SELECT * FROM analytics.query($$
    SELECT user_id, count(*) AS visits FROM visits
    GROUP BY user_id ORDER BY visits DESC, user_id LIMIT 10
$$);
```

The [multi-column CNPG candidate](infra/cnpg/image-multi-frequency-v1.json) and source builds also accept a JSON array of up to eight distinct signed integer
columns. For example, set `analytics.integer_frequency_columns` to
`'["user_id","client_ip"]'` before conversion to accelerate independent top
counts on either column. Use one of the singular and plural settings per
conversion. Each additional column reserves 2,200 bytes per segment and uses
its own set of frequency counters during conversion.

With an integer frequency summary, source builds can answer a standalone
`COUNT(*)` from its row totals and `COUNT(column)` from its non-null total
when that column was summarized. The reader checks that the summary covers
every visible segment. Older segments without totals use ordinary aggregation.
A two-session check verified both counts across a repeatable-read transaction
and committed replacement of part or all of a conversion. [Snapshot checks](benchmarks/research/unfiltered-count-snapshot-v1.json)
On a local one-column conversion of all 99,997,497 ClickBench user IDs,
warm `COUNT(*)` through the PostgreSQL query function took 1.13 ms with
the new reader and 2.97 ms with the preceding reader on the same segments.
ClickHouse took 0.61 ms. PostgreSQL timings include planning and execution;
ClickHouse timings use server elapsed time. [Query entry-point measurements](benchmarks/research/unfiltered-count-entrypoint-local-100m-v1.json) · [Execution profiles](benchmarks/research/unfiltered-count-conversion-local-100m-v1.json)

Source builds can answer unfiltered `MIN` and `MAX` on one date or signed
integer column from exact Parquet row-group bounds. Enable both
`analytics.encoded_counts` and `analytics.direct_statistics` in the query
session. Existing converted tables need no new metadata. If any required
footer is unavailable or inexact, the ordinary plan runs. One column's bounds
can be reused within a backend while its catalog snapshot identity matches.
[Concurrent replacement checks](benchmarks/research/footer-extrema-snapshot-v1.json) · [CNPG image manifest](infra/cnpg/image-footer-extrema-v1.json) · [Two-instance switchover](benchmarks/cnpg/footer-extrema-switchover-v1.json)

On all 99,997,497 ClickBench UserIDs in a one-column conversion, a warm
`SELECT min(userid), max(userid)` through `analytics.query` took **1.09 ms**
with this path and **2.47 ms** with it disabled. Native ClickHouse took
**0.99 ms**. On two 105-column, million-row conversions, official Q7 over
`EventDate` took **0.68 and 0.66 ms** in the Lamina profiler, compared with
**0.84 and 0.94 ms** with the path disabled and **1.21 and 1.25 ms** in
ClickHouse. All comparisons use warm medians and server-side timings.
[100M public query timings](benchmarks/research/footer-extrema-entrypoint-local-100m-v1.json) · [Q7 partition 0](benchmarks/research/footer-extrema-fullwidth-hits_0-v1.json) · [Q7 partition 57](benchmarks/research/footer-extrema-fullwidth-hits_57-v1.json)

On Oracle, both full-width conversions contained 99,997,497 rows, 105 columns
and 763 segments. The following warm medians use 16 measured samples per
engine and layout. Q1 compares successive Lamina builds during a rotation of
four queries. Q7 compares the same binary with footer extrema disabled and
enabled during repeated executions of Q7.

| Query and layout | Lamina control | Lamina candidate | Native ClickHouse |
| --- | ---: | ---: | ---: |
| Q1, counter then search phrase | 14.84 ms | 3.19 ms | 1.12 ms |
| Q1, search phrase first | 17.23 ms | 3.19 ms | 1.15 ms |
| Q7, counter then search phrase | 2.60 ms | 2.81 ms | 1.53 ms |
| Q7, search phrase first | 2.87 ms | 2.88 ms | 1.57 ms |

The full-width Q7 benefit appeared on the first query in a fresh PostgreSQL
backend. Median first-use time fell from 635 to 394 ms and from 649 to 408 ms
on the two layouts. Both Lamina modes read approximately 42 MB on first use.
[Rotating Q1 controls and timings](benchmarks/research/unfiltered-count-conversion-fullwidth-oracle-100m-v1.json) · [Q7 enable/disable measurements](benchmarks/research/footer-extrema-fullwidth-oracle-100m-v1.json)

When a conversion configures both text and integer frequency columns, source
builds choose the candidates from a shared heap sample. On two one-million-row,
105-column ClickBench partitions with one text and eight integer summaries,
this reduced median conversion time from 6.79 to 6.53 seconds and from 7.48
to 7.07 seconds. Both builds converted the same heap in each trial. The
frequency counts and bounds matched across all twelve conversions.
[Partition 0](benchmarks/research/shared-frequency-conversion-partition-0-v1.json) · [Partition 57](benchmarks/research/shared-frequency-conversion-partition-57-v1.json)

Those runs used 96 MiB of PostgreSQL `work_mem`. At 4 MiB on partition 57,
the shared sample required more temporary-file I/O and the median change was
smaller, from 7.37 to 7.31 seconds. [Low-memory conversion](benchmarks/research/shared-frequency-conversion-low-memory-partition-57-v1.json)

Source builds also record exact positive and negative totals in the existing
integer summary space. With `analytics.encoded_counts = on` and
`analytics.frequency_summary = on`, unfiltered queries can combine
`SUM`, `COUNT`, and `AVG` on configured `smallint` and `integer` columns.
For example, a conversion configured with `["advengineid","resolutionwidth"]`
can answer `SELECT sum(advengineid), count(*), avg(resolutionwidth) FROM hits`
from the summaries. Older files and aggregates whose intermediate sums may
overflow or lose precision use the existing execution paths.

Lamina samples rows to choose up to 128 keys. During conversion it counts
each candidate and all NULLs exactly and distributes every remaining row into
one of 65,536 counters. The highest counter bounds the frequency of every
untracked key. A query uses the summary when its last returned count is
strictly greater than that bound. A tie at the boundary triggers ordinary
aggregation. Each segment reserves 2,200 bytes. The reader checks the
conversion identifier and ordinal of every visible segment before reusing
the result within that catalog snapshot.

The plan reports `integer_frequency_summary` and `residual_upper_bound` in
`analytics.profile_query`. Existing conversions without this index continue
to use the ordinary aggregator. Text and integer indexes can coexist on the
same table. For a narrow integer key, the query can also return projections
that widen the key to bigint and add or subtract a constant. The summary
path checks that the arithmetic fits for every possible input value.

Source builds also use the integer index for scalar filtered counts such as
`SELECT count(*) FROM visits WHERE user_id <> 0`. Equality uses the exact
frequency of the requested key. Inequality subtracts that frequency from
the non-NULL row total recorded at conversion. An older index can derive
this total when it accounts for every key. When the index cannot prove the
answer, pg_lamina executes the filter normally. The profile identifies this
path as `integer_frequency_filtered_count`.

### Top counts grouped by a second column

With a frequency summary for a bigint column such as `user_id`, Lamina can also accelerate
`GROUP BY user_id, search_phrase ORDER BY count(*) DESC LIMIT 10` on previously converted data.
Each user's total bounds the count of every phrase for that user. Lamina counts groups for
up to 32 frequent keys and accepts the result only when the last winning count strictly
exceeds the bound for every omitted key. Otherwise it runs the full aggregation.
The query profile names this path `integer_subgroup_frequency`.

On the same 99,997,497-row, 105-column dataset and ARM64 CNPG pod, original ClickBench Q17
took 1.33 s in Lamina and 21.79 s in native ClickHouse. Both engines had a 1.5 GiB
query budget. These are medians of the last three of five executions, with every returned
group and count checked. [Full-width Q17 results](benchmarks/research/q17-subgroup-frequency-cnpg-100m-v1.json)

### Query parallelism

Source builds accept `SET analytics.query_workers = 2` to run analytical operators
with two worker threads and a target of two partitions. The default is four.
Each concurrent analytical query gets its own workers and execution-memory budget.
The setting can be changed per session on a CNPG cluster to suit its CPU limit.

### Wide chronological queries

Source builds support the experimental session setting `analytics.timestamp_window = on`.
For eligible wide queries with a literal LIKE filter and a small ascending timestamp limit,
Lamina first finds the timestamp cutoff using a narrow scan. The wide scan keeps all rows
tied at that timestamp and handles NULLs before applying the requested order and limit.

On a converted 99,997,497-row table with 105 columns, Q24 took 1.54 s warm with the setting
enabled, 30.69 s with it disabled, and 2.40 s in native ClickHouse. The first executions took
44.48 s, 35.21 s, and 7.56 s respectively. Every ordered field matched in all five runs.
The setting defaults to off. [Full-scale on/off measurements](benchmarks/research/q24-integrated-window-cnpg-100m-v1.json)

## Limited groups on existing columnar tables

With `SET analytics.integer_prepass = on`, Lamina can use exact Parquet
row-group minima already present in a converted table to answer queries such as

```sql
SELECT user_id, phrase, count(*)
FROM visits
GROUP BY user_id, phrase
ORDER BY user_id ASC NULLS LAST, phrase
LIMIT 10;
```

Ten distinct minima prove that at least ten groups exist at or below the
largest of those values. Lamina applies that upper bound before grouping and
counts every row of each retained group. An unordered limit can use the same
proof because any ten complete groups satisfy it. This path supports a leading
`bigint` group key and limits up to 64. Filters, insufficient distinct minima
and incompatible orderings use ordinary execution. The query profile records
`integer_prepass.strategy = group_key_minima`, the cutoff, and the number of
files skipped. Files with missing or incomplete minimum statistics stay in
the scan.

## Exact distinct counts by group

For a converted table with an integer group key and a bigint value, the
following session setting enables a specialized aggregate. It works on
existing conversions and requires no additional index.

```sql
SET analytics.grouped_distinct_lists = on;
SELECT * FROM analytics.query($$
    SELECT region_id, COUNT(DISTINCT user_id) AS n
    FROM views GROUP BY region_id ORDER BY n DESC, region_id LIMIT 10
$$);
```

A supported scan reports the number of rows and groups under
`cache_usage.grouped_distinct_lists` in `analytics.profile_query`.
Filtered scans, mixed aggregates and queries that exceed the operator's memory
reservation use the ordinary executor. The setting defaults to off.

Source builds can also prepare one integer group column and one bigint
distinct-value column during conversion. Applications keep using the same
grouped count. For example, configure an existing heap before converting it:

```sql
BEGIN;
SET LOCAL analytics.grouped_distinct_pairs = '["region_id","user_id"]';
SELECT analytics.convert_table('public.views', 'views');
COMMIT;
SELECT * FROM analytics.query($$
    SELECT region_id, count(DISTINCT user_id) AS n
    FROM views GROUP BY region_id ORDER BY n DESC, region_id LIMIT 10
$$);
```

Each columnar segment stores its distinct pairs alongside its ordinary columns.
The reader merges users across segments, including users present in more than
one segment. A group containing only NULL users returns zero. Matching
unfiltered counts use the prepared data automatically. Filters on source rows
and aggregates that need row multiplicity can still read the ordinary columns.
Set `analytics.use_grouped_distinct_pairs = off` to compare the same query on
the same table. A successful prepared read reports `prepared_pairs` under
`cache_usage.grouped_distinct_lists`.

## Query your data

Pass analytical SQL to `analytics.query`. Each result row is returned as JSONB.

```sql
SELECT * FROM analytics.query($$
    SELECT region, COUNT(*) AS event_count, SUM(amount) AS total
    FROM events
    GROUP BY region
    ORDER BY total DESC
$$);
```

You can filter, aggregate, and join converted tables. Analytical SQL follows
DataFusion SQL semantics, which can differ from PostgreSQL SQL. Queries are
read-only and return at most 10,000 rows; use aggregation or `LIMIT` for larger
result sets.

List converted tables:

```sql
SELECT name, row_count, created_at
FROM analytics.tables
ORDER BY name;
```

Inspect a query plan:

```sql
SELECT * FROM analytics.query($$
    EXPLAIN SELECT region, SUM(amount) FROM events GROUP BY region
$$);
```

## Configure conversion and queries

For a table that benefits from a known sort order, use sorted conversion instead
of `convert_table`:

```sql
SELECT analytics.convert_table_sorted(
    'public.raw_events',
    'ordered_events',
    ARRAY['occurred_at', 'event_id']
);
```

Sort keys are exact source column names or text columns derived during conversion
with `analytics.regexp_replace_columns`. Sorting is ascending with nulls last.
Sorted conversion also replaces the source table and may require extra time and
temporary disk space.

For text columns frequently queried by byte length, conversion can add a
named integer column to the analytical table. For example, this stores the
UTF-8 byte length of each URL and preserves nulls:

```sql
BEGIN;
SET LOCAL analytics.byte_length_columns = '{"url":"url_bytes"}';
SELECT analytics.convert_table('public.raw_hits', 'hits');
COMMIT;
```

Queries can still use `octet_length(url)` and comparisons with the empty
string. Direct scans can read `url_bytes` for those expressions and skip
the URL data when no other expression needs it. The added column is also
visible in `SELECT *`.

For reports that group nonempty text lengths by an integer key, conversion
can store the byte sum and count for each group inside each Parquet segment.

```sql
BEGIN;
SET LOCAL analytics.grouped_byte_lengths = '["counterid","url"]';
SELECT analytics.convert_table('public.raw_hits', 'hits');
COMMIT;

SELECT * FROM analytics.query($q$
    SELECT counterid, avg(octet_length(url)) AS avg_bytes, count(*) AS visits
    FROM hits WHERE url <> ''
    GROUP BY counterid HAVING count(*) > 100000
    ORDER BY avg_bytes DESC, counterid LIMIT 25
$q$);
```

The grouping key must be a PostgreSQL `integer`. Each segment reserves a
2,578-byte header. Up to 128 qualifying keys, including a NULL key, fit inline.
Source builds can summarize 129–8,192 keys by appending 20 bytes per key to
the same segment. Existing inline summaries remain readable. Previously
converted segments that omitted a summary continue to use the scan path.
Readers that predate the larger format also scan when they encounter it.

Lamina combines summaries when every segment has one, the whole table has at
most 8,192 qualifying keys, and byte totals fit the exact precision bound.
Toggle `analytics.use_grouped_byte_lengths` to compare both paths on the
same converted table.

On Oracle CloudNativePG with two CPUs and a 1 GiB query budget, the configured
Q28 aggregate on 99,997,497 rows took 13.4 ms warm. Scanning the same table
took 6.33 s. ClickHouse on the same pod took 38.0 ms with a prepared aggregate
projection and 1.01 s scanning the input-order MergeTree. The trial checked every
returned group and used a two-column heap. [Full-scale CNPG comparison](benchmarks/cnpg/q28-grouped-lengths-100m-v1.json)

On a 105-column heap converted in search-phrase order, 297 of 763 segments
needed the larger summary. Their records added 4.86 MB. Q28 took 44 ms warm
with summaries and 3.89 s scanning the same Lamina table. On the same Oracle
worker, ClickHouse took 568 ms on its search-phrase-ordered MergeTree and
3.22 ms on a separately prepared aggregate table. The 40 executions across
the two Lamina builds, scan, and ordinary ClickHouse all matched the reference,
as did ten reads from the prepared aggregate. [Full-width Q28 comparison](benchmarks/research/q28-overflow-sorted-oracle-100m-v1.json)

If the same workload also ranks integer keys by frequency, set
`analytics.integer_frequency_column` to the key name in that conversion
transaction. For example, `SET LOCAL analytics.integer_frequency_column = 'clientip'`
adds an IP frequency summary alongside the URL lengths. The engine can answer a
top-IP query from this summary when it can prove the requested ranks are exact.

Source builds can also compute a recurring grouping key as the conversion
cursor reads an existing heap. Each JSON property names a new text column.
Its array supplies the source text column, PostgreSQL regular expression, and
replacement. This example keeps the original referrer and adds `ref_key`.

```sql
BEGIN;
SET LOCAL analytics.regexp_replace_columns =
  $json${"ref_key":["referer","(?s)^https?://(?:www[.])?([^/]+)/.*$","\\1"]}$json$;
SELECT analytics.convert_table('public.raw_hits', 'hits');
COMMIT;

SELECT * FROM analytics.query(
  'SELECT ref_key, count(*) AS visits FROM hits GROUP BY ref_key'
);
```

The conversion uses PostgreSQL's three-argument `regexp_replace`. NULL inputs
remain NULL and unmatched strings retain their original value. Query the stored
column by name to reuse the result. Q29's stored host key agreed with the
query-time expression on all two million rows checked across two ClickBench
partitions. Other expressions can differ under the two engines' regex rules.
For example, replacing `a|ab` with `X` in `ab` yielded `X` during conversion
and `Xb` during analytical execution. [Row-by-row comparison](benchmarks/research/q29-stored-expression-equivalence-v1.json)

For reports that discard small groups with `HAVING count(*) > N`, source builds can
also summarize counts, total byte lengths, and minimum strings. Set
`analytics.frequent_text_lengths` to `'["ref_key","referer"]'` in the same
conversion transaction as the regular-expression setting above. For example:

```sql
SELECT * FROM analytics.query($query$
  SELECT ref_key, count(*) AS visits, avg(octet_length(referer)) AS mean_bytes,
         min(referer) AS first_referrer
  FROM hits WHERE referer <> ''
  GROUP BY ref_key HAVING count(*) > 100000
  ORDER BY mean_bytes DESC, ref_key LIMIT 25
$query$);
```

Conversion reserves 32 KiB in each segment for frequently occurring keys and
counts of the remaining keys in 1,024 hash buckets. The executor combines
these counts across visible segments. If any omitted key could pass the
threshold, or a segment's summary exceeded its space, it scans the original
rows. `analytics.use_grouped_byte_lengths = off` runs the same query without
summaries.

On an Oracle ARM64 conversion of 99,997,497 referrers, the stored-key query
above took **31.8 ms warm** using summaries and **36.14 s** scanning the same
segments. The first summary query took 10.54 s. ClickHouse took **12.55 s**
grouping by its materialized key and **13.34 s** evaluating the expression.
All 40 executions reproduced the native top 25. Converting the PostgreSQL heap
took 25.7 minutes. These measurements cover the referrer column and its stored
key. A separate experiment providing precomputed aggregate states to ClickHouse
measured **39.3 ms** warm for that layout.
[Embedded summary measurements](benchmarks/research/q29-embedded-having-oracle-100m-v1.json) · [ClickHouse aggregate-state comparison](benchmarks/research/q29-wal-summary-oracle-100m-v1.json)

Choose compression before converting a table:

```sql
SET analytics.storage_compression = 'zstd'; -- default; 'lz4' is also supported
SET analytics.column_compression = '{"region":"lz4"}'; -- optional overrides
```

Compression changes apply to new conversions. They do not rewrite existing data.
Use `RESET analytics.column_compression` to clear column overrides.

In development builds after the pinned CNPG release, to give a frequently scanned text column a larger dictionary during conversion,
set its limit in KiB. Unlisted columns use `analytics.dictionary_limit_kb`.
A larger limit can retain repeated strings in dictionary encoding at the cost
of additional writer memory.

```sql
SET LOCAL analytics.column_dictionary_limit_kb = '{"referer":16384}'; -- inside the conversion transaction
```

Signed integer columns can use a specific Parquet encoding during conversion.
For example, the following setting stores `userid` as fixed-width integers
and stores `sequence_number` as packed differences between consecutive values.
Compression still applies to both columns.

```sql
SET analytics.integer_encodings = '{"userid":"plain","sequence_number":"delta"}';
```

The setting accepts `smallint`, `integer`, and `bigint` columns. Omit a column
to keep the writer's dictionary policy. Use `RESET analytics.integer_encodings`
to restore the default for subsequent conversions.

For equality and IN lookups on existing data, source builds can write a Parquet
Bloom filter for each row group in selected columns. Set the columns in the
conversion transaction. The reader skips groups where the filter proves that
a value is absent and checks qualifying rows normally.

```sql
BEGIN;
SET LOCAL analytics.bloom_columns = '["userid"]';
SELECT analytics.convert_table('public.page_views', 'views');
COMMIT;
```

On 99,997,497 input-order ClickBench UserIDs, Q20 returned the same four rows
in 89.86 ms with ordinary segments and 28.70 ms with the Bloom filter. Segment
storage rose from 253.81 MB to 290.61 MB. In the matching warm native
ClickHouse test, an input-order MergeTree took 67.43 ms, its Bloom-indexed
variant took 8.87 ms. With both tables physically sorted by UserID, Lamina took
13.93 ms and ClickHouse took 0.74 ms. Each
engine used four workers on Apple ARM64. [Conversion and lookup measurements](benchmarks/research/q20-parquet-bloom-integrated-100m-v1.json), [sorted Lamina measurements](benchmarks/research/q20-pg-sorted-100m-v1.json)
and [ClickHouse layouts](benchmarks/research/q20-clickhouse-persistent-layouts-100m-v1.json).

Set the tracked execution-memory budget for subsequent queries in your session:

```sql
SET analytics.memory_limit_mb = 2048;
```

The default is 256 MiB. This controls the analytical execution pool, not total
PostgreSQL process memory; account separately for PostgreSQL, caches, and output.

Repeated selective scans can retain decoded columns in the PostgreSQL session
that issued the query. For example, to divide 2 GiB between query execution
and retained selections on a build with the configurable cache:

```sql
SET analytics.condition_cache = on;
SET analytics.row_selection_cache = on;
SET analytics.decoded_selection_cache = on;
SET analytics.memory_limit_mb = 1760;
SET analytics.decoded_selection_cache_mb = 256;
```

The example leaves 32 MiB for the default row-selection cache. The
decoded-selection cache is opt-in and defaults to a 64 MiB budget per
backend. During capture, it reserves space for building each batch. Once the
batch is complete, it releases the unused reservation and charges for the
compact arrays and their overhead while readers hold them.
Set its budget to zero to release cached selections on the next
analytics query. PostgreSQL, Parquet metadata, and query output use additional
memory. Existing converted tables can use these settings immediately.

Source builds charge decoded file selections against this byte budget, including
selections still held by a reader after eviction. On the 99,997,497-row
SearchPhrase projection, twelve shuffled filters each returned a count and a
minimum. The first pass took 4.67 s. After two warmup passes, the median time
for all twelve queries was 66 ms, compared with 1.49 s with the previous
4,096-entry limit and 3.16 s for ClickHouse. The new build retained selections
for 9,137 file/predicate pairs. Both Lamina builds had 512 MiB for decoded
selections. All 360 query results matched. [Timings and settings](benchmarks/research/decoded-owner-budget-mixed-100m-v1.json)

Source builds and the [ARM64 PostgreSQL 17 candidate image](infra/cnpg/image-selection-budget-v1.json)
support `analytics.row_selection_cache_mb` for the row positions retained by
completed filters. The default is 32 MiB per backend.
Setting it to zero releases resident selections on the next analytics query.
This budget is separate from both the decoded-column cache and the query
execution pool.

On 99,997,497 ClickBench search phrases, six rotating substring counts took
2.53 s on their first pass with a 128 MiB row-selection budget. Later passes
took 28 ms for all six counts together. With the default 32 MiB, later passes
took 2.47 s. Both configurations allocated 512 MiB across row selections and
query execution. Native ClickHouse took 2.45 s for the six counts with its
condition cache enabled and its query result cache disabled. These timings
measure repeated filters in a single session on the one-column projection.
Adding `min(searchphrase)` to each count required reading the matching text.
That six-query cycle took 2.89 s at 32 MiB and 2.42 s at 128 MiB. ClickHouse
took 2.64 s with its condition cache enabled. [Filtered counts](benchmarks/research/selection-budget-mixed-contains-100m-v1.json) · [Filtered counts with text minima](benchmarks/research/selection-budget-mixed-minimum-100m-v1.json)

On a CNPG PostgreSQL 17 primary with two workers and a 1 GiB engine budget,
Q20 over 99,997,497 UserIDs took 324.26 ms after ordinary conversion,
119.43 ms with a UserID Bloom filter, and 35.23 ms after sorting by UserID.
Matching native ClickHouse layouts on the same pod took 314.77, 55.50 and
1.95 ms. All 480 executions matched the reference results. The Bloom filter
added 37.21 MB across 763 segments and increased conversion time from 158
to 202 seconds. [CNPG layout comparison](benchmarks/cnpg/q20-point-bloom-100m-v1.json)

The [ARM64 file-ordering candidate](infra/cnpg/image-certificate-recency-v1.json)
supports `SET LOCAL analytics.use_file_ordering = off`
inside a transaction. For a table converted with `convert_table_sorted`, this
lets the planner use unordered scans and reuse predicate selections. The setting
defaults to `on`, so queries such as an ordered LIMIT can take advantage of the
stored order. SQL ORDER BY applies in either mode.

On one million rows sorted by SearchPhrase, warm Q22 took 7.23 ms with the
default and 1.55 ms with the setting off. Q23 took 14.97 ms and 1.67 ms,
respectively. An ordered LIMIT favored the default at 2.75 ms versus 3.25 ms.
All three queries used the same stored segments and extension binary.
[Measurements and native ClickHouse controls](benchmarks/research/phrase-order-integrated-control-v1.json)

Source builds retain up to 32 exact integer key sets per visible catalog when
`analytics.integer_prepass` and `analytics.integer_prepass_cache` are enabled.
The 1 MiB budget is shared across live catalog generations in each backend.
This lets grouped top-count queries reuse their own key sets when they alternate
in a session. On ClickBench partition 57 with one million rows and the
prepass threshold set to zero, warm Q32 fell from 24.55 to 12.90 ms and Q33
from 32.44 to 6.84 ms relative to the single-entry implementation.
[Paired timings and cache telemetry](benchmarks/research/q32-q33-certificate-recency-partition-57-v1.json)

On the original 99,997,497-row, 105-column Oracle table, alternating Q32 and
Q33 in the same backend took 144.48 ms and 940.75 ms with the multi-entry
cache. The single-entry build took 1,680.63 ms and 10,846.77 ms. Native
ClickHouse took 1,023.44 ms and 16,554.39 ms on the same worker. Both
certificates together used 4,519 bytes. Each median covers six measured
executions in two sessions and every result matched native ClickHouse.
[Full-width alternating-query comparison](benchmarks/research/q32-q33-certificate-recency-100m-v1.json)

Integer-key discovery partitions its temporary hash table so it can grow one
part at a time. On a separate 99,997,497-row Oracle conversion, with a
1,696 MiB execution pool, the previous build fell back on all six Q33
executions. With partitioned discovery, the first query in each session took
13.40 s on median and repeats took 0.99 s. The corresponding medians were
28.66 s and 22.91 s on the previous build, and 16.85 s and 16.02 s on native
ClickHouse with a 2,048 MiB query budget. All 24 outputs matched the
deterministically ordered ClickHouse top ten across both execution-pool sizes.
At 1,792 MiB, repeat latency was about one second on both Lamina builds.
[Full-width Q33 timings, memory settings and execution paths](benchmarks/research/q33-sharded-discovery-oracle-100m-v1.json)

## Supported data and migration behavior

- Supported types: `boolean`, `smallint`, `integer`, `bigint`, `double precision`,
  `text`, `varchar`, `char`, `date`, and `timestamp without time zone`.
- `numeric`, `timestamptz`, arrays, domains, and infinite dates/timestamps are not
  supported. Convert unsupported columns explicitly before migration.
- Sources must be ordinary logged heap tables. Partitioned, inherited,
  temporary, and unlogged tables are not supported.
- Conversion does not transfer indexes, constraints, triggers, permissions, or
  defaults. Dependencies that prevent dropping the source cause conversion to
  fail and roll back.
- Converted tables are read-only through the public API. Inserts, updates, and
  deletes are not currently available for analytical tables.

## Upgrade and back up

For an existing 0.1.0 installation, install the updated library and SQL files,
then update the extension in each database:

```sql
ALTER EXTENSION pg_analytics UPDATE TO '0.2.0';
```

The SQL upgrade adds sorted conversion without rewriting existing converted
data. When replacing a loaded library, restart the affected PostgreSQL instances
or follow your cluster's rolling-upgrade procedure so backends use the new binary.

Use PostgreSQL backup and restore tools for converted data. Install compatible
extension files on restore targets and replicas before using them. For
CloudNativePG backup and recovery setup, see the
[deployment guide](infra/cnpg/README.md).
