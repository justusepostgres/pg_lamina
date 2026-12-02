# Reproducing the phrase and phone model layout

The Oracle trial used PostgreSQL 17 on ARM64, four CPUs and a 16 GiB container limit. Its original PostgreSQL heap had 99,997,497 rows and 105 ClickBench columns. Start with a loaded, logged ClickBench heap in a database with the extension installed. Connect as a PostgreSQL superuser.

The following command converts the named heap. At commit the source heap is dropped and the analytical table becomes available through `analytics.query`. Allow enough disk space for the heap, index, columnar segments and WAL to coexist during conversion.

```sh
psql "$DATABASE_URL" -X -v source=public.hits -v destination=hits \
  -f benchmarks/clickbench/profiles/phrase-model-convert.sql
```

Load the query settings in the same session that executes the workload. For example, this command counts distinct users by region.

```sh
psql "$DATABASE_URL" -X -v ON_ERROR_STOP=1 \
  -f benchmarks/clickbench/profiles/phrase-model-query.sql \
  -c "SELECT * FROM analytics.query('SELECT regionid, COUNT(DISTINCT userid) AS users FROM hits GROUP BY regionid ORDER BY users DESC, regionid LIMIT 10')"
```

Conversion adds a visible derived column named `ref_key`. The benchmark's Q24 projects the original 105 columns. The timed Q29 applies its original expression to the referrer. The complete SQL for both engines, query order, settings and per-execution measurements are in the [three-engine trial](../../research/phrase-model-wide-43-oracle-100m-v1.json.gz) and the [published reader replay](../../research/q10-pair-runs-paired-three-engine-oracle-100m-v1.json.gz).

The conversion settings and sort order are specific to this workload. Replaying the two SQL files on two separate full-width million-row shards reproduced the reference answers for all 43 queries on each shard. [Profile verification](../../research/phrase-model-profile-validation-v1.json)

## Adding a summary after conversion

The phone-model recipe reads the existing analytical table and publishes exact distinct-user counts at model and brand/model granularity in one transaction. It requires at most 10,000 output groups. Use the resulting table when a point-in-time summary suits the query.

```sh
psql "$DATABASE_URL" -X -v source=hits -v destination=phone_model_counts \
  -f benchmarks/clickbench/projections/phone-model-counts.sql
```

On the full Oracle table, all 467 groups matched across engines. Two builds took 2.00 and 4.76 s in Lamina, 0.31 and 0.33 s in ClickHouse, and 27.17 and 10.94 s in compressed TimescaleDB. Lamina published columnar segments, ClickHouse created a MergeTree, and TimescaleDB wrote a temporary heap. [Full-width projection measurements](../../research/phone-postconversion-grouping-sets-oracle-100m-v1.json)

## Where ClickHouse still leads

Ranked by excess warm latency in milliseconds, the 16 queries were Q29 (+2365), Q10 (+1390), Q24 (+582), Q31 (+392), Q4 (+292), Q26 (+64), Q11 (+57), Q43 (+54), Q12 (+29), Q20 (+22), Q41 (+21), Q42 (+11), Q39 (+3), Q2 (+3), Q7 (+2) and Q1 (+2). The first three account for 82% of the total gap. [Paired suite timings](../../research/q10-pair-runs-paired-three-engine-assessment-v1.json)

- **Q29.** Referencing the stored referrer key directly reduced warm latency from 9042 ms to 37 ms. The expression and stored key matched across all 99,997,497 rows. Existing segment summaries could answer the grouped query. ClickHouse took 6464 ms with the expression and 6338 ms with the stored key. [Stored-key query](q29-stored-key.sql)
- **Q10.** Computing regional metrics and distinct users separately reduced 2768 ms to 1772 ms. Preparing the 9040 regional metric rows took 1.71 seconds and reduced subsequent reads to 679 ms with live distinct-user counts. ClickHouse took 1467 ms on the original and 770 ms with prepared metrics. Refresh the summary when the input changes. [Regional metrics query](q10-region-metrics.sql)
- **Q24.** The original wide top-ten query took 644 ms against 150 ms. Restricting candidates to the first five minutes raised latency to 1147 ms. The next experiment should rank timestamp and row location first, then fetch the 105 fields for the winners.
- **Q31 and Q26.** Filter and batch-size changes did not improve Q31's 858 ms baseline. Profile the filtered group aggregation next. Declaring file order reduced Q26 from 61 ms to 48 ms, still above ClickHouse's 4 ms.

These targeted measurements use the converted table and published reader from the full suite. The Q29 and prepared Q10 timings require explicit query changes. The full-suite score uses the original queries. [Probe measurements and validation methods](../../research/clickbench-gap-probes-oracle-100m-v1.json)
