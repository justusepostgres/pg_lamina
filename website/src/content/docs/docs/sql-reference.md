---
title: SQL Reference
description: Heap conversion, auto-reconciliation, Parquet ingestion, native queries, profiling, and catalog discovery.
---

## Native SQL interface

| Function | Purpose |
| --- | --- |
| `lamina.convert_table(source, destination)` | Transactionally convert a PostgreSQL heap table into columnar parts and attach change-tracking triggers. |
| `lamina.convert_table_sorted(source, destination, sort_keys)` | Convert a PostgreSQL heap table sorted ascending (`NULLS LAST`) by `sort_keys` with sparse primary-key indexing. |
| `lamina.reconcile_table(destination)` | Immediately reconcile pending heap changes (`INSERT` incremental flush, or atomic rebuild on `UPDATE`/`DELETE`/`TRUNCATE`). |
| `lamina.reconcile_all()` | Reconcile all dirty heap-backed tables in the current database. |
| `lamina.flush_table(destination)` | Alias for `lamina.reconcile_table(destination)`. |
| `lamina.append_table(source, destination [, cleanup])` | Append rows from a schema-compatible heap table as new columnar part(s) and apply `'drop'`, `'truncate'`, or `'keep'`. |
| `lamina.compact_table(destination)` | Rebuild a linked heap-backed table into clean sorted columnar part(s). |
| `lamina.ingest_parquet(path, destination [, sort_keys, schema_table])` | Read local Parquet input and register the resulting columnar parts. |
| `lamina.query(sql)` | Execute a supported analytical query and return JSONB rows. |
| `lamina.explain(sql)` | Return the execution path (`fast_path` vs `generic`), part/granule pruning counts, and projection usage. |
| `lamina.profile_query(sql)` | Execute and profile a query. |
| `lamina.create_foreign_table(lamina_table [, schema, name])` | Create a typed `lamina_fdw` foreign table so BI tools and non-superuser roles can query with standard PostgreSQL types. |
| `lamina.set_partition_by(table_name, expr)` | Partition a columnar table (e.g. `toYYYYMM(occurred_at)`) with pre-open partition pruning and lifecycle helpers (`list_partitions`, `drop_partition`, `compact_partition`). |
| `lamina.create_projection(table_name, name, sql [, sort_keys])` | Create an incrementally maintained rollup or sorted projection (`list_projections`, `refresh_projection`, `drop_projection`). |

## ClickHouse SQL dialect

`lamina.query` defaults to `lamina.sql_dialect = 'clickhouse'` (session-settable to `'postgres'`).

- **Clauses:** `PREWHERE`, `GROUP BY ALL`, `ORDER BY ALL`, `WITH TOTALS`, `ROLLUP`, `LIMIT n BY ...`, `LIMIT offset, count`, `SETTINGS ...`, `FORMAT ...`, and `NULLS LAST` default ordering.
- **Aggregates:** `count()`, `-If` combinators (`countIf`, `sumIf`, `avgIf`, `uniqIf`, ...), HyperLogLog `uniq` / `uniqCombined` / `uniqHLL12`, `uniqExact`, reservoir-sampled `quantile(p)(x)` / `median`, `quantileExact`, `any` / `anyLast`, `argMin` / `argMax`, `stddevPop` / `stddevSamp` / `varPop` / `varSamp`.
- **Temporal & scalar functions:** `toStartOfSecond/Minute/FiveMinutes/TenMinutes/FifteenMinutes/Hour/Day/Week/Month/Quarter/Year/Interval`, `toMonday`, `toYYYYMM`, `toYYYYMMDD`, `toDate`, `toDateTime`, `dateDiff`, `addDays` / `subtractHours`, `empty` / `notEmpty`, `length` (byte length) / `lengthUTF8`, `multiIf`, URL functions (`domain`, `domainWithoutWWW`, `path`, `queryString`), regex (`match`, `extract`, `replaceRegexpAll`), and float `/` division.
- **Dialect differences:**
  - `clickhouse` (default): `/` performs floating-point division (`5 / 2 = 2.5`), `length(s)` returns byte length, `ORDER BY` defaults to `NULLS LAST`, and empty `sum()` returns `0`.
  - `postgres`: `/` performs integer division on integers (`5 / 2 = 2`), `length(s)` returns character length, `ORDER BY DESC` defaults to `NULLS FIRST`, and empty `sum()` returns `NULL`.

```sql
-- Idiomatic ClickHouse query (default dialect)
SELECT * FROM lamina.query($$
    SELECT
        toStartOfDay(occurred_at) AS day,
        count()                   AS total,
        countIf(amount > 100)     AS high_value,
        uniq(user_id)             AS approx_users,
        quantile(0.95)(amount)    AS p95
    FROM events
    PREWHERE notEmpty(region)
    GROUP BY ALL
    WITH TOTALS
    ORDER BY day ASC
$$);

-- Switch to PostgreSQL dialect for the current session
SET lamina.sql_dialect = 'postgres';
```

These functions require a PostgreSQL superuser. For `ingest_parquet`, the optional schema table provides column definitions and `path` is resolved by the PostgreSQL server.

`profile_query` executes the query and returns a JSONB object with `engine` (`native_v2`), `execution_mode` (`"bgworker"` or `"in_process"`), `elapsed_ms`, `phases_ms.catalog`, `phases_ms.execute`, `row_count`, and `rows`. The row count describes the returned result.

Use `lamina.tables` for table names and row counts, `lamina.parts` for part paths and granule counts, and `lamina.sync_state` for pending inserts, rebuild flags, and last reconciliation timestamps. Deleting a row from `lamina.tables` automatically drops its source triggers, delta table, and part files on commit. See the [quick start](../quick-start/) for complete examples.
