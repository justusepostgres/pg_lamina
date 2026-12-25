---
title: Configuration & Tuning
description: Worker, reconciliation, and storage settings for the native engine.
---

## Worker and storage settings

`lamina.sql_dialect` accepts `'clickhouse'` (default) or `'postgres'` (`USERSET`). Controls SQL parsing, ClickHouse idiom normalization (`PREWHERE`, `LIMIT offset, count`, `count()`, `toStartOf*`, `empty`/`notEmpty`), and dialect-specific semantics (`/` float vs integer division, `length()` byte vs character length, `NULLS LAST` default ordering, and empty `sum()` behavior).

`lamina.generic_max_memory_mb` (`USERSET`) caps per-query memory used by the general vectorized evaluator (`exec_v2::generic`) for hash joins, high-cardinality aggregations, window buffers, and sorts.

`lamina.query_workers` accepts 0–256. Zero selects parallelism automatically. The persistent Rayon pool is sized from available CPUs, capped at 32 threads. Parquet ingestion caps explicit worker counts at 32 and its automatic selection at 16.

`lamina.reconcile_interval_ms` accepts 0–3600000 (default `1000`, `SIGHUP`). It controls how often the `pg_lamina reconciler` background worker checks for dirty heap-backed tables and spawns a dynamic SPI worker per database. Set `0` to disable background reconciliation and call `lamina.reconcile_table(...)` or `lamina.reconcile_all()` manually.

The columnar writer chooses column encodings and compression automatically. Inspect effective settings after loading the extension library in the session.

```sql
SELECT name, setting FROM pg_settings WHERE name LIKE 'lamina.%';
```

Add `pg_lamina` to `shared_preload_libraries` and restart PostgreSQL to enable both the persistent query worker and background heap auto-reconciliation.
