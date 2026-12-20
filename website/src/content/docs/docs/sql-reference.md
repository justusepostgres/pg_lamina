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
| `lamina.profile_query(sql)` | Execute and profile a query. |

These functions require a PostgreSQL superuser. For `ingest_parquet`, the optional schema table provides column definitions and `path` is resolved by the PostgreSQL server.

`profile_query` executes the query and returns a JSONB object with `engine` (`native_v2`), `execution_mode` (`"bgworker"` or `"in_process"`), `elapsed_ms`, `phases_ms.catalog`, `phases_ms.execute`, `row_count`, and `rows`. The row count describes the returned result.

Use `lamina.tables` for table names and row counts, `lamina.parts` for part paths and granule counts, and `lamina.sync_state` for pending inserts, rebuild flags, and last reconciliation timestamps. Deleting a row from `lamina.tables` automatically drops its source triggers, delta table, and part files on commit. See the [quick start](../quick-start/) for complete examples.
