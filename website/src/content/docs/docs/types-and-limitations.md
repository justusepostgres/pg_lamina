---
title: Supported Types & Limitations
description: PostgreSQL column type compatibility, heap conversion rules, and query interface constraints.
---

## Supported PostgreSQL Types

`pg_lamina` converts and queries the following PostgreSQL data types:

- `boolean`
- `smallint`
- `integer`
- `bigint`
- `double precision`
- `text`
- `varchar`
- `char`
- `date`
- `timestamp without time zone`

## Unsupported Types

The following types are **not** supported directly during conversion (cast or transform prior to conversion):

- `numeric`
- `timestamptz`
- Arrays
- Domains
- Infinite `date` or `timestamp` values

## Source Table & Conversion Behavior

- **Logged heap tables only:** Source relations must be ordinary logged heap tables. Partitioned, inherited, temporary, and unlogged tables are not supported.
- **Exclusive locking & source preservation:** Conversion acquires an exclusive lock on the source table until transaction end, preserves the source heap table on `COMMIT`, and attaches an `AFTER INSERT FOR EACH STATEMENT` ingestion trigger (`_lamina_ingest_<id>`) so new inserts stay in sync. It does not transfer indexes, constraints, triggers, defaults, or permissions into the analytical catalog. Use `ROLLBACK` before committing to discard the conversion cleanly.

## Analytical Table & Query Interface Limits

- **Append-only ingestion:** New rows are ingested via `INSERT`/`COPY` on the preserved or attached heap table, `lamina.append_table`, and `lamina.flush_table`. `UPDATE` and `DELETE` on converted tables (or on the preserved heap table) are not replicated to columnar segments.
- **DataFusion SQL semantics:** SQL passed to `lamina.query` follows Apache DataFusion SQL semantics and is read-only.
- **Result row cap:** `lamina.query` returns at most **10,000 rows** per call (use aggregation or `LIMIT`).
- **Privilege requirement:** Using the `lamina` schema and functions currently requires a PostgreSQL superuser.
