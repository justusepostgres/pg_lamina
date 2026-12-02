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
- **Exclusive locking & source drop:** Conversion acquires an exclusive lock on the source table until transaction end, drops the source table on `COMMIT`, and does not transfer indexes, constraints, triggers, defaults, or permissions. Use `ROLLBACK` before committing to abort conversion and preserve the original heap table.

## Analytical Table & Query Interface Limits

- **Read-only tables:** `INSERT`, `UPDATE`, and `DELETE` are not yet supported on converted analytical tables.
- **DataFusion SQL semantics:** SQL passed to `lamina.query` follows Apache DataFusion SQL semantics and is read-only.
- **Result row cap:** `lamina.query` returns at most **10,000 rows** per call (use aggregation or `LIMIT`).
- **Privilege requirement:** Using the `lamina` schema and functions currently requires a PostgreSQL superuser.
