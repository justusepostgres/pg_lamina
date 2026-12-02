---
title: SQL Reference
description: Catalog tables and SQL functions installed in the lamina schema by pg_lamina 0.2.0.
---

Enabling `pg_lamina` creates the `lamina` schema and revokes default `PUBLIC` access on its schema, tables, sequences, and functions.

## Catalog Tables

### `lamina.tables`

Tracks every converted analytical table visible in the `lamina` catalog.

| Column | Type | Notes |
| --- | --- | --- |
| `id` | `bigint` | Primary key (`GENERATED ALWAYS AS IDENTITY`). |
| `name` | `text` | Unique analytical table name inside the `lamina` catalog. |
| `source_name` | `text` | Original PostgreSQL heap relation name at conversion time. |
| `row_count` | `bigint` | Total rows converted (`NOT NULL DEFAULT 0`). |
| `format_version` | `integer` | Segment format version (`DEFAULT 1 CHECK (format_version = 1)`). |
| `created_at` | `timestamptz` | Conversion timestamp (`DEFAULT now()`). |

### `lamina.segments`

Stores WAL-logged Parquet segment payloads directly inside PostgreSQL.

| Column | Type | Notes |
| --- | --- | --- |
| `table_id` | `bigint` | Foreign key referencing `lamina.tables(id) ON DELETE CASCADE`. |
| `ordinal` | `integer` | Zero-based segment ordinal within the table (`PRIMARY KEY (table_id, ordinal)`). |
| `data` | `bytea` | Parquet segment payload configured with `SET STORAGE EXTERNAL` to avoid a second TOAST compression pass. |

Both `lamina.tables` (along with `lamina.tables_id_seq`) and `lamina.segments` are registered via `pg_catalog.pg_extension_config_dump` so logical backups include analytical table data.

## SQL Functions

### `lamina.convert_table(source regclass, destination text) → bigint`

Converts an existing logged PostgreSQL heap table (`source`) into Parquet segments stored under `destination` in the `lamina` catalog and drops the source heap table on `COMMIT`. Returns the number of converted rows.

### `lamina.convert_table_sorted(source regclass, destination text, sort_keys text[]) → bigint`

Converts `source` into sorted Parquet segments ordered ascending (`NULLS LAST`) by `sort_keys` and stores them under `destination`. Automatically summarizes leading sort keys for distinct-count acceleration. Returns the number of converted rows.

### `lamina.query(sql text) → SETOF jsonb`

Executes a read-only DataFusion SQL query (including `EXPLAIN`) against tables in the `lamina` catalog and streams result rows as `jsonb`. Returns at most 10,000 rows per call.

### `lamina.profile_query(sql text) → jsonb`

Runs `sql` and returns a `jsonb` telemetry payload describing execution timing, strategy selection, and cache usage. Set `lamina.profile_execution = on` to include detailed physical operator metrics.
