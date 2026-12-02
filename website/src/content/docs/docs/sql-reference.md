---
title: SQL Reference
description: Catalog tables and SQL functions installed in the lamina schema by pg_lamina 0.3.0.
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
| `row_count` | `bigint` | Total rows in `lamina.segments` (`NOT NULL DEFAULT 0`). |
| `format_version` | `integer` | Segment format version (`DEFAULT 1 CHECK (format_version = 1)`). |
| `created_at` | `timestamptz` | Conversion timestamp (`DEFAULT now()`). |
| `sort_keys` | `text[]` | Sort key columns recorded by `convert_table_sorted` and reused by `append_table`, `flush_table`, and `compact_table`. |
| `source_schema` | `jsonb` | Canonical source column names and type OIDs used to validate appends and delta ingestion. |
| `config` | `jsonb` | Persisted conversion GUCs (codecs, row-group size, Bloom columns, summary settings) reused across appends and compactions. |
| `source_relid` | `oid` | OID of the preserved source heap table (or `NULL` if detached/dropped). |
| `delta_table` | `text` | Internal logged delta staging table name (`lamina._delta_<id>`). |

### `lamina.segments`

Stores WAL-logged Parquet segment payloads directly inside PostgreSQL.

| Column | Type | Notes |
| --- | --- | --- |
| `table_id` | `bigint` | Foreign key referencing `lamina.tables(id) ON DELETE CASCADE`. |
| `ordinal` | `integer` | Zero-based segment ordinal within the table (`PRIMARY KEY (table_id, ordinal)`). |
| `data` | `bytea` | Parquet segment payload configured with `SET STORAGE EXTERNAL` to avoid a second TOAST compression pass. |

Both `lamina.tables` (along with `lamina.tables_id_seq`) and `lamina.segments` are registered via `pg_catalog.pg_extension_config_dump` so logical backups include analytical table data. Preserved source heap tables and `lamina._delta_<id>` delta tables are standard logged PostgreSQL tables.

## SQL Functions

### `lamina.convert_table(source regclass, destination text) → bigint`

Converts an existing logged PostgreSQL heap table (`source`) into Parquet segments stored under `destination` in the `lamina` catalog, preserves `source` on `COMMIT`, provisions `lamina._delta_<id>`, and attaches an `AFTER INSERT FOR EACH STATEMENT` ingestion trigger (`_lamina_ingest_<id>`). Returns the number of converted rows.

### `lamina.convert_table_sorted(source regclass, destination text, sort_keys text[]) → bigint`

Converts `source` into sorted Parquet segments ordered ascending (`NULLS LAST`) by `sort_keys` and stores them under `destination`, preserving `source` and attaching automatic `AFTER INSERT` ingestion. Automatically summarizes leading sort keys for distinct-count acceleration. Returns the number of converted rows.

### `lamina.append_table(source regclass, destination text, cleanup text DEFAULT 'drop') → bigint`

Locks the `destination` row in `lamina.tables` `FOR UPDATE`, validates an exact schema match between `source` and `destination`, applies the table's stored `sort_keys`, derived columns, and `FQC2`/`LAMTLEN1` vocabularies, writes new Parquet segments starting at `max_ordinal + 1`, increments `row_count`, and applies `cleanup` (`'drop'`, `'truncate'`, or `'keep'`) in the same transaction. Returns the number of appended rows.

### `lamina.compact_table(destination text) → bigint`

Locks the `destination` row in `lamina.tables` `FOR UPDATE`, flushes any buffered delta rows, merges small or overlapping segments into `131,072`-row globally sorted segments (preserving ordinal order for unsorted tables), rebuilds whole-table certified summaries (`IFN1`/`IFP1`, `LAMSTR01`/`LAMSRUN1`, fresh `FQC2`/`LAMTLEN1`), and atomically replaces `lamina.segments`. Returns the total compacted row count.

### `lamina.flush_table(destination text) → bigint`

Locks `destination` in `lamina.tables` `FOR UPDATE`, writes any buffered rows in `lamina._delta_<id>` as new Parquet segments starting at `max_ordinal + 1`, truncates the delta table, and updates `row_count`. Returns the number of flushed rows.

### `lamina.attach_staging_table(source regclass, destination text) → void`

Verifies schema compatibility between a logged heap table `source` and `destination`, provisions `lamina._delta_<id>` if needed, and attaches the `AFTER INSERT ... FOR EACH STATEMENT` ingestion trigger (`_lamina_ingest_<id>`) on `source`.

### `lamina.detach_staging_table(source regclass, destination text) → void`

Removes the `_lamina_ingest_<id>` ingestion trigger from `source` and clears `source_relid` on `lamina.tables` if `source` was the primary tracked relation.

### `lamina.query(sql text) → SETOF jsonb`

Executes a read-only DataFusion SQL query (including `EXPLAIN`) against tables in the `lamina` catalog — automatically unioning visible buffered delta rows when present — and streams result rows as `jsonb`. Returns at most 10,000 rows per call.

### `lamina.profile_query(sql text) → jsonb`

Runs `sql` and returns a `jsonb` telemetry payload describing execution timing, strategy selection, and cache usage. Set `lamina.profile_execution = on` to include detailed physical operator metrics.
