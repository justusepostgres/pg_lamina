---
title: Quick Start
description: Enable pg_lamina, convert a PostgreSQL heap table transactionally, and run vectorized analytical queries.
---

Connect to PostgreSQL (17, 18, or 19) as a superuser and enable the extension:

```sql
CREATE EXTENSION pg_lamina;
```

## 1. Convert a table transactionally

Conversion reads an existing logged heap table into WAL-logged Parquet segments, preserves the source heap table on `COMMIT`, and attaches an `AFTER INSERT` ingestion trigger so subsequent heap inserts stay in sync. Use `ROLLBACK` to discard the conversion and leave the original heap untouched.

```sql
CREATE TABLE public.events_source (
    event_id    bigint,
    region      text,
    amount      double precision,
    occurred_at timestamp
);

INSERT INTO public.events_source VALUES
    (1, 'west', 25.0, '2026-01-01 10:00:00'),
    (2, 'east', 40.0, '2026-01-01 11:00:00'),
    (3, 'west', 15.0, '2026-01-02 09:00:00');

BEGIN;
SELECT lamina.convert_table('public.events_source', 'events');

-- Verify before committing
SELECT * FROM lamina.query('SELECT COUNT(*) AS row_count FROM events');
COMMIT;
```

For range scans, ordered limits, and leading-key distinct summaries, convert in a defined sort order (ascending, `NULLS LAST`):

```sql
SELECT lamina.convert_table_sorted(
    'public.events_source',
    'events',
    ARRAY['occurred_at', 'event_id']
);
```

## 2. Ingest, append, and compact

New `INSERT` or `COPY` rows written to the preserved heap table are buffered into an internal delta table and visible immediately in `lamina.query(...)` (auto-flushing once buffered rows reach `lamina.ingest_batch_rows`, or on demand via `lamina.flush_table`):

```sql
-- Live inserts into the preserved heap table are immediately queryable without duplicates
INSERT INTO public.events_source VALUES
    (4, 'north', 30.0, '2026-01-03 08:30:00');

SELECT * FROM lamina.query('SELECT COUNT(*) AS row_count FROM events'); -- 4

-- Flush buffered delta rows into Parquet segments manually if desired
SELECT lamina.flush_table('events');
```

For ClickHouse-style batch loading, stage rows in a matching heap table and call `lamina.append_table(source, destination, cleanup)` (`'drop'`, `'truncate'`, or `'keep'`), then periodically compact small or overlapping segments into 131,072-row sorted segments with rebuilt whole-table summaries:

```sql
CREATE TABLE public.events_batch (LIKE public.events_source);
INSERT INTO public.events_batch VALUES (5, 'south', 50.0, '2026-01-04 12:00:00');

-- Append batch using stored sort_keys, encodings, and vocabularies, then drop staging table
SELECT lamina.append_table('public.events_batch', 'events', 'drop');

-- Merge small/overlapping segments and rebuild whole-table summaries
SELECT lamina.compact_table('events');
```

Use `lamina.attach_staging_table(source, destination)` and `lamina.detach_staging_table(source, destination)` to manage automatic statement-trigger ingestion on any schema-compatible staging table.

## 3. Query and profile

Analytical tables live in the `lamina` catalog (not as PostgreSQL relations). Run DataFusion SQL through `lamina.query`, which returns `SETOF jsonb`:

```sql
SELECT * FROM lamina.query($$
    SELECT region, COUNT(*) AS event_count, SUM(amount) AS total
    FROM events
    GROUP BY region
    ORDER BY total DESC
$$);
```

Inspect catalog metadata, query plans, and execution/cache telemetry:

```sql
-- List converted tables
SELECT name, row_count, created_at FROM lamina.tables ORDER BY name;

-- Inspect the DataFusion execution plan
SELECT * FROM lamina.query('EXPLAIN SELECT region, SUM(amount) FROM events GROUP BY region');

-- Profile timing, strategy selection, and cache usage
SELECT lamina.profile_query('SELECT region, COUNT(*) FROM events GROUP BY region');
```

## Continue reading

- [Configuration & Tuning](../configuration/) — Add compression overrides, Bloom filters, and certified summaries.
- [SQL Reference](../sql-reference/) — Full function signatures and catalog schema.
- [Supported Types & Limitations](../types-and-limitations/) — Column types and query constraints.
