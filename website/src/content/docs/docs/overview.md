---
title: Overview
description: Columnar analytics inside PostgreSQL 17, 18, and 19 with transactional Parquet segments and Apache DataFusion.
---

`pg_lamina` brings OLAP-class columnar storage and vectorized query execution into **PostgreSQL 17, 18, and 19** without introducing an external database, ETL pipeline, or separate storage engine to operate.

## Why `pg_lamina`?

- **Native PostgreSQL storage & transactions** — Columnar Parquet segments are stored directly inside PostgreSQL (`lamina.segments`), so conversions, appends, and compactions are atomic (`COMMIT` / `ROLLBACK`), MVCC snapshot-isolated, WAL-logged, and compatible with `pg_dump`/`pg_restore`, streaming replication, and CloudNativePG failover/PITR.
- **Heap preservation, hybrid ingestion & compaction** — Converting a table keeps the source heap table intact and attaches automatic `AFTER INSERT` statement-trigger ingestion (`lamina.ingest_batch_rows`) alongside explicit batch appends (`lamina.append_table`) and global compaction (`lamina.compact_table`).
- **Vectorized execution via Apache DataFusion** — Analytical queries run on parallel Rust worker threads over Arrow batches, while the PostgreSQL backend safely services snapshot-consistent segment and delta I/O.
- **Certified segment summaries & multi-tier caching** — Optional conversion-time summaries (exact distinct counts, frequency heavy hitters, ordered prefixes, grouped byte lengths, Parquet Bloom filters) and per-backend caches accelerate point lookups, top-K, and aggregations with automatic fallback to exact scans whenever bounds are inconclusive.
- **No external infrastructure** — Install the extension (or deploy the published CloudNativePG image) and query columnar tables from any PostgreSQL client.

## How it works

1. **Transactional heap conversion & preservation** — `lamina.convert_table` or `lamina.convert_table_sorted` reads an existing logged PostgreSQL heap table, encodes Parquet segments with optional sort ordering, Bloom filters, and certified summaries, stores them in `lamina.segments` (with `STORAGE EXTERNAL` to avoid redundant TOAST compression), preserves the source heap table on `COMMIT`, provisions an internal WAL-logged delta table (`lamina._delta_<id>`), and attaches an `AFTER INSERT FOR EACH STATEMENT` trigger (`_lamina_ingest_<id>`).
2. **Automatic ingestion, batch append & compaction** — Subsequent `INSERT`/`COPY` statements on the preserved heap table (or any table attached with `lamina.attach_staging_table`) buffer into `lamina._delta_<id>` and auto-flush into Parquet segments once buffered rows reach `lamina.ingest_batch_rows` (or on demand via `lamina.flush_table`). For batch loading, `lamina.append_table` writes new segments starting at `max_ordinal + 1` using stored `sort_keys`, derived columns, and summary vocabularies. Periodically, `lamina.compact_table` flushes deltas, merges small or overlapping segments into `131,072`-row segments, and rebuilds whole-table summaries.
3. **Hybrid snapshot-consistent execution** — When no buffered delta rows exist, `lamina.query` takes the single-SPI catalog + `METADATA_CACHE` + certified-summary fast path over `lamina.segments`. When the active MVCC snapshot has un-flushed delta rows, `pg_lamina` unions the Parquet segments with the visible delta rows in memory (`HybridTableProvider`) so queries never miss or double-count rows.
4. **Vectorized DataFusion execution & certified fallback** — `lamina.query` dispatches SQL to Apache DataFusion across configurable Rust worker threads and Arrow record batches (`lamina.query_workers`, `lamina.batch_size`), returning `SETOF jsonb`, and falls back seamlessly to ordinary scans whenever a filter, tie, or uncompacted segment makes a summary bound inconclusive.

## Next steps

- Follow the [Quick Start](../quick-start/) guide to convert your first table and run analytical SQL.
- Review [Installation](../installation/) for CloudNativePG container images and source builds.
- Tune storage encodings, summaries, and caches in [Configuration & Tuning](../configuration/).
- Explore [ClickBench Benchmarks](../benchmarks/) and the [SQL Reference](../sql-reference/).

## License

`pg_lamina` is licensed under the [MIT License](https://github.com/justusepostgres/pg_lamina/blob/main/LICENSE).
