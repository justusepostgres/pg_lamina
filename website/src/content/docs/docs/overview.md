---
title: Overview
description: Columnar analytics inside PostgreSQL 17, 18, and 19 with transactional Parquet segments and Apache DataFusion.
---

`pg_lamina` brings OLAP-class columnar storage and vectorized query execution into **PostgreSQL 17, 18, and 19** without introducing an external database, ETL pipeline, or separate storage engine to operate.

## Why `pg_lamina`?

- **Native PostgreSQL storage & transactions** — Columnar Parquet segments are stored directly inside PostgreSQL (`lamina.segments`), so conversions are atomic (`COMMIT` / `ROLLBACK`), MVCC snapshot-isolated, WAL-logged, and compatible with `pg_dump`/`pg_restore`, streaming replication, and CloudNativePG failover/PITR.
- **Vectorized execution via Apache DataFusion** — Analytical queries run on parallel Rust worker threads over Arrow batches, while the PostgreSQL backend safely services snapshot-consistent segment I/O.
- **Certified segment summaries & multi-tier caching** — Optional conversion-time summaries (exact distinct counts, frequency heavy hitters, ordered prefixes, grouped byte lengths, Parquet Bloom filters) and per-backend caches accelerate point lookups, top-K, and aggregations with automatic fallback to exact scans whenever bounds are inconclusive.
- **No external infrastructure** — Install the extension (or deploy the published CloudNativePG image) and query columnar tables from any PostgreSQL client.

## How it works

1. **Transactional heap conversion** — `lamina.convert_table` or `lamina.convert_table_sorted` reads an existing logged PostgreSQL heap table, encodes Parquet segments with optional sort ordering, Bloom filters, and certified summaries, stores them in `lamina.segments` (with `STORAGE EXTERNAL` to avoid redundant TOAST compression), and drops the source heap table only on `COMMIT`.
2. **Snapshot-consistent segment I/O** — Converted tables are tracked in `lamina.tables`. Queries see the exact set of segments visible to the active PostgreSQL MVCC snapshot.
3. **Vectorized DataFusion execution** — `lamina.query` dispatches SQL to Apache DataFusion across configurable Rust worker threads and Arrow record batches (`lamina.query_workers`, `lamina.batch_size`), returning `SETOF jsonb`.
4. **Certified summaries & exact fallback** — When conversion-time summaries cover a query's predicate and grouping, `pg_lamina` verifies exactness across every visible segment and uses the summary path; otherwise, it falls back seamlessly to ordinary Parquet scans.

## Next steps

- Follow the [Quick Start](../quick-start/) guide to convert your first table and run analytical SQL.
- Review [Installation](../installation/) for CloudNativePG container images and source builds.
- Tune storage encodings, summaries, and caches in [Configuration & Tuning](../configuration/).
- Explore [ClickBench Benchmarks](../benchmarks/) and the [SQL Reference](../sql-reference/).

## License

`pg_lamina` is licensed under the [MIT License](https://github.com/justusepostgres/pg_lamina/blob/main/LICENSE).
