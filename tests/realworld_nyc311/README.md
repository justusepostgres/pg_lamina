# NYC 311 Real-World OLTP Reconciliation Test & Benchmark

End-to-end real-world validation of `pg_lamina`'s OLTP → OLAP reconciliation using live public data from [NYC Open Data — 311 Service Requests (2020–Present)](https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2020-to-Present/erm2-nwe9) (`erm2-nwe9`, ~23.6M rows, updated daily, zero auth required).

## What It Tests

- **Isolated PostgreSQL cluster with `shared_preload_libraries = 'pg_lamina'`** — exercises the live `pg_lamina reconciler` background worker and persistent vectorized query worker (`bgworker`).
- **Sorted, partitioned, projected analytical mirror**:
  - `lamina.convert_table_sorted('public.nyc311_requests', 'nyc311', ARRAY['created_date', 'unique_key'])`
  - `lamina.set_partition_by('nyc311', 'toYYYYMM(created_date)')`
  - `lamina.create_foreign_table('nyc311', 'nyc311_fdw')`
  - `lamina.create_projection('nyc311', 'rollup_borough_agency_status', ...)`
- **Chronological day-by-day OLTP replay (`--mode replay`)**:
  - Historical seed loaded in its true point-in-time state as of `replay_start` (tickets closed later start as `Open` with `closed_date = NULL`).
  - Daily **`INSERT` / `COPY`** batches → incremental `lamina._delta_<id>` auto-flush.
  - Daily **`UPDATE`** batches (real ticket closures & resolution updates) → atomic rebuild into fresh monotonic part IDs.
  - **`DELETE`** batches (scrubbed/unspecified tickets) → atomic rebuild.
  - **Rolled-back mixed DML transactions** (`INSERT` + `UPDATE` + `DELETE` + `ROLLBACK`) → verifies zero leaked rows.
  - **`lamina.compact_table` + `lamina.refresh_projection`** → verifies part compaction and rollup projection rewrite in `EXPLAIN`.
  - **Concurrent OLAP readers** (`lamina.query` + `public.nyc311_fdw`) hammering the table during live OLTP writes and background reconciliation.
  - **Online DDL (`ALTER TABLE ... ADD COLUMN`)** + post-DDL `UPDATE` reconciliation.
- **Strict Heap-vs-Lamina Oracle** after every single daily phase (global KPIs, borough/status rollups, top complaints, partition-pruned ClickHouse `countIf`, trigram Bloom-filter `LIKE`, float64 geo bounding box, and FDW row count).
- **10-Query OLAP Benchmark + Storage Footprint Comparison** (PostgreSQL heap + indexes vs. `pg_lamina`).

## Usage

```bash
# Default run: 60 seed days + 14 daily replay days (~800k real rows)
python3 tests/realworld_nyc311/run_nyc311_reconcile.py

# Larger multi-month scale test (~2M+ real rows)
python3 tests/realworld_nyc311/run_nyc311_reconcile.py \
    --start-date 2026-06-01 --seed-days 180 --replay-days 21

# Live daily incremental sync mode against a persistent local cluster
python3 tests/realworld_nyc311/run_nyc311_reconcile.py \
    --mode live-sync --seed-days 30 --keep-cluster
```

Downloaded daily CSV slices are cached under `.local/nyc311_cache/` (gitignored), so repeat runs do not re-download data.
