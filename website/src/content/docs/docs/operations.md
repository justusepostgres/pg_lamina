---
title: Operations & Development
description: Upgrade extensions, run backups and replication, and build or test pg_lamina locally.
---

## Upgrading

### Extension upgrades

To upgrade an existing `0.1.0` or `0.2.0` installation after installing the new library and SQL files:

```sql
ALTER EXTENSION pg_lamina UPDATE TO '0.3.0';
```

Restart PostgreSQL (or perform a rolling restart in CloudNativePG) so backends load the updated shared library. Existing converted segments remain readable without rewriting, and `append_table`, `compact_table`, and `attach_staging_table` work on upgraded tables.

## Compaction & Flushing

- **Flushing buffered deltas:** `lamina.flush_table('events')` drains any un-flushed rows in `lamina._delta_<id>` into new Parquet segments immediately. Automatic flushing is controlled by `lamina.ingest_batch_rows` (default `131072`; `0` flushes every statement, `-1` buffers until manual flush).
- **Compacting segments:** `lamina.compact_table('events')` flushes pending deltas, merges small or overlapping segments into `131,072`-row globally sorted segments (preserving ordinal order for unsorted tables), and rebuilds whole-table certified summaries (`IFN1`/`IFP1`, `LAMSTR01`/`LAMSRUN1`, fresh `FQC2`/`LAMTLEN1`) in one atomic transaction.

## Backup & Replication

Because `lamina.tables` and `lamina.segments` are extension-owned PostgreSQL tables registered via `pg_extension_config_dump`, and preserved heap tables plus `lamina._delta_<id>` delta tables are standard logged PostgreSQL tables, standard PostgreSQL tools back up and replicate analytical and delta data natively:

- `pg_dump` / `pg_restore`
- `pg_basebackup`
- Physical streaming replication
- Barman and CloudNativePG PITR

Install matching `pg_lamina` binaries on replicas and restore targets before restoring.

## Development & Testing

Run formatting, release builds, and the isolated local PostgreSQL integration and recovery suites (PostgreSQL 17, 18, or 19 via `PG_MAJOR`):

```sh
# Format and build
cargo fmt --all -- --check
bash scripts/cargo-local.sh build --release --locked
bash scripts/install-local.sh

# Start an isolated local PostgreSQL test cluster (PG_MAJOR=17 by default) and run integration + recovery suites
bash scripts/dev-cluster.sh start
bash scripts/test.sh
bash scripts/recovery-test.sh
bash scripts/dev-cluster.sh stop
```

## Release Verification

For container builds (`packaging/Dockerfile`), tag conventions (`vX.Y.Z` / `vX.Y.Z-rc.N`), and local container image checks, see [RELEASING.md](https://github.com/justusepostgres/pg_lamina/blob/main/RELEASING.md):

```sh
python3 ci/test-release-version.py
cargo fmt --all -- --check
docker build -f packaging/Dockerfile -t pg-lamina-local .
bash ci/smoke-image.sh pg-lamina-local
```
