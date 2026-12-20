---
title: Operations & Development
description: Back up columnar data and verify crash recovery.
---

## Native part files

`pg_lamina` stores Format v2 part directories under `$PGDATA/pg_lamina/<db_oid>/<table_id>/<part_id>_g<gen>` using POSIX file I/O **without PostgreSQL WAL logging**. The catalog records relative paths in `lamina.parts`, and `lamina.sync_state` tracks pending heap inserts, rebuild flags, and reconciliation timestamps.

- **Supported:** Offline/cold physical backups of the entire `$PGDATA` directory (including `$PGDATA/pg_lamina/`) with PostgreSQL shut down, and single-node immediate-stop (`pg_ctl -m immediate`) crash recovery on the same `$PGDATA` directory.
- **Unsupported:** WAL-based streaming replication/hot standbys, WAL-based PITR, online `pg_basebackup` during concurrent columnar writes, and standalone `pg_dump`/`pg_restore` (which dumps extension catalogs without `$PGDATA/pg_lamina/` part bytes and assigns new database/relation OIDs). Same-cluster logical restores into another database are protected by `db_oid` checks so one database cannot read or retire another database's part directories.
- **Missing-part recovery:** For **non-appended** heap-backed parts whose linked source heap is live (`source_relid` matches `source_name`), run `lamina.reconcile_table('<name>')` or `lamina.compact_table('<name>')` to rebuild missing parts from the linked heap table. For `is_appended` parts (added via `lamina.append_table`), Parquet-ingested tables, or tables with a missing/stale `source_relid` (e.g., after `pg_dump`/`pg_restore`), restore `$PGDATA/pg_lamina/` from an offline physical backup or `DELETE FROM lamina.tables WHERE name = '<name>';` and re-convert/re-ingest.

## Verify crash recovery

`scripts/recovery-test.sh` checks that a single-node immediate PostgreSQL restart (`pg_ctl -m immediate`) on the **same `$PGDATA` directory** preserves a committed four-row native table and hides the catalog entry for an uncommitted import. It does not test streaming replication, WAL PITR, or logical restore.

Run the following only against the repository’s disposable local cluster. The test script recreates its test database.

```sh
bash scripts/dev-cluster.sh start
bash scripts/test.sh
bash scripts/recovery-test.sh
bash scripts/dev-cluster.sh stop
```

## Reconciliation locking & transaction isolation

- **Reconciliation locking:** When `shared_preload_libraries = 'pg_lamina'` is enabled, the background reconciler uses non-blocking lock acquisition (`ConditionalLockRelationOid` and `FOR UPDATE SKIP LOCKED` / `SkipImmediate`) so it skips tables held by active user transactions and retries on the next interval. On the OLTP write path, `handle_ingest_trigger` acquires blocking `FOR UPDATE` row locks on `lamina.tables` and `lamina.sync_state` (`source -> lamina.tables -> lamina.sync_state`), so concurrent OLTP writes to the same linked heap serialize and block while `reconcile_table`, `compact_table`, `append_table`, or background reconciliation holds those locks.
- **Transaction isolation (`READ COMMITTED` required):** `lamina.query`, `lamina.profile_query`, `lamina.convert_table`, `lamina.convert_table_sorted`, `lamina.append_table`, `lamina.reconcile_table`, `lamina.flush_table`, `lamina.compact_table`, and `lamina.reconcile_all` require `READ COMMITTED` isolation and reject `REPEATABLE READ` or `SERIALIZABLE` with `"pg_lamina requires READ COMMITTED transaction isolation; REPEATABLE READ and SERIALIZABLE are not supported"`. OLTP DML triggers and `DROP`/`ALTER TABLE` DDL hooks on linked heap tables continue safely under `REPEATABLE READ` and `SERIALIZABLE`.

## Upgrading from 0.3.x (Format v1)

Upgrade from `0.3.1` through `0.4.0` to `0.4.1` (`ALTER EXTENSION pg_lamina UPDATE TO '0.4.0'; ALTER EXTENSION pg_lamina UPDATE TO '0.4.1';`) and restart PostgreSQL. Legacy `format_version = 1` rows remain in `lamina.tables` and `lamina.segments` after upgrade, but Format v1 was removed in `0.4.0`:

- Calling `lamina.query`, `lamina.profile_query`, `lamina.append_table`, `lamina.reconcile_table`, `lamina.flush_table`, or `lamina.compact_table` on a `format_version = 1` table fails with `"table '<name>' uses legacy Format v1 (0.3.x, format_version = 1), which was removed in 0.4.0 and cannot be queried or updated in 0.4.x; delete it from lamina.tables and re-convert from the source heap table (lamina.convert_table) or re-ingest from Parquet (lamina.ingest_parquet) as Format v2"`.
- OLTP writes on upgraded v1 source heap tables emit a non-blocking `WARNING` without failing DML, and `lamina.reconcile_all()` skips v1 tables.
- Delete upgraded v1 rows with `DELETE FROM lamina.tables WHERE format_version = 1;` (which cascades `lamina.segments` and drops legacy `_lamina_ingest_<id>` triggers), then re-convert or re-ingest as Format v2.
