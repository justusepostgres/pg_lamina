//! Heap change tracking (statement triggers + delta buffer) and Format v2
//! incremental flush / atomic rebuild reconciliation.

use std::{
    cmp::Ordering,
    collections::HashSet,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::SystemTime,
};

use arrow::{
    array::{
        Array, BooleanArray, Date32Array, Float64Array, Int16Array, Int32Array, Int64Array,
        StringArray, TimestampMicrosecondArray,
    },
    record_batch::RecordBatch,
};
use pgrx::{pg_sys, prelude::*, PgTriggerOperation};

use crate::{
    convert::{
        self,
        schema::{
            self, identifier, ColumnMigration, ScalarDefault, SchemaMigrationPlan, SourceColumn,
        },
        Result,
    },
    format_v2::{
        index::{pg_f64_cmp, trim_bpchar_bytes},
        reader::PartReader,
        ColType, ColTypeExt,
    },
    ingest_v2::{self, FlatColumn, WrittenPartRecord, TARGET_PART_ROWS},
    native_store,
};

pub(crate) const COMPACT_PART_THRESHOLD: i64 = 16;

pub(crate) fn format_v1_table_error(name: &str) -> String {
    format!(
        "table '{name}' uses legacy Format v1 (0.3.x, format_version = 1), which was removed in 0.4.0 and cannot be queried or updated in 0.4.x; delete it from lamina.tables and re-convert from the source heap table (lamina.convert_table) or re-ingest from Parquet (lamina.ingest_parquet) as Format v2"
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReconcileMode {
    Reconcile,
    Compact,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LockWaitPolicy {
    /// Background reconciler: skip immediately on any contention.
    SkipImmediate,
    /// `reconcile_all()`: retry non-blockingly up to 200ms, then skip without blocking.
    WaitGraceThenSkip,
    /// `reconcile_table()` / `compact_table()`: retry up to 200ms, then wait blocking.
    WaitBlocking,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReconcileOutcome {
    UpToDate(i64),
    SkippedLocked,
    Flushed { added: i64, total: i64 },
    Rebuilt { total: i64 },
}

impl ReconcileOutcome {
    pub(crate) fn row_count(self) -> Option<i64> {
        match self {
            Self::UpToDate(n) | Self::Flushed { total: n, .. } | Self::Rebuilt { total: n } => {
                Some(n)
            }
            Self::SkippedLocked => None,
        }
    }
}

pub(crate) fn delta_table_name(table_id: i64) -> String {
    format!("_delta_{table_id}")
}

pub(crate) fn qualified_delta_table(delta_name: &str) -> String {
    format!("lamina.{}", identifier(delta_name))
}

fn insert_trigger_name(table_id: i64) -> String {
    format!("_lamina_insert_{table_id}")
}

fn mutate_trigger_name(table_id: i64) -> String {
    format!("_lamina_mutate_{table_id}")
}

/// Create the internal delta buffer table `lamina."_delta_<table_id>"` matching `columns`.
pub(crate) fn create_delta_table(table_id: i64, columns: &[SourceColumn]) -> Result<String> {
    let delta_name = delta_table_name(table_id);
    let mut col_defs = Vec::with_capacity(columns.len());
    for c in columns {
        let typmod = c.atttypmod.unwrap_or(-1);
        let type_sql = Spi::get_one_with_args::<String>(
            "SELECT pg_catalog.format_type($1::oid, $2::int4)",
            &[pg_sys::Oid::from(c.type_oid).into(), typmod.into()],
        )?
        .ok_or_else(|| format!("failed to format type OID {}", c.type_oid))?;
        col_defs.push(format!("{} {type_sql}", identifier(&c.name)));
    }
    let qname = qualified_delta_table(&delta_name);
    Spi::run(&format!("CREATE TABLE {qname} ({})", col_defs.join(", ")))?;
    Spi::run(&format!("REVOKE ALL ON TABLE {qname} FROM PUBLIC"))?;
    Ok(delta_name)
}

/// Attach statement-level `INSERT` (with transition table) and `UPDATE`/`DELETE`/`TRUNCATE`
/// change-tracking triggers on the preserved source heap table.
pub(crate) fn attach_source_triggers(qualified_source: &str, table_id: i64) -> Result<()> {
    let ins_trig = insert_trigger_name(table_id);
    let mut_trig = mutate_trigger_name(table_id);
    Spi::run(&format!(
        "DROP TRIGGER IF EXISTS {ins_trig} ON {qualified_source}"
    ))?;
    Spi::run(&format!(
        "DROP TRIGGER IF EXISTS {mut_trig} ON {qualified_source}"
    ))?;
    Spi::run(&format!(
        "CREATE TRIGGER {ins_trig}
         AFTER INSERT ON {qualified_source}
         REFERENCING NEW TABLE AS _lamina_new
         FOR EACH STATEMENT
         EXECUTE FUNCTION lamina._ingest_trigger('{table_id}')"
    ))?;
    Spi::run(&format!(
        "CREATE TRIGGER {mut_trig}
         AFTER UPDATE OR DELETE OR TRUNCATE ON {qualified_source}
         FOR EACH STATEMENT
         EXECUTE FUNCTION lamina._ingest_trigger('{table_id}')"
    ))?;
    Ok(())
}

/// Drop change-tracking triggers from `source_relid` if the relation still exists.
pub(crate) fn detach_source_triggers(source_relid: pg_sys::Oid, table_id: i64) -> Result<()> {
    let qualified_source = Spi::connect(|client| -> Result<Option<String>> {
        let mut rows = client.select(
            "SELECT format('%I.%I', n.nspname, c.relname)
             FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             WHERE c.oid = $1",
            None,
            &[source_relid.into()],
        )?;
        match rows.next() {
            Some(r) => Ok(r.get::<String>(1)?),
            None => Ok(None),
        }
    })?;
    let Some(qualified_source) = qualified_source else {
        return Ok(());
    };
    let ins_trig = insert_trigger_name(table_id);
    let mut_trig = mutate_trigger_name(table_id);
    let legacy_trig = format!("_lamina_ingest_{table_id}");
    Spi::run(&format!(
        "DROP TRIGGER IF EXISTS {ins_trig} ON {qualified_source}"
    ))?;
    Spi::run(&format!(
        "DROP TRIGGER IF EXISTS {mut_trig} ON {qualified_source}"
    ))?;
    Spi::run(&format!(
        "DROP TRIGGER IF EXISTS {legacy_trig} ON {qualified_source}"
    ))?;
    Ok(())
}

/// Ensure a `lamina.sync_state` row exists for `table_id`, lock `lamina.tables` before
/// `lamina.sync_state` (canonical lock order), clean uncommitted parts, and return `next_part_id`.
pub(crate) fn lock_and_get_next_part_id(table_id: i64) -> Result<i64> {
    let (next_id, committed_parts) = Spi::connect_mut(|client| -> Result<(i64, HashSet<i64>)> {
        let mut trows = client.update(
            "SELECT id, name, format_version FROM lamina.tables WHERE id = $1 FOR UPDATE",
            None,
            &[table_id.into()],
        )?;
        let Some(trow) = trows.next() else {
            return Err(format!("lamina v2 table id {table_id} not found").into());
        };
        let fv = trow.get::<i32>(3)?.unwrap_or(0);
        if fv != 2 {
            let name = trow
                .get::<String>(2)?
                .unwrap_or_else(|| table_id.to_string());
            if fv == 1 {
                return Err(format_v1_table_error(&name).into());
            }
            return Err(format!("lamina v2 table id {table_id} not found").into());
        }

        client.update(
                "INSERT INTO lamina.sync_state (table_id, next_part_id)
                 VALUES ($1, COALESCE((SELECT MAX(part_id) + 1 FROM lamina.parts WHERE table_id = $1), 0))
                 ON CONFLICT (table_id) DO NOTHING",
                None,
                &[table_id.into()],
            )?;
        let mut rows = client.update(
            "SELECT next_part_id FROM lamina.sync_state WHERE table_id = $1 FOR UPDATE",
            None,
            &[table_id.into()],
        )?;
        let row = rows.next().ok_or("missing sync_state row")?;
        let next_id = row.get::<i64>(1)?.unwrap_or(0);

        let prows = client.update(
            "SELECT part_id FROM lamina.parts WHERE table_id = $1",
            None,
            &[table_id.into()],
        )?;
        let mut committed = HashSet::new();
        for r in prows {
            if let Some(pid) = r.get::<i64>(1)? {
                committed.insert(pid);
            }
        }
        Ok((next_id, committed))
    })?;
    native_store::cleanup_uncommitted_parts_in_table_dir(table_id, next_id, &committed_parts)?;
    Ok(next_id)
}

/// Statement trigger handler installed on converted heap tables.
/// - `INSERT`: buffers newly inserted rows into `lamina._delta_<id>` (unless a full rebuild is
///   already pending) and increments `lamina.sync_state.pending_inserts`.
/// - `UPDATE` / `DELETE` / `TRUNCATE`: sets `lamina.sync_state.needs_rebuild = true`.
/// Schedules a dirty-DB marker on transaction commit so the background reconciler picks it up.
pub(crate) fn handle_ingest_trigger(trigger: &pgrx::PgTrigger<'_>) -> Result<()> {
    let args = trigger
        .extra_args()
        .map_err(|e| format!("read trigger args: {e}"))?;
    let table_id: i64 = args
        .first()
        .ok_or("missing table_id trigger argument")?
        .parse()
        .map_err(|e| format!("invalid table_id trigger argument: {e}"))?;

    let op = trigger
        .op()
        .map_err(|e| format!("read trigger operation: {e}"))?;
    let trig_rel = trigger
        .relation()
        .map_err(|e| format!("read trigger relation: {e}"))?;

    // Enforce canonical lock order (`source -> lamina.tables -> lamina.sync_state`) via two
    // separate ordered queries (`FOR UPDATE` on `lamina.tables` first, then `FOR UPDATE` on
    // `lamina.sync_state`) so PostgreSQL cannot reorder join locking and cause `40P01` deadlocks
    // against `reconcile_table` / `compact_table` / `append_table`.
    // Using `client.update` (`read_only = false`) + `FOR UPDATE` also ensures READ COMMITTED
    // returns freshly committed `delta_table`, `source_schema`, and `needs_rebuild` after waiting.
    let meta = Spi::connect_mut(
        |client| -> Result<
            Option<(
                bool,
                Option<String>,
                Option<String>,
                Option<pg_sys::Oid>,
                Option<pg_sys::Oid>,
            )>,
        > {
            let has_relfilenode = schema::has_source_relfilenode_column();
            let mut tbl_rows = if has_relfilenode {
                client.update(
                    "SELECT t.delta_table, t.source_schema::text, t.source_relid, t.source_relfilenode, t.format_version, t.name
                     FROM lamina.tables t
                     WHERE t.id = $1
                     FOR UPDATE",
                    None,
                    &[table_id.into()],
                )?
            } else {
                client.update(
                    "SELECT t.delta_table, t.source_schema::text, t.source_relid, NULL::oid, t.format_version, t.name
                     FROM lamina.tables t
                     WHERE t.id = $1
                     FOR UPDATE",
                    None,
                    &[table_id.into()],
                )?
            };
            let Some(tbl_row) = tbl_rows.next() else {
                return Ok(None);
            };
            let format_version = tbl_row.get::<i32>(5)?.unwrap_or(0);
            let tbl_name = tbl_row.get::<String>(6)?.unwrap_or_default();
            if format_version != 2 {
                if format_version == 1 {
                    pgrx::warning!("pg_lamina: {}", format_v1_table_error(&tbl_name));
                }
                return Ok(None);
            }
            let delta_table = tbl_row.get::<String>(1)?;
            let source_schema = tbl_row.get::<String>(2)?;
            let source_relid = tbl_row.get::<pg_sys::Oid>(3)?;
            if let Some(relid) = source_relid {
                if relid != trig_rel.oid() {
                    pgrx::warning!(
                        "pg_lamina: table '{}' has stale source_relid={} (trigger fired on OID {}); delete it from lamina.tables and re-convert",
                        tbl_name,
                        relid.to_u32(),
                        trig_rel.oid().to_u32()
                    );
                    return Ok(None);
                }
            }
            let source_relfilenode = tbl_row.get::<pg_sys::Oid>(4)?;

            let mut sync_rows = client.update(
                "SELECT s.needs_rebuild
                 FROM lamina.sync_state s
                 WHERE s.table_id = $1
                 FOR UPDATE",
                None,
                &[table_id.into()],
            )?;
            let Some(sync_row) = sync_rows.next() else {
                return Ok(None);
            };
            let already_needs_rebuild = sync_row.get::<bool>(1)?.unwrap_or(false);

            Ok(Some((
                already_needs_rebuild,
                delta_table,
                source_schema,
                source_relid,
                source_relfilenode,
            )))
        },
    )?;

    let Some((
        already_needs_rebuild,
        delta_table_opt,
        source_schema_opt,
        source_relid_opt,
        stored_relfilenode_opt,
    )) = meta
    else {
        return Ok(());
    };

    match op {
        PgTriggerOperation::Insert => {
            if already_needs_rebuild {
                Spi::connect_mut(|client| -> Result<()> {
                    client.update(
                        "UPDATE lamina.sync_state
                         SET dirty_since = COALESCE(dirty_since, now())
                         WHERE table_id = $1",
                        None,
                        &[table_id.into()],
                    )?;
                    Ok(())
                })?;
            } else {
                let schema_str = source_schema_opt
                    .ok_or("missing source_schema for heap-backed lamina table")?;
                let val: serde_json::Value = serde_json::from_str(&schema_str)?;
                let cols = schema::source_schema_from_json(&val)?;

                let schema_changed = if let Some(relid) = source_relid_opt {
                    let rel = trigger
                        .relation()
                        .map_err(|e| format!("read trigger relation: {e}"))?;
                    let (live_relfilenode, live_res) = if rel.oid() == relid {
                        let rfn = unsafe { (*(*rel.as_ptr()).rd_rel).relfilenode };
                        (rfn, schema::inspect_live_columns_from_relation(&rel))
                    } else {
                        match schema::inspect_open_source_details(relid)? {
                            Some((_, rfn, res)) => (rfn, res),
                            None => (pg_sys::InvalidOid, Err("relation does not exist".into())),
                        }
                    };
                    let relfilenode_changed = stored_relfilenode_opt.is_some_and(|sfn| {
                        live_relfilenode != pg_sys::InvalidOid && sfn != live_relfilenode
                    });
                    relfilenode_changed
                        || match live_res {
                            Ok(live_cols) => {
                                live_cols.is_empty()
                                    || !schema::heap_schema_matches(&cols, &live_cols)
                            }
                            // If a newly added column has an unsupported PG type, mark
                            // needs_rebuild = true and skip `_delta_<id>` so the heap DML
                            // still completes and reconcile surfaces the type error cleanly.
                            Err(_) => true,
                        }
                } else {
                    false
                };

                if schema_changed {
                    Spi::connect_mut(|client| -> Result<()> {
                        client.update(
                            "UPDATE lamina.sync_state
                             SET needs_rebuild = true,
                                 dirty_since = COALESCE(dirty_since, now())
                             WHERE table_id = $1",
                            None,
                            &[table_id.into()],
                        )?;
                        let has_proj = client
                            .update(
                                "SELECT pg_catalog.to_regclass('lamina.projections') IS NOT NULL",
                                None,
                                &[],
                            )?
                            .next()
                            .and_then(|r| r.get::<bool>(1).ok().flatten())
                            .unwrap_or(false);
                        if has_proj {
                            client.update(
                                "UPDATE lamina.projections SET status = 'stale' WHERE table_id = $1 AND status = 'ready'",
                                None,
                                &[table_id.into()],
                            )?;
                        }
                        Ok(())
                    })?;
                } else {
                    let delta_name = delta_table_opt
                        .ok_or("missing delta_table for heap-backed lamina table")?;
                    let col_list: String = cols
                        .iter()
                        .map(|c| identifier(&c.name))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let qdelta = qualified_delta_table(&delta_name);
                    let transition = trigger
                        .new_transition_table_name()
                        .map_err(|e| format!("read transition table name: {e}"))?
                        .unwrap_or("_lamina_new");
                    let qtrans = identifier(transition);
                    let tdata_ptr = trigger.trigger_data() as *const pg_sys::TriggerData
                        as *mut pg_sys::TriggerData;

                    let added: i64 = Spi::connect_mut(|client| -> Result<i64> {
                        let rc = unsafe { pg_sys::SPI_register_trigger_data(tdata_ptr) };
                        if rc != pg_sys::SPI_OK_TD_REGISTER as i32 {
                            return Err(format!("SPI_register_trigger_data failed: {rc}").into());
                        }
                        let copy_sql = format!(
                            "WITH ins AS (
                                 INSERT INTO {qdelta} ({col_list})
                                 SELECT {col_list} FROM {qtrans}
                                 RETURNING 1
                             )
                             SELECT count(*)::bigint FROM ins"
                        );
                        let mut rows = client.update(&copy_sql, None, &[])?;
                        let cnt = rows
                            .next()
                            .and_then(|r| r.get::<i64>(1).ok().flatten())
                            .unwrap_or(0);
                        if cnt > 0 {
                            client.update(
                                "UPDATE lamina.sync_state
                                 SET pending_inserts = pending_inserts + $1,
                                     dirty_since = COALESCE(dirty_since, now())
                                 WHERE table_id = $2",
                                None,
                                &[cnt.into(), table_id.into()],
                            )?;
                        }
                        Ok(cnt)
                    })?;
                    if added == 0 {
                        return Ok(());
                    }
                }
            }
        }
        PgTriggerOperation::Update | PgTriggerOperation::Delete | PgTriggerOperation::Truncate => {
            Spi::connect_mut(|client| -> Result<()> {
                client.update(
                    "UPDATE lamina.sync_state
                     SET needs_rebuild = true,
                         dirty_since = COALESCE(dirty_since, now())
                     WHERE table_id = $1",
                    None,
                    &[table_id.into()],
                )?;
                let has_proj = client
                    .update(
                        "SELECT pg_catalog.to_regclass('lamina.projections') IS NOT NULL",
                        None,
                        &[],
                    )?
                    .next()
                    .and_then(|r| r.get::<bool>(1).ok().flatten())
                    .unwrap_or(false);
                if has_proj {
                    client.update(
                        "UPDATE lamina.projections SET status = 'stale' WHERE table_id = $1 AND status = 'ready'",
                        None,
                        &[table_id.into()],
                    )?;
                }
                Ok(())
            })?;
        }
    }

    native_store::schedule_mark_db_dirty_on_commit(native_store::current_db_oid());
    Ok(())
}

fn resolve_detach_target_relid(
    source_relid: Option<pg_sys::Oid>,
    source_name: Option<&str>,
) -> Option<pg_sys::Oid> {
    if source_name.is_some_and(|s| s.starts_with("parquet:")) {
        return None;
    }
    if let Some(relid) = source_relid.filter(|&o| o != pg_sys::InvalidOid) {
        let matches = Spi::connect(|client| -> Result<bool> {
            let mut rows = client.select(
                "SELECT format('%I.%I', n.nspname, c.relname)
                 FROM pg_catalog.pg_class c
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                 WHERE c.oid = $1
                   AND n.nspname NOT IN ('lamina', 'pg_catalog', 'information_schema')
                   AND n.nspname NOT LIKE 'pg_toast%'",
                None,
                &[relid.into()],
            )?;
            let Some(row) = rows.next() else {
                return Ok(false);
            };
            let Some(live_qname) = row.get::<String>(1)? else {
                return Ok(false);
            };
            Ok(match source_name {
                Some(sn) if !sn.is_empty() => live_qname == sn,
                _ => true,
            })
        })
        .unwrap_or(false);
        if matches {
            return Some(relid);
        }
    }
    let sn = source_name.filter(|s| !s.is_empty())?;
    Spi::connect(|client| -> Result<Option<pg_sys::Oid>> {
        let mut rows = client.select(
            "SELECT c.oid
             FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             WHERE c.oid = pg_catalog.to_regclass($1)::oid
               AND n.nspname NOT IN ('lamina', 'pg_catalog', 'information_schema')
               AND n.nspname NOT LIKE 'pg_toast%'",
            None,
            &[sn.into()],
        )?;
        Ok(rows
            .next()
            .and_then(|r| r.get::<pg_sys::Oid>(1).ok().flatten()))
    })
    .ok()
    .flatten()
}

/// Cleanup trigger on `DELETE FROM lamina.tables`: drops source triggers, drops delta table,
/// and schedules the table's Format v2 directory for removal on commit.
pub(crate) fn handle_cleanup_trigger(trigger: &pgrx::PgTrigger<'_>) -> Result<()> {
    let Some(old_tuple) = trigger.old() else {
        return Ok(());
    };
    let table_id = match old_tuple.get_by_name::<i64>("id") {
        Ok(Some(id)) => id,
        _ => return Ok(()),
    };
    let source_relid = old_tuple
        .get_by_name::<pg_sys::Oid>("source_relid")
        .ok()
        .flatten();
    let source_name = old_tuple
        .get_by_name::<String>("source_name")
        .ok()
        .flatten();
    let delta_table = old_tuple
        .get_by_name::<String>("delta_table")
        .ok()
        .flatten();

    if let Some(relid) = resolve_detach_target_relid(source_relid, source_name.as_deref()) {
        if unsafe {
            pg_sys::ConditionalLockRelationOid(
                relid,
                pg_sys::AccessExclusiveLock as pg_sys::LOCKMODE,
            )
        } {
            let _ = detach_source_triggers(relid, table_id);
        } else {
            native_store::schedule_detach_on_commit(relid.to_u32(), table_id);
        }
    }
    if let Some(dt) = delta_table {
        let qdelta = qualified_delta_table(&dt);
        let _ = Spi::run(&format!("DROP TABLE IF EXISTS {qdelta}"));
    }
    if let Ok(dir) = native_store::table_dir(table_id) {
        if dir.exists() {
            native_store::schedule_retire_on_commit(table_id, dir);
        }
    }
    native_store::schedule_prune_empty_db_dirs_on_commit();
    let is_empty =
        Spi::get_one::<bool>("SELECT NOT EXISTS (SELECT 1 FROM lamina.tables)")?.unwrap_or(false);
    if is_empty {
        native_store::schedule_empty_db_cleanup_on_commit();
    }
    Ok(())
}

/// Statement-level `BEFORE TRUNCATE ON lamina.tables` cleanup trigger:
/// detaches source triggers (or defers if source relation is concurrently DML-locked),
/// drops delta tables, and schedules Format v2 table directories (and empty DB cleanup)
/// for removal on commit.
pub(crate) fn handle_cleanup_tables_truncate() -> Result<()> {
    let rows_to_clean = Spi::connect(
        |client| -> Result<Vec<(i64, Option<pg_sys::Oid>, Option<String>, Option<String>)>> {
            let rows = client.select(
                "SELECT id, source_relid, source_name, delta_table FROM lamina.tables",
                None,
                &[],
            )?;
            let mut out = Vec::new();
            for r in rows {
                if let Some(id) = r.get::<i64>(1)? {
                    out.push((
                        id,
                        r.get::<pg_sys::Oid>(2)?,
                        r.get::<String>(3)?,
                        r.get::<String>(4)?,
                    ));
                }
            }
            Ok(out)
        },
    )?;

    for (table_id, source_relid, source_name, delta_table) in rows_to_clean {
        if let Some(relid) = resolve_detach_target_relid(source_relid, source_name.as_deref()) {
            if unsafe {
                pg_sys::ConditionalLockRelationOid(
                    relid,
                    pg_sys::AccessExclusiveLock as pg_sys::LOCKMODE,
                )
            } {
                let _ = detach_source_triggers(relid, table_id);
            } else {
                native_store::schedule_detach_on_commit(relid.to_u32(), table_id);
            }
        }
        if let Some(dt) = delta_table {
            let qdelta = qualified_delta_table(&dt);
            let _ = Spi::run(&format!("DROP TABLE IF EXISTS {qdelta}"));
        }
        if let Ok(dir) = native_store::table_dir(table_id) {
            if dir.exists() {
                native_store::schedule_retire_on_commit(table_id, dir);
            }
        }
    }
    native_store::schedule_empty_db_cleanup_on_commit();
    Ok(())
}

pub(crate) struct TableSyncMeta {
    pub(crate) table_name: String,
    pub(crate) source_name: String,
    pub(crate) source_relid: Option<pg_sys::Oid>,
    pub(crate) source_relfilenode: Option<pg_sys::Oid>,
    pub(crate) delta_table: Option<String>,
    pub(crate) sort_keys: Vec<String>,
    pub(crate) columns: Vec<SourceColumn>,
    pub(crate) row_count: i64,
    pub(crate) part_count: i64,
    pub(crate) partition_by: Option<String>,
}

fn load_table_sync_meta(table_id: i64) -> Result<Option<TableSyncMeta>> {
    let has_relfilenode = schema::has_source_relfilenode_column();
    Spi::connect_mut(|client| -> Result<Option<TableSyncMeta>> {
        let mut rows = if has_relfilenode {
            client.update(
                "SELECT t.source_name, t.source_relid, t.delta_table, t.sort_keys, t.source_schema::text, t.row_count,
                        (SELECT count(*)::bigint FROM lamina.parts p WHERE p.table_id = t.id),
                        t.source_relfilenode, t.name, t.partition_by
                 FROM lamina.tables t
                 WHERE t.id = $1 AND t.format_version = 2",
                None,
                &[table_id.into()],
            )?
        } else {
            client.update(
                "SELECT t.source_name, t.source_relid, t.delta_table, t.sort_keys, t.source_schema::text, t.row_count,
                        (SELECT count(*)::bigint FROM lamina.parts p WHERE p.table_id = t.id),
                        NULL::oid, t.name, t.partition_by
                 FROM lamina.tables t
                 WHERE t.id = $1 AND t.format_version = 2",
                None,
                &[table_id.into()],
            )?
        };
        let Some(row) = rows.next() else {
            return Ok(None);
        };
        let source_name = row.get::<String>(1)?.unwrap_or_default();
        let source_relid = row.get::<pg_sys::Oid>(2)?;
        let delta_table = row.get::<String>(3)?;
        let sort_keys = row.get::<Vec<String>>(4)?.unwrap_or_default();
        let schema_str = row
            .get::<String>(5)?
            .ok_or("missing source_schema on lamina v2 table")?;
        let row_count = row.get::<i64>(6)?.unwrap_or(0);
        let part_count = row.get::<i64>(7)?.unwrap_or(0);
        let source_relfilenode = row.get::<pg_sys::Oid>(8)?;
        let table_name = row.get::<String>(9)?.unwrap_or_default();
        let partition_by = row.get::<String>(10)?;
        let val: serde_json::Value = serde_json::from_str(&schema_str)?;
        let columns = schema::source_schema_from_json(&val)?;
        Ok(Some(TableSyncMeta {
            table_name,
            source_name,
            source_relid,
            source_relfilenode,
            delta_table,
            sort_keys,
            columns,
            row_count,
            part_count,
            partition_by,
        }))
    })
}

pub(crate) struct SecCtxGuard {
    saved_uid: pg_sys::Oid,
    saved_sec_ctx: std::ffi::c_int,
}

impl SecCtxGuard {
    pub(crate) unsafe fn enter_superuser() -> Self {
        let mut saved_uid = pg_sys::InvalidOid;
        let mut saved_sec_ctx: std::ffi::c_int = 0;
        pg_sys::GetUserIdAndSecContext(&mut saved_uid, &mut saved_sec_ctx);
        pg_sys::SetUserIdAndSecContext(
            pg_sys::Oid::from(pg_sys::BOOTSTRAP_SUPERUSERID),
            saved_sec_ctx | (pg_sys::SECURITY_LOCAL_USERID_CHANGE as std::ffi::c_int),
        );
        Self {
            saved_uid,
            saved_sec_ctx,
        }
    }
}

impl Drop for SecCtxGuard {
    fn drop(&mut self) {
        unsafe {
            pg_sys::SetUserIdAndSecContext(self.saved_uid, self.saved_sec_ctx);
        }
    }
}

/// Detach any Format v2 tables linked to `relid` when `DROP TABLE` fires (`OAT_DROP`).
/// Uses `SecCtxGuard` so non-superuser `DROP TABLE` DDL can inspect/update `lamina`
/// metadata without schema-permission failures, and `FOR UPDATE SKIP LOCKED` to remain
/// deadlock-free (since `DROP TABLE` already holds `AccessExclusiveLock(relid)`).
pub(crate) fn handle_source_relation_drop(relid: pg_sys::Oid) -> Result<()> {
    if relid == pg_sys::InvalidOid {
        return Ok(());
    }
    let _sec_guard = unsafe { SecCtxGuard::enter_superuser() };
    let _snap_guard = convert::TransactionSnapshotGuard::ensure_active();
    // During OAT_DROP, dependent triggers on `relid` may already be deleted,
    // while `pg_class`/`pg_namespace` for `relid` is still present. Verify the
    // dropping relation is non-reserved and matches `source_name` before
    // detaching or dropping `lamina._delta_<id>` (prevents post-pg_restore
    // source_relid collisions from detaching an unrelated table).
    let rel_identity = Spi::connect_mut(|client| -> Result<Option<(String, String)>> {
        let mut rows = client.update(
            "SELECT n.nspname::text, pg_catalog.format('%I.%I', n.nspname, c.relname)
             FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             WHERE c.oid = $1",
            None,
            &[relid.into()],
        )?;
        match rows.next() {
            Some(r) => match (r.get::<String>(1)?, r.get::<String>(2)?) {
                (Some(nsp), Some(qname)) => Ok(Some((nsp, qname))),
                _ => Ok(None),
            },
            None => Ok(None),
        }
    })?;
    let Some((nspname, live_qname)) = rel_identity else {
        return Ok(());
    };
    if schema::is_reserved_source_schema(&nspname) {
        return Ok(());
    }

    let targets = Spi::connect_mut(|client| -> Result<Vec<(i64, Option<String>)>> {
        let rows = client.update(
            "SELECT id, source_name, delta_table
             FROM lamina.tables
             WHERE source_relid = $1
             ORDER BY id
             FOR UPDATE SKIP LOCKED",
            None,
            &[relid.into()],
        )?;
        let mut out = Vec::new();
        for r in rows {
            if let Some(id) = r.get::<i64>(1)? {
                let source_name = r.get::<String>(2)?.unwrap_or_default();
                if !source_identity_matches(&live_qname, &source_name) {
                    pgrx::warning!(
                        "pg_lamina: skipping detach on DROP TABLE {} (OID {}) because lamina.tables row id={} expects source_name='{}'",
                        live_qname,
                        relid.to_u32(),
                        id,
                        source_name
                    );
                    continue;
                }
                out.push((id, r.get::<String>(3)?));
            }
        }
        Ok(out)
    })?;

    if targets.is_empty() {
        return Ok(());
    }

    let has_sync_state = Spi::connect_mut(|client| -> Result<bool> {
        let mut rows = client.update(
            "SELECT pg_catalog.to_regclass('lamina.sync_state') IS NOT NULL",
            None,
            &[],
        )?;
        Ok(rows
            .next()
            .and_then(|r| r.get::<bool>(1).ok().flatten())
            .unwrap_or(false))
    })?;

    let has_relfilenode = schema::has_source_relfilenode_column();
    for (table_id, delta_table) in targets {
        Spi::connect_mut(|client| -> Result<()> {
            if has_relfilenode {
                client.update(
                    "UPDATE lamina.tables
                     SET source_relid = NULL,
                         source_relfilenode = NULL,
                         delta_table = NULL
                     WHERE id = $1",
                    None,
                    &[table_id.into()],
                )?;
            } else {
                client.update(
                    "UPDATE lamina.tables
                     SET source_relid = NULL,
                         delta_table = NULL
                     WHERE id = $1",
                    None,
                    &[table_id.into()],
                )?;
            }
            if has_sync_state {
                client.update(
                    "UPDATE lamina.sync_state
                     SET pending_inserts = 0,
                         needs_rebuild = false,
                         dirty_since = NULL,
                         last_error = COALESCE(last_error, 'linked source heap table was dropped')
                     WHERE table_id = $1",
                    None,
                    &[table_id.into()],
                )?;
            }
            Ok(())
        })?;
        if let Some(dt) = delta_table {
            let qdelta = qualified_delta_table(&dt);
            Spi::run(&format!("DROP TABLE IF EXISTS {qdelta}"))?;
        }
    }
    Ok(())
}

fn lamina_catalog_ready() -> bool {
    unsafe {
        if !pg_sys::IsTransactionState() || pg_sys::MyDatabaseId == pg_sys::InvalidOid {
            return false;
        }
        let lamina_nsp = pg_sys::get_namespace_oid(c"lamina".as_ptr(), true);
        lamina_nsp != pg_sys::InvalidOid
            && pg_sys::get_relname_relid(c"tables".as_ptr(), lamina_nsp) != pg_sys::InvalidOid
            && pg_sys::get_relname_relid(c"sync_state".as_ptr(), lamina_nsp) != pg_sys::InvalidOid
    }
}

/// `ON table_rewrite` event trigger handler: detects heap rewrites (such as
/// `ALTER TABLE ... ALTER COLUMN ... TYPE ... USING ...`) on linked source heap tables,
/// marks `lamina.sync_state.needs_rebuild = true` + `dirty_since`, and schedules a dirty-DB
/// marker on commit. Preserves canonical lock order (`source -> lamina.tables -> lamina.sync_state`).
pub(crate) fn handle_table_rewrite_event() -> Result<()> {
    if !lamina_catalog_ready() {
        return Ok(());
    }
    let _sec_guard = unsafe { SecCtxGuard::enter_superuser() };
    let _snap_guard = convert::TransactionSnapshotGuard::ensure_active();

    let rewrite_oid = Spi::connect_mut(|client| -> Result<Option<pg_sys::Oid>> {
        let mut rows = client.update(
            "SELECT pg_catalog.pg_event_trigger_table_rewrite_oid()",
            None,
            &[],
        )?;
        Ok(rows
            .next()
            .and_then(|r| r.get::<pg_sys::Oid>(1).ok().flatten()))
    })?;
    let Some(relid) = rewrite_oid.filter(|&oid| oid != pg_sys::InvalidOid) else {
        return Ok(());
    };
    let Some((nspname, live_qname, _live_relfilenode, _live_cols_res)) =
        schema::inspect_open_source_identity(relid)?
    else {
        return Ok(());
    };
    if schema::is_reserved_source_schema(&nspname) {
        return Ok(());
    }

    let marked = Spi::connect_mut(|client| -> Result<bool> {
        let rows = client.update(
            "SELECT t.id, t.source_name
             FROM lamina.tables t
             WHERE t.source_relid = $1
               AND t.format_version = 2
               AND EXISTS (
                   SELECT 1
                   FROM pg_catalog.pg_trigger tg
                   WHERE NOT tg.tgisinternal
                     AND tg.tgrelid = $1
                     AND tg.tgname IN (
                         '_lamina_insert_' || t.id::text,
                         '_lamina_mutate_' || t.id::text
                     )
               )
             ORDER BY t.id
             FOR UPDATE OF t",
            None,
            &[relid.into()],
        )?;
        let mut table_ids = Vec::new();
        for r in rows {
            if let Some(id) = r.get::<i64>(1)? {
                let source_name = r.get::<String>(2)?.unwrap_or_default();
                if source_identity_matches(&live_qname, &source_name) {
                    table_ids.push(id);
                }
            }
        }
        if table_ids.is_empty() {
            return Ok(false);
        }
        for tid in table_ids {
            client.update(
                "UPDATE lamina.sync_state
                 SET needs_rebuild = true,
                     dirty_since = COALESCE(dirty_since, now())
                 WHERE table_id = $1",
                None,
                &[tid.into()],
            )?;
        }
        Ok(true)
    })?;

    if marked {
        native_store::schedule_mark_db_dirty_on_commit(native_store::current_db_oid());
    }
    Ok(())
}

/// `ON ddl_command_end WHEN TAG IN ('ALTER TABLE')` event trigger handler:
/// detects non-rewriting `ALTER TABLE` changes (`ADD/DROP/RENAME COLUMN`, `RENAME TO`,
/// `SET SCHEMA`, binary-coercible `ALTER COLUMN TYPE`) on linked source heap tables,
/// syncs `lamina.tables.source_name`, and marks `lamina.sync_state.needs_rebuild = true`
/// when schema or `relfilenode` changed.
pub(crate) fn handle_ddl_command_end_event() -> Result<()> {
    if !lamina_catalog_ready() {
        return Ok(());
    }
    let _sec_guard = unsafe { SecCtxGuard::enter_superuser() };
    let _snap_guard = convert::TransactionSnapshotGuard::ensure_active();

    let relids = Spi::connect_mut(|client| -> Result<Vec<pg_sys::Oid>> {
        let rows = client.update(
            "SELECT DISTINCT objid
             FROM pg_catalog.pg_event_trigger_ddl_commands()
             WHERE classid = 'pg_catalog.pg_class'::regclass
               AND object_type IN ('table', 'table column')
               AND objid IS NOT NULL
             ORDER BY objid",
            None,
            &[],
        )?;
        let mut out = Vec::new();
        for r in rows {
            if let Some(oid) = r.get::<pg_sys::Oid>(1)? {
                if oid != pg_sys::InvalidOid {
                    out.push(oid);
                }
            }
        }
        Ok(out)
    })?;

    if relids.is_empty() {
        return Ok(());
    }

    let has_relfilenode = schema::has_source_relfilenode_column();
    let mut any_dirty = false;
    for relid in relids {
        let linked = Spi::connect_mut(
            |client| -> Result<Vec<(i64, String, Vec<SourceColumn>, Option<pg_sys::Oid>)>> {
                let rows = if has_relfilenode {
                    client.update(
                        "SELECT t.id, t.source_name, t.source_schema::text, t.source_relfilenode
                         FROM lamina.tables t
                         WHERE t.source_relid = $1
                           AND t.format_version = 2
                           AND EXISTS (
                               SELECT 1
                               FROM pg_catalog.pg_trigger tg
                               WHERE NOT tg.tgisinternal
                                 AND tg.tgrelid = $1
                                 AND tg.tgname IN (
                                     '_lamina_insert_' || t.id::text,
                                     '_lamina_mutate_' || t.id::text
                                 )
                           )
                         ORDER BY t.id
                         FOR UPDATE OF t",
                        None,
                        &[relid.into()],
                    )?
                } else {
                    client.update(
                        "SELECT t.id, t.source_name, t.source_schema::text, NULL::oid
                         FROM lamina.tables t
                         WHERE t.source_relid = $1
                           AND t.format_version = 2
                           AND EXISTS (
                               SELECT 1
                               FROM pg_catalog.pg_trigger tg
                               WHERE NOT tg.tgisinternal
                                 AND tg.tgrelid = $1
                                 AND tg.tgname IN (
                                     '_lamina_insert_' || t.id::text,
                                     '_lamina_mutate_' || t.id::text
                                 )
                           )
                         ORDER BY t.id
                         FOR UPDATE OF t",
                        None,
                        &[relid.into()],
                    )?
                };
                let mut out = Vec::new();
                for r in rows {
                    let Some(id) = r.get::<i64>(1)? else {
                        continue;
                    };
                    let source_name = r.get::<String>(2)?.unwrap_or_default();
                    let schema_str = r.get::<String>(3)?;
                    let cols = match schema_str {
                        Some(s) => {
                            let val: serde_json::Value = serde_json::from_str(&s)?;
                            schema::source_schema_from_json(&val)?
                        }
                        None => Vec::new(),
                    };
                    let filenode = r.get::<pg_sys::Oid>(4)?;
                    out.push((id, source_name, cols, filenode));
                }
                Ok(out)
            },
        )?;

        if linked.is_empty() {
            continue;
        }

        let Some((nspname, live_qname, live_relfilenode, live_cols_res)) =
            schema::inspect_open_source_identity(relid)?
        else {
            continue;
        };
        if schema::is_reserved_source_schema(&nspname) {
            continue;
        }

        for (tid, old_source_name, stored_cols, stored_fn) in linked {
            if live_qname != old_source_name {
                Spi::connect_mut(|client| -> Result<()> {
                    client.update(
                        "UPDATE lamina.tables SET source_name = $1 WHERE id = $2",
                        None,
                        &[live_qname.as_str().into(), tid.into()],
                    )?;
                    Ok(())
                })?;
            }

            let schema_changed = match &live_cols_res {
                Ok(live_cols) => {
                    live_cols.is_empty() || !schema::heap_schema_matches(&stored_cols, live_cols)
                }
                // Unsupported newly added column type: mark dirty so reconcile surfaces the error.
                Err(_) => true,
            };
            let relfilenode_changed = stored_fn.is_some_and(|fn_oid| {
                live_relfilenode != pg_sys::InvalidOid && fn_oid != live_relfilenode
            });

            if schema_changed || relfilenode_changed {
                Spi::connect_mut(|client| -> Result<()> {
                    client.update(
                        "UPDATE lamina.sync_state
                         SET needs_rebuild = true,
                             dirty_since = COALESCE(dirty_since, now())
                         WHERE table_id = $1",
                        None,
                        &[tid.into()],
                    )?;
                    Ok(())
                })?;
                any_dirty = true;
            }
        }
    }

    if any_dirty {
        native_store::schedule_mark_db_dirty_on_commit(native_store::current_db_oid());
    }
    Ok(())
}

pub(crate) trait BatchStream {
    fn next_batch(&mut self) -> Result<Option<RecordBatch>>;
}

pub(crate) struct PartGranuleStream {
    pub(crate) reader: Arc<PartReader>,
    pub(crate) col_map: Vec<usize>,
    pub(crate) next_granule: usize,
    pub(crate) granule_count: usize,
}

impl BatchStream for PartGranuleStream {
    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        if self.next_granule >= self.granule_count {
            return Ok(None);
        }
        let g = self.next_granule;
        self.next_granule += 1;
        let batch = self
            .reader
            .read_granules_batch(&self.col_map, &[g])
            .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
        Ok(Some(batch))
    }
}

struct SpiDeltaStream<'a, 'b> {
    cursor: &'a mut pgrx::spi::SpiCursor<'b>,
    schema: &'a Arc<arrow::datatypes::Schema>,
}

impl<'a, 'b> BatchStream for SpiDeltaStream<'a, 'b> {
    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        convert::fetch::next(self.cursor, self.schema)
    }
}

#[inline]
fn cmp_array_row_key(
    a: &dyn Array,
    ra: usize,
    b: &dyn Array,
    rb: usize,
    col_type: ColType,
    is_bpchar: bool,
) -> Ordering {
    match (a.is_null(ra), b.is_null(rb)) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater, // ASC NULLS LAST
        (false, true) => Ordering::Less,
        (false, false) => match col_type {
            ColType::Bool => {
                let aa = a.as_any().downcast_ref::<BooleanArray>().unwrap();
                let bb = b.as_any().downcast_ref::<BooleanArray>().unwrap();
                aa.value(ra).cmp(&bb.value(rb))
            }
            ColType::I16 => {
                let aa = a.as_any().downcast_ref::<Int16Array>().unwrap();
                let bb = b.as_any().downcast_ref::<Int16Array>().unwrap();
                aa.value(ra).cmp(&bb.value(rb))
            }
            ColType::I32 => {
                let aa = a.as_any().downcast_ref::<Int32Array>().unwrap();
                let bb = b.as_any().downcast_ref::<Int32Array>().unwrap();
                aa.value(ra).cmp(&bb.value(rb))
            }
            ColType::Date32 => {
                let aa = a.as_any().downcast_ref::<Date32Array>().unwrap();
                let bb = b.as_any().downcast_ref::<Date32Array>().unwrap();
                aa.value(ra).cmp(&bb.value(rb))
            }
            ColType::I64 => {
                let aa = a.as_any().downcast_ref::<Int64Array>().unwrap();
                let bb = b.as_any().downcast_ref::<Int64Array>().unwrap();
                aa.value(ra).cmp(&bb.value(rb))
            }
            ColType::TsMicro => {
                let aa = a
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap();
                let bb = b
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap();
                aa.value(ra).cmp(&bb.value(rb))
            }
            ColType::F64 => {
                let aa = a.as_any().downcast_ref::<Float64Array>().unwrap();
                let bb = b.as_any().downcast_ref::<Float64Array>().unwrap();
                pg_f64_cmp(aa.value(ra), bb.value(rb))
            }
            ColType::Utf8 => {
                let aa = a.as_any().downcast_ref::<StringArray>().unwrap();
                let bb = b.as_any().downcast_ref::<StringArray>().unwrap();
                if is_bpchar {
                    trim_bpchar_bytes(aa.value(ra).as_bytes())
                        .cmp(trim_bpchar_bytes(bb.value(rb).as_bytes()))
                } else {
                    aa.value(ra).as_bytes().cmp(bb.value(rb).as_bytes())
                }
            }
        },
    }
}

struct MergeCursor<'a> {
    stream: Box<dyn BatchStream + 'a>,
    batch: RecordBatch,
    row: usize,
}

#[inline]
fn cmp_cursors(
    a: &MergeCursor<'_>,
    b: &MergeCursor<'_>,
    sort_key_ordinals: &[usize],
    col_types: &[ColType],
    col_is_bpchar: &[bool],
) -> Ordering {
    for &ord in sort_key_ordinals {
        let c = cmp_array_row_key(
            a.batch.column(ord).as_ref(),
            a.row,
            b.batch.column(ord).as_ref(),
            b.row,
            col_types[ord],
            col_is_bpchar.get(ord).copied().unwrap_or(false),
        );
        if c != Ordering::Equal {
            return c;
        }
    }
    Ordering::Equal
}

fn sift_down_heap(
    heap: &mut [usize],
    mut idx: usize,
    cursors: &[MergeCursor<'_>],
    sort_key_ordinals: &[usize],
    col_types: &[ColType],
    col_is_bpchar: &[bool],
) {
    let n = heap.len();
    loop {
        let left = 2 * idx + 1;
        if left >= n {
            break;
        }
        let right = left + 1;
        let mut smallest = left;
        if right < n
            && cmp_cursors(
                &cursors[heap[right]],
                &cursors[heap[left]],
                sort_key_ordinals,
                col_types,
                col_is_bpchar,
            ) == Ordering::Less
        {
            smallest = right;
        }
        if cmp_cursors(
            &cursors[heap[smallest]],
            &cursors[heap[idx]],
            sort_key_ordinals,
            col_types,
            col_is_bpchar,
        ) == Ordering::Less
        {
            heap.swap(idx, smallest);
            idx = smallest;
        } else {
            break;
        }
    }
}

fn next_non_empty_batch(stream: &mut dyn BatchStream) -> Result<Option<RecordBatch>> {
    while let Some(batch) = stream.next_batch()? {
        if batch.num_rows() > 0 {
            return Ok(Some(batch));
        }
    }
    Ok(None)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn merge_streams_into_parts<'a, F>(
    streams: Vec<Box<dyn BatchStream + 'a>>,
    col_types: &[ColType],
    col_is_bpchar: &[bool],
    sort_key_ordinals: &[usize],
    all_sorted: bool,
    start_part_id: i64,
    target_part_rows: usize,
    mut write_part: F,
) -> Result<(i64, Vec<WrittenPartRecord>, i64)>
where
    F: FnMut(i64, &[FlatColumn], usize, bool) -> Result<WrittenPartRecord>,
{
    let new_flat = |cap: usize| -> Vec<FlatColumn> {
        col_types
            .iter()
            .map(|&ct| FlatColumn::new(ct, cap))
            .collect()
    };

    let mut flat_cols = new_flat(65_536);
    let mut part_rows: usize = 0;
    let mut total_rows: i64 = 0;
    let mut next_part_id = start_part_id;
    let mut parts = Vec::new();

    if sort_key_ordinals.is_empty() || !all_sorted {
        let write_sorted = !sort_key_ordinals.is_empty();
        for mut stream in streams {
            while let Some(batch) = stream.next_batch()? {
                let n = batch.num_rows();
                if n == 0 {
                    continue;
                }
                for (c, arr) in batch.columns().iter().enumerate() {
                    flat_cols[c].push_array(arr)?;
                }
                part_rows += n;
                total_rows += n as i64;
                if part_rows >= target_part_rows {
                    let rec = write_part(next_part_id, &flat_cols, part_rows, !write_sorted)?;
                    parts.push(rec);
                    next_part_id += 1;
                    part_rows = 0;
                    flat_cols = new_flat(65_536);
                }
            }
        }
        if part_rows > 0 {
            let rec = write_part(next_part_id, &flat_cols, part_rows, !write_sorted)?;
            parts.push(rec);
            next_part_id += 1;
        }
        return Ok((total_rows, parts, next_part_id));
    }

    // Streaming k-way merge over sorted cursors (`ASC NULLS LAST`).
    let mut cursors: Vec<MergeCursor<'a>> = Vec::with_capacity(streams.len());
    for mut stream in streams {
        if let Some(batch) = next_non_empty_batch(stream.as_mut())? {
            cursors.push(MergeCursor {
                stream,
                batch,
                row: 0,
            });
        }
    }

    let mut heap: Vec<usize> = (0..cursors.len()).collect();
    for idx in (0..heap.len() / 2).rev() {
        sift_down_heap(
            &mut heap,
            idx,
            &cursors,
            sort_key_ordinals,
            col_types,
            col_is_bpchar,
        );
    }

    while !heap.is_empty() {
        if heap.len() == 1 {
            let cur_idx = heap.pop().unwrap();
            let cur = &mut cursors[cur_idx];
            let rem = cur.batch.num_rows() - cur.row;
            if rem > 0 {
                let push_batch = if cur.row == 0 {
                    cur.batch.clone()
                } else {
                    cur.batch.slice(cur.row, rem)
                };
                for (c, arr) in push_batch.columns().iter().enumerate() {
                    flat_cols[c].push_array(arr)?;
                }
                part_rows += rem;
                total_rows += rem as i64;
                if part_rows >= target_part_rows {
                    let rec = write_part(next_part_id, &flat_cols, part_rows, true)?;
                    parts.push(rec);
                    next_part_id += 1;
                    part_rows = 0;
                    flat_cols = new_flat(65_536);
                }
            }
            while let Some(batch) = next_non_empty_batch(cur.stream.as_mut())? {
                let n = batch.num_rows();
                for (c, arr) in batch.columns().iter().enumerate() {
                    flat_cols[c].push_array(arr)?;
                }
                part_rows += n;
                total_rows += n as i64;
                if part_rows >= target_part_rows {
                    let rec = write_part(next_part_id, &flat_cols, part_rows, true)?;
                    parts.push(rec);
                    next_part_id += 1;
                    part_rows = 0;
                    flat_cols = new_flat(65_536);
                }
            }
            break;
        }

        let best = heap[0];
        let row = cursors[best].row;
        for (c, arr) in cursors[best].batch.columns().iter().enumerate() {
            flat_cols[c].push_array_row(arr.as_ref(), row)?;
        }
        part_rows += 1;
        total_rows += 1;

        cursors[best].row += 1;
        if cursors[best].row >= cursors[best].batch.num_rows() {
            if let Some(next_b) = next_non_empty_batch(cursors[best].stream.as_mut())? {
                cursors[best].batch = next_b;
                cursors[best].row = 0;
                sift_down_heap(
                    &mut heap,
                    0,
                    &cursors,
                    sort_key_ordinals,
                    col_types,
                    col_is_bpchar,
                );
            } else {
                let last = heap.pop().unwrap();
                if !heap.is_empty() {
                    heap[0] = last;
                    sift_down_heap(
                        &mut heap,
                        0,
                        &cursors,
                        sort_key_ordinals,
                        col_types,
                        col_is_bpchar,
                    );
                }
            }
        } else {
            sift_down_heap(
                &mut heap,
                0,
                &cursors,
                sort_key_ordinals,
                col_types,
                col_is_bpchar,
            );
        }

        if part_rows >= target_part_rows {
            let rec = write_part(next_part_id, &flat_cols, part_rows, true)?;
            parts.push(rec);
            next_part_id += 1;
            part_rows = 0;
            flat_cols = new_flat(65_536);
        }
    }

    if part_rows > 0 {
        let rec = write_part(next_part_id, &flat_cols, part_rows, true)?;
        parts.push(rec);
        next_part_id += 1;
    }

    Ok((total_rows, parts, next_part_id))
}

/// Merge all committed `lamina.parts` (preserving `append_table` and Parquet rows) plus
/// any buffered `_delta_<id>` inserts into clean Format v2 part(s), then swap catalog & retire
/// old parts on commit.
fn compact_parts_and_delta(
    table_id: i64,
    next_part_id: i64,
    meta: &TableSyncMeta,
    pending_inserts: i64,
    is_parquet: bool,
) -> Result<ReconcileOutcome> {
    if meta.columns.is_empty() {
        return Err("zero-column tables are unsupported".into());
    }
    let codec = crate::configured_storage_compression();
    let arrow_schema = schema::source_arrow_schema(&meta.columns)?;
    let col_types: Vec<ColType> = arrow_schema
        .fields()
        .iter()
        .map(|f| ColType::from_arrow(f.data_type()))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let effective_sort_keys: Vec<String> = meta
        .sort_keys
        .iter()
        .filter(|k| meta.columns.iter().any(|c| c.name == **k))
        .cloned()
        .collect();
    let sort_key_ordinals: Vec<usize> = effective_sort_keys
        .iter()
        .filter_map(|k| arrow_schema.index_of(k).ok())
        .collect();

    let has_is_appended = schema::has_is_appended_column();
    let old_parts: Vec<(String, bool)> = Spi::connect_mut(
        |client| -> Result<Vec<(String, bool)>> {
            let rows = if has_is_appended {
                client.update(
                    "SELECT rel_path, is_appended FROM lamina.parts WHERE table_id = $1 ORDER BY part_id",
                    None,
                    &[table_id.into()],
                )?
            } else {
                client.update(
                    "SELECT rel_path, false FROM lamina.parts WHERE table_id = $1 ORDER BY part_id",
                    None,
                    &[table_id.into()],
                )?
            };
            let mut out = Vec::new();
            for r in rows {
                if let Some(p) = r.get::<String>(1)? {
                    let is_app = r.get::<bool>(2)?.unwrap_or(false);
                    out.push((p, is_app));
                }
            }
            Ok(out)
        },
    )?;
    let old_rel_paths: Vec<String> = old_parts.iter().map(|(p, _)| p.clone()).collect();

    let mut part_sources: Vec<(Arc<PartReader>, Vec<usize>)> = Vec::with_capacity(old_parts.len());
    let mut appended_sources: Vec<(Arc<PartReader>, Vec<usize>)> = Vec::new();
    for (rel, is_app) in &old_parts {
        let dir = native_store::resolve_part_dir(rel)?;
        let reader = Arc::new(PartReader::open(&dir)?);
        if reader.meta().row_count == 0 {
            continue;
        }
        let mut col_map = Vec::with_capacity(meta.columns.len());
        for (c, col) in meta.columns.iter().enumerate() {
            let idx = reader
                .meta()
                .columns
                .iter()
                .position(|pc| pc.name == col.name)
                .ok_or_else(|| {
                    format!(
                        "part {} missing column '{}' during compaction",
                        dir.display(),
                        col.name
                    )
                })?;
            if reader.meta().columns[idx].col_type != col_types[c] {
                return Err(format!(
                    "part {} column '{}' type mismatch during compaction",
                    dir.display(),
                    col.name
                )
                .into());
            }
            col_map.push(idx);
        }
        if !is_parquet && *is_app {
            appended_sources.push((reader, col_map));
        } else {
            part_sources.push((reader, col_map));
        }
    }

    let check_sorted = |srcs: &[(Arc<PartReader>, Vec<usize>)]| {
        srcs.iter().all(|(p, col_map)| {
            let p_sk = &p.meta().sort_keys;
            p_sk.len() == sort_key_ordinals.len()
                && sort_key_ordinals
                    .iter()
                    .zip(p_sk.iter())
                    .all(|(&t_ord, &p_ord)| col_map[t_ord] == p_ord)
        })
    };
    let all_parts_sorted = check_sorted(&part_sources);
    let all_appended_sorted = check_sorted(&appended_sources);

    let delta_info = if pending_inserts > 0 && !is_parquet {
        let delta_name = meta
            .delta_table
            .as_deref()
            .ok_or("missing delta_table for compaction flush")?;
        let qdelta = qualified_delta_table(delta_name);
        let sql = convert::build_select_sql(&qdelta, &meta.columns, &effective_sort_keys);
        Some((qdelta, sql))
    } else {
        None
    };

    let col_is_bpchar: Vec<bool> = meta.columns.iter().map(|c| c.type_oid == 1042).collect();

    let (heap_total, new_parts, mid_next_part_id) = if let Some((_, ref delta_sql)) = delta_info {
        let _snap_guard = convert::TransactionSnapshotGuard::push();
        Spi::connect(|client| -> Result<(i64, Vec<WrittenPartRecord>, i64)> {
            let mut cursor = client.open_cursor(delta_sql, &[]);
            let mut streams: Vec<Box<dyn BatchStream + '_>> =
                Vec::with_capacity(part_sources.len() + 1);
            for (reader, col_map) in &part_sources {
                let granule_count = reader.meta().granule_count as usize;
                streams.push(Box::new(PartGranuleStream {
                    reader: reader.clone(),
                    col_map: col_map.clone(),
                    next_granule: 0,
                    granule_count,
                }));
            }
            streams.push(Box::new(SpiDeltaStream {
                cursor: &mut cursor,
                schema: &arrow_schema,
            }));
            merge_streams_into_parts(
                streams,
                &col_types,
                &col_is_bpchar,
                &sort_key_ordinals,
                all_parts_sorted,
                next_part_id,
                TARGET_PART_ROWS,
                |pid, flat_cols, rows, already_sorted| {
                    ingest_v2::write_flat_columns_as_part(
                        table_id,
                        pid,
                        &meta.columns,
                        &col_types,
                        &sort_key_ordinals,
                        flat_cols,
                        rows,
                        already_sorted,
                        codec,
                    )
                },
            )
        })?
    } else {
        let mut streams: Vec<Box<dyn BatchStream>> = Vec::with_capacity(part_sources.len());
        for (reader, col_map) in &part_sources {
            let granule_count = reader.meta().granule_count as usize;
            streams.push(Box::new(PartGranuleStream {
                reader: reader.clone(),
                col_map: col_map.clone(),
                next_granule: 0,
                granule_count,
            }));
        }
        merge_streams_into_parts(
            streams,
            &col_types,
            &col_is_bpchar,
            &sort_key_ordinals,
            all_parts_sorted,
            next_part_id,
            TARGET_PART_ROWS,
            |pid, flat_cols, rows, already_sorted| {
                ingest_v2::write_flat_columns_as_part(
                    table_id,
                    pid,
                    &meta.columns,
                    &col_types,
                    &sort_key_ordinals,
                    flat_cols,
                    rows,
                    already_sorted,
                    codec,
                )
            },
        )?
    };

    let (appended_total, new_appended_parts, new_next_part_id) = if appended_sources.is_empty() {
        (0i64, Vec::new(), mid_next_part_id)
    } else {
        let mut streams: Vec<Box<dyn BatchStream>> = Vec::with_capacity(appended_sources.len());
        for (reader, col_map) in &appended_sources {
            let granule_count = reader.meta().granule_count as usize;
            streams.push(Box::new(PartGranuleStream {
                reader: reader.clone(),
                col_map: col_map.clone(),
                next_granule: 0,
                granule_count,
            }));
        }
        merge_streams_into_parts(
            streams,
            &col_types,
            &col_is_bpchar,
            &sort_key_ordinals,
            all_appended_sorted,
            mid_next_part_id,
            TARGET_PART_ROWS,
            |pid, flat_cols, rows, already_sorted| {
                ingest_v2::write_flat_columns_as_part(
                    table_id,
                    pid,
                    &meta.columns,
                    &col_types,
                    &sort_key_ordinals,
                    flat_cols,
                    rows,
                    already_sorted,
                    codec,
                )
            },
        )?
    };
    let new_total = heap_total + appended_total;

    Spi::connect_mut(|client| -> Result<()> {
        client.update(
            "DELETE FROM lamina.parts WHERE table_id = $1",
            None,
            &[table_id.into()],
        )?;
        Ok(())
    })?;
    convert::insert_part_records_typed(table_id, &new_parts, false)?;
    convert::insert_part_records_typed(table_id, &new_appended_parts, true)?;

    let had_delta = delta_info.is_some();
    if let Some((qdelta, _)) = delta_info {
        Spi::run(&format!("DELETE FROM {qdelta}"))?;
    }

    Spi::connect_mut(|client| -> Result<()> {
        client.update(
            "UPDATE lamina.tables SET row_count = $1 WHERE id = $2",
            None,
            &[new_total.into(), table_id.into()],
        )?;
        client.update(
            "UPDATE lamina.sync_state
             SET pending_inserts = 0,
                 needs_rebuild = false,
                 dirty_since = NULL,
                 next_part_id = $1,
                 last_reconciled_at = now(),
                 last_error = NULL
             WHERE table_id = $2",
            None,
            &[new_next_part_id.into(), table_id.into()],
        )?;
        Ok(())
    })?;

    for rel in old_rel_paths {
        if let Ok(dir) = native_store::resolve_part_dir(&rel) {
            native_store::schedule_retire_on_commit(table_id, dir);
        }
    }

    if had_delta {
        crate::partition::on_base_rebuilt(table_id);
    }

    Ok(ReconcileOutcome::Rebuilt { total: new_total })
}

fn compact_single_partition_locked(
    table_id: i64,
    next_part_id: i64,
    meta: &TableSyncMeta,
    effective_columns: &[SourceColumn],
    pk: &crate::partition::PartitionKey,
    is_parquet: bool,
) -> Result<(i64, i64)> {
    let codec = crate::configured_storage_compression();
    let arrow_schema = schema::source_arrow_schema(effective_columns)?;
    let col_types: Vec<ColType> = arrow_schema
        .fields()
        .iter()
        .map(|f| ColType::from_arrow(f.data_type()))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let effective_sort_keys: Vec<String> = meta
        .sort_keys
        .iter()
        .filter(|k| effective_columns.iter().any(|c| c.name == **k))
        .cloned()
        .collect();
    let sort_key_ordinals: Vec<usize> = effective_sort_keys
        .iter()
        .filter_map(|k| arrow_schema.index_of(k).ok())
        .collect();
    let col_is_bpchar: Vec<bool> = effective_columns
        .iter()
        .map(|c| c.type_oid == 1042)
        .collect();

    let old_parts: Vec<(String, bool)> =
        Spi::connect_mut(|client| -> Result<Vec<(String, bool)>> {
            let rows = client.update(
                "SELECT rel_path, is_appended
                 FROM lamina.parts
                 WHERE table_id = $1 AND partition_is_null = $2 AND partition_key = $3
                 ORDER BY part_id",
                None,
                &[table_id.into(), pk.is_null.into(), pk.key.as_str().into()],
            )?;
            let mut out = Vec::new();
            for r in rows {
                if let Some(p) = r.get::<String>(1)? {
                    out.push((p, r.get::<bool>(2)?.unwrap_or(false)));
                }
            }
            Ok(out)
        })?;
    if old_parts.is_empty() {
        return Ok((0, next_part_id));
    }
    let old_rel_paths: Vec<String> = old_parts.iter().map(|(p, _)| p.clone()).collect();

    let mut part_sources: Vec<(Arc<PartReader>, Vec<usize>)> = Vec::with_capacity(old_parts.len());
    let mut appended_sources: Vec<(Arc<PartReader>, Vec<usize>)> = Vec::new();
    for (rel, is_app) in &old_parts {
        let dir = native_store::resolve_part_dir(rel)?;
        let reader = Arc::new(PartReader::open(&dir)?);
        if reader.meta().row_count == 0 {
            continue;
        }
        let mut col_map = Vec::with_capacity(effective_columns.len());
        for (c, col) in effective_columns.iter().enumerate() {
            let idx = reader
                .meta()
                .columns
                .iter()
                .position(|pc| pc.name == col.name)
                .ok_or_else(|| {
                    format!(
                        "part {} missing column '{}' during partition compaction",
                        dir.display(),
                        col.name
                    )
                })?;
            if reader.meta().columns[idx].col_type != col_types[c] {
                return Err(format!(
                    "part {} column '{}' type mismatch during partition compaction",
                    dir.display(),
                    col.name
                )
                .into());
            }
            col_map.push(idx);
        }
        if !is_parquet && *is_app {
            appended_sources.push((reader, col_map));
        } else {
            part_sources.push((reader, col_map));
        }
    }

    let check_sorted = |srcs: &[(Arc<PartReader>, Vec<usize>)]| {
        srcs.iter().all(|(p, col_map)| {
            let p_sk = &p.meta().sort_keys;
            p_sk.len() == sort_key_ordinals.len()
                && sort_key_ordinals
                    .iter()
                    .zip(p_sk.iter())
                    .all(|(&t_ord, &p_ord)| col_map[t_ord] == p_ord)
        })
    };
    let all_parts_sorted = check_sorted(&part_sources);
    let all_appended_sorted = check_sorted(&appended_sources);

    let (heap_total, new_parts, mid_next_part_id) = if part_sources.is_empty() {
        (0i64, Vec::new(), next_part_id)
    } else {
        let mut streams: Vec<Box<dyn BatchStream>> = Vec::with_capacity(part_sources.len());
        for (reader, col_map) in &part_sources {
            let granule_count = reader.meta().granule_count as usize;
            streams.push(Box::new(PartGranuleStream {
                reader: reader.clone(),
                col_map: col_map.clone(),
                next_granule: 0,
                granule_count,
            }));
        }
        merge_streams_into_parts(
            streams,
            &col_types,
            &col_is_bpchar,
            &sort_key_ordinals,
            all_parts_sorted,
            next_part_id,
            TARGET_PART_ROWS,
            |pid, flat_cols, rows, already_sorted| {
                ingest_v2::write_flat_columns_as_part(
                    table_id,
                    pid,
                    effective_columns,
                    &col_types,
                    &sort_key_ordinals,
                    flat_cols,
                    rows,
                    already_sorted,
                    codec,
                )
            },
        )?
    };

    let (appended_total, new_appended_parts, new_next_part_id) = if appended_sources.is_empty() {
        (0i64, Vec::new(), mid_next_part_id)
    } else {
        let mut streams: Vec<Box<dyn BatchStream>> = Vec::with_capacity(appended_sources.len());
        for (reader, col_map) in &appended_sources {
            let granule_count = reader.meta().granule_count as usize;
            streams.push(Box::new(PartGranuleStream {
                reader: reader.clone(),
                col_map: col_map.clone(),
                next_granule: 0,
                granule_count,
            }));
        }
        merge_streams_into_parts(
            streams,
            &col_types,
            &col_is_bpchar,
            &sort_key_ordinals,
            all_appended_sorted,
            mid_next_part_id,
            TARGET_PART_ROWS,
            |pid, flat_cols, rows, already_sorted| {
                ingest_v2::write_flat_columns_as_part(
                    table_id,
                    pid,
                    effective_columns,
                    &col_types,
                    &sort_key_ordinals,
                    flat_cols,
                    rows,
                    already_sorted,
                    codec,
                )
            },
        )?
    };

    let part_total = heap_total + appended_total;

    Spi::connect_mut(|client| -> Result<()> {
        client.update(
            "DELETE FROM lamina.parts
             WHERE table_id = $1 AND partition_is_null = $2 AND partition_key = $3",
            None,
            &[table_id.into(), pk.is_null.into(), pk.key.as_str().into()],
        )?;
        Ok(())
    })?;

    let wrap_parts =
        |recs: Vec<WrittenPartRecord>| -> Vec<crate::partition::PartitionedWrittenPart> {
            recs.into_iter()
                .map(|record| crate::partition::PartitionedWrittenPart {
                    record,
                    key: pk.clone(),
                })
                .collect()
        };
    crate::partition::insert_part_records_partitioned(table_id, &wrap_parts(new_parts), false)?;
    crate::partition::insert_part_records_partitioned(
        table_id,
        &wrap_parts(new_appended_parts),
        true,
    )?;

    for rel in old_rel_paths {
        if let Ok(dir) = native_store::resolve_part_dir(&rel) {
            native_store::schedule_retire_on_commit(table_id, dir);
        }
    }

    Ok((part_total, new_next_part_id))
}

#[allow(clippy::too_many_arguments)]
fn compact_partitioned_table(
    table_id: i64,
    mut next_part_id: i64,
    meta: &TableSyncMeta,
    pending_inserts: i64,
    is_parquet: bool,
    only_over_threshold: bool,
) -> Result<ReconcileOutcome> {
    let part_by = meta
        .partition_by
        .as_deref()
        .ok_or("missing partition_by during partitioned compaction")?;
    let pexpr = crate::partition::parse_partition_expr(part_by, &meta.columns)?;

    let mut flushed_rel_paths: Vec<String> = Vec::new();
    if pending_inserts > 0 && !is_parquet {
        let arrow_schema = schema::source_arrow_schema(&meta.columns)?;
        let sort_key_ordinals: Vec<usize> = meta
            .sort_keys
            .iter()
            .filter_map(|k| arrow_schema.index_of(k).ok())
            .collect();
        let delta_name = meta
            .delta_table
            .as_deref()
            .ok_or("missing delta_table for compaction flush")?;
        let qdelta = qualified_delta_table(delta_name);
        let select_sql = convert::build_select_sql(&qdelta, &meta.columns, &meta.sort_keys);
        let (added, flushed_parts, new_next) = crate::partition::stream_query_to_parts_partitioned(
            &select_sql,
            table_id,
            next_part_id,
            &meta.columns,
            &arrow_schema,
            &sort_key_ordinals,
            !meta.sort_keys.is_empty(),
            Some(&pexpr),
        )?;
        flushed_rel_paths = flushed_parts
            .iter()
            .map(|p| p.record.rel_path.clone())
            .collect();
        crate::partition::insert_part_records_partitioned(table_id, &flushed_parts, false)?;
        Spi::run(&format!("DELETE FROM {qdelta}"))?;
        next_part_id = new_next;
        let _ = added;
    }

    let target_pks: Vec<(crate::partition::PartitionKey, i64)> =
        Spi::connect_mut(|client| -> Result<_> {
            let rows = client.update(
                "SELECT partition_key, partition_is_null, count(*)::bigint
                 FROM lamina.parts
                 WHERE table_id = $1
                 GROUP BY partition_is_null, partition_key
                 ORDER BY partition_is_null ASC, partition_key ASC",
                None,
                &[table_id.into()],
            )?;
            let mut out = Vec::new();
            for r in rows {
                let key = r.get::<String>(1)?.unwrap_or_default();
                let is_null = r.get::<bool>(2)?.unwrap_or(false);
                let cnt = r.get::<i64>(3)?.unwrap_or(0);
                if !only_over_threshold || cnt >= COMPACT_PART_THRESHOLD {
                    out.push((crate::partition::PartitionKey::from_db(key, is_null), cnt));
                }
            }
            Ok(out)
        })?;

    for (pk, cnt) in target_pks {
        if only_over_threshold && cnt < COMPACT_PART_THRESHOLD {
            continue;
        }
        let (_ptot, new_next) = compact_single_partition_locked(
            table_id,
            next_part_id,
            meta,
            &meta.columns,
            &pk,
            is_parquet,
        )?;
        next_part_id = new_next;
    }

    let new_total = Spi::connect_mut(|client| -> Result<i64> {
        let mut rows = client.update(
            "UPDATE lamina.tables
             SET row_count = COALESCE((SELECT sum(row_count)::bigint FROM lamina.parts WHERE table_id = $1), 0)
             WHERE id = $1
             RETURNING row_count",
            None,
            &[table_id.into()],
        )?;
        let total = rows
            .next()
            .and_then(|r| r.get::<i64>(1).ok().flatten())
            .unwrap_or(0);
        client.update(
            "UPDATE lamina.sync_state
             SET pending_inserts = 0,
                 needs_rebuild = false,
                 dirty_since = NULL,
                 next_part_id = $1,
                 last_reconciled_at = now(),
                 last_error = NULL
             WHERE table_id = $2",
            None,
            &[next_part_id.into(), table_id.into()],
        )?;
        Ok(total)
    })?;

    if !flushed_rel_paths.is_empty() {
        crate::partition::on_base_rows_appended(table_id, &flushed_rel_paths);
    }

    Ok(ReconcileOutcome::Rebuilt { total: new_total })
}

#[allow(clippy::type_complexity)]
pub(crate) fn lock_table_for_partition_op(
    table_id: i64,
) -> Result<(
    Option<pg_sys::Oid>,
    i64,
    bool,
    i64,
    TableSyncMeta,
    bool,
    Option<String>,
    Option<Vec<SourceColumn>>,
)> {
    let lockmode = pg_sys::AccessShareLock as pg_sys::LOCKMODE;
    let mut lock_wait_iters: u32 = 0;
    let mut locked_source_relid: Option<pg_sys::Oid> = None;
    let locked_tbl: (i64, Option<pg_sys::Oid>, String);

    loop {
        let peek = Spi::connect_mut(|client| -> Result<Option<(Option<pg_sys::Oid>, String)>> {
            let mut rows = client.update(
                "SELECT source_relid, source_name
                 FROM lamina.tables
                 WHERE id = $1 AND format_version = 2",
                None,
                &[table_id.into()],
            )?;
            let Some(row) = rows.next() else {
                return Ok(None);
            };
            Ok(Some((
                row.get::<pg_sys::Oid>(1)?,
                row.get::<String>(2)?.unwrap_or_default(),
            )))
        })?;

        let Some((peek_relid, peek_source_name)) = peek else {
            return Err(format!("lamina v2 table id {table_id} not found").into());
        };
        let peek_is_parquet = peek_source_name.starts_with("parquet:");

        let mut acquired_relid: Option<pg_sys::Oid> = None;
        if !peek_is_parquet {
            if let Some(relid) = peek_relid {
                if relid != pg_sys::InvalidOid {
                    let got = if unsafe { pg_sys::ConditionalLockRelationOid(relid, lockmode) } {
                        true
                    } else if lock_wait_iters < 200 {
                        lock_wait_iters += 1;
                        unsafe {
                            pg_sys::CHECK_FOR_INTERRUPTS!();
                            pg_sys::pg_usleep(1000);
                        }
                        continue;
                    } else {
                        unsafe {
                            pg_sys::LockRelationOid(relid, lockmode);
                        }
                        true
                    };
                    if got {
                        acquired_relid = Some(relid);
                    }
                }
            }
        }

        let tbl_row = Spi::connect_mut(
            |client| -> Result<Option<(i64, Option<pg_sys::Oid>, String)>> {
                let mut rows = client.update(
                    "SELECT id, source_relid, source_name
                     FROM lamina.tables
                     WHERE id = $1 AND format_version = 2
                     FOR UPDATE SKIP LOCKED",
                    None,
                    &[table_id.into()],
                )?;
                let Some(row) = rows.next() else {
                    return Ok(None);
                };
                let Some(id) = row.get::<i64>(1)? else {
                    return Ok(None);
                };
                Ok(Some((
                    id,
                    row.get::<pg_sys::Oid>(2)?,
                    row.get::<String>(3)?.unwrap_or_default(),
                )))
            },
        )?;

        let Some(row_tuple) = tbl_row else {
            if let Some(relid) = acquired_relid {
                unsafe {
                    pg_sys::UnlockRelationOid(relid, lockmode);
                }
            }
            let still_exists = Spi::connect_mut(|client| -> Result<bool> {
                let mut rows = client.update(
                    "SELECT EXISTS (SELECT 1 FROM lamina.tables WHERE id = $1 AND format_version = 2)",
                    None,
                    &[table_id.into()],
                )?;
                Ok(rows
                    .next()
                    .and_then(|r| r.get::<bool>(1).ok().flatten())
                    .unwrap_or(false))
            })?;
            if !still_exists {
                return Err(format!("lamina v2 table id {table_id} not found").into());
            }
            if pg_sys::IsolationUsesXactSnapshot!() || lock_wait_iters >= 200 {
                let fallback_row = Spi::connect_mut(
                    |client| -> Result<Option<(i64, Option<pg_sys::Oid>, String)>> {
                        let mut rows = client.update(
                            "SELECT id, source_relid, source_name
                             FROM lamina.tables
                             WHERE id = $1 AND format_version = 2
                             FOR UPDATE",
                            None,
                            &[table_id.into()],
                        )?;
                        let Some(row) = rows.next() else {
                            return Ok(None);
                        };
                        let Some(id) = row.get::<i64>(1)? else {
                            return Ok(None);
                        };
                        Ok(Some((
                            id,
                            row.get::<pg_sys::Oid>(2)?,
                            row.get::<String>(3)?.unwrap_or_default(),
                        )))
                    },
                )?;
                let Some(row_tuple) = fallback_row else {
                    return Err(format!("lamina v2 table id {table_id} not found").into());
                };
                if let Some(new_relid) = row_tuple.1 {
                    if new_relid != pg_sys::InvalidOid && !row_tuple.2.starts_with("parquet:") {
                        if unsafe { pg_sys::ConditionalLockRelationOid(new_relid, lockmode) } {
                            locked_source_relid = Some(new_relid);
                        } else {
                            return Err(
                                "source table is locked concurrently; retry operation".into()
                            );
                        }
                    }
                }
                locked_tbl = row_tuple;
                break;
            }
            lock_wait_iters += 1;
            unsafe {
                pg_sys::CHECK_FOR_INTERRUPTS!();
                pg_sys::pg_usleep(1000);
            }
            continue;
        };

        if row_tuple.1 != acquired_relid {
            if let Some(relid) = acquired_relid {
                unsafe {
                    pg_sys::UnlockRelationOid(relid, lockmode);
                }
                acquired_relid = None;
            }
            if let Some(new_relid) = row_tuple.1 {
                if new_relid != pg_sys::InvalidOid && !row_tuple.2.starts_with("parquet:") {
                    if unsafe { pg_sys::ConditionalLockRelationOid(new_relid, lockmode) } {
                        acquired_relid = Some(new_relid);
                    } else {
                        return Err("source table is locked concurrently; retry operation".into());
                    }
                }
            }
        }
        locked_source_relid = acquired_relid;
        locked_tbl = row_tuple;
        break;
    }

    if let Some(relid) = locked_source_relid {
        if relid != pg_sys::InvalidOid {
            let rel_ptr =
                unsafe { pg_sys::try_relation_open(relid, pg_sys::NoLock as pg_sys::LOCKMODE) };
            if rel_ptr.is_null() {
                unsafe {
                    pg_sys::UnlockRelationOid(relid, lockmode);
                }
                locked_source_relid = None;
            } else {
                unsafe {
                    pg_sys::relation_close(rel_ptr, pg_sys::NoLock as pg_sys::LOCKMODE);
                }
            }
        }
    }

    let (pending_inserts, needs_rebuild, next_part_id) = Spi::connect_mut(
        |client| -> Result<(i64, bool, i64)> {
            client.update(
                "INSERT INTO lamina.sync_state (table_id, next_part_id)
                 VALUES ($1, COALESCE((SELECT MAX(part_id) + 1 FROM lamina.parts WHERE table_id = $1), 0))
                 ON CONFLICT (table_id) DO NOTHING",
                None,
                &[table_id.into()],
            )?;
            let mut rows = client.update(
                "SELECT pending_inserts, needs_rebuild, next_part_id
                 FROM lamina.sync_state
                 WHERE table_id = $1
                 FOR UPDATE",
                None,
                &[table_id.into()],
            )?;
            let row = rows.next().ok_or("missing sync_state row")?;
            Ok((
                row.get::<i64>(1)?.unwrap_or(0),
                row.get::<bool>(2)?.unwrap_or(false),
                row.get::<i64>(3)?.unwrap_or(0),
            ))
        },
    )?;

    let committed_parts: HashSet<i64> = Spi::connect_mut(|client| -> Result<HashSet<i64>> {
        let rows = client.update(
            "SELECT part_id FROM lamina.parts WHERE table_id = $1",
            None,
            &[table_id.into()],
        )?;
        let mut set = HashSet::new();
        for r in rows {
            if let Some(pid) = r.get::<i64>(1)? {
                set.insert(pid);
            }
        }
        Ok(set)
    })?;
    native_store::cleanup_uncommitted_parts_in_table_dir(table_id, next_part_id, &committed_parts)?;

    let meta = load_table_sync_meta(table_id)?
        .ok_or_else(|| format!("lamina v2 table id {table_id} not found"))?;
    let is_parquet =
        locked_tbl.2.starts_with("parquet:") || meta.source_name.starts_with("parquet:");

    let (qualified_source, live_columns) = if is_parquet || meta.source_relid.is_none() {
        (None, None)
    } else {
        match meta.source_relid {
            Some(relid) => match schema::inspect_open_source(relid)? {
                Some((q, cols)) => (Some(q), Some(cols)),
                None => (None, None),
            },
            None => (None, None),
        }
    };

    Ok((
        locked_source_relid,
        pending_inserts,
        needs_rebuild,
        next_part_id,
        meta,
        is_parquet,
        qualified_source,
        live_columns,
    ))
}

pub(crate) fn compact_partition_by_id(
    table_id: i64,
    table_name: &str,
    partition_key: Option<&str>,
) -> Result<i64> {
    let (
        _source_relid,
        pending_inserts,
        needs_rebuild,
        mut next_part_id,
        mut meta,
        is_parquet,
        qualified_source,
        live_columns,
    ) = lock_table_for_partition_op(table_id)?;

    let Some(ref part_by) = meta.partition_by else {
        return Err(format!("lamina table '{table_name}' is not partitioned").into());
    };
    let effective_columns: Vec<SourceColumn> = if !is_parquet {
        live_columns.clone().unwrap_or_else(|| meta.columns.clone())
    } else {
        meta.columns.clone()
    };
    if effective_columns.is_empty() {
        return Err("zero-column tables are unsupported".into());
    }
    let pexpr = crate::partition::parse_partition_expr(part_by, &effective_columns)?;
    let target_pk = crate::partition::PartitionKey::from_user_arg(partition_key, &pexpr);

    let schema_changed = !is_parquet
        && live_columns
            .as_ref()
            .is_some_and(|live| !schema::heap_schema_matches(&meta.columns, live));

    let mut did_rebuild = false;
    let mut flushed_rel_paths: Vec<String> = Vec::new();

    if !is_parquet && (needs_rebuild || schema_changed) {
        let qsrc = qualified_source.ok_or("linked source heap table was dropped or is missing")?;
        let effective_sort_keys: Vec<String> = meta
            .sort_keys
            .iter()
            .filter(|k| effective_columns.iter().any(|c| c.name == **k))
            .cloned()
            .collect();
        let arrow_schema = schema::source_arrow_schema(&effective_columns)?;
        let sort_key_ordinals: Vec<usize> = effective_sort_keys
            .iter()
            .filter_map(|k| arrow_schema.index_of(k).ok())
            .collect();
        let old_rel_paths: Vec<String> = Spi::connect_mut(|client| -> Result<Vec<String>> {
            let rows = client.update(
                "SELECT rel_path, is_appended FROM lamina.parts WHERE table_id = $1",
                None,
                &[table_id.into()],
            )?;
            let mut out = Vec::new();
            for r in rows {
                let p = r.get::<String>(1)?;
                let is_app = r.get::<bool>(2)?.unwrap_or(false);
                if (schema_changed || !is_app) && p.is_some() {
                    out.push(p.unwrap());
                }
            }
            Ok(out)
        })?;
        let select_sql = convert::build_select_sql(&qsrc, &effective_columns, &effective_sort_keys);
        let (_rebuilt_rows, new_parts, new_next) =
            crate::partition::stream_query_to_parts_partitioned(
                &select_sql,
                table_id,
                next_part_id,
                &effective_columns,
                &arrow_schema,
                &sort_key_ordinals,
                !effective_sort_keys.is_empty(),
                Some(&pexpr),
            )?;
        Spi::connect_mut(|client| -> Result<()> {
            if schema_changed {
                client.update(
                    "DELETE FROM lamina.parts WHERE table_id = $1",
                    None,
                    &[table_id.into()],
                )?;
            } else {
                client.update(
                    "DELETE FROM lamina.parts WHERE table_id = $1 AND NOT is_appended",
                    None,
                    &[table_id.into()],
                )?;
            }
            Ok(())
        })?;
        crate::partition::insert_part_records_partitioned(table_id, &new_parts, false)?;

        if schema_changed {
            let new_delta_name = if let Some(ref old_delta) = meta.delta_table {
                let qold = qualified_delta_table(old_delta);
                Spi::run(&format!("DROP TABLE IF EXISTS {qold}"))?;
                Some(create_delta_table(table_id, &effective_columns)?)
            } else {
                None
            };
            let schema_json = schema::source_schema_to_json(&effective_columns);
            let sort_keys_opt: Option<Vec<String>> = if effective_sort_keys.is_empty() {
                None
            } else {
                Some(effective_sort_keys.clone())
            };
            Spi::connect_mut(|client| -> Result<()> {
                client.update(
                    "UPDATE lamina.tables
                     SET source_schema = $1::jsonb,
                         sort_keys = $2,
                         delta_table = $3
                     WHERE id = $4",
                    None,
                    &[
                        pgrx::JsonB(schema_json).into(),
                        sort_keys_opt.into(),
                        new_delta_name.as_deref().into(),
                        table_id.into(),
                    ],
                )?;
                Ok(())
            })?;
            meta.columns = effective_columns.clone();
            meta.sort_keys = effective_sort_keys;
            meta.delta_table = new_delta_name;
        } else {
            if let Some(ref delta_name) = meta.delta_table {
                let qdelta = qualified_delta_table(delta_name);
                Spi::run(&format!("DELETE FROM {qdelta}"))?;
            }
            if meta.columns != effective_columns {
                let schema_json = schema::source_schema_to_json(&effective_columns);
                Spi::connect_mut(|client| -> Result<()> {
                    client.update(
                        "UPDATE lamina.tables
                         SET source_schema = $1::jsonb
                         WHERE id = $2",
                        None,
                        &[pgrx::JsonB(schema_json).into(), table_id.into()],
                    )?;
                    Ok(())
                })?;
                meta.columns = effective_columns.clone();
            }
        }

        for rel in old_rel_paths {
            if let Ok(dir) = native_store::resolve_part_dir(&rel) {
                native_store::schedule_retire_on_commit(table_id, dir);
            }
        }
        next_part_id = new_next;
        did_rebuild = true;
    } else if pending_inserts > 0 && !is_parquet {
        let arrow_schema = schema::source_arrow_schema(&meta.columns)?;
        let sort_key_ordinals: Vec<usize> = meta
            .sort_keys
            .iter()
            .filter_map(|k| arrow_schema.index_of(k).ok())
            .collect();
        let delta_name = meta
            .delta_table
            .as_deref()
            .ok_or("missing delta_table during compact_partition")?;
        let qdelta = qualified_delta_table(delta_name);
        let select_sql = convert::build_select_sql(&qdelta, &meta.columns, &meta.sort_keys);
        let (added, new_parts, new_next) = crate::partition::stream_query_to_parts_partitioned(
            &select_sql,
            table_id,
            next_part_id,
            &meta.columns,
            &arrow_schema,
            &sort_key_ordinals,
            !meta.sort_keys.is_empty(),
            Some(&pexpr),
        )?;
        flushed_rel_paths = new_parts
            .iter()
            .map(|p| p.record.rel_path.clone())
            .collect();
        crate::partition::insert_part_records_partitioned(table_id, &new_parts, false)?;
        Spi::run(&format!("DELETE FROM {qdelta}"))?;
        next_part_id = new_next;
        let _ = added;
    }

    let has_target: bool = Spi::connect_mut(|client| -> Result<bool> {
        let mut rows = client.update(
            "SELECT EXISTS (
                SELECT 1 FROM lamina.parts
                WHERE table_id = $1 AND partition_is_null = $2 AND partition_key = $3
             )",
            None,
            &[
                table_id.into(),
                target_pk.is_null.into(),
                target_pk.key.as_str().into(),
            ],
        )?;
        Ok(rows
            .next()
            .and_then(|r| r.get::<bool>(1).ok().flatten())
            .unwrap_or(false))
    })?;
    if !has_target {
        return Err(format!(
            "partition {} not found on table '{table_name}'",
            target_pk.display_label()
        )
        .into());
    }

    let (part_rows, final_next_part_id) = compact_single_partition_locked(
        table_id,
        next_part_id,
        &meta,
        &effective_columns,
        &target_pk,
        is_parquet,
    )?;

    Spi::connect_mut(|client| -> Result<()> {
        client.update(
            "UPDATE lamina.tables
             SET row_count = COALESCE((SELECT sum(row_count)::bigint FROM lamina.parts WHERE table_id = $1), 0)
             WHERE id = $1",
            None,
            &[table_id.into()],
        )?;
        client.update(
            "UPDATE lamina.sync_state
             SET pending_inserts = 0,
                 needs_rebuild = false,
                 dirty_since = NULL,
                 next_part_id = $1,
                 last_reconciled_at = now(),
                 last_error = NULL
             WHERE table_id = $2",
            None,
            &[final_next_part_id.into(), table_id.into()],
        )?;
        Ok(())
    })?;

    if did_rebuild {
        crate::partition::on_base_rebuilt(table_id);
    } else if !flushed_rel_paths.is_empty() {
        crate::partition::on_base_rows_appended(table_id, &flushed_rel_paths);
    }

    native_store::try_reap_trash_for_db(native_store::current_db_oid());
    Ok(part_rows)
}

/// Migrate committed `is_appended` parts onto `effective_columns` during a `schema_changed`
/// rebuild. Pre-validates all column mappings, defaults, casts, and `NOT NULL` constraints
/// before writing any parts, writes new `_g<gen>` parts via `write_flat_columns_as_part`, and
/// cleans up any newly written directories on `Err` (safe for `BackgroundWorker::transaction`).
#[allow(clippy::type_complexity)]
fn migrate_appended_parts(
    table_id: i64,
    relid: pg_sys::Oid,
    old_cols: &[SourceColumn],
    effective_columns: &[SourceColumn],
    sort_key_ordinals: &[usize],
    start_part_id: i64,
    appended_parts: &[(i64, String, i64)],
) -> Result<(i64, Vec<WrittenPartRecord>, i64, Vec<PathBuf>)> {
    let plan = SchemaMigrationPlan::build(relid, old_cols, effective_columns)?;
    let codec = crate::configured_storage_compression();
    let col_types: Vec<ColType> = effective_columns
        .iter()
        .map(|c| {
            let dt = schema::field_type(c.type_oid)?;
            ColType::from_arrow(&dt).map_err(|e| -> Box<dyn std::error::Error> { e.into() })
        })
        .collect::<Result<Vec<_>>>()?;

    let mut cur_part_id = start_part_id;
    let mut total_appended_rows: i64 = 0;
    let mut new_appended_parts: Vec<WrittenPartRecord> = Vec::new();
    let mut written_dirs: Vec<PathBuf> = Vec::new();

    let res = (|| -> Result<()> {
        for (_old_pid, rel_path, _rc) in appended_parts {
            let dir = native_store::resolve_part_dir(rel_path)?;
            let reader = PartReader::open(&dir)?;
            if reader.meta().row_count == 0 {
                continue;
            }

            let mut proj_indices: Vec<usize> = Vec::new();
            let mut existing_to_proj: Vec<Option<usize>> =
                Vec::with_capacity(plan.migrations.len());
            for item in &plan.migrations {
                match item {
                    ColumnMigration::Existing { old_col, .. } => {
                        let old_dt = schema::field_type(old_col.type_oid)?;
                        let expected_ct = ColType::from_arrow(&old_dt)?;
                        let part_col_idx = reader
                            .meta()
                            .columns
                            .iter()
                            .position(|pc| pc.name == old_col.name)
                            .ok_or_else(|| {
                                format!(
                                    "appended part {} missing column '{}' during schema migration",
                                    dir.display(),
                                    old_col.name
                                )
                            })?;
                        if reader.meta().columns[part_col_idx].col_type != expected_ct {
                            return Err(format!(
                                "appended part {} column '{}' type mismatch during schema migration",
                                dir.display(),
                                old_col.name
                            )
                            .into());
                        }
                        let batch_idx = proj_indices.len();
                        proj_indices.push(part_col_idx);
                        existing_to_proj.push(Some(batch_idx));
                    }
                    ColumnMigration::Added { .. } => {
                        existing_to_proj.push(None);
                    }
                }
            }

            let part_already_sorted = !sort_key_ordinals.is_empty()
                && reader.meta().sort_keys.len() == sort_key_ordinals.len()
                && sort_key_ordinals
                    .iter()
                    .enumerate()
                    .all(|(sk_pos, &new_ord)| {
                        let Some(batch_idx) = existing_to_proj[new_ord] else {
                            return false;
                        };
                        match &plan.migrations[new_ord] {
                            ColumnMigration::Existing {
                                old_col, new_col, ..
                            } => {
                                proj_indices[batch_idx] == reader.meta().sort_keys[sk_pos]
                                    && old_col.type_oid == new_col.type_oid
                                    && (old_col.type_oid != 1042
                                        || old_col.atttypmod == new_col.atttypmod)
                            }
                            ColumnMigration::Added { .. } => false,
                        }
                    });

            let new_flat = || -> Vec<FlatColumn> {
                col_types
                    .iter()
                    .map(|&ct| FlatColumn::new(ct, convert::BATCH_ROWS as usize))
                    .collect()
            };
            let mut flat_cols = new_flat();
            let mut part_rows: usize = 0;

            let granule_count = reader.meta().granule_count as usize;
            for g in 0..granule_count {
                let batch = reader
                    .read_granules_batch(&proj_indices, &[g])
                    .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
                let n = batch.num_rows();
                if n == 0 {
                    continue;
                }
                for (new_c, item) in plan.migrations.iter().enumerate() {
                    match item {
                        ColumnMigration::Existing {
                            old_col,
                            new_col,
                            nullable,
                        } => {
                            let src_arr = batch.column(existing_to_proj[new_c].unwrap());
                            let converted =
                                schema::convert_column_array(src_arr, old_col, new_col)?;
                            if !*nullable && converted.null_count() > 0 {
                                return Err(format!(
                                    "cannot migrate appended parts: column '{}' is NOT NULL on source table but appended rows contain NULL values",
                                    new_col.name
                                )
                                .into());
                            }
                            flat_cols[new_c].push_array(&converted)?;
                        }
                        ColumnMigration::Added {
                            new_col,
                            default,
                            nullable,
                        } => {
                            if !*nullable && matches!(default, ScalarDefault::Null) {
                                return Err(format!(
                                    "cannot migrate appended parts: column '{}' is NOT NULL on source table but has NULL default",
                                    new_col.name
                                )
                                .into());
                            }
                            flat_cols[new_c].push_repeated_default(default, n)?;
                        }
                    }
                }
                part_rows += n;
                total_appended_rows += n as i64;

                if part_rows >= TARGET_PART_ROWS {
                    let rec = ingest_v2::write_flat_columns_as_part(
                        table_id,
                        cur_part_id,
                        effective_columns,
                        &col_types,
                        sort_key_ordinals,
                        &flat_cols,
                        part_rows,
                        part_already_sorted,
                        codec,
                    )?;
                    if let Ok(d) = native_store::resolve_part_dir(&rec.rel_path) {
                        written_dirs.push(d);
                    }
                    new_appended_parts.push(rec);
                    cur_part_id += 1;
                    part_rows = 0;
                    flat_cols = new_flat();
                }
            }

            if part_rows > 0 {
                let rec = ingest_v2::write_flat_columns_as_part(
                    table_id,
                    cur_part_id,
                    effective_columns,
                    &col_types,
                    sort_key_ordinals,
                    &flat_cols,
                    part_rows,
                    part_already_sorted,
                    codec,
                )?;
                if let Ok(d) = native_store::resolve_part_dir(&rec.rel_path) {
                    written_dirs.push(d);
                }
                new_appended_parts.push(rec);
                cur_part_id += 1;
            }
        }
        Ok(())
    })();

    if let Err(e) = res {
        native_store::cleanup_uncommitted_dirs_now(&written_dirs);
        return Err(e);
    }

    Ok((
        total_appended_rows,
        new_appended_parts,
        cur_part_id,
        written_dirs,
    ))
}

/// Reconcile or compact a single Format v2 table by `table_id`.
/// - Acquires `ConditionalLockRelationOid(source_relid, AccessShareLock)` BEFORE locking
///   `lamina.tables FOR UPDATE SKIP LOCKED` so `reconcile_table_by_id` never holds the
///   `lamina.tables` row lock while waiting on `AccessExclusiveLock(source_relid)` (allowing
///   concurrent `DROP TABLE` `OAT_DROP` to clean up `_delta_<id>` and `source_relid` without
///   skipping), and immediately releases `AccessShareLock(source_relid)` if `lamina.tables`
///   is row-locked by `DELETE FROM lamina.tables` (`ISS-017` deadlock freedom).
/// - Cleans uncommitted crash-orphan part dirs (`part_id >= next_part_id` not in `lamina.parts`).
/// - Rejects `ReconcileMode::Reconcile` on Parquet-only tables and rejects both `Reconcile`
///   and `Compact` on heap tables whose linked source was dropped.
/// - If `needs_rebuild || schema_changed` (on live heap tables): rebuilds from `source_relid`.
/// - Else if `ReconcileMode::Compact` or (`pending_inserts > 0 && part_count >= COMPACT_PART_THRESHOLD`):
///   merges committed `lamina.parts` (preserving `append_table` and Parquet rows) + `_delta_<id>`.
/// - Else if `pending_inserts > 0`: flushes buffered rows from `lamina._delta_<id>` into new part(s).
/// - When `wait_policy` is `LockWaitPolicy::SkipImmediate` (used by the background reconciler),
///   returns `SkippedLocked` immediately if an active user transaction holds the table, source
///   relation, or `sync_state` lock.
/// - When `wait_policy` is `LockWaitPolicy::WaitGraceThenSkip` (used by `reconcile_all()`),
///   retries non-blockingly up to 200ms and returns `SkippedLocked` without blocking so
///   multi-table transactions never deadlock (`40P01`) against concurrent `DELETE`/`DROP`.
/// - When `wait_policy` is `LockWaitPolicy::WaitBlocking` (used by single-table `reconcile_table`
///   and `compact_table`), retries up to 200ms and then waits blocking.
pub(crate) fn reconcile_table_by_id(
    table_id: i64,
    mode: ReconcileMode,
    wait_policy: LockWaitPolicy,
) -> Result<ReconcileOutcome> {
    crate::convert::require_read_committed()?;
    let lockmode = pg_sys::AccessShareLock as pg_sys::LOCKMODE;
    let mut lock_wait_iters: u32 = 0;
    let mut locked_source_relid: Option<pg_sys::Oid> = None;
    let mut locked_tbl: Option<(i64, Option<pg_sys::Oid>, String)> = None;

    loop {
        // Use `update()` (`read_only = false`) so PostgreSQL refreshes the active snapshot
        // in READ COMMITTED mode and observes concurrent `OAT_DROP` / `DELETE` commits.
        let peek = Spi::connect_mut(
            |client| -> Result<Option<(Option<pg_sys::Oid>, String, String, i32)>> {
                let mut rows = client.update(
                    "SELECT source_relid, source_name, name, format_version
                     FROM lamina.tables
                     WHERE id = $1",
                    None,
                    &[table_id.into()],
                )?;
                let Some(row) = rows.next() else {
                    return Ok(None);
                };
                Ok(Some((
                    row.get::<pg_sys::Oid>(1)?,
                    row.get::<String>(2)?.unwrap_or_default(),
                    row.get::<String>(3)?.unwrap_or_default(),
                    row.get::<i32>(4)?.unwrap_or(0),
                )))
            },
        )?;

        let Some((peek_relid, peek_source_name, peek_name, peek_fv)) = peek else {
            break;
        };
        if peek_fv != 2 {
            if peek_fv == 1 {
                return Err(format_v1_table_error(&peek_name).into());
            }
            break;
        }

        let peek_is_parquet = peek_source_name.starts_with("parquet:");
        if mode == ReconcileMode::Reconcile && peek_is_parquet {
            if let Some(missing_dir) = find_missing_part_for_table(table_id)? {
                return Err(format_missing_parquet_part_error(&peek_name, &missing_dir).into());
            }
            return Err(
                "Parquet-ingested table has no linked heap source table to reconcile".into(),
            );
        }

        let mut acquired_relid: Option<pg_sys::Oid> = None;
        if !peek_is_parquet {
            if let Some(relid) = peek_relid {
                if relid != pg_sys::InvalidOid {
                    let got = if unsafe { pg_sys::ConditionalLockRelationOid(relid, lockmode) } {
                        true
                    } else if wait_policy == LockWaitPolicy::SkipImmediate {
                        return Ok(ReconcileOutcome::SkippedLocked);
                    } else if lock_wait_iters < 200 {
                        lock_wait_iters += 1;
                        unsafe {
                            pg_sys::CHECK_FOR_INTERRUPTS!();
                            pg_sys::pg_usleep(1000);
                        }
                        continue;
                    } else if wait_policy == LockWaitPolicy::WaitBlocking {
                        unsafe {
                            pg_sys::LockRelationOid(relid, lockmode);
                        }
                        true
                    } else {
                        return Ok(ReconcileOutcome::SkippedLocked);
                    };
                    if got {
                        acquired_relid = Some(relid);
                    }
                }
            }
        }

        // Lock `lamina.tables` row with `FOR UPDATE SKIP LOCKED` AFTER acquiring
        // `AccessShareLock(source_relid)`. If `lamina.tables` is already row-locked
        // (e.g., by `DELETE FROM lamina.tables`), immediately release `AccessShareLock`
        // so `DELETE` never deadlocks against `reconcile_table_by_id` (`ISS-017`).
        let tbl_row = Spi::connect_mut(
            |client| -> Result<Option<(i64, Option<pg_sys::Oid>, String)>> {
                let mut rows = client.update(
                    "SELECT id, source_relid, source_name
                     FROM lamina.tables
                     WHERE id = $1 AND format_version = 2
                     FOR UPDATE SKIP LOCKED",
                    None,
                    &[table_id.into()],
                )?;
                let Some(row) = rows.next() else {
                    return Ok(None);
                };
                let Some(id) = row.get::<i64>(1)? else {
                    return Ok(None);
                };
                Ok(Some((
                    id,
                    row.get::<pg_sys::Oid>(2)?,
                    row.get::<String>(3)?.unwrap_or_default(),
                )))
            },
        )?;

        let Some(row_tuple) = tbl_row else {
            if let Some(relid) = acquired_relid {
                unsafe {
                    pg_sys::UnlockRelationOid(relid, lockmode);
                }
            }
            let still_exists = Spi::connect_mut(|client| -> Result<bool> {
                let mut rows = client.update(
                    "SELECT EXISTS (SELECT 1 FROM lamina.tables WHERE id = $1 AND format_version = 2)",
                    None,
                    &[table_id.into()],
                )?;
                Ok(rows
                    .next()
                    .and_then(|r| r.get::<bool>(1).ok().flatten())
                    .unwrap_or(false))
            })?;
            if !still_exists {
                break;
            }
            if wait_policy == LockWaitPolicy::SkipImmediate {
                return Ok(ReconcileOutcome::SkippedLocked);
            }
            if pg_sys::IsolationUsesXactSnapshot!() || lock_wait_iters >= 200 {
                if wait_policy != LockWaitPolicy::WaitBlocking {
                    return Ok(ReconcileOutcome::SkippedLocked);
                }
                let fallback_row = Spi::connect_mut(
                    |client| -> Result<Option<(i64, Option<pg_sys::Oid>, String)>> {
                        let mut rows = client.update(
                            "SELECT id, source_relid, source_name
                             FROM lamina.tables
                             WHERE id = $1 AND format_version = 2
                             FOR UPDATE",
                            None,
                            &[table_id.into()],
                        )?;
                        let Some(row) = rows.next() else {
                            return Ok(None);
                        };
                        let Some(id) = row.get::<i64>(1)? else {
                            return Ok(None);
                        };
                        Ok(Some((
                            id,
                            row.get::<pg_sys::Oid>(2)?,
                            row.get::<String>(3)?.unwrap_or_default(),
                        )))
                    },
                )?;
                if let Some(row_tuple) = fallback_row {
                    if let Some(new_relid) = row_tuple.1 {
                        if new_relid != pg_sys::InvalidOid && !row_tuple.2.starts_with("parquet:") {
                            if unsafe { pg_sys::ConditionalLockRelationOid(new_relid, lockmode) } {
                                locked_source_relid = Some(new_relid);
                            } else {
                                return Err(
                                    "source table is locked concurrently; retry reconcile".into()
                                );
                            }
                        }
                    }
                    locked_tbl = Some(row_tuple);
                }
                break;
            }
            lock_wait_iters += 1;
            unsafe {
                pg_sys::CHECK_FOR_INTERRUPTS!();
                pg_sys::pg_usleep(1000);
            }
            continue;
        };

        if row_tuple.1 != acquired_relid {
            if let Some(relid) = acquired_relid {
                unsafe {
                    pg_sys::UnlockRelationOid(relid, lockmode);
                }
                acquired_relid = None;
            }
            if let Some(new_relid) = row_tuple.1 {
                if new_relid != pg_sys::InvalidOid && !row_tuple.2.starts_with("parquet:") {
                    if unsafe { pg_sys::ConditionalLockRelationOid(new_relid, lockmode) } {
                        acquired_relid = Some(new_relid);
                    } else if wait_policy != LockWaitPolicy::WaitBlocking {
                        return Ok(ReconcileOutcome::SkippedLocked);
                    } else {
                        return Err("source table is locked concurrently; retry reconcile".into());
                    }
                }
            }
        }

        locked_source_relid = acquired_relid;
        locked_tbl = Some(row_tuple);
        break;
    }

    let Some((_, _, source_name)) = locked_tbl else {
        return Ok(ReconcileOutcome::UpToDate(0));
    };

    let is_parquet = source_name.starts_with("parquet:");
    if mode == ReconcileMode::Reconcile && is_parquet {
        if let Some(relid) = locked_source_relid {
            unsafe {
                pg_sys::UnlockRelationOid(relid, lockmode);
            }
        }
        if let Some(missing_dir) = find_missing_part_for_table(table_id)? {
            let tname = Spi::get_one_with_args::<String>(
                "SELECT name FROM lamina.tables WHERE id = $1",
                &[table_id.into()],
            )?
            .unwrap_or_else(|| table_id.to_string());
            return Err(format_missing_parquet_part_error(&tname, &missing_dir).into());
        }
        return Err("Parquet-ingested table has no linked heap source table to reconcile".into());
    }

    if let Some(relid) = locked_source_relid {
        if relid != pg_sys::InvalidOid {
            let rel_ptr =
                unsafe { pg_sys::try_relation_open(relid, pg_sys::NoLock as pg_sys::LOCKMODE) };
            if rel_ptr.is_null() {
                unsafe {
                    pg_sys::UnlockRelationOid(relid, lockmode);
                }
                locked_source_relid = None;
            } else {
                unsafe {
                    pg_sys::relation_close(rel_ptr, pg_sys::NoLock as pg_sys::LOCKMODE);
                }
            }
        }
    }

    if mode == ReconcileMode::Compact && is_parquet {
        Spi::connect_mut(|client| -> Result<()> {
            client.update(
                "INSERT INTO lamina.sync_state (table_id, next_part_id)
                 VALUES ($1, COALESCE((SELECT MAX(part_id) + 1 FROM lamina.parts WHERE table_id = $1), 0))
                 ON CONFLICT (table_id) DO NOTHING",
                None,
                &[table_id.into()],
            )?;
            Ok(())
        })?;
    }

    let lock_sql = if wait_policy == LockWaitPolicy::WaitBlocking {
        "SELECT pending_inserts, needs_rebuild, next_part_id
         FROM lamina.sync_state
         WHERE table_id = $1
         FOR UPDATE"
    } else {
        "SELECT pending_inserts, needs_rebuild, next_part_id
         FROM lamina.sync_state
         WHERE table_id = $1
         FOR UPDATE SKIP LOCKED"
    };

    let sync_row = loop {
        let row_opt = Spi::connect_mut(|client| -> Result<Option<(i64, bool, i64)>> {
            let mut rows = client.update(lock_sql, None, &[table_id.into()])?;
            let Some(row) = rows.next() else {
                return Ok(None);
            };
            Ok(Some((
                row.get::<i64>(1)?.unwrap_or(0),
                row.get::<bool>(2)?.unwrap_or(false),
                row.get::<i64>(3)?.unwrap_or(0),
            )))
        })?;
        if row_opt.is_some() || wait_policy == LockWaitPolicy::WaitBlocking {
            break row_opt;
        }
        let still_exists = Spi::connect_mut(|client| -> Result<bool> {
            let mut rows = client.update(
                "SELECT EXISTS (SELECT 1 FROM lamina.sync_state WHERE table_id = $1)",
                None,
                &[table_id.into()],
            )?;
            Ok(rows
                .next()
                .and_then(|r| r.get::<bool>(1).ok().flatten())
                .unwrap_or(false))
        })?;
        if !still_exists {
            if let Some(relid) = locked_source_relid {
                unsafe {
                    pg_sys::UnlockRelationOid(relid, lockmode);
                }
            }
            return match wait_policy {
                LockWaitPolicy::SkipImmediate => Ok(ReconcileOutcome::UpToDate(0)),
                LockWaitPolicy::WaitGraceThenSkip | LockWaitPolicy::WaitBlocking => {
                    Err(format!("no sync_state found for lamina table id {table_id}").into())
                }
            };
        }
        if wait_policy == LockWaitPolicy::SkipImmediate
            || pg_sys::IsolationUsesXactSnapshot!()
            || lock_wait_iters >= 200
        {
            return Ok(ReconcileOutcome::SkippedLocked);
        }
        lock_wait_iters += 1;
        unsafe {
            pg_sys::CHECK_FOR_INTERRUPTS!();
            pg_sys::pg_usleep(1000);
        }
    };

    let Some((pending_inserts, needs_rebuild, next_part_id)) = sync_row else {
        if let Some(relid) = locked_source_relid {
            unsafe {
                pg_sys::UnlockRelationOid(relid, lockmode);
            }
        }
        return Err(format!("no sync_state found for lamina table id {table_id}").into());
    };

    let committed_parts: HashSet<i64> = Spi::connect_mut(|client| -> Result<HashSet<i64>> {
        let rows = client.update(
            "SELECT part_id FROM lamina.parts WHERE table_id = $1",
            None,
            &[table_id.into()],
        )?;
        let mut set = HashSet::new();
        for r in rows {
            if let Some(pid) = r.get::<i64>(1)? {
                set.insert(pid);
            }
        }
        Ok(set)
    })?;
    native_store::cleanup_uncommitted_parts_in_table_dir(table_id, next_part_id, &committed_parts)?;

    let Some(meta) = load_table_sync_meta(table_id)? else {
        return Ok(ReconcileOutcome::UpToDate(0));
    };
    let is_parquet = is_parquet || meta.source_name.starts_with("parquet:");

    let has_is_appended_col = schema::has_is_appended_column();
    let committed_part_entries = Spi::connect_mut(|client| -> Result<Vec<(String, bool)>> {
        let rows = if has_is_appended_col {
            client.update(
                "SELECT rel_path, is_appended FROM lamina.parts WHERE table_id = $1 ORDER BY part_id",
                None,
                &[table_id.into()],
            )?
        } else {
            client.update(
                "SELECT rel_path, false FROM lamina.parts WHERE table_id = $1 ORDER BY part_id",
                None,
                &[table_id.into()],
            )?
        };
        let mut out = Vec::new();
        for r in rows {
            if let Some(p) = r.get::<String>(1)? {
                let is_app = r.get::<bool>(2)?.unwrap_or(false);
                out.push((p, is_app));
            }
        }
        Ok(out)
    })?;

    let mut missing_appended: Option<PathBuf> = None;
    let mut missing_non_appended: Option<PathBuf> = None;
    for (rel, is_app) in &committed_part_entries {
        let missing_dir = match native_store::resolve_part_dir(rel) {
            Ok(dir) => {
                if crate::format_v2::reader::check_part_dir_exists(&dir).is_err() {
                    Some(dir)
                } else {
                    None
                }
            }
            Err(err) => {
                let diag_dir = native_store::part_dir_for_diagnostic(rel)
                    .ok_or_else(|| -> Box<dyn std::error::Error> { err.into() })?;
                Some(diag_dir)
            }
        };
        if let Some(dir) = missing_dir {
            if !is_parquet && *is_app {
                if missing_appended.is_none() {
                    missing_appended = Some(dir);
                }
            } else if missing_non_appended.is_none() {
                missing_non_appended = Some(dir);
            }
        }
    }

    if let Some(missing_dir) = missing_appended {
        return Err(format!(
            "missing appended Format v2 part data for table '{}' at '{}/part.meta'; Format v2 part files under $PGDATA/pg_lamina/ are not WAL-logged and are excluded from pg_dump, and appended (is_appended) parts cannot be reconstructed from the linked heap table. Restore $PGDATA/pg_lamina/ from a physical backup, or delete the row from lamina.tables and re-convert/re-ingest",
            meta.table_name,
            missing_dir.display()
        )
        .into());
    }

    if is_parquet {
        if let Some(missing_dir) = missing_non_appended {
            return Err(format_missing_parquet_part_error(&meta.table_name, &missing_dir).into());
        }
    }

    let (qualified_source, live_relfilenode, live_columns) = if is_parquet {
        (None, None, None)
    } else {
        match meta.source_relid {
            None => {
                if let Some(missing_dir) = missing_non_appended {
                    return Err(format!(
                        "linked source heap table was dropped or is missing (missing Format v2 part data at '{}/part.meta' cannot be rebuilt from heap; if restored via pg_dump/pg_restore, delete the row from lamina.tables and re-convert or re-ingest)",
                        missing_dir.display()
                    )
                    .into());
                }
                return Err("linked source heap table was dropped or is missing".into());
            }
            Some(relid) => match schema::inspect_open_source_identity(relid)? {
                None => {
                    if let Some(missing_dir) = missing_non_appended {
                        return Err(format!(
                            "linked source heap table was dropped or is missing (source table '{}' with source_relid={} not found; missing Format v2 part data at '{}/part.meta' cannot be rebuilt from heap; if restored via pg_dump/pg_restore, delete the row from lamina.tables and re-convert from '{}')",
                            meta.source_name,
                            relid.to_u32(),
                            missing_dir.display(),
                            meta.source_name
                        )
                        .into());
                    }
                    return Err(format!(
                        "linked source heap table was dropped or is missing (source table '{}' with source_relid={} not found; if restored via pg_dump/pg_restore, delete the row from lamina.tables and re-convert from '{}')",
                        meta.source_name,
                        relid.to_u32(),
                        meta.source_name
                    )
                    .into());
                }
                Some((nspname, qualified, relfilenode, cols_res)) => {
                    if schema::is_reserved_source_schema(&nspname)
                        || !source_identity_matches(&qualified, &meta.source_name)
                    {
                        if let Some(missing_dir) = missing_non_appended {
                            return Err(format!(
                                "linked source heap table '{}' (source_relid={}) is missing or resolves to '{}' instead of '{}' (missing Format v2 part data at '{}/part.meta'; common after pg_dump/pg_restore where OIDs are not preserved); delete the row from lamina.tables and re-convert from '{}'",
                                meta.source_name,
                                relid.to_u32(),
                                qualified,
                                meta.source_name,
                                missing_dir.display(),
                                meta.source_name
                            )
                            .into());
                        }
                        return Err(format!(
                            "linked source heap table '{}' (source_relid={}) is missing or resolves to '{}' instead of '{}' (common after pg_dump/pg_restore where OIDs are not preserved); delete the row from lamina.tables and re-convert from '{}'",
                            meta.source_name,
                            relid.to_u32(),
                            qualified,
                            meta.source_name,
                            meta.source_name
                        )
                        .into());
                    }
                    let cols = cols_res?;
                    (
                        Some(qualified),
                        (relfilenode != pg_sys::InvalidOid).then_some(relfilenode),
                        Some(cols),
                    )
                }
            },
        }
    };
    let schema_changed = live_columns
        .as_ref()
        .is_some_and(|live| !schema::heap_schema_matches(&meta.columns, live));
    let relfilenode_changed =
        live_relfilenode.is_some_and(|lfn| meta.source_relfilenode.is_some_and(|sfn| sfn != lfn));

    let should_rebuild = !is_parquet
        && (needs_rebuild
            || schema_changed
            || relfilenode_changed
            || missing_non_appended.is_some());
    let max_parts_in_scope: i64 = if meta.partition_by.is_some() {
        Spi::connect_mut(|client| -> Result<i64> {
            let mut rows = client.update(
                "SELECT COALESCE(MAX(cnt), 0)::bigint
                 FROM (
                     SELECT count(*) AS cnt
                     FROM lamina.parts
                     WHERE table_id = $1
                     GROUP BY partition_is_null, partition_key
                 ) sub",
                None,
                &[table_id.into()],
            )?;
            Ok(rows
                .next()
                .and_then(|r| r.get::<i64>(1).ok().flatten())
                .unwrap_or(0))
        })?
    } else {
        meta.part_count
    };
    let should_compact = !should_rebuild
        && (mode == ReconcileMode::Compact
            || (pending_inserts > 0 && max_parts_in_scope >= COMPACT_PART_THRESHOLD));

    if !should_rebuild && !should_compact && pending_inserts <= 0 {
        return Ok(ReconcileOutcome::UpToDate(meta.row_count));
    }

    if should_rebuild {
        let qualified_source =
            qualified_source.ok_or("linked source heap table was dropped or is missing")?;
        let source_relid = meta
            .source_relid
            .ok_or("linked source heap table was dropped or is missing")?;
        let effective_columns = live_columns.unwrap_or_else(|| meta.columns.clone());
        if effective_columns.is_empty() {
            return Err("zero-column tables are unsupported".into());
        }
        let pexpr_opt = meta
            .partition_by
            .as_deref()
            .map(|expr| crate::partition::parse_partition_expr(expr, &effective_columns))
            .transpose()?;
        let effective_sort_keys =
            schema::map_sort_keys_for_migration(&meta.sort_keys, &meta.columns, &effective_columns);
        let arrow_schema = schema::source_arrow_schema(&effective_columns)?;
        let sort_key_ordinals: Vec<usize> = effective_sort_keys
            .iter()
            .filter_map(|k| arrow_schema.index_of(k).ok())
            .collect();

        // Collect existing part paths before swapping them out.
        // - When `!schema_changed`, preserve `is_appended` parts untouched on disk and in `lamina.parts`.
        // - When `schema_changed && !appended_parts.is_empty()`, migrate `is_appended` parts to
        //   `effective_columns` as new `_g<gen>` parts before retiring the old ones.
        let has_is_appended = schema::has_is_appended_column();
        let (all_old_rel_paths, non_appended_rel_paths, appended_parts, preserved_appended_rows) =
            Spi::connect_mut(
                |client| -> Result<(Vec<String>, Vec<String>, Vec<(i64, String, i64)>, i64)> {
                    let rows = if has_is_appended {
                        client.update(
                            "SELECT part_id, rel_path, is_appended, row_count
                             FROM lamina.parts
                             WHERE table_id = $1
                             ORDER BY part_id",
                            None,
                            &[table_id.into()],
                        )?
                    } else {
                        client.update(
                            "SELECT part_id, rel_path, false, row_count
                             FROM lamina.parts
                             WHERE table_id = $1
                             ORDER BY part_id",
                            None,
                            &[table_id.into()],
                        )?
                    };
                    let mut all_old = Vec::new();
                    let mut non_app = Vec::new();
                    let mut app = Vec::new();
                    let mut app_rows = 0i64;
                    for r in rows {
                        let pid = r.get::<i64>(1)?.unwrap_or(0);
                        let p = r.get::<String>(2)?;
                        let is_app = r.get::<bool>(3)?.unwrap_or(false);
                        let rc = r.get::<i64>(4)?.unwrap_or(0);
                        if let Some(p) = p {
                            all_old.push(p.clone());
                            if is_app {
                                app_rows += rc;
                                app.push((pid, p, rc));
                            } else {
                                non_app.push(p);
                            }
                        }
                    }
                    Ok((all_old, non_app, app, app_rows))
                },
            )?;

        let migrate_appended = schema_changed && !appended_parts.is_empty();
        let mut new_written_dirs: Vec<PathBuf> = Vec::new();

        let (appended_rows, new_appended_parts, mid_next_part_id) = if migrate_appended {
            let (rows, recs, next_pid, dirs) = migrate_appended_parts(
                table_id,
                source_relid,
                &meta.columns,
                &effective_columns,
                &sort_key_ordinals,
                next_part_id,
                &appended_parts,
            )?;
            new_written_dirs.extend(dirs);
            (rows, recs, next_pid)
        } else {
            (preserved_appended_rows, Vec::new(), next_part_id)
        };

        let select_sql =
            convert::build_select_sql(&qualified_source, &effective_columns, &effective_sort_keys);
        let (rebuilt_heap_rows, new_next_part_id, partitioned_parts, plain_parts) =
            if let Some(ref pexpr) = pexpr_opt {
                match crate::partition::stream_query_to_parts_partitioned(
                    &select_sql,
                    table_id,
                    mid_next_part_id,
                    &effective_columns,
                    &arrow_schema,
                    &sort_key_ordinals,
                    !effective_sort_keys.is_empty(),
                    Some(pexpr),
                ) {
                    Ok((rows, parts, next_pid)) => {
                        for p in &parts {
                            if let Ok(dir) = native_store::resolve_part_dir(&p.record.rel_path) {
                                new_written_dirs.push(dir);
                            }
                        }
                        (rows, next_pid, Some(parts), None)
                    }
                    Err(e) => {
                        native_store::cleanup_uncommitted_dirs_now(&new_written_dirs);
                        return Err(e);
                    }
                }
            } else {
                match convert::stream_query_to_parts(
                    &select_sql,
                    table_id,
                    mid_next_part_id,
                    &effective_columns,
                    &arrow_schema,
                    &sort_key_ordinals,
                    !effective_sort_keys.is_empty(),
                ) {
                    Ok((rows, parts, next_pid)) => {
                        for p in &parts {
                            if let Ok(dir) = native_store::resolve_part_dir(&p.rel_path) {
                                new_written_dirs.push(dir);
                            }
                        }
                        (rows, next_pid, None, Some(parts))
                    }
                    Err(e) => {
                        native_store::cleanup_uncommitted_dirs_now(&new_written_dirs);
                        return Err(e);
                    }
                }
            };
        let new_total = rebuilt_heap_rows + appended_rows;

        let catalog_res: Result<()> = (|| {
            Spi::connect_mut(|client| -> Result<()> {
                if schema_changed || !has_is_appended {
                    client.update(
                        "DELETE FROM lamina.parts WHERE table_id = $1",
                        None,
                        &[table_id.into()],
                    )?;
                } else {
                    client.update(
                        "DELETE FROM lamina.parts WHERE table_id = $1 AND NOT is_appended",
                        None,
                        &[table_id.into()],
                    )?;
                }
                Ok(())
            })?;
            if let Some(ref parts) = partitioned_parts {
                crate::partition::insert_part_records_partitioned(table_id, parts, false)?;
            } else if let Some(ref parts) = plain_parts {
                convert::insert_part_records_typed(table_id, parts, false)?;
            }
            if migrate_appended {
                convert::insert_part_records_typed(table_id, &new_appended_parts, true)?;
            }

            if schema_changed {
                let new_delta_name = if let Some(ref old_delta) = meta.delta_table {
                    let qold = qualified_delta_table(old_delta);
                    Spi::run(&format!("DROP TABLE IF EXISTS {qold}"))?;
                    Some(create_delta_table(table_id, &effective_columns)?)
                } else {
                    None
                };
                let schema_json = schema::source_schema_to_json(&effective_columns);
                let sort_keys_opt: Option<Vec<String>> = if effective_sort_keys.is_empty() {
                    None
                } else {
                    Some(effective_sort_keys)
                };
                let has_relfilenode = schema::has_source_relfilenode_column();
                Spi::connect_mut(|client| -> Result<()> {
                    if has_relfilenode {
                        client.update(
                            "UPDATE lamina.tables
                             SET row_count = $1,
                                 source_name = $2,
                                 source_schema = $3::jsonb,
                                 sort_keys = $4,
                                 delta_table = $5,
                                 source_relfilenode = COALESCE($6, source_relfilenode)
                             WHERE id = $7",
                            None,
                            &[
                                new_total.into(),
                                qualified_source.as_str().into(),
                                pgrx::JsonB(schema_json).into(),
                                sort_keys_opt.into(),
                                new_delta_name.as_deref().into(),
                                live_relfilenode.into(),
                                table_id.into(),
                            ],
                        )?;
                    } else {
                        client.update(
                            "UPDATE lamina.tables
                             SET row_count = $1,
                                 source_name = $2,
                                 source_schema = $3::jsonb,
                                 sort_keys = $4,
                                 delta_table = $5
                             WHERE id = $6",
                            None,
                            &[
                                new_total.into(),
                                qualified_source.as_str().into(),
                                pgrx::JsonB(schema_json).into(),
                                sort_keys_opt.into(),
                                new_delta_name.as_deref().into(),
                                table_id.into(),
                            ],
                        )?;
                    }
                    Ok(())
                })?;
            } else {
                if let Some(ref delta_name) = meta.delta_table {
                    let qdelta = qualified_delta_table(delta_name);
                    Spi::run(&format!("DELETE FROM {qdelta}"))?;
                }
                let has_relfilenode = schema::has_source_relfilenode_column();
                if meta.columns != effective_columns {
                    let schema_json = schema::source_schema_to_json(&effective_columns);
                    Spi::connect_mut(|client| -> Result<()> {
                        if has_relfilenode {
                            client.update(
                                "UPDATE lamina.tables
                                 SET row_count = $1,
                                     source_name = $2,
                                     source_schema = $3::jsonb,
                                     source_relfilenode = COALESCE($4, source_relfilenode)
                                 WHERE id = $5",
                                None,
                                &[
                                    new_total.into(),
                                    qualified_source.as_str().into(),
                                    pgrx::JsonB(schema_json).into(),
                                    live_relfilenode.into(),
                                    table_id.into(),
                                ],
                            )?;
                        } else {
                            client.update(
                                "UPDATE lamina.tables
                                 SET row_count = $1,
                                     source_name = $2,
                                     source_schema = $3::jsonb
                                 WHERE id = $4",
                                None,
                                &[
                                    new_total.into(),
                                    qualified_source.as_str().into(),
                                    pgrx::JsonB(schema_json).into(),
                                    table_id.into(),
                                ],
                            )?;
                        }
                        Ok(())
                    })?;
                } else {
                    Spi::connect_mut(|client| -> Result<()> {
                        if has_relfilenode {
                            client.update(
                                "UPDATE lamina.tables
                                 SET row_count = $1,
                                     source_name = $2,
                                     source_relfilenode = COALESCE($3, source_relfilenode)
                                 WHERE id = $4",
                                None,
                                &[
                                    new_total.into(),
                                    qualified_source.as_str().into(),
                                    live_relfilenode.into(),
                                    table_id.into(),
                                ],
                            )?;
                        } else {
                            client.update(
                                "UPDATE lamina.tables
                                 SET row_count = $1,
                                     source_name = $2
                                 WHERE id = $3",
                                None,
                                &[
                                    new_total.into(),
                                    qualified_source.as_str().into(),
                                    table_id.into(),
                                ],
                            )?;
                        }
                        Ok(())
                    })?;
                }
            }

            Spi::connect_mut(|client| -> Result<()> {
                client.update(
                    "UPDATE lamina.sync_state
                     SET pending_inserts = 0,
                         needs_rebuild = false,
                         dirty_since = NULL,
                         next_part_id = $1,
                         last_reconciled_at = now(),
                         last_error = NULL
                     WHERE table_id = $2",
                    None,
                    &[new_next_part_id.into(), table_id.into()],
                )?;
                Ok(())
            })?;
            Ok(())
        })();

        if let Err(e) = catalog_res {
            native_store::cleanup_uncommitted_dirs_now(&new_written_dirs);
            return Err(e);
        }

        let old_rel_paths = if schema_changed {
            all_old_rel_paths
        } else {
            non_appended_rel_paths
        };
        for rel in old_rel_paths {
            if let Ok(dir) = native_store::resolve_part_dir(&rel) {
                native_store::schedule_retire_on_commit(table_id, dir);
            }
        }
        crate::partition::on_base_rebuilt(table_id);

        Ok(ReconcileOutcome::Rebuilt { total: new_total })
    } else if should_compact {
        if meta.partition_by.is_some() {
            compact_partitioned_table(
                table_id,
                next_part_id,
                &meta,
                pending_inserts,
                is_parquet,
                mode == ReconcileMode::Reconcile,
            )
        } else {
            compact_parts_and_delta(table_id, next_part_id, &meta, pending_inserts, is_parquet)
        }
    } else {
        let arrow_schema = schema::source_arrow_schema(&meta.columns)?;
        let sort_key_ordinals: Vec<usize> = meta
            .sort_keys
            .iter()
            .filter_map(|k| arrow_schema.index_of(k).ok())
            .collect();
        let pexpr_opt = meta
            .partition_by
            .as_deref()
            .map(|expr| crate::partition::parse_partition_expr(expr, &meta.columns))
            .transpose()?;

        // Fast incremental insert flush from `lamina._delta_<table_id>`.
        let delta_name = meta
            .delta_table
            .ok_or("missing delta_table for incremental flush")?;
        let qdelta = qualified_delta_table(&delta_name);
        let select_sql = convert::build_select_sql(&qdelta, &meta.columns, &meta.sort_keys);
        let (added_rows, new_next_part_id, new_rel_paths) = if let Some(ref pexpr) = pexpr_opt {
            let (added, new_parts, next_pid) = crate::partition::stream_query_to_parts_partitioned(
                &select_sql,
                table_id,
                next_part_id,
                &meta.columns,
                &arrow_schema,
                &sort_key_ordinals,
                !meta.sort_keys.is_empty(),
                Some(pexpr),
            )?;
            let rels: Vec<String> = new_parts
                .iter()
                .map(|p| p.record.rel_path.clone())
                .collect();
            crate::partition::insert_part_records_partitioned(table_id, &new_parts, false)?;
            (added, next_pid, rels)
        } else {
            let (added, new_parts, next_pid) = convert::stream_query_to_parts(
                &select_sql,
                table_id,
                next_part_id,
                &meta.columns,
                &arrow_schema,
                &sort_key_ordinals,
                !meta.sort_keys.is_empty(),
            )?;
            let rels: Vec<String> = new_parts.iter().map(|p| p.rel_path.clone()).collect();
            convert::insert_part_records(table_id, &new_parts)?;
            (added, next_pid, rels)
        };
        Spi::run(&format!("DELETE FROM {qdelta}"))?;

        let new_total = meta.row_count + added_rows;
        Spi::connect_mut(|client| -> Result<()> {
            client.update(
                "UPDATE lamina.tables SET row_count = $1 WHERE id = $2",
                None,
                &[new_total.into(), table_id.into()],
            )?;
            client.update(
                "UPDATE lamina.sync_state
                 SET pending_inserts = 0,
                     dirty_since = NULL,
                     next_part_id = $1,
                     last_reconciled_at = now(),
                     last_error = NULL
                 WHERE table_id = $2",
                None,
                &[new_next_part_id.into(), table_id.into()],
            )?;
            Ok(())
        })?;
        crate::partition::on_base_rows_appended(table_id, &new_rel_paths);

        Ok(ReconcileOutcome::Flushed {
            added: added_rows,
            total: new_total,
        })
    }
}

pub(crate) fn source_identity_matches(live_qualified: &str, stored_source_name: &str) -> bool {
    !stored_source_name.is_empty() && live_qualified == stored_source_name
}

fn format_missing_parquet_part_error(table_name: &str, missing_dir: &Path) -> String {
    format!(
        "missing Format v2 part data for Parquet-ingested table '{table_name}' at '{}/part.meta'; Format v2 part files under $PGDATA/pg_lamina/ are not WAL-logged and are excluded from pg_dump. Parquet-ingested tables have no linked source heap table; restore $PGDATA/pg_lamina/ from a physical backup, or delete the row from lamina.tables and re-ingest from Parquet with lamina.ingest_parquet(...)",
        missing_dir.display()
    )
}

fn find_missing_part_for_table(table_id: i64) -> Result<Option<PathBuf>> {
    let rel_paths = Spi::connect_mut(|client| -> Result<Vec<String>> {
        let rows = client.update(
            "SELECT rel_path FROM lamina.parts WHERE table_id = $1 ORDER BY part_id",
            None,
            &[table_id.into()],
        )?;
        let mut out = Vec::new();
        for r in rows {
            if let Some(p) = r.get::<String>(1)? {
                out.push(p);
            }
        }
        Ok(out)
    })?;
    for rel in rel_paths {
        match native_store::resolve_part_dir(&rel) {
            Ok(dir) => {
                if crate::format_v2::reader::check_part_dir_exists(&dir).is_err() {
                    return Ok(Some(dir));
                }
            }
            Err(err) => {
                let diag_dir = native_store::part_dir_for_diagnostic(&rel)
                    .ok_or_else(|| -> Box<dyn std::error::Error> { err.into() })?;
                return Ok(Some(diag_dir));
            }
        }
    }
    Ok(None)
}

fn lookup_table_id(destination: &str) -> Result<i64> {
    let row_opt = Spi::connect(|client| -> Result<Option<(i64, i32)>> {
        let mut rows = client.select(
            "SELECT id, format_version FROM lamina.tables WHERE name = $1",
            None,
            &[destination.into()],
        )?;
        match rows.next() {
            Some(r) => {
                let id = r.get::<i64>(1)?.ok_or("missing table id")?;
                let fv = r.get::<i32>(2)?.unwrap_or(0);
                Ok(Some((id, fv)))
            }
            None => Ok(None),
        }
    })?;
    match row_opt {
        Some((id, 2)) => Ok(id),
        Some((_, 1)) => Err(format_v1_table_error(destination).into()),
        _ => Err(format!("lamina v2 table '{destination}' not found").into()),
    }
}

/// Reconcile pending heap changes (`INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`) for `destination`.
pub(crate) fn reconcile_table(destination: &str) -> Result<i64> {
    crate::convert::require_read_committed()?;
    let table_id = lookup_table_id(destination)?;
    let outcome = reconcile_table_by_id(
        table_id,
        ReconcileMode::Reconcile,
        LockWaitPolicy::WaitBlocking,
    )?;
    native_store::try_reap_trash_for_db(native_store::current_db_oid());
    reap_pending_detaches_for_current_db();
    Ok(outcome.row_count().unwrap_or(0))
}

/// Compact `destination` by merging its committed Format v2 parts (preserving `append_table`
/// and Parquet rows) and any buffered `_delta_<id>` rows into clean Format v2 part(s).
pub(crate) fn compact_table(destination: &str) -> Result<i64> {
    crate::convert::require_read_committed()?;
    let table_id = lookup_table_id(destination)?;
    let outcome = reconcile_table_by_id(
        table_id,
        ReconcileMode::Compact,
        LockWaitPolicy::WaitBlocking,
    )?;
    native_store::try_reap_trash_for_db(native_store::current_db_oid());
    reap_pending_detaches_for_current_db();
    Ok(outcome.row_count().unwrap_or(0))
}

/// Reconcile all dirty tables in the current database. Returns the number of tables reconciled.
pub(crate) fn reconcile_all_dirty() -> Result<i64> {
    crate::convert::require_read_committed()?;
    // Acquire `RowExclusiveLock` on `lamina.tables` before querying `lamina.sync_state`
    // so concurrent `TRUNCATE lamina.tables CASCADE` (`tables -> sync_state`) cannot
    // interleave and deadlock (`40P01`) with subsequent `reconcile_table_by_id`
    // (`FOR UPDATE` / `UPDATE` on `lamina.tables`).
    // Use `WaitGraceThenSkip` for every table so multi-table `reconcile_all()` never
    // blocks holding prior tables' locks across `DELETE`/`DROP` lock orders (`BUG-3`).
    Spi::run("LOCK TABLE lamina.tables IN ROW EXCLUSIVE MODE")?;
    let dirty_ids = Spi::connect(|client| -> Result<Vec<i64>> {
        let rows = client.select(
            "SELECT t.id
             FROM lamina.tables t
             JOIN lamina.sync_state s ON s.table_id = t.id
             WHERE t.format_version = 2
               AND (s.needs_rebuild OR s.pending_inserts > 0)
             ORDER BY t.source_relid NULLS LAST, t.id",
            None,
            &[],
        )?;
        let mut ids = Vec::new();
        for r in rows {
            if let Some(id) = r.get::<i64>(1)? {
                ids.push(id);
            }
        }
        Ok(ids)
    })?;
    let mut reconciled = 0i64;
    for tid in dirty_ids {
        match reconcile_table_by_id(
            tid,
            ReconcileMode::Reconcile,
            LockWaitPolicy::WaitGraceThenSkip,
        )? {
            ReconcileOutcome::Flushed { .. } | ReconcileOutcome::Rebuilt { .. } => {
                reconciled += 1;
            }
            ReconcileOutcome::UpToDate(_) | ReconcileOutcome::SkippedLocked => {}
        }
    }
    native_store::try_reap_trash_for_db(native_store::current_db_oid());
    reap_pending_detaches_for_current_db();
    Ok(reconciled)
}

pub(crate) fn reap_pending_detaches_for_current_db() {
    let Ok(detach_dir) = native_store::detach_dir() else {
        return;
    };
    if !detach_dir.exists() {
        return;
    }
    let db_oid = native_store::current_db_oid();
    let prefix = format!("{db_oid}_");
    let has_tables =
        Spi::get_one::<bool>("SELECT pg_catalog.to_regclass('lamina.tables') IS NOT NULL")
            .ok()
            .flatten()
            .unwrap_or(false);

    let Ok(entries) = fs::read_dir(&detach_dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        let Some(rest) = name.strip_prefix(&prefix) else {
            continue;
        };
        let mut parts = rest.split('_');
        let (Some(rel_s), Some(tid_s), None) = (parts.next(), parts.next(), parts.next()) else {
            continue;
        };
        let (Ok(relid_u32), Ok(table_id)) = (rel_s.parse::<u32>(), tid_s.parse::<i64>()) else {
            continue;
        };
        if !has_tables {
            let _ = fs::remove_file(&path);
            continue;
        }
        let relid = pg_sys::Oid::from(relid_u32);
        let still_live = Spi::connect(|client| -> Result<bool> {
            let mut rows = client.select(
                "SELECT EXISTS (SELECT 1 FROM lamina.tables WHERE id = $1 AND source_relid = $2)",
                None,
                &[table_id.into(), relid.into()],
            )?;
            Ok(rows
                .next()
                .and_then(|r| r.get::<bool>(1).ok().flatten())
                .unwrap_or(false))
        })
        .unwrap_or(true);
        if still_live {
            continue;
        }
        if unsafe {
            pg_sys::ConditionalLockRelationOid(
                relid,
                pg_sys::AccessExclusiveLock as pg_sys::LOCKMODE,
            )
        } {
            if detach_source_triggers(relid, table_id).is_ok() {
                let _ = fs::remove_file(&path);
            }
        }
    }
    let _ = fs::remove_dir(&detach_dir);
}

fn is_modified_before(path: &Path, cutoff: SystemTime) -> bool {
    fs::symlink_metadata(path)
        .ok()
        .and_then(|m| m.modified().ok())
        .is_some_and(|mtime| mtime < cutoff)
}

/// Sweep crash-orphaned `_tmp` entries, `_trash` manifests, uncommitted `<table_id>` dirs,
/// and uncommitted `<part_id>` dirs for the current database on postmaster startup.
pub(crate) fn recover_db_crash_artifacts(pg_start: Option<SystemTime>) -> Result<()> {
    let db_oid = native_store::current_db_oid();
    let pgdata = native_store::pg_data_dir()?;
    let db_dir = pgdata.join("pg_lamina").join(db_oid.to_string());
    if !db_dir.exists() {
        return Ok(());
    }

    let _ = native_store::sweep_stale_tmp_dir(&db_dir, pg_start);
    native_store::try_reap_trash_for_db(db_oid);

    let has_catalog = Spi::get_one::<bool>(
        "SELECT pg_catalog.to_regclass('lamina.tables') IS NOT NULL
         AND pg_catalog.to_regclass('lamina.parts') IS NOT NULL",
    )?
    .unwrap_or(false);

    if !has_catalog {
        if let Some(start) = pg_start {
            if let Ok(entries) = fs::read_dir(&db_dir) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if !path.is_dir() {
                        continue;
                    }
                    let Some(_table_id) = entry
                        .file_name()
                        .to_str()
                        .and_then(|s| s.parse::<i64>().ok())
                    else {
                        continue;
                    };
                    if is_modified_before(&path, start) {
                        let _ = fs::remove_dir_all(&path);
                    }
                }
            }
        }
        return Ok(());
    }

    let has_sync =
        Spi::get_one::<bool>("SELECT pg_catalog.to_regclass('lamina.sync_state') IS NOT NULL")?
            .unwrap_or(false);

    let Ok(entries) = fs::read_dir(&db_dir) else {
        return Ok(());
    };
    for entry in entries.flatten() {
        let table_path = entry.path();
        if !table_path.is_dir() {
            continue;
        }
        let Some(table_id) = entry
            .file_name()
            .to_str()
            .and_then(|s| s.parse::<i64>().ok())
        else {
            // Strictly skip _tmp, _trash, and any non-numeric directories.
            continue;
        };

        Spi::connect_mut(|client| -> Result<()> {
            let locked_table = {
                let mut rows = client.update(
                    "SELECT id FROM lamina.tables WHERE id = $1 FOR UPDATE SKIP LOCKED",
                    None,
                    &[table_id.into()],
                )?;
                rows.next().is_some()
            };

            if !locked_table {
                let still_exists = {
                    let mut rows = client.update(
                        "SELECT EXISTS (SELECT 1 FROM lamina.tables WHERE id = $1)",
                        None,
                        &[table_id.into()],
                    )?;
                    rows.next()
                        .and_then(|r| r.get::<bool>(1).ok().flatten())
                        .unwrap_or(false)
                };
                if still_exists {
                    // Another transaction holds the row lock on `lamina.tables`; skip.
                    return Ok(());
                }
                if pg_start.is_some_and(|start| is_modified_before(&table_path, start)) {
                    if let Some(_excl) = native_store::try_acquire_table_exclusive_guard(table_id) {
                        let _ = fs::remove_dir_all(&table_path);
                    }
                }
                return Ok(());
            }

            let next_part_id = if has_sync {
                let has_sync_row = {
                    let mut rows = client.update(
                        "SELECT EXISTS (SELECT 1 FROM lamina.sync_state WHERE table_id = $1)",
                        None,
                        &[table_id.into()],
                    )?;
                    rows.next()
                        .and_then(|r| r.get::<bool>(1).ok().flatten())
                        .unwrap_or(false)
                };
                if has_sync_row {
                    let mut rows = client.update(
                        "SELECT next_part_id FROM lamina.sync_state WHERE table_id = $1 FOR UPDATE SKIP LOCKED",
                        None,
                        &[table_id.into()],
                    )?;
                    let Some(row) = rows.next() else {
                        // Another transaction holds `lamina.sync_state`; skip.
                        return Ok(());
                    };
                    Some(row.get::<i64>(1)?.unwrap_or(0))
                } else {
                    None
                }
            } else {
                None
            };

            let mut committed_parts = HashSet::new();
            for r in client.update(
                "SELECT part_id FROM lamina.parts WHERE table_id = $1",
                None,
                &[table_id.into()],
            )? {
                if let Some(pid) = r.get::<i64>(1)? {
                    committed_parts.insert(pid);
                }
            }

            let Some(_excl) = native_store::try_acquire_table_exclusive_guard(table_id) else {
                return Ok(());
            };

            if let Ok(part_entries) = fs::read_dir(&table_path) {
                for part_entry in part_entries.flatten() {
                    let part_path = part_entry.path();
                    if !part_path.is_dir() {
                        continue;
                    }
                    let Some(part_id) = part_entry
                        .file_name()
                        .to_str()
                        .and_then(crate::native_store::parse_part_dir_id)
                    else {
                        continue;
                    };
                    if committed_parts.contains(&part_id) {
                        continue;
                    }
                    let ge_next = next_part_id.is_some_and(|np| part_id >= np);
                    let pre_crash =
                        pg_start.is_some_and(|start| is_modified_before(&part_path, start));
                    let should_remove = if pg_start.is_some() {
                        pre_crash && next_part_id.is_none_or(|np| part_id >= np)
                    } else {
                        ge_next
                    };
                    if should_remove {
                        let _ = fs::remove_dir_all(&part_path);
                    }
                }
            }

            let proj_root = table_path.join("_projections");
            if proj_root.is_dir() {
                let has_projs = client
                    .update(
                        "SELECT pg_catalog.to_regclass('lamina.projections') IS NOT NULL
                         AND pg_catalog.to_regclass('lamina.projection_parts') IS NOT NULL",
                        None,
                        &[],
                    )?
                    .next()
                    .and_then(|r| r.get::<bool>(1).ok().flatten())
                    .unwrap_or(false);
                if has_projs {
                    let mut proj_next_ids: std::collections::HashMap<i64, i64> =
                        std::collections::HashMap::new();
                    for r in client.update(
                        "SELECT id, next_part_id FROM lamina.projections WHERE table_id = $1",
                        None,
                        &[table_id.into()],
                    )? {
                        if let Some(pid) = r.get::<i64>(1)? {
                            proj_next_ids.insert(pid, r.get::<i64>(2)?.unwrap_or(0));
                        }
                    }
                    let mut committed_proj_parts: HashSet<(i64, i64)> = HashSet::new();
                    for r in client.update(
                        "SELECT pp.projection_id, pp.part_id
                         FROM lamina.projection_parts pp
                         JOIN lamina.projections p ON p.id = pp.projection_id
                         WHERE p.table_id = $1",
                        None,
                        &[table_id.into()],
                    )? {
                        if let (Some(jid), Some(pid)) = (r.get::<i64>(1)?, r.get::<i64>(2)?) {
                            committed_proj_parts.insert((jid, pid));
                        }
                    }
                    if let Ok(proj_entries) = fs::read_dir(&proj_root) {
                        for proj_entry in proj_entries.flatten() {
                            let proj_dir = proj_entry.path();
                            if !proj_dir.is_dir() {
                                continue;
                            }
                            let Some(proj_id) = proj_entry
                                .file_name()
                                .to_str()
                                .and_then(|s| s.parse::<i64>().ok())
                            else {
                                continue;
                            };
                            let Some(&proj_next) = proj_next_ids.get(&proj_id) else {
                                if pg_start.is_none_or(|start| is_modified_before(&proj_dir, start))
                                {
                                    let _ = fs::remove_dir_all(&proj_dir);
                                }
                                continue;
                            };
                            if let Ok(part_entries) = fs::read_dir(&proj_dir) {
                                for pe in part_entries.flatten() {
                                    let pdir = pe.path();
                                    if !pdir.is_dir() {
                                        continue;
                                    }
                                    let Some(part_id) =
                                        pe.file_name().to_str().and_then(|s| s.parse::<i64>().ok())
                                    else {
                                        continue;
                                    };
                                    if committed_proj_parts.contains(&(proj_id, part_id)) {
                                        continue;
                                    }
                                    let pre_crash = pg_start
                                        .is_some_and(|start| is_modified_before(&pdir, start));
                                    let should_remove = if pg_start.is_some() {
                                        pre_crash && part_id >= proj_next
                                    } else {
                                        part_id >= proj_next
                                    };
                                    if should_remove {
                                        let _ = fs::remove_dir_all(&pdir);
                                    }
                                }
                            }
                        }
                    }
                    let _ = fs::remove_dir(&proj_root);
                }
            }

            Ok(())
        })?;
    }

    if has_sync {
        let has_dirty = Spi::get_one::<bool>(
            "SELECT EXISTS (
                SELECT 1
                FROM lamina.tables t
                JOIN lamina.sync_state s ON s.table_id = t.id
                WHERE t.format_version = 2
                  AND (s.needs_rebuild OR s.pending_inserts > 0)
            )",
        )?
        .unwrap_or(false);
        if has_dirty {
            let _ = native_store::mark_db_dirty_now(db_oid);
        }
    }

    Ok(())
}

pub(crate) fn list_dirty_table_ids() -> Result<Vec<i64>> {
    Spi::connect(|client| -> Result<Vec<i64>> {
        let rows = client.select(
            "SELECT t.id
             FROM lamina.tables t
             JOIN lamina.sync_state s ON s.table_id = t.id
             WHERE t.format_version = 2
               AND (s.needs_rebuild OR s.pending_inserts > 0)
             ORDER BY s.dirty_since NULLS LAST, t.id",
            None,
            &[],
        )?;
        let mut ids = Vec::new();
        for r in rows {
            if let Some(id) = r.get::<i64>(1)? {
                ids.push(id);
            }
        }
        Ok(ids)
    })
}

pub(crate) fn record_reconcile_error(table_id: i64, err_msg: &str) {
    let _ = Spi::connect_mut(|client| -> Result<()> {
        client.update(
            "UPDATE lamina.sync_state SET last_error = $1 WHERE table_id = $2",
            None,
            &[err_msg.into(), table_id.into()],
        )?;
        Ok(())
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format_v2::{
        index::{KeyValue, PrimaryKeyIndex},
        writer::{finalize_part_dir, write_f64_column, write_i64_column, write_utf8_column},
        ColumnMeta, CompressionCodec, GRANULE_ROWS,
    };
    use arrow::datatypes::{DataType, Field, Schema};
    use std::collections::VecDeque;

    struct VecBatchStream {
        batches: VecDeque<RecordBatch>,
    }

    impl BatchStream for VecBatchStream {
        fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
            Ok(self.batches.pop_front())
        }
    }

    #[test]
    fn merge_streams_kway_sorted_with_nulls_nan_and_part_split() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Float64, true),
            Field::new("tag", DataType::Utf8, true),
            Field::new("id", DataType::Int64, false),
        ]));
        let b1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Float64Array::from(vec![
                    Some(-1.0),
                    Some(2.0),
                    Some(f64::NAN),
                    None,
                ])),
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    Some("b"),
                    None,
                    Some("z"),
                ])),
                Arc::new(Int64Array::from(vec![1, 3, 5, 7])),
            ],
        )
        .unwrap();
        let b2 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Float64Array::from(vec![
                    Some(0.0),
                    Some(f64::INFINITY),
                    None,
                ])),
                Arc::new(StringArray::from(vec![Some("m"), Some("inf"), Some("n")])),
                Arc::new(Int64Array::from(vec![2, 4, 8])),
            ],
        )
        .unwrap();
        let b3 = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Float64Array::from(vec![Some(f64::NEG_INFINITY), Some(1.5)])),
                Arc::new(StringArray::from(vec![Some("neg"), Some("mid")])),
                Arc::new(Int64Array::from(vec![0, 6])),
            ],
        )
        .unwrap();

        let streams: Vec<Box<dyn BatchStream>> = vec![
            Box::new(VecBatchStream {
                batches: VecDeque::from([b1]),
            }),
            Box::new(VecBatchStream {
                batches: VecDeque::from([b2]),
            }),
            Box::new(VecBatchStream {
                batches: VecDeque::from([b3]),
            }),
        ];

        let mut captured_ids: Vec<(i64, Vec<i64>, bool)> = Vec::new();
        let col_types = [ColType::F64, ColType::Utf8, ColType::I64];
        let (total, recs, next_id) = merge_streams_into_parts(
            streams,
            &col_types,
            &[false, false, false],
            &[0, 2],
            true,
            10,
            4,
            |pid, flat_cols, rows, already_sorted| {
                let mut ids = Vec::with_capacity(rows);
                if let FlatColumn::I64(vals, _) = &flat_cols[2] {
                    ids.extend_from_slice(&vals[..rows]);
                }
                captured_ids.push((pid, ids, already_sorted));
                Ok(WrittenPartRecord {
                    part_id: pid,
                    rel_path: format!("1/1/{pid}"),
                    row_count: rows as i64,
                    byte_size: 100,
                    granule_count: 1,
                })
            },
        )
        .unwrap();

        assert_eq!(total, 9);
        assert_eq!(recs.len(), 3);
        assert_eq!(next_id, 13);
        assert_eq!(captured_ids[0], (10, vec![0, 1, 2, 6], true));
        assert_eq!(captured_ids[1], (11, vec![3, 4, 5, 7], true));
        assert_eq!(captured_ids[2], (12, vec![8], true));
    }

    #[test]
    fn merge_streams_real_part_readers_unsorted_and_sorted() {
        let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(".local")
            .join(format!("pgl_reconcile_merge_{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let p0 = root.join("0");
        let p1 = root.join("1");
        fs::create_dir_all(&p0).unwrap();
        fs::create_dir_all(&p1).unwrap();

        let write_part = |dir: &Path, ids: &[i64], scores: &[f64], tags: &[Option<&str>]| {
            let w0 = write_i64_column(dir, 0, ids, None, CompressionCodec::Zstd).unwrap();
            let w1 = write_f64_column(dir, 1, scores, None, CompressionCodec::Lz4).unwrap();
            let w2 =
                write_utf8_column(dir, 2, tags.len(), |r| tags[r], CompressionCodec::Zstd).unwrap();
            let pk = PrimaryKeyIndex {
                key_types: vec![ColType::I64],
                entries: vec![vec![KeyValue::I64(ids[0])]],
            };
            let cols = vec![
                ColumnMeta {
                    name: "id".into(),
                    col_type: ColType::I64,
                    pg_oid: 20,
                    nullable: false,
                    encoding: w0.encoding,
                    codec: w0.codec,
                    has_nulls: w0.has_nulls,
                    data_bytes: w0.data_bytes,
                },
                ColumnMeta {
                    name: "score".into(),
                    col_type: ColType::F64,
                    pg_oid: 701,
                    nullable: false,
                    encoding: w1.encoding,
                    codec: w1.codec,
                    has_nulls: w1.has_nulls,
                    data_bytes: w1.data_bytes,
                },
                ColumnMeta {
                    name: "tag".into(),
                    col_type: ColType::Utf8,
                    pg_oid: 25,
                    nullable: true,
                    encoding: w2.encoding,
                    codec: w2.codec,
                    has_nulls: w2.has_nulls,
                    data_bytes: w2.data_bytes,
                },
            ];
            finalize_part_dir(dir, ids.len() as u64, vec![0], cols, Some(&pk)).unwrap();
        };

        write_part(
            &p0,
            &[1, 4, 7],
            &[1.0, 4.0, 7.0],
            &[Some("a"), None, Some("g")],
        );
        write_part(
            &p1,
            &[2, 3, 9],
            &[2.0, 3.0, 9.0],
            &[Some("b"), Some("c"), Some("z")],
        );

        let r0 = Arc::new(PartReader::open(&p0).unwrap());
        let r1 = Arc::new(PartReader::open(&p1).unwrap());
        let streams: Vec<Box<dyn BatchStream>> = vec![
            Box::new(PartGranuleStream {
                reader: r0,
                col_map: vec![0, 1, 2],
                next_granule: 0,
                granule_count: 1,
            }),
            Box::new(PartGranuleStream {
                reader: r1,
                col_map: vec![0, 1, 2],
                next_granule: 0,
                granule_count: 1,
            }),
        ];

        let mut merged_ids = Vec::new();
        let (total, _, _) = merge_streams_into_parts(
            streams,
            &[ColType::I64, ColType::F64, ColType::Utf8],
            &[false, false, false],
            &[0],
            true,
            2,
            GRANULE_ROWS,
            |pid, flat_cols, rows, already_sorted| {
                assert!(already_sorted);
                if let FlatColumn::I64(vals, _) = &flat_cols[0] {
                    merged_ids.extend_from_slice(&vals[..rows]);
                }
                Ok(WrittenPartRecord {
                    part_id: pid,
                    rel_path: format!("1/1/{pid}"),
                    row_count: rows as i64,
                    byte_size: 100,
                    granule_count: 1,
                })
            },
        )
        .unwrap();
        assert_eq!(total, 6);
        assert_eq!(merged_ids, vec![1, 2, 3, 4, 7, 9]);

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn format_v1_table_error_contains_actionable_diagnostics() {
        let msg = format_v1_table_error("legacy_sales");
        assert!(msg.contains("legacy_sales"), "{msg}");
        assert!(msg.contains("Format v1"), "{msg}");
        assert!(msg.contains("format_version = 1"), "{msg}");
        assert!(msg.contains("0.4.0"), "{msg}");
        assert!(msg.contains("lamina.tables"), "{msg}");
        assert!(msg.contains("lamina.convert_table"), "{msg}");
        assert!(msg.contains("lamina.ingest_parquet"), "{msg}");
    }

    #[test]
    fn source_identity_and_reserved_schema_checks() {
        assert!(schema::is_reserved_source_schema("lamina"));
        assert!(schema::is_reserved_source_schema("pg_catalog"));
        assert!(schema::is_reserved_source_schema("information_schema"));
        assert!(schema::is_reserved_source_schema("pg_toast_temp_1"));
        assert!(!schema::is_reserved_source_schema("public"));
        assert!(!schema::is_reserved_source_schema("analytics"));

        assert!(source_identity_matches("public.events", "public.events"));
        assert!(source_identity_matches(
            "\"MySchema\".\"MyTbl\"",
            "\"MySchema\".\"MyTbl\""
        ));
        assert!(!source_identity_matches("lamina._delta_1", "public.events"));
        assert!(!source_identity_matches("public.other", "public.events"));
        assert!(!source_identity_matches("public.events", ""));
    }
}
