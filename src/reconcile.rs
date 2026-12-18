//! Heap change tracking (statement triggers + delta buffer) and Format v2
//! incremental flush / atomic rebuild reconciliation.

use pgrx::{pg_sys, prelude::*, PgTriggerOperation};

use crate::{
    convert::{
        self,
        schema::{self, identifier, SourceColumn},
        Result,
    },
    native_store,
};

const COMPACT_PART_THRESHOLD: i64 = 16;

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

fn qualified_delta_table(delta_name: &str) -> String {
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
        let type_sql = Spi::get_one_with_args::<String>(
            "SELECT pg_catalog.format_type($1::oid, -1)",
            &[pg_sys::Oid::from(c.type_oid).into()],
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
    let oid_u32 = source_relid.to_u32();
    let Some(qualified_source) = Spi::get_one::<String>(&format!(
        "SELECT format('%I.%I', n.nspname, c.relname)
         FROM pg_catalog.pg_class c
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
         WHERE c.oid = {oid_u32}"
    ))?
    else {
        return Ok(());
    };
    let ins_trig = insert_trigger_name(table_id);
    let mut_trig = mutate_trigger_name(table_id);
    Spi::run(&format!(
        "DROP TRIGGER IF EXISTS {ins_trig} ON {qualified_source}"
    ))?;
    Spi::run(&format!(
        "DROP TRIGGER IF EXISTS {mut_trig} ON {qualified_source}"
    ))?;
    Ok(())
}

/// Ensure a `lamina.sync_state` row exists for `table_id`, lock it `FOR UPDATE`,
/// and return its monotonically increasing `next_part_id`.
pub(crate) fn lock_and_get_next_part_id(table_id: i64) -> Result<i64> {
    Spi::connect_mut(|client| -> Result<i64> {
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
        Ok(next_id)
    })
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

    // Lock `lamina.sync_state` row FOR UPDATE before reading `needs_rebuild` so any
    // concurrent `reconcile_table` / `compact_table` completes first and READ COMMITTED
    // EvalPlanQual returns the updated `needs_rebuild` state.
    // Then re-read `lamina.tables` in a second `client.update` (`read_only = false`) so
    // `t.delta_table` and `t.source_schema` reflect a fresh post-wait snapshot rather than
    // the pre-wait EPQ snapshot.
    let meta = Spi::connect_mut(
        |client| -> Result<Option<(bool, Option<String>, Option<String>, Option<pg_sys::Oid>)>> {
            let mut sync_rows = client.update(
                "SELECT s.needs_rebuild
                 FROM lamina.tables t
                 JOIN lamina.sync_state s ON s.table_id = t.id
                 WHERE t.id = $1 AND t.format_version = 2
                 FOR UPDATE OF s",
                None,
                &[table_id.into()],
            )?;
            let Some(sync_row) = sync_rows.next() else {
                return Ok(None);
            };
            let already_needs_rebuild = sync_row.get::<bool>(1)?.unwrap_or(false);

            let mut tbl_rows = client.update(
                "SELECT t.delta_table, t.source_schema::text, t.source_relid
                 FROM lamina.tables t
                 WHERE t.id = $1 AND t.format_version = 2",
                None,
                &[table_id.into()],
            )?;
            let Some(tbl_row) = tbl_rows.next() else {
                return Ok(None);
            };
            Ok(Some((
                already_needs_rebuild,
                tbl_row.get::<String>(1)?,
                tbl_row.get::<String>(2)?,
                tbl_row.get::<pg_sys::Oid>(3)?,
            )))
        },
    )?;

    let Some((already_needs_rebuild, delta_table_opt, source_schema_opt, source_relid_opt)) = meta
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
                    let live_res = if rel.oid() == relid {
                        schema::inspect_live_columns_from_relation(&rel)
                    } else {
                        schema::inspect_live_columns(relid)
                    };
                    match live_res {
                        Ok(live_cols) => {
                            live_cols.is_empty() || !schema::heap_schema_matches(&cols, &live_cols)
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
                Ok(())
            })?;
        }
    }

    native_store::schedule_mark_db_dirty_on_commit(native_store::current_db_oid());
    Ok(())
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
    let delta_table = old_tuple
        .get_by_name::<String>("delta_table")
        .ok()
        .flatten();

    if let Some(relid) = source_relid {
        let _ = detach_source_triggers(relid, table_id);
    }
    if let Some(dt) = delta_table {
        let qdelta = qualified_delta_table(&dt);
        let _ = Spi::run(&format!("DROP TABLE IF EXISTS {qdelta}"));
    }
    if let Ok(dir) = native_store::table_dir(table_id) {
        if dir.exists() {
            native_store::schedule_remove_on_commit(dir);
        }
    }
    Ok(())
}

/// Statement-level `BEFORE TRUNCATE ON lamina.tables` cleanup trigger:
/// detaches source triggers, drops delta tables, and schedules Format v2
/// table directories for removal on commit.
pub(crate) fn handle_cleanup_tables_truncate() -> Result<()> {
    let rows_to_clean = Spi::connect(
        |client| -> Result<Vec<(i64, Option<pg_sys::Oid>, Option<String>)>> {
            let rows = client.select(
                "SELECT id, source_relid, delta_table FROM lamina.tables",
                None,
                &[],
            )?;
            let mut out = Vec::new();
            for r in rows {
                if let Some(id) = r.get::<i64>(1)? {
                    out.push((id, r.get::<pg_sys::Oid>(2)?, r.get::<String>(3)?));
                }
            }
            Ok(out)
        },
    )?;

    for (table_id, source_relid, delta_table) in rows_to_clean {
        if let Some(relid) = source_relid {
            let _ = detach_source_triggers(relid, table_id);
        }
        if let Some(dt) = delta_table {
            let qdelta = qualified_delta_table(&dt);
            let _ = Spi::run(&format!("DROP TABLE IF EXISTS {qdelta}"));
        }
        if let Ok(dir) = native_store::table_dir(table_id) {
            if dir.exists() {
                native_store::schedule_remove_on_commit(dir);
            }
        }
    }
    Ok(())
}

struct TableSyncMeta {
    source_relid: Option<pg_sys::Oid>,
    delta_table: Option<String>,
    sort_keys: Vec<String>,
    columns: Vec<SourceColumn>,
    row_count: i64,
    part_count: i64,
}

fn load_table_sync_meta(table_id: i64) -> Result<Option<TableSyncMeta>> {
    Spi::connect_mut(|client| -> Result<Option<TableSyncMeta>> {
        let mut rows = client.update(
            "SELECT t.source_relid, t.delta_table, t.sort_keys, t.source_schema::text, t.row_count,
                    (SELECT count(*)::bigint FROM lamina.parts p WHERE p.table_id = t.id)
             FROM lamina.tables t
             WHERE t.id = $1 AND t.format_version = 2",
            None,
            &[table_id.into()],
        )?;
        let Some(row) = rows.next() else {
            return Ok(None);
        };
        let source_relid = row.get::<pg_sys::Oid>(1)?;
        let delta_table = row.get::<String>(2)?;
        let sort_keys = row.get::<Vec<String>>(3)?.unwrap_or_default();
        let schema_str = row
            .get::<String>(4)?
            .ok_or("missing source_schema on lamina v2 table")?;
        let row_count = row.get::<i64>(5)?.unwrap_or(0);
        let part_count = row.get::<i64>(6)?.unwrap_or(0);
        let val: serde_json::Value = serde_json::from_str(&schema_str)?;
        let columns = schema::source_schema_from_json(&val)?;
        Ok(Some(TableSyncMeta {
            source_relid,
            delta_table,
            sort_keys,
            columns,
            row_count,
            part_count,
        }))
    })
}

/// Reconcile a single Format v2 table by `table_id`.
/// - If `force_rebuild || needs_rebuild`: streams the full source heap table into fresh parts
///   and atomically swaps `lamina.parts` (scheduling old part dirs for `remove_on_commit`).
/// - Else if `pending_inserts > 0`: flushes buffered rows from `lamina._delta_<id>` into new
///   Format v2 part(s) (or auto-compacts via rebuild if part count >= `COMPACT_PART_THRESHOLD`).
/// - When `skip_locked` is true (used by the background reconciler), returns `SkippedLocked`
///   immediately if an active user transaction holds the `sync_state` row lock.
pub(crate) fn reconcile_table_by_id(
    table_id: i64,
    force_rebuild: bool,
    skip_locked: bool,
) -> Result<ReconcileOutcome> {
    let lock_sql = if skip_locked {
        "SELECT pending_inserts, needs_rebuild, next_part_id
         FROM lamina.sync_state
         WHERE table_id = $1
         FOR UPDATE SKIP LOCKED"
    } else {
        "SELECT pending_inserts, needs_rebuild, next_part_id
         FROM lamina.sync_state
         WHERE table_id = $1
         FOR UPDATE"
    };

    let sync_row = Spi::connect_mut(|client| -> Result<Option<(i64, bool, i64)>> {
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

    let Some((pending_inserts, needs_rebuild, next_part_id)) = sync_row else {
        return if skip_locked {
            Ok(ReconcileOutcome::SkippedLocked)
        } else {
            Err(format!("no sync_state found for lamina table id {table_id}").into())
        };
    };

    let Some(meta) = load_table_sync_meta(table_id)? else {
        return Ok(ReconcileOutcome::UpToDate(0));
    };

    let (qualified_source, live_columns) = match meta.source_relid {
        Some(relid) => match schema::inspect_open_source(relid)? {
            Some((qualified, cols)) => (Some(qualified), Some(cols)),
            None => (None, None),
        },
        None => (None, None),
    };
    let schema_changed = live_columns
        .as_ref()
        .is_some_and(|live| !schema::heap_schema_matches(&meta.columns, live));

    let should_rebuild = force_rebuild
        || needs_rebuild
        || schema_changed
        || (pending_inserts > 0
            && meta.part_count >= COMPACT_PART_THRESHOLD
            && meta.source_relid.is_some());

    if !should_rebuild && pending_inserts <= 0 {
        return Ok(ReconcileOutcome::UpToDate(meta.row_count));
    }

    if should_rebuild {
        if meta.source_relid.is_none() {
            return Err("table has no linked heap source table to rebuild from".into());
        }
        let qualified_source =
            qualified_source.ok_or("linked source heap table no longer exists")?;
        let effective_columns = live_columns.unwrap_or_else(|| meta.columns.clone());
        if effective_columns.is_empty() {
            return Err("zero-column tables are unsupported".into());
        }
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

        // Collect existing part paths before swapping them out.
        let old_rel_paths: Vec<String> = Spi::connect_mut(|client| -> Result<Vec<String>> {
            let rows = client.update(
                "SELECT rel_path FROM lamina.parts WHERE table_id = $1",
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

        let select_sql =
            convert::build_select_sql(&qualified_source, &effective_columns, &effective_sort_keys);
        let (new_total, new_parts, new_next_part_id) = convert::stream_query_to_parts(
            &select_sql,
            table_id,
            next_part_id,
            &effective_columns,
            &arrow_schema,
            &sort_key_ordinals,
            !effective_sort_keys.is_empty(),
        )?;

        Spi::connect_mut(|client| -> Result<()> {
            client.update(
                "DELETE FROM lamina.parts WHERE table_id = $1",
                None,
                &[table_id.into()],
            )?;
            Ok(())
        })?;
        convert::insert_part_records(table_id, &new_parts)?;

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
            Spi::connect_mut(|client| -> Result<()> {
                client.update(
                    "UPDATE lamina.tables
                     SET row_count = $1,
                         source_schema = $2::jsonb,
                         sort_keys = $3,
                         delta_table = $4
                     WHERE id = $5",
                    None,
                    &[
                        new_total.into(),
                        pgrx::JsonB(schema_json).into(),
                        sort_keys_opt.into(),
                        new_delta_name.as_deref().into(),
                        table_id.into(),
                    ],
                )?;
                Ok(())
            })?;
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
                         SET row_count = $1,
                             source_schema = $2::jsonb
                         WHERE id = $3",
                        None,
                        &[
                            new_total.into(),
                            pgrx::JsonB(schema_json).into(),
                            table_id.into(),
                        ],
                    )?;
                    Ok(())
                })?;
            } else {
                Spi::connect_mut(|client| -> Result<()> {
                    client.update(
                        "UPDATE lamina.tables SET row_count = $1 WHERE id = $2",
                        None,
                        &[new_total.into(), table_id.into()],
                    )?;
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

        for rel in old_rel_paths {
            if let Ok(dir) = native_store::resolve_part_dir(&rel) {
                native_store::schedule_remove_on_commit(dir);
            }
        }

        Ok(ReconcileOutcome::Rebuilt { total: new_total })
    } else {
        let arrow_schema = schema::source_arrow_schema(&meta.columns)?;
        let sort_key_ordinals: Vec<usize> = meta
            .sort_keys
            .iter()
            .filter_map(|k| arrow_schema.index_of(k).ok())
            .collect();

        // Fast incremental insert flush from `lamina._delta_<table_id>`.
        let delta_name = meta
            .delta_table
            .ok_or("missing delta_table for incremental flush")?;
        let qdelta = qualified_delta_table(&delta_name);
        let select_sql = convert::build_select_sql(&qdelta, &meta.columns, &meta.sort_keys);
        let (added_rows, new_parts, new_next_part_id) = convert::stream_query_to_parts(
            &select_sql,
            table_id,
            next_part_id,
            &meta.columns,
            &arrow_schema,
            &sort_key_ordinals,
            !meta.sort_keys.is_empty(),
        )?;

        convert::insert_part_records(table_id, &new_parts)?;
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

        Ok(ReconcileOutcome::Flushed {
            added: added_rows,
            total: new_total,
        })
    }
}

fn lookup_table_id(destination: &str) -> Result<i64> {
    Spi::get_one_with_args::<i64>(
        "SELECT id FROM lamina.tables WHERE name = $1 AND format_version = 2",
        &[destination.into()],
    )?
    .ok_or_else(|| format!("lamina v2 table '{destination}' not found").into())
}

/// Reconcile pending heap changes (`INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`) for `destination`.
pub(crate) fn reconcile_table(destination: &str) -> Result<i64> {
    let table_id = lookup_table_id(destination)?;
    let outcome = reconcile_table_by_id(table_id, false, false)?;
    Ok(outcome.row_count().unwrap_or(0))
}

/// Compact/rebuild `destination` into clean sorted Format v2 part(s) from its linked heap table.
pub(crate) fn compact_table(destination: &str) -> Result<i64> {
    let table_id = lookup_table_id(destination)?;
    let outcome = reconcile_table_by_id(table_id, true, false)?;
    Ok(outcome.row_count().unwrap_or(0))
}

/// Reconcile all dirty tables in the current database. Returns the number of tables reconciled.
pub(crate) fn reconcile_all_dirty() -> Result<i64> {
    let dirty_ids = list_dirty_table_ids()?;
    let mut reconciled = 0i64;
    for tid in dirty_ids {
        match reconcile_table_by_id(tid, false, false)? {
            ReconcileOutcome::Flushed { .. } | ReconcileOutcome::Rebuilt { .. } => {
                reconciled += 1;
            }
            ReconcileOutcome::UpToDate(_) | ReconcileOutcome::SkippedLocked => {}
        }
    }
    Ok(reconciled)
}

pub(crate) fn list_dirty_table_ids() -> Result<Vec<i64>> {
    Spi::connect(|client| -> Result<Vec<i64>> {
        let rows = client.select(
            "SELECT table_id
             FROM lamina.sync_state
             WHERE needs_rebuild OR pending_inserts > 0
             ORDER BY dirty_since NULLS LAST, table_id",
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
