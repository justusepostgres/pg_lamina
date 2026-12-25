//! Heap table conversion and Format v2 streaming ingestion (`convert_table`,
//! `convert_table_sorted`, `append_table`).

pub(crate) mod fetch;
pub(crate) mod schema;

use std::sync::Arc;

use arrow::{
    array::{
        ArrayRef, BooleanBuilder, Date32Builder, Float64Builder, Int16Builder, Int32Builder,
        Int64Builder, StringBuilder, TimestampMicrosecondBuilder,
    },
    datatypes::{DataType, Schema, TimeUnit},
    record_batch::RecordBatch,
};
use pgrx::{pg_sys, prelude::*};

use crate::{
    direct_ingest,
    format_v2::{ColType, ColTypeExt},
    ingest_v2::{self, FlatColumn, WrittenPartRecord, TARGET_PART_ROWS},
    reconcile,
};
use schema::{builder, field_type, identifier, SourceColumn};

pub(crate) const BATCH_ROWS: i64 = 65_536;

pub(crate) type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// Build a `SELECT` statement over `qualified_table` projecting all `columns` (casting
/// `varchar` to `text` for `fetch::next` while keeping `bpchar` untrimmed) and optionally
/// ordering by `sort_keys` in `ASC NULLS LAST` (with `COLLATE "C"` for text columns to
/// match Format v2 bytewise order).
pub(crate) fn build_select_sql(
    qualified_table: &str,
    columns: &[SourceColumn],
    sort_keys: &[String],
) -> String {
    let select_list: Vec<String> = columns
        .iter()
        .map(|c| {
            let ident = identifier(&c.name);
            if c.type_oid == 1043 {
                format!("{ident}::text")
            } else {
                ident
            }
        })
        .collect();

    let mut sql = format!("SELECT {} FROM {qualified_table}", select_list.join(", "));
    if !sort_keys.is_empty() {
        let order_exprs: Vec<String> = sort_keys
            .iter()
            .map(|k| {
                let col_oid = columns.iter().find(|c| c.name == *k).map(|c| c.type_oid);
                let ident = identifier(k);
                match col_oid {
                    Some(1042) => format!("{ident} COLLATE \"C\" ASC NULLS LAST"),
                    Some(25 | 1043) => format!("{ident}::text COLLATE \"C\" ASC NULLS LAST"),
                    _ => format!("{ident} ASC NULLS LAST"),
                }
            })
            .collect();
        sql.push_str(" ORDER BY ");
        sql.push_str(&order_exprs.join(", "));
    }
    sql
}

pub(crate) fn require_read_committed() -> Result<()> {
    if pg_sys::IsolationUsesXactSnapshot!() {
        return Err(
            "pg_lamina requires READ COMMITTED transaction isolation; REPEATABLE READ and SERIALIZABLE are not supported"
                .into(),
        );
    }
    Ok(())
}

pub(crate) struct TransactionSnapshotGuard(bool);

impl TransactionSnapshotGuard {
    pub(crate) fn push() -> Self {
        unsafe {
            let snap = pg_sys::GetLatestSnapshot();
            if !snap.is_null() {
                pg_sys::PushActiveSnapshot(snap);
                return Self(true);
            }
            Self(false)
        }
    }

    pub(crate) fn ensure_active() -> Self {
        unsafe {
            if !pg_sys::ActiveSnapshotSet() {
                let snap = pg_sys::GetTransactionSnapshot();
                if !snap.is_null() {
                    pg_sys::PushActiveSnapshot(snap);
                    return Self(true);
                }
            }
            Self(false)
        }
    }
}

impl Drop for TransactionSnapshotGuard {
    fn drop(&mut self) {
        if self.0 {
            unsafe {
                pg_sys::PopActiveSnapshot();
            }
        }
    }
}

/// Stream rows from `query` via an SPI cursor into one or more Format v2 parts.
/// Returns `(total_rows, written_parts, next_part_id)`.
pub(crate) fn stream_query_to_parts(
    query: &str,
    table_id: i64,
    start_part_id: i64,
    columns: &[SourceColumn],
    arrow_schema: &Arc<Schema>,
    sort_key_ordinals: &[usize],
    already_sorted: bool,
) -> Result<(i64, Vec<WrittenPartRecord>, i64)> {
    let codec = crate::configured_storage_compression();
    let col_types: Vec<ColType> = arrow_schema
        .fields()
        .iter()
        .map(|f| ColType::from_arrow(f.data_type()))
        .collect::<std::result::Result<Vec<_>, _>>()?;

    let mut flat_cols: Vec<FlatColumn> = col_types
        .iter()
        .map(|&ct| FlatColumn::new(ct, BATCH_ROWS as usize))
        .collect();
    let mut part_rows: usize = 0;
    let mut total_rows: i64 = 0;
    let mut next_part_id = start_part_id;
    let mut parts: Vec<WrittenPartRecord> = Vec::new();

    let stream_res = (|| -> Result<()> {
        {
            let _snap_guard = TransactionSnapshotGuard::push();
            Spi::connect(|client| -> Result<()> {
                let mut cursor = client.open_cursor(query, &[]);
                while let Some(batch) = fetch::next(&mut cursor, arrow_schema)? {
                    let n = batch.num_rows();
                    if n == 0 {
                        continue;
                    }
                    for (c, arr) in batch.columns().iter().enumerate() {
                        flat_cols[c].push_array(arr)?;
                    }
                    part_rows += n;
                    total_rows += n as i64;

                    if part_rows >= TARGET_PART_ROWS {
                        let rec = ingest_v2::write_flat_columns_as_part(
                            table_id,
                            next_part_id,
                            columns,
                            &col_types,
                            sort_key_ordinals,
                            &flat_cols,
                            part_rows,
                            already_sorted,
                            codec,
                        )?;
                        parts.push(rec);
                        next_part_id += 1;
                        part_rows = 0;
                        flat_cols = col_types
                            .iter()
                            .map(|&ct| FlatColumn::new(ct, BATCH_ROWS as usize))
                            .collect();
                    }
                }
                Ok(())
            })?;
        }

        if part_rows > 0 {
            let rec = ingest_v2::write_flat_columns_as_part(
                table_id,
                next_part_id,
                columns,
                &col_types,
                sort_key_ordinals,
                &flat_cols,
                part_rows,
                already_sorted,
                codec,
            )?;
            parts.push(rec);
            next_part_id += 1;
        }
        Ok(())
    })();

    if let Err(e) = stream_res {
        let written_dirs: Vec<std::path::PathBuf> = parts
            .iter()
            .filter_map(|p| crate::native_store::resolve_part_dir(&p.rel_path).ok())
            .collect();
        crate::native_store::cleanup_uncommitted_dirs_now(&written_dirs);
        return Err(e);
    }

    Ok((total_rows, parts, next_part_id))
}

pub(crate) fn insert_part_records(table_id: i64, parts: &[WrittenPartRecord]) -> Result<()> {
    insert_part_records_typed(table_id, parts, false)
}

pub(crate) fn insert_part_records_typed(
    table_id: i64,
    parts: &[WrittenPartRecord],
    is_appended: bool,
) -> Result<()> {
    if parts.is_empty() {
        return Ok(());
    }
    let has_is_appended = schema::has_is_appended_column();
    if is_appended && !has_is_appended {
        return Err(
            "lamina.parts.is_appended is missing; run ALTER EXTENSION pg_lamina UPDATE TO '0.4.1' before append_table"
                .into(),
        );
    }
    Spi::connect_mut(|client| -> Result<()> {
        for p in parts {
            if has_is_appended {
                client.update(
                    "INSERT INTO lamina.parts (table_id, part_id, rel_path, row_count, byte_size, granule_count, is_appended)
                     VALUES ($1, $2, $3, $4, $5, $6, $7)",
                    None,
                    &[
                        table_id.into(),
                        p.part_id.into(),
                        p.rel_path.as_str().into(),
                        p.row_count.into(),
                        p.byte_size.into(),
                        p.granule_count.into(),
                        is_appended.into(),
                    ],
                )?;
            } else {
                client.update(
                    "INSERT INTO lamina.parts (table_id, part_id, rel_path, row_count, byte_size, granule_count)
                     VALUES ($1, $2, $3, $4, $5, $6)",
                    None,
                    &[
                        table_id.into(),
                        p.part_id.into(),
                        p.rel_path.as_str().into(),
                        p.row_count.into(),
                        p.byte_size.into(),
                        p.granule_count.into(),
                    ],
                )?;
            }
        }
        Ok(())
    })
}

/// Transactionally convert an ordinary PostgreSQL heap table into a Format v2 native columnar
/// table, create its internal delta table, register sync state, and attach auto-reconcile
/// change-tracking triggers (`INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`) on the preserved heap table.
pub(crate) fn convert(source: pg_sys::Oid, destination: &str, sort_keys: &[String]) -> Result<i64> {
    require_read_committed()?;
    if !schema::valid_name(destination) {
        return Err(format!(
            "invalid destination table name '{destination}'; must match ^[a-z_][a-z0-9_]{{0,62}}$"
        )
        .into());
    }

    let inspected = schema::lock_and_inspect_source(source)?;
    let resolved_sort_keys = direct_ingest::resolve_sort_keys(sort_keys, &inspected.arrow_schema)?;
    let sort_key_ordinals: Vec<usize> = resolved_sort_keys
        .iter()
        .map(|k| inspected.arrow_schema.index_of(k).unwrap())
        .collect();
    let source_schema_json = schema::source_schema_to_json(&inspected.columns);
    let sort_keys_opt: Option<Vec<String>> = if resolved_sort_keys.is_empty() {
        None
    } else {
        Some(resolved_sort_keys.clone())
    };

    // Insert catalog row first so we have `table_id` for part paths and delta table name.
    let has_relfilenode = schema::has_source_relfilenode_column();
    let relfilenode_opt =
        (inspected.relfilenode != pg_sys::InvalidOid).then_some(inspected.relfilenode);
    let table_id: i64 = Spi::connect_mut(|client| -> Result<i64> {
        let row = if has_relfilenode {
            client
                .update(
                    "INSERT INTO lamina.tables
                        (name, source_name, row_count, format_version, sort_keys, source_schema, source_relid, source_relfilenode)
                     VALUES ($1, $2, 0, 2, $3, $4::jsonb, $5, $6)
                     RETURNING id",
                    None,
                    &[
                        destination.into(),
                        inspected.qualified_name.as_str().into(),
                        sort_keys_opt.into(),
                        pgrx::JsonB(source_schema_json).into(),
                        inspected.oid.into(),
                        relfilenode_opt.into(),
                    ],
                )?
                .first()
        } else {
            client
                .update(
                    "INSERT INTO lamina.tables
                        (name, source_name, row_count, format_version, sort_keys, source_schema, source_relid)
                     VALUES ($1, $2, 0, 2, $3, $4::jsonb, $5)
                     RETURNING id",
                    None,
                    &[
                        destination.into(),
                        inspected.qualified_name.as_str().into(),
                        sort_keys_opt.into(),
                        pgrx::JsonB(source_schema_json).into(),
                        inspected.oid.into(),
                    ],
                )?
                .first()
        };
        row.get_one::<i64>()?
            .ok_or_else(|| "failed to insert lamina.tables row".into())
    })?;
    crate::native_store::prepare_table_dir(table_id)?;

    let delta_name = reconcile::create_delta_table(table_id, &inspected.columns)?;
    Spi::connect_mut(|client| -> Result<()> {
        client.update(
            "UPDATE lamina.tables SET delta_table = $1 WHERE id = $2",
            None,
            &[delta_name.as_str().into(), table_id.into()],
        )?;
        Ok(())
    })?;

    let select_sql = build_select_sql(
        &inspected.qualified_name,
        &inspected.columns,
        &resolved_sort_keys,
    );
    let (total_rows, parts, next_part_id) = stream_query_to_parts(
        &select_sql,
        table_id,
        0,
        &inspected.columns,
        &inspected.arrow_schema,
        &sort_key_ordinals,
        !resolved_sort_keys.is_empty(),
    )?;

    insert_part_records(table_id, &parts)?;
    if parts.is_empty() {
        let tdir = crate::native_store::table_dir(table_id)?;
        if !tdir.exists() {
            std::fs::create_dir_all(&tdir)?;
            crate::native_store::schedule_remove_on_abort(tdir);
        }
    }
    Spi::connect_mut(|client| -> Result<()> {
        client.update(
            "UPDATE lamina.tables SET row_count = $1 WHERE id = $2",
            None,
            &[total_rows.into(), table_id.into()],
        )?;
        client.update(
            "INSERT INTO lamina.sync_state
                (table_id, pending_inserts, needs_rebuild, next_part_id, last_reconciled_at)
             VALUES ($1, 0, false, $2, now())",
            None,
            &[table_id.into(), next_part_id.into()],
        )?;
        Ok(())
    })?;

    reconcile::attach_source_triggers(&inspected.qualified_name, table_id)?;
    crate::fdw::auto_create_foreign_table_if_unoccupied(destination, &inspected.columns)?;
    Ok(total_rows)
}

/// Append all rows from a schema-compatible heap table `source` as new Format v2 part(s)
/// on `destination`, then apply `cleanup` (`'drop'`, `'truncate'`, or `'keep'`).
pub(crate) fn append(source: pg_sys::Oid, destination: &str, cleanup: &str) -> Result<i64> {
    require_read_committed()?;
    if !matches!(cleanup, "drop" | "truncate" | "keep") {
        return Err(format!(
            "invalid cleanup mode '{cleanup}'; expected 'drop', 'truncate', or 'keep'"
        )
        .into());
    }

    let inspected = schema::lock_and_inspect_source(source)?;
    // Preserve canonical lock order (`source -> lamina.tables -> lamina.sync_state`) by taking
    // `FOR UPDATE` on `lamina.tables` before checking `source_relid`, `partition_by`, schema,
    // or running cleanup.
    let (table_id, expected_cols, sort_keys, source_relid, dest_source_name, partition_by) =
        Spi::connect_mut(|client| -> Result<_> {
            let mut rows = client.update(
                "SELECT id, source_schema::text, sort_keys, source_relid, format_version, source_name, partition_by
                 FROM lamina.tables
                 WHERE name = $1
                 FOR UPDATE",
                None,
                &[destination.into()],
            )?;
            let row = rows
                .next()
                .ok_or_else(|| format!("lamina v2 table '{destination}' not found"))?;
            let format_version = row.get::<i32>(5)?.unwrap_or(0);
            if format_version != 2 {
                if format_version == 1 {
                    return Err(reconcile::format_v1_table_error(destination).into());
                }
                return Err(format!("lamina v2 table '{destination}' not found").into());
            }
            let id = row.get::<i64>(1)?.ok_or("missing table id")?;
            let schema_str = row
                .get::<String>(2)?
                .ok_or("missing source_schema on destination table")?;
            let sort_keys = row.get::<Vec<String>>(3)?.unwrap_or_default();
            let source_relid = row.get::<pg_sys::Oid>(4)?;
            let dest_source_name = row.get::<String>(6)?.unwrap_or_default();
            let partition_by = row.get::<String>(7)?;
            let val: serde_json::Value = serde_json::from_str(&schema_str)?;
            let cols = schema::source_schema_from_json(&val)?;
            Ok((
                id,
                cols,
                sort_keys,
                source_relid,
                dest_source_name,
                partition_by,
            ))
        })?;

    if source_relid == Some(inspected.oid) {
        if dest_source_name == inspected.qualified_name {
            return Err(format!(
                "cannot append linked source heap table '{}' to its own lamina table '{destination}'",
                inspected.qualified_name
            )
            .into());
        }
        return Err(format!(
            "destination table '{destination}' has stale source_relid={} resolving to '{}' instead of '{}' (common after pg_dump/pg_restore); delete the row from lamina.tables and re-convert",
            inspected.oid.to_u32(),
            inspected.qualified_name,
            dest_source_name
        )
        .into());
    }
    if source_relid.is_some()
        && !dest_source_name.starts_with("parquet:")
        && inspected.qualified_name == dest_source_name
    {
        return Err(format!(
            "cannot append linked source heap table '{}' to its own lamina table '{destination}'",
            inspected.qualified_name
        )
        .into());
    }

    let next_part_id = reconcile::lock_and_get_next_part_id(table_id)?;

    schema::validate_matching_schema(&expected_cols, &inspected.columns)?;

    let sort_key_ordinals: Vec<usize> = sort_keys
        .iter()
        .map(|k| {
            inspected
                .arrow_schema
                .index_of(k)
                .map_err(|e| format!("sort key '{k}' missing in schema: {e}"))
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let select_sql = build_select_sql(&inspected.qualified_name, &inspected.columns, &sort_keys);
    let (added_rows, new_next_part_id, new_rel_paths) =
        if let Some(ref part_expr_sql) = partition_by {
            let pexpr = crate::partition::parse_partition_expr(part_expr_sql, &inspected.columns)?;
            let (added_rows, parts, new_next_part_id) =
                crate::partition::stream_query_to_parts_partitioned(
                    &select_sql,
                    table_id,
                    next_part_id,
                    &inspected.columns,
                    &inspected.arrow_schema,
                    &sort_key_ordinals,
                    !sort_keys.is_empty(),
                    Some(&pexpr),
                )?;
            let rels: Vec<String> = parts.iter().map(|p| p.record.rel_path.clone()).collect();
            crate::partition::insert_part_records_partitioned(table_id, &parts, true)?;
            (added_rows, new_next_part_id, rels)
        } else {
            let (added_rows, parts, new_next_part_id) = stream_query_to_parts(
                &select_sql,
                table_id,
                next_part_id,
                &inspected.columns,
                &inspected.arrow_schema,
                &sort_key_ordinals,
                !sort_keys.is_empty(),
            )?;
            let rels: Vec<String> = parts.iter().map(|p| p.rel_path.clone()).collect();
            insert_part_records_typed(table_id, &parts, true)?;
            (added_rows, new_next_part_id, rels)
        };

    Spi::connect_mut(|client| -> Result<()> {
        client.update(
            "UPDATE lamina.tables SET row_count = row_count + $1 WHERE id = $2",
            None,
            &[added_rows.into(), table_id.into()],
        )?;
        client.update(
            "UPDATE lamina.sync_state SET next_part_id = $1, last_reconciled_at = now() WHERE table_id = $2",
            None,
            &[new_next_part_id.into(), table_id.into()],
        )?;
        Ok(())
    })?;

    match cleanup {
        "drop" => Spi::run(&format!("DROP TABLE {}", inspected.qualified_name))?,
        "truncate" => Spi::run(&format!("TRUNCATE TABLE {}", inspected.qualified_name))?,
        "keep" => {}
        _ => unreachable!(),
    }

    crate::partition::on_base_rows_appended(table_id, &new_rel_paths);
    Ok(added_rows)
}
