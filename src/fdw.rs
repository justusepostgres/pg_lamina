//! `lamina_fdw` PostgreSQL Foreign Data Wrapper (`R3` typed SQL & BI compatibility + `R4` `EXPLAIN`).
//!
//! Executes directly in-process over Format v2 `PartReader`s with `QueryTablePin`,
//! column projection pruning, `NativePred` granule/PK/zone-map/bloom pruning,
//! streaming per-granule `TupleTableSlot` conversion, `MemoryContextCallback` abort
//! safety, and `SecCtxGuard::enter_superuser()` scoped strictly to `lamina.*` catalog
//! lookups so non-superuser roles with standard PostgreSQL `GRANT SELECT` can query
//! and `EXPLAIN` foreign tables without superuser privileges.

use std::{
    cell::Cell,
    collections::HashMap,
    ffi::{CStr, CString},
    sync::Arc,
};

use arrow::{
    array::{
        Array, BooleanArray, Date32Array, Float64Array, Int16Array, Int32Array, Int64Array,
        StringArray, TimestampMicrosecondArray,
    },
    record_batch::RecordBatch,
};
use pgrx::{pg_sys, prelude::*, PgRelation};
use serde::{Deserialize, Serialize};

use crate::{
    convert::{
        self,
        schema::{identifier, source_schema_from_json, SourceColumn},
        Result,
    },
    exec_v2::{
        filter::{attach_dict_like_masks, attach_token_like_masks, prune_granules_native},
        plan::{parse_like_pattern, CmpOp, NativePred},
        ExecPath, ExecStats,
    },
    format_v2::{index::KeyValue, reader::PartReader, ColType, ColTypeExt},
    native_store::QueryTablePin,
    provider_v2::V2TableDesc,
    reconcile::SecCtxGuard,
};

const PG_DATE_EPOCH_OFFSET_DAYS: i32 = 10_957;
const PG_TS_EPOCH_OFFSET_USECS: i64 = 946_684_800_000_000;
const POSIX_COLLATION_OID_RAW: u32 = 951;

thread_local! {
    static ACTIVE_FDW_SCANS: Cell<usize> = const { Cell::new(0) };
}

struct ActiveFdwScanGuard;

impl ActiveFdwScanGuard {
    fn enter() -> Self {
        ACTIVE_FDW_SCANS.with(|c| c.set(c.get() + 1));
        Self
    }
}

impl Drop for ActiveFdwScanGuard {
    fn drop(&mut self) {
        let remaining = ACTIVE_FDW_SCANS.with(|c| {
            let next = c.get().saturating_sub(1);
            c.set(next);
            next
        });
        if remaining == 0 && !crate::bgworker::is_native_engine_process() {
            crate::format_v2::raw::clear_bin_file_cache();
        }
    }
}

struct RelationCloseGuard(pg_sys::Relation, pg_sys::LOCKMODE);

impl Drop for RelationCloseGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe {
                pg_sys::relation_close(self.0, self.1);
            }
        }
    }
}

struct MemCtxGuard(pg_sys::MemoryContext);

impl MemCtxGuard {
    unsafe fn switch_to(ctx: pg_sys::MemoryContext) -> Self {
        Self(pg_sys::MemoryContextSwitchTo(ctx))
    }
}

impl Drop for MemCtxGuard {
    fn drop(&mut self) {
        unsafe {
            pg_sys::MemoryContextSwitchTo(self.0);
        }
    }
}

pub(crate) fn build_fdw_routine() -> PgBox<pg_sys::FdwRoutine, pgrx::AllocatedByRust> {
    unsafe {
        let mut routine = PgBox::<pg_sys::FdwRoutine>::alloc_node(pg_sys::NodeTag::T_FdwRoutine);
        routine.GetForeignRelSize = Some(lamina_get_foreign_rel_size);
        routine.GetForeignPaths = Some(lamina_get_foreign_paths);
        routine.GetForeignPlan = Some(lamina_get_foreign_plan);
        routine.BeginForeignScan = Some(lamina_begin_foreign_scan);
        routine.IterateForeignScan = Some(lamina_iterate_foreign_scan);
        routine.ReScanForeignScan = Some(lamina_rescan_foreign_scan);
        routine.EndForeignScan = Some(lamina_end_foreign_scan);
        routine.ExplainForeignScan = Some(lamina_explain_foreign_scan);
        routine
    }
}

pub(crate) fn parse_fdw_options(
    options: Option<Vec<Option<String>>>,
) -> std::result::Result<Vec<(String, String)>, String> {
    let mut parsed = Vec::new();
    for item in options.unwrap_or_default() {
        let raw = item.ok_or_else(|| "FDW option cannot be NULL".to_owned())?;
        let (k, v) = raw
            .split_once('=')
            .ok_or_else(|| format!("malformed FDW option \"{raw}\""))?;
        parsed.push((k.to_owned(), v.to_owned()));
    }
    Ok(parsed)
}

pub(crate) fn raise_fdw_error(msg: &str) -> ! {
    if msg.starts_with("permission denied") {
        pgrx::ereport!(
            pgrx::PgLogLevel::ERROR,
            pgrx::PgSqlErrorCode::ERRCODE_INSUFFICIENT_PRIVILEGE,
            "{}",
            msg
        );
    }
    pgrx::error!("{msg}")
}

pub(crate) fn validate_fdw_options(
    options: Option<Vec<Option<String>>>,
    catalog: pg_sys::Oid,
) -> std::result::Result<(), String> {
    let _ = validate_fdw_options_inner(options, catalog)?;
    Ok(())
}

fn validate_fdw_options_inner(
    options: Option<Vec<Option<String>>>,
    catalog: pg_sys::Oid,
) -> std::result::Result<Option<String>, String> {
    let opts = parse_fdw_options(options)?;
    if catalog == pg_sys::ForeignTableRelationId {
        let mut table_name: Option<String> = None;
        for (k, v) in opts {
            match k.as_str() {
                "table_name" => {
                    if table_name.is_some() {
                        return Err("option \"table_name\" provided more than once".into());
                    }
                    if v.trim().is_empty() {
                        return Err("option \"table_name\" must not be empty".into());
                    }
                    table_name = Some(v);
                }
                _ => return Err(format!("invalid option \"{k}\"")),
            }
        }
        let Some(tname) = table_name else {
            return Err("lamina_fdw requires option \"table_name\"".into());
        };
        Ok(Some(tname))
    } else {
        if let Some((k, _)) = opts.into_iter().next() {
            return Err(format!("invalid option \"{k}\""));
        }
        Ok(None)
    }
}

pub(crate) fn validate_fdw_options_and_access(
    options: Option<Vec<Option<String>>>,
    catalog: pg_sys::Oid,
) -> std::result::Result<(), String> {
    if let Some(table_name) = validate_fdw_options_inner(options, catalog)? {
        let caller_uid = unsafe { pg_sys::GetUserId() };
        verify_lamina_table_access(&table_name, caller_uid, None)?;
    }
    Ok(())
}

fn quote_literal(val: &str) -> String {
    if val.contains('\\') {
        let escaped = val.replace('\\', "\\\\").replace('\'', "''");
        format!("E'{escaped}'")
    } else {
        format!("'{}'", val.replace('\'', "''"))
    }
}

fn format_column_defs(columns: &[SourceColumn]) -> Result<Vec<String>> {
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
    Ok(col_defs)
}

fn fallback_columns_from_parts(table_id: i64) -> Result<Vec<SourceColumn>> {
    let rel_path: Option<String> = Spi::connect(|client| {
        let mut rows = client.select(
            "SELECT rel_path FROM lamina.parts WHERE table_id = $1 ORDER BY part_id LIMIT 1",
            None,
            &[table_id.into()],
        )?;
        Ok::<_, Box<dyn std::error::Error>>(rows.next().and_then(|r| r.get::<String>(1).ok()?))
    })?;
    let Some(rel_path) = rel_path else {
        return Err("missing source_schema and parts on lamina table".into());
    };
    let dir = crate::native_store::resolve_part_dir(&rel_path)?;
    let reader = PartReader::open(&dir)?;
    let mut cols = Vec::with_capacity(reader.meta().columns.len());
    for cm in &reader.meta().columns {
        let dt = cm.col_type.to_arrow();
        cols.push(SourceColumn {
            name: cm.name.clone(),
            type_oid: cm.pg_oid,
            arrow_type: convert::schema::arrow_type_name(&dt)?.to_owned(),
            attnum: None,
            atttypmod: None,
        });
    }
    Ok(cols)
}

pub(crate) fn create_foreign_table(
    lamina_table: &str,
    foreign_table: &str,
    schema_name: &str,
) -> Result<String> {
    if lamina_table.trim().is_empty() {
        return Err("lamina_table cannot be empty".into());
    }
    if foreign_table.trim().is_empty() {
        return Err("foreign_table cannot be empty".into());
    }
    if schema_name.trim().is_empty() {
        return Err("schema_name cannot be empty".into());
    }
    if schema_name == "pg_catalog" || schema_name.starts_with("pg_toast") {
        return Err(format!("cannot create foreign table in system schema '{schema_name}'").into());
    }

    let schema_exists = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = $1)",
        &[schema_name.into()],
    )?
    .unwrap_or(false);
    if !schema_exists {
        return Err(format!("schema \"{schema_name}\" does not exist").into());
    }

    let (table_id, source_schema_json): (i64, Option<String>) = Spi::connect(|client| {
        let mut rows = client.select(
            "SELECT id, source_schema::text FROM lamina.tables WHERE name = $1 AND format_version = 2",
            None,
            &[lamina_table.into()],
        )?;
        let Some(row) = rows.next() else {
            return Err(format!("lamina v2 table '{lamina_table}' not found").into());
        };
        let id = row.get::<i64>(1)?.ok_or("missing table id")?;
        let schema = row.get::<String>(2)?;
        Ok::<_, Box<dyn std::error::Error>>((id, schema))
    })?;

    let columns = match source_schema_json {
        Some(raw) => {
            let val: serde_json::Value = serde_json::from_str(&raw)?;
            source_schema_from_json(&val)?
        }
        None => fallback_columns_from_parts(table_id)?,
    };
    if columns.is_empty() {
        return Err(format!("lamina table '{lamina_table}' has no columns").into());
    }

    let rel_exists = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (
            SELECT 1 FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = $2
         )",
        &[schema_name.into(), foreign_table.into()],
    )?
    .unwrap_or(false);
    if rel_exists {
        return Err(format!("relation \"{schema_name}.{foreign_table}\" already exists").into());
    }

    let col_defs = format_column_defs(&columns)?;
    let ddl = format!(
        "CREATE FOREIGN TABLE {}.{} ({}) SERVER lamina_server OPTIONS (table_name {})",
        identifier(schema_name),
        identifier(foreign_table),
        col_defs.join(", "),
        quote_literal(lamina_table),
    );
    Spi::run(&ddl)?;
    Ok(format!("{schema_name}.{foreign_table}"))
}

pub(crate) fn auto_create_foreign_table_if_unoccupied(
    lamina_table: &str,
    columns: &[SourceColumn],
) -> Result<()> {
    if columns.is_empty() {
        return Ok(());
    }
    let server_exists = Spi::get_one::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_foreign_server WHERE srvname = 'lamina_server')",
    )?
    .unwrap_or(false);
    if !server_exists {
        return Ok(());
    }
    let public_exists = Spi::get_one::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = 'public')",
    )?
    .unwrap_or(false);
    if !public_exists {
        return Ok(());
    }
    let rel_exists = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (
            SELECT 1 FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'public' AND c.relname = $1
         )",
        &[lamina_table.into()],
    )?
    .unwrap_or(false);
    if rel_exists {
        return Ok(());
    }
    let col_defs = format_column_defs(columns)?;
    let ddl = format!(
        "CREATE FOREIGN TABLE {}.{} ({}) SERVER lamina_server OPTIONS (table_name {})",
        identifier("public"),
        identifier(lamina_table),
        col_defs.join(", "),
        quote_literal(lamina_table),
    );
    Spi::run(&ddl)?;
    Ok(())
}

pub(crate) fn col_type_for_oid(oid: u32) -> std::result::Result<ColType, String> {
    let dt = convert::schema::field_type(oid).map_err(|e| e.to_string())?;
    ColType::from_arrow(&dt)
}

#[derive(Clone, Debug)]
struct ForeignColMeta {
    attnum: i16,
    attidx: usize,
    name: String,
    type_oid: u32,
    atttypmod: i32,
    attcollation: pg_sys::Oid,
    col_type: ColType,
}

#[derive(Clone, Debug)]
struct LaminaColMeta {
    idx: usize,
    name: String,
    col_type: ColType,
    pg_oid: Option<u32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ValidatedCol {
    lamina_idx: usize,
    col_type: ColType,
    ft_type_oid: u32,
    bpchar_mismatch: bool,
}

#[derive(Serialize, Deserialize)]
struct FdwPlanPrivate {
    table_name: String,
    projected_attnums: Vec<i16>,
}

unsafe fn list_len(list: *const pg_sys::List) -> usize {
    if list.is_null() {
        0
    } else {
        (*list).length.max(0) as usize
    }
}

unsafe fn list_nth_ptr(list: *const pg_sys::List, idx: usize) -> *mut std::ffi::c_void {
    debug_assert!(idx < list_len(list));
    (*(*list).elements.add(idx)).ptr_value
}

unsafe fn extract_table_name_from_relid(relid: pg_sys::Oid) -> std::result::Result<String, String> {
    let ft = pg_sys::GetForeignTable(relid);
    if ft.is_null() {
        return Err(format!("relation {relid:?} is not a foreign table"));
    }
    let opts = (*ft).options;
    let n = list_len(opts);
    for i in 0..n {
        let def = list_nth_ptr(opts, i) as *mut pg_sys::DefElem;
        if def.is_null() || (*def).defname.is_null() {
            continue;
        }
        let key = CStr::from_ptr((*def).defname).to_string_lossy();
        if key == "table_name" {
            let val_ptr = pg_sys::defGetString(def);
            if val_ptr.is_null() {
                return Err("option \"table_name\" cannot be NULL".into());
            }
            let val = CStr::from_ptr(val_ptr).to_string_lossy().into_owned();
            if val.trim().is_empty() {
                return Err("option \"table_name\" must not be empty".into());
            }
            return Ok(val);
        }
    }
    Err("foreign table is missing required option \"table_name\"".into())
}

unsafe fn inspect_foreign_table_cols(
    relid: pg_sys::Oid,
) -> std::result::Result<(usize, pg_sys::Oid, Vec<ForeignColMeta>), String> {
    let lockmode = pg_sys::AccessShareLock as pg_sys::LOCKMODE;
    let rel_ptr = pg_sys::relation_open(relid, lockmode);
    let _guard = RelationCloseGuard(rel_ptr, lockmode);
    let ft_owner = (*(*rel_ptr).rd_rel).relowner;
    let rel = PgRelation::from_pg(rel_ptr);
    let tupdesc = rel.tuple_desc();
    let natts = tupdesc.len();
    let mut cols = Vec::new();
    for attr in tupdesc.iter() {
        if attr.attisdropped || attr.attnum <= 0 {
            continue;
        }
        let name = pgrx::name_data_to_str(&attr.attname).to_owned();
        let type_oid = attr.atttypid.to_u32();
        let col_type = col_type_for_oid(type_oid)?;
        cols.push(ForeignColMeta {
            attnum: attr.attnum,
            attidx: (attr.attnum - 1) as usize,
            name,
            type_oid,
            atttypmod: attr.atttypmod,
            attcollation: attr.attcollation,
            col_type,
        });
    }
    Ok((natts, ft_owner, cols))
}

unsafe fn inspect_open_relation_cols(
    rel_ptr: pg_sys::Relation,
) -> std::result::Result<(usize, pg_sys::Oid, Vec<ForeignColMeta>), String> {
    let ft_owner = (*(*rel_ptr).rd_rel).relowner;
    let rel = PgRelation::from_pg(rel_ptr);
    let tupdesc = rel.tuple_desc();
    let natts = tupdesc.len();
    let mut cols = Vec::new();
    for attr in tupdesc.iter() {
        if attr.attisdropped || attr.attnum <= 0 {
            continue;
        }
        let name = pgrx::name_data_to_str(&attr.attname).to_owned();
        let type_oid = attr.atttypid.to_u32();
        let col_type = col_type_for_oid(type_oid)?;
        cols.push(ForeignColMeta {
            attnum: attr.attnum,
            attidx: (attr.attnum - 1) as usize,
            name,
            type_oid,
            atttypmod: attr.atttypmod,
            attcollation: attr.attcollation,
            col_type,
        });
    }
    Ok((natts, ft_owner, cols))
}

/// Verify that `owner_uid` (the foreign table's owner `pg_class.relowner`, or current user
/// during `CREATE/ALTER FOREIGN TABLE`) is authorized to read `table_name`.
///
/// Superusers are always authorized. Non-superusers must hold `SELECT` privilege on either:
/// 1) the backing heap relation `lamina.tables.source_relid`, or
/// 2) a superuser-owned `lamina_fdw` foreign table bound to `table_name` whose exposed
///    columns cover `required_cols`.
fn verify_lamina_table_access(
    table_name: &str,
    owner_uid: pg_sys::Oid,
    required_cols: Option<&[String]>,
) -> std::result::Result<(), String> {
    if owner_uid == pg_sys::InvalidOid {
        return Err(format!(
            "permission denied for lamina table \"{table_name}\""
        ));
    }
    if unsafe { pg_sys::superuser_arg(owner_uid) } {
        return Ok(());
    }

    let _sec = unsafe { SecCtxGuard::enter_superuser() };
    let _snap = crate::convert::TransactionSnapshotGuard::ensure_active();
    let allowed: bool = Spi::connect(|client| {
        let has_tbl = client
            .select(
                "SELECT pg_catalog.to_regclass('lamina.tables') IS NOT NULL",
                None,
                &[],
            )?
            .next()
            .and_then(|r| r.get::<bool>(1).ok().flatten())
            .unwrap_or(false);
        if !has_tbl {
            return Ok::<bool, Box<dyn std::error::Error>>(false);
        }

        let mut src_rows = client.select(
            "SELECT
                CASE WHEN t.source_relid IS NOT NULL
                          AND EXISTS (SELECT 1 FROM pg_catalog.pg_class c WHERE c.oid = t.source_relid)
                     THEN pg_catalog.has_table_privilege($2::oid, t.source_relid, 'SELECT')
                     ELSE false
                END AS has_src_priv
             FROM lamina.tables t
             WHERE t.name = $1 AND t.format_version = 2",
            None,
            &[table_name.into(), owner_uid.into()],
        )?;
        let Some(src_row) = src_rows.next() else {
            return Ok(false);
        };
        if src_row.get::<bool>(1)?.unwrap_or(false) {
            return Ok(true);
        }

        let ft_ok = match required_cols {
            Some(cols) => {
                let col_vec: Vec<String> = cols.to_vec();
                client
                    .select(
                        "SELECT EXISTS (
                            SELECT 1
                            FROM pg_catalog.pg_foreign_table ft
                            JOIN pg_catalog.pg_foreign_server fs ON fs.oid = ft.ftserver
                            JOIN pg_catalog.pg_foreign_data_wrapper fdw ON fdw.oid = fs.srvfdw
                            JOIN pg_catalog.pg_class c ON c.oid = ft.ftrelid
                            JOIN pg_catalog.pg_roles r ON r.oid = c.relowner
                            WHERE fdw.fdwname = 'lamina_fdw'
                              AND r.rolsuper
                              AND c.relkind = 'f'
                              AND ('table_name=' || $1) = ANY (ft.ftoptions)
                              AND pg_catalog.has_table_privilege($2::oid, c.oid, 'SELECT')
                              AND NOT EXISTS (
                                  SELECT 1
                                  FROM pg_catalog.unnest($3::text[]) AS req(col_name)
                                  WHERE NOT EXISTS (
                                      SELECT 1
                                      FROM pg_catalog.pg_attribute a
                                      WHERE a.attrelid = c.oid
                                        AND NOT a.attisdropped
                                        AND a.attnum > 0
                                        AND a.attname = req.col_name
                                  )
                              )
                        )",
                        None,
                        &[table_name.into(), owner_uid.into(), col_vec.into()],
                    )?
                    .next()
                    .and_then(|r| r.get::<bool>(1).ok().flatten())
                    .unwrap_or(false)
            }
            None => client
                .select(
                    "SELECT EXISTS (
                        SELECT 1
                        FROM pg_catalog.pg_foreign_table ft
                        JOIN pg_catalog.pg_foreign_server fs ON fs.oid = ft.ftserver
                        JOIN pg_catalog.pg_foreign_data_wrapper fdw ON fdw.oid = fs.srvfdw
                        JOIN pg_catalog.pg_class c ON c.oid = ft.ftrelid
                        JOIN pg_catalog.pg_roles r ON r.oid = c.relowner
                        WHERE fdw.fdwname = 'lamina_fdw'
                          AND r.rolsuper
                          AND c.relkind = 'f'
                          AND ('table_name=' || $1) = ANY (ft.ftoptions)
                          AND pg_catalog.has_table_privilege($2::oid, c.oid, 'SELECT')
                    )",
                    None,
                    &[table_name.into(), owner_uid.into()],
                )?
                .next()
                .and_then(|r| r.get::<bool>(1).ok().flatten())
                .unwrap_or(false),
        };
        Ok(ft_ok)
    })
    .map_err(|e| e.to_string())?;

    if allowed {
        Ok(())
    } else {
        Err(format!(
            "permission denied for lamina table \"{table_name}\""
        ))
    }
}

fn validate_foreign_cols(
    table_name: &str,
    ft_cols: &[ForeignColMeta],
    lamina_cols: &[LaminaColMeta],
) -> std::result::Result<HashMap<i16, ValidatedCol>, String> {
    let by_name: HashMap<&str, &LaminaColMeta> =
        lamina_cols.iter().map(|c| (c.name.as_str(), c)).collect();
    let mut attnum_map = HashMap::with_capacity(ft_cols.len());
    for fc in ft_cols {
        let Some(lc) = by_name.get(fc.name.as_str()) else {
            return Err(format!(
                "column \"{}\" does not exist in lamina table \"{}\"",
                fc.name, table_name
            ));
        };
        if fc.col_type != lc.col_type {
            return Err(format!(
                "column \"{}\" type (oid {}) is incompatible with lamina column type ({:?})",
                fc.name, fc.type_oid, lc.col_type
            ));
        }
        let bpchar_mismatch = lc
            .pg_oid
            .is_some_and(|lc_oid| (fc.type_oid == 1042) != (lc_oid == 1042));
        attnum_map.insert(
            fc.attnum,
            ValidatedCol {
                lamina_idx: lc.idx,
                col_type: lc.col_type,
                ft_type_oid: fc.type_oid,
                bpchar_mismatch,
            },
        );
    }
    Ok(attnum_map)
}

fn resolve_lamina_meta_for_planner(
    table_name: &str,
) -> std::result::Result<(u64, Vec<LaminaColMeta>), String> {
    let _sec = unsafe { SecCtxGuard::enter_superuser() };
    let (table_id, row_count, source_schema_json): (i64, u64, Option<String>) =
        Spi::connect(|client| {
            let mut rows = client.select(
                "SELECT id, row_count, source_schema::text
                 FROM lamina.tables
                 WHERE name = $1 AND format_version = 2",
                None,
                &[table_name.into()],
            )?;
            let Some(row) = rows.next() else {
                return Err(format!("lamina v2 table '{table_name}' not found").into());
            };
            let id = row.get::<i64>(1)?.ok_or("missing table id")?;
            let rc = row.get::<i64>(2)?.unwrap_or(0).max(0) as u64;
            let schema = row.get::<String>(3)?;
            Ok::<_, Box<dyn std::error::Error>>((id, rc, schema))
        })
        .map_err(|e| e.to_string())?;

    let cols = match source_schema_json {
        Some(raw) => {
            let val: serde_json::Value = serde_json::from_str(&raw).map_err(|e| e.to_string())?;
            source_schema_from_json(&val).map_err(|e| e.to_string())?
        }
        None => fallback_columns_from_parts(table_id).map_err(|e| e.to_string())?,
    };
    let lamina_cols = lamina_cols_from_source_cols(&cols)?;
    Ok((row_count, lamina_cols))
}

#[pg_guard]
unsafe extern "C-unwind" fn fdw_numeric_out_call(
    fcinfo: pg_sys::FunctionCallInfo,
) -> pg_sys::Datum {
    pg_sys::numeric_out(fcinfo)
}

#[pg_guard]
unsafe extern "C-unwind" fn lamina_get_foreign_rel_size(
    root: *mut pg_sys::PlannerInfo,
    baserel: *mut pg_sys::RelOptInfo,
    foreigntableid: pg_sys::Oid,
) {
    let table_name =
        extract_table_name_from_relid(foreigntableid).unwrap_or_else(|e| raise_fdw_error(&e));
    let (_, ft_owner, ft_cols) =
        inspect_foreign_table_cols(foreigntableid).unwrap_or_else(|e| raise_fdw_error(&e));
    let req_cols: Vec<String> = ft_cols.iter().map(|c| c.name.clone()).collect();
    verify_lamina_table_access(&table_name, ft_owner, Some(&req_cols))
        .unwrap_or_else(|e| raise_fdw_error(&e));
    let (row_count, lamina_cols) =
        resolve_lamina_meta_for_planner(&table_name).unwrap_or_else(|e| raise_fdw_error(&e));
    validate_foreign_cols(&table_name, &ft_cols, &lamina_cols)
        .unwrap_or_else(|e| raise_fdw_error(&e));

    (*baserel).tuples = row_count as f64;
    (*baserel).pages = ((row_count / 100).max(1)) as u32;
    if row_count == 0 {
        (*baserel).rows = 0.0;
    } else {
        let sel = pg_sys::clauselist_selectivity(
            root,
            (*baserel).baserestrictinfo,
            0,
            pg_sys::JoinType::JOIN_INNER,
            std::ptr::null_mut(),
        );
        (*baserel).rows = ((row_count as f64) * sel).clamp(1.0, row_count as f64);
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn lamina_get_foreign_paths(
    root: *mut pg_sys::PlannerInfo,
    baserel: *mut pg_sys::RelOptInfo,
    _foreigntableid: pg_sys::Oid,
) {
    let startup_cost = 10.0;
    let total_cost = startup_cost + (*baserel).rows * 0.01;

    #[cfg(feature = "pg17")]
    let path = pg_sys::create_foreignscan_path(
        root,
        baserel,
        std::ptr::null_mut(),
        (*baserel).rows,
        startup_cost,
        total_cost,
        std::ptr::null_mut(),
        std::ptr::null_mut(),
        std::ptr::null_mut(),
        std::ptr::null_mut(),
        std::ptr::null_mut(),
    );
    #[cfg(not(feature = "pg17"))]
    let path = pg_sys::create_foreignscan_path(
        root,
        baserel,
        std::ptr::null_mut(),
        (*baserel).rows,
        0,
        startup_cost,
        total_cost,
        std::ptr::null_mut(),
        std::ptr::null_mut(),
        std::ptr::null_mut(),
        std::ptr::null_mut(),
        std::ptr::null_mut(),
    );

    pg_sys::add_path(baserel, path.cast());
}

#[pg_guard]
unsafe extern "C-unwind" fn lamina_get_foreign_plan(
    _root: *mut pg_sys::PlannerInfo,
    baserel: *mut pg_sys::RelOptInfo,
    foreigntableid: pg_sys::Oid,
    _best_path: *mut pg_sys::ForeignPath,
    tlist: *mut pg_sys::List,
    scan_clauses: *mut pg_sys::List,
    outer_plan: *mut pg_sys::Plan,
) -> *mut pg_sys::ForeignScan {
    let table_name =
        extract_table_name_from_relid(foreigntableid).unwrap_or_else(|e| raise_fdw_error(&e));
    let (_, _, ft_cols) =
        inspect_foreign_table_cols(foreigntableid).unwrap_or_else(|e| raise_fdw_error(&e));

    let qpqual = pg_sys::extract_actual_clauses(scan_clauses, false);

    let mut attrs_used: *mut pg_sys::Bitmapset = std::ptr::null_mut();
    if !(*baserel).reltarget.is_null() {
        pg_sys::pull_varattnos(
            (*(*baserel).reltarget).exprs.cast(),
            (*baserel).relid,
            &mut attrs_used,
        );
    }
    pg_sys::pull_varattnos(qpqual.cast(), (*baserel).relid, &mut attrs_used);

    let whole_row = pg_sys::bms_is_member(-pg_sys::FirstLowInvalidHeapAttributeNumber, attrs_used);
    let projected_attnums: Vec<i16> = if whole_row {
        ft_cols.iter().map(|c| c.attnum).collect()
    } else {
        ft_cols
            .iter()
            .filter(|c| {
                pg_sys::bms_is_member(
                    (c.attnum as i32) - pg_sys::FirstLowInvalidHeapAttributeNumber,
                    attrs_used,
                )
            })
            .map(|c| c.attnum)
            .collect()
    };
    if !attrs_used.is_null() {
        pg_sys::bms_free(attrs_used);
    }

    let priv_json = serde_json::to_string(&FdwPlanPrivate {
        table_name,
        projected_attnums,
    })
    .unwrap_or_else(|e| pgrx::error!("serialize fdw_private: {e}"));
    let priv_cstr = CString::new(priv_json).unwrap_or_else(|e| pgrx::error!("{e}"));
    let priv_pg_str = pg_sys::makeString(pg_sys::pstrdup(priv_cstr.as_ptr()));
    let fdw_private = pg_sys::lappend(std::ptr::null_mut(), priv_pg_str.cast());

    pg_sys::make_foreignscan(
        tlist,
        qpqual,
        (*baserel).relid,
        std::ptr::null_mut(),
        fdw_private,
        std::ptr::null_mut(),
        std::ptr::null_mut(),
        outer_plan,
    )
}

unsafe fn unwrap_relabel(mut expr: *mut pg_sys::Expr) -> *mut pg_sys::Expr {
    while !expr.is_null() && (*(expr as *mut pg_sys::Node)).type_ == pg_sys::NodeTag::T_RelabelType
    {
        let relabel = &*(expr as *const pg_sys::RelabelType);
        if relabel.arg.is_null() {
            break;
        }
        let arg_type = pg_sys::exprType(relabel.arg.cast());
        if (relabel.resulttype == pg_sys::BPCHAROID) != (arg_type == pg_sys::BPCHAROID) {
            break;
        }
        expr = relabel.arg;
    }
    expr
}

unsafe fn extract_var_attnum(
    expr: *mut pg_sys::Expr,
    scan_relid: pg_sys::Index,
) -> Option<(i16, pg_sys::Oid)> {
    let inner = unwrap_relabel(expr);
    if inner.is_null() || (*(inner as *mut pg_sys::Node)).type_ != pg_sys::NodeTag::T_Var {
        return None;
    }
    let var = &*(inner as *const pg_sys::Var);
    if var.varlevelsup == 0 && var.varno == scan_relid as i32 && var.varattno > 0 {
        Some((var.varattno, var.vartype))
    } else {
        None
    }
}

#[derive(Clone, Copy)]
struct LowerParamOpts {
    param_list_info: pg_sys::ParamListInfo,
    econtext: *mut pg_sys::ExprContext,
    param_exec_len: usize,
    allow_param_exec: bool,
    speculative_param_fetch: bool,
}

unsafe fn extract_const_or_param_datum(
    expr: *mut pg_sys::Expr,
    opts: LowerParamOpts,
) -> Option<(pg_sys::Oid, bool, pg_sys::Datum)> {
    let inner = unwrap_relabel(expr);
    if inner.is_null() {
        return None;
    }
    let tag = (*(inner as *mut pg_sys::Node)).type_;
    if tag == pg_sys::NodeTag::T_Const {
        let c = &*(inner as *const pg_sys::Const);
        Some((c.consttype, c.constisnull, c.constvalue))
    } else if tag == pg_sys::NodeTag::T_Param {
        let p = &*(inner as *const pg_sys::Param);
        if p.paramkind == pg_sys::ParamKind::PARAM_EXTERN && !opts.param_list_info.is_null() {
            let pli = &*opts.param_list_info;
            if p.paramid >= 1 && p.paramid <= pli.numParams {
                let mut prm = pg_sys::ParamExternData {
                    value: pg_sys::Datum::from(0usize),
                    isnull: true,
                    pflags: 0,
                    ptype: pg_sys::InvalidOid,
                };
                if let Some(fetch_fn) = pli.paramFetch {
                    let fetched = fetch_fn(
                        opts.param_list_info,
                        p.paramid,
                        opts.speculative_param_fetch,
                        &mut prm,
                    );
                    if fetched.is_null() {
                        return None;
                    }
                    prm = *fetched;
                } else {
                    prm = *pli.params.as_ptr().add((p.paramid - 1) as usize);
                }
                if prm.ptype != pg_sys::InvalidOid {
                    return Some((prm.ptype, prm.isnull, prm.value));
                }
            }
        } else if p.paramkind == pg_sys::ParamKind::PARAM_EXEC
            && opts.allow_param_exec
            && !opts.econtext.is_null()
        {
            let exec_vals = (*opts.econtext).ecxt_param_exec_vals;
            if !exec_vals.is_null() && p.paramid >= 0 && (p.paramid as usize) < opts.param_exec_len
            {
                let prm = &*exec_vals.add(p.paramid as usize);
                if prm.execPlan.is_null() {
                    return Some((p.paramtype, prm.isnull, prm.value));
                }
            }
        }
        None
    } else {
        None
    }
}

unsafe fn datum_to_string(datum: pg_sys::Datum) -> Option<String> {
    let ptr = pg_sys::DatumGetPointer(datum) as *mut pg_sys::varlena;
    if ptr.is_null() {
        return None;
    }
    let packed = pg_sys::pg_detoast_datum_packed(ptr);
    if packed.is_null() {
        return None;
    }
    let cstr = pg_sys::text_to_cstring(packed.cast());
    if cstr.is_null() {
        if packed != ptr {
            pg_sys::pfree(packed.cast());
        }
        return None;
    }
    let s = CStr::from_ptr(cstr).to_string_lossy().into_owned();
    pg_sys::pfree(cstr.cast());
    if packed != ptr {
        pg_sys::pfree(packed.cast());
    }
    Some(s)
}

unsafe fn datum_to_key_value(
    type_oid: pg_sys::Oid,
    datum: pg_sys::Datum,
    target_col_type: ColType,
) -> Option<KeyValue> {
    let oid_u32 = type_oid.to_u32();
    match target_col_type {
        ColType::Bool => (oid_u32 == 16).then(|| KeyValue::Bool(pg_sys::DatumGetBool(datum))),
        ColType::I16 => match oid_u32 {
            21 => Some(KeyValue::I16(pg_sys::DatumGetInt16(datum))),
            23 => i16::try_from(pg_sys::DatumGetInt32(datum))
                .ok()
                .map(KeyValue::I16),
            20 => i16::try_from(pg_sys::DatumGetInt64(datum))
                .ok()
                .map(KeyValue::I16),
            _ => None,
        },
        ColType::I32 => match oid_u32 {
            21 => Some(KeyValue::I32(pg_sys::DatumGetInt16(datum) as i32)),
            23 => Some(KeyValue::I32(pg_sys::DatumGetInt32(datum))),
            20 => i32::try_from(pg_sys::DatumGetInt64(datum))
                .ok()
                .map(KeyValue::I32),
            _ => None,
        },
        ColType::I64 => match oid_u32 {
            21 => Some(KeyValue::I64(pg_sys::DatumGetInt16(datum) as i64)),
            23 => Some(KeyValue::I64(pg_sys::DatumGetInt32(datum) as i64)),
            20 => Some(KeyValue::I64(pg_sys::DatumGetInt64(datum))),
            _ => None,
        },
        ColType::F64 => match oid_u32 {
            701 => Some(KeyValue::F64(pg_sys::DatumGetFloat8(datum))),
            700 => Some(KeyValue::F64(pg_sys::DatumGetFloat4(datum) as f64)),
            21 => Some(KeyValue::F64(pg_sys::DatumGetInt16(datum) as f64)),
            23 => Some(KeyValue::F64(pg_sys::DatumGetInt32(datum) as f64)),
            20 => Some(KeyValue::F64(pg_sys::DatumGetInt64(datum) as f64)),
            _ => None,
        },
        ColType::Date32 => {
            if oid_u32 == 1082 {
                pg_sys::DatumGetDateADT(datum)
                    .checked_add(PG_DATE_EPOCH_OFFSET_DAYS)
                    .map(KeyValue::Date32)
            } else {
                None
            }
        }
        ColType::TsMicro => {
            if oid_u32 == 1114 {
                pg_sys::DatumGetTimestamp(datum)
                    .checked_add(PG_TS_EPOCH_OFFSET_USECS)
                    .map(KeyValue::TsMicro)
            } else {
                None
            }
        }
        ColType::Utf8 => match oid_u32 {
            25 | 1042 | 1043 => datum_to_string(datum).map(KeyValue::Utf8),
            _ => None,
        },
    }
}

unsafe fn get_catalog_opname(opno: pg_sys::Oid) -> Option<String> {
    let tup = pg_sys::SearchSysCache1(
        pg_sys::SysCacheIdentifier::OPEROID as std::ffi::c_int,
        pg_sys::ObjectIdGetDatum(opno),
    );
    if tup.is_null() {
        return None;
    }
    let out = if !(*tup).t_data.is_null() {
        let opform = ((*tup).t_data as *const u8).add((*(*tup).t_data).t_hoff as usize)
            as pg_sys::Form_pg_operator;
        if (*opform).oprnamespace == pg_sys::Oid::from(pg_sys::PG_CATALOG_NAMESPACE) {
            Some(pgrx::name_data_to_str(&(*opform).oprname).to_owned())
        } else {
            None
        }
    } else {
        None
    };
    pg_sys::ReleaseSysCache(tup);
    out
}

fn flip_cmp_op(op: CmpOp) -> CmpOp {
    match op {
        CmpOp::Eq => CmpOp::Eq,
        CmpOp::Neq => CmpOp::Neq,
        CmpOp::Lt => CmpOp::Gt,
        CmpOp::LtEq => CmpOp::GtEq,
        CmpOp::Gt => CmpOp::Lt,
        CmpOp::GtEq => CmpOp::LtEq,
    }
}

fn is_c_or_posix_collation(coll: pg_sys::Oid) -> bool {
    coll == pg_sys::C_COLLATION_OID || coll == pg_sys::Oid::from(POSIX_COLLATION_OID_RAW)
}

unsafe fn is_deterministic_collation(coll: pg_sys::Oid) -> bool {
    coll != pg_sys::InvalidOid && pg_sys::get_collation_isdeterministic(coll)
}

unsafe fn lower_expr(
    expr: *mut pg_sys::Expr,
    scan_relid: pg_sys::Index,
    attnum_map: &HashMap<i16, ValidatedCol>,
    opts: LowerParamOpts,
) -> (Option<NativePred>, bool) {
    let expr = unwrap_relabel(expr);
    if expr.is_null() {
        return (None, false);
    }
    let tag = (*(expr as *mut pg_sys::Node)).type_;
    match tag {
        pg_sys::NodeTag::T_Var => {
            if let Some((attnum, _)) = extract_var_attnum(expr, scan_relid) {
                if let Some(&vc) = attnum_map.get(&attnum) {
                    if vc.col_type == ColType::Bool && !vc.bpchar_mismatch {
                        return (
                            Some(NativePred::Cmp {
                                col: vc.lamina_idx,
                                op: CmpOp::Eq,
                                val: KeyValue::Bool(true),
                            }),
                            true,
                        );
                    }
                }
            }
            (None, false)
        }
        pg_sys::NodeTag::T_NullTest => {
            let nt = &*(expr as *const pg_sys::NullTest);
            if let Some((attnum, _)) = extract_var_attnum(nt.arg, scan_relid) {
                if let Some(&vc) = attnum_map.get(&attnum) {
                    if vc.bpchar_mismatch {
                        return (None, false);
                    }
                    let negated = nt.nulltesttype == pg_sys::NullTestType::IS_NOT_NULL;
                    return (
                        Some(NativePred::IsNull {
                            col: vc.lamina_idx,
                            negated,
                        }),
                        true,
                    );
                }
            }
            (None, false)
        }
        pg_sys::NodeTag::T_BooleanTest => {
            let bt = &*(expr as *const pg_sys::BooleanTest);
            if let Some((attnum, _)) = extract_var_attnum(bt.arg, scan_relid) {
                if let Some(&vc) = attnum_map.get(&attnum) {
                    if vc.col_type == ColType::Bool && !vc.bpchar_mismatch {
                        let col_idx = vc.lamina_idx;
                        let pred = match bt.booltesttype {
                            pg_sys::BoolTestType::IS_TRUE => NativePred::Cmp {
                                col: col_idx,
                                op: CmpOp::Eq,
                                val: KeyValue::Bool(true),
                            },
                            pg_sys::BoolTestType::IS_FALSE => NativePred::Cmp {
                                col: col_idx,
                                op: CmpOp::Eq,
                                val: KeyValue::Bool(false),
                            },
                            pg_sys::BoolTestType::IS_UNKNOWN => NativePred::IsNull {
                                col: col_idx,
                                negated: false,
                            },
                            pg_sys::BoolTestType::IS_NOT_UNKNOWN => NativePred::IsNull {
                                col: col_idx,
                                negated: true,
                            },
                            pg_sys::BoolTestType::IS_NOT_TRUE => NativePred::Or(
                                Box::new(NativePred::IsNull {
                                    col: col_idx,
                                    negated: false,
                                }),
                                Box::new(NativePred::Cmp {
                                    col: col_idx,
                                    op: CmpOp::Eq,
                                    val: KeyValue::Bool(false),
                                }),
                            ),
                            pg_sys::BoolTestType::IS_NOT_FALSE => NativePred::Or(
                                Box::new(NativePred::IsNull {
                                    col: col_idx,
                                    negated: false,
                                }),
                                Box::new(NativePred::Cmp {
                                    col: col_idx,
                                    op: CmpOp::Eq,
                                    val: KeyValue::Bool(true),
                                }),
                            ),
                            _ => return (None, false),
                        };
                        return (Some(pred), true);
                    }
                }
            }
            (None, false)
        }
        pg_sys::NodeTag::T_BoolExpr => {
            let be = &*(expr as *const pg_sys::BoolExpr);
            let n = list_len(be.args);
            match be.boolop {
                pg_sys::BoolExprType::AND_EXPR => {
                    let mut combined: Option<NativePred> = None;
                    let mut all_exact = true;
                    for i in 0..n {
                        let arg = list_nth_ptr(be.args, i) as *mut pg_sys::Expr;
                        let (sub, exact) = lower_expr(arg, scan_relid, attnum_map, opts);
                        if !exact {
                            all_exact = false;
                        }
                        if let Some(p) = sub {
                            combined = Some(match combined {
                                None => p,
                                Some(acc) => NativePred::And(Box::new(acc), Box::new(p)),
                            });
                        }
                    }
                    (combined, all_exact)
                }
                pg_sys::BoolExprType::OR_EXPR => {
                    if n == 0 {
                        return (None, false);
                    }
                    let mut combined: Option<NativePred> = None;
                    let mut all_exact = true;
                    for i in 0..n {
                        let arg = list_nth_ptr(be.args, i) as *mut pg_sys::Expr;
                        let (sub, exact) = lower_expr(arg, scan_relid, attnum_map, opts);
                        let Some(p) = sub else {
                            return (None, false);
                        };
                        if !exact {
                            all_exact = false;
                        }
                        combined = Some(match combined {
                            None => p,
                            Some(acc) => NativePred::Or(Box::new(acc), Box::new(p)),
                        });
                    }
                    (combined, all_exact)
                }
                pg_sys::BoolExprType::NOT_EXPR => {
                    if n != 1 {
                        return (None, false);
                    }
                    let arg = list_nth_ptr(be.args, 0) as *mut pg_sys::Expr;
                    let (sub, exact) = lower_expr(arg, scan_relid, attnum_map, opts);
                    if exact {
                        if let Some(p) = sub {
                            if !matches!(p, NativePred::Unknown) {
                                return (Some(NativePred::Not(Box::new(p))), true);
                            }
                        }
                    }
                    (None, false)
                }
                _ => (None, false),
            }
        }
        pg_sys::NodeTag::T_OpExpr => {
            let op = &*(expr as *const pg_sys::OpExpr);
            if list_len(op.args) != 2 {
                return (None, false);
            }
            let lhs = list_nth_ptr(op.args, 0) as *mut pg_sys::Expr;
            let rhs = list_nth_ptr(op.args, 1) as *mut pg_sys::Expr;
            let Some(opname) = get_catalog_opname(op.opno) else {
                return (None, false);
            };

            if opname == "~~" || opname == "!~~" {
                let negated = opname == "!~~";
                let Some((attnum, _)) = extract_var_attnum(lhs, scan_relid) else {
                    return (None, false);
                };
                let Some(&vc) = attnum_map.get(&attnum) else {
                    return (None, false);
                };
                if vc.col_type != ColType::Utf8
                    || vc.bpchar_mismatch
                    || vc.ft_type_oid == 1042
                    || !is_deterministic_collation(op.inputcollid)
                {
                    return (None, false);
                }
                let Some((c_oid, isnull, datum)) = extract_const_or_param_datum(rhs, opts) else {
                    return (None, false);
                };
                if isnull || !matches!(c_oid.to_u32(), 25 | 1042 | 1043) {
                    return (None, false);
                }
                let Some(pat_str) = datum_to_string(datum) else {
                    return (None, false);
                };
                let Some(pattern) = parse_like_pattern(&pat_str) else {
                    return (None, false);
                };
                return (
                    Some(NativePred::Like {
                        col: vc.lamina_idx,
                        pattern,
                        negated,
                        dict_masks: None,
                    }),
                    true,
                );
            }

            let base_cmp = match opname.as_str() {
                "=" => CmpOp::Eq,
                "<>" => CmpOp::Neq,
                "<" => CmpOp::Lt,
                "<=" => CmpOp::LtEq,
                ">" => CmpOp::Gt,
                ">=" => CmpOp::GtEq,
                _ => return (None, false),
            };

            let (attnum, cmp_op, const_expr) =
                if let Some((attnum, _)) = extract_var_attnum(lhs, scan_relid) {
                    (attnum, base_cmp, rhs)
                } else if let Some((attnum, _)) = extract_var_attnum(rhs, scan_relid) {
                    (attnum, flip_cmp_op(base_cmp), lhs)
                } else {
                    return (None, false);
                };

            let Some(&vc) = attnum_map.get(&attnum) else {
                return (None, false);
            };
            if vc.bpchar_mismatch {
                return (None, false);
            }
            if vc.col_type == ColType::Utf8 {
                if matches!(cmp_op, CmpOp::Lt | CmpOp::LtEq | CmpOp::Gt | CmpOp::GtEq) {
                    if !is_c_or_posix_collation(op.inputcollid) {
                        return (None, false);
                    }
                } else if !is_deterministic_collation(op.inputcollid) {
                    return (None, false);
                }
            }
            let Some((c_oid, isnull, datum)) = extract_const_or_param_datum(const_expr, opts)
            else {
                return (None, false);
            };
            if isnull {
                return (None, false);
            }
            if vc.col_type == ColType::Utf8 && (c_oid.to_u32() == 1042) != (vc.ft_type_oid == 1042)
            {
                return (None, false);
            }
            let Some(val) = datum_to_key_value(c_oid, datum, vc.col_type) else {
                return (None, false);
            };
            (
                Some(NativePred::Cmp {
                    col: vc.lamina_idx,
                    op: cmp_op,
                    val,
                }),
                true,
            )
        }
        pg_sys::NodeTag::T_ScalarArrayOpExpr => {
            let saop = &*(expr as *const pg_sys::ScalarArrayOpExpr);
            if list_len(saop.args) != 2 {
                return (None, false);
            }
            let Some(opname) = get_catalog_opname(saop.opno) else {
                return (None, false);
            };
            let negated = match (saop.useOr, opname.as_str()) {
                (true, "=") => false,
                (false, "<>") => true,
                _ => return (None, false),
            };
            let lhs = list_nth_ptr(saop.args, 0) as *mut pg_sys::Expr;
            let rhs = unwrap_relabel(list_nth_ptr(saop.args, 1) as *mut pg_sys::Expr);
            let Some((attnum, _)) = extract_var_attnum(lhs, scan_relid) else {
                return (None, false);
            };
            let Some(&vc) = attnum_map.get(&attnum) else {
                return (None, false);
            };
            if vc.bpchar_mismatch {
                return (None, false);
            }
            if vc.col_type == ColType::Utf8 && !is_deterministic_collation(saop.inputcollid) {
                return (None, false);
            }
            if rhs.is_null() {
                return (None, false);
            }
            let rhs_tag = (*(rhs as *mut pg_sys::Node)).type_;
            let mut vals = Vec::new();
            let mut has_null = false;

            if rhs_tag == pg_sys::NodeTag::T_Const {
                let c = &*(rhs as *const pg_sys::Const);
                if c.constisnull {
                    return (None, false);
                }
                let elem_type = pg_sys::get_element_type(c.consttype);
                if elem_type == pg_sys::InvalidOid {
                    return (None, false);
                }
                if vc.col_type == ColType::Utf8
                    && (elem_type.to_u32() == 1042) != (vc.ft_type_oid == 1042)
                {
                    return (None, false);
                }
                let raw_arr_ptr = pg_sys::DatumGetPointer(c.constvalue);
                if raw_arr_ptr.is_null() {
                    return (None, false);
                }
                let arr_ptr = pg_sys::pg_detoast_datum(raw_arr_ptr.cast());
                if arr_ptr.is_null() {
                    return (None, false);
                }
                let mut elmlen: pg_sys::int16 = 0;
                let mut elmbyval = false;
                let mut elmalign: std::ffi::c_char = 0;
                pg_sys::get_typlenbyvalalign(elem_type, &mut elmlen, &mut elmbyval, &mut elmalign);
                let mut elems: *mut pg_sys::Datum = std::ptr::null_mut();
                let mut nulls: *mut bool = std::ptr::null_mut();
                let mut nelems: std::ffi::c_int = 0;
                pg_sys::deconstruct_array(
                    arr_ptr.cast(),
                    elem_type,
                    elmlen as std::ffi::c_int,
                    elmbyval,
                    elmalign,
                    &mut elems,
                    &mut nulls,
                    &mut nelems,
                );
                let mut ok = true;
                for i in 0..(nelems.max(0) as usize) {
                    if !nulls.is_null() && *nulls.add(i) {
                        has_null = true;
                    } else if let Some(kv) =
                        datum_to_key_value(elem_type, *elems.add(i), vc.col_type)
                    {
                        vals.push(kv);
                    } else {
                        ok = false;
                        break;
                    }
                }
                if !elems.is_null() {
                    pg_sys::pfree(elems.cast());
                }
                if !nulls.is_null() {
                    pg_sys::pfree(nulls.cast());
                }
                if arr_ptr != raw_arr_ptr.cast() {
                    pg_sys::pfree(arr_ptr.cast());
                }
                if !ok {
                    return (None, false);
                }
            } else if rhs_tag == pg_sys::NodeTag::T_ArrayExpr {
                let arr = &*(rhs as *const pg_sys::ArrayExpr);
                if arr.multidims {
                    return (None, false);
                }
                let m = list_len(arr.elements);
                for i in 0..m {
                    let elem = list_nth_ptr(arr.elements, i) as *mut pg_sys::Expr;
                    let Some((e_oid, isnull, datum)) = extract_const_or_param_datum(elem, opts)
                    else {
                        return (None, false);
                    };
                    if isnull {
                        has_null = true;
                    } else if vc.col_type == ColType::Utf8
                        && (e_oid.to_u32() == 1042) != (vc.ft_type_oid == 1042)
                    {
                        return (None, false);
                    } else if let Some(kv) = datum_to_key_value(e_oid, datum, vc.col_type) {
                        vals.push(kv);
                    } else {
                        return (None, false);
                    }
                }
            } else {
                return (None, false);
            }

            (
                Some(NativePred::InList {
                    col: vc.lamina_idx,
                    vals,
                    negated,
                    has_null,
                }),
                true,
            )
        }
        _ => (None, false),
    }
}

unsafe fn expr_may_have_param_exec(expr: *mut pg_sys::Expr) -> bool {
    if expr.is_null() {
        return false;
    }
    let tag = (*(expr as *mut pg_sys::Node)).type_;
    match tag {
        pg_sys::NodeTag::T_Var | pg_sys::NodeTag::T_Const => false,
        pg_sys::NodeTag::T_Param => {
            let p = &*(expr as *const pg_sys::Param);
            p.paramkind == pg_sys::ParamKind::PARAM_EXEC
        }
        pg_sys::NodeTag::T_RelabelType => {
            let r = &*(expr as *const pg_sys::RelabelType);
            expr_may_have_param_exec(r.arg)
        }
        pg_sys::NodeTag::T_NullTest => {
            let nt = &*(expr as *const pg_sys::NullTest);
            expr_may_have_param_exec(nt.arg)
        }
        pg_sys::NodeTag::T_BooleanTest => {
            let bt = &*(expr as *const pg_sys::BooleanTest);
            expr_may_have_param_exec(bt.arg)
        }
        pg_sys::NodeTag::T_OpExpr => {
            let op = &*(expr as *const pg_sys::OpExpr);
            qual_has_param_exec(op.args)
        }
        pg_sys::NodeTag::T_FuncExpr => {
            let fe = &*(expr as *const pg_sys::FuncExpr);
            qual_has_param_exec(fe.args)
        }
        pg_sys::NodeTag::T_BoolExpr => {
            let be = &*(expr as *const pg_sys::BoolExpr);
            qual_has_param_exec(be.args)
        }
        pg_sys::NodeTag::T_ScalarArrayOpExpr => {
            let saop = &*(expr as *const pg_sys::ScalarArrayOpExpr);
            qual_has_param_exec(saop.args)
        }
        pg_sys::NodeTag::T_ArrayExpr => {
            let arr = &*(expr as *const pg_sys::ArrayExpr);
            qual_has_param_exec(arr.elements)
        }
        _ => true,
    }
}

unsafe fn qual_has_param_exec(quals: *mut pg_sys::List) -> bool {
    let n = list_len(quals);
    for i in 0..n {
        let elem = list_nth_ptr(quals, i) as *mut pg_sys::Expr;
        if expr_may_have_param_exec(elem) {
            return true;
        }
    }
    false
}

unsafe fn get_catalog_proname(funcid: pg_sys::Oid) -> Option<String> {
    let tup = pg_sys::SearchSysCache1(
        pg_sys::SysCacheIdentifier::PROCOID as std::ffi::c_int,
        pg_sys::ObjectIdGetDatum(funcid),
    );
    if tup.is_null() {
        return None;
    }
    let out = if !(*tup).t_data.is_null() {
        let procform = ((*tup).t_data as *const u8).add((*(*tup).t_data).t_hoff as usize)
            as pg_sys::Form_pg_proc;
        if (*procform).pronamespace == pg_sys::Oid::from(pg_sys::PG_CATALOG_NAMESPACE) {
            Some(pgrx::name_data_to_str(&(*procform).proname).to_owned())
        } else {
            None
        }
    } else {
        None
    };
    pg_sys::ReleaseSysCache(tup);
    out
}

unsafe fn extract_var_attnum_through_date_cast(
    expr: *mut pg_sys::Expr,
    scan_relid: pg_sys::Index,
) -> Option<(i16, pg_sys::Oid)> {
    if let Some(res) = extract_var_attnum(expr, scan_relid) {
        return Some(res);
    }
    let inner = unwrap_relabel(expr);
    if inner.is_null() || (*(inner as *mut pg_sys::Node)).type_ != pg_sys::NodeTag::T_FuncExpr {
        return None;
    }
    let fe = &*(inner as *const pg_sys::FuncExpr);
    // Unwrap lossless `pg_catalog.timestamp(date)` casts (both implicit casts like
    // `date_trunc('month', date_col)` and explicit casts inlined from SQL `date_part(text, date)`).
    // Never unwrap `timestamptz` casts.
    if list_len(fe.args) == 1 && fe.funcresulttype.to_u32() == 1114 {
        if let Some(pname) = get_catalog_proname(fe.funcid) {
            if pname == "timestamp" {
                let arg0 = list_nth_ptr(fe.args, 0) as *mut pg_sys::Expr;
                if let Some((attnum, oid)) = extract_var_attnum(arg0, scan_relid) {
                    if oid.to_u32() == 1082 {
                        return Some((attnum, oid));
                    }
                }
            }
        }
    }
    None
}

unsafe fn extract_part_expr_pred_from_op(
    op: &pg_sys::OpExpr,
    scan_relid: pg_sys::Index,
    attnum_map: &HashMap<i16, ValidatedCol>,
    pexpr: &crate::partition::PartitionExpr,
    opts: LowerParamOpts,
) -> Option<crate::partition::PartExprPred> {
    if list_len(op.args) != 2 {
        return None;
    }
    let lhs = list_nth_ptr(op.args, 0) as *mut pg_sys::Expr;
    let rhs = list_nth_ptr(op.args, 1) as *mut pg_sys::Expr;
    let opname = get_catalog_opname(op.opno)?;
    let base_cmp = match opname.as_str() {
        "=" => CmpOp::Eq,
        "<>" => CmpOp::Neq,
        "<" => CmpOp::Lt,
        "<=" => CmpOp::LtEq,
        ">" => CmpOp::Gt,
        ">=" => CmpOp::GtEq,
        _ => return None,
    };

    let try_match_func =
        |f_expr: *mut pg_sys::Expr| -> Option<(crate::partition::PartitionExprKind, usize)> {
            let inner = unwrap_relabel(f_expr);
            if inner.is_null()
                || (*(inner as *mut pg_sys::Node)).type_ != pg_sys::NodeTag::T_FuncExpr
            {
                return None;
            }
            let fe = &*(inner as *const pg_sys::FuncExpr);
            let proname = get_catalog_proname(fe.funcid)?;
            let n = list_len(fe.args);
            match (proname.as_str(), n) {
                ("date_trunc", 2) => {
                    let unit_arg = list_nth_ptr(fe.args, 0) as *mut pg_sys::Expr;
                    let (u_oid, u_null, u_datum) = extract_const_or_param_datum(unit_arg, opts)?;
                    if u_null || !matches!(u_oid.to_u32(), 25 | 1042 | 1043) {
                        return None;
                    }
                    let unit_s = datum_to_string(u_datum)?;
                    let unit = match unit_s.trim().to_ascii_lowercase().as_str() {
                        "year" | "years" => crate::partition::TruncUnit::Year,
                        "month" | "months" => crate::partition::TruncUnit::Month,
                        "day" | "days" => crate::partition::TruncUnit::Day,
                        _ => return None,
                    };
                    let col_arg = list_nth_ptr(fe.args, 1) as *mut pg_sys::Expr;
                    let (attnum, _) = extract_var_attnum_through_date_cast(col_arg, scan_relid)?;
                    let vc = attnum_map.get(&attnum)?;
                    Some((
                        crate::partition::PartitionExprKind::DateTrunc(unit),
                        vc.lamina_idx,
                    ))
                }
                ("date_part" | "extract", 2) => {
                    let field_arg = list_nth_ptr(fe.args, 0) as *mut pg_sys::Expr;
                    let (f_oid, f_null, f_datum) = extract_const_or_param_datum(field_arg, opts)?;
                    if f_null || !matches!(f_oid.to_u32(), 25 | 1042 | 1043) {
                        return None;
                    }
                    let field_s = datum_to_string(f_datum)?;
                    if !field_s.trim().eq_ignore_ascii_case("year") {
                        return None;
                    }
                    let col_arg = list_nth_ptr(fe.args, 1) as *mut pg_sys::Expr;
                    let (attnum, _) = extract_var_attnum_through_date_cast(col_arg, scan_relid)?;
                    let vc = attnum_map.get(&attnum)?;
                    Some((crate::partition::PartitionExprKind::ToYear, vc.lamina_idx))
                }
                _ => None,
            }
        };

    let ((kind, col_idx), cmp_op, const_expr) = if let Some(m) = try_match_func(lhs) {
        (m, base_cmp, rhs)
    } else if let Some(m) = try_match_func(rhs) {
        (m, flip_cmp_op(base_cmp), lhs)
    } else {
        return None;
    };

    if kind != pexpr.kind || col_idx != pexpr.col_idx {
        return None;
    }

    let (c_oid, isnull, datum) = extract_const_or_param_datum(const_expr, opts)?;
    if isnull {
        return None;
    }
    let val = match kind {
        crate::partition::PartitionExprKind::DateTrunc(_) => match c_oid.to_u32() {
            1114 => datum_to_key_value(c_oid, datum, ColType::TsMicro)?,
            1082 => {
                let KeyValue::Date32(d) = datum_to_key_value(c_oid, datum, ColType::Date32)? else {
                    return None;
                };
                KeyValue::TsMicro((d as i64).checked_mul(86_400_000_000)?)
            }
            25 | 1042 | 1043 => {
                let s = datum_to_string(datum)?;
                let us = crate::exec_v2::generic::time::parse_timestamp(&s)?;
                KeyValue::TsMicro(us)
            }
            _ => return None,
        },
        crate::partition::PartitionExprKind::ToYear
        | crate::partition::PartitionExprKind::ToYYYYMM
        | crate::partition::PartitionExprKind::ToYYYYMMDD => match c_oid.to_u32() {
            20 | 21 | 23 => datum_to_key_value(c_oid, datum, ColType::I64)?,
            701 => {
                let f = pg_sys::DatumGetFloat8(datum);
                if f.is_finite() && f.fract() == 0.0 && f >= i64::MIN as f64 && f <= i64::MAX as f64
                {
                    KeyValue::I64(f as i64)
                } else {
                    return None;
                }
            }
            1700 => {
                if pg_sys::DatumGetPointer(datum).is_null() {
                    return None;
                }
                let out_datum = pg_sys::DirectFunctionCall1Coll(
                    Some(fdw_numeric_out_call),
                    pg_sys::InvalidOid,
                    datum,
                );
                let cptr = pg_sys::DatumGetPointer(out_datum) as *mut std::ffi::c_char;
                if cptr.is_null() {
                    return None;
                }
                let s = CStr::from_ptr(cptr).to_string_lossy().into_owned();
                pg_sys::pfree(cptr.cast());
                let trimmed = s.trim();
                let int_str = trimmed.strip_suffix(".0").unwrap_or(trimmed);
                let v = int_str.parse::<i64>().ok()?;
                KeyValue::I64(v)
            }
            25 | 1042 | 1043 => {
                let s = datum_to_string(datum)?;
                let v = s.trim().parse::<i64>().ok()?;
                KeyValue::I64(v)
            }
            _ => return None,
        },
        crate::partition::PartitionExprKind::Column => return None,
    };

    Some(crate::partition::PartExprPred {
        kind,
        col_idx,
        op: cmp_op,
        val,
    })
}

unsafe fn extract_part_expr_preds_for_fdw(
    quals: *mut pg_sys::List,
    scan_relid: pg_sys::Index,
    attnum_map: &HashMap<i16, ValidatedCol>,
    pexpr: &crate::partition::PartitionExpr,
    opts: LowerParamOpts,
) -> Vec<crate::partition::PartExprPred> {
    let mut out = Vec::new();
    let n = list_len(quals);
    for i in 0..n {
        let expr = unwrap_relabel(list_nth_ptr(quals, i) as *mut pg_sys::Expr);
        if expr.is_null() {
            continue;
        }
        if (*(expr as *mut pg_sys::Node)).type_ == pg_sys::NodeTag::T_OpExpr {
            let op = &*(expr as *const pg_sys::OpExpr);
            if let Some(ep) =
                extract_part_expr_pred_from_op(op, scan_relid, attnum_map, pexpr, opts)
            {
                out.push(ep);
            }
        }
    }
    out
}

unsafe fn lower_qual_list(
    quals: *mut pg_sys::List,
    scan_relid: pg_sys::Index,
    attnum_map: &HashMap<i16, ValidatedCol>,
    opts: LowerParamOpts,
) -> (Option<NativePred>, bool) {
    let n = list_len(quals);
    let mut combined: Option<NativePred> = None;
    let mut all_exact = true;
    for i in 0..n {
        let expr = list_nth_ptr(quals, i) as *mut pg_sys::Expr;
        let (sub, exact) = lower_expr(expr, scan_relid, attnum_map, opts);
        if !exact {
            all_exact = false;
        }
        if let Some(p) = sub {
            combined = Some(match combined {
                None => p,
                Some(acc) => NativePred::And(Box::new(acc), Box::new(p)),
            });
        }
    }
    (combined, all_exact)
}

#[derive(Clone, Copy)]
struct ProjectedCol {
    ft_attidx: usize,
    batch_col_idx: usize,
    type_oid: u32,
    atttypmod: i32,
    attcollation: pg_sys::Oid,
}

#[derive(Clone, Copy)]
struct SurvivingGranule {
    part_idx: usize,
    granule_idx: usize,
    row_count: usize,
}

struct LaminaFdwScanState {
    _active_guard: ActiveFdwScanGuard,
    natts: usize,
    projected_cols: Vec<ProjectedCol>,
    lamina_proj_indices: Vec<usize>,
    desc: Arc<V2TableDesc>,
    attnum_map: HashMap<i16, ValidatedCol>,
    scan_relid: pg_sys::Index,
    plan_qual: *mut pg_sys::List,
    param_exec_len: usize,
    all_quals_lowered: bool,
    surviving: Vec<SurvivingGranule>,
    cur_granule_pos: usize,
    cur_batch: Option<RecordBatch>,
    cur_row: usize,
    stats: ExecStats,
    projection_used: Option<String>,
    per_tuple_cxt: pg_sys::MemoryContext,
    // Declared last so pins drop after `desc` / `ActiveFdwScanGuard` cleanup.
    _pins: Vec<QueryTablePin>,
}

fn collect_pred_col_names(
    pred: &NativePred,
    cols: &[SourceColumn],
    out: &mut std::collections::BTreeSet<String>,
) {
    match pred {
        NativePred::Unknown => {}
        NativePred::And(l, r) | NativePred::Or(l, r) => {
            collect_pred_col_names(l, cols, out);
            collect_pred_col_names(r, cols, out);
        }
        NativePred::Not(inner) => collect_pred_col_names(inner, cols, out),
        NativePred::Cmp { col, .. }
        | NativePred::Between { col, .. }
        | NativePred::InList { col, .. }
        | NativePred::IsNull { col, .. }
        | NativePred::Like { col, .. } => {
            if let Some(c) = cols.get(*col) {
                out.insert(c.name.to_ascii_lowercase());
            }
        }
    }
}

unsafe fn extract_plan_private(node: *mut pg_sys::ForeignScanState) -> FdwPlanPrivate {
    let fscan = (*node).ss.ps.plan as *mut pg_sys::ForeignScan;
    let priv_list = (*fscan).fdw_private;
    if list_len(priv_list) == 0 {
        pgrx::error!("lamina_fdw: missing fdw_private");
    }
    let str_node = list_nth_ptr(priv_list, 0) as *const pg_sys::String;
    let json_str = CStr::from_ptr((*str_node).sval).to_string_lossy();
    serde_json::from_str(&json_str)
        .unwrap_or_else(|e| pgrx::error!("lamina_fdw: corrupt fdw_private: {e}"))
}

unsafe fn compute_pruning_for_parts(
    desc: &V2TableDesc,
    pred: Option<&mut NativePred>,
    all_quals_lowered: bool,
    projected_empty: bool,
    attach_full_dict: bool,
) -> std::result::Result<(Vec<SurvivingGranule>, ExecStats), String> {
    let parts_total = desc.total_parts();
    let granules_total = desc.total_granules();

    if projected_empty && pred.is_none() && all_quals_lowered {
        let mut surviving = Vec::with_capacity(granules_total);
        for (part_idx, part) in desc.parts.iter().enumerate() {
            let meta = part.meta();
            for granule_idx in 0..(meta.granule_count as usize) {
                let row_count = meta.granule_row_count(granule_idx);
                if row_count > 0 {
                    surviving.push(SurvivingGranule {
                        part_idx,
                        granule_idx,
                        row_count,
                    });
                }
            }
        }
        let stats = ExecStats {
            execution_path: ExecPath::MetadataOnly,
            mode: "fdw_metadata_only",
            parts_total,
            parts_pruned: parts_total,
            granules_total,
            granules_scanned: 0,
            granules_pruned: granules_total,
            rows_scanned: 0,
            peak_memory_bytes: 0,
            projection_used: None,
        };
        return Ok((surviving, stats));
    }

    if let Some(p) = pred {
        if attach_full_dict {
            attach_dict_like_masks(p, &desc.parts, crate::effective_query_workers())?;
        } else {
            attach_token_like_masks(p, &desc.parts, crate::effective_query_workers())?;
        }
        let mut surviving = Vec::new();
        let mut parts_pruned = desc.pruned_parts;
        let mut granules_scanned = 0usize;
        for (part_idx, part) in desc.parts.iter().enumerate() {
            let gran_list = prune_granules_native(part, Some(p))?;
            if gran_list.is_empty() {
                parts_pruned += 1;
            } else {
                granules_scanned += gran_list.len();
                let meta = part.meta();
                for granule_idx in gran_list {
                    let row_count = meta.granule_row_count(granule_idx);
                    if row_count > 0 {
                        surviving.push(SurvivingGranule {
                            part_idx,
                            granule_idx,
                            row_count,
                        });
                    }
                }
            }
        }
        let granules_pruned = granules_total.saturating_sub(granules_scanned);
        let execution_path = if all_quals_lowered {
            ExecPath::FastPath
        } else {
            ExecPath::Generic
        };
        let stats = ExecStats {
            execution_path,
            mode: "fdw_scan",
            parts_total,
            parts_pruned,
            granules_total,
            granules_scanned,
            granules_pruned,
            rows_scanned: 0,
            peak_memory_bytes: 0,
            projection_used: None,
        };
        Ok((surviving, stats))
    } else {
        let mut surviving = Vec::with_capacity(granules_total.saturating_sub(desc.pruned_granules));
        let mut granules_scanned = 0usize;
        for (part_idx, part) in desc.parts.iter().enumerate() {
            let meta = part.meta();
            granules_scanned += meta.granule_count as usize;
            for granule_idx in 0..(meta.granule_count as usize) {
                let row_count = meta.granule_row_count(granule_idx);
                if row_count > 0 {
                    surviving.push(SurvivingGranule {
                        part_idx,
                        granule_idx,
                        row_count,
                    });
                }
            }
        }
        let execution_path = if all_quals_lowered {
            ExecPath::FastPath
        } else {
            ExecPath::Generic
        };
        let stats = ExecStats {
            execution_path,
            mode: "fdw_scan",
            parts_total,
            parts_pruned: desc.pruned_parts,
            granules_total,
            granules_scanned,
            granules_pruned: desc.pruned_granules,
            rows_scanned: 0,
            peak_memory_bytes: 0,
            projection_used: None,
        };
        Ok((surviving, stats))
    }
}

fn lamina_cols_from_source_cols(
    cols: &[SourceColumn],
) -> std::result::Result<Vec<LaminaColMeta>, String> {
    cols.iter()
        .enumerate()
        .map(|(idx, c)| {
            let col_type = col_type_for_oid(c.type_oid)?;
            Ok(LaminaColMeta {
                idx,
                name: c.name.clone(),
                col_type,
                pg_oid: Some(c.type_oid),
            })
        })
        .collect()
}

unsafe fn build_scan_state(
    node: *mut pg_sys::ForeignScanState,
    attach_full_dict: bool,
    explain_only: bool,
) -> std::result::Result<LaminaFdwScanState, String> {
    let active_guard = ActiveFdwScanGuard::enter();
    let priv_data = extract_plan_private(node);
    let (natts, ft_owner, ft_cols) = inspect_open_relation_cols((*node).ss.ss_currentRelation)?;
    let req_cols: Vec<String> = ft_cols.iter().map(|c| c.name.clone()).collect();
    verify_lamina_table_access(&priv_data.table_name, ft_owner, Some(&req_cols))?;

    let (mut resolved, pins, lamina_cols) = {
        let _sec = SecCtxGuard::enter_superuser();
        let (resolved, pins) = crate::engine::pin_resolved_tables(&[priv_data.table_name.clone()])
            .map_err(|e| e.to_string())?;
        let cols = if !resolved[0].columns.is_empty() {
            lamina_cols_from_source_cols(&resolved[0].columns)?
        } else {
            let fb = match fallback_columns_from_parts(resolved[0].id) {
                Ok(c) => c,
                Err(e) => {
                    drop(pins);
                    return Err(e.to_string());
                }
            };
            lamina_cols_from_source_cols(&fb)?
        };
        (resolved, pins, cols)
    };

    let mut attnum_map = match validate_foreign_cols(&priv_data.table_name, &ft_cols, &lamina_cols)
    {
        Ok(m) => m,
        Err(e) => {
            drop(pins);
            return Err(e);
        }
    };

    let ft_by_attnum: HashMap<i16, &ForeignColMeta> =
        ft_cols.iter().map(|c| (c.attnum, c)).collect();
    let mut projected_cols = Vec::with_capacity(priv_data.projected_attnums.len());
    let mut lamina_proj_indices = Vec::with_capacity(priv_data.projected_attnums.len());
    for (batch_col_idx, &attnum) in priv_data.projected_attnums.iter().enumerate() {
        let Some(&fc) = ft_by_attnum.get(&attnum) else {
            drop(pins);
            return Err(format!("invalid projected attnum {attnum}"));
        };
        let Some(&vc) = attnum_map.get(&attnum) else {
            drop(pins);
            return Err(format!("missing mapping for attnum {attnum}"));
        };
        projected_cols.push(ProjectedCol {
            ft_attidx: fc.attidx,
            batch_col_idx,
            type_oid: fc.type_oid,
            atttypmod: fc.atttypmod,
            attcollation: fc.attcollation,
        });
        lamina_proj_indices.push(vc.lamina_idx);
    }

    let fscan = (*node).ss.ps.plan as *mut pg_sys::ForeignScan;
    let scan_relid = (*fscan).scan.scanrelid;
    let plan_qual = (*fscan).scan.plan.qual;
    let estate = (*node).ss.ps.state;
    let param_list_info = if !estate.is_null() {
        (*estate).es_param_list_info
    } else {
        std::ptr::null_mut()
    };
    let param_exec_len = if !estate.is_null() && !(*estate).es_plannedstmt.is_null() {
        list_len((*(*estate).es_plannedstmt).paramExecTypes)
    } else {
        0
    };
    let econtext = (*node).ss.ps.ps_ExprContext;
    let lower_opts = LowerParamOpts {
        param_list_info,
        econtext,
        param_exec_len,
        allow_param_exec: false,
        speculative_param_fetch: explain_only,
    };
    let (mut pred, mut all_quals_lowered) =
        lower_qual_list(plan_qual, scan_relid, &attnum_map, lower_opts);

    if let Some(ref part_by) = resolved[0].partition_by.clone() {
        if !resolved[0].parts.is_empty() && !qual_has_param_exec(plan_qual) {
            if let Ok(pexpr) = crate::partition::parse_partition_expr(part_by, &resolved[0].columns)
            {
                let expr_preds = extract_part_expr_preds_for_fdw(
                    plan_qual,
                    scan_relid,
                    &attnum_map,
                    &pexpr,
                    lower_opts,
                );
                if pred.is_some() || !expr_preds.is_empty() {
                    let (surv, pruned_parts, pruned_granules) =
                        crate::partition::prune_part_metas_fdw(
                            &resolved[0].parts,
                            &pexpr,
                            pred.as_ref(),
                            &expr_preds,
                        );
                    resolved[0].rel_paths = surv.iter().map(|p| p.rel_path.clone()).collect();
                    resolved[0].parts = surv;
                    resolved[0].pruned_parts = pruned_parts;
                    resolved[0].pruned_granules = pruned_granules;
                }
            }
        }
    }

    let base_sort_keys = {
        let _sec = SecCtxGuard::enter_superuser();
        Spi::connect(
            |client| -> std::result::Result<Vec<String>, pgrx::spi::Error> {
                let mut rows = client.select(
                    "SELECT sort_keys FROM lamina.tables WHERE id = $1",
                    None,
                    &[resolved[0].id.into()],
                )?;
                Ok(rows
                    .next()
                    .and_then(|r| r.get::<Vec<String>>(1).ok().flatten())
                    .unwrap_or_default())
            },
        )
        .unwrap_or_default()
    };
    let mut needed_col_names = std::collections::BTreeSet::new();
    for &attnum in &priv_data.projected_attnums {
        if let Some(vc) = attnum_map.get(&attnum) {
            if let Some(col) = resolved[0].columns.get(vc.lamina_idx) {
                needed_col_names.insert(col.name.to_ascii_lowercase());
            }
        }
    }
    if let Some(ref p) = pred {
        collect_pred_col_names(p, &resolved[0].columns, &mut needed_col_names);
    }
    let switched_to_proj = {
        let _sec = SecCtxGuard::enter_superuser();
        crate::projection::maybe_select_sorted_projection_for_fdw(
            &mut resolved[0],
            &needed_col_names,
            pred.as_ref(),
            &base_sort_keys,
        )
    };
    if switched_to_proj {
        let new_lamina_cols = match lamina_cols_from_source_cols(&resolved[0].columns) {
            Ok(c) => c,
            Err(e) => {
                drop(pins);
                return Err(e);
            }
        };
        let new_by_name: HashMap<String, usize> = new_lamina_cols
            .iter()
            .enumerate()
            .map(|(i, c)| (c.name.to_ascii_lowercase(), i))
            .collect();
        let mut remapped = HashMap::new();
        for (&attnum, &vc) in &attnum_map {
            if let Some(old_c) = lamina_cols.get(vc.lamina_idx) {
                if let Some(&new_idx) = new_by_name.get(&old_c.name.to_ascii_lowercase()) {
                    let mut nvc = vc;
                    nvc.lamina_idx = new_idx;
                    remapped.insert(attnum, nvc);
                }
            }
        }
        attnum_map = remapped;
        lamina_proj_indices.clear();
        for &attnum in &priv_data.projected_attnums {
            let Some(&vc) = attnum_map.get(&attnum) else {
                drop(pins);
                return Err(format!("missing remapped attnum {attnum}"));
            };
            lamina_proj_indices.push(vc.lamina_idx);
        }
        let (new_pred, new_all) = lower_qual_list(plan_qual, scan_relid, &attnum_map, lower_opts);
        pred = new_pred;
        all_quals_lowered = new_all;
    }

    let desc = {
        let _sec = SecCtxGuard::enter_superuser();
        let catalog = match crate::engine::build_in_process_catalog(&resolved) {
            Ok(cat) => cat,
            Err(e) => {
                drop(pins);
                return Err(e.to_string());
            }
        };
        let key = priv_data.table_name.to_ascii_lowercase();
        let Some(desc) = catalog.get(&key).cloned() else {
            drop(pins);
            return Err(format!(
                "lamina v2 table '{}' not found",
                priv_data.table_name
            ));
        };
        desc
    };

    let (surviving, mut stats) = compute_pruning_for_parts(
        &desc,
        pred.as_mut(),
        all_quals_lowered,
        projected_cols.is_empty(),
        attach_full_dict,
    )?;
    let projection_used = resolved[0].projection_used.clone();
    stats.projection_used = projection_used.clone();

    let query_cxt = (*(*node).ss.ps.state).es_query_cxt;
    let per_tuple_cxt = pg_sys::AllocSetContextCreateInternal(
        query_cxt,
        c"LaminaFdwTupleCxt".as_ptr(),
        pg_sys::ALLOCSET_SMALL_MINSIZE as usize,
        pg_sys::ALLOCSET_SMALL_INITSIZE as usize,
        pg_sys::ALLOCSET_SMALL_MAXSIZE as usize,
    );

    Ok(LaminaFdwScanState {
        _active_guard: active_guard,
        natts,
        projected_cols,
        lamina_proj_indices,
        desc,
        attnum_map,
        scan_relid,
        plan_qual,
        param_exec_len,
        all_quals_lowered,
        surviving,
        cur_granule_pos: 0,
        cur_batch: None,
        cur_row: 0,
        stats,
        projection_used,
        per_tuple_cxt,
        _pins: pins,
    })
}

#[pg_guard]
unsafe extern "C-unwind" fn fdw_scan_reset_callback(arg: *mut std::ffi::c_void) {
    if !arg.is_null() {
        let holder = Box::from_raw(arg as *mut Option<Box<LaminaFdwScanState>>);
        drop(holder);
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn lamina_begin_foreign_scan(
    node: *mut pg_sys::ForeignScanState,
    eflags: std::ffi::c_int,
) {
    let query_cxt = (*(*node).ss.ps.state).es_query_cxt;
    let holder_ptr = Box::into_raw(Box::new(None::<Box<LaminaFdwScanState>>));
    (*node).fdw_state = holder_ptr.cast();

    let cb = pg_sys::MemoryContextAllocZero(
        query_cxt,
        std::mem::size_of::<pg_sys::MemoryContextCallback>(),
    ) as *mut pg_sys::MemoryContextCallback;
    (*cb).func = Some(fdw_scan_reset_callback);
    (*cb).arg = holder_ptr.cast();
    pg_sys::MemoryContextRegisterResetCallback(query_cxt, cb);

    if (eflags & (pg_sys::EXEC_FLAG_EXPLAIN_ONLY as std::ffi::c_int)) != 0 {
        return;
    }

    let state = build_scan_state(node, true, false).unwrap_or_else(|e| raise_fdw_error(&e));
    *holder_ptr = Some(Box::new(state));
}

#[pg_guard]
unsafe extern "C-unwind" fn fdw_bpchar_call(fcinfo: pg_sys::FunctionCallInfo) -> pg_sys::Datum {
    pg_sys::bpchar(fcinfo)
}

#[pg_guard]
unsafe extern "C-unwind" fn fdw_varchar_call(fcinfo: pg_sys::FunctionCallInfo) -> pg_sys::Datum {
    pg_sys::varchar(fcinfo)
}

unsafe fn array_value_to_pg_datum(
    col: &dyn Array,
    row: usize,
    spec: ProjectedCol,
    per_tuple_cxt: pg_sys::MemoryContext,
) -> std::result::Result<pg_sys::Datum, String> {
    match spec.type_oid {
        16 => {
            let a = col
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or("expected BooleanArray")?;
            Ok(pg_sys::BoolGetDatum(a.value(row)))
        }
        21 => {
            let a = col
                .as_any()
                .downcast_ref::<Int16Array>()
                .ok_or("expected Int16Array")?;
            Ok(pg_sys::Int16GetDatum(a.value(row)))
        }
        23 => {
            let a = col
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or("expected Int32Array")?;
            Ok(pg_sys::Int32GetDatum(a.value(row)))
        }
        20 => {
            let a = col
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("expected Int64Array")?;
            Ok(pg_sys::Int64GetDatum(a.value(row)))
        }
        701 => {
            let a = col
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or("expected Float64Array")?;
            Ok(pg_sys::Float8GetDatum(a.value(row)))
        }
        1082 => {
            let a = col
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or("expected Date32Array")?;
            let pg_days = a
                .value(row)
                .checked_sub(PG_DATE_EPOCH_OFFSET_DAYS)
                .ok_or("date out of PostgreSQL range")?;
            Ok(pg_sys::DateADTGetDatum(pg_days))
        }
        1114 => {
            let a = col
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or("expected TimestampMicrosecondArray")?;
            let pg_usecs = a
                .value(row)
                .checked_sub(PG_TS_EPOCH_OFFSET_USECS)
                .ok_or("timestamp out of PostgreSQL range")?;
            Ok(pg_sys::TimestampGetDatum(pg_usecs))
        }
        25 | 1042 | 1043 => {
            let a = col
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or("expected StringArray")?;
            let s = a.value(row);
            let len_i32 = i32::try_from(s.len()).map_err(|_| "string exceeds i32 length")?;
            let _ctx = MemCtxGuard::switch_to(per_tuple_cxt);
            let txt = pg_sys::cstring_to_text_with_len(s.as_ptr().cast(), len_i32);
            let raw_datum = pg_sys::Datum::from(txt);
            if spec.type_oid == 1042 && spec.atttypmod > 4 {
                Ok(pg_sys::DirectFunctionCall3Coll(
                    Some(fdw_bpchar_call),
                    spec.attcollation,
                    raw_datum,
                    pg_sys::Int32GetDatum(spec.atttypmod),
                    pg_sys::BoolGetDatum(true),
                ))
            } else if spec.type_oid == 1043 && spec.atttypmod > 4 {
                Ok(pg_sys::DirectFunctionCall3Coll(
                    Some(fdw_varchar_call),
                    spec.attcollation,
                    raw_datum,
                    pg_sys::Int32GetDatum(spec.atttypmod),
                    pg_sys::BoolGetDatum(true),
                ))
            } else {
                Ok(raw_datum)
            }
        }
        other => Err(format!("unsupported PostgreSQL type OID {other}")),
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn lamina_iterate_foreign_scan(
    node: *mut pg_sys::ForeignScanState,
) -> *mut pg_sys::TupleTableSlot {
    let slot = (*node).ss.ss_ScanTupleSlot;
    pg_sys::ExecClearTuple(slot);

    if (*node).fdw_state.is_null() {
        return slot;
    }
    let holder = &mut *((*node).fdw_state as *mut Option<Box<LaminaFdwScanState>>);
    let Some(state) = holder.as_deref_mut() else {
        return slot;
    };

    pg_sys::MemoryContextReset(state.per_tuple_cxt);

    if state.projected_cols.is_empty() {
        while state.cur_granule_pos < state.surviving.len() {
            let g = state.surviving[state.cur_granule_pos];
            if state.cur_row < g.row_count {
                state.cur_row += 1;
                state.stats.rows_scanned += 1;
                if state.natts > 0 {
                    let values = std::slice::from_raw_parts_mut((*slot).tts_values, state.natts);
                    let isnull = std::slice::from_raw_parts_mut((*slot).tts_isnull, state.natts);
                    isnull.fill(true);
                    values.fill(pg_sys::Datum::from(0usize));
                }
                pg_sys::ExecStoreVirtualTuple(slot);
                return slot;
            }
            state.cur_granule_pos += 1;
            state.cur_row = 0;
        }
        return slot;
    }

    loop {
        if let Some(batch) = state.cur_batch.as_ref() {
            if state.cur_row < batch.num_rows() {
                let row = state.cur_row;
                state.cur_row += 1;
                state.stats.rows_scanned += 1;
                if state.natts > 0 {
                    let values = std::slice::from_raw_parts_mut((*slot).tts_values, state.natts);
                    let isnull = std::slice::from_raw_parts_mut((*slot).tts_isnull, state.natts);
                    isnull.fill(true);
                    values.fill(pg_sys::Datum::from(0usize));
                    for &spec in &state.projected_cols {
                        let arr = batch.column(spec.batch_col_idx);
                        if !arr.is_null(row) {
                            let datum = array_value_to_pg_datum(
                                arr.as_ref(),
                                row,
                                spec,
                                state.per_tuple_cxt,
                            )
                            .unwrap_or_else(|e| pgrx::error!("{e}"));
                            values[spec.ft_attidx] = datum;
                            isnull[spec.ft_attidx] = false;
                        }
                    }
                }
                pg_sys::ExecStoreVirtualTuple(slot);
                return slot;
            }
            state.cur_batch = None;
            state.cur_row = 0;
            state.cur_granule_pos += 1;
        }

        if state.cur_granule_pos >= state.surviving.len() {
            return slot;
        }
        let g = state.surviving[state.cur_granule_pos];
        let batch = state.desc.parts[g.part_idx]
            .read_granules_batch(&state.lamina_proj_indices, &[g.granule_idx])
            .unwrap_or_else(|e| pgrx::error!("lamina_fdw read failed: {e}"));
        state.cur_batch = Some(batch);
        state.cur_row = 0;
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn lamina_rescan_foreign_scan(node: *mut pg_sys::ForeignScanState) {
    if (*node).fdw_state.is_null() {
        return;
    }
    let holder = &mut *((*node).fdw_state as *mut Option<Box<LaminaFdwScanState>>);
    let Some(state) = holder.as_deref_mut() else {
        return;
    };

    state.cur_granule_pos = 0;
    state.cur_batch = None;
    state.cur_row = 0;
    pg_sys::MemoryContextReset(state.per_tuple_cxt);

    if !(*node).ss.ps.chgParam.is_null() && !state.plan_qual.is_null() {
        let estate = (*node).ss.ps.state;
        let param_list_info = if !estate.is_null() {
            (*estate).es_param_list_info
        } else {
            std::ptr::null_mut()
        };
        let econtext = (*node).ss.ps.ps_ExprContext;
        let lower_opts = LowerParamOpts {
            param_list_info,
            econtext,
            param_exec_len: state.param_exec_len,
            allow_param_exec: true,
            speculative_param_fetch: false,
        };
        let (mut pred, all_quals_lowered) = {
            let _ctx = MemCtxGuard::switch_to(state.per_tuple_cxt);
            lower_qual_list(
                state.plan_qual,
                state.scan_relid,
                &state.attnum_map,
                lower_opts,
            )
        };
        let (surviving, mut stats) = compute_pruning_for_parts(
            &state.desc,
            pred.as_mut(),
            all_quals_lowered,
            state.projected_cols.is_empty(),
            true,
        )
        .unwrap_or_else(|e| pgrx::error!("{e}"));
        stats.projection_used = state.projection_used.clone();
        state.all_quals_lowered = all_quals_lowered;
        state.surviving = surviving;
        state.stats = stats;
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn lamina_end_foreign_scan(node: *mut pg_sys::ForeignScanState) {
    if (*node).fdw_state.is_null() {
        return;
    }
    let holder = &mut *((*node).fdw_state as *mut Option<Box<LaminaFdwScanState>>);
    drop(holder.take());
    (*node).fdw_state = std::ptr::null_mut();

    if pg_sys::IsTransactionState() && !pg_sys::MyProc.is_null() {
        crate::native_store::try_reap_trash_for_db(crate::native_store::current_db_oid());
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn lamina_explain_foreign_scan(
    node: *mut pg_sys::ForeignScanState,
    es: *mut pg_sys::ExplainState,
) {
    let stats = if (*es).analyze && !(*node).fdw_state.is_null() {
        let holder = &*((*node).fdw_state as *const Option<Box<LaminaFdwScanState>>);
        if let Some(state) = holder.as_deref() {
            state.stats.clone()
        } else {
            let st = build_scan_state(node, false, false).unwrap_or_else(|e| raise_fdw_error(&e));
            let out = st.stats.clone();
            drop(st);
            if pg_sys::IsTransactionState() && !pg_sys::MyProc.is_null() {
                crate::native_store::try_reap_trash_for_db(crate::native_store::current_db_oid());
            }
            out
        }
    } else {
        let st =
            build_scan_state(node, false, !(*es).analyze).unwrap_or_else(|e| raise_fdw_error(&e));
        let out = st.stats.clone();
        drop(st);
        if pg_sys::IsTransactionState() && !pg_sys::MyProc.is_null() {
            crate::native_store::try_reap_trash_for_db(crate::native_store::current_db_oid());
        }
        out
    };

    let path_cstr = CString::new(stats.execution_path.as_str()).unwrap();
    pg_sys::ExplainPropertyText(c"Lamina Path".as_ptr(), path_cstr.as_ptr(), es);
    pg_sys::ExplainPropertyInteger(
        c"Granules Scanned".as_ptr(),
        std::ptr::null(),
        stats.granules_scanned as i64,
        es,
    );
    pg_sys::ExplainPropertyInteger(
        c"Granules Pruned".as_ptr(),
        std::ptr::null(),
        stats.granules_pruned as i64,
        es,
    );
    pg_sys::ExplainPropertyInteger(
        c"Granules Total".as_ptr(),
        std::ptr::null(),
        stats.granules_total as i64,
        es,
    );
    pg_sys::ExplainPropertyInteger(
        c"Parts Scanned".as_ptr(),
        std::ptr::null(),
        stats.parts_scanned() as i64,
        es,
    );
    pg_sys::ExplainPropertyInteger(
        c"Parts Pruned".as_ptr(),
        std::ptr::null(),
        stats.parts_pruned as i64,
        es,
    );
    if let Some(ref proj) = stats.projection_used {
        let proj_cstr = CString::new(proj.as_str()).unwrap();
        pg_sys::ExplainPropertyText(c"Projection Used".as_ptr(), proj_cstr.as_ptr(), es);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_and_validate_options() {
        let ok = vec![Some("table_name=events".to_owned())];
        assert!(validate_fdw_options(Some(ok), pg_sys::ForeignTableRelationId).is_ok());

        let missing = Vec::<Option<String>>::new();
        assert!(validate_fdw_options(Some(missing), pg_sys::ForeignTableRelationId).is_err());

        let bogus = vec![
            Some("table_name=events".to_owned()),
            Some("bogus_opt=1".to_owned()),
        ];
        assert!(validate_fdw_options(Some(bogus), pg_sys::ForeignTableRelationId).is_err());

        let empty_name = vec![Some("table_name=  ".to_owned())];
        assert!(validate_fdw_options(Some(empty_name), pg_sys::ForeignTableRelationId).is_err());

        let dup = vec![
            Some("table_name=a".to_owned()),
            Some("table_name=b".to_owned()),
        ];
        assert!(validate_fdw_options(Some(dup), pg_sys::ForeignTableRelationId).is_err());

        let srv_bogus = vec![Some("table_name=events".to_owned())];
        assert!(validate_fdw_options(Some(srv_bogus), pg_sys::ForeignServerRelationId).is_err());
        assert!(validate_fdw_options(None, pg_sys::ForeignServerRelationId).is_ok());
    }

    #[test]
    fn quote_literal_escapes_single_quotes_and_backslashes() {
        assert_eq!(quote_literal("a'b"), "'a''b'");
        assert_eq!(quote_literal(r"a\b"), r"E'a\\b'");
        assert_eq!(quote_literal(r"foo\'"), r"E'foo\\'''");
        assert_eq!(quote_literal(r"\"), r"E'\\'");
    }

    #[test]
    fn validate_foreign_cols_flags_bpchar_mismatch() {
        let ft_cols = vec![
            ForeignColMeta {
                attnum: 1,
                attidx: 0,
                name: "t_as_bpchar".to_owned(),
                type_oid: 1042,
                atttypmod: 8,
                attcollation: pg_sys::DEFAULT_COLLATION_OID,
                col_type: ColType::Utf8,
            },
            ForeignColMeta {
                attnum: 2,
                attidx: 1,
                name: "ch_as_text".to_owned(),
                type_oid: 25,
                atttypmod: -1,
                attcollation: pg_sys::DEFAULT_COLLATION_OID,
                col_type: ColType::Utf8,
            },
            ForeignColMeta {
                attnum: 3,
                attidx: 2,
                name: "vc_as_text".to_owned(),
                type_oid: 25,
                atttypmod: -1,
                attcollation: pg_sys::DEFAULT_COLLATION_OID,
                col_type: ColType::Utf8,
            },
        ];
        let lamina_cols = vec![
            LaminaColMeta {
                idx: 0,
                name: "t_as_bpchar".to_owned(),
                col_type: ColType::Utf8,
                pg_oid: Some(25),
            },
            LaminaColMeta {
                idx: 1,
                name: "ch_as_text".to_owned(),
                col_type: ColType::Utf8,
                pg_oid: Some(1042),
            },
            LaminaColMeta {
                idx: 2,
                name: "vc_as_text".to_owned(),
                col_type: ColType::Utf8,
                pg_oid: Some(1043),
            },
        ];
        let map = validate_foreign_cols("t", &ft_cols, &lamina_cols).unwrap();
        assert!(map[&1].bpchar_mismatch);
        assert!(map[&2].bpchar_mismatch);
        assert!(!map[&3].bpchar_mismatch);
    }

    #[test]
    fn col_type_mapping_matches_supported_oids() {
        assert_eq!(col_type_for_oid(16).unwrap(), ColType::Bool);
        assert_eq!(col_type_for_oid(21).unwrap(), ColType::I16);
        assert_eq!(col_type_for_oid(23).unwrap(), ColType::I32);
        assert_eq!(col_type_for_oid(20).unwrap(), ColType::I64);
        assert_eq!(col_type_for_oid(701).unwrap(), ColType::F64);
        assert_eq!(col_type_for_oid(1082).unwrap(), ColType::Date32);
        assert_eq!(col_type_for_oid(1114).unwrap(), ColType::TsMicro);
        assert_eq!(col_type_for_oid(25).unwrap(), ColType::Utf8);
        assert_eq!(col_type_for_oid(1042).unwrap(), ColType::Utf8);
        assert_eq!(col_type_for_oid(1043).unwrap(), ColType::Utf8);
        assert!(col_type_for_oid(1700).is_err()); // numeric unsupported
    }
}
