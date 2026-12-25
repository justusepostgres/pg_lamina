mod allocator;
mod bgworker;
mod convert;
mod dialect;
mod direct_ingest;
mod engine;
mod exec_v2;
mod fdw;
mod format_v2;
mod ingest_v2;
mod native_store;
mod partition;
mod projection;
mod provider_v2;
mod reconcile;
mod simd;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::ffi::CStr;
use std::sync::atomic::{AtomicBool, Ordering};

use pgrx::guc::{GucContext, GucFlags, GucRegistry, GucSetting};
use pgrx::prelude::*;
use pgrx::JsonB;
pgrx::pg_module_magic!();

static mut PREV_OBJECT_ACCESS_HOOK: pg_sys::object_access_hook_type = None;
static HOOK_INSTALLED: AtomicBool = AtomicBool::new(false);

unsafe fn cstr_eq_and_pfree(ptr: *mut std::ffi::c_char, expected: &str) -> bool {
    if ptr.is_null() {
        return false;
    }
    let matches = CStr::from_ptr(ptr).to_bytes() == expected.as_bytes();
    pg_sys::pfree(ptr.cast());
    matches
}

unsafe fn is_lamina_tables_rel(relid: pg_sys::Oid) -> bool {
    if !cstr_eq_and_pfree(pg_sys::get_rel_name(relid), "tables") {
        return false;
    }
    let nsp_oid = pg_sys::get_rel_namespace(relid);
    if nsp_oid == pg_sys::InvalidOid {
        return false;
    }
    cstr_eq_and_pfree(pg_sys::get_namespace_name(nsp_oid), "lamina")
}

unsafe fn is_pg_lamina_extension(ext_oid: pg_sys::Oid) -> bool {
    cstr_eq_and_pfree(pg_sys::get_extension_name(ext_oid), "pg_lamina")
}

#[pg_guard]
unsafe extern "C-unwind" fn lamina_object_access_hook(
    access: pg_sys::ObjectAccessType::Type,
    class_id: pg_sys::Oid,
    object_id: pg_sys::Oid,
    sub_id: std::ffi::c_int,
    arg: *mut std::ffi::c_void,
) {
    if let Some(prev) = PREV_OBJECT_ACCESS_HOOK {
        prev(access, class_id, object_id, sub_id, arg);
    }
    if access == pg_sys::ObjectAccessType::OAT_DROP
        && sub_id == 0
        && pg_sys::IsTransactionState()
        && pg_sys::MyDatabaseId != pg_sys::InvalidOid
    {
        if class_id == pg_sys::RelationRelationId {
            if is_lamina_tables_rel(object_id) {
                native_store::schedule_db_cleanup_on_commit(native_store::current_db_oid());
            } else {
                let lamina_nsp = pg_sys::get_namespace_oid(c"lamina".as_ptr(), true);
                if lamina_nsp != pg_sys::InvalidOid
                    && pg_sys::get_relname_relid(c"tables".as_ptr(), lamina_nsp)
                        != pg_sys::InvalidOid
                {
                    let rel_nsp = pg_sys::get_rel_namespace(object_id);
                    if rel_nsp != pg_sys::InvalidOid
                        && rel_nsp != lamina_nsp
                        && rel_nsp != pg_sys::Oid::from(pg_sys::PG_CATALOG_NAMESPACE)
                        && rel_nsp != pg_sys::Oid::from(pg_sys::PG_TOAST_NAMESPACE)
                        && !pg_sys::isAnyTempNamespace(rel_nsp)
                    {
                        let _ = reconcile::handle_source_relation_drop(object_id);
                    }
                }
            }
        } else if class_id == pg_sys::ExtensionRelationId && is_pg_lamina_extension(object_id) {
            native_store::schedule_db_cleanup_on_commit(native_store::current_db_oid());
        }
    }
}

#[derive(pgrx::PostgresGucEnum, Copy, Clone)]
pub(crate) enum StorageCompression {
    #[name = c"zstd"]
    Zstd,
    #[name = c"lz4"]
    Lz4,
}
static STORAGE_COMPRESSION: GucSetting<StorageCompression> =
    GucSetting::<StorageCompression>::new(StorageCompression::Zstd);

#[derive(pgrx::PostgresGucEnum, Copy, Clone, PartialEq, Eq)]
pub(crate) enum StorageFormat {
    #[name = c"auto"]
    Auto,
    #[name = c"v1"]
    V1,
    #[name = c"v2"]
    V2,
}
static STORAGE_FORMAT: GucSetting<StorageFormat> =
    GucSetting::<StorageFormat>::new(StorageFormat::Auto);

static QUERY_WORKERS: GucSetting<i32> = GucSetting::<i32>::new(0);
static RECONCILE_INTERVAL_MS: GucSetting<i32> = GucSetting::<i32>::new(1000);
static BLOCK_CACHE_MB: GucSetting<i32> = GucSetting::<i32>::new(0);
static GENERIC_MAX_MEMORY_MB: GucSetting<i32> = GucSetting::<i32>::new(256);

pub(crate) fn generic_max_memory_mb() -> usize {
    GENERIC_MAX_MEMORY_MB.get().max(0) as usize
}

/// Decompressed block cache budget for the native engine (`lamina.block_cache_mb`).
pub(crate) fn block_cache_budget_bytes() -> u64 {
    format_v2::block_cache::resolve_budget_bytes(BLOCK_CACHE_MB.get())
}

#[derive(pgrx::PostgresGucEnum, Copy, Clone, PartialEq, Eq)]
pub(crate) enum GucSqlDialect {
    #[name = c"clickhouse"]
    Clickhouse,
    #[name = c"postgres"]
    Postgres,
}
static SQL_DIALECT: GucSetting<GucSqlDialect> =
    GucSetting::<GucSqlDialect>::new(GucSqlDialect::Clickhouse);

pub(crate) fn effective_sql_dialect() -> dialect::SqlDialect {
    match SQL_DIALECT.get() {
        GucSqlDialect::Clickhouse => dialect::SqlDialect::ClickHouse,
        GucSqlDialect::Postgres => dialect::SqlDialect::Postgres,
    }
}

pub(crate) fn reconcile_interval_ms() -> i32 {
    RECONCILE_INTERVAL_MS.get()
}

pub(crate) fn configured_storage_compression() -> format_v2::CompressionCodec {
    match STORAGE_COMPRESSION.get() {
        StorageCompression::Zstd => format_v2::CompressionCodec::Zstd,
        StorageCompression::Lz4 => format_v2::CompressionCodec::Lz4,
    }
}

pub(crate) fn require_v2_storage_format() -> std::result::Result<(), String> {
    if STORAGE_FORMAT.get() == StorageFormat::V1 {
        return Err(
            "lamina.storage_format = 'v1' is unsupported; Format v1 was removed in 0.4.0 (use 'auto' or 'v2')"
                .into(),
        );
    }
    Ok(())
}

#[pg_guard]
unsafe extern "C-unwind" fn check_storage_format(
    newval: *mut std::ffi::c_int,
    _extra: *mut *mut std::ffi::c_void,
    _source: pg_sys::GucSource::Type,
) -> bool {
    if !newval.is_null()
        && <StorageFormat as pgrx::guc::GucEnum>::from_ordinal(*newval) == StorageFormat::V1
    {
        pgrx::guc::GucCheckError::new(
            "lamina.storage_format = 'v1' is unsupported; Format v1 was removed in 0.4.0 (use 'auto' or 'v2')",
        )
        .apply();
        return false;
    }
    true
}

/// Upper bound on per-query worker threads (also the native engine pool size cap).
pub(crate) const MAX_QUERY_WORKERS: usize = 256;

pub(crate) fn effective_query_workers() -> usize {
    let configured = QUERY_WORKERS.get();
    if configured > 0 {
        (configured as usize).min(MAX_QUERY_WORKERS)
    } else {
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4)
            .min(MAX_QUERY_WORKERS)
    }
}

#[pg_guard]
pub extern "C-unwind" fn _PG_init() {
    GucRegistry::define_enum_guc(
        c"lamina.storage_compression",
        c"Compression codec for columnar storage",
        c"Selects zstd or lz4 for Format v2 storage.",
        &STORAGE_COMPRESSION,
        GucContext::Userset,
        GucFlags::default(),
    );
    unsafe {
        GucRegistry::define_enum_guc_with_hooks(
            c"lamina.storage_format",
            c"Storage format version for new tables",
            c"Selects Format v2 native columnar storage ('auto' or 'v2'; 'v1' removed).",
            &STORAGE_FORMAT,
            GucContext::Userset,
            GucFlags::default(),
            Some(check_storage_format),
            None,
            None,
        );
    }
    GucRegistry::define_int_guc(
        c"lamina.query_workers",
        c"Worker threads per analytical query (0 = auto-detect CPU cores)",
        c"Sets parallelism for native columnar scans and aggregations.",
        &QUERY_WORKERS,
        0,
        256,
        GucContext::Userset,
        GucFlags::default(),
    );
    // PostgreSQL forbids defining PGC_POSTMASTER GUCs after startup, so fall back to
    // Sighup when the library is loaded dynamically without shared_preload_libraries.
    let block_cache_ctx = if unsafe { pg_sys::process_shared_preload_libraries_in_progress } {
        GucContext::Postmaster
    } else {
        GucContext::Sighup
    };
    GucRegistry::define_int_guc(
        c"lamina.block_cache_mb",
        c"Decompressed columnar block cache size in MiB (0 = auto, -1 = disabled)",
        c"In-memory cache of decompressed Format v2 blocks held by the native engine worker. \
          Auto sizes to 35% of effective RAM (256 MiB to 128 GiB), 20% between 3 and 6 GiB, disabled below 3 GiB.",
        &BLOCK_CACHE_MB,
        -1,
        262_144,
        block_cache_ctx,
        GucFlags::UNIT_MB,
    );
    GucRegistry::define_int_guc(
        c"lamina.reconcile_interval_ms",
        c"Background auto-reconcile polling interval in milliseconds (0 = disabled)",
        c"Controls how often the pg_lamina reconciler background worker checks for dirty heap tables.",
        &RECONCILE_INTERVAL_MS,
        0,
        3_600_000,
        GucContext::Sighup,
        GucFlags::default(),
    );
    GucRegistry::define_enum_guc(
        c"lamina.sql_dialect",
        c"SQL dialect for lamina.query (clickhouse or postgres)",
        c"Controls SQL parsing and function/NULL-ordering semantics in lamina.query.",
        &SQL_DIALECT,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"lamina.generic_max_memory_mb",
        c"Maximum memory budget in MiB for generic analytical queries (0 = unlimited)",
        c"Caps in-memory operator buffers in exec_v2::generic without OOM or backend crashes.",
        &GENERIC_MAX_MEMORY_MB,
        0,
        262_144,
        GucContext::Userset,
        GucFlags::default(),
    );
    bgworker::register_bgworker_if_preloaded();
    if !HOOK_INSTALLED.swap(true, Ordering::SeqCst) {
        unsafe {
            PREV_OBJECT_ACCESS_HOOK = pg_sys::object_access_hook;
            pg_sys::object_access_hook = Some(lamina_object_access_hook);
        }
    }
}

fn require_superuser() {
    if !unsafe { pg_sys::superuser() } {
        error!("pg_lamina requires superuser");
    }
}

#[pg_extern]
fn convert_table(source: pg_sys::Oid, destination: &str) -> i64 {
    require_superuser();
    require_v2_storage_format().unwrap_or_else(|e| error!("{e}"));
    convert::convert(source, destination, &[]).unwrap_or_else(|e| error!("conversion failed: {e}"))
}

#[pg_extern]
fn convert_table_sorted(
    source: pg_sys::Oid,
    destination: &str,
    sort_keys: Vec<Option<String>>,
) -> i64 {
    require_superuser();
    require_v2_storage_format().unwrap_or_else(|e| error!("{e}"));
    let sort_keys: Vec<String> = sort_keys
        .into_iter()
        .map(|key| key.unwrap_or_else(|| error!("sort keys cannot contain NULL")))
        .collect();
    if sort_keys.is_empty() {
        error!("at least one sort key is required");
    }
    convert::convert(source, destination, &sort_keys)
        .unwrap_or_else(|e| error!("conversion failed: {e}"))
}

#[pg_extern]
fn append_table(source: pg_sys::Oid, destination: &str, cleanup: &str) -> i64 {
    require_superuser();
    require_v2_storage_format().unwrap_or_else(|e| error!("{e}"));
    convert::append(source, destination, cleanup)
        .unwrap_or_else(|e| error!("append_table failed: {e}"))
}

#[pg_extern]
fn compact_table(destination: &str) -> i64 {
    require_superuser();
    require_v2_storage_format().unwrap_or_else(|e| error!("{e}"));
    reconcile::compact_table(destination).unwrap_or_else(|e| error!("compact_table failed: {e}"))
}

// Legacy 0.3.x upgrade-ABI compatibility stubs (dropped from `0.4.0.sql` and `0.3.1--0.4.0.sql`).
#[pg_extern]
fn attach_staging_table(_source: pg_sys::Oid, _destination: &str) {
    require_superuser();
    error!(
        "lamina.attach_staging_table was removed in 0.4.0; heap changes are tracked automatically"
    )
}

#[pg_extern]
fn detach_staging_table(_source: pg_sys::Oid, _destination: &str) {
    require_superuser();
    error!("lamina.detach_staging_table was removed in 0.4.0")
}

#[pg_extern]
fn flush_table(destination: &str) -> i64 {
    require_superuser();
    require_v2_storage_format().unwrap_or_else(|e| error!("{e}"));
    reconcile::reconcile_table(destination).unwrap_or_else(|e| error!("flush_table failed: {e}"))
}

#[pg_extern]
fn reconcile_table(destination: &str) -> i64 {
    require_superuser();
    require_v2_storage_format().unwrap_or_else(|e| error!("{e}"));
    reconcile::reconcile_table(destination)
        .unwrap_or_else(|e| error!("reconcile_table failed: {e}"))
}

#[pg_extern]
fn reconcile_all() -> i64 {
    require_superuser();
    reconcile::reconcile_all_dirty().unwrap_or_else(|e| error!("reconcile_all failed: {e}"))
}

fn parse_optional_sort_keys(sort_keys: Option<Vec<Option<String>>>) -> Vec<String> {
    match sort_keys {
        None => Vec::new(),
        Some(keys) => keys
            .into_iter()
            .map(|k| k.unwrap_or_else(|| error!("sort keys cannot contain NULL")))
            .collect(),
    }
}

#[pg_extern]
fn ingest_parquet(
    path: Option<&str>,
    destination: Option<&str>,
    sort_keys: Option<Vec<Option<String>>>,
    schema_table: Option<pg_sys::Oid>,
) -> i64 {
    require_superuser();
    require_v2_storage_format().unwrap_or_else(|e| error!("{e}"));
    let path = path.unwrap_or_else(|| error!("path cannot be NULL"));
    let destination = destination.unwrap_or_else(|| error!("destination cannot be NULL"));
    let keys = parse_optional_sort_keys(sort_keys);
    ingest_v2::ingest_parquet_v2(path, destination, &keys, schema_table)
        .unwrap_or_else(|e| error!("direct parquet ingest failed: {e}"))
}

// Legacy 0.3.x upgrade-ABI compatibility stubs (not exposed in `0.4.0.sql` and
// dropped by `0.3.1--0.4.0.sql`); retained so PostgreSQL `fmgr_c_validator`
// succeeds when loading `0.3.1` prior to `ALTER EXTENSION ... UPDATE TO '0.4.0'`.
#[pg_extern]
fn ingest_csv(
    _path: Option<&str>,
    _destination: Option<&str>,
    _sort_keys: Option<Vec<Option<String>>>,
    _schema_table: Option<pg_sys::Oid>,
    _has_header: Option<bool>,
    _delimiter: Option<&str>,
) -> i64 {
    error!("lamina.ingest_csv was removed in 0.4.0; use lamina.ingest_parquet")
}

#[pg_extern]
fn ingest_tsv(
    _path: Option<&str>,
    _destination: Option<&str>,
    _sort_keys: Option<Vec<Option<String>>>,
    _schema_table: Option<pg_sys::Oid>,
    _has_header: Option<bool>,
) -> i64 {
    error!("lamina.ingest_tsv was removed in 0.4.0; use lamina.ingest_parquet")
}

#[pg_trigger]
fn _ingest_trigger<'a>(
    trigger: &'a pgrx::PgTrigger<'a>,
) -> std::result::Result<
    Option<PgHeapTuple<'a, pgrx::AllocatedByPostgres>>,
    Box<dyn std::error::Error>,
> {
    reconcile::handle_ingest_trigger(trigger)?;
    Ok(None)
}

#[pg_trigger]
fn _cleanup_table_trigger<'a>(
    trigger: &'a pgrx::PgTrigger<'a>,
) -> std::result::Result<
    Option<PgHeapTuple<'a, pgrx::AllocatedByPostgres>>,
    Box<dyn std::error::Error>,
> {
    reconcile::handle_cleanup_trigger(trigger)?;
    Ok(None)
}

#[pg_trigger]
fn _cleanup_tables_truncate_trigger<'a>(
    _trigger: &'a pgrx::PgTrigger<'a>,
) -> std::result::Result<
    Option<PgHeapTuple<'a, pgrx::AllocatedByPostgres>>,
    Box<dyn std::error::Error>,
> {
    reconcile::handle_cleanup_tables_truncate()?;
    Ok(None)
}

#[pg_extern]
fn _ensure_loaded() {}

#[pg_extern]
fn _table_rewrite_trigger() {
    if let Err(e) = reconcile::handle_table_rewrite_event() {
        error!("pg_lamina table_rewrite event trigger failed: {e}");
    }
}

#[pg_extern]
fn _ddl_command_end_trigger() {
    if let Err(e) = reconcile::handle_ddl_command_end_event() {
        error!("pg_lamina ddl_command_end event trigger failed: {e}");
    }
}

#[pg_extern]
fn query(sql: &str) -> SetOfIterator<'static, JsonB> {
    require_superuser();
    let output = engine::query(sql).unwrap_or_else(|e| error!("analytical query failed: {e}"));
    SetOfIterator::new(output.rows.into_iter().map(JsonB))
}

#[pg_extern]
fn profile_query(sql: &str) -> JsonB {
    require_superuser();
    JsonB(
        engine::query(sql)
            .unwrap_or_else(|e| error!("analytical query failed: {e}"))
            .profile(),
    )
}

#[pg_extern]
fn explain(sql: &str) -> SetOfIterator<'static, String> {
    require_superuser();
    let lines = engine::explain(sql).unwrap_or_else(|e| error!("analytical explain failed: {e}"));
    SetOfIterator::new(lines.into_iter())
}

#[pg_extern]
fn fdw_handler() -> PgBox<pg_sys::FdwRoutine, pgrx::AllocatedByRust> {
    fdw::build_fdw_routine()
}

#[pg_extern]
fn fdw_validator(options: Option<Vec<Option<String>>>, catalog: pg_sys::Oid) {
    fdw::validate_fdw_options_and_access(options, catalog)
        .unwrap_or_else(|e| fdw::raise_fdw_error(&e));
}

#[pg_extern]
fn create_foreign_table(
    lamina_table: Option<&str>,
    foreign_table: Option<&str>,
    schema_name: Option<&str>,
) -> String {
    require_superuser();
    let lamina_table = lamina_table.unwrap_or_else(|| error!("lamina_table cannot be NULL"));
    let target_table = foreign_table.unwrap_or(lamina_table);
    let target_schema = schema_name.unwrap_or("public");
    fdw::create_foreign_table(lamina_table, target_table, target_schema)
        .unwrap_or_else(|e| error!("create_foreign_table failed: {e}"))
}

#[pg_extern]
fn set_partition_by(table_name: Option<&str>, partition_expr: Option<&str>) -> i64 {
    require_superuser();
    require_v2_storage_format().unwrap_or_else(|e| error!("{e}"));
    let table_name = table_name.unwrap_or_else(|| error!("table_name cannot be NULL"));
    let partition_expr = partition_expr.unwrap_or_else(|| error!("partition_expr cannot be NULL"));
    partition::set_partition_by(table_name, partition_expr)
        .unwrap_or_else(|e| error!("set_partition_by failed: {e}"))
}

#[pg_extern]
fn list_partitions(
    table_name: &str,
) -> TableIterator<
    'static,
    (
        name!(partition_key, Option<String>),
        name!(part_count, i64),
        name!(row_count, i64),
        name!(byte_size, i64),
    ),
> {
    require_superuser();
    let rows = partition::list_partitions(table_name)
        .unwrap_or_else(|e| error!("list_partitions failed: {e}"));
    TableIterator::new(rows.into_iter())
}

#[pg_extern]
fn drop_partition(table_name: Option<&str>, partition_key: Option<&str>) -> i64 {
    require_superuser();
    require_v2_storage_format().unwrap_or_else(|e| error!("{e}"));
    let table_name = table_name.unwrap_or_else(|| error!("table_name cannot be NULL"));
    partition::drop_partition(table_name, partition_key)
        .unwrap_or_else(|e| error!("drop_partition failed: {e}"))
}

#[pg_extern]
fn detach_partition(table_name: Option<&str>, partition_key: Option<&str>) -> i64 {
    require_superuser();
    require_v2_storage_format().unwrap_or_else(|e| error!("{e}"));
    let table_name = table_name.unwrap_or_else(|| error!("table_name cannot be NULL"));
    partition::detach_partition(table_name, partition_key)
        .unwrap_or_else(|e| error!("detach_partition failed: {e}"))
}

#[pg_extern]
fn truncate_partition(table_name: Option<&str>, partition_key: Option<&str>) -> i64 {
    require_superuser();
    require_v2_storage_format().unwrap_or_else(|e| error!("{e}"));
    let table_name = table_name.unwrap_or_else(|| error!("table_name cannot be NULL"));
    partition::truncate_partition(table_name, partition_key)
        .unwrap_or_else(|e| error!("truncate_partition failed: {e}"))
}

#[pg_extern]
fn compact_partition(table_name: Option<&str>, partition_key: Option<&str>) -> i64 {
    require_superuser();
    require_v2_storage_format().unwrap_or_else(|e| error!("{e}"));
    let table_name = table_name.unwrap_or_else(|| error!("table_name cannot be NULL"));
    partition::compact_partition(table_name, partition_key)
        .unwrap_or_else(|e| error!("compact_partition failed: {e}"))
}

#[pg_extern]
fn create_projection(
    table_name: Option<&str>,
    projection_name: Option<&str>,
    query_sql: Option<&str>,
    sort_keys: Option<Vec<Option<String>>>,
) -> i64 {
    require_superuser();
    require_v2_storage_format().unwrap_or_else(|e| error!("{e}"));
    let table_name = table_name.unwrap_or_else(|| error!("table_name cannot be NULL"));
    let projection_name =
        projection_name.unwrap_or_else(|| error!("projection_name cannot be NULL"));
    let query_sql = query_sql.unwrap_or_else(|| error!("query_sql cannot be NULL"));
    let sk_opt = sort_keys.map(|keys| {
        keys.into_iter()
            .map(|k| k.unwrap_or_else(|| error!("sort keys cannot contain NULL")))
            .collect::<Vec<String>>()
    });
    projection::create_projection(table_name, projection_name, query_sql, sk_opt)
        .unwrap_or_else(|e| error!("create_projection failed: {e}"))
}

#[pg_extern]
fn drop_projection(table_name: &str, projection_name: &str) -> i64 {
    require_superuser();
    require_v2_storage_format().unwrap_or_else(|e| error!("{e}"));
    projection::drop_projection(table_name, projection_name)
        .unwrap_or_else(|e| error!("drop_projection failed: {e}"))
}

#[pg_extern]
fn list_projections(
    table_name: &str,
) -> TableIterator<
    'static,
    (
        name!(name, String),
        name!(kind, String),
        name!(query_sql, String),
        name!(sort_keys, Option<Vec<String>>),
        name!(row_count, i64),
        name!(status, String),
    ),
> {
    require_superuser();
    let rows = projection::list_projections(table_name)
        .unwrap_or_else(|e| error!("list_projections failed: {e}"));
    TableIterator::new(rows.into_iter())
}

#[pg_extern]
fn refresh_projection(table_name: &str, projection_name: &str) -> i64 {
    require_superuser();
    require_v2_storage_format().unwrap_or_else(|e| error!("{e}"));
    projection::refresh_projection(table_name, projection_name)
        .unwrap_or_else(|e| error!("refresh_projection failed: {e}"))
}
