mod allocator;
mod bgworker;
mod convert;
mod direct_ingest;
mod engine;
mod exec_v2;
mod format_v2;
mod ingest_v2;
mod native_store;
mod provider_v2;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use pgrx::guc::{GucContext, GucFlags, GucRegistry, GucSetting};
use pgrx::prelude::*;
use pgrx::JsonB;
pgrx::pg_module_magic!();

#[derive(pgrx::PostgresGucEnum, Copy, Clone)]
pub(crate) enum StorageCompression {
    Zstd,
    Lz4,
}
static STORAGE_COMPRESSION: GucSetting<StorageCompression> =
    GucSetting::<StorageCompression>::new(StorageCompression::Zstd);

#[derive(pgrx::PostgresGucEnum, Copy, Clone, PartialEq, Eq)]
pub(crate) enum StorageFormat {
    Auto,
    V1,
    V2,
}
static STORAGE_FORMAT: GucSetting<StorageFormat> =
    GucSetting::<StorageFormat>::new(StorageFormat::Auto);

static QUERY_WORKERS: GucSetting<i32> = GucSetting::<i32>::new(0);

pub(crate) fn effective_query_workers() -> usize {
    let configured = QUERY_WORKERS.get();
    if configured > 0 {
        (configured as usize).min(256)
    } else {
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4)
            .min(32)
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
    GucRegistry::define_enum_guc(
        c"lamina.storage_format",
        c"Storage format version for new tables",
        c"Selects Format v2 native columnar storage.",
        &STORAGE_FORMAT,
        GucContext::Userset,
        GucFlags::default(),
    );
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
    bgworker::register_bgworker_if_preloaded();
}

fn require_superuser() {
    if !unsafe { pg_sys::superuser() } {
        error!("pg_lamina requires superuser");
    }
}

#[pg_extern]
fn convert_table(source: pg_sys::Oid, destination: &str) -> i64 {
    require_superuser();
    convert::convert(source, destination, &[]).unwrap_or_else(|e| error!("conversion failed: {e}"))
}

#[pg_extern]
fn convert_table_sorted(
    source: pg_sys::Oid,
    destination: &str,
    sort_keys: Vec<Option<String>>,
) -> i64 {
    require_superuser();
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
fn append_table(_source: pg_sys::Oid, _destination: &str, _cleanup: &str) -> i64 {
    require_superuser();
    error!("append_table is not supported on Format v2 yet")
}

#[pg_extern]
fn compact_table(_destination: &str) -> i64 {
    require_superuser();
    error!("compact_table is not supported on Format v2 yet")
}

#[pg_extern]
fn attach_staging_table(_source: pg_sys::Oid, _destination: &str) {
    require_superuser();
    error!("attach_staging_table is not supported on Format v2 yet")
}

#[pg_extern]
fn detach_staging_table(_source: pg_sys::Oid, _destination: &str) {
    require_superuser();
    error!("detach_staging_table is not supported on Format v2 yet")
}

#[pg_extern]
fn flush_table(_destination: &str) -> i64 {
    require_superuser();
    error!("flush_table is not supported on Format v2 yet")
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
    let path = path.unwrap_or_else(|| error!("path cannot be NULL"));
    let destination = destination.unwrap_or_else(|| error!("destination cannot be NULL"));
    let keys = parse_optional_sort_keys(sort_keys);
    ingest_v2::ingest_file_v2(
        path,
        destination,
        &keys,
        schema_table,
        direct_ingest::IngestFormat::Parquet,
    )
    .unwrap_or_else(|e| error!("direct parquet ingest failed: {e}"))
}

#[pg_extern]
fn ingest_csv(
    path: Option<&str>,
    destination: Option<&str>,
    sort_keys: Option<Vec<Option<String>>>,
    schema_table: Option<pg_sys::Oid>,
    has_header: Option<bool>,
    delimiter: Option<&str>,
) -> i64 {
    require_superuser();
    let path = path.unwrap_or_else(|| error!("path cannot be NULL"));
    let destination = destination.unwrap_or_else(|| error!("destination cannot be NULL"));
    let keys = parse_optional_sort_keys(sort_keys);
    let has_header = has_header.unwrap_or(true);
    let delim_str = delimiter.unwrap_or(",");
    let delim_bytes = delim_str.as_bytes();
    if delim_bytes.len() != 1 || !delim_bytes[0].is_ascii() {
        error!("delimiter must be a single ASCII character");
    }
    direct_ingest::ingest_file(
        path,
        destination,
        &keys,
        schema_table,
        direct_ingest::IngestFormat::Csv {
            has_header,
            delimiter: delim_bytes[0],
        },
    )
    .unwrap_or_else(|e| error!("direct csv ingest failed: {e}"))
}

#[pg_extern]
fn ingest_tsv(
    path: Option<&str>,
    destination: Option<&str>,
    sort_keys: Option<Vec<Option<String>>>,
    schema_table: Option<pg_sys::Oid>,
    has_header: Option<bool>,
) -> i64 {
    require_superuser();
    let path = path.unwrap_or_else(|| error!("path cannot be NULL"));
    let destination = destination.unwrap_or_else(|| error!("destination cannot be NULL"));
    let keys = parse_optional_sort_keys(sort_keys);
    let has_header = has_header.unwrap_or(false);
    direct_ingest::ingest_file(
        path,
        destination,
        &keys,
        schema_table,
        direct_ingest::IngestFormat::Tsv { has_header },
    )
    .unwrap_or_else(|e| error!("direct tsv ingest failed: {e}"))
}

#[pg_trigger]
fn _ingest_trigger<'a>(
    _trigger: &'a pgrx::PgTrigger<'a>,
) -> std::result::Result<
    Option<PgHeapTuple<'a, pgrx::AllocatedByPostgres>>,
    Box<dyn std::error::Error>,
> {
    Ok(None)
}

#[pg_trigger]
fn _cleanup_table_trigger<'a>(
    _trigger: &'a pgrx::PgTrigger<'a>,
) -> std::result::Result<
    Option<PgHeapTuple<'a, pgrx::AllocatedByPostgres>>,
    Box<dyn std::error::Error>,
> {
    Ok(None)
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
