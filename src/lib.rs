mod allocator;
mod condition_cache;
mod convert;
mod engine;
mod late_fetch;
mod late_plan;
#[cfg(feature = "diagnostics")]
mod memory_diagnostics;
mod plan_cache;
mod prepared_reads;
mod regex_reuse;
mod redundant_scan_limit;
mod row_group_scan;
mod schema_cache;
mod statistics_cache;
mod store;

use pgrx::guc::{GucContext, GucFlags, GucRegistry, GucSetting};
use pgrx::prelude::*;
use pgrx::JsonB;
pgrx::pg_module_magic!();

#[derive(pgrx::PostgresGucEnum, Copy, Clone)]
enum StorageCompression {
    Zstd,
    Lz4,
}
static STORAGE_COMPRESSION: GucSetting<StorageCompression> =
    GucSetting::<StorageCompression>::new(StorageCompression::Zstd);

static ROW_GROUP_ROWS: GucSetting<i32> = GucSetting::<i32>::new(131072);
static PROFILE_EXECUTION: GucSetting<bool> = GucSetting::<bool>::new(false);
static PACKED_SPILL_SORT: GucSetting<bool> = GucSetting::<bool>::new(false);
static ROW_GROUP_SCAN: GucSetting<bool> = GucSetting::<bool>::new(false);
static DICTIONARY_LIMIT_KB: GucSetting<i32> = GucSetting::<i32>::new(1024);
static COLUMN_COMPRESSION: GucSetting<Option<std::ffi::CString>> =
    GucSetting::<Option<std::ffi::CString>>::new(Some(c"{}"));

static MEMORY_LIMIT_MB: GucSetting<i32> = GucSetting::<i32>::new(256);
static RECLAIM_MEMORY: GucSetting<bool> = GucSetting::<bool>::new(true);
static STATISTICS_CACHE_MB: GucSetting<i32> = GucSetting::<i32>::new(8);
static METADATA_CACHE_MB: GucSetting<i32> = GucSetting::<i32>::new(32);

static BATCH_SIZE: GucSetting<i32> = GucSetting::<i32>::new(32768);
static PARTIAL_AGGREGATION_PROBE_ROWS: GucSetting<i32> = GucSetting::<i32>::new(100_000);
static PARTIAL_AGGREGATION_PROBE_PERCENT: GucSetting<i32> = GucSetting::<i32>::new(80);
static FILTER_PUSHDOWN: GucSetting<bool> = GucSetting::<bool>::new(true);
static METADATA_CACHE_ENABLED: GucSetting<bool> = GucSetting::<bool>::new(true);
static CONDITION_CACHE_ENABLED: GucSetting<bool> = GucSetting::<bool>::new(false);
static CACHE_LIMITED_SCANS: GucSetting<bool> = GucSetting::<bool>::new(false);
static CONDITION_COUNT_CACHE_ENABLED: GucSetting<bool> = GucSetting::<bool>::new(false);
static LATE_MATERIALIZATION: GucSetting<bool> = GucSetting::<bool>::new(false);
static PLAN_CACHE_ENABLED: GucSetting<bool> = GucSetting::<bool>::new(true);
static PREPARED_READS: GucSetting<bool> = GucSetting::<bool>::new(true);
static REGEX_REUSE: GucSetting<bool> = GucSetting::<bool>::new(true);
static FAIR_SPILL_POOL: GucSetting<bool> = GucSetting::<bool>::new(false);

#[pg_guard]
pub extern "C-unwind" fn _PG_init() {
    GucRegistry::define_bool_guc(
        c"analytics.profile_execution",
        c"Include physical operator metrics in analytical query profiles",
        c"Diagnostic only; retains the plan until execution finishes and includes rendering in elapsed time.",
        &PROFILE_EXECUTION, GucContext::Userset, GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"analytics.metadata_cache_mb",
        c"Retained decoded Parquet metadata per backend in MiB",
        c"Separate from query memory and statistics caches; changing the budget invalidates cached metadata and plans.",
        &METADATA_CACHE_MB,
        1,
        1024,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"analytics.reclaim_memory",
        c"Release unused native allocator pages after analytical queries",
        c"Uses malloc_trim on Linux/glibc after worker cleanup, including errors; no-op on other platforms. Cost is included in profile elapsed_ms.",
        &RECLAIM_MEMORY,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"analytics.partial_aggregation_probe_rows",
        c"Input rows per partition before checking partial aggregation effectiveness",
        c"Experimental execution tuning; the default preserves the engine's 100000-row probe.",
        &PARTIAL_AGGREGATION_PROBE_ROWS,
        1,
        1_000_000,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"analytics.partial_aggregation_probe_percent",
        c"Distinct-group percentage above which partial aggregation is bypassed",
        c"Experimental execution tuning; 100 disables bypass. Earlier bypass can increase downstream memory use.",
        &PARTIAL_AGGREGATION_PROBE_PERCENT,
        0,
        100,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"analytics.column_compression",
        c"JSON object mapping source column names to zstd or lz4 for new conversions",
        c"Overrides storage_compression for named columns; validated at conversion. Existing segments are unchanged.",
        &COLUMN_COMPRESSION,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"analytics.late_materialization",
        c"Fetch full rows after a selective ordered limit",
        c"Experimental two-pass execution for eligible single-table full-row queries with LIMIT 1 through 10.",
        &LATE_MATERIALIZATION,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"analytics.plan_cache",
        c"Reuse a bounded optimized logical plan for an unchanged visible catalog",
        c"One entry, at most 1 MiB retained payload per backend; volatile and stable functions bypass caching.",
        &PLAN_CACHE_ENABLED,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"analytics.statistics_cache_mb",
        c"Retained file statistics per backend in MiB",
        c"Separate from query execution memory; changing the budget invalidates cached metadata.",
        &STATISTICS_CACHE_MB,
        1,
        1024,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"analytics.memory_limit_mb",
        c"Tracked execution memory per analytical query in MiB",
        c"Bounds DataFusion memory-pool reservations, not total backend RSS or conversion memory.",
        &MEMORY_LIMIT_MB,
        1,
        65536,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"analytics.row_group_rows",
        c"Rows per Parquet row group in new conversions",
        c"Experimental layout control; smaller groups add metadata. Existing segments are unchanged.",
        &ROW_GROUP_ROWS, 1024, 131072, GucContext::Userset, GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"analytics.row_group_scan",
        c"Split filtered scans into row-group ranges when metadata is cached",
        c"Experimental; missing metadata falls back to ordinary scanning. Useful with condition_cache.",
        &ROW_GROUP_SCAN, GucContext::Userset, GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"analytics.dictionary_limit_kb",
        c"Parquet dictionary size limit per column for new conversions",
        c"Larger dictionaries may improve scans but increase conversion memory; existing segments are unchanged.",
        &DICTIONARY_LIMIT_KB,
        64,
        16384,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_enum_guc(
        c"analytics.storage_compression",
        c"Compression codec for newly converted columnar segments",
        c"zstd favors space; lz4 favors decode speed. Existing segments retain their codec.",
        &STORAGE_COMPRESSION,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"analytics.prepared_reads",
        c"Reuse PostgreSQL SPI plans for catalog and segment reads",
        c"PostgreSQL invalidates plans on dependency changes; snapshots and data remain query-local.",
        &PREPARED_READS,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"analytics.regex_reuse",
        c"Reuse regex replacements for repeated string views within a batch",
        c"Bounded batch-local reuse with fallback for high-cardinality inputs.",
        &REGEX_REUSE,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"analytics.fair_spill_pool",
        c"Share execution memory fairly between spillable operators",
        c"Experimental memory scheduling within analytics.memory_limit_mb.",
        &FAIR_SPILL_POOL,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"analytics.metadata_cache",
        c"Reuse decoded Parquet metadata for an unchanged visible catalog",
        c"Bounded per-backend cache; catalog identity is checked on every query.",
        &METADATA_CACHE_ENABLED,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"analytics.packed_spill_sort",
        c"Pack fixed-width keys when sorting aggregate spills",
        c"Experimental; reserves scratch memory and falls back to ordinary sorting when unsupported.",
        &PACKED_SPILL_SORT, GucContext::Userset, GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"analytics.condition_cache",
        c"Skip file ranges previously exhausted without matching rows",
        c"Experimental bounded negative filter cache, invalidated with the visible catalog.",
        &CONDITION_CACHE_ENABLED,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"analytics.cache_limited_scans",
        c"Observe completed filter ranges beneath redundant scan limits",
        c"Experimental and disabled by default; requires condition_cache. Outer result limits remain enforced.",
        &CACHE_LIMITED_SCANS,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"analytics.condition_count_cache",
        c"Reuse completed filtered counts for scans without output columns",
        c"Experimental and disabled by default; requires condition_cache. Invalidated with the visible catalog.",
        &CONDITION_COUNT_CACHE_ENABLED,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"analytics.parquet_filter_pushdown",
        c"Parquet decoder filter pushdown",
        c"Experimental late materialization for selective filters.",
        &FILTER_PUSHDOWN,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"analytics.batch_size",
        c"Arrow execution batch rows",
        c"Controls vector batch size for analytical execution.",
        &BATCH_SIZE,
        1024,
        131072,
        GucContext::Userset,
        GucFlags::default(),
    );
}

fn require_superuser() {
    if !unsafe { pg_sys::superuser() } {
        error!("pg_analytics prototype requires superuser");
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
