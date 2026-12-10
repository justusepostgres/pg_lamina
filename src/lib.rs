mod allocator;
mod append;
mod bgworker;
mod byte_lengths;
mod compact;
mod condition_cache;
mod convert;
mod dictionary_filter;
mod direct_ingest;
mod encoded_counts;
mod engine;
mod exec_v2;
mod format_v2;
mod frequency;
mod grouped_distinct;
mod grouped_lengths;
mod ingest;
mod ingest_v2;
mod int_top_count;
mod late_fetch;
mod late_plan;
#[cfg(feature = "diagnostics")]
mod memory_diagnostics;
mod metadata_fast_path;
mod native_store;
mod ordered_prefix;
mod physical_plan_cache;
mod plan_cache;
mod prepared_reads;
mod provider_v2;
mod redundant_scan_limit;
mod regex_reuse;
mod row_group_scan;
mod schema_cache;
mod sealed_distinct;
mod segment_meta;
mod selection_cache;
mod statistics_cache;
mod store;
mod timestamp_window;
mod top_count;

use pgrx::guc::{GucContext, GucFlags, GucRegistry, GucSetting};
use pgrx::prelude::*;
use pgrx::JsonB;
pgrx::pg_module_magic!();

#[derive(pgrx::PostgresGucEnum, Copy, Clone)]
pub(crate) enum StorageCompression {
    Zstd,
    Lz4,
}
impl StorageCompression {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Zstd => "zstd",
            Self::Lz4 => "lz4",
        }
    }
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

static ROW_GROUP_ROWS: GucSetting<i32> = GucSetting::<i32>::new(131072);
static PROFILE_EXECUTION: GucSetting<bool> = GucSetting::<bool>::new(false);
static USE_FILE_ORDERING: GucSetting<bool> = GucSetting::<bool>::new(true);
static PACKED_SPILL_SORT: GucSetting<bool> = GucSetting::<bool>::new(true);
static ROW_GROUP_SCAN: GucSetting<bool> = GucSetting::<bool>::new(false);
static DICTIONARY_LIMIT_KB: GucSetting<i32> = GucSetting::<i32>::new(1024);
static DISTINCT_RUN_FILTER: GucSetting<bool> = GucSetting::<bool>::new(false);
static SEALED_DISTINCT: GucSetting<bool> = GucSetting::<bool>::new(true);
static INTEGER_FREQUENCY_COLUMN: GucSetting<Option<std::ffi::CString>> =
    GucSetting::<Option<std::ffi::CString>>::new(None);
static REGEXP_REPLACE_COLUMNS: GucSetting<Option<std::ffi::CString>> =
    GucSetting::<Option<std::ffi::CString>>::new(None);
static USE_GROUPED_BYTE_LENGTHS: GucSetting<bool> = GucSetting::<bool>::new(true);
static USE_GROUPED_DISTINCT_PAIRS: GucSetting<bool> = GucSetting::<bool>::new(true);
static GROUPED_DISTINCT_PAIRS: GucSetting<Option<std::ffi::CString>> =
    GucSetting::<Option<std::ffi::CString>>::new(None);
static FREQUENT_TEXT_LENGTHS: GucSetting<Option<std::ffi::CString>> =
    GucSetting::<Option<std::ffi::CString>>::new(None);
static GROUPED_BYTE_LENGTHS: GucSetting<Option<std::ffi::CString>> =
    GucSetting::<Option<std::ffi::CString>>::new(None);
static BYTE_LENGTH_COLUMNS: GucSetting<Option<std::ffi::CString>> =
    GucSetting::<Option<std::ffi::CString>>::new(None);
static INTEGER_FREQUENCY_COLUMNS: GucSetting<Option<std::ffi::CString>> =
    GucSetting::<Option<std::ffi::CString>>::new(None);
static FREQUENCY_DISTINCT_COLUMN: GucSetting<Option<std::ffi::CString>> =
    GucSetting::<Option<std::ffi::CString>>::new(None);
static FREQUENCY_COLUMN: GucSetting<Option<std::ffi::CString>> =
    GucSetting::<Option<std::ffi::CString>>::new(None);
static GROUPED_DISTINCT_LISTS: GucSetting<bool> = GucSetting::<bool>::new(false);
static FREQUENCY_SUMMARY: GucSetting<bool> = GucSetting::<bool>::new(true);
static ORDERED_PREFIX_COLUMNS: GucSetting<Option<std::ffi::CString>> =
    GucSetting::<Option<std::ffi::CString>>::new(None);
static ORDERED_PREFIX: GucSetting<bool> = GucSetting::<bool>::new(true);
static DISTINCT_COLUMN: GucSetting<Option<std::ffi::CString>> =
    GucSetting::<Option<std::ffi::CString>>::new(None);
static INTEGER_ENCODINGS: GucSetting<Option<std::ffi::CString>> =
    GucSetting::<Option<std::ffi::CString>>::new(Some(c"{}"));
static BLOOM_COLUMNS: GucSetting<Option<std::ffi::CString>> =
    GucSetting::<Option<std::ffi::CString>>::new(None);
static COLUMN_DICTIONARY_LIMIT_KB: GucSetting<Option<std::ffi::CString>> =
    GucSetting::<Option<std::ffi::CString>>::new(Some(c"{}"));
static COLUMN_COMPRESSION: GucSetting<Option<std::ffi::CString>> =
    GucSetting::<Option<std::ffi::CString>>::new(Some(c"{}"));

static MEMORY_LIMIT_MB: GucSetting<i32> = GucSetting::<i32>::new(256);
static RECLAIM_MEMORY: GucSetting<bool> = GucSetting::<bool>::new(true);
static STATISTICS_CACHE_MB: GucSetting<i32> = GucSetting::<i32>::new(8);
static METADATA_CACHE_MB: GucSetting<i32> = GucSetting::<i32>::new(32);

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
static BATCH_SIZE: GucSetting<i32> = GucSetting::<i32>::new(32768);
static PARTIAL_AGGREGATION_PROBE_ROWS: GucSetting<i32> = GucSetting::<i32>::new(100_000);
static PARTIAL_AGGREGATION_PROBE_PERCENT: GucSetting<i32> = GucSetting::<i32>::new(80);
static FILTER_PUSHDOWN: GucSetting<bool> = GucSetting::<bool>::new(true);
static METADATA_CACHE_ENABLED: GucSetting<bool> = GucSetting::<bool>::new(true);
static CONDITION_CACHE_ENABLED: GucSetting<bool> = GucSetting::<bool>::new(false);
static CACHE_LIMITED_SCANS: GucSetting<bool> = GucSetting::<bool>::new(false);
static CONDITION_COUNT_CACHE_ENABLED: GucSetting<bool> = GucSetting::<bool>::new(false);
static DECODED_SELECTION_CACHE_MB: GucSetting<i32> = GucSetting::<i32>::new(64);
static DECODED_SELECTION_CACHE_ENABLED: GucSetting<bool> = GucSetting::<bool>::new(false);
const DEFAULT_SELECTION_MB: i32 = 32;
static ROW_SELECTION_CACHE_MB: GucSetting<i32> = GucSetting::<i32>::new(DEFAULT_SELECTION_MB);
static ROW_SELECTION_CACHE_ENABLED: GucSetting<bool> = GucSetting::<bool>::new(false);
static TIMESTAMP_WINDOW: GucSetting<bool> = GucSetting::<bool>::new(true);
static LATE_MATERIALIZATION: GucSetting<bool> = GucSetting::<bool>::new(false);
static PHYSICAL_PLAN_CACHE_ENTRIES: GucSetting<i32> = GucSetting::<i32>::new(1);
static PHYSICAL_PLAN_CACHE: GucSetting<bool> = GucSetting::<bool>::new(false);
static DICTIONARY_FILTER: GucSetting<bool> = GucSetting::<bool>::new(false);
static DIRECT_STATISTICS: GucSetting<bool> = GucSetting::<bool>::new(true);
static ENCODED_COUNTS: GucSetting<bool> = GucSetting::<bool>::new(true);
static PARENT_BUCKET_TOPK: GucSetting<bool> = GucSetting::<bool>::new(true);
static EXACT_TOP_COUNT: GucSetting<bool> = GucSetting::<bool>::new(true);
static INTEGER_PREPASS_CACHE: GucSetting<bool> = GucSetting::<bool>::new(false);
static INTEGER_PREPASS: GucSetting<bool> = GucSetting::<bool>::new(true);
static INTEGER_PREPASS_MIN_ROWS: GucSetting<i32> = GucSetting::<i32>::new(8_000_000);
static PLAN_CACHE_ENABLED: GucSetting<bool> = GucSetting::<bool>::new(true);
static PREPARED_READS: GucSetting<bool> = GucSetting::<bool>::new(true);
static REGEX_REUSE: GucSetting<bool> = GucSetting::<bool>::new(true);
static FAIR_SPILL_POOL: GucSetting<bool> = GucSetting::<bool>::new(true);
static INGEST_BATCH_ROWS: GucSetting<i32> = GucSetting::<i32>::new(131_072);

#[pg_guard]
pub extern "C-unwind" fn _PG_init() {
    bgworker::register_bgworker_if_preloaded();
    GucRegistry::define_enum_guc(
        c"lamina.storage_format",
        c"Columnar storage format for new tables (auto, v1, v2)",
        c"auto uses native granular v2 for direct ingest and v1 Parquet segments for convert_table.",
        &STORAGE_FORMAT,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.integer_prepass",
        c"Use exact integer-key admission before supported count/top-K aggregates",
        c"Enabled by default; bound snapshot input, reserved key discovery, ordinary execution fallback.",
        &INTEGER_PREPASS, GucContext::Userset, GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.integer_prepass_cache",
        c"Reuse exact integer-key discoveries within one immutable catalog snapshot",
        c"Experimental, disabled by default. Separate 1 MiB cache budget; query predicates still reserve query-pool memory.",
        &INTEGER_PREPASS_CACHE, GucContext::Userset, GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"lamina.integer_prepass_min_rows",
        c"Minimum known input cardinality for integer-key admission",
        c"Zero bypasses the cost gate for diagnostics; unknown cardinality otherwise falls back.",
        &INTEGER_PREPASS_MIN_ROWS,
        0,
        i32::MAX,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.dictionary_filter",
        c"Evaluate supported string filters using file-local dictionary codes",
        c"Experimental, disabled by default. Query-owned predicate tables; unsupported shapes use ordinary execution.",
        &DICTIONARY_FILTER, GucContext::Userset, GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.direct_statistics",
        c"Compute supported integer aggregates directly during decoding",
        c"Enabled by default; requires encoded_counts. Uses snapshot-owned reads and bounded reservations.",
        &DIRECT_STATISTICS, GucContext::Userset, GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.encoded_counts",
        c"Use encoded integer frequencies for supported COUNT and SUM aggregates",
        c"Enabled by default. Snapshot-owned reads, query-pool reservations, ordinary execution fallback.",
        &ENCODED_COUNTS, GucContext::Userset, GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.physical_plan_cache",
        c"Reuse a serialized physical plan within the visible catalog generation",
        c"Experimental, disabled by default; up to 64 MiB per backend, additional to query and metadata budgets. Fresh execution state on every reuse.",
        &PHYSICAL_PLAN_CACHE, GucContext::Userset, GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"lamina.physical_plan_cache_entries",
        c"Maximum reusable physical plans per backend",
        c"Plans share the existing 64 MiB limit and least recently used plans are evicted first.",
        &PHYSICAL_PLAN_CACHE_ENTRIES,
        1,
        64,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.parent_bucket_topk",
        c"Count bounded buckets for multi-key top counts",
        c"Enabled by default. Execute the original grouping if an excluded bucket could tie the cutoff.",
        &PARENT_BUCKET_TOPK,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.exact_top_count",
        c"Use certified two-pass execution for supported count/top-K plans",
        c"Enabled by default; exact results or ordinary execution fallback under the same catalog snapshot.",
        &EXACT_TOP_COUNT, GucContext::Userset, GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.profile_execution",
        c"Include physical operator metrics in analytical query profiles",
        c"Diagnostic only; retains the plan until execution finishes and includes rendering in elapsed time.",
        &PROFILE_EXECUTION, GucContext::Userset, GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"lamina.metadata_cache_mb",
        c"Retained decoded Parquet metadata per backend in MiB",
        c"Separate from query memory and statistics caches; changing the budget invalidates cached metadata and plans.",
        &METADATA_CACHE_MB,
        1,
        1024,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.reclaim_memory",
        c"Release unused native allocator pages after analytical queries",
        c"Uses malloc_trim on Linux/glibc after worker cleanup, including errors; no-op on other platforms. Cost is included in profile elapsed_ms.",
        &RECLAIM_MEMORY,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"lamina.partial_aggregation_probe_rows",
        c"Input rows per partition before checking partial aggregation effectiveness",
        c"Experimental execution tuning; the default preserves the engine's 100000-row probe.",
        &PARTIAL_AGGREGATION_PROBE_ROWS,
        1,
        1_000_000,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"lamina.partial_aggregation_probe_percent",
        c"Distinct-group percentage above which partial aggregation is bypassed",
        c"Experimental execution tuning; 100 disables bypass. Earlier bypass can increase downstream memory use.",
        &PARTIAL_AGGREGATION_PROBE_PERCENT,
        0,
        100,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.distinct_run_filter",
        c"Skip adjacent duplicates before a bigint distinct count",
        c"Sample each non-null batch to determine whether filtering will reduce aggregate input.",
        &DISTINCT_RUN_FILTER,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.sealed_distinct",
        c"Use embedded value sets for exact distinct counts",
        c"Falls back to an ordinary scan when any visible segment lacks a usable index.",
        &SEALED_DISTINCT,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"lamina.integer_frequency_column",
        c"Signed integer column to summarize during conversion",
        c"Counts likely frequent values exactly and bounds every other value.",
        &INTEGER_FREQUENCY_COLUMN,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"lamina.regexp_replace_columns",
        c"JSON map from output names to [input column, pattern, replacement]",
        c"Store PostgreSQL regexp_replace results during heap conversion.",
        &REGEXP_REPLACE_COLUMNS,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.use_grouped_byte_lengths",
        c"Use complete grouped byte-length summaries",
        c"Applies only to tables converted with grouped_byte_lengths.",
        &USE_GROUPED_BYTE_LENGTHS,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.use_grouped_distinct_pairs",
        c"Use prepared distinct pairs in matching grouped counts",
        c"Disable to read the ordinary columns of the same table.",
        &USE_GROUPED_DISTINCT_PAIRS,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"lamina.grouped_distinct_pairs",
        c"JSON pair of integer group and bigint distinct value",
        c"Store unique group/value pairs within each converted segment.",
        &GROUPED_DISTINCT_PAIRS,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"lamina.frequent_text_lengths",
        c"JSON pair of text grouping column and measured text column",
        c"Store exact byte totals and minima for frequent groups during conversion.",
        &FREQUENT_TEXT_LENGTHS,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"lamina.grouped_byte_lengths",
        c"JSON pair of integer grouping column and text column",
        c"Summarize nonempty byte lengths per group during conversion.",
        &GROUPED_BYTE_LENGTHS,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"lamina.byte_length_columns",
        c"JSON map from text columns to additional byte-length column names",
        c"Materialize byte lengths during conversion for length and empty-string queries.",
        &BYTE_LENGTH_COLUMNS,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"lamina.integer_frequency_columns",
        c"JSON array of signed integer columns to summarize during conversion",
        c"Store an independent frequency summary for each column.",
        &INTEGER_FREQUENCY_COLUMNS,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"lamina.frequency_distinct_column",
        c"Bigint column for exact distinct sets of frequent nonempty text groups",
        c"Use with lamina.frequency_column during conversion.",
        &FREQUENCY_DISTINCT_COLUMN,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"lamina.frequency_column",
        c"Text column to summarize for top counts during conversion",
        c"Collects exact counts for sampled common values and upper bounds for other values.",
        &FREQUENCY_COLUMN,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.grouped_distinct_lists",
        c"Collect integer distinct values per group before sorting",
        c"Use ordinary aggregation if the value lists exceed the query memory budget.",
        &GROUPED_DISTINCT_LISTS,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.frequency_summary",
        c"Use certified segment frequency summaries",
        c"Uses ordinary aggregation when the summaries cannot prove the top counts.",
        &FREQUENCY_SUMMARY,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.ordered_prefix",
        c"Use certified ordered segment prefixes",
        c"Queries scan normally when the summaries cannot prove their result.",
        &ORDERED_PREFIX,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"lamina.ordered_prefix_columns",
        c"Timestamp and text columns for an ordered prefix",
        c"JSON array of two column names, applied during conversion.",
        &ORDERED_PREFIX_COLUMNS,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"lamina.distinct_column",
        c"Text or signed integer column to index for exact distinct counts during conversion",
        c"An empty setting skips the index. Each indexed segment carries its own exact value set.",
        &DISTINCT_COLUMN,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"lamina.integer_encodings",
        c"JSON object mapping signed integer columns to plain or delta encoding during conversion",
        c"Selected columns use the requested Parquet encoding without a dictionary.",
        &INTEGER_ENCODINGS,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"lamina.bloom_columns",
        c"JSON list of columns indexed for equality lookups during conversion",
        c"Write an adaptive Parquet Bloom filter per indexed column and row group.",
        &BLOOM_COLUMNS,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"lamina.column_dictionary_limit_kb",
        c"Parquet dictionary page limits in KiB for individual columns",
        c"JSON object mapping column names to integers from 64 to 16384 for new conversions.",
        &COLUMN_DICTIONARY_LIMIT_KB,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"lamina.column_compression",
        c"JSON object mapping source column names to zstd or lz4 for new conversions",
        c"Overrides storage_compression for named columns; validated at conversion. Existing segments are unchanged.",
        &COLUMN_COMPRESSION,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.timestamp_window",
        c"Bound wide chronological top-K queries using a narrow timestamp scan",
        c"Uses the same filtered catalog snapshot and retains all timestamp ties.",
        &TIMESTAMP_WINDOW,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.late_materialization",
        c"Fetch full rows after a selective ordered limit",
        c"Experimental two-pass execution for eligible single-table full-row queries with LIMIT 1 through 10.",
        &LATE_MATERIALIZATION,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.plan_cache",
        c"Reuse a bounded optimized logical plan for an unchanged visible catalog",
        c"One entry, at most 1 MiB retained payload per backend; volatile and stable functions bypass caching.",
        &PLAN_CACHE_ENABLED,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"lamina.statistics_cache_mb",
        c"Retained file statistics per backend in MiB",
        c"Separate from query execution memory; changing the budget invalidates cached metadata.",
        &STATISTICS_CACHE_MB,
        1,
        1024,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"lamina.memory_limit_mb",
        c"Tracked execution memory per analytical query in MiB",
        c"Bounds DataFusion memory-pool reservations, not total backend RSS or conversion memory.",
        &MEMORY_LIMIT_MB,
        1,
        65536,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"lamina.row_group_rows",
        c"Rows per Parquet row group in new conversions",
        c"Experimental layout control; smaller groups add metadata. Existing segments are unchanged.",
        &ROW_GROUP_ROWS, 1024, 131072, GucContext::Userset, GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.row_group_scan",
        c"Split filtered scans into row-group ranges when metadata is cached",
        c"Experimental; missing metadata falls back to ordinary scanning. Useful with condition_cache.",
        &ROW_GROUP_SCAN, GucContext::Userset, GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"lamina.dictionary_limit_kb",
        c"Parquet dictionary size limit per column for new conversions",
        c"Larger dictionaries may improve scans but increase conversion memory; existing segments are unchanged.",
        &DICTIONARY_LIMIT_KB,
        64,
        16384,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_enum_guc(
        c"lamina.storage_compression",
        c"Compression codec for newly converted columnar segments",
        c"zstd favors space; lz4 favors decode speed. Existing segments retain their codec.",
        &STORAGE_COMPRESSION,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.prepared_reads",
        c"Reuse PostgreSQL SPI plans for catalog and segment reads",
        c"PostgreSQL invalidates plans on dependency changes; snapshots and data remain query-local.",
        &PREPARED_READS,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.regex_reuse",
        c"Reuse regex replacements for repeated string views within a batch",
        c"Bounded batch-local reuse with fallback for high-cardinality inputs.",
        &REGEX_REUSE,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.fair_spill_pool",
        c"Share execution memory fairly between spillable operators",
        c"Enabled by default; fair memory scheduling within lamina.memory_limit_mb.",
        &FAIR_SPILL_POOL,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.metadata_cache",
        c"Reuse decoded Parquet metadata for an unchanged visible catalog",
        c"Bounded per-backend cache; catalog identity is checked on every query.",
        &METADATA_CACHE_ENABLED,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.use_file_ordering",
        c"Advertise the converted table's physical sort order to the query planner",
        c"Disable to allow unordered scan paths, including cached predicate selections.",
        &USE_FILE_ORDERING,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.packed_spill_sort",
        c"Pack fixed-width keys when sorting aggregate spills",
        c"Enabled by default; reserves scratch memory and falls back to ordinary sorting when unsupported.",
        &PACKED_SPILL_SORT, GucContext::Userset, GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.condition_cache",
        c"Skip file ranges previously exhausted without matching rows",
        c"Experimental bounded negative filter cache, invalidated with the visible catalog.",
        &CONDITION_CACHE_ENABLED,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.cache_limited_scans",
        c"Observe completed filter ranges beneath redundant scan limits",
        c"Experimental and disabled by default; requires condition_cache. Outer result limits remain enforced.",
        &CACHE_LIMITED_SCANS,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.condition_count_cache",
        c"Reuse completed filtered counts for scans without output columns",
        c"Experimental and disabled by default; requires condition_cache. Invalidated with the visible catalog.",
        &CONDITION_COUNT_CACHE_ENABLED,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.row_selection_cache",
        c"Reuse completed predicate row selections",
        c"Experimental and disabled by default; the budget is shared across visible catalog snapshots in a backend.",
        &ROW_SELECTION_CACHE_ENABLED,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"lamina.row_selection_cache_mb",
        c"Memory budget for retained predicate row selections per backend in MiB",
        c"A lower budget takes effect on the next analytics query.",
        &ROW_SELECTION_CACHE_MB,
        0,
        1024,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.decoded_selection_cache",
        c"Cache compact output batches of completed sparse selections",
        c"Requires row_selection_cache. The decoded_selection_cache_mb setting bounds retained output per backend.",
        &DECODED_SELECTION_CACHE_ENABLED,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"lamina.decoded_selection_cache_mb",
        c"Memory budget for retained decoded selections per backend in MiB",
        c"Separate from query execution memory. A lower limit takes effect on the next analytics query.",
        &DECODED_SELECTION_CACHE_MB, 0, 1024, GucContext::Userset, GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"lamina.parquet_filter_pushdown",
        c"Parquet decoder filter pushdown",
        c"Experimental late materialization for selective filters.",
        &FILTER_PUSHDOWN,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"lamina.query_workers",
        c"Worker threads per analytical query (0 = auto-detect CPU cores)",
        c"Also sets the target partition count for parallel operators.",
        &QUERY_WORKERS,
        0,
        256,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"lamina.batch_size",
        c"Arrow execution batch rows",
        c"Controls vector batch size for analytical execution.",
        &BATCH_SIZE,
        1024,
        131072,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"lamina.ingest_batch_rows",
        c"Delta row threshold for automatic statement-trigger flushing",
        c"0 flushes every non-empty INSERT/COPY statement immediately; -1 buffers without auto-flush.",
        &INGEST_BATCH_ROWS,
        -1,
        i32::MAX,
        GucContext::Userset,
        GucFlags::default(),
    );
}

fn require_superuser() {
    if !unsafe { pg_sys::superuser() } {
        error!("pg_lamina prototype requires superuser");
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
fn append_table(source: pg_sys::Oid, destination: &str, cleanup: &str) -> i64 {
    require_superuser();
    append::append(source, destination, cleanup).unwrap_or_else(|e| error!("append failed: {e}"))
}

#[pg_extern]
fn compact_table(destination: &str) -> i64 {
    require_superuser();
    compact::compact(destination).unwrap_or_else(|e| error!("compaction failed: {e}"))
}

#[pg_extern]
fn attach_staging_table(source: pg_sys::Oid, destination: &str) {
    require_superuser();
    ingest::attach_staging_table(source, destination)
        .unwrap_or_else(|e| error!("attach staging table failed: {e}"))
}

#[pg_extern]
fn detach_staging_table(source: pg_sys::Oid, destination: &str) {
    require_superuser();
    ingest::detach_staging_table(source, destination)
        .unwrap_or_else(|e| error!("detach staging table failed: {e}"))
}

#[pg_extern]
fn flush_table(destination: &str) -> i64 {
    require_superuser();
    ingest::flush_table(destination).unwrap_or_else(|e| error!("flush failed: {e}"))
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
    let res = match STORAGE_FORMAT.get() {
        StorageFormat::V1 => direct_ingest::ingest_file(
            path,
            destination,
            &keys,
            schema_table,
            direct_ingest::IngestFormat::Parquet,
        ),
        StorageFormat::Auto | StorageFormat::V2 => ingest_v2::ingest_file_v2(
            path,
            destination,
            &keys,
            schema_table,
            direct_ingest::IngestFormat::Parquet,
        ),
    };
    res.unwrap_or_else(|e| error!("direct parquet ingest failed: {e}"))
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
    trigger: &'a pgrx::PgTrigger<'a>,
) -> std::result::Result<
    Option<PgHeapTuple<'a, pgrx::AllocatedByPostgres>>,
    Box<dyn std::error::Error>,
> {
    ingest::handle_ingest_trigger(trigger)
}

#[pg_trigger]
fn _cleanup_table_trigger<'a>(
    trigger: &'a pgrx::PgTrigger<'a>,
) -> std::result::Result<
    Option<PgHeapTuple<'a, pgrx::AllocatedByPostgres>>,
    Box<dyn std::error::Error>,
> {
    ingest::handle_cleanup_table_trigger(trigger)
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
