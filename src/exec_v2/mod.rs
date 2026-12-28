//! Native vectorized Rust/SIMD OLAP executor for Format v2 tables.
//!
//! Executes supported single-table analytical queries directly over Format v2
//! `8,192`-row granules without DataFusion, Tokio, or Arrow batch overhead,
//! falling back seamlessly to DataFusion for unsupported SQL.

mod code_keyed;
pub(crate) mod codes;
mod dict_fast;
mod dict_header;
pub(crate) mod filter;
pub(crate) mod flat_map;
pub(crate) mod generic;
pub(crate) mod group_by;
mod group_by_fast;
#[cfg(test)]
mod ldk3_tests;
pub(crate) mod plan;
pub(crate) mod pool;
mod scan;
#[cfg(test)]
mod test_util;

use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap},
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering as AtomOrd},
        Arc, Mutex,
    },
};

use ahash::RandomState;
use arrow::{
    array::{
        Array, ArrayRef, BooleanArray, Date32Array, Float32Array, Float64Array, Int16Array,
        Int32Array, Int64Array, StringArray, TimestampMicrosecondArray,
    },
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use serde_json::Value;

use crate::{
    dialect::{parse_query, SqlDialect},
    exec_v2::{
        filter::{
            decode_col, eval_pred_on_granule, pred_cost, prune_granules_native, split_conjuncts,
            Selection,
        },
        plan::{
            try_lower_query_with_oids, AggItem, AggKind, NativePlanKind, NativePred, OrderKeySpec,
        },
    },
    format_v2::{
        index::{
            canonical_f64_bits, pg_f64_cmp, pg_f64_max, pg_f64_min, trim_bpchar_bytes,
            ColumnZoneMaps, KeyValue, KeyValueBpcharExt,
        },
        raw::{RawBlockCursor, RawGranule},
        reader::PartReader,
        ColType, ColTypeExt,
    },
    provider_v2::V2TableDesc,
};

const MAX_RESULT_ROWS: usize = 10_000;
/// Most output rows of one granule resolved by integer-dictionary point lookups (more
/// expand the granule once).
const POINT_LOOKUP_MAX_ROWS: usize = 64;
const GRANULE_CHUNK: usize = 16;
const DISTINCT_BUCKETS: usize = 256;

/// Multi-table catalog passed into `try_execute_native_multi` and `generic::execute_query_multi`,
/// keyed by lowercased table name.
pub(crate) type CatalogMap = HashMap<String, Arc<V2TableDesc>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ExecPath {
    FastPath,
    MetadataOnly,
    #[default]
    Generic,
}

impl ExecPath {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            ExecPath::FastPath => "fast_path",
            ExecPath::MetadataOnly => "metadata_only",
            ExecPath::Generic => "generic",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct ExecStats {
    pub execution_path: ExecPath,
    pub mode: &'static str,
    pub parts_total: usize,
    pub parts_pruned: usize,
    pub granules_total: usize,
    pub granules_scanned: usize,
    pub granules_pruned: usize,
    pub rows_scanned: u64,
    pub peak_memory_bytes: usize,
    pub projection_used: Option<String>,
}

impl ExecStats {
    pub(crate) fn parts_scanned(&self) -> usize {
        self.parts_total.saturating_sub(self.parts_pruned)
    }

    pub(crate) fn add_pre_pruned(&mut self, pruned_parts: usize, pruned_granules: usize) {
        self.parts_total += pruned_parts;
        self.parts_pruned += pruned_parts;
        self.granules_total += pruned_granules;
        self.granules_pruned += pruned_granules;
    }

    pub(crate) fn format_explain_lines(&self) -> Vec<String> {
        let mut lines = vec![
            format!("Execution Path: {}", self.execution_path.as_str()),
            format!("Execution Mode: {}", self.mode),
            format!("Parts Total: {}", self.parts_total),
            format!("Parts Scanned: {}", self.parts_scanned()),
            format!("Parts Pruned: {}", self.parts_pruned),
            format!("Granules Total: {}", self.granules_total),
            format!("Granules Scanned: {}", self.granules_scanned),
            format!("Granules Pruned: {}", self.granules_pruned),
            format!("Rows Scanned: {}", self.rows_scanned),
        ];
        if let Some(ref proj) = self.projection_used {
            lines.push(format!("Projection Used: {proj}"));
        }
        lines
    }
}

fn max_memory_bytes_from_mb(max_memory_mb: usize) -> Option<usize> {
    if max_memory_mb == 0 {
        None
    } else {
        Some(max_memory_mb.saturating_mul(1024 * 1024))
    }
}

/// Entrypoint called by `engine.rs` (or `bgworker.rs`) for 0, 1, or N Format v2 tables,
/// returning execution rows alongside `ExecStats`.
pub(crate) fn try_execute_native_multi_with_stats(
    sql: &str,
    catalog: &CatalogMap,
    workers: usize,
    dialect: SqlDialect,
    max_memory_mb: usize,
) -> Result<Option<(Vec<Value>, ExecStats)>, String> {
    let query = parse_query(sql, dialect)?;
    plan::check_unsupported_table_factors(&query)?;
    let workers = workers.clamp(1, crate::MAX_QUERY_WORKERS);
    if catalog.len() == 1 {
        if let Some(desc) = catalog.values().next() {
            if let Some(res) =
                try_execute_fast_path_with_stats(&query, desc, workers, dialect, max_memory_mb)?
            {
                return Ok(Some(res));
            }
        }
    }
    let res = generic::execute_query_multi_with_stats(
        &query,
        catalog,
        dialect,
        workers,
        max_memory_bytes_from_mb(max_memory_mb),
    )?;
    Ok(Some(res))
}

/// Entrypoint called by `engine.rs` (or `bgworker.rs`) for 0, 1, or N Format v2 tables.
/// Preserves the specialized 1-table SIMD fast-path when `catalog.len() == 1` and
/// `try_lower_query_with_oids` matches, and delegates everything else to `generic::execute_query_multi`.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn try_execute_native_multi(
    sql: &str,
    catalog: &CatalogMap,
    workers: usize,
    dialect: SqlDialect,
) -> Result<Option<Vec<Value>>, String> {
    try_execute_native_multi_with_stats(sql, catalog, workers, dialect, 256)
        .map(|opt| opt.map(|(rows, _)| rows))
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn try_execute_native_with_stats(
    sql: &str,
    desc: &V2TableDesc,
    workers: usize,
    dialect: SqlDialect,
    max_memory_mb: usize,
) -> Result<Option<(Vec<Value>, ExecStats)>, String> {
    let query = parse_query(sql, dialect)?;
    plan::check_unsupported_table_factors(&query)?;
    let workers = workers.clamp(1, crate::MAX_QUERY_WORKERS);
    if !desc.name.is_empty() {
        if let Some(res) =
            try_execute_fast_path_with_stats(&query, desc, workers, dialect, max_memory_mb)?
        {
            return Ok(Some(res));
        }
    }
    let mut catalog = CatalogMap::new();
    if !desc.name.is_empty() {
        catalog.insert(desc.name.to_ascii_lowercase(), Arc::new(desc.clone()));
    }
    let res = generic::execute_query_multi_with_stats(
        &query,
        &catalog,
        dialect,
        workers,
        max_memory_bytes_from_mb(max_memory_mb),
    )?;
    Ok(Some(res))
}

/// Entrypoint called by `engine.rs` (or `bgworker.rs`) for a single Format v2 table.
/// Parses `sql` with `dialect`, runs the specialized SIMD fast-path when `try_lower_query`
/// matches, and transparently falls back to the general vectorized evaluator (`generic`)
/// for arbitrary ClickHouse / SQL queries.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn try_execute_native(
    sql: &str,
    desc: &V2TableDesc,
    workers: usize,
    dialect: SqlDialect,
) -> Result<Option<Vec<Value>>, String> {
    try_execute_native_with_stats(sql, desc, workers, dialect, 256)
        .map(|opt| opt.map(|(rows, _)| rows))
}

/// Dry-run `EXPLAIN` planner for a single table (zero `.bin` data reads).
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn plan_explain(
    sql: &str,
    desc: &V2TableDesc,
    dialect: SqlDialect,
) -> Result<ExecStats, String> {
    let mut catalog = CatalogMap::new();
    if !desc.name.is_empty() {
        catalog.insert(desc.name.to_ascii_lowercase(), Arc::new(desc.clone()));
    }
    plan_explain_multi(sql, &catalog, dialect)
}

/// Dry-run `EXPLAIN` planner for 0, 1, or N tables (zero `.bin` data reads).
pub(crate) fn plan_explain_multi(
    sql: &str,
    catalog: &CatalogMap,
    dialect: SqlDialect,
) -> Result<ExecStats, String> {
    let query = parse_query(sql, dialect)?;
    plan::check_unsupported_table_factors(&query)?;
    if catalog.len() == 1 {
        if let Some(desc) = catalog.values().next() {
            if !desc.name.is_empty() {
                if let Some(stats) = try_plan_fast_path(&query, desc)? {
                    return Ok(stats);
                }
            }
        }
    }
    generic::explain_query_multi(&query, catalog, dialect)
}

fn try_plan_fast_path(
    query: &sqlparser::ast::Query,
    desc: &V2TableDesc,
) -> Result<Option<ExecStats>, String> {
    let pg_oids = desc.pg_oids_from_parts();
    let Some(mut plan) = try_lower_query_with_oids(query, &desc.name, &desc.schema, &pg_oids)
    else {
        return Ok(None);
    };
    let bounded_ordered_scan = matches!(
        &plan.kind,
        NativePlanKind::ScanSelect { order_by, limit: Some(l), offset, .. }
            if !order_by.is_empty() && l.saturating_add(*offset) <= 1024
    );
    if let Some(f) = plan.filter.as_mut() {
        if bounded_ordered_scan {
            filter::attach_token_like_masks(f, &desc.parts, 1)?;
        } else {
            filter::attach_dict_like_masks(f, &desc.parts, 1)?;
        }
    }
    let parts_total = desc.total_parts();
    let granules_total = desc.total_granules();
    let zero_stats = |execution_path: ExecPath, mode: &'static str| ExecStats {
        execution_path,
        mode,
        parts_total,
        parts_pruned: parts_total,
        granules_total,
        granules_scanned: 0,
        granules_pruned: granules_total,
        rows_scanned: 0,
        peak_memory_bytes: 0,
        projection_used: None,
    };

    let stats = match &mut plan.kind {
        NativePlanKind::UngroupedAgg { aggs } => {
            let col_types: Vec<ColType> = desc
                .schema
                .fields()
                .iter()
                .map(|f| ColType::from_arrow(f.data_type()))
                .collect::<Result<Vec<_>, _>>()?;
            if plan.filter.is_none()
                && aggs.iter().all(|a| match a.kind {
                    AggKind::CountStar | AggKind::CountNull => true,
                    AggKind::CountCol(c)
                    | AggKind::MinCol(c)
                    | AggKind::MaxCol(c)
                    | AggKind::SumCol { col: c, .. }
                    | AggKind::AvgCol { col: c, .. } => col_types[c].is_fixed_width(),
                    _ => false,
                })
            {
                zero_stats(ExecPath::MetadataOnly, "metadata_only")
            } else if plan.filter.as_ref().is_some_and(|f| {
                !aggs.is_empty()
                    && aggs.iter().all(|a| matches!(a.kind, AggKind::CountStar))
                    && !pred_has_bpchar(desc, f)
            }) && dict_fast::can_count_star_from_code_counts(
                desc,
                plan.filter.as_ref().unwrap(),
            )? {
                zero_stats(ExecPath::FastPath, "dict_fast_count")
            } else if matches!((aggs.as_slice(), plan.filter.as_ref()), ([agg], None)
            if matches!(agg.kind, AggKind::CountDistinct(c) if if col_types[c] == ColType::Utf8 {
                !desc.is_bpchar(c) && dict_fast::can_count_distinct_dict(desc, c)?
            } else {
                dict_header::can_count_distinct_int_dict(desc, c)?
            })) {
                zero_stats(ExecPath::MetadataOnly, "dict_distinct")
            } else {
                let (_, mut st) =
                    build_pruned_chunks_with_stats(&desc.parts, plan.filter.as_ref(), 1)?;
                st.add_pre_pruned(desc.pruned_parts, desc.pruned_granules);
                st.execution_path = ExecPath::FastPath;
                st.mode = "ungrouped_agg";
                st.rows_scanned = 0;
                st
            }
        }
        NativePlanKind::GroupBy {
            group_keys,
            aggs,
            outputs,
            having,
            order_by,
            limit,
            offset,
        } => group_by::plan_explain_group_by(
            desc,
            plan.filter.as_ref(),
            group_keys,
            aggs,
            outputs,
            *having,
            order_by,
            *limit,
            *offset,
        )?,
        NativePlanKind::ScanSelect {
            projections,
            order_by,
            limit,
            offset,
        } => {
            for spec in order_by.iter_mut() {
                spec.is_bpchar = desc.is_bpchar(spec.col);
            }
            if *limit == Some(0) {
                zero_stats(ExecPath::FastPath, "scan_limit_zero")
            } else {
                let filter_bpchar = plan
                    .filter
                    .as_ref()
                    .is_some_and(|f| pred_has_bpchar(desc, f));
                let order_bpchar = order_by.iter().any(|s| s.is_bpchar);
                if !filter_bpchar
                    && dict_header::can_scan_eq_from_code_counts(
                        desc,
                        plan.filter.as_ref(),
                        projections,
                        order_by,
                    )?
                {
                    zero_stats(ExecPath::FastPath, "dict_eq_lookup")
                } else if !filter_bpchar
                    && !order_bpchar
                    && dict_header::can_scan_order_by_dict(
                        desc,
                        plan.filter.as_ref(),
                        projections,
                        order_by,
                        *limit,
                        *offset,
                    )?
                {
                    zero_stats(ExecPath::FastPath, "dict_order_by")
                } else {
                    let (_, mut st) =
                        build_pruned_chunks_with_stats(&desc.parts, plan.filter.as_ref(), 1)?;
                    st.add_pre_pruned(desc.pruned_parts, desc.pruned_granules);
                    st.execution_path = ExecPath::FastPath;
                    st.mode = "scan_select";
                    st.rows_scanned = 0;
                    st
                }
            }
        }
    };
    Ok(Some(stats))
}

fn try_execute_fast_path_with_stats(
    query: &sqlparser::ast::Query,
    desc: &V2TableDesc,
    workers: usize,
    dialect: SqlDialect,
    max_memory_mb: usize,
) -> Result<Option<(Vec<Value>, ExecStats)>, String> {
    let pg_oids = desc.pg_oids_from_parts();
    let Some(mut plan) = try_lower_query_with_oids(query, &desc.name, &desc.schema, &pg_oids)
    else {
        return Ok(None);
    };
    // A bounded ordered scan visits few granules: `LIKE` then resolves only their rows'
    // dictionary entries instead of prebuilding masks over every dictionary, unless a
    // token index answers without reading the dictionary.
    let bounded_ordered_scan = matches!(
        &plan.kind,
        NativePlanKind::ScanSelect { order_by, limit: Some(l), offset, .. }
            if !order_by.is_empty() && l.saturating_add(*offset) <= 1024
    );
    if let Some(f) = plan.filter.as_mut() {
        if bounded_ordered_scan {
            filter::attach_token_like_masks(f, &desc.parts, workers)?;
        } else {
            filter::attach_dict_like_masks(f, &desc.parts, workers)?;
        }
    }
    let res = match &mut plan.kind {
        NativePlanKind::UngroupedAgg { aggs } => {
            exec_ungrouped_agg_with_stats(desc, plan.filter.as_ref(), aggs, workers, dialect)?
        }
        NativePlanKind::GroupBy {
            group_keys,
            aggs,
            outputs,
            having,
            order_by,
            limit,
            offset,
        } => group_by::exec_group_by_with_stats(
            desc,
            plan.filter.as_ref(),
            group_keys,
            aggs,
            outputs,
            *having,
            order_by,
            *limit,
            *offset,
            workers,
            max_memory_mb,
            dialect,
        )?,
        NativePlanKind::ScanSelect {
            projections,
            order_by,
            limit,
            offset,
        } => {
            for spec in order_by.iter_mut() {
                spec.is_bpchar = desc.is_bpchar(spec.col);
            }
            exec_scan_select_with_stats(
                desc,
                plan.filter.as_ref(),
                projections,
                order_by,
                *limit,
                *offset,
                workers,
            )?
        }
    };
    Ok(Some(res))
}

fn patch_non_finite_json<I>(rows: &mut [Value], col_name: &str, values: I)
where
    I: Iterator<Item = Option<f64>>,
{
    for (row_val, opt_v) in rows.iter_mut().zip(values) {
        if let Some(v) = opt_v {
            if !v.is_finite() {
                let label = if v.is_nan() {
                    "NaN"
                } else if v.is_sign_negative() {
                    "-Infinity"
                } else {
                    "Infinity"
                };
                if let Some(obj) = row_val.as_object_mut() {
                    obj.insert(col_name.to_string(), Value::String(label.to_string()));
                }
            }
        }
    }
}

pub(crate) fn serialize_batch_to_json(batch: &RecordBatch) -> Result<Vec<Value>, String> {
    if batch.num_rows() == 0 {
        return Ok(Vec::new());
    }
    let mut writer = arrow_json::WriterBuilder::new()
        .with_explicit_nulls(true)
        .build::<_, arrow_json::writer::JsonArray>(Vec::new());
    writer
        .write_batches(&[batch])
        .map_err(|e| format!("arrow_json write: {e}"))?;
    writer
        .finish()
        .map_err(|e| format!("arrow_json finish: {e}"))?;
    let mut rows: Vec<Value> =
        serde_json::from_slice(&writer.into_inner()).map_err(|e| format!("json parse: {e}"))?;
    for (col_idx, field) in batch.schema().fields().iter().enumerate() {
        match field.data_type() {
            DataType::Float64 => {
                let arr = batch
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .expect("Float64Array");
                patch_non_finite_json(&mut rows, field.name(), arr.iter());
            }
            DataType::Float32 => {
                let arr = batch
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .expect("Float32Array");
                patch_non_finite_json(
                    &mut rows,
                    field.name(),
                    arr.iter().map(|v| v.map(f64::from)),
                );
            }
            _ => {}
        }
    }
    Ok(rows)
}

/// Radix bucket of a `COUNT(DISTINCT)` value (independent of the flat sets' slot hash).
#[inline]
fn hash_u64_bucket(v: i64) -> usize {
    flat_map::radix_256(v as u64)
}

/// Build list of `(part_idx, granule_chunk)` work units after PK + zone-map pruning.
///
/// Chunks hold up to `GRANULE_CHUNK` granules, shrinking when few granules survive pruning so
/// every worker still gets ~4 work units (selective queries don't starve threads).
pub(crate) fn build_pruned_chunks_with_stats(
    parts: &[Arc<PartReader>],
    filter: Option<&NativePred>,
    workers: usize,
) -> Result<(Vec<(usize, Vec<usize>)>, ExecStats), String> {
    let pruned: Vec<Vec<usize>> = parts
        .iter()
        .map(|part| prune_granules_native(part, filter))
        .collect::<Result<_, _>>()?;
    let parts_total = parts.len();
    let parts_pruned = pruned.iter().filter(|g| g.is_empty()).count();
    let granules_total: usize = parts.iter().map(|p| p.meta().granule_count as usize).sum();
    let granules_scanned: usize = pruned.iter().map(Vec::len).sum();
    let granules_scanned = granules_scanned.min(granules_total);
    let granules_pruned = granules_total.saturating_sub(granules_scanned);
    let rows_scanned: u64 = pruned
        .iter()
        .enumerate()
        .map(|(p_idx, gs)| {
            let meta = parts[p_idx].meta();
            gs.iter()
                .map(|&g| meta.granule_row_count(g) as u64)
                .sum::<u64>()
        })
        .sum();
    let chunk_size = adaptive_chunk_size(granules_scanned, workers);
    let mut chunks = Vec::with_capacity(granules_scanned.div_ceil(chunk_size) + parts.len());
    for (p_idx, granules) in pruned.iter().enumerate() {
        for ch in granules.chunks(chunk_size) {
            chunks.push((p_idx, ch.to_vec()));
        }
    }
    let stats = ExecStats {
        execution_path: ExecPath::FastPath,
        mode: "fast_path",
        parts_total,
        parts_pruned,
        granules_total,
        granules_scanned,
        granules_pruned,
        rows_scanned,
        peak_memory_bytes: 0,
        projection_used: None,
    };
    Ok((chunks, stats))
}

#[allow(dead_code)]
fn build_pruned_chunks(
    parts: &[Arc<PartReader>],
    filter: Option<&NativePred>,
    workers: usize,
) -> Result<Vec<(usize, Vec<usize>)>, String> {
    build_pruned_chunks_with_stats(parts, filter, workers).map(|(c, _)| c)
}

#[inline]
fn adaptive_chunk_size(total_granules: usize, workers: usize) -> usize {
    (total_granules / (workers.max(1) * 4)).clamp(1, GRANULE_CHUNK)
}

/// Evaluate ordered conjuncts on a single granule.
fn eval_conjuncts_on_granule(
    part: &PartReader,
    cursors: &mut BTreeMap<usize, RawBlockCursor>,
    g: usize,
    rows: usize,
    ordered_preds: &[&NativePred],
) -> Result<Selection, String> {
    eval_conjuncts_from(part, cursors, g, rows, ordered_preds, Selection::All)
}

/// Evaluate ordered conjuncts on the rows `sel` of a single granule.
fn eval_conjuncts_from(
    part: &PartReader,
    cursors: &mut BTreeMap<usize, RawBlockCursor>,
    g: usize,
    rows: usize,
    ordered_preds: &[&NativePred],
    mut sel: Selection,
) -> Result<Selection, String> {
    for p in ordered_preds {
        sel = eval_pred_on_granule(part, cursors, g, rows, p, sel)?;
        if sel.is_empty() {
            return Ok(Selection::None);
        }
    }
    Ok(sel)
}

/// Per-column accumulator state for ungrouped aggregates.
pub(crate) use lamina_core::agg::utf8_char_len;

struct ColAggState {
    is_bpchar: bool,
    count: u64,
    sum_i128: i128,
    sum_char_len: i128,
    sum_f64: f64,
    sum_f64_overflow: bool,
    min_i64: Option<i64>,
    max_i64: Option<i64>,
    min_f64: Option<f64>,
    max_f64: Option<f64>,
    min_str: Option<Vec<u8>>,
    max_str: Option<Vec<u8>>,
}

impl ColAggState {
    fn new_typed(is_bpchar: bool) -> Self {
        Self {
            is_bpchar,
            count: 0,
            sum_i128: 0,
            sum_char_len: 0,
            sum_f64: 0.0,
            sum_f64_overflow: false,
            min_i64: None,
            max_i64: None,
            min_f64: None,
            max_f64: None,
            min_str: None,
            max_str: None,
        }
    }

    fn merge(&mut self, other: &Self) {
        self.count += other.count;
        self.sum_i128 += other.sum_i128;
        self.sum_char_len += other.sum_char_len;
        lamina_core::agg::f64_sum_merge(
            &mut self.sum_f64,
            &mut self.sum_f64_overflow,
            other.sum_f64,
            other.sum_f64_overflow,
        );
        if let Some(v) = other.min_i64 {
            self.min_i64 = Some(self.min_i64.map_or(v, |cur| cur.min(v)));
        }
        if let Some(v) = other.max_i64 {
            self.max_i64 = Some(self.max_i64.map_or(v, |cur| cur.max(v)));
        }
        if let Some(v) = other.min_f64 {
            self.min_f64 = Some(self.min_f64.map_or(v, |cur| pg_f64_min(cur, v)));
        }
        if let Some(v) = other.max_f64 {
            self.max_f64 = Some(self.max_f64.map_or(v, |cur| pg_f64_max(cur, v)));
        }
        if let Some(ref v) = other.min_str {
            let vb = if self.is_bpchar {
                trim_bpchar_bytes(v)
            } else {
                v.as_slice()
            };
            if self.min_str.as_ref().map_or(true, |cur| {
                let cb = if self.is_bpchar {
                    trim_bpchar_bytes(cur)
                } else {
                    cur.as_slice()
                };
                vb < cb
            }) {
                self.min_str = Some(v.clone());
            }
        }
        if let Some(ref v) = other.max_str {
            let vb = if self.is_bpchar {
                trim_bpchar_bytes(v)
            } else {
                v.as_slice()
            };
            if self.max_str.as_ref().map_or(true, |cur| {
                let cb = if self.is_bpchar {
                    trim_bpchar_bytes(cur)
                } else {
                    cur.as_slice()
                };
                vb > cb
            }) {
                self.max_str = Some(v.clone());
            }
        }
    }
}

enum DistinctState {
    Int(Vec<Vec<i64>>),
    F64(Vec<Vec<u64>>),
    Utf8 {
        has_empty: bool,
        is_bpchar: bool,
        buckets: Vec<group_by::StrScatterBucket>,
    },
}

const DISTINCT_STR_BUCKETS: usize = 64;

impl DistinctState {
    fn new(col_type: ColType, is_bpchar: bool) -> Self {
        if col_type == ColType::Utf8 {
            Self::Utf8 {
                has_empty: false,
                is_bpchar,
                buckets: (0..DISTINCT_STR_BUCKETS)
                    .map(|_| group_by::StrScatterBucket::new())
                    .collect(),
            }
        } else if col_type == ColType::F64 {
            Self::F64((0..DISTINCT_BUCKETS).map(|_| Vec::new()).collect())
        } else {
            Self::Int((0..DISTINCT_BUCKETS).map(|_| Vec::new()).collect())
        }
    }
}

fn exec_ungrouped_agg_with_stats(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    aggs: &[AggItem],
    workers: usize,
    dialect: SqlDialect,
) -> Result<(Vec<Value>, ExecStats), String> {
    let parts_total = desc.total_parts();
    let granules_total = desc.total_granules();
    let zero_stats = |execution_path: ExecPath, mode: &'static str| ExecStats {
        execution_path,
        mode,
        parts_total,
        parts_pruned: parts_total,
        granules_total,
        granules_scanned: 0,
        granules_pruned: granules_total,
        rows_scanned: 0,
        peak_memory_bytes: 0,
        projection_used: None,
    };
    let col_types: Vec<ColType> = desc
        .schema
        .fields()
        .iter()
        .map(|f| ColType::from_arrow(f.data_type()))
        .collect::<Result<Vec<_>, _>>()?;

    // 0-data-read metadata fast path when unfiltered and only COUNT(*)/COUNT(col)/MIN/MAX/SUM/AVG
    // on fixed-width columns (answered in < 1 ms from `.mm` zone maps).
    if filter.is_none()
        && aggs.iter().all(|a| match a.kind {
            AggKind::CountStar | AggKind::CountNull => true,
            AggKind::CountCol(c)
            | AggKind::MinCol(c)
            | AggKind::MaxCol(c)
            | AggKind::SumCol { col: c, .. }
            | AggKind::AvgCol { col: c, .. } => col_types[c].is_fixed_width(),
            _ => false,
        })
    {
        let total_rows: u64 = desc.parts.iter().map(|p| p.meta().row_count).sum();
        let mut col_states: BTreeMap<usize, ColAggState> = BTreeMap::new();
        for a in aggs {
            let col_opt = match a.kind {
                AggKind::CountCol(c)
                | AggKind::MinCol(c)
                | AggKind::MaxCol(c)
                | AggKind::SumCol { col: c, .. }
                | AggKind::AvgCol { col: c, .. } => Some(c),
                _ => None,
            };
            if let Some(c) = col_opt {
                if col_states.contains_key(&c) {
                    continue;
                }
                let mut st = ColAggState::new_typed(desc.is_bpchar(c));
                let ct = col_types[c];
                for part in &desc.parts {
                    let meta = part.meta();
                    if meta.granule_count == 0 {
                        continue;
                    }
                    let zm = part.zone_maps(c)?;
                    if let ColumnZoneMaps::Fixed(entries) = zm {
                        for (g, e) in entries.iter().enumerate() {
                            let g_rows = meta.granule_row_count(g);
                            if e.null_count as usize == g_rows {
                                continue;
                            }
                            st.count += (g_rows - e.null_count as usize) as u64;
                            if ct == ColType::F64 {
                                let lo = e.min_f64();
                                let hi = if e.f64_has_nan() {
                                    f64::NAN
                                } else {
                                    e.max_f64()
                                };
                                st.min_f64 = Some(st.min_f64.map_or(lo, |cur| pg_f64_min(cur, lo)));
                                st.max_f64 = Some(st.max_f64.map_or(hi, |cur| pg_f64_max(cur, hi)));
                                lamina_core::agg::f64_sum_merge(
                                    &mut st.sum_f64,
                                    &mut st.sum_f64_overflow,
                                    e.sum_f64(),
                                    e.f64_overflow(),
                                );
                            } else {
                                let lo = e.min_i64();
                                let hi = e.max_i64();
                                st.min_i64 = Some(st.min_i64.map_or(lo, |cur| cur.min(lo)));
                                st.max_i64 = Some(st.max_i64.map_or(hi, |cur| cur.max(hi)));
                                st.sum_i128 += e.sum_i128();
                            }
                        }
                    }
                }
                col_states.insert(c, st);
            }
        }
        let rows = build_agg_result_json(
            aggs,
            &col_types,
            total_rows,
            &col_states,
            &BTreeMap::new(),
            dialect,
        )?;
        return Ok((rows, zero_stats(ExecPath::MetadataOnly, "metadata_only")));
    }

    // `COUNT(*)` under predicates on one dictionary column: summed from `LDK3` per-code
    // row counts (no row scan). Skipped for `bpchar` whose blank-insensitive comparisons
    // trim trailing spaces.
    if let Some(f) = filter {
        if !aggs.is_empty()
            && aggs.iter().all(|a| matches!(a.kind, AggKind::CountStar))
            && !pred_has_bpchar(desc, f)
        {
            if let Some(n) = dict_fast::count_star_from_code_counts(desc, f, workers)? {
                let rows = build_agg_result_json(
                    aggs,
                    &col_types,
                    n,
                    &BTreeMap::new(),
                    &BTreeMap::new(),
                    dialect,
                )?;
                return Ok((rows, zero_stats(ExecPath::FastPath, "dict_fast_count")));
            }
        }
    }

    // Unfiltered `COUNT(DISTINCT col)` on sorted string or integer dictionaries: answered
    // from the dictionaries alone (no row scan). Skipped for `bpchar` where differently-padded
    // dictionary entries collapse to the same distinct value.
    if let ([agg], None) = (aggs, filter) {
        if let AggKind::CountDistinct(c) = agg.kind {
            let from_dicts = if col_types[c] == ColType::Utf8 {
                if desc.is_bpchar(c) {
                    None
                } else {
                    dict_fast::count_distinct_dict(desc, c, workers)?
                }
            } else {
                dict_header::count_distinct_int_dict(desc, c, workers)?
            };
            if let Some(n) = from_dicts {
                let total_rows: u64 = desc.parts.iter().map(|p| p.meta().row_count).sum();
                let rows = build_agg_result_json(
                    aggs,
                    &col_types,
                    total_rows,
                    &BTreeMap::new(),
                    &BTreeMap::from([(c, n)]),
                    dialect,
                )?;
                return Ok((rows, zero_stats(ExecPath::MetadataOnly, "dict_distinct")));
            }
        }
    }

    // Collect unique columns needed for standard aggs vs COUNT(DISTINCT).
    let mut agg_cols: BTreeSet<usize> = BTreeSet::new();
    let mut distinct_cols: BTreeSet<usize> = BTreeSet::new();
    for a in aggs {
        match a.kind {
            AggKind::CountStar | AggKind::CountNull => {}
            AggKind::CountCol(c)
            | AggKind::SumCol { col: c, .. }
            | AggKind::AvgCol { col: c, .. }
            | AggKind::SumOctetLength(c)
            | AggKind::SumCharLength(c)
            | AggKind::AvgOctetLength(c)
            | AggKind::AvgCharLength(c)
            | AggKind::MinCol(c)
            | AggKind::MaxCol(c) => {
                agg_cols.insert(c);
            }
            AggKind::CountDistinct(c) => {
                distinct_cols.insert(c);
            }
        }
    }
    let agg_col_list: Vec<usize> = agg_cols.into_iter().collect();
    let distinct_col_list: Vec<usize> = distinct_cols.into_iter().collect();

    let (chunks, mut scan_stats) = build_pruned_chunks_with_stats(&desc.parts, filter, workers)?;
    scan_stats.add_pre_pruned(desc.pruned_parts, desc.pruned_granules);
    scan_stats.execution_path = ExecPath::FastPath;
    scan_stats.mode = "ungrouped_agg";
    let hasher_state = RandomState::with_seeds(0x517cc1b727220a95, 0x1, 0x2, 0x3);

    struct ThreadAgg {
        count_star: u64,
        cols: Vec<ColAggState>,
        distincts: Vec<DistinctState>,
    }

    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);

    let thread_results: Vec<ThreadAgg> = pool::run_parallel(thread_count, |_| {
        let parts = &desc.parts;
        let chunks_ref = &chunks;
        let next_ref = &next_chunk;
        let agg_cols_ref = &agg_col_list;
        let dist_cols_ref = &distinct_col_list;
        let col_types_ref = &col_types;
        let err_ref = &first_err;
        let hs = hasher_state.clone();
        {
            let mut local = ThreadAgg {
                count_star: 0,
                cols: agg_cols_ref
                    .iter()
                    .map(|&c| ColAggState::new_typed(desc.is_bpchar(c)))
                    .collect(),
                distincts: dist_cols_ref
                    .iter()
                    .map(|&c| DistinctState::new(col_types_ref[c], desc.is_bpchar(c)))
                    .collect(),
            };
            let mut cur_part_idx: Option<usize> = None;
            let mut cursors: BTreeMap<usize, RawBlockCursor> = BTreeMap::new();
            let mut ordered_preds: Vec<&NativePred> = Vec::new();

            loop {
                if err_ref.lock().unwrap().is_some() {
                    break;
                }
                let idx = next_ref.fetch_add(1, AtomOrd::Relaxed);
                if idx >= chunks_ref.len() {
                    break;
                }
                let (p_idx, ref granules) = chunks_ref[idx];
                let part = &parts[p_idx];
                if cur_part_idx != Some(p_idx) {
                    cursors.clear();
                    cur_part_idx = Some(p_idx);
                    ordered_preds.clear();
                    if let Some(f) = filter {
                        split_conjuncts(f, &mut ordered_preds);
                        ordered_preds.sort_by_key(|p| pred_cost(p, part));
                    }
                }

                let res = (|| -> Result<(), String> {
                    let pure_count_single = agg_cols_ref.is_empty()
                        && dist_cols_ref.is_empty()
                        && ordered_preds.len() == 1;
                    for &g in granules {
                        let g_rows = part.meta().granule_row_count(g);
                        if pure_count_single {
                            if let Some(cnt) =
                                crate::exec_v2::filter::try_count_single_pred_on_granule(
                                    part,
                                    &mut cursors,
                                    g,
                                    g_rows,
                                    ordered_preds[0],
                                )?
                            {
                                local.count_star += cnt;
                                continue;
                            }
                        }
                        let sel = if ordered_preds.is_empty() {
                            Selection::All
                        } else {
                            eval_conjuncts_on_granule(
                                part,
                                &mut cursors,
                                g,
                                g_rows,
                                &ordered_preds,
                            )?
                        };
                        if sel.is_empty() {
                            continue;
                        }
                        local.count_star += sel.count(g_rows) as u64;

                        for (ci, &col_idx) in agg_cols_ref.iter().enumerate() {
                            let raw = decode_col(part, &mut cursors, col_idx, g, g_rows)?;
                            accumulate_col(&raw, &sel, g_rows, &mut local.cols[ci]);
                        }
                        for (di, &col_idx) in dist_cols_ref.iter().enumerate() {
                            let raw = decode_col(part, &mut cursors, col_idx, g, g_rows)?;
                            accumulate_distinct(&raw, &sel, g_rows, &mut local.distincts[di], &hs);
                        }
                    }
                    Ok(())
                })();
                if let Err(e) = res {
                    let mut eg = err_ref.lock().unwrap();
                    if eg.is_none() {
                        *eg = Some(e);
                    }
                    break;
                }
            }
            local
        }
    });

    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }

    let mut total_count_star = 0u64;
    let mut merged_cols: BTreeMap<usize, ColAggState> = agg_col_list
        .iter()
        .map(|&c| (c, ColAggState::new_typed(desc.is_bpchar(c))))
        .collect();
    for tr in &thread_results {
        total_count_star += tr.count_star;
        for (ci, &col_idx) in agg_col_list.iter().enumerate() {
            merged_cols.get_mut(&col_idx).unwrap().merge(&tr.cols[ci]);
        }
    }

    // Parallel 256-bucket move-largest merge for each COUNT(DISTINCT) column!
    let mut distinct_counts: BTreeMap<usize, u64> = BTreeMap::new();
    let mut thread_results = thread_results;
    for (di, &col_idx) in distinct_col_list.iter().enumerate() {
        let is_utf8 = col_types[col_idx] == ColType::Utf8;
        if is_utf8 {
            let mut any_empty = false;
            let mut per_bucket: Vec<Vec<group_by::StrScatterBucket>> = (0..DISTINCT_STR_BUCKETS)
                .map(|_| Vec::with_capacity(thread_results.len()))
                .collect();
            for tr in &mut thread_results {
                if let DistinctState::Utf8 {
                    has_empty,
                    ref mut buckets,
                    ..
                } = tr.distincts[di]
                {
                    any_empty |= has_empty;
                    for (b, sb) in std::mem::take(buckets).into_iter().enumerate() {
                        if !sb.entries.is_empty() {
                            per_bucket[b].push(sb);
                        }
                    }
                }
            }
            let slots: Vec<Mutex<Option<Vec<group_by::StrScatterBucket>>>> = per_bucket
                .into_iter()
                .map(|v| Mutex::new(Some(v)))
                .collect();
            let next_b = AtomicUsize::new(0);
            let merge_workers = workers.min(DISTINCT_STR_BUCKETS);
            let bucket_counts: Vec<u64> = crate::exec_v2::pool::run_parallel(merge_workers, |_| {
                let slots_ref = &slots;
                let nb_ref = &next_b;
                {
                    let mut sum = 0u64;
                    loop {
                        let b = nb_ref.fetch_add(1, AtomOrd::Relaxed);
                        if b >= DISTINCT_STR_BUCKETS {
                            break;
                        }
                        let sbs = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                        let total_entries: usize = sbs.iter().map(|s| s.entries.len()).sum();
                        if total_entries == 0 {
                            continue;
                        }
                        let total_arena: usize = sbs.iter().map(|s| s.arena.len()).sum();
                        let mut merged: group_by::ArenaBucket<()> =
                            group_by::ArenaBucket::with_capacity(
                                (total_entries / 2).max(64),
                                (total_arena / 2).max(1024),
                            );
                        for sb in sbs {
                            for (h, off, len, _) in sb.entries {
                                let key = &sb.arena[off as usize..(off + len) as usize];
                                merged.get_or_insert_with(h, key, || ());
                            }
                        }
                        sum += merged.table.len() as u64;
                    }
                    sum
                }
            });
            distinct_counts.insert(
                col_idx,
                bucket_counts.into_iter().sum::<u64>() + u64::from(any_empty),
            );
        } else if col_types[col_idx] == ColType::F64 {
            let mut per_bucket: Vec<Vec<Vec<u64>>> = (0..DISTINCT_BUCKETS)
                .map(|_| Vec::with_capacity(thread_results.len()))
                .collect();
            for tr in &mut thread_results {
                if let DistinctState::F64(ref mut buckets) = tr.distincts[di] {
                    for (b, v) in std::mem::take(buckets).into_iter().enumerate() {
                        if !v.is_empty() {
                            per_bucket[b].push(v);
                        }
                    }
                }
            }
            let slots: Vec<Mutex<Option<Vec<Vec<u64>>>>> = per_bucket
                .into_iter()
                .map(|v| Mutex::new(Some(v)))
                .collect();
            let next_b = AtomicUsize::new(0);
            let merge_workers = workers.min(DISTINCT_BUCKETS);
            let bucket_counts: Vec<u64> = crate::exec_v2::pool::run_parallel(merge_workers, |_| {
                let slots_ref = &slots;
                let nb_ref = &next_b;
                {
                    let mut sum = 0u64;
                    loop {
                        let b = nb_ref.fetch_add(1, AtomOrd::Relaxed);
                        if b >= DISTINCT_BUCKETS {
                            break;
                        }
                        let vecs = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                        flat_map::for_each_marking_first(&vecs, |_, first| sum += u64::from(first));
                    }
                    sum
                }
            });
            distinct_counts.insert(col_idx, bucket_counts.into_iter().sum());
        } else {
            let mut per_bucket: Vec<Vec<Vec<i64>>> = (0..DISTINCT_BUCKETS)
                .map(|_| Vec::with_capacity(thread_results.len()))
                .collect();
            for tr in &mut thread_results {
                if let DistinctState::Int(ref mut buckets) = tr.distincts[di] {
                    for (b, v) in std::mem::take(buckets).into_iter().enumerate() {
                        if !v.is_empty() {
                            per_bucket[b].push(v);
                        }
                    }
                }
            }
            let slots: Vec<Mutex<Option<Vec<Vec<i64>>>>> = per_bucket
                .into_iter()
                .map(|v| Mutex::new(Some(v)))
                .collect();
            let next_b = AtomicUsize::new(0);
            let merge_workers = workers.min(DISTINCT_BUCKETS);
            let bucket_counts: Vec<u64> = crate::exec_v2::pool::run_parallel(merge_workers, |_| {
                let slots_ref = &slots;
                let nb_ref = &next_b;
                {
                    let mut sum = 0u64;
                    loop {
                        let b = nb_ref.fetch_add(1, AtomOrd::Relaxed);
                        if b >= DISTINCT_BUCKETS {
                            break;
                        }
                        let vecs = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                        flat_map::for_each_marking_first(&vecs, |_, first| sum += u64::from(first));
                    }
                    sum
                }
            });
            distinct_counts.insert(col_idx, bucket_counts.into_iter().sum());
        }
    }

    let rows = build_agg_result_json(
        aggs,
        &col_types,
        total_count_star,
        &merged_cols,
        &distinct_counts,
        dialect,
    )?;
    Ok((rows, scan_stats))
}

fn accumulate_col(raw: &RawGranule<'_>, sel: &Selection, g_rows: usize, st: &mut ColAggState) {
    match raw {
        RawGranule::F64 { .. } => {
            let mut step = |r: usize| {
                if let Some(v) = raw.get_f64(r) {
                    st.count += 1;
                    lamina_core::agg::f64_sum_step(&mut st.sum_f64, &mut st.sum_f64_overflow, v);
                    st.min_f64 = Some(st.min_f64.map_or(v, |c| pg_f64_min(c, v)));
                    st.max_f64 = Some(st.max_f64.map_or(v, |c| pg_f64_max(c, v)));
                }
            };
            match sel {
                Selection::All => (0..g_rows).for_each(&mut step),
                Selection::Rows(rs) => rs.iter().for_each(|&r| step(r as usize)),
                Selection::None => {}
            }
        }
        RawGranule::Utf8Plain { .. }
        | RawGranule::Utf8Dict { .. }
        | RawGranule::Utf8Dict32 { .. } => {
            let is_bpchar = st.is_bpchar;
            let mut step = |r: usize| {
                if let Some(b) = raw.get_str_bytes(r) {
                    let tb = if is_bpchar { trim_bpchar_bytes(b) } else { b };
                    st.count += 1;
                    st.sum_i128 += b.len() as i128;
                    st.sum_char_len += utf8_char_len(tb) as i128;
                    if st.min_str.as_deref().map_or(true, |c| {
                        let cb = if is_bpchar { trim_bpchar_bytes(c) } else { c };
                        tb < cb
                    }) {
                        st.min_str = Some(b.to_vec());
                    }
                    if st.max_str.as_deref().map_or(true, |c| {
                        let cb = if is_bpchar { trim_bpchar_bytes(c) } else { c };
                        tb > cb
                    }) {
                        st.max_str = Some(b.to_vec());
                    }
                }
            };
            match sel {
                Selection::All => (0..g_rows).for_each(&mut step),
                Selection::Rows(rs) => rs.iter().for_each(|&r| step(r as usize)),
                Selection::None => {}
            }
        }
        // Fast unrolled null-free slice path for i16/i32/i64 when Selection::All!
        RawGranule::I16 {
            valid: None, bytes, ..
        } if matches!(sel, Selection::All) => {
            let mut sum = 0i64;
            let mut lo = i64::MAX;
            let mut hi = i64::MIN;
            for chunk in bytes.chunks_exact(2) {
                let v = i16::from_le_bytes([chunk[0], chunk[1]]) as i64;
                sum += v;
                lo = lo.min(v);
                hi = hi.max(v);
            }
            if g_rows > 0 {
                st.count += g_rows as u64;
                st.sum_i128 += sum as i128;
                st.min_i64 = Some(st.min_i64.map_or(lo, |c| c.min(lo)));
                st.max_i64 = Some(st.max_i64.map_or(hi, |c| c.max(hi)));
            }
        }
        RawGranule::I32 {
            valid: None, bytes, ..
        }
        | RawGranule::Date32 {
            valid: None, bytes, ..
        } if matches!(sel, Selection::All) => {
            let mut sum = 0i128;
            let mut lo = i64::MAX;
            let mut hi = i64::MIN;
            for chunk in bytes.chunks_exact(4) {
                let v = i32::from_le_bytes(chunk.try_into().unwrap()) as i64;
                sum += v as i128;
                lo = lo.min(v);
                hi = hi.max(v);
            }
            if g_rows > 0 {
                st.count += g_rows as u64;
                st.sum_i128 += sum;
                st.min_i64 = Some(st.min_i64.map_or(lo, |c| c.min(lo)));
                st.max_i64 = Some(st.max_i64.map_or(hi, |c| c.max(hi)));
            }
        }
        RawGranule::I64 {
            valid: None, bytes, ..
        }
        | RawGranule::TsMicro {
            valid: None, bytes, ..
        } if matches!(sel, Selection::All) => {
            let mut sum = 0i128;
            let mut lo = i64::MAX;
            let mut hi = i64::MIN;
            for chunk in bytes.chunks_exact(8) {
                let v = i64::from_le_bytes(chunk.try_into().unwrap());
                sum += v as i128;
                lo = lo.min(v);
                hi = hi.max(v);
            }
            if g_rows > 0 {
                st.count += g_rows as u64;
                st.sum_i128 += sum;
                st.min_i64 = Some(st.min_i64.map_or(lo, |c| c.min(lo)));
                st.max_i64 = Some(st.max_i64.map_or(hi, |c| c.max(hi)));
            }
        }
        _ => {
            let mut step = |r: usize| {
                if let Some(v) = raw.get_i64(r) {
                    st.count += 1;
                    st.sum_i128 += v as i128;
                    st.min_i64 = Some(st.min_i64.map_or(v, |c| c.min(v)));
                    st.max_i64 = Some(st.max_i64.map_or(v, |c| c.max(v)));
                }
            };
            match sel {
                Selection::All => (0..g_rows).for_each(&mut step),
                Selection::Rows(rs) => rs.iter().for_each(|&r| step(r as usize)),
                Selection::None => {}
            }
        }
    }
}

fn accumulate_distinct(
    raw: &RawGranule<'_>,
    sel: &Selection,
    g_rows: usize,
    ds: &mut DistinctState,
    hs: &RandomState,
) {
    match ds {
        DistinctState::Int(buckets) => {
            let mut prev: Option<i64> = None;
            let mut insert_i64 = |v: i64| {
                if prev == Some(v) {
                    return;
                }
                prev = Some(v);
                buckets[hash_u64_bucket(v)].push(v);
            };
            if let RawGranule::I64 {
                valid: None, bytes, ..
            } = raw
            {
                if matches!(sel, Selection::All) {
                    for chunk in bytes.chunks_exact(8) {
                        insert_i64(i64::from_le_bytes(chunk.try_into().unwrap()));
                    }
                    return;
                }
            }
            let mut step = |r: usize| {
                if let Some(v) = raw.get_i64(r) {
                    insert_i64(v);
                }
            };
            match sel {
                Selection::All => (0..g_rows).for_each(&mut step),
                Selection::Rows(rs) => rs.iter().for_each(|&r| step(r as usize)),
                Selection::None => {}
            }
        }
        DistinctState::F64(buckets) => {
            let mut prev: Option<u64> = None;
            let mut insert_f64 = |v: f64| {
                let bits = canonical_f64_bits(v);
                if prev == Some(bits) {
                    return;
                }
                prev = Some(bits);
                buckets[hash_u64_bucket(bits as i64)].push(bits);
            };
            if let RawGranule::F64 {
                valid: None, bytes, ..
            } = raw
            {
                if matches!(sel, Selection::All) {
                    for chunk in bytes.chunks_exact(8) {
                        insert_f64(f64::from_le_bytes(chunk.try_into().unwrap()));
                    }
                    return;
                }
            }
            let mut step = |r: usize| {
                if let Some(v) = raw.get_f64(r) {
                    insert_f64(v);
                }
            };
            match sel {
                Selection::All => (0..g_rows).for_each(&mut step),
                Selection::Rows(rs) => rs.iter().for_each(|&r| step(r as usize)),
                Selection::None => {}
            }
        }
        DistinctState::Utf8 {
            has_empty,
            is_bpchar,
            buckets,
        } => {
            let is_bp = *is_bpchar;
            if let (
                RawGranule::Utf8Plain {
                    valid: None,
                    offsets,
                    data,
                    ..
                },
                Selection::All,
            ) = (raw, sel)
            {
                if offsets[g_rows] == 0 {
                    if g_rows > 0 {
                        *has_empty = true;
                    }
                    return;
                }
                let mut prev_b: &[u8] = b"";
                let mut has_prev = false;
                for r in 0..g_rows {
                    let s = offsets[r] as usize;
                    let e = offsets[r + 1] as usize;
                    let raw_b = &data[s..e];
                    let b = if is_bp {
                        trim_bpchar_bytes(raw_b)
                    } else {
                        raw_b
                    };
                    if b.is_empty() {
                        *has_empty = true;
                        continue;
                    }
                    if !has_prev || b != prev_b {
                        has_prev = true;
                        prev_b = b;
                        let h = hs.hash_one(b);
                        buckets[(h >> 58) as usize].push(h, b);
                    }
                }
                return;
            }
            let mut prev_b: &[u8] = b"";
            let mut has_prev = false;
            let mut step = |r: usize| {
                if let Some(raw_b) = raw.get_str_bytes(r) {
                    let b = if is_bp {
                        trim_bpchar_bytes(raw_b)
                    } else {
                        raw_b
                    };
                    if b.is_empty() {
                        *has_empty = true;
                    } else if !has_prev || b != prev_b {
                        has_prev = true;
                        prev_b = b;
                        let h = hs.hash_one(b);
                        buckets[(h >> 58) as usize].push(h, b);
                    }
                }
            };
            match sel {
                Selection::All => (0..g_rows).for_each(&mut step),
                Selection::Rows(rs) => rs.iter().for_each(|&r| step(r as usize)),
                Selection::None => {}
            }
        }
    }
}

fn build_agg_result_json(
    aggs: &[AggItem],
    col_types: &[ColType],
    count_star: u64,
    cols: &BTreeMap<usize, ColAggState>,
    distincts: &BTreeMap<usize, u64>,
    dialect: SqlDialect,
) -> Result<Vec<Value>, String> {
    let mut fields = Vec::with_capacity(aggs.len());
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(aggs.len());

    for a in aggs {
        match a.kind {
            AggKind::CountStar => {
                fields.push(Field::new(&a.output_name, DataType::Int64, false));
                arrays.push(Arc::new(Int64Array::from(vec![count_star as i64])));
            }
            AggKind::CountNull => {
                fields.push(Field::new(&a.output_name, DataType::Int64, false));
                arrays.push(Arc::new(Int64Array::from(vec![0i64])));
            }
            AggKind::CountCol(c) => {
                fields.push(Field::new(&a.output_name, DataType::Int64, false));
                arrays.push(Arc::new(Int64Array::from(vec![cols[&c].count as i64])));
            }
            AggKind::CountDistinct(c) => {
                fields.push(Field::new(&a.output_name, DataType::Int64, false));
                arrays.push(Arc::new(Int64Array::from(vec![distincts[&c] as i64])));
            }
            AggKind::SumCol { col, add_const } => {
                let st = &cols[&col];
                if col_types[col] == ColType::F64 {
                    fields.push(Field::new(&a.output_name, DataType::Float64, true));
                    let val = if st.count == 0 {
                        dialect.is_clickhouse().then_some(0.0)
                    } else {
                        if st.sum_f64_overflow {
                            return Err("value out of range: overflow".to_string());
                        }
                        let mut total = st.sum_f64;
                        let mut ovf = false;
                        if add_const != 0 {
                            lamina_core::agg::f64_sum_step(
                                &mut total,
                                &mut ovf,
                                (add_const as f64) * (st.count as f64),
                            );
                            if ovf {
                                return Err("value out of range: overflow".to_string());
                            }
                        }
                        Some(total)
                    };
                    arrays.push(Arc::new(Float64Array::from(vec![val])));
                } else {
                    fields.push(Field::new(&a.output_name, DataType::Int64, true));
                    let val = if st.count == 0 {
                        dialect.is_clickhouse().then_some(0)
                    } else {
                        if add_const != 0 {
                            if let (Some(lo), Some(hi)) = (st.min_i64, st.max_i64) {
                                if lo.checked_add(add_const).is_none()
                                    || hi.checked_add(add_const).is_none()
                                {
                                    return Err("bigint out of range".to_string());
                                }
                            }
                        }
                        let total = st.sum_i128 + (add_const as i128) * (st.count as i128);
                        Some(i64::try_from(total).map_err(|_| "SUM overflowed i64".to_string())?)
                    };
                    arrays.push(Arc::new(Int64Array::from(vec![val])));
                }
            }
            AggKind::AvgCol { col, add_const } => {
                let st = &cols[&col];
                fields.push(Field::new(&a.output_name, DataType::Float64, true));
                let val = if st.count == 0 {
                    None
                } else if col_types[col] == ColType::F64 {
                    if st.sum_f64_overflow {
                        return Err("value out of range: overflow".to_string());
                    }
                    Some((st.sum_f64 + (add_const as f64) * (st.count as f64)) / (st.count as f64))
                } else {
                    if add_const != 0 {
                        if let (Some(lo), Some(hi)) = (st.min_i64, st.max_i64) {
                            if lo.checked_add(add_const).is_none()
                                || hi.checked_add(add_const).is_none()
                            {
                                return Err("bigint out of range".to_string());
                            }
                        }
                    }
                    let total = st.sum_i128 + (add_const as i128) * (st.count as i128);
                    Some((total as f64) / (st.count as f64))
                };
                arrays.push(Arc::new(Float64Array::from(vec![val])));
            }
            AggKind::SumOctetLength(col) => {
                let st = &cols[&col];
                fields.push(Field::new(&a.output_name, DataType::Int64, true));
                let val = if st.count == 0 {
                    dialect.is_clickhouse().then_some(0)
                } else {
                    Some(
                        i64::try_from(st.sum_i128)
                            .map_err(|_| "bigint out of range".to_string())?,
                    )
                };
                arrays.push(Arc::new(Int64Array::from(vec![val])));
            }
            AggKind::SumCharLength(col) => {
                let st = &cols[&col];
                fields.push(Field::new(&a.output_name, DataType::Int64, true));
                let val = if st.count == 0 {
                    dialect.is_clickhouse().then_some(0)
                } else {
                    Some(
                        i64::try_from(st.sum_char_len)
                            .map_err(|_| "bigint out of range".to_string())?,
                    )
                };
                arrays.push(Arc::new(Int64Array::from(vec![val])));
            }
            AggKind::AvgOctetLength(col) => {
                let st = &cols[&col];
                fields.push(Field::new(&a.output_name, DataType::Float64, true));
                let val = if st.count == 0 {
                    None
                } else {
                    Some((st.sum_i128 as f64) / (st.count as f64))
                };
                arrays.push(Arc::new(Float64Array::from(vec![val])));
            }
            AggKind::AvgCharLength(col) => {
                let st = &cols[&col];
                fields.push(Field::new(&a.output_name, DataType::Float64, true));
                let val = if st.count == 0 {
                    None
                } else {
                    Some((st.sum_char_len as f64) / (st.count as f64))
                };
                arrays.push(Arc::new(Float64Array::from(vec![val])));
            }
            AggKind::MinCol(col) => {
                let st = &cols[&col];
                push_extremum_array(
                    &a.output_name,
                    col_types[col],
                    st,
                    true,
                    &mut fields,
                    &mut arrays,
                )?;
            }
            AggKind::MaxCol(col) => {
                let st = &cols[&col];
                push_extremum_array(
                    &a.output_name,
                    col_types[col],
                    st,
                    false,
                    &mut fields,
                    &mut arrays,
                )?;
            }
        }
    }
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
        .map_err(|e| format!("build agg batch: {e}"))?;
    serialize_batch_to_json(&batch)
}

fn push_extremum_array(
    name: &str,
    ct: ColType,
    st: &ColAggState,
    is_min: bool,
    fields: &mut Vec<Field>,
    arrays: &mut Vec<ArrayRef>,
) -> Result<(), String> {
    fields.push(Field::new(name, ct.to_arrow(), true));
    let iv = if is_min { st.min_i64 } else { st.max_i64 };
    let fv = if is_min { st.min_f64 } else { st.max_f64 };
    let sv = if is_min { &st.min_str } else { &st.max_str };
    let arr: ArrayRef = match ct {
        ColType::Bool => Arc::new(BooleanArray::from(vec![iv.map(|v| v != 0)])),
        ColType::I16 => Arc::new(Int16Array::from(vec![iv.map(|v| v as i16)])),
        ColType::I32 => Arc::new(Int32Array::from(vec![iv.map(|v| v as i32)])),
        ColType::Date32 => Arc::new(Date32Array::from(vec![iv.map(|v| v as i32)])),
        ColType::I64 => Arc::new(Int64Array::from(vec![iv])),
        ColType::TsMicro => Arc::new(TimestampMicrosecondArray::from(vec![iv])),
        ColType::F64 => Arc::new(Float64Array::from(vec![fv])),
        ColType::Utf8 => {
            let s = sv
                .as_ref()
                .map(|b| std::str::from_utf8(b).unwrap_or_default().to_string());
            Arc::new(StringArray::from(vec![s]))
        }
    };
    arrays.push(arr);
    Ok(())
}

/// Ordered candidate for bounded Top-K heap (stores only order keys + row address).
#[derive(Clone)]
struct TopKCandidate {
    keys: Vec<KeyValue>,
    specs: Arc<Vec<OrderKeySpec>>,
    part_idx: usize,
    granule_idx: usize,
    row_in_granule: u16,
}

/// Order of two values of one `ORDER BY` key (`Less`: `a` comes first).
fn cmp_order_key(a: &KeyValue, b: &KeyValue, spec: &OrderKeySpec) -> Ordering {
    match (a, b) {
        (KeyValue::Null, KeyValue::Null) => Ordering::Equal,
        (KeyValue::Null, _) => {
            if spec.nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (_, KeyValue::Null) => {
            if spec.nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        _ => {
            let base = a.cmp_asc_nulls_last_bpchar(b, spec.is_bpchar);
            if spec.descending {
                base.reverse()
            } else {
                base
            }
        }
    }
}

impl TopKCandidate {
    fn cmp_order(&self, other: &Self) -> Ordering {
        for ((a, b), spec) in self
            .keys
            .iter()
            .zip(other.keys.iter())
            .zip(self.specs.iter())
        {
            let ord = cmp_order_key(a, b, spec);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        (self.part_idx, self.granule_idx, self.row_in_granule).cmp(&(
            other.part_idx,
            other.granule_idx,
            other.row_in_granule,
        ))
    }
}

impl PartialEq for TopKCandidate {
    fn eq(&self, other: &Self) -> bool {
        self.cmp_order(other) == Ordering::Equal
    }
}
impl Eq for TopKCandidate {}
impl PartialOrd for TopKCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for TopKCandidate {
    fn cmp(&self, other: &Self) -> Ordering {
        self.cmp_order(other)
    }
}

fn extract_key_value(raw: &RawGranule<'_>, row: usize) -> KeyValue {
    if !raw.is_valid(row) {
        return KeyValue::Null;
    }
    match raw {
        RawGranule::Bool { .. } => KeyValue::Bool(raw.get_i64(row).unwrap() != 0),
        RawGranule::I16 { .. } => KeyValue::I16(raw.get_i64(row).unwrap() as i16),
        RawGranule::I32 { .. } => KeyValue::I32(raw.get_i64(row).unwrap() as i32),
        RawGranule::Date32 { .. } => KeyValue::Date32(raw.get_i64(row).unwrap() as i32),
        RawGranule::I64 { .. } => KeyValue::I64(raw.get_i64(row).unwrap()),
        RawGranule::TsMicro { .. } => KeyValue::TsMicro(raw.get_i64(row).unwrap()),
        RawGranule::F64 { .. } => KeyValue::F64(raw.get_f64(row).unwrap()),
        RawGranule::Utf8Plain { .. }
        | RawGranule::Utf8Dict { .. }
        | RawGranule::Utf8Dict32 { .. } => {
            let b = raw.get_str_bytes(row).unwrap();
            // SAFETY: UTF-8 validated at ingest time.
            let s = unsafe { std::str::from_utf8_unchecked(b) };
            KeyValue::Utf8(s.to_string())
        }
    }
}

fn pred_has_bpchar(desc: &V2TableDesc, pred: &NativePred) -> bool {
    match pred {
        NativePred::Unknown => false,
        NativePred::And(l, r) | NativePred::Or(l, r) => {
            pred_has_bpchar(desc, l) || pred_has_bpchar(desc, r)
        }
        NativePred::Not(inner) => pred_has_bpchar(desc, inner),
        NativePred::Cmp { col, .. }
        | NativePred::Between { col, .. }
        | NativePred::InList { col, .. }
        | NativePred::IsNull { col, .. }
        | NativePred::Like { col, .. } => desc.is_bpchar(*col),
    }
}

pub(super) fn filter_excludes_empty_str(
    filter: Option<&NativePred>,
    col: usize,
    is_bpchar: bool,
) -> bool {
    let Some(f) = filter else {
        return false;
    };
    let mut conjuncts = Vec::new();
    split_conjuncts(f, &mut conjuncts);
    conjuncts.iter().any(|p| {
        matches!(
            p,
            NativePred::Cmp {
                col: c,
                op: crate::exec_v2::plan::CmpOp::Neq | crate::exec_v2::plan::CmpOp::Gt,
                val: KeyValue::Utf8(s),
            } if *c == col && (if is_bpchar { trim_bpchar_bytes(s.as_bytes()).is_empty() } else { s.is_empty() })
        )
    })
}

/// Check if a granule can be soundly skipped given the current worst Top-K `cutoff`
/// for `spec0` (`order_by[0]`). Returns `true` ONLY when NO row in granule `g` can
/// possibly beat `cutoff` (even considering ties for multi-column ORDER BY).
fn can_prune_topk_granule(
    part: &PartReader,
    g: usize,
    spec0: &OrderKeySpec,
    col_type: ColType,
    cutoff: &KeyValue,
    exclude_empty_str: bool,
) -> bool {
    if matches!(cutoff, KeyValue::Null) {
        return false;
    }
    let Ok(zm) = part.zone_maps(spec0.col) else {
        return false;
    };
    match zm {
        crate::format_v2::index::ColumnZoneMaps::Fixed(v) => {
            let Some(m) = v.get(g) else {
                return false;
            };
            if spec0.nulls_first && m.null_count > 0 {
                return false;
            }
            if m.null_count as usize == part.meta().granule_row_count(g) {
                return !spec0.nulls_first;
            }
            match (col_type, cutoff) {
                (ColType::F64, KeyValue::F64(c)) => {
                    if m.f64_has_nan() {
                        return false;
                    }
                    if spec0.descending {
                        pg_f64_cmp(m.max_f64(), *c) == Ordering::Less
                    } else {
                        pg_f64_cmp(m.min_f64(), *c) == Ordering::Greater
                    }
                }
                (_, kv) => {
                    let Some(c) = kv_as_i64(kv) else {
                        return false;
                    };
                    if spec0.descending {
                        m.max_i64() < c
                    } else {
                        m.min_i64() > c
                    }
                }
            }
        }
        crate::format_v2::index::ColumnZoneMaps::Utf8(v) => {
            let Some(m) = v.get(g) else {
                return false;
            };
            if spec0.nulls_first && m.null_count > 0 {
                return false;
            }
            if m.null_count as usize == part.meta().granule_row_count(g) {
                return !spec0.nulls_first;
            }
            let KeyValue::Utf8(c) = cutoff else {
                return false;
            };
            let cb = if spec0.is_bpchar {
                trim_bpchar_bytes(c.as_bytes())
            } else {
                c.as_bytes()
            };
            if spec0.descending {
                // Do NOT trim `mx` for bpchar (preserves `0x1F -> 0x20` prefix carries).
                m.max_bytes().is_some_and(|mx| mx < cb)
            } else if exclude_empty_str {
                match m.min_non_empty_bytes() {
                    None => true,
                    Some(mn) => {
                        let mn = if spec0.is_bpchar {
                            trim_bpchar_bytes(mn)
                        } else {
                            mn
                        };
                        mn > cb
                    }
                }
            } else {
                let mn = if spec0.is_bpchar {
                    trim_bpchar_bytes(m.min_bytes())
                } else {
                    m.min_bytes()
                };
                mn > cb
            }
        }
    }
}

#[inline]
fn kv_as_i64(kv: &KeyValue) -> Option<i64> {
    match *kv {
        KeyValue::Bool(b) => Some(i64::from(b)),
        KeyValue::I16(x) => Some(x as i64),
        KeyValue::I32(x) | KeyValue::Date32(x) => Some(x as i64),
        KeyValue::I64(x) | KeyValue::TsMicro(x) => Some(x),
        _ => None,
    }
}

/// Zero-allocation pre-check of `raw0[row]` against `worst_key0` for `spec0`.
/// Returns `true` if `raw0[row]` is strictly worse than `worst_key0` and therefore
/// CANNOT enter the Top-K heap (avoiding allocating `Vec<KeyValue>` / `String`).
#[inline]
fn row_strictly_worse_than_cutoff(
    raw0: &RawGranule<'_>,
    row: usize,
    spec0: &OrderKeySpec,
    worst_key0: &KeyValue,
) -> bool {
    if !raw0.is_valid(row) {
        return !spec0.nulls_first && !matches!(worst_key0, KeyValue::Null);
    }
    if matches!(worst_key0, KeyValue::Null) {
        return spec0.nulls_first;
    }
    match (raw0, worst_key0) {
        (
            RawGranule::Utf8Plain { .. }
            | RawGranule::Utf8Dict { .. }
            | RawGranule::Utf8Dict32 { .. },
            KeyValue::Utf8(w),
        ) => {
            let raw_b = raw0.get_str_bytes(row).unwrap();
            let b = if spec0.is_bpchar {
                trim_bpchar_bytes(raw_b)
            } else {
                raw_b
            };
            let wb = if spec0.is_bpchar {
                trim_bpchar_bytes(w.as_bytes())
            } else {
                w.as_bytes()
            };
            if spec0.descending {
                b < wb
            } else {
                b > wb
            }
        }
        (RawGranule::F64 { .. }, KeyValue::F64(w)) => {
            let v = raw0.get_f64(row).unwrap();
            let ord = pg_f64_cmp(v, *w);
            if spec0.descending {
                ord == Ordering::Less
            } else {
                ord == Ordering::Greater
            }
        }
        (_, kv) => {
            let Some(w) = kv_as_i64(kv) else {
                return false;
            };
            let v = raw0.get_i64(row).unwrap();
            if spec0.descending {
                v < w
            } else {
                v > w
            }
        }
    }
}

/// Compare two `KeyValue` cutoffs for `spec0`: returns `true` if `candidate` is tighter
/// (better) than `current`.
#[inline]
fn cutoff_is_tighter(candidate: &KeyValue, current: &KeyValue, spec0: &OrderKeySpec) -> bool {
    match (candidate, current) {
        (KeyValue::Null, _) | (_, KeyValue::Null) => false,
        _ => {
            let ord = candidate.cmp_asc_nulls_last_bpchar(current, spec0.is_bpchar);
            if spec0.descending {
                ord == Ordering::Greater
            } else {
                ord == Ordering::Less
            }
        }
    }
}

fn exec_scan_select_with_stats(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    projections: &[(usize, String)],
    order_by: &[OrderKeySpec],
    limit: Option<usize>,
    offset: usize,
    workers: usize,
) -> Result<(Vec<Value>, ExecStats), String> {
    let parts_total = desc.total_parts();
    let granules_total = desc.total_granules();
    let zero_stats = |mode: &'static str| ExecStats {
        execution_path: ExecPath::FastPath,
        mode,
        parts_total,
        parts_pruned: parts_total,
        granules_total,
        granules_scanned: 0,
        granules_pruned: granules_total,
        rows_scanned: 0,
        peak_memory_bytes: 0,
        projection_used: None,
    };
    let cap_k = match limit {
        Some(l) => l.min(MAX_RESULT_ROWS + 1).saturating_add(offset),
        None => (MAX_RESULT_ROWS + 1).saturating_add(offset),
    };
    if limit == Some(0) {
        return Ok((Vec::new(), zero_stats("scan_limit_zero")));
    }
    // `SELECT col WHERE col = const`: counted from dictionary statistics, no row reads.
    let filter_bpchar = filter.is_some_and(|f| pred_has_bpchar(desc, f));
    let order_bpchar = order_by.iter().any(|s| s.is_bpchar);
    if !filter_bpchar {
        if let Some(rows) = dict_header::scan_eq_from_code_counts(
            desc,
            filter,
            projections,
            order_by,
            limit,
            offset,
        )? {
            return Ok((rows, zero_stats("dict_eq_lookup")));
        }
    }
    // `SELECT col [WHERE col <> ''] ORDER BY col LIMIT n`: walked from sorted dictionaries.
    if !filter_bpchar && !order_bpchar {
        if let Some(rows) =
            dict_header::scan_order_by_dict(desc, filter, projections, order_by, limit, offset)?
        {
            return Ok((rows, zero_stats("dict_order_by")));
        }
    }

    let raw_chunks = build_pruned_chunks(&desc.parts, filter, workers)?;
    let use_zm_topk = limit.is_some() && !order_by.is_empty() && cap_k <= 1024;
    let exclude_empty_order0 = order_by
        .first()
        .is_some_and(|s0| filter_excludes_empty_str(filter, s0.col, s0.is_bpchar));
    let order0_type = order_by.first().and_then(|s0| {
        desc.parts
            .first()
            .map(|p| p.meta().columns[s0.col].col_type)
    });

    // When doing bounded Top-K ORDER BY, sort candidate granules by their zone-map bound
    // so the best granules are scanned first and establish a tight global cutoff immediately!
    let chunks: Vec<(usize, Vec<usize>)> = if use_zm_topk {
        let spec0 = &order_by[0];
        let mut flat: Vec<(usize, usize, i64, [u8; 16])> = Vec::new();
        for (p_idx, gs) in raw_chunks {
            let part = &desc.parts[p_idx];
            let zm = part.zone_maps(spec0.col).ok();
            for g in gs {
                let (ik, sk) = match zm {
                    Some(crate::format_v2::index::ColumnZoneMaps::Fixed(v)) => {
                        if let Some(m) = v.get(g) {
                            let val = if spec0.descending {
                                m.max_i64()
                            } else {
                                m.min_i64()
                            };
                            (val, [0u8; 16])
                        } else {
                            (0, [0u8; 16])
                        }
                    }
                    Some(crate::format_v2::index::ColumnZoneMaps::Utf8(v)) => {
                        if let Some(m) = v.get(g) {
                            let mut buf = [0u8; 16];
                            if spec0.descending {
                                if let Some(mx) = m.max_bytes() {
                                    buf[..mx.len().min(16)]
                                        .copy_from_slice(&mx[..mx.len().min(16)]);
                                } else {
                                    buf = [0xFFu8; 16];
                                }
                            } else if exclude_empty_order0 {
                                match m.min_non_empty_bytes() {
                                    Some(mn) => {
                                        let mn = if spec0.is_bpchar {
                                            trim_bpchar_bytes(mn)
                                        } else {
                                            mn
                                        };
                                        buf[..mn.len().min(16)]
                                            .copy_from_slice(&mn[..mn.len().min(16)]);
                                    }
                                    None => {
                                        buf = [0xFFu8; 16];
                                    }
                                }
                            } else {
                                let mn = if spec0.is_bpchar {
                                    trim_bpchar_bytes(m.min_bytes())
                                } else {
                                    m.min_bytes()
                                };
                                buf[..mn.len().min(16)].copy_from_slice(&mn[..mn.len().min(16)]);
                            }
                            (0, buf)
                        } else {
                            (0, [0u8; 16])
                        }
                    }
                    None => (0, [0u8; 16]),
                };
                flat.push((p_idx, g, ik, sk));
            }
        }
        let is_utf8 = order0_type == Some(ColType::Utf8);
        if is_utf8 {
            if spec0.descending {
                flat.sort_unstable_by(|a, b| {
                    b.3.cmp(&a.3).then_with(|| (a.0, a.1).cmp(&(b.0, b.1)))
                });
            } else {
                flat.sort_unstable_by(|a, b| {
                    a.3.cmp(&b.3).then_with(|| (a.0, a.1).cmp(&(b.0, b.1)))
                });
            }
        } else if spec0.descending {
            flat.sort_unstable_by(|a, b| b.2.cmp(&a.2).then_with(|| (a.0, a.1).cmp(&(b.0, b.1))));
        } else {
            flat.sort_unstable_by(|a, b| a.2.cmp(&b.2).then_with(|| (a.0, a.1).cmp(&(b.0, b.1))));
        }
        // Group consecutive same-part granules into small 8-granule chunks for fast cutoff updates.
        let mut grouped: Vec<(usize, Vec<usize>)> = Vec::new();
        for (p_idx, g, _, _) in flat {
            if let Some(last) = grouped.last_mut() {
                if last.0 == p_idx && last.1.len() < 8 {
                    last.1.push(g);
                    continue;
                }
            }
            grouped.push((p_idx, vec![g]));
        }
        grouped
    } else {
        raw_chunks
    };

    let specs_arc = Arc::new(order_by.to_vec());
    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);
    let global_cutoff: Mutex<Option<KeyValue>> = Mutex::new(None);
    let scanned_in_part: Vec<AtomicUsize> =
        (0..desc.parts.len()).map(|_| AtomicUsize::new(0)).collect();
    let rows_scanned_acc = AtomicU64::new(0);
    // With a cutoff on a fixed-width first order key, rows that cannot beat it are dropped
    // before an expensive (string) predicate runs.
    let cutoff_first_type = order0_type.is_some_and(|ct| ct.is_fixed_width() && ct != ColType::F64);

    // Scan chunks taken from `next_chunk` until none remain or `max_chunks` were taken;
    // returns the kept candidates.
    let scan = |max_chunks: usize| -> Vec<TopKCandidate> {
        let parts = &desc.parts;
        let chunks_ref = &chunks;
        let next_ref = &next_chunk;
        let specs_ref = specs_arc.clone();
        let err_ref = &first_err;
        let cutoff_ref = &global_cutoff;
        let scanned_in_part_ref = &scanned_in_part;
        let rows_scanned_ref = &rows_scanned_acc;

        let mut heap: BinaryHeap<TopKCandidate> = BinaryHeap::with_capacity(cap_k.min(1024));
        let mut plain_rows: Vec<TopKCandidate> = Vec::new();
        let mut cur_part_idx: Option<usize> = None;
        let mut cursors: BTreeMap<usize, RawBlockCursor> = BTreeMap::new();
        // The first order key's cursor, so its granule stays decoded while predicates run.
        let mut cursors0: BTreeMap<usize, RawBlockCursor> = BTreeMap::new();
        let mut ordered_preds: Vec<&NativePred> = Vec::new();
        let mut expensive_preds = false;
        let mut local_cutoff: Option<KeyValue> = None;
        let mut taken = 0usize;

        loop {
            if taken >= max_chunks || err_ref.lock().unwrap().is_some() {
                break;
            }
            if specs_ref.is_empty() && plain_rows.len() >= cap_k {
                break;
            }
            let idx = next_ref.fetch_add(1, AtomOrd::Relaxed);
            if idx >= chunks_ref.len() {
                break;
            }
            taken += 1;
            let (p_idx, ref granules) = chunks_ref[idx];
            let part = &parts[p_idx];

            // Refresh local_cutoff from global_cutoff once per chunk.
            if use_zm_topk {
                if let Ok(g) = cutoff_ref.try_lock() {
                    if let Some(ref gk) = *g {
                        let should_update = match &local_cutoff {
                            None => true,
                            Some(lk) => cutoff_is_tighter(gk, lk, &specs_ref[0]),
                        };
                        if should_update {
                            local_cutoff = Some(gk.clone());
                        }
                    }
                }
            }

            if cur_part_idx != Some(p_idx) {
                cursors.clear();
                cursors0.clear();
                cur_part_idx = Some(p_idx);
                ordered_preds.clear();
                if let Some(f) = filter {
                    split_conjuncts(f, &mut ordered_preds);
                    ordered_preds.sort_by_key(|p| pred_cost(p, part));
                }
                // Anything past fixed-width tests (dictionary code tests, masked or raw
                // `LIKE`) costs more than the cutoff check on the decoded first order key.
                expensive_preds = ordered_preds.iter().any(|p| pred_cost(p, part) >= 2);
            }

            let res = (|| -> Result<(), String> {
                for &g in granules {
                    if use_zm_topk {
                        if let (Some(ref cut), Some(ct)) = (&local_cutoff, order0_type) {
                            if can_prune_topk_granule(
                                part,
                                g,
                                &specs_ref[0],
                                ct,
                                cut,
                                exclude_empty_order0,
                            ) {
                                continue;
                            }
                        }
                    }
                    let g_rows = part.meta().granule_row_count(g);
                    scanned_in_part_ref[p_idx].fetch_add(1, AtomOrd::Relaxed);
                    rows_scanned_ref.fetch_add(g_rows as u64, AtomOrd::Relaxed);
                    if specs_ref.is_empty() {
                        let sel = if ordered_preds.is_empty() {
                            Selection::All
                        } else {
                            eval_conjuncts_on_granule(
                                part,
                                &mut cursors,
                                g,
                                g_rows,
                                &ordered_preds,
                            )?
                        };
                        match sel {
                            Selection::All => {
                                for r in 0..g_rows {
                                    plain_rows.push(TopKCandidate {
                                        keys: Vec::new(),
                                        specs: specs_ref.clone(),
                                        part_idx: p_idx,
                                        granule_idx: g,
                                        row_in_granule: r as u16,
                                    });
                                    if plain_rows.len() >= cap_k {
                                        return Ok(());
                                    }
                                }
                            }
                            Selection::Rows(rs) => {
                                for r in rs {
                                    plain_rows.push(TopKCandidate {
                                        keys: Vec::new(),
                                        specs: specs_ref.clone(),
                                        part_idx: p_idx,
                                        granule_idx: g,
                                        row_in_granule: r,
                                    });
                                    if plain_rows.len() >= cap_k {
                                        return Ok(());
                                    }
                                }
                            }
                            Selection::None => {}
                        }
                        continue;
                    }
                    // Late materialization with zero-allocation pre-filtering on order_by[0].
                    let spec0 = &specs_ref[0];
                    // A row of `raw0` that cannot enter the heap (worse than its worst entry
                    // when full, or than the shared cutoff).
                    let worse = |raw0: &RawGranule<'_>, r: usize| {
                        heap.len() == cap_k
                            && heap.peek().is_some_and(|worst| {
                                row_strictly_worse_than_cutoff(raw0, r, spec0, &worst.keys[0])
                            })
                            || local_cutoff.as_ref().is_some_and(|cut| {
                                row_strictly_worse_than_cutoff(raw0, r, spec0, cut)
                            })
                    };
                    let cutoff_first = cutoff_first_type
                        && expensive_preds
                        && (local_cutoff.is_some() || heap.len() == cap_k);
                    let (raw0, sel) = if cutoff_first {
                        #[cfg(test)]
                        tests::CUTOFF_FIRST.with(|n| n.set(n.get() + 1));
                        let raw0 = decode_col(part, &mut cursors0, spec0.col, g, g_rows)?;
                        let keep: Vec<u16> = (0..g_rows)
                            .filter(|&r| !worse(&raw0, r))
                            .map(|r| r as u16)
                            .collect();
                        if keep.is_empty() {
                            continue;
                        }
                        let sel = eval_conjuncts_from(
                            part,
                            &mut cursors,
                            g,
                            g_rows,
                            &ordered_preds,
                            Selection::Rows(keep),
                        )?;
                        (raw0, sel)
                    } else {
                        let sel = if ordered_preds.is_empty() {
                            Selection::All
                        } else {
                            eval_conjuncts_on_granule(
                                part,
                                &mut cursors,
                                g,
                                g_rows,
                                &ordered_preds,
                            )?
                        };
                        if sel.is_empty() {
                            continue;
                        }
                        (decode_col(part, &mut cursors0, spec0.col, g, g_rows)?, sel)
                    };
                    let mut surviving_rows: Vec<u16> = match &sel {
                        Selection::All => (0..g_rows)
                            .filter(|&r| !worse(&raw0, r))
                            .map(|r| r as u16)
                            .collect(),
                        Selection::Rows(rs) => rs
                            .iter()
                            .copied()
                            .filter(|&r| !worse(&raw0, r as usize))
                            .collect(),
                        Selection::None => Vec::new(),
                    };
                    if surviving_rows.is_empty() {
                        continue;
                    }
                    let mut vals0: Vec<KeyValue> = surviving_rows
                        .iter()
                        .map(|&r| extract_key_value(&raw0, r as usize))
                        .collect();
                    // At most `cap_k` rows of this granule can be in the answer: rows whose
                    // first key is worse than the granule's `cap_k`-th best first key have
                    // `cap_k` better rows here, so the other keys are decoded only for the
                    // rest (ties with the `cap_k`-th kept, for the other keys to order).
                    if specs_ref.len() > 1 && surviving_rows.len() > cap_k {
                        let mut idx: Vec<u32> = (0..vals0.len() as u32).collect();
                        idx.select_nth_unstable_by(cap_k - 1, |&a, &b| {
                            cmp_order_key(&vals0[a as usize], &vals0[b as usize], spec0)
                        });
                        let kth = vals0[idx[cap_k - 1] as usize].clone();
                        let mut n = 0;
                        for i in 0..vals0.len() {
                            if cmp_order_key(&vals0[i], &kth, spec0) != Ordering::Greater {
                                surviving_rows.swap(n, i);
                                vals0.swap(n, i);
                                n += 1;
                            }
                        }
                        surviving_rows.truncate(n);
                        vals0.truncate(n);
                        #[cfg(test)]
                        tests::SPEC0_CUT.with(|c| c.set(c.get() + 1));
                    }
                    let mut key_cols_buf: Vec<Vec<KeyValue>> = Vec::with_capacity(specs_ref.len());
                    key_cols_buf.push(vals0);
                    for spec in specs_ref.iter().skip(1) {
                        let raw = decode_col(part, &mut cursors, spec.col, g, g_rows)?;
                        let mut vals = Vec::with_capacity(surviving_rows.len());
                        for &r in &surviving_rows {
                            vals.push(extract_key_value(&raw, r as usize));
                        }
                        key_cols_buf.push(vals);
                    }
                    for (i, &r) in surviving_rows.iter().enumerate() {
                        let keys: Vec<KeyValue> =
                            key_cols_buf.iter().map(|col| col[i].clone()).collect();
                        let cand = TopKCandidate {
                            keys,
                            specs: specs_ref.clone(),
                            part_idx: p_idx,
                            granule_idx: g,
                            row_in_granule: r,
                        };
                        if heap.len() < cap_k {
                            heap.push(cand);
                        } else if let Some(worst) = heap.peek() {
                            if cand.cmp_order(worst) == Ordering::Less {
                                heap.pop();
                                heap.push(cand);
                            }
                        }
                    }
                    // Publish tightened local/global cutoff once heap is full.
                    if use_zm_topk && heap.len() == cap_k {
                        if let Some(worst) = heap.peek() {
                            let w0 = &worst.keys[0];
                            if !matches!(w0, KeyValue::Null) {
                                let tighter_local = match &local_cutoff {
                                    None => true,
                                    Some(lk) => cutoff_is_tighter(w0, lk, spec0),
                                };
                                if tighter_local {
                                    local_cutoff = Some(w0.clone());
                                    if let Ok(mut g_cut) = cutoff_ref.try_lock() {
                                        let tighter_global = match &*g_cut {
                                            None => true,
                                            Some(gk) => cutoff_is_tighter(w0, gk, spec0),
                                        };
                                        if tighter_global {
                                            *g_cut = Some(w0.clone());
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                Ok(())
            })();
            if let Err(e) = res {
                let mut eg = err_ref.lock().unwrap();
                if eg.is_none() {
                    *eg = Some(e);
                }
                break;
            }
        }
        if specs_ref.is_empty() {
            plain_rows
        } else {
            heap.into_vec()
        }
    };

    // Seed: the best zone-map chunk on this thread sets the shared cutoff before the
    // parallel scan, which is skipped when the cutoff already prunes every other granule.
    let mut thread_winners: Vec<Vec<TopKCandidate>> = Vec::new();
    let mut rest_needed = true;
    if use_zm_topk && chunks.len() > 1 && thread_count > 1 {
        #[cfg(test)]
        tests::SEEDED.with(|n| n.set(n.get() + 1));
        thread_winners.push(scan(1));
        let cut = global_cutoff.lock().unwrap().clone();
        if let (Some(cut), Some(ct)) = (cut, order0_type) {
            rest_needed = chunks[next_chunk.load(AtomOrd::Relaxed).min(chunks.len())..]
                .iter()
                .any(|(p, gs)| {
                    gs.iter().any(|&g| {
                        !can_prune_topk_granule(
                            &desc.parts[*p],
                            g,
                            &order_by[0],
                            ct,
                            &cut,
                            exclude_empty_order0,
                        )
                    })
                });
        }
    }
    // A seed error is final: do not wake the pool for the rest.
    if rest_needed
        && first_err
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_none()
    {
        thread_winners.extend(crate::exec_v2::pool::run_parallel(thread_count, |_| {
            scan(usize::MAX)
        }));
    }

    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }

    let mut all_winners: Vec<TopKCandidate> = thread_winners.into_iter().flatten().collect();
    if !order_by.is_empty() {
        all_winners.sort();
    } else {
        all_winners.sort_by_key(|c| (c.part_idx, c.granule_idx, c.row_in_granule));
    }

    let avail = all_winners.len().saturating_sub(offset);
    let out_len = match limit {
        Some(l) => avail.min(l),
        None => avail,
    };
    if out_len > MAX_RESULT_ROWS {
        return Err("prototype output limit is 10000 rows; use aggregation or LIMIT".into());
    }
    let parts_scanned = scanned_in_part
        .iter()
        .filter(|c| c.load(AtomOrd::Relaxed) > 0)
        .count();
    let granules_scanned: usize = scanned_in_part
        .iter()
        .map(|c| c.load(AtomOrd::Relaxed))
        .sum();
    let granules_scanned = granules_scanned.min(granules_total);
    let stats = ExecStats {
        execution_path: ExecPath::FastPath,
        mode: "scan_select",
        parts_total,
        parts_pruned: parts_total.saturating_sub(parts_scanned),
        granules_total,
        granules_scanned,
        granules_pruned: granules_total.saturating_sub(granules_scanned),
        rows_scanned: rows_scanned_acc.load(AtomOrd::Relaxed),
        peak_memory_bytes: 0,
        projection_used: None,
    };

    let sliced: Vec<TopKCandidate> = match limit {
        Some(l) => all_winners.into_iter().skip(offset).take(l).collect(),
        None => all_winners.into_iter().skip(offset).collect(),
    };
    if sliced.is_empty() {
        return Ok((Vec::new(), stats));
    }

    // Late-materialize ONLY the final winning rows across projected columns!
    let rows = materialize_winners(&desc.parts, &desc.schema, projections, &sliced, workers)?;
    Ok((rows, stats))
}

/// Projected columns from which [`materialize_winners`] builds columns in parallel.
const PAR_MATERIALIZE_MIN_COLS: usize = 8;

/// One materialized output column.
type OutColumn = Result<(Field, ArrayRef), String>;

fn materialize_winners(
    parts: &[Arc<PartReader>],
    schema: &Schema,
    projections: &[(usize, String)],
    winners: &[TopKCandidate],
    workers: usize,
) -> Result<Vec<Value>, String> {
    // Group needed granules per part so each (part, granule) is decompressed once.
    let mut part_granules: BTreeMap<usize, BTreeSet<usize>> = BTreeMap::new();
    for w in winners {
        part_granules
            .entry(w.part_idx)
            .or_default()
            .insert(w.granule_idx);
    }

    // Build each projected column by extracting only the winning rows; wide projections
    // build their columns on several threads (columns are independent), keeping the
    // projection order.
    let build = |i: usize| {
        let (col_idx, ref out_name) = projections[i];
        materialize_column(parts, schema, &part_granules, winners, col_idx, out_name)
    };
    let threads = workers.min(projections.len());
    let columns: Vec<(Field, ArrayRef)> = if projections.len() >= PAR_MATERIALIZE_MIN_COLS
        && threads > 1
    {
        let next = std::sync::atomic::AtomicUsize::new(0);
        let mut done: Vec<(usize, OutColumn)> = crate::exec_v2::pool::run_parallel(threads, |_| {
            let mut local = Vec::new();
            loop {
                let i = next.fetch_add(1, AtomOrd::Relaxed);
                if i >= projections.len() {
                    break;
                }
                local.push((i, build(i)));
            }
            local
        })
        .into_iter()
        .flatten()
        .collect();
        done.sort_unstable_by_key(|d| d.0);
        done.into_iter()
            .map(|(_, r)| r)
            .collect::<Result<_, String>>()?
    } else {
        (0..projections.len())
            .map(build)
            .collect::<Result<_, String>>()?
    };
    let (fields, arrays): (Vec<Field>, Vec<ArrayRef>) = columns.into_iter().unzip();

    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
        .map_err(|e| format!("build scan batch: {e}"))?;
    serialize_batch_to_json(&batch)
}

/// One projected column of [`materialize_winners`]: the winning rows' values of
/// `col_idx`, in `winners` order.
fn materialize_column(
    parts: &[Arc<PartReader>],
    schema: &Schema,
    part_granules: &BTreeMap<usize, BTreeSet<usize>>,
    winners: &[TopKCandidate],
    col_idx: usize,
    out_name: &str,
) -> Result<(Field, ArrayRef), String> {
    let num_out = winners.len();
    let dt = schema.field(col_idx).data_type().clone();
    let ct = ColType::from_arrow(&dt)?;
    let field = Field::new(out_name, dt, true);

    // `(part, granule, row) -> value` of the winning rows only.
    let mut fetched: BTreeMap<(usize, usize, u16), KeyValue> = BTreeMap::new();
    for (&p_idx, g_set) in part_granules {
        let part = &parts[p_idx];
        let int_dict = if codes::is_int_dict(part, col_idx) {
            part.int_dict(col_idx)?
        } else {
            None
        };
        let mut cursors = BTreeMap::new();
        for &g in g_set {
            let g_rows = part.meta().granule_row_count(g);
            let rows: Vec<u16> = winners
                .iter()
                .filter(|w| w.part_idx == p_idx && w.granule_idx == g)
                .map(|w| w.row_in_granule)
                .collect();
            match int_dict {
                // A few rows of an integer dictionary: look up only their codes (one
                // dictionary block each) instead of expanding the whole granule.
                Some(dict) if rows.len() <= POINT_LOOKUP_MAX_ROWS => {
                    let granule = codes::decode_codes(part, &mut cursors, col_idx, g, g_rows)?;
                    for r in rows {
                        let v = match granule.get(r as usize) {
                            Some(c) => Some(dict.value_unpinned(c)?),
                            None => None,
                        };
                        fetched.insert((p_idx, g, r), group_by::i64_to_typed_kv(v, ct, 0));
                    }
                }
                _ => {
                    let raw = decode_col(part, &mut cursors, col_idx, g, g_rows)?;
                    for r in rows {
                        fetched.insert((p_idx, g, r), extract_key_value(&raw, r as usize));
                    }
                }
            }
        }
    }
    let value_of = |w: &TopKCandidate| &fetched[&(w.part_idx, w.granule_idx, w.row_in_granule)];

    let arr: ArrayRef = match ct {
        ColType::Bool => {
            let mut v = Vec::with_capacity(num_out);
            for w in winners {
                match value_of(w) {
                    KeyValue::Bool(b) => v.push(Some(*b)),
                    _ => v.push(None),
                }
            }
            Arc::new(BooleanArray::from(v))
        }
        ColType::I16 => {
            let mut v = Vec::with_capacity(num_out);
            for w in winners {
                match value_of(w) {
                    KeyValue::I16(x) => v.push(Some(*x)),
                    _ => v.push(None),
                }
            }
            Arc::new(Int16Array::from(v))
        }
        ColType::I32 => {
            let mut v = Vec::with_capacity(num_out);
            for w in winners {
                match value_of(w) {
                    KeyValue::I32(x) => v.push(Some(*x)),
                    _ => v.push(None),
                }
            }
            Arc::new(Int32Array::from(v))
        }
        ColType::Date32 => {
            let mut v = Vec::with_capacity(num_out);
            for w in winners {
                match value_of(w) {
                    KeyValue::Date32(x) => v.push(Some(*x)),
                    _ => v.push(None),
                }
            }
            Arc::new(Date32Array::from(v))
        }
        ColType::I64 => {
            let mut v = Vec::with_capacity(num_out);
            for w in winners {
                match value_of(w) {
                    KeyValue::I64(x) => v.push(Some(*x)),
                    _ => v.push(None),
                }
            }
            Arc::new(Int64Array::from(v))
        }
        ColType::TsMicro => {
            let mut v = Vec::with_capacity(num_out);
            for w in winners {
                match value_of(w) {
                    KeyValue::TsMicro(x) => v.push(Some(*x)),
                    _ => v.push(None),
                }
            }
            Arc::new(TimestampMicrosecondArray::from(v))
        }
        ColType::F64 => {
            let mut v = Vec::with_capacity(num_out);
            for w in winners {
                match value_of(w) {
                    KeyValue::F64(x) => v.push(Some(*x)),
                    _ => v.push(None),
                }
            }
            Arc::new(Float64Array::from(v))
        }
        ColType::Utf8 => {
            let mut v: Vec<Option<String>> = Vec::with_capacity(num_out);
            for w in winners {
                match value_of(w) {
                    KeyValue::Utf8(s) => v.push(Some(s.clone())),
                    _ => v.push(None),
                }
            }
            Arc::new(StringArray::from(v))
        }
    };
    Ok((field, arr))
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    thread_local! {
        /// Granules whose first order key cut rows before the other keys were decoded.
        pub(super) static SPEC0_CUT: Cell<usize> = const { Cell::new(0) };
        /// Granules filtered by the cutoff before their predicates ran.
        pub(super) static CUTOFF_FIRST: Cell<usize> = const { Cell::new(0) };
        /// Top-K scans seeded on the calling thread.
        pub(super) static SEEDED: Cell<usize> = const { Cell::new(0) };
    }
    use crate::format_v2::{
        writer::{
            finalize_part_dir, write_f64_column, write_i16_column, write_i32_column,
            write_i64_column, write_utf8_column,
        },
        ColumnMeta, CompressionCodec, PartMetaExt, GRANULE_ROWS,
    };

    #[test]
    fn native_exec_agg_distinct_simd_like_and_topk() {
        let dir =
            std::env::temp_dir().join(format!("pg_lamina_exec_v2_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let n = GRANULE_ROWS + 500;
        let adv: Vec<i16> = (0..n)
            .map(|i| if i % 5 == 0 { 0 } else { (i % 7) as i16 + 1 })
            .collect();
        let uid: Vec<i64> = (0..n).map(|i| (i % 1000) as i64 * 13).collect();
        let dt: Vec<i32> = (0..n).map(|i| 15887 + (i % 31) as i32).collect();
        let urls: Vec<Option<String>> = (0..n)
            .map(|i| {
                if i % 10 == 0 {
                    Some(format!("https://www.google.com/search?q=item_{i}"))
                } else {
                    Some(format!("https://example.org/page/{i}"))
                }
            })
            .collect();

        let w0 = write_i16_column(&dir, 0, &adv, None, CompressionCodec::Zstd).unwrap();
        let w1 = write_i64_column(&dir, 1, &uid, None, CompressionCodec::Zstd).unwrap();
        let w2 = write_i32_column(&dir, 2, &dt, None, CompressionCodec::Zstd).unwrap();
        let w3 =
            write_utf8_column(&dir, 3, n, |r| urls[r].as_deref(), CompressionCodec::Zstd).unwrap();

        let cols = vec![
            ColumnMeta {
                name: "advengineid".into(),
                col_type: ColType::I16,
                pg_oid: 21,
                nullable: true,
                encoding: w0.encoding,
                codec: w0.codec,
                has_nulls: w0.has_nulls,
                data_bytes: w0.data_bytes,
            },
            ColumnMeta {
                name: "userid".into(),
                col_type: ColType::I64,
                pg_oid: 20,
                nullable: true,
                encoding: w1.encoding,
                codec: w1.codec,
                has_nulls: w1.has_nulls,
                data_bytes: w1.data_bytes,
            },
            ColumnMeta {
                name: "eventdate".into(),
                col_type: ColType::Date32,
                pg_oid: 1082,
                nullable: true,
                encoding: w2.encoding,
                codec: w2.codec,
                has_nulls: w2.has_nulls,
                data_bytes: w2.data_bytes,
            },
            ColumnMeta {
                name: "url".into(),
                col_type: ColType::Utf8,
                pg_oid: 25,
                nullable: true,
                encoding: w3.encoding,
                codec: w3.codec,
                has_nulls: w3.has_nulls,
                data_bytes: w3.data_bytes,
            },
        ];
        finalize_part_dir(&dir, n as u64, vec![], cols, None).unwrap();

        let part = Arc::new(PartReader::open(&dir).unwrap());
        let desc = V2TableDesc {
            table_id: 1,
            name: "hits".into(),
            schema: part.meta().arrow_schema(),
            sort_keys: vec![],
            row_count: n as u64,
            parts: vec![part],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };

        // Q0: COUNT(*)
        let r0 = try_execute_native(
            "SELECT COUNT(*) AS c FROM hits",
            &desc,
            4,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r0, vec![serde_json::json!({"c": n})]);

        // COUNT(*) WHERE AdvEngineID <> 0
        let expected_q1 = adv.iter().filter(|&&x| x != 0).count();
        let r1 = try_execute_native(
            "SELECT COUNT(*) AS c FROM hits WHERE AdvEngineID <> 0",
            &desc,
            4,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r1, vec![serde_json::json!({"c": expected_q1})]);

        // Q4: COUNT(DISTINCT UserID)
        let r4 = try_execute_native(
            "SELECT COUNT(DISTINCT UserID) AS d FROM hits",
            &desc,
            4,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r4, vec![serde_json::json!({"d": 1000})]);

        // MIN(EventDate), MAX(EventDate)
        let r6 = try_execute_native(
            "SELECT MIN(EventDate) AS lo, MAX(EventDate) AS hi FROM hits",
            &desc,
            4,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            r6,
            vec![serde_json::json!({"lo": "2013-07-01", "hi": "2013-07-31"})]
        );

        // SIMD LIKE '%google%'
        let expected_q20 = urls
            .iter()
            .filter(|u| u.as_deref().unwrap().contains("google"))
            .count();
        let r20 = try_execute_native(
            "SELECT COUNT(*) AS c FROM hits WHERE URL LIKE '%google%'",
            &desc,
            4,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r20, vec![serde_json::json!({"c": expected_q20})]);

        // SELECT * WHERE URL LIKE '%google%' ORDER BY UserID DESC LIMIT 3
        let r23 = try_execute_native(
            "SELECT userid, url FROM hits WHERE URL LIKE '%google%' ORDER BY userid DESC LIMIT 3",
            &desc,
            4,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r23.len(), 3);
        assert!(r23[0]["userid"].as_i64().unwrap() >= r23[1]["userid"].as_i64().unwrap());
        assert!(r23[0]["url"].as_str().unwrap().contains("google"));

        // SUM(col), SUM(col + 5)
        let expected_sum: i64 = adv.iter().map(|&x| x as i64).sum();
        let r29 = try_execute_native(
            "SELECT SUM(AdvEngineID) AS s0, SUM(AdvEngineID + 5) AS s5 FROM hits",
            &desc,
            4,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            r29,
            vec![serde_json::json!({"s0": expected_sum, "s5": expected_sum + 5 * n as i64})]
        );

        // Native GROUP BY (single int key + COUNT(*))
        let r_gb = try_execute_native(
            "SELECT AdvEngineID, COUNT(*) AS c FROM hits WHERE AdvEngineID <> 0 GROUP BY AdvEngineID ORDER BY c DESC",
            &desc,
            4,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_gb.len(), 7);
        let gb_sum: i64 = r_gb.iter().map(|r| r["c"].as_i64().unwrap()).sum();
        assert_eq!(gb_sum as usize, expected_q1);

        // Native GROUP BY (REGEXP_REPLACE URL host + AVG(octet_length) + HAVING)
        let r_rx = try_execute_native(
            "SELECT REGEXP_REPLACE(URL, '(?s)^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS k, AVG(octet_length(URL)) AS l, COUNT(*) AS c FROM hits WHERE URL <> '' GROUP BY k HAVING COUNT(*) > 100 ORDER BY c DESC LIMIT 5",
            &desc,
            4,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_rx.len(), 2);
        assert_eq!(r_rx[0]["k"], "example.org");
        assert_eq!(r_rx[1]["k"], "google.com");
        assert_eq!(r_rx[1]["c"].as_i64().unwrap() as usize, expected_q20);

        // Native GROUP BY (int key + COUNT(DISTINCT UserID) + inline num aggs)
        let r_dist = try_execute_native(
            "SELECT AdvEngineID, COUNT(DISTINCT UserID) AS u FROM hits GROUP BY AdvEngineID ORDER BY u DESC LIMIT 3",
            &desc,
            4,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_dist.len(), 3);

        let r_q08 = try_execute_native(
            "SELECT AdvEngineID, SUM(AdvEngineID) AS s, COUNT(*) AS c, COUNT(DISTINCT UserID) AS u FROM hits GROUP BY AdvEngineID ORDER BY c DESC LIMIT 3",
            &desc,
            4,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_q08.len(), 3);
        assert_eq!(r_q08[0]["advengineid"], 0);
        assert_eq!(r_q08[0]["s"], 0);
        assert_eq!(r_q08[0]["u"], 200);

        // Native GROUP BY (two-pass radix i64 COUNT(*) Top-K)
        let r_q15 = try_execute_native(
            "SELECT UserID, COUNT(*) AS c FROM hits GROUP BY UserID ORDER BY c DESC LIMIT 5",
            &desc,
            4,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_q15.len(), 5);
        assert_eq!(r_q15[0]["c"], (n / 1000 + 1) as i64);

        // Native GROUP BY (AVG(length(URL)))
        let r_q27 = try_execute_native(
            "SELECT AdvEngineID, AVG(length(URL)) AS l, COUNT(*) AS c FROM hits WHERE URL <> '' GROUP BY AdvEngineID HAVING COUNT(*) > 100 ORDER BY l DESC LIMIT 3",
            &desc,
            4,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_q27.len(), 3);
        assert!(r_q27[0]["l"].as_f64().unwrap() > 10.0);

        // Zone-map Top-K early-stop (ASC + DESC + string ORDER BY LIMIT)
        let r_zm_asc = try_execute_native(
            "SELECT UserID, URL FROM hits WHERE URL <> '' ORDER BY UserID ASC LIMIT 5",
            &desc,
            4,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_zm_asc.len(), 5);
        assert_eq!(r_zm_asc[0]["userid"], 0);
        assert_eq!(r_zm_asc[4]["userid"], 0);

        let r_zm_desc = try_execute_native(
            "SELECT UserID FROM hits ORDER BY UserID DESC LIMIT 3",
            &desc,
            4,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_zm_desc.len(), 3);
        assert_eq!(r_zm_desc[0]["userid"], 999 * 13);

        let r_zm_str = try_execute_native(
            "SELECT URL FROM hits WHERE URL <> '' ORDER BY URL ASC LIMIT 3",
            &desc,
            4,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_zm_str.len(), 3);
        assert!(r_zm_str[0]["url"].as_str().unwrap() <= r_zm_str[1]["url"].as_str().unwrap());

        // Native GROUP BY (two-stage flat (u32, i64) COUNT(DISTINCT) on UTF-8)
        let r_q13 = try_execute_native(
            "SELECT url, COUNT(DISTINCT userid) AS u FROM hits WHERE url <> '' GROUP BY url ORDER BY u DESC LIMIT 5",
            &desc,
            4,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_q13.len(), 5);
        assert_eq!(r_q13[0]["u"], 1);

        // Native GROUP BY (ConstI64 + direct-slice UTF-8 COUNT(*))
        let r_q34 = try_execute_native(
            "SELECT 1, url, COUNT(*) AS c FROM hits GROUP BY 1, url ORDER BY c DESC LIMIT 5",
            &desc,
            4,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_q34.len(), 5);
        assert_eq!(r_q34[0]["c"], 1);

        // Native GROUP BY (unordered GROUP BY ... LIMIT K streaming early-stop)
        let r_q17 = try_execute_native(
            "SELECT userid, url, COUNT(*) AS c FROM hits GROUP BY userid, url LIMIT 5",
            &desc,
            4,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_q17.len(), 5);
        assert_eq!(r_q17[0]["c"], 1);

        // Window functions now execute via generic evaluator; unsupported window modifiers error cleanly.
        let r_win = try_execute_native(
            "SELECT AdvEngineID, ROW_NUMBER() OVER () AS rn FROM hits LIMIT 5",
            &desc,
            4,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_win.len(), 5);
        assert_eq!(r_win[0]["rn"], 1);
        assert_eq!(r_win[4]["rn"], 5);

        let r_unsupported_win = try_execute_native(
            "SELECT AdvEngineID, SUM(WatchID) OVER (ORDER BY AdvEngineID GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM hits LIMIT 5",
            &desc,
            4,
            SqlDialect::Postgres,
        );
        assert!(r_unsupported_win.is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn exec_f64_nan_inf_neg_zero_and_distinct() {
        let dir =
            std::env::temp_dir().join(format!("pg_lamina_exec_m3_f64_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let neg_nan = f64::from_bits(0xfff8_0000_0000_0000);
        let n = GRANULE_ROWS + 10;
        let mut id = Vec::with_capacity(n);
        let mut k = Vec::with_capacity(n);
        let mut f = Vec::with_capacity(n);
        let mut valid = Vec::with_capacity(n);
        for i in 0..GRANULE_ROWS {
            id.push(i as i32);
            k.push(1i32);
            f.push(if i % 2 == 0 { f64::NAN } else { neg_nan });
            valid.push(true);
        }
        let specials = [
            (0i32, -0.0f64, true),
            (0, 0.0, true),
            (2, 1.0, true),
            (2, f64::NAN, true),
            (3, f64::NEG_INFINITY, true),
            (3, f64::INFINITY, true),
            (3, 1e308, true),
            (4, 0.0, false),
            (4, 0.0, false),
            (4, -0.0, true),
        ];
        for (idx, &(kv, fv, vv)) in specials.iter().enumerate() {
            id.push((GRANULE_ROWS + idx) as i32);
            k.push(kv);
            f.push(fv);
            valid.push(vv);
        }

        let w0 = write_i32_column(&dir, 0, &id, None, CompressionCodec::Lz4).unwrap();
        let w1 = write_i32_column(&dir, 1, &k, None, CompressionCodec::Lz4).unwrap();
        let w2 = write_f64_column(&dir, 2, &f, Some(&valid), CompressionCodec::Lz4).unwrap();
        let cols = vec![
            ColumnMeta {
                name: "id".into(),
                col_type: ColType::I32,
                pg_oid: 23,
                nullable: false,
                encoding: w0.encoding,
                codec: w0.codec,
                has_nulls: w0.has_nulls,
                data_bytes: w0.data_bytes,
            },
            ColumnMeta {
                name: "k".into(),
                col_type: ColType::I32,
                pg_oid: 23,
                nullable: false,
                encoding: w1.encoding,
                codec: w1.codec,
                has_nulls: w1.has_nulls,
                data_bytes: w1.data_bytes,
            },
            ColumnMeta {
                name: "f".into(),
                col_type: ColType::F64,
                pg_oid: 701,
                nullable: true,
                encoding: w2.encoding,
                codec: w2.codec,
                has_nulls: w2.has_nulls,
                data_bytes: w2.data_bytes,
            },
        ];
        finalize_part_dir(&dir, n as u64, vec![], cols, None).unwrap();
        let part = Arc::new(PartReader::open(&dir).unwrap());
        let desc = V2TableDesc {
            table_id: 2,
            name: "m3_f64".into(),
            schema: part.meta().arrow_schema(),
            sort_keys: vec![],
            row_count: n as u64,
            parts: vec![part],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };

        for workers in [1, 4] {
            let meta_all = try_execute_native(
                "SELECT min(f) AS mn, max(f) AS mx, sum(f) AS sm, avg(f) AS av, count(DISTINCT f) AS cd FROM m3_f64",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(meta_all[0]["mn"], "-Infinity");
            assert_eq!(meta_all[0]["mx"], "NaN");
            assert_eq!(meta_all[0]["sm"], "NaN");
            assert_eq!(meta_all[0]["av"], "NaN");
            assert_eq!(meta_all[0]["cd"], 6);

            let zero_cnt = try_execute_native(
                "SELECT count(*) AS c FROM m3_f64 WHERE f = 0.0",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(zero_cnt[0]["c"], 3);

            let neg_zero_cnt = try_execute_native(
                "SELECT count(*) AS c FROM m3_f64 WHERE f = -0.0",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(neg_zero_cnt[0]["c"], 3);

            let nan_eq = try_execute_native(
                "SELECT count(*) AS c FROM m3_f64 WHERE f = 'NaN'::double precision",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(nan_eq[0]["c"], (GRANULE_ROWS + 1) as i64);

            let inf_eq = try_execute_native(
                "SELECT count(*) AS c FROM m3_f64 WHERE f IN ('Infinity'::float8, '-Infinity'::float8)",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(inf_eq[0]["c"], 2);

            let grp = try_execute_native(
                "SELECT f, count(*) AS c FROM m3_f64 GROUP BY f ORDER BY f ASC NULLS LAST",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(grp.len(), 7);
            assert_eq!(grp[0]["f"], "-Infinity");
            assert_eq!(grp[1]["c"], 3); // -0.0 and 0.0 merged
            assert_eq!(grp[5]["f"], "NaN");
            assert_eq!(grp[5]["c"], (GRANULE_ROWS + 1) as i64);
            assert!(grp[6]["f"].is_null());
            assert_eq!(grp[6]["c"], 2);

            let topk = try_execute_native(
                "SELECT id, f FROM m3_f64 ORDER BY f DESC NULLS FIRST, id ASC LIMIT 3",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(topk.len(), 3);
            assert!(topk[0]["f"].is_null());
            assert_eq!(topk[2]["f"], "NaN");
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn exec_3vl_not_count_null_min_int_groupby_like() {
        let dir =
            std::env::temp_dir().join(format!("pg_lamina_exec_m3_mix_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let s_vals = vec![i16::MIN, 0, i16::MAX, 0];
        let s_valid = vec![true, true, true, false];
        let i_vals = vec![i32::MIN, 1, 2, 0];
        let i_valid = vec![true, true, true, false];
        let bi_vals = vec![i64::MIN, 10, 20, 0];
        let bi_valid = vec![true, true, true, false];
        let txt_vals: Vec<Option<&str>> = vec![Some("foo"), Some(""), Some("bar"), None];
        let n = s_vals.len();

        let w0 = write_i16_column(&dir, 0, &s_vals, Some(&s_valid), CompressionCodec::Lz4).unwrap();
        let w1 = write_i32_column(&dir, 1, &i_vals, Some(&i_valid), CompressionCodec::Lz4).unwrap();
        let w2 =
            write_i64_column(&dir, 2, &bi_vals, Some(&bi_valid), CompressionCodec::Lz4).unwrap();
        let w3 = write_utf8_column(&dir, 3, n, |r| txt_vals[r], CompressionCodec::Lz4).unwrap();
        let cols = vec![
            ColumnMeta {
                name: "s".into(),
                col_type: ColType::I16,
                pg_oid: 21,
                nullable: true,
                encoding: w0.encoding,
                codec: w0.codec,
                has_nulls: w0.has_nulls,
                data_bytes: w0.data_bytes,
            },
            ColumnMeta {
                name: "i".into(),
                col_type: ColType::I32,
                pg_oid: 23,
                nullable: true,
                encoding: w1.encoding,
                codec: w1.codec,
                has_nulls: w1.has_nulls,
                data_bytes: w1.data_bytes,
            },
            ColumnMeta {
                name: "bi".into(),
                col_type: ColType::I64,
                pg_oid: 20,
                nullable: true,
                encoding: w2.encoding,
                codec: w2.codec,
                has_nulls: w2.has_nulls,
                data_bytes: w2.data_bytes,
            },
            ColumnMeta {
                name: "txt".into(),
                col_type: ColType::Utf8,
                pg_oid: 25,
                nullable: true,
                encoding: w3.encoding,
                codec: w3.codec,
                has_nulls: w3.has_nulls,
                data_bytes: w3.data_bytes,
            },
        ];
        finalize_part_dir(&dir, n as u64, vec![], cols, None).unwrap();
        let part = Arc::new(PartReader::open(&dir).unwrap());
        let desc = V2TableDesc {
            table_id: 3,
            name: "m3_mix".into(),
            schema: part.meta().arrow_schema(),
            sort_keys: vec![],
            row_count: n as u64,
            parts: vec![part],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };

        for workers in [1, 4] {
            // Bug #3: WHERE NOT (...) excludes NULL row
            let not_eq = try_execute_native(
                "SELECT count(*) AS c FROM m3_mix WHERE NOT (s = 0)",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(not_eq[0]["c"], 2);

            // Bug #5: COUNT(NULL) & COUNT(DISTINCT NULL) return 0
            let cnt_null = try_execute_native(
                "SELECT count(NULL) AS cn, count((NULL)) AS cnp, count(DISTINCT NULL) AS cdn, count(*) AS ca FROM m3_mix",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(cnt_null[0]["cn"], 0);
            assert_eq!(cnt_null[0]["cnp"], 0);
            assert_eq!(cnt_null[0]["cdn"], 0);
            assert_eq!(cnt_null[0]["ca"], 4);

            // Bug #11: minimum signed integer literals
            let min_ints = try_execute_native(
                "SELECT count(*) AS c FROM m3_mix WHERE s = -32768 AND i = -2147483648 AND bi = -9223372036854775808",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(min_ints[0]["c"], 1);

            // Bug #14: LIKE '%' and NOT LIKE '%'
            let like_pct = try_execute_native(
                "SELECT count(*) AS c FROM m3_mix WHERE txt LIKE '%'",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(like_pct[0]["c"], 3);

            let not_like_pct = try_execute_native(
                "SELECT count(*) AS c FROM m3_mix WHERE txt NOT LIKE '%'",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(not_like_pct[0]["c"], 0);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn exec_bug8_bug9_integer_overflow_and_col_plus_const() {
        let dir =
            std::env::temp_dir().join(format!("pg_lamina_exec_m4_int_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let k1 = vec![1i32, 1, 2, 2, 3, 3, 4, 5];
        let k2 = vec![1i32, 1, 1, 1, 1, 1, 1, 1];
        let s = vec![
            Some(i16::MAX),
            Some(i16::MAX),
            Some(i16::MIN),
            Some(i16::MIN),
            Some(0),
            Some(0),
            Some(20),
            None,
        ];
        let i = vec![i32::MAX, i32::MAX, i32::MIN, i32::MIN, 0, 0, 20, 0];
        let bi = vec![
            i64::MAX,
            -10,
            5_000_000_000_000_000_000i64,
            5_000_000_000_000_000_000i64,
            -5_000_000_000_000_000_000i64,
            -5_000_000_000_000_000_000i64,
            i64::MAX,
            0,
        ];
        let d = vec![1.0f64, 2.0, 1.0, 2.0, 1.0, 2.0, 1.0, 1.0];
        let n = k1.len();

        let s_vals: Vec<i16> = s.iter().map(|v| v.unwrap_or(0)).collect();
        let s_valid: Vec<bool> = s.iter().map(|v| v.is_some()).collect();

        let w0 = write_i32_column(&dir, 0, &k1, None, CompressionCodec::Lz4).unwrap();
        let w1 = write_i32_column(&dir, 1, &k2, None, CompressionCodec::Lz4).unwrap();
        let w2 = write_i16_column(&dir, 2, &s_vals, Some(&s_valid), CompressionCodec::Lz4).unwrap();
        let w3 = write_i32_column(&dir, 3, &i, None, CompressionCodec::Lz4).unwrap();
        let w4 = write_i64_column(&dir, 4, &bi, None, CompressionCodec::Lz4).unwrap();
        let w5 = write_f64_column(&dir, 5, &d, None, CompressionCodec::Lz4).unwrap();
        let cols = vec![
            ColumnMeta {
                name: "k1".into(),
                col_type: ColType::I32,
                pg_oid: 23,
                nullable: false,
                encoding: w0.encoding,
                codec: w0.codec,
                has_nulls: w0.has_nulls,
                data_bytes: w0.data_bytes,
            },
            ColumnMeta {
                name: "k2".into(),
                col_type: ColType::I32,
                pg_oid: 23,
                nullable: false,
                encoding: w1.encoding,
                codec: w1.codec,
                has_nulls: w1.has_nulls,
                data_bytes: w1.data_bytes,
            },
            ColumnMeta {
                name: "s".into(),
                col_type: ColType::I16,
                pg_oid: 21,
                nullable: true,
                encoding: w2.encoding,
                codec: w2.codec,
                has_nulls: w2.has_nulls,
                data_bytes: w2.data_bytes,
            },
            ColumnMeta {
                name: "i".into(),
                col_type: ColType::I32,
                pg_oid: 23,
                nullable: false,
                encoding: w3.encoding,
                codec: w3.codec,
                has_nulls: w3.has_nulls,
                data_bytes: w3.data_bytes,
            },
            ColumnMeta {
                name: "bi".into(),
                col_type: ColType::I64,
                pg_oid: 20,
                nullable: false,
                encoding: w4.encoding,
                codec: w4.codec,
                has_nulls: w4.has_nulls,
                data_bytes: w4.data_bytes,
            },
            ColumnMeta {
                name: "d".into(),
                col_type: ColType::F64,
                pg_oid: 701,
                nullable: false,
                encoding: w5.encoding,
                codec: w5.codec,
                has_nulls: w5.has_nulls,
                data_bytes: w5.data_bytes,
            },
        ];
        finalize_part_dir(&dir, n as u64, vec![], cols, None).unwrap();
        let part = Arc::new(PartReader::open(&dir).unwrap());
        let desc = V2TableDesc {
            table_id: 5,
            name: "m4_int".into(),
            schema: part.meta().arrow_schema(),
            sort_keys: vec![],
            row_count: n as u64,
            parts: vec![part],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };

        for workers in [1, 4] {
            // Bug #8: exact i64::MAX sum succeeds
            let exact_max = try_execute_native(
                "SELECT k1, sum(bi) AS sm FROM m4_int WHERE k1 = 4 GROUP BY k1",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(exact_max[0]["sm"], i64::MAX);

            // Bug #8: GROUP BY SUM(bi) > i64::MAX and < i64::MIN fail
            for q in [
                "SELECT k1, sum(bi) FROM m4_int WHERE k1 = 2 GROUP BY k1",
                "SELECT k1, sum(bi) FROM m4_int WHERE k1 = 3 GROUP BY k1",
                // 2-key GROUP BY (used to hit InlineNumAcc)
                "SELECT k1, k2, sum(bi), count(*) FROM m4_int WHERE k1 = 2 GROUP BY k1, k2",
                // i32 + DISTINCT + SUM(bi) (used to hit detect_i32_distinct_num)
                "SELECT k1, count(DISTINCT d), sum(bi) FROM m4_int WHERE k1 = 2 GROUP BY k1",
            ] {
                let err = try_execute_native(q, &desc, workers, SqlDialect::Postgres).unwrap_err();
                assert!(err.contains("overflow"), "q={q}, err={err}");
            }

            // Bug #8: SUM(bi + 1) & AVG(bi + 1) on cancelling [i64::MAX, -10]
            for q in [
                "SELECT k1, sum(bi + 1) FROM m4_int WHERE k1 = 1 GROUP BY k1",
                "SELECT k1, avg(bi + 1) FROM m4_int WHERE k1 = 1 GROUP BY k1",
                // Ungrouped filtered (scan path)
                "SELECT sum(bi + 1) FROM m4_int WHERE k1 = 1",
                "SELECT avg(bi + 1) FROM m4_int WHERE k1 = 1",
                // Ungrouped unfiltered (metadata fast path)
                "SELECT sum(bi + 1) FROM m4_int",
                "SELECT avg(bi + 1) FROM m4_int",
            ] {
                let err = try_execute_native(q, &desc, workers, SqlDialect::Postgres).unwrap_err();
                assert!(err.contains("out of range"), "q={q}, err={err}");
            }

            // Bug #8: AVG(bi) without add_const does NOT overflow
            let avg_2key = try_execute_native(
                "SELECT k1, k2, avg(bi) AS av FROM m4_int WHERE k1 = 2 GROUP BY k1, k2",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert!((avg_2key[0]["av"].as_f64().unwrap() - 5e18).abs() < 1e6);

            let avg_dist = try_execute_native(
                "SELECT k1, count(DISTINCT d) AS cd, avg(bi) AS av FROM m4_int WHERE k1 = 2 GROUP BY k1",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(avg_dist[0]["cd"], 2);
            assert!((avg_dist[0]["av"].as_f64().unwrap() - 5e18).abs() < 1e6);

            // I16/I32 InlineNumAcc still works
            let ok_inline = try_execute_native(
                "SELECT k1, k2, sum(s) AS ss, avg(i) AS ai FROM m4_int WHERE k1 = 4 GROUP BY k1, k2",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(ok_inline[0]["ss"], 20);
            assert_eq!(ok_inline[0]["ai"], 20.0);

            // Bug #9: GROUP BY s + 1 / s - 1 widens to i64 without wraparound
            for q in [
                "SELECT s + 1 AS k, count(*) AS c FROM m4_int GROUP BY s + 1 ORDER BY k",
                "SELECT s + 1 AS k, count(*) AS c FROM m4_int GROUP BY s + 1 LIMIT 5",
                "SELECT s + 1 AS k, sum(i) AS si FROM m4_int GROUP BY s + 1 ORDER BY k",
            ] {
                let res = try_execute_native(q, &desc, workers, SqlDialect::Postgres)
                    .unwrap()
                    .unwrap();
                let keys: Vec<Option<i64>> = res.iter().map(|r| r["k"].as_i64()).collect();
                assert!(keys.contains(&Some(32768)), "q={q}, res={res:?}");
                assert!(keys.contains(&Some(-32767)), "q={q}, res={res:?}");
                assert!(
                    keys.contains(&None),
                    "NULL group missing in q={q}, res={res:?}"
                );
            }

            let s_sub = try_execute_native(
                "SELECT s - 1 AS k, count(*) AS c FROM m4_int WHERE k1 = 2 GROUP BY s - 1",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(s_sub[0]["k"], -32769);

            // Multi-key on same column (hits run_i64_count_only I16 direct, run_i64_count_topk_radix, run_i64_general)
            for q in [
                "SELECT s, s + 1 AS k, count(*) AS c FROM m4_int WHERE k1 = 1 GROUP BY s, s + 1",
                "SELECT s, s + 1 AS k, count(*) AS c FROM m4_int WHERE k1 = 1 GROUP BY s, s + 1 ORDER BY c DESC LIMIT 2",
                "SELECT s, s + 1 AS k, sum(i) AS si FROM m4_int WHERE k1 = 1 GROUP BY s, s + 1",
            ] {
                let res = try_execute_native(q, &desc, workers, SqlDialect::Postgres)
                    .unwrap()
                    .unwrap();
                assert_eq!(res[0]["s"], 32767);
                assert_eq!(res[0]["k"], 32768);
            }

            // I32 col + const widens cleanly
            let i_plus = try_execute_native(
                "SELECT i + 1 AS k, count(*) AS c FROM m4_int WHERE k1 = 1 GROUP BY i + 1",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(i_plus[0]["k"], 2_147_483_648_i64);

            let i_minus = try_execute_native(
                "SELECT i - 1 AS k, count(*) AS c FROM m4_int WHERE k1 = 2 GROUP BY i - 1",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(i_minus[0]["k"], -2_147_483_649_i64);

            // I64 col + const overflow returns error across all paths
            for q in [
                "SELECT bi + 1 AS k, count(*) FROM m4_int WHERE k1 = 1 GROUP BY bi + 1",
                "SELECT bi + 1 AS k, sum(i) FROM m4_int WHERE k1 = 1 GROUP BY bi + 1",
                "SELECT bi, bi + 1 AS k, count(*) FROM m4_int WHERE k1 = 1 GROUP BY bi, bi + 1",
                "SELECT bi, bi + 1 AS k, count(*) AS c FROM m4_int WHERE k1 = 1 GROUP BY bi, bi + 1 ORDER BY c DESC LIMIT 2",
                "SELECT bi, bi + 1 AS k, sum(i) FROM m4_int WHERE k1 = 1 GROUP BY bi, bi + 1",
            ] {
                let err = try_execute_native(q, &desc, workers, SqlDialect::Postgres).unwrap_err();
                assert!(err.contains("out of range"), "q={q}, err={err}");
            }
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn exec_bug9_eager_overflow_under_pruning_and_limit() {
        let mut tables = Vec::new();
        for (tag, n_rows) in [
            ("same_granule", 5001usize),
            ("multi_granule", GRANULE_ROWS + 10),
        ] {
            let dir = std::env::temp_dir()
                .join(format!("pg_lamina_exec_m4_b9_{tag}_{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();

            let mut s_vals = Vec::with_capacity(n_rows);
            let mut i_vals = Vec::with_capacity(n_rows);
            let mut bi_vals = Vec::with_capacity(n_rows);
            let mut txt_vals = Vec::with_capacity(n_rows);
            for r in 0..n_rows - 1 {
                let k = (r % 1000) + 1;
                s_vals.push((r % 10) as i16);
                i_vals.push(1i32);
                bi_vals.push(k as i64);
                txt_vals.push(format!("k_{k}"));
            }
            s_vals.push(1i16);
            i_vals.push(1i32);
            bi_vals.push(i64::MAX);
            txt_vals.push("max_loser".to_string());

            let w0 = write_i16_column(&dir, 0, &s_vals, None, CompressionCodec::Lz4).unwrap();
            let w1 = write_i32_column(&dir, 1, &i_vals, None, CompressionCodec::Lz4).unwrap();
            let w2 = write_i64_column(&dir, 2, &bi_vals, None, CompressionCodec::Lz4).unwrap();
            let w3 = write_utf8_column(
                &dir,
                3,
                n_rows,
                |r| Some(txt_vals[r].as_str()),
                CompressionCodec::Lz4,
            )
            .unwrap();
            let cols = vec![
                ColumnMeta {
                    name: "s".into(),
                    col_type: ColType::I16,
                    pg_oid: 21,
                    nullable: false,
                    encoding: w0.encoding,
                    codec: w0.codec,
                    has_nulls: w0.has_nulls,
                    data_bytes: w0.data_bytes,
                },
                ColumnMeta {
                    name: "i".into(),
                    col_type: ColType::I32,
                    pg_oid: 23,
                    nullable: false,
                    encoding: w1.encoding,
                    codec: w1.codec,
                    has_nulls: w1.has_nulls,
                    data_bytes: w1.data_bytes,
                },
                ColumnMeta {
                    name: "bi".into(),
                    col_type: ColType::I64,
                    pg_oid: 20,
                    nullable: false,
                    encoding: w2.encoding,
                    codec: w2.codec,
                    has_nulls: w2.has_nulls,
                    data_bytes: w2.data_bytes,
                },
                ColumnMeta {
                    name: "txt".into(),
                    col_type: ColType::Utf8,
                    pg_oid: 25,
                    nullable: false,
                    encoding: w3.encoding,
                    codec: w3.codec,
                    has_nulls: w3.has_nulls,
                    data_bytes: w3.data_bytes,
                },
            ];
            finalize_part_dir(&dir, n_rows as u64, vec![], cols, None).unwrap();
            let part = Arc::new(PartReader::open(&dir).unwrap());
            let desc = V2TableDesc {
                table_id: 7,
                name: "m4_b9_topk".into(),
                schema: part.meta().arrow_schema(),
                sort_keys: vec![],
                row_count: n_rows as u64,
                parts: vec![part],
                pg_oids: Vec::new(),
                pruned_parts: 0,
                pruned_granules: 0,
            };
            tables.push((dir, desc));
        }

        let overflow_queries = [
            "SELECT bi + 1 AS k, count(*) AS c FROM m4_b9_topk GROUP BY bi + 1 ORDER BY c DESC LIMIT 1",
            "SELECT bi + 1 AS k, sum(i) AS s, count(*) AS c FROM m4_b9_topk GROUP BY bi + 1 ORDER BY c DESC LIMIT 1",
            "SELECT bi + 1 AS k, count(*) AS c FROM m4_b9_topk GROUP BY bi + 1 HAVING count(*) > 2",
            "SELECT bi + 1 AS k, count(*) AS c FROM m4_b9_topk GROUP BY bi + 1 LIMIT 1",
            "SELECT bi, bi + 1 AS k, count(*) AS c FROM m4_b9_topk GROUP BY bi, bi + 1 ORDER BY c DESC LIMIT 1",
            "SELECT bi, bi + 1 AS k, sum(i) AS s, count(*) AS c FROM m4_b9_topk GROUP BY bi, bi + 1 ORDER BY c DESC LIMIT 1",
            "SELECT bi, bi + 1 AS k, count(*) AS c FROM m4_b9_topk GROUP BY bi, bi + 1 HAVING count(*) > 2",
            "SELECT bi, bi + 1 AS k, count(*) AS c FROM m4_b9_topk GROUP BY bi, bi + 1 LIMIT 1",
            "SELECT txt, bi + 1 AS k, count(*) AS c FROM m4_b9_topk GROUP BY txt, bi + 1 ORDER BY c DESC LIMIT 1",
            "SELECT txt, bi + 1 AS k, sum(i) AS s, count(*) AS c FROM m4_b9_topk GROUP BY txt, bi + 1 ORDER BY c DESC LIMIT 1",
            "SELECT txt, bi + 1 AS k, count(*) AS c FROM m4_b9_topk GROUP BY txt, bi + 1 LIMIT 1",
            "SELECT s, s + 9223372036854775807 AS k, count(*) AS c FROM m4_b9_topk GROUP BY s, s + 9223372036854775807 HAVING count(*) > 9000",
        ];

        let filtered_ok_queries = [
            "SELECT bi + 1 AS k, count(*) AS c FROM m4_b9_topk WHERE bi < 9223372036854775807 GROUP BY bi + 1 ORDER BY c DESC LIMIT 1",
            "SELECT bi, bi + 1 AS k, count(*) AS c FROM m4_b9_topk WHERE bi < 9223372036854775807 GROUP BY bi, bi + 1 ORDER BY c DESC LIMIT 1",
            "SELECT bi, bi + 1 AS k, sum(i) AS s, count(*) AS c FROM m4_b9_topk WHERE bi < 9223372036854775807 GROUP BY bi, bi + 1 ORDER BY c DESC LIMIT 1",
            "SELECT txt, bi + 1 AS k, count(*) AS c FROM m4_b9_topk WHERE bi < 9223372036854775807 GROUP BY txt, bi + 1 ORDER BY c DESC LIMIT 1",
            "SELECT txt, bi + 1 AS k, sum(i) AS s, count(*) AS c FROM m4_b9_topk WHERE bi < 9223372036854775807 GROUP BY txt, bi + 1 ORDER BY c DESC LIMIT 1",
            "SELECT bi + 1 AS k, count(*) AS c FROM m4_b9_topk WHERE bi < 9223372036854775807 GROUP BY bi + 1 HAVING count(*) > 2",
            "SELECT bi + 1 AS k, count(*) AS c FROM m4_b9_topk WHERE bi < 9223372036854775807 GROUP BY bi + 1 LIMIT 1",
            "SELECT txt, bi + 1 AS k, count(*) AS c FROM m4_b9_topk WHERE bi < 9223372036854775807 GROUP BY txt, bi + 1 LIMIT 1",
        ];

        for (_, desc) in &tables {
            for workers in [1, 4] {
                for q in overflow_queries {
                    let err =
                        try_execute_native(q, desc, workers, SqlDialect::Postgres).unwrap_err();
                    assert!(
                        err.contains("out of range"),
                        "q={q}, workers={workers}, err={err}"
                    );
                }
                for q in filtered_ok_queries {
                    let rows = try_execute_native(q, desc, workers, SqlDialect::Postgres)
                        .unwrap()
                        .unwrap();
                    assert!(!rows.is_empty(), "q={q}, workers={workers}");
                }
            }
        }

        for (dir, _) in tables {
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn exec_bug12_regexp_replace_and_null_safety() {
        let dir =
            std::env::temp_dir().join(format!("pg_lamina_exec_m4_b12_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let urls: Vec<Option<&str>> = vec![
            Some("http://www./foo"),
            Some("https://www./"),
            Some("https://www.example.com/path"),
            Some("https://wwwxexample.com/path"),
            Some("https://example.com/foo\nbar"),
            Some("foo_mid_bar"),
            Some(""),
            None,
        ];
        let n = urls.len();
        let w0 = write_utf8_column(&dir, 0, n, |r| urls[r], CompressionCodec::Lz4).unwrap();
        finalize_part_dir(
            &dir,
            n as u64,
            vec![],
            vec![ColumnMeta {
                name: "url".into(),
                col_type: ColType::Utf8,
                pg_oid: 25,
                nullable: true,
                encoding: w0.encoding,
                codec: w0.codec,
                has_nulls: w0.has_nulls,
                data_bytes: w0.data_bytes,
            }],
            None,
        )
        .unwrap();
        let part = Arc::new(PartReader::open(&dir).unwrap());
        let desc = V2TableDesc {
            table_id: 6,
            name: "m4_rx".into(),
            schema: part.meta().arrow_schema(),
            sort_keys: vec![],
            row_count: n as u64,
            parts: vec![part],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };

        for dialect in [SqlDialect::ClickHouse, SqlDialect::Postgres] {
            for workers in [1, 4] {
                // Count-only (run_arena_count_only)
                // Note: `https://wwwxexample.com/path` MUST extract `wwwxexample.com`,
                // NOT `example.com` (proves `www\.` preserved its backslash in ClickHouse mode),
                // and `\1` MUST extract hostnames, NOT literal `"1"`.
                let cnt_res = try_execute_native(
                    "SELECT REGEXP_REPLACE(url, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS host, count(*) AS c FROM m4_rx GROUP BY host ORDER BY host NULLS LAST",
                    &desc,
                    workers,
                    dialect,
                )
                .unwrap()
                .unwrap();
                let hosts: Vec<(Option<&str>, i64)> = cnt_res
                    .iter()
                    .map(|r| (r["host"].as_str(), r["c"].as_i64().unwrap()))
                    .collect();
                assert_eq!(
                    hosts,
                    vec![
                        (Some(""), 1),
                        (Some("example.com"), 2),
                        (Some("foo_mid_bar"), 1),
                        (Some("www."), 2),
                        (Some("wwwxexample.com"), 1),
                        (None, 1),
                    ],
                    "dialect={dialect:?}, workers={workers}"
                );

                // Fast path run_regexp_host_agg WITH fused filter (WHERE url <> '')
                let len_fn = if dialect.is_clickhouse() {
                    "length(url)"
                } else {
                    "octet_length(url)"
                };
                let fast_sql = format!(
                    "SELECT REGEXP_REPLACE(url, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS host, avg({len_fn}) AS av, count(*) AS c, min(url) AS mn FROM m4_rx WHERE url <> '' GROUP BY host ORDER BY host"
                );
                let fast_res = try_execute_native(&fast_sql, &desc, workers, dialect)
                    .unwrap()
                    .unwrap();
                assert_eq!(fast_res.len(), 4);
                assert_eq!(fast_res[0]["host"], "example.com");
                assert_eq!(fast_res[0]["c"], 2);
                assert_eq!(fast_res[2]["host"], "www.");
                assert_eq!(fast_res[2]["c"], 2);
                assert_eq!(fast_res[2]["mn"], "http://www./foo");
                assert_eq!(fast_res[3]["host"], "wwwxexample.com");
                assert_eq!(fast_res[3]["c"], 1);

                // Nullable column WITHOUT fused filter must preserve NULL group via fallback
                let null_safe_res = try_execute_native(
                    "SELECT REGEXP_REPLACE(url, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS host, avg(octet_length(url)) AS av, count(*) AS c FROM m4_rx GROUP BY host ORDER BY host NULLS LAST",
                    &desc,
                    workers,
                    dialect,
                )
                .unwrap()
                .unwrap();
                assert_eq!(null_safe_res.len(), 6);
                assert!(null_safe_res[5]["host"].is_null());
                assert_eq!(null_safe_res[5]["c"], 1);

                // Literal $1 must NOT trigger UrlHost
                let dollar_res = try_execute_native(
                    "SELECT REGEXP_REPLACE(url, '^https?://(?:www\\.)?([^/]+)/.*$', '$1') AS host, count(*) AS c FROM m4_rx WHERE url = 'https://example.com/foo\nbar' GROUP BY host",
                    &desc,
                    workers,
                    dialect,
                )
                .unwrap()
                .unwrap();
                assert_eq!(dollar_res[0]["host"], "$1");
                assert_eq!(dollar_res[0]["c"], 1);
            }
        }

        // Postgres standard-conforming string: `'\\&'` -> literal `\&`
        for workers in [1, 4] {
            let amp_res = try_execute_native(
                "SELECT REGEXP_REPLACE(url, 'foo', '\\\\&') AS host, count(*) AS c FROM m4_rx WHERE url = 'foo_mid_bar' GROUP BY host",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(amp_res[0]["host"], r"\&_mid_bar");
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn t5_gap01_bpchar_regexp_replace_and_t5_gap02_cross_width_filter_exec() {
        let dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(".local")
            .join(format!("pgl_t5_gap01_02_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let s_vals = vec![-32768i16, 10, 32767, 10, 32767];
        let i_vals = vec![-2_147_483_648i32, 42, 2_147_483_647, 42, 2_147_483_647];
        let c_vals: Vec<Option<&str>> =
            vec![Some("a   "), Some("ab  "), Some("    "), Some("é   "), None];
        let b_vals = vec![true, false, true, false, true];
        let n = s_vals.len();

        let w0 = write_i16_column(&dir, 0, &s_vals, None, CompressionCodec::Zstd).unwrap();
        let w1 = write_i32_column(&dir, 1, &i_vals, None, CompressionCodec::Zstd).unwrap();
        let w2 = write_utf8_column(&dir, 2, n, |r| c_vals[r], CompressionCodec::Zstd).unwrap();
        let w3 = crate::format_v2::writer::write_bool_column(
            &dir,
            3,
            &b_vals,
            None,
            CompressionCodec::Zstd,
        )
        .unwrap();

        let pk = crate::format_v2::index::PrimaryKeyIndex {
            key_types: vec![ColType::I16, ColType::I32],
            entries: vec![vec![KeyValue::I16(-32768), KeyValue::I32(-2_147_483_648)]],
        };
        finalize_part_dir(
            &dir,
            n as u64,
            vec![0, 1],
            vec![
                ColumnMeta {
                    name: "s".into(),
                    col_type: ColType::I16,
                    pg_oid: 21,
                    nullable: false,
                    encoding: w0.encoding,
                    codec: w0.codec,
                    has_nulls: w0.has_nulls,
                    data_bytes: w0.data_bytes,
                },
                ColumnMeta {
                    name: "i".into(),
                    col_type: ColType::I32,
                    pg_oid: 23,
                    nullable: false,
                    encoding: w1.encoding,
                    codec: w1.codec,
                    has_nulls: w1.has_nulls,
                    data_bytes: w1.data_bytes,
                },
                ColumnMeta {
                    name: "c".into(),
                    col_type: ColType::Utf8,
                    pg_oid: 1042,
                    nullable: true,
                    encoding: w2.encoding,
                    codec: w2.codec,
                    has_nulls: w2.has_nulls,
                    data_bytes: w2.data_bytes,
                },
                ColumnMeta {
                    name: "b".into(),
                    col_type: ColType::Bool,
                    pg_oid: 16,
                    nullable: false,
                    encoding: w3.encoding,
                    codec: w3.codec,
                    has_nulls: w3.has_nulls,
                    data_bytes: w3.data_bytes,
                },
            ],
            Some(&pk),
        )
        .unwrap();

        let part = Arc::new(PartReader::open(&dir).unwrap());
        let desc = V2TableDesc {
            table_id: 9,
            name: "t5_gap".into(),
            schema: part.meta().arrow_schema(),
            sort_keys: vec![0, 1],
            row_count: n as u64,
            parts: vec![part],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };

        for workers in [1, 4] {
            // T5-GAP-01: REGEXP_REPLACE on bpchar (OID 1042) trims trailing spaces before matching
            let r_end = try_execute_native(
                "SELECT regexp_replace(c, 'a$', 'X') AS r, count(*) AS cnt FROM t5_gap GROUP BY 1 ORDER BY r NULLS LAST",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            let got_end: Vec<(Option<&str>, i64)> = r_end
                .iter()
                .map(|r| (r["r"].as_str(), r["cnt"].as_i64().unwrap()))
                .collect();
            assert_eq!(
                got_end,
                vec![
                    (Some(""), 1),
                    (Some("X"), 1),
                    (Some("ab"), 1),
                    (Some("é"), 1),
                    (None, 1),
                ]
            );

            let r_start = try_execute_native(
                "SELECT regexp_replace(c, '^a', 'X') AS r, count(*) AS cnt FROM t5_gap GROUP BY 1 ORDER BY r NULLS LAST",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            let got_start: Vec<Option<&str>> = r_start.iter().map(|r| r["r"].as_str()).collect();
            assert_eq!(
                got_start,
                vec![Some(""), Some("X"), Some("Xb"), Some("é"), None]
            );

            let r_spaces = try_execute_native(
                "SELECT regexp_replace(c, '   ', 'Z') AS r, count(*) AS cnt FROM t5_gap GROUP BY 1 ORDER BY r NULLS LAST",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            let got_spaces: Vec<Option<&str>> = r_spaces.iter().map(|r| r["r"].as_str()).collect();
            assert_eq!(
                got_spaces,
                vec![Some(""), Some("a"), Some("ab"), Some("é"), None]
            );

            // T5-GAP-02: cross-width i64 comparisons on I16/I32 (including sorted PK index pruning) & string bools
            assert_eq!(
                try_execute_native(
                    "SELECT count(*) AS cnt FROM t5_gap WHERE s = 40000",
                    &desc,
                    workers,
                    SqlDialect::Postgres,
                )
                .unwrap()
                .unwrap()[0]["cnt"],
                0
            );
            assert_eq!(
                try_execute_native(
                    "SELECT count(*) AS cnt FROM t5_gap WHERE s = 40000 AND i = 42",
                    &desc,
                    workers,
                    SqlDialect::Postgres,
                )
                .unwrap()
                .unwrap()[0]["cnt"],
                0
            );
            assert_eq!(
                try_execute_native(
                    "SELECT count(*) AS cnt FROM t5_gap WHERE s < 40000",
                    &desc,
                    workers,
                    SqlDialect::Postgres,
                )
                .unwrap()
                .unwrap()[0]["cnt"],
                5
            );
            assert_eq!(
                try_execute_native(
                    "SELECT count(*) AS cnt FROM t5_gap WHERE s > -40000",
                    &desc,
                    workers,
                    SqlDialect::Postgres,
                )
                .unwrap()
                .unwrap()[0]["cnt"],
                5
            );
            assert_eq!(
                try_execute_native(
                    "SELECT count(*) AS cnt FROM t5_gap WHERE i = 3000000000",
                    &desc,
                    workers,
                    SqlDialect::Postgres,
                )
                .unwrap()
                .unwrap()[0]["cnt"],
                0
            );
            assert_eq!(
                try_execute_native(
                    "SELECT count(*) AS cnt FROM t5_gap WHERE b = 't'",
                    &desc,
                    workers,
                    SqlDialect::Postgres,
                )
                .unwrap()
                .unwrap()[0]["cnt"],
                3
            );
            assert_eq!(
                try_execute_native(
                    "SELECT count(*) AS cnt FROM t5_gap WHERE b = 'false'::boolean",
                    &desc,
                    workers,
                    SqlDialect::Postgres,
                )
                .unwrap()
                .unwrap()[0]["cnt"],
                2
            );
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn iss011_explicit_nulls_json_and_result_cap() {
        use arrow::array::{Float64Array, Int64Array, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("f", DataType::Float64, true),
            Field::new("c", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![None, Some(7), None])),
                Arc::new(Float64Array::from(vec![
                    None,
                    Some(f64::NAN),
                    Some(f64::NEG_INFINITY),
                ])),
                Arc::new(StringArray::from(vec![None, Some("ab  "), Some("   ")])),
            ],
        )
        .unwrap();
        let rows = serialize_batch_to_json(&batch).unwrap();
        assert_eq!(rows.len(), 3);
        let obj0 = rows[0].as_object().unwrap();
        assert!(obj0.contains_key("a") && obj0["a"].is_null());
        assert!(obj0.contains_key("f") && obj0["f"].is_null());
        assert!(obj0.contains_key("c") && obj0["c"].is_null());
        assert_eq!(rows[1]["a"], 7);
        assert_eq!(rows[1]["f"], "NaN");
        assert_eq!(rows[1]["c"], "ab  ");
        assert!(rows[2]["a"].is_null());
        assert_eq!(rows[2]["f"], "-Infinity");
        assert_eq!(rows[2]["c"], "   ");

        let dir = std::env::temp_dir().join(format!("pg_lamina_iss011_cap_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let n = MAX_RESULT_ROWS + 1;
        let ids: Vec<i64> = (1..=n as i64).collect();
        let w0 = write_i64_column(&dir, 0, &ids, None, CompressionCodec::Zstd).unwrap();
        finalize_part_dir(
            &dir,
            n as u64,
            vec![],
            vec![ColumnMeta {
                name: "id".into(),
                col_type: ColType::I64,
                pg_oid: 20,
                nullable: false,
                encoding: w0.encoding,
                codec: w0.codec,
                has_nulls: w0.has_nulls,
                data_bytes: w0.data_bytes,
            }],
            None,
        )
        .unwrap();
        let part = Arc::new(PartReader::open(&dir).unwrap());
        let desc = V2TableDesc {
            table_id: 901,
            name: "cap_t".into(),
            schema: part.meta().arrow_schema(),
            sort_keys: vec![],
            row_count: n as u64,
            parts: vec![part],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };

        assert!(
            try_execute_native("SELECT id FROM cap_t", &desc, 2, SqlDialect::Postgres)
                .unwrap_err()
                .contains("10000")
        );
        assert!(try_execute_native(
            "SELECT id FROM cap_t LIMIT 10001",
            &desc,
            2,
            SqlDialect::Postgres
        )
        .unwrap_err()
        .contains("10000"));
        assert!(try_execute_native(
            "SELECT id FROM cap_t LIMIT 1000000000",
            &desc,
            2,
            SqlDialect::Postgres
        )
        .unwrap_err()
        .contains("10000"));
        assert!(try_execute_native(
            "SELECT id FROM cap_t ORDER BY id LIMIT 1000000000",
            &desc,
            2,
            SqlDialect::Postgres,
        )
        .unwrap_err()
        .contains("10000"));

        let exact_limit = try_execute_native(
            "SELECT id FROM cap_t LIMIT 10000",
            &desc,
            2,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(exact_limit.len(), 10_000);

        let offset_nolim = try_execute_native(
            "SELECT id FROM cap_t OFFSET 1",
            &desc,
            2,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(offset_nolim.len(), 10_000);

        let ordered_offset_nolim = try_execute_native(
            "SELECT id FROM cap_t ORDER BY id OFFSET 1",
            &desc,
            2,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(ordered_offset_nolim.len(), 10_000);
        assert_eq!(ordered_offset_nolim[0]["id"], 2);
        assert_eq!(ordered_offset_nolim[9_999]["id"], 10_001);

        let filtered_big_lim = try_execute_native(
            "SELECT id FROM cap_t WHERE id <= 5000 LIMIT 10001",
            &desc,
            2,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(filtered_big_lim.len(), 5_000);

        assert!(try_execute_native(
            "SELECT id, count(*) AS c FROM cap_t GROUP BY id",
            &desc,
            2,
            SqlDialect::Postgres,
        )
        .unwrap_err()
        .contains("10000"));
        assert!(try_execute_native(
            "SELECT id, count(*) AS c FROM cap_t GROUP BY id ORDER BY c DESC LIMIT 1000000000",
            &desc,
            2,
            SqlDialect::Postgres,
        )
        .unwrap_err()
        .contains("10000"));
        let gb_lim = try_execute_native(
            "SELECT id, count(*) AS c FROM cap_t GROUP BY id LIMIT 10000",
            &desc,
            2,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(gb_lim.len(), 10_000);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn serialize_batch_to_json_float32_non_finite() {
        use arrow::array::{Float32Array, Int64Array};
        use arrow::datatypes::{DataType, Field, Schema};

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("f4", DataType::Float32, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6, 7, 8])),
                Arc::new(Float32Array::from(vec![
                    Some(0.0_f32),
                    Some(-0.0_f32),
                    Some(-f32::NAN),
                    Some(f32::NAN),
                    None,
                    Some(1.5_f32),
                    Some(f32::NEG_INFINITY),
                    Some(f32::INFINITY),
                ])),
            ],
        )
        .unwrap();
        let rows = serialize_batch_to_json(&batch).unwrap();
        assert_eq!(rows.len(), 8);
        assert_eq!(rows[0]["f4"].as_f64(), Some(0.0));
        assert!(rows[1]["f4"].is_number() && rows[1]["f4"].as_f64() == Some(0.0));
        assert_eq!(rows[2]["f4"], "NaN");
        assert_eq!(rows[3]["f4"], "NaN");
        assert!(rows[4].as_object().unwrap().contains_key("f4") && rows[4]["f4"].is_null());
        assert_eq!(rows[5]["f4"].as_f64(), Some(1.5));
        assert_eq!(rows[6]["f4"], "-Infinity");
        assert_eq!(rows[7]["f4"], "Infinity");
    }

    #[test]
    fn iss007_count_desc_limit_overflow_non_winning_group() {
        use crate::format_v2::writer::write_utf8_column_typed;

        let dir =
            std::env::temp_dir().join(format!("pg_lamina_iss007_topk_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // Group 1 has count=4 (winner); Group 2 has count=2 and SUM overflows i64.
        let k1 = vec![1i64, 1, 1, 1, 2, 2];
        let k2 = vec![10i64, 10, 10, 10, 20, 20];
        let ks = vec!["win", "win", "win", "win", "lose", "lose"];
        let vals = vec![1i64, 1, 1, 1, i64::MAX, 1];
        let n = k1.len();

        let w0 = write_i64_column(&dir, 0, &k1, None, CompressionCodec::Zstd).unwrap();
        let w1 = write_i64_column(&dir, 1, &k2, None, CompressionCodec::Zstd).unwrap();
        let w2 =
            write_utf8_column_typed(&dir, 2, n, |r| Some(ks[r]), CompressionCodec::Zstd, false)
                .unwrap();
        let w3 = write_i64_column(&dir, 3, &vals, None, CompressionCodec::Zstd).unwrap();

        finalize_part_dir(
            &dir,
            n as u64,
            vec![],
            vec![
                ColumnMeta {
                    name: "k1".into(),
                    col_type: ColType::I64,
                    pg_oid: 20,
                    nullable: false,
                    encoding: w0.encoding,
                    codec: w0.codec,
                    has_nulls: w0.has_nulls,
                    data_bytes: w0.data_bytes,
                },
                ColumnMeta {
                    name: "k2".into(),
                    col_type: ColType::I64,
                    pg_oid: 20,
                    nullable: false,
                    encoding: w1.encoding,
                    codec: w1.codec,
                    has_nulls: w1.has_nulls,
                    data_bytes: w1.data_bytes,
                },
                ColumnMeta {
                    name: "ks".into(),
                    col_type: ColType::Utf8,
                    pg_oid: 25,
                    nullable: false,
                    encoding: w2.encoding,
                    codec: w2.codec,
                    has_nulls: w2.has_nulls,
                    data_bytes: w2.data_bytes,
                },
                ColumnMeta {
                    name: "v".into(),
                    col_type: ColType::I64,
                    pg_oid: 20,
                    nullable: false,
                    encoding: w3.encoding,
                    codec: w3.codec,
                    has_nulls: w3.has_nulls,
                    data_bytes: w3.data_bytes,
                },
            ],
            None,
        )
        .unwrap();

        let part = Arc::new(PartReader::open(&dir).unwrap());
        let desc = V2TableDesc {
            table_id: 902,
            name: "topk_ovf".into(),
            schema: part.meta().arrow_schema(),
            sort_keys: vec![],
            row_count: n as u64,
            parts: vec![part],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };

        for workers in [1, 4] {
            for sql in [
                "SELECT k1, sum(v) AS s, count(*) AS c FROM topk_ovf GROUP BY k1 ORDER BY c DESC LIMIT 1",
                "SELECT k1, k2, sum(v) AS s, count(*) AS c FROM topk_ovf GROUP BY k1, k2 ORDER BY c DESC LIMIT 1",
                "SELECT ks, sum(v) AS s, count(*) AS c FROM topk_ovf GROUP BY ks ORDER BY c DESC LIMIT 1",
            ] {
                let err = try_execute_native(sql, &desc, workers, SqlDialect::Postgres).unwrap_err();
                let err_l = err.to_ascii_lowercase();
                assert!(
                    err_l.contains("overflow") || err_l.contains("out of range"),
                    "workers={workers}, sql={sql}, err={err}"
                );
            }
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn iss006_three_valued_logic_null_predicates() {
        let dir = std::env::temp_dir().join(format!("pg_lamina_iss006_3vl_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let a_vals = vec![1i64, 2, 6, 0];
        let a_valid = vec![true, true, true, false];
        let w0 =
            write_i64_column(&dir, 0, &a_vals, Some(&a_valid), CompressionCodec::Zstd).unwrap();
        finalize_part_dir(
            &dir,
            4,
            vec![],
            vec![ColumnMeta {
                name: "a".into(),
                col_type: ColType::I64,
                pg_oid: 20,
                nullable: true,
                encoding: w0.encoding,
                codec: w0.codec,
                has_nulls: w0.has_nulls,
                data_bytes: w0.data_bytes,
            }],
            None,
        )
        .unwrap();

        let part = Arc::new(PartReader::open(&dir).unwrap());
        let desc = V2TableDesc {
            table_id: 903,
            name: "t3vl".into(),
            schema: part.meta().arrow_schema(),
            sort_keys: vec![],
            row_count: 4,
            parts: vec![part],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };

        for (sql, expected) in [
            ("SELECT count(*) AS c FROM t3vl WHERE a = NULL", 0i64),
            ("SELECT count(*) AS c FROM t3vl WHERE NOT (a = NULL)", 0i64),
            ("SELECT count(*) AS c FROM t3vl WHERE a <> NULL", 0i64),
            ("SELECT count(*) AS c FROM t3vl WHERE a < NULL", 0i64),
            ("SELECT count(*) AS c FROM t3vl WHERE a IN (1, NULL)", 1i64),
            (
                "SELECT count(*) AS c FROM t3vl WHERE NOT (a IN (1, NULL))",
                0i64,
            ),
            (
                "SELECT count(*) AS c FROM t3vl WHERE a NOT IN (1, NULL)",
                0i64,
            ),
            (
                "SELECT count(*) AS c FROM t3vl WHERE a NOT IN (99, NULL)",
                0i64,
            ),
            (
                "SELECT count(*) AS c FROM t3vl WHERE NOT (a NOT IN (1, NULL))",
                1i64,
            ),
            (
                "SELECT count(*) AS c FROM t3vl WHERE a BETWEEN NULL AND 5",
                0i64,
            ),
            (
                "SELECT count(*) AS c FROM t3vl WHERE a NOT BETWEEN NULL AND 5",
                1i64,
            ),
            (
                "SELECT count(*) AS c FROM t3vl WHERE a BETWEEN 1 AND NULL",
                0i64,
            ),
            (
                "SELECT count(*) AS c FROM t3vl WHERE a NOT BETWEEN 1 AND NULL",
                0i64,
            ),
        ] {
            let res = try_execute_native(sql, &desc, 2, SqlDialect::Postgres)
                .unwrap()
                .unwrap();
            assert_eq!(res, vec![serde_json::json!({"c": expected})], "sql={sql}");
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn iss018_bpchar_end_to_end_semantics() {
        use crate::format_v2::writer::write_utf8_column_typed;

        let dir =
            std::env::temp_dir().join(format!("pg_lamina_iss018_bpchar_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let n = GRANULE_ROWS + 4;
        let mut codes: Vec<Option<String>> = vec![Some("b   ".to_string()); GRANULE_ROWS];
        codes[0] = Some("a   ".to_string());
        codes[1] = Some("    ".to_string());
        codes[2] = None;
        // Second granule has shorter unpadded representation "a " and "c   "
        codes.push(Some("a ".to_string()));
        codes.push(Some("c   ".to_string()));
        codes.push(Some("b   ".to_string()));
        codes.push(Some("    ".to_string()));

        let vals: Vec<i64> = (0..n).map(|i| if i == 0 { 10 } else { 1 }).collect();

        let w0 = write_utf8_column_typed(
            &dir,
            0,
            n,
            |r| codes[r].as_deref(),
            CompressionCodec::Zstd,
            true,
        )
        .unwrap();
        let w1 = write_i64_column(&dir, 1, &vals, None, CompressionCodec::Zstd).unwrap();

        finalize_part_dir(
            &dir,
            n as u64,
            vec![],
            vec![
                ColumnMeta {
                    name: "code".into(),
                    col_type: ColType::Utf8,
                    pg_oid: 1042,
                    nullable: true,
                    encoding: w0.encoding,
                    codec: w0.codec,
                    has_nulls: w0.has_nulls,
                    data_bytes: w0.data_bytes,
                },
                ColumnMeta {
                    name: "v".into(),
                    col_type: ColType::I64,
                    pg_oid: 20,
                    nullable: false,
                    encoding: w1.encoding,
                    codec: w1.codec,
                    has_nulls: w1.has_nulls,
                    data_bytes: w1.data_bytes,
                },
            ],
            None,
        )
        .unwrap();

        let part = Arc::new(PartReader::open(&dir).unwrap());
        let desc = V2TableDesc {
            table_id: 904,
            name: "tbp".into(),
            schema: part.meta().arrow_schema(),
            sort_keys: vec![],
            row_count: n as u64,
            parts: vec![part],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };

        for workers in [1, 4] {
            // Filter = / <> / <> '' / < / BETWEEN / IN trim trailing spaces, while projection keeps stored spaces
            let eq_res = try_execute_native(
                "SELECT code FROM tbp WHERE code = 'a' ORDER BY code",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(eq_res.len(), 2);
            let mut eq_strs: Vec<&str> =
                eq_res.iter().map(|r| r["code"].as_str().unwrap()).collect();
            eq_strs.sort();
            assert_eq!(eq_strs, vec!["a ", "a   "]);

            let eq_extra_spaces = try_execute_native(
                "SELECT count(*) AS c FROM tbp WHERE code = 'a      '",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(eq_extra_spaces[0]["c"], 2);

            // '    ' == '' in bpchar!
            let neq_empty = try_execute_native(
                "SELECT count(*) AS c FROM tbp WHERE code <> ''",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(neq_empty[0]["c"], (n - 3) as i64);

            let eq_empty = try_execute_native(
                "SELECT count(*) AS c FROM tbp WHERE code = ''",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(eq_empty[0]["c"], 2);

            let in_res = try_execute_native(
                "SELECT count(*) AS c FROM tbp WHERE code IN ('a', 'c  ', NULL)",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(in_res[0]["c"], 3);

            // LIKE must NOT trim trailing spaces!
            let like_trimmed = try_execute_native(
                "SELECT count(*) AS c FROM tbp WHERE code LIKE 'a'",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(like_trimmed[0]["c"], 0);

            let like_exact = try_execute_native(
                "SELECT count(*) AS c FROM tbp WHERE code LIKE 'a   '",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(like_exact[0]["c"], 1);

            // bpchar vs text TypedString/Cast with trailing spaces must not lower to fast-path,
            // whereas varchar / text without trailing spaces execute accurately.
            let pg_oids = desc.pg_oids_from_parts();
            for bad_sql in [
                "SELECT count(*) AS c FROM tbp WHERE code = text 'a '",
                "SELECT count(*) AS c FROM tbp WHERE code != text 'a '",
                "SELECT count(*) AS c FROM tbp WHERE NOT (code = text 'a ')",
                "SELECT count(*) AS c FROM tbp WHERE code = 'a '::text",
                "SELECT count(*) AS c FROM tbp WHERE code = ('a '::text)",
                "SELECT count(*) AS c FROM tbp WHERE code = text ' '",
                "SELECT count(*) AS c FROM tbp WHERE code IN (text 'a ')",
                "SELECT count(*) AS c FROM tbp WHERE code BETWEEN text 'a ' AND text 'c'",
            ] {
                let q = parse_query(bad_sql, SqlDialect::Postgres).unwrap();
                assert!(
                    plan::try_lower_query_with_oids(&q, &desc.name, &desc.schema, &pg_oids)
                        .is_none(),
                    "expected fast-path None for bpchar vs trailing-space text: {bad_sql}"
                );
            }
            let eq_varchar = try_execute_native(
                "SELECT count(*) AS c FROM tbp WHERE code = varchar 'a '",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(eq_varchar[0]["c"], 2);
            let eq_varchar4 = try_execute_native(
                "SELECT count(*) AS c FROM tbp WHERE code = 'a '::varchar(4)",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(eq_varchar4[0]["c"], 2);
            let eq_text_empty = try_execute_native(
                "SELECT count(*) AS c FROM tbp WHERE code = text ''",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(eq_text_empty[0]["c"], 2);

            // Ungrouped aggregates: MIN/MAX/COUNT(DISTINCT)/AVG(length)/AVG(octet_length)
            let agg = try_execute_native(
                "SELECT min(code) AS mn, max(code) AS mx, count(distinct code) AS d, avg(length(code)) AS alen, avg(octet_length(code)) AS aoc FROM tbp",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(agg[0]["mn"], "    ");
            assert_eq!(agg[0]["mx"], "c   ");
            assert_eq!(agg[0]["d"], 4); // '', 'a', 'b', 'c'
                                        // length() trims bpchar spaces: 2*'    '(0) + 'a   '(1) + 'a '(1) + 'c   '(1) + (n-6)*'b   '(1) = n - 3 over (n - 1) non-null rows
            let expected_alen = (n - 3) as f64 / (n - 1) as f64;
            let expected_aoc = ((n - 2) * 4 + 2) as f64 / (n - 1) as f64;
            assert!((agg[0]["alen"].as_f64().unwrap() - expected_alen).abs() < 1e-9);
            assert!((agg[0]["aoc"].as_f64().unwrap() - expected_aoc).abs() < 1e-9);

            // GROUP BY merges 'a   ' and 'a ' into one group, keeping '    ' separate
            let gb = try_execute_native(
                "SELECT code, sum(v) AS sv, count(*) AS c FROM tbp GROUP BY code ORDER BY code NULLS LAST",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(gb.len(), 5); // '', 'a', 'b', 'c', NULL
            assert_eq!(gb[0]["code"].as_str().unwrap().trim_end_matches(' '), "");
            assert_eq!(gb[0]["c"], 2);
            assert_eq!(gb[1]["code"].as_str().unwrap().trim_end_matches(' '), "a");
            assert_eq!(gb[1]["sv"], 11);
            assert_eq!(gb[1]["c"], 2);
            assert_eq!(gb[3]["code"], "c   ");
            assert_eq!(gb[3]["c"], 1);
            assert!(gb[4]["code"].is_null());
            assert_eq!(gb[4]["c"], 1);

            // ORDER BY Top-K places '    ' first
            let ord = try_execute_native(
                "SELECT code FROM tbp WHERE code IS NOT NULL ORDER BY code ASC LIMIT 4",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(ord[0]["code"], "    ");
            assert_eq!(ord[1]["code"], "    ");
            assert_eq!(ord[2]["code"].as_str().unwrap().trim_end_matches(' '), "a");
            assert_eq!(ord[3]["code"].as_str().unwrap().trim_end_matches(' '), "a");

            // CaseWhenZero with bpchar then_col must not lower to fast-path
            for bad_case_sql in [
                "SELECT CASE WHEN v = 0 THEN code ELSE 'a ' END AS k, count(*) AS c FROM tbp GROUP BY k",
                "SELECT CASE WHEN v = 0 THEN code ELSE 'a   ' END AS k, count(*) AS c FROM tbp GROUP BY k",
                "SELECT CASE WHEN v = 0 THEN code ELSE 'a' END AS k, count(*) AS c FROM tbp GROUP BY k",
                "SELECT CASE WHEN v = 0 THEN code ELSE varchar 'a ' END AS k, count(*) AS c FROM tbp GROUP BY k",
                "SELECT CASE WHEN v = 0 THEN code ELSE text 'a ' END AS k, count(*) AS c FROM tbp GROUP BY k",
            ] {
                let q = parse_query(bad_case_sql, SqlDialect::Postgres).unwrap();
                assert!(
                    plan::try_lower_query_with_oids(&q, &desc.name, &desc.schema, &pg_oids)
                        .is_none(),
                    "expected fast-path None for CaseWhenZero with bpchar then_col: {bad_case_sql}"
                );
            }
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn t5_r3_gap01_bpchar_0x1f_granule_pruning_and_topk() {
        use crate::format_v2::writer::write_utf8_column_typed;

        let dir =
            std::env::temp_dir().join(format!("pg_lamina_t5_r3_gap01_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let n = 17_000usize;
        let s_base = "aaaaaaaaaaaaaaa     ";
        let s_10 = "aaaaaaaaaaaaaaa\x10    ";
        let s_1f = "aaaaaaaaaaaaaaa\x1fa   ";
        let mut ids = Vec::with_capacity(n);
        let mut codes: Vec<String> = Vec::with_capacity(n);
        for g in 1..=n {
            ids.push(g as i64);
            if g <= GRANULE_ROWS {
                codes.push(s_10.to_string());
            } else if g == 16_000 {
                codes.push(s_1f.to_string());
            } else {
                codes.push(s_base.to_string());
            }
        }

        let w0 = write_i64_column(&dir, 0, &ids, None, CompressionCodec::Zstd).unwrap();
        let w1 = write_utf8_column_typed(
            &dir,
            1,
            n,
            |r| Some(codes[r].as_str()),
            CompressionCodec::Zstd,
            true,
        )
        .unwrap();

        finalize_part_dir(
            &dir,
            n as u64,
            vec![],
            vec![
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
                    name: "c".into(),
                    col_type: ColType::Utf8,
                    pg_oid: 1042,
                    nullable: false,
                    encoding: w1.encoding,
                    codec: w1.codec,
                    has_nulls: w1.has_nulls,
                    data_bytes: w1.data_bytes,
                },
            ],
            None,
        )
        .unwrap();

        let part = Arc::new(PartReader::open(&dir).unwrap());
        let desc = V2TableDesc {
            table_id: 905,
            name: "t_1f".into(),
            schema: part.meta().arrow_schema(),
            sort_keys: vec![],
            row_count: n as u64,
            parts: vec![part],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };

        for workers in [1, 4] {
            let eq = try_execute_native(
                "SELECT count(*) AS cnt FROM t_1f WHERE c = 'aaaaaaaaaaaaaaa\x1fa'",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(eq[0]["cnt"], 1);

            let gt_base = try_execute_native(
                "SELECT count(*) AS cnt FROM t_1f WHERE c > 'aaaaaaaaaaaaaaa'",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(gt_base[0]["cnt"], (GRANULE_ROWS + 1) as i64);

            let gt_10 = try_execute_native(
                "SELECT count(*) AS cnt FROM t_1f WHERE c > 'aaaaaaaaaaaaaaa\x10'",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(gt_10[0]["cnt"], 1);

            let ge_10 = try_execute_native(
                "SELECT count(*) AS cnt FROM t_1f WHERE c >= 'aaaaaaaaaaaaaaa\x10'",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(ge_10[0]["cnt"], (GRANULE_ROWS + 1) as i64);

            let ge_1f = try_execute_native(
                "SELECT count(*) AS cnt FROM t_1f WHERE c >= 'aaaaaaaaaaaaaaa\x1fa'",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(ge_1f[0]["cnt"], 1);

            let neq_base = try_execute_native(
                "SELECT count(*) AS cnt FROM t_1f WHERE c != 'aaaaaaaaaaaaaaa'",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(neq_base[0]["cnt"], (GRANULE_ROWS + 1) as i64);

            let topk = try_execute_native(
                "SELECT id FROM t_1f ORDER BY c DESC LIMIT 1",
                &desc,
                workers,
                SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(topk[0]["id"], 16_000);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn t5_r3_gap02_varchar_vs_char_and_text_parity() {
        use crate::format_v2::writer::write_utf8_column_typed;

        let dir =
            std::env::temp_dir().join(format!("pg_lamina_t5_r3_gap02_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let ids = [1i64, 2];
        let vcs = ["ab", "ab "];
        let txts = ["ab", "ab "];
        let w0 = write_i64_column(&dir, 0, &ids, None, CompressionCodec::Zstd).unwrap();
        let w1 =
            write_utf8_column_typed(&dir, 1, 2, |r| Some(vcs[r]), CompressionCodec::Zstd, false)
                .unwrap();
        let w2 =
            write_utf8_column_typed(&dir, 2, 2, |r| Some(txts[r]), CompressionCodec::Zstd, false)
                .unwrap();

        finalize_part_dir(
            &dir,
            2,
            vec![],
            vec![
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
                    name: "vc".into(),
                    col_type: ColType::Utf8,
                    pg_oid: 1043,
                    nullable: false,
                    encoding: w1.encoding,
                    codec: w1.codec,
                    has_nulls: w1.has_nulls,
                    data_bytes: w1.data_bytes,
                },
                ColumnMeta {
                    name: "txt".into(),
                    col_type: ColType::Utf8,
                    pg_oid: 25,
                    nullable: false,
                    encoding: w2.encoding,
                    codec: w2.codec,
                    has_nulls: w2.has_nulls,
                    data_bytes: w2.data_bytes,
                },
            ],
            None,
        )
        .unwrap();

        let part = Arc::new(PartReader::open(&dir).unwrap());
        let desc = V2TableDesc {
            table_id: 906,
            name: "t_vc".into(),
            schema: part.meta().arrow_schema(),
            sort_keys: vec![],
            row_count: 2,
            parts: vec![part],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };

        let pg_oids = desc.pg_oids_from_parts();
        for bad_sql in [
            "SELECT id FROM t_vc WHERE vc = 'ab'::char(4) ORDER BY id",
            "SELECT id FROM t_vc WHERE 'ab'::char(4) = vc ORDER BY id",
            "SELECT id FROM t_vc WHERE vc = 'ab'::bpchar ORDER BY id",
            "SELECT id FROM t_vc WHERE vc != 'ab'::char(4) ORDER BY id",
            "SELECT id FROM t_vc WHERE NOT (vc = 'ab'::char(4)) ORDER BY id",
            "SELECT id FROM t_vc WHERE vc > 'ab'::char(4) ORDER BY id",
            "SELECT id FROM t_vc WHERE vc <= 'ab'::char(4) ORDER BY id",
            "SELECT id FROM t_vc WHERE vc IN ('ab'::char(4)) ORDER BY id",
            "SELECT id FROM t_vc WHERE vc BETWEEN 'aa' AND 'ab'::char(4) ORDER BY id",
            "SELECT CASE WHEN id = 0 THEN vc ELSE 'ab'::char(4) END AS k, count(*) AS cnt FROM t_vc GROUP BY k",
        ] {
            let q = parse_query(bad_sql, SqlDialect::Postgres).unwrap();
            assert!(
                plan::try_lower_query_with_oids(&q, &desc.name, &desc.schema, &pg_oids).is_none(),
                "expected fast-path None for guarded varchar vs char(4)/bpchar: {bad_sql}"
            );
        }

        // text (25) vs 'ab'::char(4) matches PG18 (only row 1: 'ab'), and vc LIKE 'ab'::char(4) matches PG18 (row 1).
        let txt_res = try_execute_native(
            "SELECT id FROM t_vc WHERE txt = 'ab'::char(4) ORDER BY id",
            &desc,
            2,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(txt_res, vec![serde_json::json!({"id": 1})]);

        let like_res = try_execute_native(
            "SELECT id FROM t_vc WHERE vc LIKE 'ab'::char(4) ORDER BY id",
            &desc,
            2,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(like_res, vec![serde_json::json!({"id": 1})]);

        let vc_sp_res = try_execute_native(
            "SELECT id FROM t_vc WHERE vc = 'ab '::varchar(4) ORDER BY id",
            &desc,
            2,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(vc_sp_res, vec![serde_json::json!({"id": 2})]);

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `SELECT *` top-K over integer-dictionary columns resolves the winners' values by
    /// point lookups (few rows per granule) or by expanding the granule (many), both exact.
    #[test]
    fn scan_select_int_dict_projection_matches_brute_force() {
        use crate::{
            exec_v2::test_util::{Col, TestTable},
            format_v2::ColEncoding,
        };
        let n = 300_000usize;
        let ts: Vec<i64> = (0..n as i64)
            .map(|i| 1_600_000_000_000_000 + i * 1_000)
            .collect();
        let u: Vec<Option<i64>> = (0..n)
            .map(|i| (i % 11 != 3).then(|| ((i * 48_271) % 70_001) as i64 * 977 - 5_000_000))
            .collect();
        let v: Vec<i32> = (0..n).map(|i| ((i * 31) % 4_001) as i32 - 2_000).collect();
        let t = TestTable::new(
            &["ts", "u", "v"],
            vec![vec![Col::Ts(ts), Col::I64N(u.clone()), Col::I32(v.clone())]],
        );
        assert_eq!(t.encoding(0, 1), ColEncoding::IntDictU32);
        assert_eq!(t.encoding(0, 2), ColEncoding::IntDictU16);
        for (filter, limit, offset) in [
            ("v > 1900", 10usize, 0usize),
            ("v > 1900", 7, 3),
            ("v >= -2000", 100, 5),
            ("u IS NULL", 20, 0),
            ("v = 0", 300, 0),
        ] {
            let keep = |i: usize| match filter {
                "v > 1900" => v[i] > 1900,
                "v >= -2000" => true,
                "u IS NULL" => u[i].is_none(),
                _ => v[i] == 0,
            };
            let want: Vec<usize> = (0..n)
                .rev()
                .filter(|&i| keep(i))
                .skip(offset)
                .take(limit)
                .collect();
            for workers in [1, 4] {
                let sql = format!(
                    "SELECT * FROM t WHERE {filter} ORDER BY ts DESC LIMIT {limit} OFFSET {offset}"
                );
                let got = t.run(&sql, workers);
                assert_eq!(got.len(), want.len(), "{sql}");
                for (r, &i) in got.iter().zip(&want) {
                    assert_eq!(r["u"].as_i64(), u[i], "{sql} row {i}");
                    assert_eq!(r["v"].as_i64(), Some(v[i] as i64), "{sql} row {i}");
                }
            }
        }
    }

    /// `k` (many ties), `s` (unique strings, plain-encoded), `x`; two parts.
    fn topk_table() -> (
        crate::exec_v2::test_util::TestTable,
        Vec<(i64, String, i32)>,
    ) {
        use crate::exec_v2::test_util::{Col, Rng, TestTable};
        let mut rng = Rng(91);
        let mut rows = Vec::new();
        let mut parts = Vec::new();
        for p in 0..2 {
            let (mut ks, mut ss, mut xs) = (vec![], vec![], vec![]);
            for i in 0..60_000usize {
                let k = rng.below(400) as i64 * 1_000 - 7_000;
                let s = format!("r{p}-{i}-{:x}", rng.below(1 << 40));
                let x = rng.below(1_000) as i32;
                rows.push((k, s.clone(), x));
                ks.push(k);
                ss.push(s);
                xs.push(x);
            }
            parts.push(vec![Col::I64(ks), Col::Str(ss), Col::I32(xs)]);
        }
        (TestTable::new(&["k", "s", "x"], parts), rows)
    }

    fn ks_rows(got: &[Value]) -> Vec<(i64, String)> {
        got.iter()
            .map(|r| {
                (
                    r["k"].as_i64().unwrap(),
                    r["s"].as_str().unwrap().to_string(),
                )
            })
            .collect()
    }

    /// Ties on the first order key are broken by the second exactly, while the second
    /// key is decoded only for each granule's best first-key rows.
    #[test]
    fn scan_topk_spec0_cut_with_ties_matches_brute_force() {
        let (t, rows) = topk_table();
        for (desc, limit, offset) in [(false, 10usize, 0usize), (true, 7, 3), (false, 50, 120)] {
            let dir = if desc { " DESC" } else { "" };
            let sql =
                format!("SELECT k, s FROM t ORDER BY k{dir}, s LIMIT {limit} OFFSET {offset}");
            let mut want: Vec<(i64, String)> = rows.iter().map(|r| (r.0, r.1.clone())).collect();
            want.sort_by(|a, b| {
                let o = a.0.cmp(&b.0);
                (if desc { o.reverse() } else { o }).then(a.1.cmp(&b.1))
            });
            let want: Vec<(i64, String)> = want.into_iter().skip(offset).take(limit).collect();
            let before = SPEC0_CUT.with(Cell::get);
            assert_eq!(ks_rows(&t.run(&sql, 1)), want, "{sql}");
            assert!(SPEC0_CUT.with(Cell::get) > before, "{sql}");
            let seeded = SEEDED.with(Cell::get);
            assert_eq!(ks_rows(&t.run(&sql, 4)), want, "{sql}");
            assert!(SEEDED.with(Cell::get) > seeded, "{sql}");
        }
    }

    /// Once a cutoff exists, rows that cannot beat it are dropped before an expensive
    /// `LIKE` runs; the answer is unchanged.
    #[test]
    fn scan_topk_cutoff_before_like_matches_brute_force() {
        let (t, rows) = topk_table();
        assert_eq!(
            t.encoding(0, 1),
            crate::format_v2::ColEncoding::Plain,
            "unique strings stay plain"
        );
        for (pat, desc, limit) in [("7a", false, 5usize), ("-1", true, 12), ("zz", false, 3)] {
            let dir = if desc { " DESC" } else { "" };
            let sql = format!(
                "SELECT k, s FROM t WHERE s LIKE '%{pat}%' AND x > 100 ORDER BY k{dir}, s LIMIT {limit}"
            );
            let mut want: Vec<(i64, String)> = rows
                .iter()
                .filter(|r| r.1.contains(pat) && r.2 > 100)
                .map(|r| (r.0, r.1.clone()))
                .collect();
            want.sort_by(|a, b| {
                let o = a.0.cmp(&b.0);
                (if desc { o.reverse() } else { o }).then(a.1.cmp(&b.1))
            });
            want.truncate(limit);
            let before = CUTOFF_FIRST.with(Cell::get);
            assert_eq!(ks_rows(&t.run(&sql, 1)), want, "{sql}");
            if want.len() == limit {
                assert!(CUTOFF_FIRST.with(Cell::get) > before, "{sql}");
            }
            assert_eq!(ks_rows(&t.run(&sql, 4)), want, "{sql}");
        }
    }

    /// A masked dictionary `LIKE` (cost 2) still waits for the cutoff: once the heap is
    /// full, granules whose first order key cannot beat it skip the `LIKE` entirely.
    #[test]
    fn scan_topk_cutoff_before_masked_like_matches_brute_force() {
        use crate::exec_v2::test_util::{Col, Rng, TestTable};
        let mut rng = Rng(7);
        let mut rows = Vec::new();
        let mut parts = Vec::new();
        for _ in 0..2 {
            let (mut ts, mut us) = (vec![], vec![]);
            for i in 0..80_000usize {
                let t = rng.below(1 << 30) as i64;
                let u = match i % 5 {
                    0 => format!("http://www.google.com/{}", i / 5 % 1000),
                    1 => format!("http://maps.test/{}", i / 5 % 2000),
                    _ => format!("http://site{}.test/", i % 6000),
                };
                rows.push((t, u.clone()));
                ts.push(t);
                us.push(u);
            }
            parts.push(vec![Col::I64(ts), Col::Str(us)]);
        }
        let t = TestTable::new(&["t", "u"], parts);
        assert!(filter::is_dict_encoding(t.encoding(0, 1)));
        // A blocked dictionary with a token index: `%google%` gets an exact mask.
        assert!(t.desc.parts[0].token_index(1).unwrap().is_some());
        for (desc, limit) in [(false, 5usize), (true, 9)] {
            let dir = if desc { " DESC" } else { "" };
            let sql = format!(
                "SELECT t, u FROM t WHERE u LIKE '%google%' ORDER BY t{dir}, u LIMIT {limit}"
            );
            let mut want: Vec<(i64, String)> = rows
                .iter()
                .filter(|r| r.1.contains("google"))
                .cloned()
                .collect();
            want.sort_by(|a, b| {
                let o = a.0.cmp(&b.0);
                (if desc { o.reverse() } else { o }).then(a.1.cmp(&b.1))
            });
            want.truncate(limit);
            for workers in [1, 4] {
                let before = CUTOFF_FIRST.with(Cell::get);
                let got: Vec<(i64, String)> = t
                    .run(&sql, workers)
                    .iter()
                    .map(|r| {
                        (
                            r["t"].as_i64().unwrap(),
                            r["u"].as_str().unwrap().to_string(),
                        )
                    })
                    .collect();
                assert_eq!(got, want, "{sql}");
                if workers == 1 {
                    assert!(CUTOFF_FIRST.with(Cell::get) > before, "{sql}");
                }
            }
        }
    }

    /// Wide projections materialize their columns in parallel, in projection order, with
    /// the same values as the sequential build.
    #[test]
    fn parallel_materialize_winners_matches_sequential() {
        use crate::exec_v2::test_util::{Col, Rng, TestTable};
        let mut rng = Rng(5);
        let n = 50_000usize;
        let mut parts = Vec::new();
        for p in 0..2usize {
            let k: Vec<i64> = (0..n)
                .map(|i| ((i * 7919 + p * 13) % (2 * n)) as i64)
                .collect();
            let mut cols = vec![Col::I64(k)];
            cols.push(Col::I16((0..n).map(|i| (i % 300) as i16 - 150).collect()));
            cols.push(Col::I32((0..n).map(|i| (i % 7) as i32).collect()));
            cols.push(Col::I32(
                (0..n).map(|_| rng.below(1 << 31) as i32).collect(),
            ));
            cols.push(Col::I64(
                (0..n).map(|i| (i % 50) as i64 * 1_000_003).collect(),
            ));
            cols.push(Col::I64(
                (0..n).map(|i| 1_700_000_000 + i as i64 * 3).collect(),
            ));
            cols.push(Col::I64(
                (0..n).map(|_| rng.below(1 << 50) as i64).collect(),
            ));
            cols.push(Col::I32N(
                (0..n).map(|i| (i % 3 != 0).then_some(i as i32)).collect(),
            ));
            cols.push(Col::I64N(
                (0..n)
                    .map(|i| (i % 5 != 1).then_some((i % 40) as i64 - 20))
                    .collect(),
            ));
            cols.push(Col::Ts((0..n).map(|i| 1_000_000 * i as i64).collect()));
            cols.push(Col::Str((0..n).map(|i| format!("cat{}", i % 20)).collect()));
            cols.push(Col::Str(
                (0..n)
                    .map(|i| format!("uniq-{p}-{i}-{}", rng.below(1 << 40)))
                    .collect(),
            ));
            cols.push(Col::StrN(
                (0..n)
                    .map(|i| (i % 4 != 2).then(|| format!("v{}", i % 9)))
                    .collect(),
            ));
            cols.push(Col::Str(
                (0..n)
                    .map(|i| {
                        if i % 2 == 0 {
                            String::new()
                        } else {
                            "x".into()
                        }
                    })
                    .collect(),
            ));
            cols.push(Col::I16((0..n).map(|_| rng.below(30_000) as i16).collect()));
            cols.push(Col::I32((0..n).map(|i| i as i32 * 2).collect()));
            cols.push(Col::StrN(
                (0..n)
                    .map(|i| (i % 7 != 0).then(|| format!("w{}", rng.below(1000) + i as u64 % 3)))
                    .collect(),
            ));
            parts.push(cols);
        }
        let names: Vec<String> = (0..17).map(|i| format!("c{i}")).collect();
        let name_refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let t = TestTable::new(&name_refs, parts);
        let proj = names[1..].join(", ");
        for sql in [
            format!("SELECT c0, {proj} FROM t ORDER BY c0 LIMIT 25"),
            format!("SELECT {proj}, c0 FROM t WHERE c2 = 3 ORDER BY c0 DESC LIMIT 40 OFFSET 3"),
        ] {
            let seq = t.run(&sql, 1);
            let par = t.run(&sql, 6);
            assert!(!seq.is_empty());
            assert_eq!(seq, par, "{sql}");
            // Every projected column is present (NULLs are omitted per row).
            let keys: BTreeSet<&String> = par
                .iter()
                .flat_map(|r| r.as_object().unwrap().keys())
                .collect();
            assert_eq!(keys.len(), 17, "{keys:?}");
        }
        // Direct call: identical rows for every worker count.
        let winners: Vec<TopKCandidate> = (0..30u16)
            .map(|r| TopKCandidate {
                keys: Vec::new(),
                specs: Arc::new(Vec::new()),
                part_idx: (r % 2) as usize,
                granule_idx: (r as usize * 3) % 6,
                row_in_granule: r * 211,
            })
            .collect();
        let projections: Vec<(usize, String)> =
            (0..17).rev().map(|c| (c, format!("o{c}"))).collect();
        let seq =
            materialize_winners(&t.desc.parts, &t.desc.schema, &projections, &winners, 1).unwrap();
        for workers in [2, 5, 32] {
            let par = materialize_winners(
                &t.desc.parts,
                &t.desc.schema,
                &projections,
                &winners,
                workers,
            )
            .unwrap();
            assert_eq!(seq, par, "workers={workers}");
        }
        assert_eq!(seq.len(), winners.len());
    }

    #[test]
    fn exec_stats_invariants_format_and_explain_parity() {
        use crate::exec_v2::test_util::{Col, TestTable};
        use crate::format_v2::GRANULE_ROWS;

        let n = GRANULE_ROWS * 3; // 3 granules per part across 2 parts = 6 granules total
        let t = TestTable::new(
            &["k", "s", "v"],
            vec![
                vec![
                    Col::I64((0..n as i64).collect()),
                    Col::Str((0..n).map(|i| format!("c{:04}", i % 4500)).collect()),
                    Col::I32((0..n as i32).map(|i| i * 2).collect()),
                ],
                vec![
                    Col::I64((n as i64..(n * 2) as i64).collect()),
                    Col::Str((0..n).map(|i| format!("c{:04}", i % 4500)).collect()),
                    Col::I32((0..n as i32).map(|i| i * 3).collect()),
                ],
            ],
        );
        let mut catalog = HashMap::new();
        catalog.insert("t".to_string(), Arc::new(t.desc.clone()));

        // Verify format_explain_lines invariants on constructed ExecStats.
        let sample = ExecStats {
            execution_path: ExecPath::Generic,
            mode: "generic_scan",
            parts_total: 4,
            parts_pruned: 1,
            granules_total: 12,
            granules_scanned: 5,
            granules_pruned: 7,
            rows_scanned: 40_000,
            peak_memory_bytes: 123_456,
            projection_used: None,
        };
        assert_eq!(sample.parts_scanned(), 3);
        let lines = sample.format_explain_lines();
        assert_eq!(
            lines,
            vec![
                "Execution Path: generic",
                "Execution Mode: generic_scan",
                "Parts Total: 4",
                "Parts Scanned: 3",
                "Parts Pruned: 1",
                "Granules Total: 12",
                "Granules Scanned: 5",
                "Granules Pruned: 7",
                "Rows Scanned: 40000",
            ]
        );

        let check_parity = |sql: &str, expected_path: ExecPath| {
            let plan = plan_explain_multi(sql, &catalog, SqlDialect::ClickHouse)
                .unwrap_or_else(|e| panic!("plan_explain_multi `{sql}` failed: {e}"));
            let (rows, exec) =
                try_execute_native_multi_with_stats(sql, &catalog, 2, SqlDialect::ClickHouse, 256)
                    .unwrap_or_else(|e| panic!("exec `{sql}` failed: {e}"))
                    .expect("expected native execution");

            assert_eq!(plan.execution_path, expected_path, "{sql}");
            assert_eq!(exec.execution_path, expected_path, "{sql}");
            assert_eq!(plan.mode, exec.mode, "{sql}");
            assert_eq!(plan.parts_total, exec.parts_total, "{sql}");
            assert_eq!(plan.parts_pruned, exec.parts_pruned, "{sql}");
            assert_eq!(plan.granules_total, exec.granules_total, "{sql}");
            assert_eq!(
                plan.rows_scanned, 0,
                "dry-run explain must not scan rows: {sql}"
            );
            assert_eq!(
                exec.parts_scanned() + exec.parts_pruned,
                exec.parts_total,
                "{sql}"
            );
            assert_eq!(
                exec.granules_scanned + exec.granules_pruned,
                exec.granules_total,
                "{sql}"
            );
            assert_eq!(
                plan.granules_scanned + plan.granules_pruned,
                plan.granules_total,
                "{sql}"
            );
            // For exhaustive plans (no early stop), plan and exec granule counts match.
            (rows, plan, exec)
        };

        // 1. MetadataOnly (A1 .mm): 0 granules scanned.
        let (_, plan, exec) = check_parity(
            "SELECT count(*), min(k), max(k) FROM t",
            ExecPath::MetadataOnly,
        );
        assert_eq!(plan.granules_total, 6);
        assert_eq!(plan.granules_scanned, 0);
        assert_eq!(exec.granules_scanned, 0);
        assert_eq!(exec.granules_pruned, 6);

        // 2. FastPath metadata-only distinct count (A3).
        let (_, plan, exec) =
            check_parity("SELECT count(DISTINCT s) FROM t", ExecPath::MetadataOnly);
        assert_eq!(plan.granules_scanned, 0);
        assert_eq!(exec.granules_scanned, 0);

        // 3. FastPath GroupBy dict header Top-K (0 granules scanned).
        let (_, plan, exec) = check_parity(
            "SELECT s, count(*) AS cnt FROM t GROUP BY s ORDER BY cnt DESC LIMIT 3",
            ExecPath::FastPath,
        );
        assert_eq!(plan.granules_scanned, 0);
        assert_eq!(exec.granules_scanned, 0);

        // 4. FastPath chunk scan with zone-map pruning (prunes part 0).
        let filter_val = n as i64 + 100;
        let sql_pruned = format!("SELECT sum(v) FROM t WHERE k >= {filter_val}");
        let single_plan = plan_explain(&sql_pruned, &t.desc, SqlDialect::ClickHouse).unwrap();
        let (_, plan, exec) = check_parity(&sql_pruned, ExecPath::FastPath);
        assert_eq!(single_plan.parts_pruned, plan.parts_pruned);
        assert_eq!(single_plan.granules_scanned, plan.granules_scanned);
        assert_eq!(plan.parts_total, 2);
        assert_eq!(plan.parts_pruned, 1);
        assert_eq!(plan.granules_scanned, exec.granules_scanned);
        assert!(exec.granules_pruned >= 3);
        assert!(exec.granules_scanned > 0);
        assert!(exec.rows_scanned > 0);

        // 5. FastPath unordered LIMIT early-stop scans fewer than static plan granules.
        let sql_early = "SELECT k, s FROM t LIMIT 5";
        let plan = plan_explain_multi(sql_early, &catalog, SqlDialect::ClickHouse).unwrap();
        let (rows, exec) = try_execute_native_multi_with_stats(
            sql_early,
            &catalog,
            2,
            SqlDialect::ClickHouse,
            256,
        )
        .unwrap()
        .unwrap();
        assert_eq!(rows.len(), 5);
        assert_eq!(plan.execution_path, ExecPath::FastPath);
        assert_eq!(exec.execution_path, ExecPath::FastPath);
        assert_eq!(plan.parts_pruned, 0);
        assert_eq!(plan.granules_scanned, 6);
        assert!(exec.granules_scanned <= 2);
        assert!(exec.granules_scanned < plan.granules_scanned);
        assert!(exec.granules_pruned >= 4);
        assert!(exec.parts_pruned >= plan.parts_pruned);
        assert_eq!(exec.parts_scanned() + exec.parts_pruned, exec.parts_total);
        assert_eq!(
            exec.granules_scanned + exec.granules_pruned,
            exec.granules_total
        );

        // 6. Generic execution + explain parity (window + filter).
        let sql_gen = format!(
            "SELECT k, ROW_NUMBER() OVER (ORDER BY k) AS rn FROM t WHERE k >= {filter_val} LIMIT 5"
        );
        let (rows, plan, exec) = check_parity(&sql_gen, ExecPath::Generic);
        assert_eq!(rows.len(), 5);
        assert_eq!(plan.parts_pruned, 1);
        assert_eq!(plan.granules_scanned, exec.granules_scanned);
        assert_eq!(plan.granules_pruned, exec.granules_pruned);

        // 7. Contradictory cross-conjunct predicate prunes ALL granules.
        let (rows, plan, exec) = check_parity(
            "SELECT k, s FROM t WHERE k > 100 AND k < 50",
            ExecPath::FastPath,
        );
        assert!(rows.is_empty());
        assert_eq!(plan.parts_pruned, 2);
        assert_eq!(exec.parts_pruned, 2);
        assert_eq!(plan.granules_scanned, 0);
        assert_eq!(exec.granules_scanned, 0);
    }

    #[test]
    fn m3_r2_explain_parity_like_dict_fast_count_and_group_by_limit_zero() {
        use crate::exec_v2::test_util::{Col, TestTable};
        use crate::format_v2::GRANULE_ROWS;

        // Multi-part, multi-granule LDK4 dictionary table (>4096 distinct strings) with token index.
        let n = GRANULE_ROWS * 3;
        let make_part = |offset: usize| {
            let ids: Vec<i64> = (0..n).map(|i| (offset + i) as i64).collect();
            let strs: Vec<String> = (0..n)
                .map(|i| {
                    let k = i % 4_500;
                    if k % 50 == 0 {
                        format!("prefix_{k:04}_12345_suffix")
                    } else if k % 17 == 0 {
                        format!("mid_{k:04}_suffix")
                    } else if k % 19 == 0 {
                        format!("prefix_{k:04}_tail")
                    } else {
                        format!("other_{k:04}_body")
                    }
                })
                .collect();
            vec![Col::I64(ids), Col::Str(strs)]
        };

        let t2 = TestTable::new(&["id", "s"], vec![make_part(0), make_part(n)]);
        for p in &t2.desc.parts {
            let d = p.dict(1).unwrap().unwrap();
            assert!(d.is_sorted() && d.has_code_counts() && d.len() >= 4500);
            assert!(p.token_index(1).unwrap().is_some());
        }

        for sql in [
            "SELECT COUNT(*) AS c FROM t WHERE s LIKE 'prefix%'",
            "SELECT COUNT(*) AS c FROM t WHERE s LIKE '%suffix'",
            "SELECT COUNT(*) AS c FROM t WHERE s LIKE '%12345%'",
            "SELECT COUNT(*) AS c FROM t WHERE s NOT LIKE 'prefix%'",
        ] {
            let plan = plan_explain(sql, &t2.desc, SqlDialect::Postgres).unwrap();
            let (rows, exec) =
                try_execute_native_with_stats(sql, &t2.desc, 2, SqlDialect::Postgres, 256)
                    .unwrap()
                    .unwrap();
            assert_eq!(plan.execution_path, ExecPath::FastPath, "{sql}");
            assert_eq!(exec.execution_path, ExecPath::FastPath, "{sql}");
            assert_eq!(plan.mode, "dict_fast_count", "{sql}");
            assert_eq!(exec.mode, "dict_fast_count", "{sql}");
            assert_eq!(plan.parts_pruned, 2, "{sql}");
            assert_eq!(exec.parts_pruned, 2, "{sql}");
            assert_eq!(plan.granules_scanned, 0, "{sql}");
            assert_eq!(exec.granules_scanned, 0, "{sql}");
            assert_eq!(plan.granules_pruned, plan.granules_total, "{sql}");
            assert_eq!(exec.granules_pruned, exec.granules_total, "{sql}");
            assert_eq!(rows.len(), 1, "{sql}");
            assert!(rows[0]["c"].as_u64().unwrap() > 0, "{sql}");
        }

        // Single-part & multi-part GroupBy LIMIT 0 parity across ordered/unordered/offset variants.
        let t1 = TestTable::new(&["id", "s"], vec![make_part(0)]);
        for (tbl, expected_parts, expected_granules) in
            [(&t1, 1usize, 3usize), (&t2, 2usize, 6usize)]
        {
            for sql in [
                "SELECT s, COUNT(*) AS c FROM t GROUP BY s ORDER BY c DESC LIMIT 0",
                "SELECT s, COUNT(*) AS c FROM t GROUP BY s ORDER BY c DESC LIMIT 0 OFFSET 2",
                "SELECT s, COUNT(*) AS c FROM t GROUP BY s ORDER BY s ASC LIMIT 0",
                "SELECT id, COUNT(*) AS c FROM t GROUP BY id LIMIT 0",
            ] {
                let plan = plan_explain(sql, &tbl.desc, SqlDialect::Postgres).unwrap();
                let (rows, exec) =
                    try_execute_native_with_stats(sql, &tbl.desc, 2, SqlDialect::Postgres, 256)
                        .unwrap()
                        .unwrap();
                assert!(rows.is_empty(), "{sql}");
                assert_eq!(plan.execution_path, ExecPath::FastPath, "{sql}");
                assert_eq!(exec.execution_path, ExecPath::FastPath, "{sql}");
                assert_eq!(plan.mode, "group_by", "{sql}");
                assert_eq!(exec.mode, "group_by", "{sql}");
                assert_eq!(plan.parts_total, expected_parts, "{sql}");
                assert_eq!(exec.parts_total, expected_parts, "{sql}");
                assert_eq!(plan.parts_pruned, expected_parts, "{sql}");
                assert_eq!(exec.parts_pruned, expected_parts, "{sql}");
                assert_eq!(plan.granules_total, expected_granules, "{sql}");
                assert_eq!(exec.granules_total, expected_granules, "{sql}");
                assert_eq!(plan.granules_scanned, 0, "{sql}");
                assert_eq!(exec.granules_scanned, 0, "{sql}");
                assert_eq!(plan.granules_pruned, expected_granules, "{sql}");
                assert_eq!(exec.granules_pruned, expected_granules, "{sql}");
            }
        }
    }

    #[test]
    fn m3_r2_topk_f64_nan_and_nulls_matches_generic() {
        use crate::exec_v2::test_util::{Col, TestTable};
        use crate::format_v2::GRANULE_ROWS;

        // 3 granules:
        // - Granule 0 has high finite values (100.0, 99.0, ...), filling a Top-K heap immediately.
        // - Granule 1 has negative/zero values (-0.0, 0.0, -Inf).
        // - Granule 2 has NaN (which ranks BEFORE finite floats in PG DESC), +Inf, and NULLs.
        let n = GRANULE_ROWS * 3;
        let ids: Vec<i64> = (0..n as i64).collect();
        let mut f_non_null = Vec::with_capacity(n);
        let mut f_nullable = Vec::with_capacity(n);
        for i in 0..n {
            let g = i / GRANULE_ROWS;
            let row = i % GRANULE_ROWS;
            let v = if g == 0 {
                Some(100.0 - (row as f64) * 0.001)
            } else if g == 1 {
                match row {
                    0 => Some(-0.0),
                    1 => Some(0.0),
                    2 => Some(f64::NEG_INFINITY),
                    _ => Some(-10.0 - (row as f64) * 0.001),
                }
            } else {
                match row {
                    0 => None,
                    1 => Some(f64::NAN),
                    2 => Some(f64::INFINITY),
                    _ => Some(1.0 + (row as f64) * 0.0001),
                }
            };
            f_nullable.push(v);
            f_non_null.push(v.unwrap_or(1.0));
        }

        let t_nn = TestTable::new(
            &["id", "f"],
            vec![vec![Col::I64(ids.clone()), Col::F64(f_non_null)]],
        );
        let t_null = TestTable::new(
            &["id", "f"],
            vec![vec![Col::I64(ids), Col::F64N(f_nullable)]],
        );

        let cases = [
            (
                "SELECT id, f FROM t ORDER BY f DESC LIMIT 2",
                "SELECT id, f + 0.0 AS f FROM t ORDER BY f DESC LIMIT 2",
            ),
            (
                "SELECT id, f FROM t ORDER BY f DESC NULLS LAST LIMIT 2",
                "SELECT id, f + 0.0 AS f FROM t ORDER BY f DESC NULLS LAST LIMIT 2",
            ),
            (
                "SELECT id, f FROM t ORDER BY f ASC LIMIT 2",
                "SELECT id, f + 0.0 AS f FROM t ORDER BY f ASC LIMIT 2",
            ),
            (
                "SELECT id, f FROM t ORDER BY f ASC NULLS FIRST LIMIT 2",
                "SELECT id, f + 0.0 AS f FROM t ORDER BY f ASC NULLS FIRST LIMIT 2",
            ),
        ];

        for (tbl, label) in [(&t_nn, "non_null"), (&t_null, "nullable")] {
            for (fast_sql, gen_sql) in &cases {
                let (fast_rows, fast_stats) = try_execute_native_with_stats(
                    fast_sql,
                    &tbl.desc,
                    2,
                    SqlDialect::Postgres,
                    256,
                )
                .unwrap()
                .unwrap();
                let (gen_rows, gen_stats) =
                    try_execute_native_with_stats(gen_sql, &tbl.desc, 2, SqlDialect::Postgres, 256)
                        .unwrap()
                        .unwrap();
                assert_eq!(
                    fast_stats.execution_path,
                    ExecPath::FastPath,
                    "{label}: {fast_sql}"
                );
                assert_eq!(
                    gen_stats.execution_path,
                    ExecPath::Generic,
                    "{label}: {gen_sql}"
                );
                assert_eq!(
                    fast_rows, gen_rows,
                    "{label}: fast_path vs generic mismatch for {fast_sql}"
                );
            }
        }
    }

    #[test]
    fn m5_pre_open_pruned_parts_and_granules_propagate_to_exec_stats() {
        use crate::exec_v2::test_util::{Col, TestTable};
        use crate::format_v2::GRANULE_ROWS;

        let n = GRANULE_ROWS * 2;
        let ids: Vec<i64> = (0..n as i64).collect();
        let vals: Vec<i64> = (0..n as i64).map(|i| i % 5).collect();
        let strs: Vec<String> = (0..n).map(|i| format!("k{}", i % 3)).collect();

        let mut t_partial = TestTable::new(
            &["id", "v", "s"],
            vec![vec![
                Col::I64(ids.clone()),
                Col::I64(vals.clone()),
                Col::Str(strs.clone()),
            ]],
        );
        t_partial.desc.pruned_parts = 2;
        t_partial.desc.pruned_granules = 5;
        t_partial.desc.pg_oids = vec![20, 20, 1042];

        for sql in [
            "SELECT count(*) AS c FROM t",
            "SELECT count(*) AS c FROM t WHERE id >= 0",
            "SELECT id, v FROM t WHERE id < 5 ORDER BY id LIMIT 3",
            "SELECT v, count(*) AS c FROM t GROUP BY v",
            "SELECT id, v + 1 AS vp FROM t WHERE id < 4",
        ] {
            let plan = plan_explain(sql, &t_partial.desc, SqlDialect::Postgres).unwrap();
            let (_rows, exec) =
                try_execute_native_with_stats(sql, &t_partial.desc, 2, SqlDialect::Postgres, 256)
                    .unwrap()
                    .unwrap();
            assert_eq!(plan.parts_total, 3, "{sql}");
            assert_eq!(exec.parts_total, 3, "{sql}");
            assert_eq!(plan.granules_total, 7, "{sql}");
            assert_eq!(exec.granules_total, 7, "{sql}");
            assert!(plan.parts_pruned >= 2, "{sql}");
            assert!(exec.parts_pruned >= 2, "{sql}");
            assert!(plan.granules_pruned >= 5, "{sql}");
            assert!(exec.granules_pruned >= 5, "{sql}");
            assert_eq!(plan.parts_scanned() + plan.parts_pruned, plan.parts_total);
            assert_eq!(exec.parts_scanned() + exec.parts_pruned, exec.parts_total);
            assert_eq!(
                plan.granules_scanned + plan.granules_pruned,
                plan.granules_total
            );
            assert_eq!(
                exec.granules_scanned + exec.granules_pruned,
                exec.granules_total
            );
        }

        // All parts pre-open pruned (`parts.is_empty()`), `pg_oids` preserved from metadata.
        let mut empty_desc = t_partial.desc.clone();
        empty_desc.parts.clear();
        empty_desc.row_count = 0;
        empty_desc.pruned_parts = 3;
        empty_desc.pruned_granules = 9;
        empty_desc.pg_oids = vec![20, 20, 1042];
        assert_eq!(empty_desc.pg_oid(2), Some(1042));
        assert!(empty_desc.is_bpchar(2));

        for sql in [
            "SELECT count(*) AS c FROM t",
            "SELECT id, v FROM t WHERE id = 1",
            "SELECT v, count(*) AS c FROM t GROUP BY v",
            "SELECT id, v + 1 AS vp FROM t",
        ] {
            let plan = plan_explain(sql, &empty_desc, SqlDialect::Postgres).unwrap();
            let (_rows, exec) =
                try_execute_native_with_stats(sql, &empty_desc, 2, SqlDialect::Postgres, 256)
                    .unwrap()
                    .unwrap();
            assert_eq!(plan.parts_total, 3, "{sql}");
            assert_eq!(exec.parts_total, 3, "{sql}");
            assert_eq!(plan.parts_pruned, 3, "{sql}");
            assert_eq!(exec.parts_pruned, 3, "{sql}");
            assert_eq!(plan.granules_total, 9, "{sql}");
            assert_eq!(exec.granules_total, 9, "{sql}");
            assert_eq!(plan.granules_scanned, 0, "{sql}");
            assert_eq!(exec.granules_scanned, 0, "{sql}");
            assert_eq!(plan.granules_pruned, 9, "{sql}");
            assert_eq!(exec.granules_pruned, 9, "{sql}");
        }

        // Multi-table JOIN telemetry with pre-open pruned parts.
        let mut cat = CatalogMap::new();
        cat.insert("a".into(), Arc::new(t_partial.desc.clone()));
        cat.insert("b".into(), Arc::new(empty_desc));
        let join_sql = "SELECT a.id FROM a JOIN b ON a.id = b.id";
        let j_plan = plan_explain_multi(join_sql, &cat, SqlDialect::Postgres).unwrap();
        let (j_rows, j_exec) =
            try_execute_native_multi_with_stats(join_sql, &cat, 2, SqlDialect::Postgres, 256)
                .unwrap()
                .unwrap();
        assert!(j_rows.is_empty());
        assert_eq!(j_plan.parts_total, 6);
        assert_eq!(j_exec.parts_total, 6);
        assert_eq!(j_plan.granules_total, 16);
        assert_eq!(j_exec.granules_total, 16);
        assert!(j_exec.parts_pruned >= 5);
        assert!(j_exec.granules_pruned >= 14);
        assert_eq!(
            j_exec.parts_scanned() + j_exec.parts_pruned,
            j_exec.parts_total
        );
        assert_eq!(
            j_exec.granules_scanned + j_exec.granules_pruned,
            j_exec.granules_total
        );
    }

    #[test]
    fn test_clickhouse_fast_path_vs_generic_sum_empty_and_all_null() {
        use test_util::{Col, TestTable};

        fn assert_fp_matches_generic(
            desc: &V2TableDesc,
            sql: &str,
            dialect: SqlDialect,
            expected_path: ExecPath,
        ) -> Vec<Value> {
            let (fp_rows, fp_stats) = try_execute_native_with_stats(sql, desc, 2, dialect, 256)
                .unwrap()
                .unwrap();
            assert_eq!(
                fp_stats.execution_path, expected_path,
                "unexpected path for {sql} ({dialect:?}): {fp_stats:?}"
            );
            let query = parse_query(sql, dialect).unwrap();
            let mut cat = CatalogMap::new();
            cat.insert(desc.name.to_ascii_lowercase(), Arc::new(desc.clone()));
            let (gen_rows, gen_stats) =
                generic::execute_query_multi_with_stats(&query, &cat, dialect, 2, None).unwrap();
            assert_eq!(gen_stats.execution_path, ExecPath::Generic);
            assert_eq!(
                fp_rows, gen_rows,
                "fast_path vs generic mismatch for {sql} ({dialect:?})\nfp={fp_rows:?}\ngen={gen_rows:?}"
            );
            fp_rows
        }

        // 1. All-NULL table (`metadata_only` & row-scan `ungrouped_agg`) + empty table (`0` parts)
        let all_null_tbl = TestTable::new(
            &["id", "i32_n", "i64_n", "f64_n", "txt_n"],
            vec![vec![
                Col::I64(vec![1, 2, 3]),
                Col::I32N(vec![None, None, None]),
                Col::I64N(vec![None, None, None]),
                Col::F64N(vec![None, None, None]),
                Col::StrN(vec![None, None, None]),
            ]],
        );
        let mut empty_desc = all_null_tbl.desc.clone();
        empty_desc.parts.clear();
        empty_desc.row_count = 0;

        for (desc, is_empty) in [(&all_null_tbl.desc, false), (&empty_desc, true)] {
            let meta_sql = "SELECT count(*) AS c, sum(i32_n) AS s32, sum(i64_n) AS s64, sum(i64_n + 1) AS s64p, sum(f64_n) AS sf, avg(f64_n) AS af FROM t";
            let ch_meta = assert_fp_matches_generic(
                desc,
                meta_sql,
                SqlDialect::ClickHouse,
                ExecPath::MetadataOnly,
            );
            assert_eq!(ch_meta[0]["s32"], 0);
            assert_eq!(ch_meta[0]["s64"], 0);
            assert_eq!(ch_meta[0]["s64p"], 0);
            assert_eq!(ch_meta[0]["sf"], 0.0);
            assert!(ch_meta[0]["af"].is_null());

            let pg_meta = assert_fp_matches_generic(
                desc,
                meta_sql,
                SqlDialect::Postgres,
                ExecPath::MetadataOnly,
            );
            assert!(pg_meta[0]["s32"].is_null());
            assert!(pg_meta[0]["s64"].is_null());
            assert!(pg_meta[0]["s64p"].is_null());
            assert!(pg_meta[0]["sf"].is_null());
            assert!(pg_meta[0]["af"].is_null());

            for filter_sql in [
                "WHERE id > 0", // all-NULL scan or empty scan
                "WHERE id < 0", // 0-match filter
            ] {
                let ung_sql = format!(
                    "SELECT count(*) AS c, sum(i64_n) AS s64, sum(i64_n + 2) AS s64p, sum(f64_n) AS sf, \
                     sum(octet_length(txt_n)) AS so, sum(length(txt_n)) AS sc, \
                     avg(octet_length(txt_n)) AS ao, avg(i64_n) AS ai \
                     FROM t {filter_sql}"
                );
                let ch_ung = assert_fp_matches_generic(
                    desc,
                    &ung_sql,
                    SqlDialect::ClickHouse,
                    ExecPath::FastPath,
                );
                assert_eq!(ch_ung[0]["s64"], 0);
                assert_eq!(ch_ung[0]["s64p"], 0);
                assert_eq!(ch_ung[0]["sf"], 0.0);
                assert_eq!(ch_ung[0]["so"], 0);
                assert_eq!(ch_ung[0]["sc"], 0);
                assert!(ch_ung[0]["ao"].is_null());
                assert!(ch_ung[0]["ai"].is_null());

                let pg_ung = assert_fp_matches_generic(
                    desc,
                    &ung_sql,
                    SqlDialect::Postgres,
                    ExecPath::FastPath,
                );
                assert!(pg_ung[0]["s64"].is_null());
                assert!(pg_ung[0]["sf"].is_null());
                assert!(pg_ung[0]["so"].is_null());
                assert!(pg_ung[0]["sc"].is_null());
                assert!(pg_ung[0]["ao"].is_null());
                assert!(pg_ung[0]["ai"].is_null());
            }
            let _ = is_empty;
        }

        // 2. Group-by kernels (`agg_slot_to_key_value`, `format_inline_num_row`, `distinct_num_row`, `run_i32_avg_len_count`, `run_regexp_host_agg`)
        // Non-null `k32`, `k64` plus nullable `k32_n`, `k64_n`, `grp_txt`, and nullable value columns with negative, all-NULL, and positive groups.
        let gb_tbl = TestTable::new(
            &[
                "k32", "k64", "k32_n", "k64_n", "grp_txt", "i32_n", "i64_n", "f64_n", "txt_n",
                "url",
            ],
            vec![vec![
                Col::I32(vec![1, 1, 2, 2, 3, 3]),
                Col::I64(vec![10, 11, 20, 20, 30, 31]),
                Col::I32N(vec![Some(1), Some(1), Some(2), None, Some(3), Some(3)]),
                Col::I64N(vec![Some(10), Some(10), Some(20), None, Some(30), Some(30)]),
                Col::Str(vec![
                    "g_neg".into(),
                    "g_neg".into(),
                    "g_null".into(),
                    "g_null".into(),
                    "g_pos".into(),
                    "g_pos".into(),
                ]),
                Col::I32N(vec![Some(-5), Some(-2), None, None, Some(4), Some(6)]),
                Col::I64N(vec![Some(-5), Some(-2), None, None, Some(4), Some(6)]),
                Col::F64N(vec![
                    Some(-1.5),
                    Some(-0.5),
                    None,
                    None,
                    Some(2.0),
                    Some(3.0),
                ]),
                Col::StrN(vec![
                    Some("ab".into()),
                    Some("cde".into()),
                    None,
                    None,
                    Some("x".into()),
                    Some("yz".into()),
                ]),
                Col::StrN(vec![
                    Some("https://a.example/1".into()),
                    Some("https://a.example/22".into()),
                    None,
                    Some("".into()),
                    Some("https://b.example/3".into()),
                    Some("https://b.example/44".into()),
                ]),
            ]],
        );

        let gb_queries = [
            // run_i64_general (`agg_slot_to_key_value`) + ORDER BY sum(...) ASC
            "SELECT k32, sum(i64_n) AS si, sum(f64_n) AS sf, sum(octet_length(txt_n)) AS so, sum(length(txt_n)) AS sc, avg(f64_n) AS af FROM t GROUP BY k32 ORDER BY si ASC, k32 ASC",
            // run_u128_general (`agg_slot_to_key_value`)
            "SELECT k32, k64, sum(i64_n) AS si, sum(f64_n) AS sf, avg(f64_n) AS af FROM t GROUP BY k32, k64 ORDER BY k32 ASC, k64 ASC",
            // run_arena_general (`agg_slot_to_key_value`)
            "SELECT grp_txt, sum(i64_n) AS si, sum(f64_n) AS sf, sum(octet_length(txt_n)) AS so, sum(length(txt_n)) AS sc, avg(i64_n) AS ai FROM t GROUP BY grp_txt ORDER BY grp_txt ASC",
            // run_u128_inline_num (`format_inline_num_row` with nullable keys)
            "SELECT k32_n, k64_n, sum(i32_n) AS si, avg(i32_n) AS ai FROM t GROUP BY k32_n, k64_n ORDER BY k32_n ASC NULLS LAST, k64_n ASC NULLS LAST",
            // run_u128_inline_num_not_null (`format_inline_num_row` with non-null keys + I64 agg)
            "SELECT k32, k64, sum(i64_n) AS si, avg(i64_n) AS ai FROM t GROUP BY k32, k64 ORDER BY k32 ASC, k64 ASC",
            // run_u128_radix_inline_num (`format_inline_num_row` with non-null keys + I32 agg)
            "SELECT k32, k64, sum(i32_n) AS si, avg(i32_n) AS ai FROM t GROUP BY k32, k64 ORDER BY k32 ASC, k64 ASC",
            // run_i32_distinct_num (`distinct_num_row`)
            "SELECT k32, count(DISTINCT k64) AS dc, sum(i32_n) AS si, avg(i32_n) AS ai FROM t GROUP BY k32 ORDER BY k32 ASC",
            // run_i32_avg_len_count (octet_length)
            "SELECT k32, count(*) AS c, sum(octet_length(txt_n)) AS so, avg(octet_length(txt_n)) AS ao FROM t GROUP BY k32 ORDER BY k32 ASC",
            // run_i32_avg_len_count (length)
            "SELECT k32, count(*) AS c, sum(length(txt_n)) AS sc, avg(length(txt_n)) AS ac FROM t GROUP BY k32 ORDER BY k32 ASC",
            // run_regexp_host_agg (`host_output_row` via fused filter) + fallback `run_arena_general` (unfiltered)
            "SELECT REGEXP_REPLACE(url, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS host, sum(octet_length(url)) AS so, count(*) AS c FROM t WHERE url <> '' GROUP BY host ORDER BY host ASC",
            "SELECT REGEXP_REPLACE(url, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS host, sum(octet_length(url)) AS so, count(*) AS c FROM t GROUP BY host ORDER BY host ASC NULLS LAST",
        ];

        for sql in gb_queries {
            let ch_rows = assert_fp_matches_generic(
                &gb_tbl.desc,
                sql,
                SqlDialect::ClickHouse,
                ExecPath::FastPath,
            );
            let pg_rows = assert_fp_matches_generic(
                &gb_tbl.desc,
                sql,
                SqlDialect::Postgres,
                ExecPath::FastPath,
            );
            // Verify ORDER BY sum(...) ASC places 0 between negative (-7) and positive (10) in ClickHouse,
            // while Postgres places NULL last.
            if sql.contains("ORDER BY si ASC, k32 ASC") {
                assert_eq!(
                    ch_rows
                        .iter()
                        .map(|r| r["k32"].as_i64().unwrap())
                        .collect::<Vec<_>>(),
                    vec![1, 2, 3]
                );
                assert_eq!(ch_rows[1]["si"], 0);
                assert_eq!(ch_rows[1]["sf"], 0.0);
                assert_eq!(ch_rows[1]["so"], 0);
                assert_eq!(ch_rows[1]["sc"], 0);
                assert!(ch_rows[1]["af"].is_null());

                assert_eq!(
                    pg_rows
                        .iter()
                        .map(|r| r["k32"].as_i64().unwrap())
                        .collect::<Vec<_>>(),
                    vec![1, 3, 2]
                );
                assert!(pg_rows[2]["si"].is_null());
                assert!(pg_rows[2]["sf"].is_null());
                assert!(pg_rows[2]["so"].is_null());
                assert!(pg_rows[2]["sc"].is_null());
                assert!(pg_rows[2]["af"].is_null());
            }
            if sql.contains("REGEXP_REPLACE") {
                let ch_hosts: Vec<_> = ch_rows.iter().map(|r| &r["host"]).collect();
                let pg_hosts: Vec<_> = pg_rows.iter().map(|r| &r["host"]).collect();
                assert_eq!(ch_hosts, pg_hosts, "host keys diverged for `{sql}`");
                assert!(
                    !ch_hosts.iter().any(|h| h.as_str() == Some("1")),
                    "backslash in '\\1' was stripped for `{sql}`: {ch_hosts:?}"
                );
            }
        }
    }
}
