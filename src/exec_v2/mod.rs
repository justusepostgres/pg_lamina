//! Native vectorized Rust/SIMD OLAP executor for Format v2 tables.
//!
//! Executes supported single-table analytical queries directly over Format v2
//! `8,192`-row granules without DataFusion, Tokio, or Arrow batch overhead,
//! falling back seamlessly to DataFusion for unsupported SQL.

pub(crate) mod filter;
pub(crate) mod group_by;
mod group_by_fast;
pub(crate) mod plan;
pub(crate) mod pool;

use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet, BinaryHeap},
    sync::{
        atomic::{AtomicUsize, Ordering as AtomOrd},
        Arc, Mutex,
    },
};

use ahash::{AHashSet, RandomState};
use arrow::{
    array::{
        ArrayRef, BooleanArray, Date32Array, Float64Array, Int16Array, Int32Array, Int64Array,
        StringArray, TimestampMicrosecondArray,
    },
    datatypes::{DataType, Field, Schema, TimeUnit},
    record_batch::RecordBatch,
};
use serde_json::Value;

use crate::{
    exec_v2::{
        filter::{
            decode_col, eval_pred_on_granule, pred_cost, prune_granules_native, split_conjuncts,
            Selection,
        },
        plan::{
            try_lower_sql, AggItem, AggKind, NativePlan, NativePlanKind, NativePred, OrderKeySpec,
        },
    },
    format_v2::{
        index::{ColumnZoneMaps, KeyValue},
        raw::{RawBlockCursor, RawGranule},
        reader::PartReader,
        ColType,
    },
    provider_v2::V2TableDesc,
};

const MAX_RESULT_ROWS: usize = 10_000;
const GRANULE_CHUNK: usize = 16;
const DISTINCT_BUCKETS: usize = 256;

/// Entrypoint called by `engine.rs` (or `bgworker.rs`) when a query references a single
/// Format v2 table with no staging deltas. Returns `Ok(Some(rows))` if executed natively,
/// or `Ok(None)` to fall back to DataFusion.
pub(crate) fn try_execute_native(
    sql: &str,
    desc: &V2TableDesc,
    workers: usize,
) -> Result<Option<Vec<Value>>, String> {
    let Some(plan) = try_lower_sql(sql, &desc.name, &desc.schema) else {
        return Ok(None);
    };
    let workers = workers.max(1).min(32);
    let rows = match &plan.kind {
        NativePlanKind::UngroupedAgg { aggs } => {
            exec_ungrouped_agg(desc, plan.filter.as_ref(), aggs, workers)?
        }
        NativePlanKind::GroupBy {
            group_keys,
            aggs,
            outputs,
            having,
            order_by,
            limit,
            offset,
        } => group_by::exec_group_by(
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
        )?,
        NativePlanKind::ScanSelect {
            projections,
            order_by,
            limit,
            offset,
        } => exec_scan_select(
            desc,
            plan.filter.as_ref(),
            projections,
            order_by,
            *limit,
            *offset,
            workers,
        )?,
    };
    Ok(Some(rows))
}

fn serialize_batch_to_json(batch: &RecordBatch) -> Result<Vec<Value>, String> {
    if batch.num_rows() == 0 {
        return Ok(Vec::new());
    }
    let mut writer = arrow_json::ArrayWriter::new(Vec::new());
    writer
        .write_batches(&[batch])
        .map_err(|e| format!("arrow_json write: {e}"))?;
    writer
        .finish()
        .map_err(|e| format!("arrow_json finish: {e}"))?;
    serde_json::from_slice(&writer.into_inner()).map_err(|e| format!("json parse: {e}"))
}

#[inline]
fn hash_u64_bucket(v: i64) -> usize {
    ((v as u64).wrapping_mul(0x9E3779B97F4A7C15) >> 56) as usize
}

/// Build list of `(part_idx, granule_chunk)` work units after PK + zone-map pruning.
fn build_pruned_chunks(
    parts: &[Arc<PartReader>],
    filter: Option<&NativePred>,
) -> Result<Vec<(usize, Vec<usize>)>, String> {
    let mut chunks = Vec::new();
    for (p_idx, part) in parts.iter().enumerate() {
        let granules = prune_granules_native(part, filter)?;
        for ch in granules.chunks(GRANULE_CHUNK) {
            chunks.push((p_idx, ch.to_vec()));
        }
    }
    Ok(chunks)
}

/// Evaluate ordered conjuncts on a single granule.
fn eval_conjuncts_on_granule(
    part: &PartReader,
    cursors: &mut BTreeMap<usize, RawBlockCursor>,
    g: usize,
    rows: usize,
    ordered_preds: &[&NativePred],
) -> Result<Selection, String> {
    let mut sel = Selection::All;
    for p in ordered_preds {
        sel = eval_pred_on_granule(part, cursors, g, rows, p, sel)?;
        if sel.is_empty() {
            return Ok(Selection::None);
        }
    }
    Ok(sel)
}

/// Per-column accumulator state for ungrouped aggregates.
#[inline]
pub(crate) fn utf8_char_len(b: &[u8]) -> usize {
    if b.is_ascii() {
        b.len()
    } else {
        b.iter().filter(|&&c| (c & 0xC0) != 0x80).count()
    }
}

struct ColAggState {
    count: u64,
    sum_i128: i128,
    sum_char_len: i128,
    sum_f64: f64,
    min_i64: Option<i64>,
    max_i64: Option<i64>,
    min_f64: Option<f64>,
    max_f64: Option<f64>,
    min_str: Option<Vec<u8>>,
    max_str: Option<Vec<u8>>,
}

impl ColAggState {
    fn new() -> Self {
        Self {
            count: 0,
            sum_i128: 0,
            sum_char_len: 0,
            sum_f64: 0.0,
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
        self.sum_f64 += other.sum_f64;
        if let Some(v) = other.min_i64 {
            self.min_i64 = Some(self.min_i64.map_or(v, |cur| cur.min(v)));
        }
        if let Some(v) = other.max_i64 {
            self.max_i64 = Some(self.max_i64.map_or(v, |cur| cur.max(v)));
        }
        if let Some(v) = other.min_f64 {
            self.min_f64 = Some(self.min_f64.map_or(v, |cur| cur.min(v)));
        }
        if let Some(v) = other.max_f64 {
            self.max_f64 = Some(self.max_f64.map_or(v, |cur| cur.max(v)));
        }
        if let Some(ref v) = other.min_str {
            if self.min_str.as_ref().map_or(true, |cur| v < cur) {
                self.min_str = Some(v.clone());
            }
        }
        if let Some(ref v) = other.max_str {
            if self.max_str.as_ref().map_or(true, |cur| v > cur) {
                self.max_str = Some(v.clone());
            }
        }
    }
}

enum DistinctState {
    Int(Vec<Vec<i64>>),
    Utf8 {
        has_empty: bool,
        buckets: Vec<group_by::StrScatterBucket>,
    },
}

const DISTINCT_STR_BUCKETS: usize = 64;

impl DistinctState {
    fn new(col_type: ColType) -> Self {
        if col_type == ColType::Utf8 {
            Self::Utf8 {
                has_empty: false,
                buckets: (0..DISTINCT_STR_BUCKETS)
                    .map(|_| group_by::StrScatterBucket::new())
                    .collect(),
            }
        } else {
            Self::Int((0..DISTINCT_BUCKETS).map(|_| Vec::new()).collect())
        }
    }
}

fn exec_ungrouped_agg(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    aggs: &[AggItem],
    workers: usize,
) -> Result<Vec<Value>, String> {
    let col_types: Vec<ColType> = desc
        .schema
        .fields()
        .iter()
        .map(|f| ColType::from_arrow(f.data_type()))
        .collect::<Result<Vec<_>, _>>()?;

    // 0-data-read metadata fast path when unfiltered and only COUNT(*)/COUNT(col)/MIN/MAX/SUM/AVG
    // on fixed-width columns (answers Q00, Q02, Q03, Q06 in < 1 ms from `.mm` zone maps!).
    if filter.is_none()
        && aggs.iter().all(|a| match a.kind {
            AggKind::CountStar => true,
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
                let mut st = ColAggState::new();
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
                                let hi = e.max_f64();
                                st.min_f64 = Some(st.min_f64.map_or(lo, |cur| cur.min(lo)));
                                st.max_f64 = Some(st.max_f64.map_or(hi, |cur| cur.max(hi)));
                                st.sum_f64 += e.sum_f64();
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
        return build_agg_result_json(aggs, &col_types, total_rows, &col_states, &BTreeMap::new());
    }

    // Collect unique columns needed for standard aggs vs COUNT(DISTINCT).
    let mut agg_cols: BTreeSet<usize> = BTreeSet::new();
    let mut distinct_cols: BTreeSet<usize> = BTreeSet::new();
    for a in aggs {
        match a.kind {
            AggKind::CountStar => {}
            AggKind::CountCol(c)
            | AggKind::SumCol { col: c, .. }
            | AggKind::AvgCol { col: c, .. }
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

    let chunks = build_pruned_chunks(&desc.parts, filter)?;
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
                cols: agg_cols_ref.iter().map(|_| ColAggState::new()).collect(),
                distincts: dist_cols_ref
                    .iter()
                    .map(|&c| DistinctState::new(col_types_ref[c]))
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
        .map(|&c| (c, ColAggState::new()))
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
                    let mut all: Vec<i64> = Vec::new();
                    loop {
                        let b = nb_ref.fetch_add(1, AtomOrd::Relaxed);
                        if b >= DISTINCT_BUCKETS {
                            break;
                        }
                        let vecs = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                        let total: usize = vecs.iter().map(|v| v.len()).sum();
                        if total == 0 {
                            continue;
                        }
                        all.clear();
                        all.reserve(total);
                        for v in vecs {
                            all.extend_from_slice(&v);
                        }
                        all.sort_unstable();
                        let mut prev = all[0];
                        let mut uniq = 1u64;
                        for &x in &all[1..] {
                            if x != prev {
                                uniq += 1;
                                prev = x;
                            }
                        }
                        sum += uniq;
                    }
                    sum
                }
            });
            distinct_counts.insert(col_idx, bucket_counts.into_iter().sum());
        }
    }

    build_agg_result_json(
        aggs,
        &col_types,
        total_count_star,
        &merged_cols,
        &distinct_counts,
    )
}

fn accumulate_col(raw: &RawGranule<'_>, sel: &Selection, g_rows: usize, st: &mut ColAggState) {
    match raw {
        RawGranule::F64 { .. } => {
            let mut step = |r: usize| {
                if let Some(v) = raw.get_f64(r) {
                    st.count += 1;
                    st.sum_f64 += v;
                    if !v.is_nan() {
                        st.min_f64 = Some(st.min_f64.map_or(v, |c| c.min(v)));
                        st.max_f64 = Some(st.max_f64.map_or(v, |c| c.max(v)));
                    }
                }
            };
            match sel {
                Selection::All => (0..g_rows).for_each(&mut step),
                Selection::Rows(rs) => rs.iter().for_each(|&r| step(r as usize)),
                Selection::None => {}
            }
        }
        RawGranule::Utf8Plain { .. } | RawGranule::Utf8Dict { .. } => {
            let mut step = |r: usize| {
                if let Some(b) = raw.get_str_bytes(r) {
                    st.count += 1;
                    st.sum_i128 += b.len() as i128;
                    st.sum_char_len += utf8_char_len(b) as i128;
                    if st.min_str.as_deref().map_or(true, |c| b < c) {
                        st.min_str = Some(b.to_vec());
                    }
                    if st.max_str.as_deref().map_or(true, |c| b > c) {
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
        DistinctState::Utf8 { has_empty, buckets } => {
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
                for r in 0..g_rows {
                    let s = offsets[r] as usize;
                    let e = offsets[r + 1] as usize;
                    if s == e {
                        *has_empty = true;
                        continue;
                    }
                    let b = &data[s..e];
                    if b != prev_b {
                        prev_b = b;
                        let h = hs.hash_one(b);
                        buckets[(h >> 58) as usize].push(h, b);
                    }
                }
                return;
            }
            let mut prev_b: &[u8] = b"";
            let mut step = |r: usize| {
                if let Some(b) = raw.get_str_bytes(r) {
                    if b.is_empty() {
                        *has_empty = true;
                    } else if b != prev_b {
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
) -> Result<Vec<Value>, String> {
    let mut fields = Vec::with_capacity(aggs.len());
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(aggs.len());

    for a in aggs {
        match a.kind {
            AggKind::CountStar => {
                fields.push(Field::new(&a.output_name, DataType::Int64, false));
                arrays.push(Arc::new(Int64Array::from(vec![count_star as i64])));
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
                        None
                    } else {
                        Some(st.sum_f64 + (add_const as f64) * (st.count as f64))
                    };
                    arrays.push(Arc::new(Float64Array::from(vec![val])));
                } else {
                    fields.push(Field::new(&a.output_name, DataType::Int64, true));
                    let val = if st.count == 0 {
                        None
                    } else {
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
                    Some((st.sum_f64 + (add_const as f64) * (st.count as f64)) / (st.count as f64))
                } else {
                    let total = st.sum_i128 + (add_const as i128) * (st.count as i128);
                    Some((total as f64) / (st.count as f64))
                };
                arrays.push(Arc::new(Float64Array::from(vec![val])));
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

impl TopKCandidate {
    fn cmp_order(&self, other: &Self) -> Ordering {
        for ((a, b), spec) in self
            .keys
            .iter()
            .zip(other.keys.iter())
            .zip(self.specs.iter())
        {
            let ord = match (a, b) {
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
                    let base = a.cmp_asc_nulls_last(b);
                    if spec.descending {
                        base.reverse()
                    } else {
                        base
                    }
                }
            };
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
        RawGranule::Utf8Plain { .. } | RawGranule::Utf8Dict { .. } => {
            let b = raw.get_str_bytes(row).unwrap();
            // SAFETY: UTF-8 validated at ingest time.
            let s = unsafe { std::str::from_utf8_unchecked(b) };
            KeyValue::Utf8(s.to_string())
        }
    }
}

fn filter_excludes_empty_str(filter: Option<&NativePred>, col: usize) -> bool {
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
            } if *c == col && s.is_empty()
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
                    if c.is_nan() || m.min_f64().is_nan() || m.max_f64().is_nan() {
                        return false;
                    }
                    if spec0.descending {
                        m.max_f64() < *c
                    } else {
                        m.min_f64() > *c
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
            let cb = c.as_bytes();
            if spec0.descending {
                m.max_bytes().is_some_and(|mx| mx < cb)
            } else if exclude_empty_str {
                match m.min_non_empty_bytes() {
                    None => true,
                    Some(mn) => mn > cb,
                }
            } else {
                m.min_bytes() > cb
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
        (RawGranule::Utf8Plain { .. } | RawGranule::Utf8Dict { .. }, KeyValue::Utf8(w)) => {
            let b = raw0.get_str_bytes(row).unwrap();
            let wb = w.as_bytes();
            if spec0.descending {
                b < wb
            } else {
                b > wb
            }
        }
        (RawGranule::F64 { .. }, KeyValue::F64(w)) => {
            let v = raw0.get_f64(row).unwrap();
            let ord = v.total_cmp(w);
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
            let ord = candidate.cmp_asc_nulls_last(current);
            if spec0.descending {
                ord == Ordering::Greater
            } else {
                ord == Ordering::Less
            }
        }
    }
}

fn exec_scan_select(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    projections: &[(usize, String)],
    order_by: &[OrderKeySpec],
    limit: Option<usize>,
    offset: usize,
    workers: usize,
) -> Result<Vec<Value>, String> {
    let cap_k = match limit {
        Some(l) => l.saturating_add(offset),
        None => MAX_RESULT_ROWS + 1,
    };
    if limit == Some(0) {
        return Ok(Vec::new());
    }

    let raw_chunks = build_pruned_chunks(&desc.parts, filter)?;
    let use_zm_topk = limit.is_some() && !order_by.is_empty() && cap_k <= 1024;
    let exclude_empty_order0 = order_by
        .first()
        .is_some_and(|s0| filter_excludes_empty_str(filter, s0.col));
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
                                        buf[..mn.len().min(16)]
                                            .copy_from_slice(&mn[..mn.len().min(16)]);
                                    }
                                    None => {
                                        buf = [0xFFu8; 16];
                                    }
                                }
                            } else {
                                let mn = m.min_bytes();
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

    let thread_winners: Vec<Vec<TopKCandidate>> =
        crate::exec_v2::pool::run_parallel(thread_count, |_| {
            let parts = &desc.parts;
            let chunks_ref = &chunks;
            let next_ref = &next_chunk;
            let specs_ref = specs_arc.clone();
            let err_ref = &first_err;
            let cutoff_ref = &global_cutoff;

            {
                let mut heap: BinaryHeap<TopKCandidate> =
                    BinaryHeap::with_capacity(cap_k.min(1024));
                let mut plain_rows: Vec<TopKCandidate> = Vec::new();
                let mut cur_part_idx: Option<usize> = None;
                let mut cursors: BTreeMap<usize, RawBlockCursor> = BTreeMap::new();
                let mut ordered_preds: Vec<&NativePred> = Vec::new();
                let mut local_cutoff: Option<KeyValue> = None;

                loop {
                    if err_ref.lock().unwrap().is_some() {
                        break;
                    }
                    if specs_ref.is_empty() && plain_rows.len() >= cap_k {
                        break;
                    }
                    let idx = next_ref.fetch_add(1, AtomOrd::Relaxed);
                    if idx >= chunks_ref.len() {
                        break;
                    }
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
                        cur_part_idx = Some(p_idx);
                        ordered_preds.clear();
                        if let Some(f) = filter {
                            split_conjuncts(f, &mut ordered_preds);
                            ordered_preds.sort_by_key(|p| pred_cost(p, part));
                        }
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
                            if specs_ref.is_empty() {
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
                            } else {
                                // Late materialization with zero-allocation pre-filtering on order_by[0]!
                                let spec0 = &specs_ref[0];
                                let raw0 = decode_col(part, &mut cursors, spec0.col, g, g_rows)?;
                                let mut surviving_rows: Vec<u16> = Vec::new();
                                let mut check_row = |r: u16| {
                                    if heap.len() == cap_k {
                                        if let Some(worst) = heap.peek() {
                                            if row_strictly_worse_than_cutoff(
                                                &raw0,
                                                r as usize,
                                                spec0,
                                                &worst.keys[0],
                                            ) {
                                                return;
                                            }
                                        }
                                    }
                                    if let Some(ref cut) = local_cutoff {
                                        if row_strictly_worse_than_cutoff(
                                            &raw0, r as usize, spec0, cut,
                                        ) {
                                            return;
                                        }
                                    }
                                    surviving_rows.push(r);
                                };
                                match &sel {
                                    Selection::All => {
                                        for r in 0..g_rows as u16 {
                                            check_row(r);
                                        }
                                    }
                                    Selection::Rows(rs) => {
                                        for &r in rs {
                                            check_row(r);
                                        }
                                    }
                                    Selection::None => {}
                                }
                                if surviving_rows.is_empty() {
                                    continue;
                                }
                                let mut key_cols_buf: Vec<Vec<KeyValue>> =
                                    Vec::with_capacity(specs_ref.len());
                                let mut vals0 = Vec::with_capacity(surviving_rows.len());
                                for &r in &surviving_rows {
                                    vals0.push(extract_key_value(&raw0, r as usize));
                                }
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
                                                        Some(gk) => {
                                                            cutoff_is_tighter(w0, gk, spec0)
                                                        }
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
            }
        });

    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }

    let mut all_winners: Vec<TopKCandidate> = thread_winners.into_iter().flatten().collect();
    if !order_by.is_empty() {
        all_winners.sort();
    } else {
        all_winners.sort_by_key(|c| (c.part_idx, c.granule_idx, c.row_in_granule));
    }

    let sliced: Vec<TopKCandidate> = match limit {
        Some(l) => all_winners.into_iter().skip(offset).take(l).collect(),
        None => {
            if all_winners.len().saturating_sub(offset) > MAX_RESULT_ROWS {
                return Err(
                    "prototype output limit is 10000 rows; use aggregation or LIMIT".into(),
                );
            }
            all_winners.into_iter().skip(offset).collect()
        }
    };
    if sliced.is_empty() {
        return Ok(Vec::new());
    }

    // Late-materialize ONLY the final winning rows across projected columns!
    materialize_winners(&desc.parts, &desc.schema, projections, &sliced)
}

fn materialize_winners(
    parts: &[Arc<PartReader>],
    schema: &Schema,
    projections: &[(usize, String)],
    winners: &[TopKCandidate],
) -> Result<Vec<Value>, String> {
    // Group needed granules per part so each (part, granule) is decompressed once.
    let mut part_granules: BTreeMap<usize, BTreeSet<usize>> = BTreeMap::new();
    for w in winners {
        part_granules
            .entry(w.part_idx)
            .or_default()
            .insert(w.granule_idx);
    }

    let num_out = winners.len();
    let mut fields = Vec::with_capacity(projections.len());
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(projections.len());

    // Build each projected column by extracting only the winning rows.
    for &(col_idx, ref out_name) in projections {
        let dt = schema.field(col_idx).data_type().clone();
        let ct = ColType::from_arrow(&dt)?;
        fields.push(Field::new(out_name, dt, true));

        // Cache `(part_idx, granule_idx) -> Vec<KeyValue>` only for the granules that contain winners.
        let mut fetched: BTreeMap<(usize, usize), Vec<KeyValue>> = BTreeMap::new();
        for (&p_idx, g_set) in &part_granules {
            let part = &parts[p_idx];
            let mut cursors = BTreeMap::new();
            for &g in g_set {
                let g_rows = part.meta().granule_row_count(g);
                let raw = decode_col(part, &mut cursors, col_idx, g, g_rows)?;
                // Extract only the rows in this granule that appear in `winners`.
                let mut vals = vec![KeyValue::Null; g_rows];
                for w in winners {
                    if w.part_idx == p_idx && w.granule_idx == g {
                        let r = w.row_in_granule as usize;
                        vals[r] = extract_key_value(&raw, r);
                    }
                }
                fetched.insert((p_idx, g), vals);
            }
        }

        let arr: ArrayRef = match ct {
            ColType::Bool => {
                let mut v = Vec::with_capacity(num_out);
                for w in winners {
                    match &fetched[&(w.part_idx, w.granule_idx)][w.row_in_granule as usize] {
                        KeyValue::Bool(b) => v.push(Some(*b)),
                        _ => v.push(None),
                    }
                }
                Arc::new(BooleanArray::from(v))
            }
            ColType::I16 => {
                let mut v = Vec::with_capacity(num_out);
                for w in winners {
                    match &fetched[&(w.part_idx, w.granule_idx)][w.row_in_granule as usize] {
                        KeyValue::I16(x) => v.push(Some(*x)),
                        _ => v.push(None),
                    }
                }
                Arc::new(Int16Array::from(v))
            }
            ColType::I32 => {
                let mut v = Vec::with_capacity(num_out);
                for w in winners {
                    match &fetched[&(w.part_idx, w.granule_idx)][w.row_in_granule as usize] {
                        KeyValue::I32(x) => v.push(Some(*x)),
                        _ => v.push(None),
                    }
                }
                Arc::new(Int32Array::from(v))
            }
            ColType::Date32 => {
                let mut v = Vec::with_capacity(num_out);
                for w in winners {
                    match &fetched[&(w.part_idx, w.granule_idx)][w.row_in_granule as usize] {
                        KeyValue::Date32(x) => v.push(Some(*x)),
                        _ => v.push(None),
                    }
                }
                Arc::new(Date32Array::from(v))
            }
            ColType::I64 => {
                let mut v = Vec::with_capacity(num_out);
                for w in winners {
                    match &fetched[&(w.part_idx, w.granule_idx)][w.row_in_granule as usize] {
                        KeyValue::I64(x) => v.push(Some(*x)),
                        _ => v.push(None),
                    }
                }
                Arc::new(Int64Array::from(v))
            }
            ColType::TsMicro => {
                let mut v = Vec::with_capacity(num_out);
                for w in winners {
                    match &fetched[&(w.part_idx, w.granule_idx)][w.row_in_granule as usize] {
                        KeyValue::TsMicro(x) => v.push(Some(*x)),
                        _ => v.push(None),
                    }
                }
                Arc::new(TimestampMicrosecondArray::from(v))
            }
            ColType::F64 => {
                let mut v = Vec::with_capacity(num_out);
                for w in winners {
                    match &fetched[&(w.part_idx, w.granule_idx)][w.row_in_granule as usize] {
                        KeyValue::F64(x) => v.push(Some(*x)),
                        _ => v.push(None),
                    }
                }
                Arc::new(Float64Array::from(v))
            }
            ColType::Utf8 => {
                let mut v: Vec<Option<String>> = Vec::with_capacity(num_out);
                for w in winners {
                    match &fetched[&(w.part_idx, w.granule_idx)][w.row_in_granule as usize] {
                        KeyValue::Utf8(s) => v.push(Some(s.clone())),
                        _ => v.push(None),
                    }
                }
                Arc::new(StringArray::from(v))
            }
        };
        arrays.push(arr);
    }

    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
        .map_err(|e| format!("build scan batch: {e}"))?;
    serialize_batch_to_json(&batch)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format_v2::{
        writer::{
            finalize_part_dir, write_i16_column, write_i32_column, write_i64_column,
            write_utf8_column,
        },
        ColumnMeta, CompressionCodec, GRANULE_ROWS,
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
        };

        // Q0: COUNT(*)
        let r0 = try_execute_native("SELECT COUNT(*) AS c FROM hits", &desc, 4)
            .unwrap()
            .unwrap();
        assert_eq!(r0, vec![serde_json::json!({"c": n})]);

        // Q1: COUNT(*) WHERE AdvEngineID <> 0
        let expected_q1 = adv.iter().filter(|&&x| x != 0).count();
        let r1 = try_execute_native(
            "SELECT COUNT(*) AS c FROM hits WHERE AdvEngineID <> 0",
            &desc,
            4,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r1, vec![serde_json::json!({"c": expected_q1})]);

        // Q4: COUNT(DISTINCT UserID)
        let r4 = try_execute_native("SELECT COUNT(DISTINCT UserID) AS d FROM hits", &desc, 4)
            .unwrap()
            .unwrap();
        assert_eq!(r4, vec![serde_json::json!({"d": 1000})]);

        // Q6: MIN(EventDate), MAX(EventDate)
        let r6 = try_execute_native(
            "SELECT MIN(EventDate) AS lo, MAX(EventDate) AS hi FROM hits",
            &desc,
            4,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            r6,
            vec![serde_json::json!({"lo": "2013-07-01", "hi": "2013-07-31"})]
        );

        // Q20: SIMD LIKE '%google%'
        let expected_q20 = urls
            .iter()
            .filter(|u| u.as_deref().unwrap().contains("google"))
            .count();
        let r20 = try_execute_native(
            "SELECT COUNT(*) AS c FROM hits WHERE URL LIKE '%google%'",
            &desc,
            4,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r20, vec![serde_json::json!({"c": expected_q20})]);

        // Q23 shape: SELECT * WHERE URL LIKE '%google%' ORDER BY UserID DESC LIMIT 3
        let r23 = try_execute_native(
            "SELECT userid, url FROM hits WHERE URL LIKE '%google%' ORDER BY userid DESC LIMIT 3",
            &desc,
            4,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r23.len(), 3);
        assert!(r23[0]["userid"].as_i64().unwrap() >= r23[1]["userid"].as_i64().unwrap());
        assert!(r23[0]["url"].as_str().unwrap().contains("google"));

        // Q29 shape: SUM(col), SUM(col + 5)
        let expected_sum: i64 = adv.iter().map(|&x| x as i64).sum();
        let r29 = try_execute_native(
            "SELECT SUM(AdvEngineID) AS s0, SUM(AdvEngineID + 5) AS s5 FROM hits",
            &desc,
            4,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            r29,
            vec![serde_json::json!({"s0": expected_sum, "s5": expected_sum + 5 * n as i64})]
        );

        // Native GROUP BY (Q07 shape: single int key + COUNT(*))
        let r_gb = try_execute_native(
            "SELECT AdvEngineID, COUNT(*) AS c FROM hits WHERE AdvEngineID <> 0 GROUP BY AdvEngineID ORDER BY c DESC",
            &desc,
            4,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_gb.len(), 7);
        let gb_sum: i64 = r_gb.iter().map(|r| r["c"].as_i64().unwrap()).sum();
        assert_eq!(gb_sum as usize, expected_q1);

        // Native GROUP BY (Q28 shape: REGEXP_REPLACE URL host + AVG(octet_length) + HAVING)
        let r_rx = try_execute_native(
            "SELECT REGEXP_REPLACE(URL, '(?s)^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS k, AVG(octet_length(URL)) AS l, COUNT(*) AS c FROM hits WHERE URL <> '' GROUP BY k HAVING COUNT(*) > 100 ORDER BY c DESC LIMIT 5",
            &desc,
            4,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_rx.len(), 2);
        assert_eq!(r_rx[0]["k"], "example.org");
        assert_eq!(r_rx[1]["k"], "google.com");
        assert_eq!(r_rx[1]["c"].as_i64().unwrap() as usize, expected_q20);

        // Native GROUP BY (Q08/Q09 shape: int key + COUNT(DISTINCT UserID) + inline num aggs)
        let r_dist = try_execute_native(
            "SELECT AdvEngineID, COUNT(DISTINCT UserID) AS u FROM hits GROUP BY AdvEngineID ORDER BY u DESC LIMIT 3",
            &desc,
            4,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_dist.len(), 3);

        let r_q08 = try_execute_native(
            "SELECT AdvEngineID, SUM(AdvEngineID) AS s, COUNT(*) AS c, COUNT(DISTINCT UserID) AS u FROM hits GROUP BY AdvEngineID ORDER BY c DESC LIMIT 3",
            &desc,
            4,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_q08.len(), 3);
        assert_eq!(r_q08[0]["advengineid"], 0);
        assert_eq!(r_q08[0]["s"], 0);
        assert_eq!(r_q08[0]["u"], 200);

        // Native GROUP BY (Q15 shape: two-pass radix i64 COUNT(*) Top-K)
        let r_q15 = try_execute_native(
            "SELECT UserID, COUNT(*) AS c FROM hits GROUP BY UserID ORDER BY c DESC LIMIT 5",
            &desc,
            4,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_q15.len(), 5);
        assert_eq!(r_q15[0]["c"], (n / 1000 + 1) as i64);

        // Native GROUP BY (Q27/Q28 shape: AVG(length(URL)))
        let r_q27 = try_execute_native(
            "SELECT AdvEngineID, AVG(length(URL)) AS l, COUNT(*) AS c FROM hits WHERE URL <> '' GROUP BY AdvEngineID HAVING COUNT(*) > 100 ORDER BY l DESC LIMIT 3",
            &desc,
            4,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_q27.len(), 3);
        assert!(r_q27[0]["l"].as_f64().unwrap() > 10.0);

        // Zone-map Top-K early-stop (Q24/Q25/Q26 shapes: ASC + DESC + string ORDER BY LIMIT)
        let r_zm_asc = try_execute_native(
            "SELECT UserID, URL FROM hits WHERE URL <> '' ORDER BY UserID ASC LIMIT 5",
            &desc,
            4,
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
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_zm_desc.len(), 3);
        assert_eq!(r_zm_desc[0]["userid"], 999 * 13);

        let r_zm_str = try_execute_native(
            "SELECT URL FROM hits WHERE URL <> '' ORDER BY URL ASC LIMIT 3",
            &desc,
            4,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_zm_str.len(), 3);
        assert!(r_zm_str[0]["url"].as_str().unwrap() <= r_zm_str[1]["url"].as_str().unwrap());

        // Native GROUP BY (Q13 shape: two-stage flat (u32, i64) COUNT(DISTINCT) on UTF-8)
        let r_q13 = try_execute_native(
            "SELECT url, COUNT(DISTINCT userid) AS u FROM hits WHERE url <> '' GROUP BY url ORDER BY u DESC LIMIT 5",
            &desc,
            4,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_q13.len(), 5);
        assert_eq!(r_q13[0]["u"], 1);

        // Native GROUP BY (Q34 shape: ConstI64 + direct-slice UTF-8 COUNT(*))
        let r_q34 = try_execute_native(
            "SELECT 1, url, COUNT(*) AS c FROM hits GROUP BY 1, url ORDER BY c DESC LIMIT 5",
            &desc,
            4,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_q34.len(), 5);
        assert_eq!(r_q34[0]["c"], 1);

        // Native GROUP BY (Q17 shape: unordered GROUP BY ... LIMIT K streaming early-stop)
        let r_q17 = try_execute_native(
            "SELECT userid, url, COUNT(*) AS c FROM hits GROUP BY userid, url LIMIT 5",
            &desc,
            4,
        )
        .unwrap()
        .unwrap();
        assert_eq!(r_q17.len(), 5);
        assert_eq!(r_q17[0]["c"], 1);

        // Unsupported SQL (window function) returns Ok(None) for DataFusion fallback.
        let r_win = try_execute_native(
            "SELECT AdvEngineID, ROW_NUMBER() OVER () FROM hits LIMIT 5",
            &desc,
            4,
        )
        .unwrap();
        assert!(r_win.is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
