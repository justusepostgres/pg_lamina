//! Answers read from dictionary headers and per-code statistics alone (no `.bin` reads).
//!
//! Sorted per-part dictionaries with per-code row counts (`LDK4` strings, `IDK1`
//! integers) hold every non-NULL value of their part exactly once, with its row count,
//! each block's largest count and the part's most frequent codes. That answers:
//!
//! - [`count_distinct_int_dict`]: unfiltered `COUNT(DISTINCT int_col)` (O(1) for one part,
//!   a range-partitioned parallel merge of the sorted dictionaries otherwise);
//! - [`run_header_count_topk`]: `GROUP BY col [, consts / col + const] ORDER BY COUNT(*)
//!   DESC LIMIT k`, unfiltered (or `str_col <> ''`), from the header's top codes, else from
//!   the blocks whose largest count can still reach the answer (a pigeonhole bound across
//!   parts);
//! - [`scan_eq_from_code_counts`]: `SELECT col FROM t WHERE col = const`, one dictionary
//!   search and one count per part;
//! - [`scan_order_by_dict`]: `SELECT col FROM t [WHERE col <> ''] ORDER BY col LIMIT n`,
//!   walking each part's sorted dictionary from the requested end (only the boundary
//!   blocks are read) and emitting every value as often as it occurs.
//!
//! Parts are immutable and every stored row is live (an `UPDATE` / `DELETE` of the source
//! table rebuilds it), so the stored counts are exact. Nothing is cached across queries.

use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    ops::Range,
    sync::{
        atomic::{AtomicUsize, Ordering as AtomOrd},
        Arc,
    },
};

use arrow::{
    array::{
        ArrayRef, BooleanArray, Date32Array, Int16Array, Int32Array, Int64Array, StringArray,
        TimestampMicrosecondArray,
    },
    datatypes::{Field, Schema},
    record_batch::RecordBatch,
};
use serde_json::Value;

use crate::{
    exec::{
        group_by::{col_add_const_kv, i64_to_typed_kv, passes_having, validate_col_add_const},
        plan::{
            CmpOp, GroupKeyExpr, GroupOutputItem, GroupOutputRef, HavingPred, NativePred,
            OrderKeySpec,
        },
        pool::run_parallel,
        scan::{having_min_count, kth_largest},
        serialize_batch_to_json, MAX_RESULT_ROWS,
    },
    format::{
        code_stats::{CodeStatsView, TOP_CODES_MAX},
        dict::{BlockCounts, DictBlockCursor},
        index::KeyValue,
        int_dict::IntDictionary,
        reader::StringDictionary,
        ColType, ColTypeExt,
    },
    provider::TableDesc,
};

/// Cross-part candidate cap for the exact top-K merge; above it the caller falls back to
/// a scanning path (e.g. near-unique columns where the pigeonhole bound is weak).
const MAX_TOPK_CANDIDATES: usize = 100_000;

/// A sorted per-part dictionary with per-code row counts and block statistics.
pub(super) trait StatsDict: Sync {
    /// Value type of an entry (ordered like the codes).
    type Key: Ord + Clone + Send + Sync;
    fn num_codes(&self) -> usize;
    fn num_stat_blocks(&self) -> usize;
    fn stat_block_of(&self, code: u32) -> usize;
    fn stat_block_codes(&self, b: usize) -> Range<u32>;
    /// Largest per-code count of block `b`, when known.
    fn stat_block_max(&self, b: usize) -> Option<u32>;
    fn stat_block_counts(&self, b: usize) -> Result<BlockCounts, String>;
    /// The most frequent codes, count descending then code ascending.
    fn stat_top_codes(&self) -> &[(u32, u32)];
    /// Values of ascending `codes`.
    fn keys_of(&self, codes: &[u32]) -> Result<Vec<Self::Key>, String>;
    /// Code of `key`, when present.
    fn code_of(&self, key: &Self::Key) -> Result<Option<u32>, String>;
}

impl StatsDict for StringDictionary {
    type Key = Vec<u8>;

    fn num_codes(&self) -> usize {
        self.len()
    }

    fn num_stat_blocks(&self) -> usize {
        self.num_blocks()
    }

    fn stat_block_of(&self, code: u32) -> usize {
        self.block_of(code)
    }

    fn stat_block_codes(&self, b: usize) -> Range<u32> {
        self.block_codes(b)
    }

    fn stat_block_max(&self, b: usize) -> Option<u32> {
        CodeStatsView::block_max_count(self, b)
    }

    fn stat_block_counts(&self, b: usize) -> Result<BlockCounts, String> {
        self.block_counts(b)
    }

    fn stat_top_codes(&self) -> &[(u32, u32)] {
        CodeStatsView::top_codes(self)
    }

    fn keys_of(&self, codes: &[u32]) -> Result<Vec<Vec<u8>>, String> {
        let mut cur = DictBlockCursor::new(self);
        codes
            .iter()
            .map(|&c| cur.get(c).map(<[u8]>::to_vec))
            .collect()
    }

    fn code_of(&self, key: &Vec<u8>) -> Result<Option<u32>, String> {
        Ok(self.try_binary_search(key)?.ok())
    }
}

impl StatsDict for IntDictionary {
    type Key = i64;

    fn num_codes(&self) -> usize {
        self.len()
    }

    fn num_stat_blocks(&self) -> usize {
        self.num_blocks()
    }

    fn stat_block_of(&self, code: u32) -> usize {
        self.block_of(code)
    }

    fn stat_block_codes(&self, b: usize) -> Range<u32> {
        self.block_codes(b)
    }

    fn stat_block_max(&self, b: usize) -> Option<u32> {
        CodeStatsView::block_max_count(self, b)
    }

    fn stat_block_counts(&self, b: usize) -> Result<BlockCounts, String> {
        self.block_counts(b)
    }

    fn stat_top_codes(&self) -> &[(u32, u32)] {
        CodeStatsView::top_codes(self)
    }

    fn keys_of(&self, codes: &[u32]) -> Result<Vec<i64>, String> {
        codes.iter().map(|&c| self.value_unpinned(c)).collect()
    }

    fn code_of(&self, key: &i64) -> Result<Option<u32>, String> {
        Ok(self.search_unpinned(*key)?.ok())
    }
}

/// `true` when `d` carries the statistics these paths need (`LDK4`).
fn string_dict_has_stats(d: &StringDictionary) -> bool {
    d.is_sorted() && d.has_code_counts() && d.stats_num_granules().is_some()
}

/// Row counts of single codes, reading each dictionary block's counts at most once per
/// run of codes in that block.
struct CountCursor<'d, D: StatsDict> {
    dict: &'d D,
    cur: Option<(usize, BlockCounts)>,
}

impl<'d, D: StatsDict> CountCursor<'d, D> {
    fn new(dict: &'d D) -> Self {
        Self { dict, cur: None }
    }

    fn count(&mut self, code: u32) -> Result<u32, String> {
        if code as usize >= self.dict.num_codes() {
            return Err(format!("dictionary code {code} out of range"));
        }
        let b = self.dict.stat_block_of(code);
        if self.cur.as_ref().is_none_or(|(i, _)| *i != b) {
            self.cur = Some((b, self.dict.stat_block_counts(b)?));
        }
        let (_, counts) = self.cur.as_ref().unwrap();
        let local = (code - self.dict.stat_block_codes(b).start) as usize;
        if local >= counts.len() {
            return Err("dictionary counts do not cover the dictionary".into());
        }
        Ok(counts.get(local))
    }
}

/// `(code, count)` heap entry ranked by count descending then code ascending; the heap
/// root is the worst kept entry.
type Ranked = Reverse<(u64, Reverse<u32>)>;

fn push_ranked(heap: &mut BinaryHeap<Ranked>, k: usize, code: u32, count: u64) {
    let item = (count, Reverse(code));
    if heap.len() < k {
        heap.push(Reverse(item));
    } else if heap.peek().is_some_and(|Reverse(worst)| item > *worst) {
        heap.pop();
        heap.push(Reverse(item));
    }
}

/// Best `k` codes of one part with count `>= min_count` (`zeroed` excluded), count
/// descending then code ascending, from its block counts. Blocks are visited by their
/// largest count, descending, and the scan stops at the first block that cannot reach
/// the current `k`-th best (or `min_count`).
fn scan_part_topk<D: StatsDict>(
    d: &D,
    zeroed: Option<u32>,
    k: usize,
    min_count: u64,
) -> Result<Vec<(u32, u64)>, String> {
    let mut order: Vec<usize> = (0..d.num_stat_blocks()).collect();
    order.sort_by_key(|&b| Reverse(d.stat_block_max(b).unwrap_or(u32::MAX)));
    let mut heap: BinaryHeap<Ranked> = BinaryHeap::with_capacity(k + 1);
    for b in order {
        let floor = match heap.peek() {
            Some(Reverse((worst, _))) if heap.len() == k => (*worst).max(min_count),
            _ => min_count,
        };
        // A block whose largest count equals the floor may still win a tie (lower code).
        if d.stat_block_max(b).is_some_and(|m| (m as u64) < floor) {
            break;
        }
        let codes = d.stat_block_codes(b);
        for (i, n) in d.stat_block_counts(b)?.iter().enumerate() {
            let code = codes.start + i as u32;
            if (n as u64) >= min_count && Some(code) != zeroed {
                push_ranked(&mut heap, k, code, n as u64);
            }
        }
    }
    let mut out: Vec<(u32, u64)> = heap
        .into_iter()
        .map(|Reverse((n, Reverse(c)))| (c, n))
        .collect();
    out.sort_unstable_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    Ok(out)
}

/// The best `k` codes of one part, from the header's top codes when they decide the
/// answer, else from [`scan_part_topk`].
fn part_topk<D: StatsDict>(
    d: &D,
    zeroed: Option<u32>,
    k: usize,
    min_count: u64,
) -> Result<Vec<(u32, u64)>, String> {
    let top = d.stat_top_codes();
    let listed: Vec<(u32, u64)> = top
        .iter()
        .filter(|&&(c, n)| Some(c) != zeroed && n as u64 >= min_count)
        .map(|&(c, n)| (c, n as u64))
        .take(k)
        .collect();
    // The list holds every code with rows when it is shorter than the cap; codes left out
    // have counts <= the last listed one.
    let complete =
        top.len() < TOP_CODES_MAX || top.last().is_some_and(|&(_, n)| (n as u64) < min_count);
    if listed.len() == k || complete {
        return Ok(listed);
    }
    scan_part_topk(d, zeroed, k, min_count)
}

/// Exact counts (summed over parts) of sorted distinct `keys`, in parallel over parts.
fn global_counts<D: StatsDict>(
    dicts: &[&D],
    zeroed: &[Option<u32>],
    keys: &[D::Key],
    workers: usize,
) -> Result<Vec<u64>, String> {
    let next = AtomicUsize::new(0);
    let per: Vec<Result<Vec<u64>, String>> = run_parallel(workers.min(dicts.len()).max(1), |_| {
        let mut acc = vec![0u64; keys.len()];
        loop {
            let p = next.fetch_add(1, AtomOrd::Relaxed);
            let Some(d) = dicts.get(p) else {
                break;
            };
            let mut counts = CountCursor::new(*d);
            for (slot, key) in acc.iter_mut().zip(keys) {
                if let Some(code) = d.code_of(key)? {
                    if Some(code) != zeroed[p] {
                        *slot += counts.count(code)? as u64;
                    }
                }
            }
        }
        Ok(acc)
    });
    let mut total = vec![0u64; keys.len()];
    for part in per {
        for (t, c) in total.iter_mut().zip(part?) {
            *t += c;
        }
    }
    Ok(total)
}

/// Codes of `d` with count `>= threshold` (`zeroed` excluded), reading only the blocks
/// whose largest count reaches it; `None` once more than `cap` qualify.
fn codes_at_least<D: StatsDict>(
    d: &D,
    zeroed: Option<u32>,
    threshold: u64,
    cap: usize,
) -> Result<Option<Vec<u32>>, String> {
    let mut out = Vec::new();
    for b in 0..d.num_stat_blocks() {
        if d.stat_block_max(b).is_some_and(|m| (m as u64) < threshold) {
            continue;
        }
        let codes = d.stat_block_codes(b);
        for (i, n) in d.stat_block_counts(b)?.iter().enumerate() {
            let code = codes.start + i as u32;
            if n as u64 >= threshold && Some(code) != zeroed {
                out.push(code);
                if out.len() > cap {
                    return Ok(None);
                }
            }
        }
    }
    Ok(Some(out))
}

/// Sorted, deduplicated union of `codes_of(p)`'s keys over all parts (in parallel).
fn union_keys<D: StatsDict>(
    dicts: &[&D],
    workers: usize,
    codes_of: impl Fn(usize) -> Result<Vec<u32>, String> + Sync,
) -> Result<Vec<D::Key>, String> {
    let next = AtomicUsize::new(0);
    let parts: Vec<Result<Vec<D::Key>, String>> =
        run_parallel(workers.min(dicts.len()).max(1), |_| {
            let mut out = Vec::new();
            loop {
                let p = next.fetch_add(1, AtomOrd::Relaxed);
                let Some(d) = dicts.get(p) else {
                    break;
                };
                out.extend(d.keys_of(&codes_of(p)?)?);
            }
            Ok(out)
        });
    let mut all = Vec::new();
    for p in parts {
        all.extend(p?);
    }
    all.sort_unstable();
    all.dedup();
    Ok(all)
}

/// `(key, count)` groups.
type KeyCounts<K> = Vec<(K, u64)>;
/// Codes of one part (`None`: too many to collect).
type PartCodes = Option<Vec<u32>>;

/// Exact top-`k` `(key, count)` groups (count `>= min_count`) over the parts' sorted
/// dictionaries, ranked by count descending then key ascending; `zeroed[p]` is a code of
/// part `p` that counts as 0 (the empty string under `col <> ''`). `None` when the
/// candidate set would exceed [`MAX_TOPK_CANDIDATES`].
pub(super) fn header_topk<D: StatsDict>(
    dicts: &[&D],
    zeroed: &[Option<u32>],
    k: usize,
    min_count: u64,
    workers: usize,
) -> Result<Option<KeyCounts<D::Key>>, String> {
    let live: Vec<usize> = (0..dicts.len())
        .filter(|&p| dicts[p].num_codes() > 0)
        .collect();
    let dicts: Vec<&D> = live.iter().map(|&p| dicts[p]).collect();
    let zeroed: Vec<Option<u32>> = live.iter().map(|&p| zeroed[p]).collect();
    if k == 0 || dicts.is_empty() {
        return Ok(Some(Vec::new()));
    }
    if let [d] = dicts.as_slice() {
        let top = part_topk(*d, zeroed[0], k, min_count)?;
        let mut codes: Vec<u32> = top.iter().map(|&(c, _)| c).collect();
        codes.sort_unstable();
        let keys = d.keys_of(&codes)?;
        let mut out: KeyCounts<D::Key> = top
            .iter()
            .map(|&(c, n)| (keys[codes.binary_search(&c).unwrap()].clone(), n))
            .collect();
        out.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        return Ok(Some(out));
    }
    // Seeds: every part's local top-k. Their exact global counts bound the global k-th
    // best count from below (k distinct keys reach it).
    let seeds = union_keys(&dicts, workers, |p| {
        let mut c: Vec<u32> = part_topk(dicts[p], zeroed[p], k, 1)?
            .into_iter()
            .map(|(c, _)| c)
            .collect();
        c.sort_unstable();
        Ok(c)
    })?;
    let seed_totals = global_counts(&dicts, &zeroed, &seeds, workers)?;
    // Every answer has a global count >= bound, so (pigeonhole over the parts) at least
    // ceil(bound / parts) rows in some part: only such codes are candidates.
    let bound = kth_largest(seed_totals, k).max(min_count);
    let threshold = bound.div_ceil(dicts.len() as u64).max(1);
    let next = AtomicUsize::new(0);
    let found: Vec<Result<Vec<(usize, PartCodes)>, String>> =
        run_parallel(workers.min(dicts.len()).max(1), |_| {
            let mut out = Vec::new();
            loop {
                let p = next.fetch_add(1, AtomOrd::Relaxed);
                let Some(d) = dicts.get(p) else {
                    break;
                };
                out.push((
                    p,
                    codes_at_least(*d, zeroed[p], threshold, MAX_TOPK_CANDIDATES)?,
                ));
            }
            Ok(out)
        });
    let mut candidates: Vec<Vec<u32>> = vec![Vec::new(); dicts.len()];
    let mut qualifying = 0usize;
    for r in found {
        for (p, codes) in r? {
            let Some(codes) = codes else {
                return Ok(None);
            };
            qualifying += codes.len();
            candidates[p] = codes;
        }
    }
    if qualifying > MAX_TOPK_CANDIDATES {
        return Ok(None);
    }
    let keys = union_keys(&dicts, workers, |p| Ok(candidates[p].clone()))?;
    let totals = global_counts(&dicts, &zeroed, &keys, workers)?;
    let mut ranked: KeyCounts<D::Key> = keys
        .into_iter()
        .zip(totals)
        .filter(|&(_, n)| n >= min_count)
        .collect();
    ranked.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    ranked.truncate(k);
    Ok(Some(ranked))
}

/// The column every non-constant group key reads, when the keys are `col`, `col + const`
/// (integers only) and constants.
fn single_dict_key_col(group_keys: &[GroupKeyExpr], col_types: &[ColType]) -> Option<usize> {
    let mut col = None;
    for gk in group_keys {
        let c = match gk {
            GroupKeyExpr::ConstI64(_) => continue,
            GroupKeyExpr::Col(c) => *c,
            GroupKeyExpr::ColAddConst { col: c, .. } if col_types[*c] != ColType::Utf8 => *c,
            _ => return None,
        };
        if col.is_some_and(|x| x != c) {
            return None;
        }
        col = Some(c);
    }
    col
}

/// Single-column exclusion filter answerable directly from sorted-dictionary statistics
/// without scanning `.bin` row codes.
enum DictExclusionFilter<'a> {
    /// Unfiltered (includes NULLs).
    All,
    /// `col IS NOT NULL` (excludes NULLs only).
    NotNull,
    /// `col <> 'lit'` (excludes NULLs and the code for `lit`, if present).
    NeqUtf8(&'a [u8]),
    /// `col <> n` (excludes NULLs and the code for `n`, if present).
    NeqInt(i64),
}

fn classify_dict_exclusion(
    filter: Option<&NativePred>,
    col: usize,
) -> Option<DictExclusionFilter<'_>> {
    match filter {
        None => Some(DictExclusionFilter::All),
        Some(NativePred::IsNull {
            col: c,
            negated: true,
        }) if *c == col => Some(DictExclusionFilter::NotNull),
        Some(NativePred::Cmp {
            col: c,
            op: CmpOp::Neq,
            val: KeyValue::Utf8(s),
        }) if *c == col => Some(DictExclusionFilter::NeqUtf8(s.as_bytes())),
        Some(NativePred::Cmp {
            col: c,
            op: CmpOp::Neq,
            val,
        }) if *c == col => val.to_raw_i64().map(DictExclusionFilter::NeqInt),
        Some(_) => None,
    }
}

/// `GROUP BY col [, consts / col + const] ... ORDER BY COUNT(*) DESC LIMIT k` (`COUNT(*)`
/// the only aggregate) when every part stores `col` as a sorted dictionary with per-code
/// statistics and the query is unfiltered or uses a single-column exclusion filter
/// (`col IS NOT NULL` or `col <> const`). Returns the exact top-`k` groups (count
/// descending, then value ascending) plus the NULL group when it passes `HAVING`; the
/// caller applies the final order and limit. `None` when not applicable.
#[allow(clippy::too_many_arguments)]
pub(super) fn run_header_count_topk(
    desc: &TableDesc,
    filter: Option<&NativePred>,
    group_keys: &[GroupKeyExpr],
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    k: usize,
    workers: usize,
) -> Result<Option<Vec<Vec<KeyValue>>>, String> {
    if !crate::dict_code_counts_enabled() {
        return Ok(None);
    }
    let Some(col) = single_dict_key_col(group_keys, col_types) else {
        return Ok(None);
    };
    if !crate::exec::scan::having_is_lower_bound_only(having) {
        return Ok(None);
    }
    let Some(excl) = classify_dict_exclusion(filter, col) else {
        return Ok(None);
    };
    let min_count = having_min_count(having);
    let ct = col_types[col];
    let row = |key: KeyValue, int_key: Option<i64>, cnt: u64| -> Result<Vec<KeyValue>, String> {
        outputs
            .iter()
            .map(|o| match o.item_ref {
                GroupOutputRef::Agg(_) => Ok(KeyValue::I64(cnt as i64)),
                GroupOutputRef::Key(ki) => match &group_keys[ki] {
                    GroupKeyExpr::ConstI64(c) => Ok(KeyValue::I64(*c)),
                    GroupKeyExpr::ColAddConst { add, .. } => col_add_const_kv(int_key, *add),
                    _ => Ok(key.clone()),
                },
            })
            .collect()
    };
    let total_rows: u64 = desc.parts.iter().map(|p| p.meta().row_count).sum();
    let (mut rows, nulls) = if ct == ColType::Utf8 {
        let (exclude_nulls, excluded_lit) = match excl {
            DictExclusionFilter::All => (false, None),
            DictExclusionFilter::NotNull => (true, None),
            DictExclusionFilter::NeqUtf8(lit) => (true, Some(lit)),
            DictExclusionFilter::NeqInt(_) => return Ok(None),
        };
        let mut dicts: Vec<Arc<StringDictionary>> = Vec::with_capacity(desc.parts.len());
        let mut non_null = 0u64;
        for part in &desc.parts {
            match part.dict(col)? {
                Some(d) if string_dict_has_stats(d) => {
                    non_null += d.total_code_rows().ok_or("dictionary without row counts")?;
                    dicts.push(d.clone());
                }
                _ => return Ok(None),
            }
        }
        let refs: Vec<&StringDictionary> = dicts.iter().map(|d| &**d).collect();
        let mut zeroed: Vec<Option<u32>> = Vec::with_capacity(refs.len());
        for d in &refs {
            let z = match excluded_lit {
                None => None,
                Some(b"") => d.empty_code(),
                Some(lit) => d.try_binary_search(lit)?.ok(),
            };
            zeroed.push(z);
        }
        let Some(top) = header_topk(&refs, &zeroed, k, min_count, workers)? else {
            return Ok(None);
        };
        let mut rows = Vec::with_capacity(top.len() + 1);
        for (bytes, cnt) in top {
            let s = String::from_utf8(bytes).map_err(|_| "invalid UTF-8 in dictionary")?;
            rows.push(row(KeyValue::Utf8(s), None, cnt)?);
        }
        let nulls = if exclude_nulls {
            0
        } else {
            total_rows - non_null.min(total_rows)
        };
        (rows, nulls)
    } else {
        if !matches!(
            ct,
            ColType::I16 | ColType::I32 | ColType::I64 | ColType::Date32 | ColType::TsMicro
        ) {
            return Ok(None);
        }
        let (exclude_nulls, excluded_val) = match excl {
            DictExclusionFilter::All => (false, None),
            DictExclusionFilter::NotNull => (true, None),
            DictExclusionFilter::NeqInt(v) => (true, Some(v)),
            DictExclusionFilter::NeqUtf8(_) => return Ok(None),
        };
        let mut dicts: Vec<Arc<IntDictionary>> = Vec::with_capacity(desc.parts.len());
        for part in &desc.parts {
            match part.int_dict(col)? {
                Some(d) if d.has_code_counts() => dicts.push(d.clone()),
                _ => return Ok(None),
            }
        }
        // `col + const` must not overflow for any value of the column (every key is a
        // group). Dictionaries are sorted, so `v + add` overflows for some `v` iff it does
        // for the smallest (`add < 0`) or the largest (`add > 0`) value.
        let add_consts: Vec<i64> = group_keys
            .iter()
            .filter_map(|gk| match gk {
                GroupKeyExpr::ColAddConst { add, .. } => Some(*add),
                _ => None,
            })
            .collect();
        if !add_consts.is_empty() {
            for d in dicts.iter().filter(|d| d.len() > 0) {
                validate_col_add_const(d.value_unpinned(0)?, &add_consts)?;
                validate_col_add_const(d.value_unpinned(d.len() as u32 - 1)?, &add_consts)?;
            }
        }
        let non_null: u64 = dicts.iter().map(|d| d.total_code_rows()).sum();
        let refs: Vec<&IntDictionary> = dicts.iter().map(|d| &**d).collect();
        let mut zeroed: Vec<Option<u32>> = Vec::with_capacity(refs.len());
        for d in &refs {
            let z = match excluded_val {
                None => None,
                Some(v) => d.code_of(&v)?,
            };
            zeroed.push(z);
        }
        let Some(top) = header_topk(&refs, &zeroed, k, min_count, workers)? else {
            return Ok(None);
        };
        let mut rows = Vec::with_capacity(top.len() + 1);
        for (v, cnt) in top {
            rows.push(row(i64_to_typed_kv(Some(v), ct, 0), Some(v), cnt)?);
        }
        let nulls = if exclude_nulls {
            0
        } else {
            total_rows - non_null.min(total_rows)
        };
        (rows, nulls)
    };
    if nulls > 0 && passes_having(having, nulls) {
        rows.push(row(KeyValue::Null, None, nulls)?);
    }
    Ok(Some(rows))
}

pub(super) fn can_header_count_topk(
    desc: &TableDesc,
    filter: Option<&NativePred>,
    group_keys: &[GroupKeyExpr],
    col_types: &[ColType],
    having: Option<HavingPred>,
) -> Result<bool, String> {
    if !crate::dict_code_counts_enabled() {
        return Ok(false);
    }
    let Some(col) = single_dict_key_col(group_keys, col_types) else {
        return Ok(false);
    };
    if !crate::exec::scan::having_is_lower_bound_only(having) {
        return Ok(false);
    }
    let Some(excl) = classify_dict_exclusion(filter, col) else {
        return Ok(false);
    };
    let ct = col_types[col];
    if ct == ColType::Utf8 {
        if matches!(excl, DictExclusionFilter::NeqInt(_)) {
            return Ok(false);
        }
        for part in &desc.parts {
            match part.dict(col)? {
                Some(d) if string_dict_has_stats(d) => {}
                _ => return Ok(false),
            }
        }
        Ok(true)
    } else {
        if !matches!(
            ct,
            ColType::I16 | ColType::I32 | ColType::I64 | ColType::Date32 | ColType::TsMicro
        ) || matches!(excl, DictExclusionFilter::NeqUtf8(_))
        {
            return Ok(false);
        }
        for part in &desc.parts {
            if part
                .int_dict(col)?
                .filter(|d| d.has_code_counts())
                .is_none()
            {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

pub(super) fn can_count_distinct_int_dict(desc: &TableDesc, col: usize) -> Result<bool, String> {
    for part in &desc.parts {
        if part.int_dict(col)?.is_none() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Target values (summed over parts) per [`count_distinct_int_dict`] range.
const DISTINCT_RANGE_VALUES: usize = 1 << 14;

/// First code of `d` whose value is `>= v`, reading one value block through the block
/// cache (nothing pinned).
fn int_lower_bound(d: &IntDictionary, v: i64) -> Result<u32, String> {
    Ok(match d.search_unpinned(v)? {
        Ok(c) | Err(c) => c,
    })
}

/// Values of codes `range` of `d` appended to `out` (blocks through the block cache).
fn int_values(d: &IntDictionary, range: Range<u32>, out: &mut Vec<i64>) -> Result<(), String> {
    if range.is_empty() {
        return Ok(());
    }
    for b in d.block_of(range.start)..=d.block_of(range.end - 1) {
        let codes = d.block_codes(b);
        let blk = d.load_block(b)?;
        let vals = blk.as_chunks::<8>().0;
        let lo = range.start.max(codes.start) - codes.start;
        let hi = range.end.min(codes.end) - codes.start;
        let slice = vals
            .get(lo as usize..hi as usize)
            .ok_or("integer dictionary block shorter than its codes")?;
        out.extend(slice.iter().map(|c| i64::from_le_bytes(*c)));
    }
    Ok(())
}

/// Unfiltered `COUNT(DISTINCT col)` from integer dictionaries alone: every entry occurs
/// (non-NULL) in its part, so one part answers with its length and several parts are
/// split into value ranges (at block first values) whose distinct counts add up, merged
/// in parallel. `None` unless every part stores `col` as an integer dictionary.
pub(super) fn count_distinct_int_dict(
    desc: &TableDesc,
    col: usize,
    workers: usize,
) -> Result<Option<u64>, String> {
    let mut dicts: Vec<Arc<IntDictionary>> = Vec::with_capacity(desc.parts.len());
    for part in &desc.parts {
        match part.int_dict(col)? {
            Some(d) if d.len() > 0 => dicts.push(d.clone()),
            Some(_) => {}
            None => return Ok(None),
        }
    }
    if dicts.len() <= 1 {
        return Ok(Some(dicts.first().map_or(0, |d| d.len() as u64)));
    }
    let mut firsts: Vec<i64> = dicts
        .iter()
        .flat_map(|d| (0..d.num_blocks()).map(move |b| d.block_first_value(b)))
        .collect();
    firsts.sort_unstable();
    firsts.dedup();
    let entries: usize = dicts.iter().map(|d| d.len()).sum();
    let ranges = (entries / DISTINCT_RANGE_VALUES)
        .max(workers * 4)
        .clamp(1, firsts.len() + 1);
    let mut splits: Vec<i64> = (1..ranges)
        .map(|i| firsts[i * firsts.len() / ranges])
        .collect();
    splits.dedup();
    // `bounds[d][i]..bounds[d][i + 1]`: codes of dictionary `d` in value range `i`.
    let next = AtomicUsize::new(0);
    let mut bounds: Vec<(usize, Vec<u32>)> = run_parallel(workers.min(dicts.len()), |_| {
        let mut out = Vec::new();
        loop {
            let di = next.fetch_add(1, AtomOrd::Relaxed);
            let Some(d) = dicts.get(di) else {
                break;
            };
            let mut b = Vec::with_capacity(splits.len() + 2);
            b.push(0);
            for &s in &splits {
                b.push(int_lower_bound(d, s)?);
            }
            b.push(d.len() as u32);
            out.push((di, b));
        }
        Ok::<_, String>(out)
    })
    .into_iter()
    .collect::<Result<Vec<_>, _>>()?
    .into_iter()
    .flatten()
    .collect();
    bounds.sort_unstable_by_key(|(di, _)| *di);
    let next = AtomicUsize::new(0);
    let partial: Vec<Result<u64, String>> =
        run_parallel(workers.min(splits.len() + 1).max(1), |_| {
            let mut sum = 0u64;
            let mut vals = Vec::new();
            loop {
                let i = next.fetch_add(1, AtomOrd::Relaxed);
                if i > splits.len() {
                    break;
                }
                vals.clear();
                for ((_, b), d) in bounds.iter().zip(&dicts) {
                    int_values(d, b[i]..b[i + 1], &mut vals)?;
                }
                vals.sort_unstable();
                vals.dedup();
                sum += vals.len() as u64;
            }
            Ok(sum)
        });
    partial.into_iter().sum::<Result<u64, String>>().map(Some)
}

/// `n` copies of `kv` as an Arrow array of column type `ct`.
fn repeated_array(ct: ColType, kv: &KeyValue, n: usize) -> Result<ArrayRef, String> {
    Ok(match (ct, kv) {
        (ColType::Bool, KeyValue::Bool(v)) => Arc::new(BooleanArray::from(vec![*v; n])),
        (ColType::I16, KeyValue::I16(v)) => Arc::new(Int16Array::from(vec![*v; n])),
        (ColType::I32, KeyValue::I32(v)) => Arc::new(Int32Array::from(vec![*v; n])),
        (ColType::I64, KeyValue::I64(v)) => Arc::new(Int64Array::from(vec![*v; n])),
        (ColType::Date32, KeyValue::Date32(v)) => Arc::new(Date32Array::from(vec![*v; n])),
        (ColType::TsMicro, KeyValue::TsMicro(v)) => {
            Arc::new(TimestampMicrosecondArray::from(vec![*v; n]))
        }
        (ColType::Utf8, KeyValue::Utf8(s)) => Arc::new(StringArray::from(vec![s.as_str(); n])),
        _ => return Err(format!("cannot build a {ct:?} column from {kv:?}")),
    })
}

/// Most rows [`scan_order_by_dict`] emits (`LIMIT + OFFSET`).
const MAX_ORDERED_ROWS: usize = 10_000;

/// One part's sorted dictionary walked from one end, with each value's row count.
struct DictWalk<'d> {
    cursor: DictBlockCursor<'d>,
    counts: CountCursor<'d, StringDictionary>,
    /// Next code to visit (ascending) or one past it (descending).
    next: u32,
    len: u32,
    descending: bool,
    skip: Option<u32>,
}

impl<'d> DictWalk<'d> {
    fn new(dict: &'d StringDictionary, descending: bool, skip: Option<u32>) -> Self {
        let len = dict.len() as u32;
        Self {
            cursor: DictBlockCursor::new(dict),
            counts: CountCursor::new(dict),
            next: if descending { len } else { 0 },
            len,
            descending,
            skip,
        }
    }

    /// The next value with rows, and its row count.
    fn advance(&mut self) -> Result<Option<(Vec<u8>, u64)>, String> {
        loop {
            let code = if self.descending {
                let Some(c) = self.next.checked_sub(1) else {
                    return Ok(None);
                };
                self.next = c;
                c
            } else {
                if self.next >= self.len {
                    return Ok(None);
                }
                self.next += 1;
                self.next - 1
            };
            if Some(code) == self.skip {
                continue;
            }
            let n = u64::from(self.counts.count(code)?);
            if n > 0 {
                return Ok(Some((self.cursor.get(code)?.to_vec(), n)));
            }
        }
    }
}

/// A part's next value in the k-way merge of [`scan_order_by_dict`]; the heap root is the
/// next value in output order.
struct Head {
    key: Vec<u8>,
    rows: u64,
    part: usize,
    descending: bool,
}

impl PartialEq for Head {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == std::cmp::Ordering::Equal
    }
}

impl Eq for Head {}

impl PartialOrd for Head {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Head {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        let by_key = if self.descending {
            self.key.cmp(&other.key)
        } else {
            other.key.cmp(&self.key)
        };
        by_key.then(other.part.cmp(&self.part))
    }
}

/// `SELECT col [, col ..] FROM t [WHERE col <> ''] ORDER BY col [ASC | DESC] LIMIT l
/// [OFFSET o]` (`l + o <= 10,000`) from sorted dictionaries with per-code counts: each
/// part's dictionary is walked from the requested end and merged across parts, every value
/// emitted as many times as it occurs, NULLs (counted from the totals) placed first or last.
/// No `.bin` reads; only the dictionary blocks holding output values (and their counts)
/// are read. `None` unless every part stores `col` that way.
pub(super) fn scan_order_by_dict(
    desc: &TableDesc,
    filter: Option<&NativePred>,
    projections: &[(usize, String)],
    order_by: &[OrderKeySpec],
    limit: Option<usize>,
    offset: usize,
) -> Result<Option<Vec<Value>>, String> {
    if !crate::dict_code_counts_enabled() {
        return Ok(None);
    }
    let (Some(&(col, _)), Some(spec), Some(limit)) = (projections.first(), order_by.first(), limit)
    else {
        return Ok(None);
    };
    let want = limit.saturating_add(offset);
    if want > MAX_ORDERED_ROWS
        || projections.iter().any(|(c, _)| *c != col)
        || order_by.iter().any(|o| o.col != col)
    {
        return Ok(None);
    }
    let (exclude_nulls, excluded_lit) = match classify_dict_exclusion(filter, col) {
        Some(DictExclusionFilter::All) => (false, None),
        Some(DictExclusionFilter::NotNull) => (true, None),
        Some(DictExclusionFilter::NeqUtf8(lit)) => (true, Some(lit)),
        _ => return Ok(None),
    };
    if !matches!(
        ColType::from_arrow(desc.schema.field(col).data_type()),
        Ok(ColType::Utf8)
    ) {
        return Ok(None);
    }
    let mut dicts: Vec<&StringDictionary> = Vec::with_capacity(desc.parts.len());
    let mut nulls = 0u64;
    for part in &desc.parts {
        let rows = part.meta().row_count;
        if rows == 0 {
            continue;
        }
        let Some(d) = part
            .dict(col)?
            .filter(|d| d.is_sorted() && d.has_code_counts())
        else {
            return Ok(None);
        };
        let non_null = d.total_code_rows().ok_or("dictionary without row counts")?;
        nulls += rows.saturating_sub(non_null);
        dicts.push(&**d);
    }
    if exclude_nulls {
        nulls = 0;
    }
    let mut runs: Vec<(Option<Vec<u8>>, u64)> = Vec::new();
    let mut have = 0u64;
    let want = want as u64;
    if spec.nulls_first && nulls > 0 {
        runs.push((None, nulls));
        have += nulls;
    }
    let mut walks: Vec<DictWalk<'_>> = Vec::with_capacity(dicts.len());
    for d in &dicts {
        let skip = match excluded_lit {
            None => None,
            Some(b"") => d.empty_code(),
            Some(lit) => d.try_binary_search(lit)?.ok(),
        };
        walks.push(DictWalk::new(d, spec.descending, skip));
    }
    let mut heap = BinaryHeap::with_capacity(walks.len());
    for (part, w) in walks.iter_mut().enumerate() {
        if have >= want {
            break;
        }
        if let Some((key, rows)) = w.advance()? {
            heap.push(Head {
                key,
                rows,
                part,
                descending: spec.descending,
            });
        }
    }
    while have < want {
        let Some(head) = heap.pop() else {
            break;
        };
        have += head.rows;
        if let Some((key, rows)) = walks[head.part].advance()? {
            heap.push(Head {
                key,
                rows,
                part: head.part,
                descending: spec.descending,
            });
        }
        runs.push((Some(head.key), head.rows));
    }
    if !spec.nulls_first && nulls > 0 && have < want {
        runs.push((None, nulls));
    }
    // The window `offset .. offset + limit` of the runs, expanded.
    let mut vals: Vec<Option<String>> = Vec::with_capacity(limit);
    let mut skip = offset as u64;
    for (key, rows) in runs {
        if vals.len() >= limit {
            break;
        }
        let drop = skip.min(rows);
        skip -= drop;
        let n = ((rows - drop) as usize).min(limit - vals.len());
        if n == 0 {
            continue;
        }
        let v = match key {
            Some(b) => Some(String::from_utf8(b).map_err(|_| "invalid UTF-8 in dictionary")?),
            None => None,
        };
        vals.extend(std::iter::repeat_n(v, n));
    }
    if vals.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let array: ArrayRef = Arc::new(StringArray::from(vals));
    let dt = desc.schema.field(col).data_type().clone();
    let fields: Vec<Field> = projections
        .iter()
        .map(|(_, name)| Field::new(name, dt.clone(), true))
        .collect();
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        vec![array; projections.len()],
    )
    .map_err(|e| format!("build RecordBatch: {e}"))?;
    serialize_batch_to_json(&batch).map(Some)
}

/// `SELECT col FROM t WHERE col = const [ORDER BY col] [LIMIT / OFFSET]` from dictionary
/// counts: per part one sorted-dictionary search and one stored count, then the constant
/// emitted that many times (no `.bin` reads). `None` unless every part stores `col` as a
/// sorted dictionary with per-code counts.
pub(super) fn scan_eq_from_code_counts(
    desc: &TableDesc,
    filter: Option<&NativePred>,
    projections: &[(usize, String)],
    order_by: &[OrderKeySpec],
    limit: Option<usize>,
    offset: usize,
) -> Result<Option<Vec<Value>>, String> {
    if !crate::dict_code_counts_enabled() {
        return Ok(None);
    }
    let (
        [(col, name)],
        Some(NativePred::Cmp {
            col: fc,
            op: CmpOp::Eq,
            val,
        }),
    ) = (projections, filter)
    else {
        return Ok(None);
    };
    let col = *col;
    if *fc != col || order_by.iter().any(|o| o.col != col) {
        return Ok(None);
    }
    let Ok(ct) = ColType::from_arrow(desc.schema.field(col).data_type()) else {
        return Ok(None);
    };
    let mut total = 0u64;
    let mut found: Option<KeyValue> = None;
    if ct == ColType::Utf8 {
        let KeyValue::Utf8(target) = val else {
            return Ok(None);
        };
        let key = target.as_bytes().to_vec();
        for part in &desc.parts {
            let Some(d) = part
                .dict(col)?
                .filter(|d| d.is_sorted() && d.has_code_counts())
            else {
                return Ok(None);
            };
            if let Some(code) = d.code_of(&key)? {
                total += CountCursor::new(&**d).count(code)? as u64;
            }
        }
        found = Some(KeyValue::Utf8(target.clone()));
    } else {
        if !matches!(
            ct,
            ColType::I16 | ColType::I32 | ColType::I64 | ColType::Date32 | ColType::TsMicro
        ) {
            return Ok(None);
        }
        let Some(v) = val.to_raw_i64() else {
            return Ok(None);
        };
        for part in &desc.parts {
            let Some(d) = part.int_dict(col)?.filter(|d| d.has_code_counts()) else {
                return Ok(None);
            };
            if let Some(code) = d.code_of(&v)? {
                total += CountCursor::new(&**d).count(code)? as u64;
                // A stored value fits the column type, so the typed key is exact.
                found = Some(i64_to_typed_kv(Some(v), ct, 0));
            }
        }
    }
    let avail = total.saturating_sub(offset as u64);
    let n = match limit {
        Some(l) => avail.min(l as u64),
        None => avail,
    };
    if n > MAX_RESULT_ROWS as u64 {
        return Err("prototype output limit is 10000 rows; use aggregation or LIMIT".into());
    }
    let n = n as usize;
    let Some(kv) = found.filter(|_| n > 0) else {
        return Ok(Some(Vec::new()));
    };
    let dt = desc.schema.field(col).data_type().clone();
    let schema = Arc::new(Schema::new(vec![Field::new(name, dt, true)]));
    let batch = RecordBatch::try_new(schema, vec![repeated_array(ct, &kv, n)?])
        .map_err(|e| format!("build RecordBatch: {e}"))?;
    serialize_batch_to_json(&batch).map(Some)
}

pub(super) fn can_scan_eq_from_code_counts(
    desc: &TableDesc,
    filter: Option<&NativePred>,
    projections: &[(usize, String)],
    order_by: &[OrderKeySpec],
) -> Result<bool, String> {
    if !crate::dict_code_counts_enabled() {
        return Ok(false);
    }
    let (
        [(col, _)],
        Some(NativePred::Cmp {
            col: fc,
            op: CmpOp::Eq,
            val,
        }),
    ) = (projections, filter)
    else {
        return Ok(false);
    };
    let col = *col;
    if *fc != col || order_by.iter().any(|o| o.col != col) {
        return Ok(false);
    }
    let Ok(ct) = ColType::from_arrow(desc.schema.field(col).data_type()) else {
        return Ok(false);
    };
    if ct == ColType::Utf8 {
        if !matches!(val, KeyValue::Utf8(_)) {
            return Ok(false);
        }
        for part in &desc.parts {
            if part
                .dict(col)?
                .filter(|d| d.is_sorted() && d.has_code_counts())
                .is_none()
            {
                return Ok(false);
            }
        }
        Ok(true)
    } else {
        if !matches!(
            ct,
            ColType::I16 | ColType::I32 | ColType::I64 | ColType::Date32 | ColType::TsMicro
        ) || val.to_raw_i64().is_none()
        {
            return Ok(false);
        }
        for part in &desc.parts {
            if part
                .int_dict(col)?
                .filter(|d| d.has_code_counts())
                .is_none()
            {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

pub(super) fn can_scan_order_by_dict(
    desc: &TableDesc,
    filter: Option<&NativePred>,
    projections: &[(usize, String)],
    order_by: &[OrderKeySpec],
    limit: Option<usize>,
    offset: usize,
) -> Result<bool, String> {
    if !crate::dict_code_counts_enabled() {
        return Ok(false);
    }
    let (Some(&(col, _)), Some(_spec), Some(limit)) =
        (projections.first(), order_by.first(), limit)
    else {
        return Ok(false);
    };
    let want = limit.saturating_add(offset);
    if want > MAX_ORDERED_ROWS
        || projections.iter().any(|(c, _)| *c != col)
        || order_by.iter().any(|o| o.col != col)
    {
        return Ok(false);
    }
    if !matches!(
        classify_dict_exclusion(filter, col),
        Some(
            DictExclusionFilter::All
                | DictExclusionFilter::NotNull
                | DictExclusionFilter::NeqUtf8(_)
        )
    ) {
        return Ok(false);
    }
    if !matches!(
        ColType::from_arrow(desc.schema.field(col).data_type()),
        Ok(ColType::Utf8)
    ) {
        return Ok(false);
    }
    for part in &desc.parts {
        if part.meta().row_count == 0 {
            continue;
        }
        if part
            .dict(col)?
            .filter(|d| d.is_sorted() && d.has_code_counts())
            .is_none()
        {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use crate::exec::{
        test_util::{assert_topk, Col, Rng, TestTable},
        try_execute_native,
    };

    /// Skewed draw in `0..n`: small values are much more frequent.
    fn skewed(rng: &mut Rng, n: u64) -> u64 {
        let a = rng.below(n);
        rng.below(a + 1)
    }

    /// Columns `s` (string with ~1/5 empty), `u` (wide i64), `k` (i32); part `p` shifts the
    /// distribution so per-part top lists differ.
    fn parts(n_parts: usize, rows: usize, seed: u64) -> Vec<Vec<Col>> {
        let mut rng = Rng(seed);
        (0..n_parts)
            .map(|p| {
                let (mut s, mut u, mut k) = (Vec::new(), Vec::new(), Vec::new());
                for _ in 0..rows {
                    let x = skewed(&mut rng, 30_000) + p as u64 * 37;
                    s.push(if rng.below(5) == 0 {
                        String::new()
                    } else {
                        format!("v{x}")
                    });
                    let y = skewed(&mut rng, 20_000) + p as u64 * 7_000;
                    u.push((y as i64 - 9_000) * 1_000_003);
                    k.push(skewed(&mut rng, 500) as i32 - 100);
                }
                vec![Col::Str(s), Col::I64(u), Col::I32(k)]
            })
            .collect()
    }

    fn table(parts: &[Vec<Col>]) -> TestTable {
        let t = TestTable::new(&["s", "u", "k"], parts.to_vec());
        for p in &t.desc.parts {
            assert!(p.dict(0).unwrap().unwrap().has_code_counts());
            assert!(p.int_dict(1).unwrap().is_some(), "u is IntDict");
            assert!(p.int_dict(2).unwrap().is_some(), "k is IntDict");
        }
        t
    }

    fn strs(parts: &[Vec<Col>]) -> Vec<String> {
        parts
            .iter()
            .flat_map(|c| match &c[0] {
                Col::Str(v) => v.clone(),
                _ => unreachable!(),
            })
            .collect()
    }

    fn ints(parts: &[Vec<Col>], col: usize) -> Vec<i64> {
        parts
            .iter()
            .flat_map(|c| match &c[col] {
                Col::I64(v) => v.clone(),
                Col::I32(v) => v.iter().map(|&x| x as i64).collect(),
                _ => unreachable!(),
            })
            .collect()
    }

    fn counts<K: std::hash::Hash + Eq + Clone>(vals: &[K]) -> HashMap<K, u64> {
        let mut m = HashMap::new();
        for v in vals {
            *m.entry(v.clone()).or_insert(0) += 1;
        }
        m
    }

    #[test]
    fn count_distinct_int_dict_one_and_many_parts() {
        for n_parts in [1, 3] {
            let p = parts(n_parts, 80_000, 7 + n_parts as u64);
            let t = table(&p);
            for (col, name) in [(1, "u"), (2, "k")] {
                let want = ints(&p, col).into_iter().collect::<HashSet<_>>().len() as u64;
                let sql = format!("SELECT COUNT(DISTINCT {name}) AS d FROM t");
                for workers in [1, 4] {
                    assert_eq!(
                        t.run(&sql, workers)[0]["d"].as_u64(),
                        Some(want),
                        "{n_parts} parts, {name}"
                    );
                }
            }
        }
    }

    #[test]
    fn header_topk_strings_match_brute_force() {
        for n_parts in [1, 3] {
            let p = parts(n_parts, 40_000, 21 + n_parts as u64);
            let t = table(&p);
            let rows = strs(&p);
            let all = counts(&rows);
            let mut nonempty = all.clone();
            nonempty.remove("");
            let key = |r: &serde_json::Value| r["s"].as_str().unwrap().to_string();
            for workers in [1, 4] {
                for limit in [1, 10, 100, 5_000] {
                    let got = t.run(
                        &format!(
                            "SELECT s, COUNT(*) AS c FROM t GROUP BY s ORDER BY c DESC LIMIT {limit}"
                        ),
                        workers,
                    );
                    assert_topk(&got, &all, limit, "c", key);
                    let got = t.run(
                        &format!(
                            "SELECT s, COUNT(*) AS c FROM t WHERE s <> '' GROUP BY s ORDER BY c DESC LIMIT {limit}"
                        ),
                        workers,
                    );
                    assert_topk(&got, &nonempty, limit, "c", key);
                }
                // HAVING drops groups below the bound, even when fewer than k remain.
                let got = t.run(
                    "SELECT s, COUNT(*) AS c FROM t WHERE s <> '' GROUP BY s \
                     HAVING COUNT(*) > 200 ORDER BY c DESC LIMIT 1000",
                    workers,
                );
                let mut big = nonempty.clone();
                big.retain(|_, c| *c > 200);
                assert!(big.len() < 1000);
                assert_topk(&got, &big, 1000, "c", key);
                // Ties are ordered by value: identical across worker counts.
                let sql = "SELECT s, COUNT(*) AS c FROM t GROUP BY s ORDER BY c DESC LIMIT 50";
                assert_eq!(t.run(sql, 1), t.run(sql, 4));
            }
        }
    }

    #[test]
    fn header_topk_ints_with_add_const_match_brute_force() {
        for n_parts in [1, 3] {
            let p = parts(n_parts, 40_000, 31 + n_parts as u64);
            let t = table(&p);
            for (col, name) in [(1, "u"), (2, "k")] {
                let want = counts(&ints(&p, col));
                let key = |r: &serde_json::Value| r[name].as_i64().unwrap();
                for workers in [1, 4] {
                    for limit in [1, 10, 300] {
                        let got = t.run(
                            &format!(
                                "SELECT {name}, COUNT(*) AS c FROM t GROUP BY {name} \
                                 ORDER BY c DESC LIMIT {limit}"
                            ),
                            workers,
                        );
                        assert_topk(&got, &want, limit, "c", key);
                        let got = t.run(
                            &format!(
                                "SELECT {name}, {name} - 3 AS m, COUNT(*) AS c FROM t \
                                 GROUP BY {name}, {name} - 3 ORDER BY c DESC LIMIT {limit}"
                            ),
                            workers,
                        );
                        assert_topk(&got, &want, limit, "c", key);
                        for r in &got {
                            assert_eq!(r["m"].as_i64(), Some(key(r) - 3));
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn header_topk_add_const_overflow_is_an_error() {
        let mut v: Vec<i64> = (0..4_000).map(|i| i % 50).collect();
        v[17] = i64::MAX;
        let t = TestTable::new(&["u"], vec![vec![Col::I64(v)]]);
        assert!(t.desc.parts[0].int_dict(0).unwrap().is_some());
        let sql = "SELECT u, u + 1 AS m, COUNT(*) AS c FROM t GROUP BY u, u + 1 \
                   ORDER BY c DESC LIMIT 5";
        assert!(try_execute_native(sql, &t.desc, 4, crate::dialect::SqlDialect::Postgres).is_err());
        // No overflow below the maximum: answered.
        let sql = "SELECT u, u - 1 AS m, COUNT(*) AS c FROM t GROUP BY u, u - 1 \
                   ORDER BY c DESC LIMIT 5";
        assert_eq!(t.run(sql, 4).len(), 5);
    }

    #[test]
    fn select_eq_const_from_code_counts() {
        let p = parts(3, 20_000, 41);
        let t = table(&p);
        let us = ints(&p, 1);
        let ss = strs(&p);
        let u_hot: i64 = counts(&us)
            .into_iter()
            .max_by_key(|&(k, c)| (c, k))
            .unwrap()
            .0;
        let mut sc = counts(&ss);
        sc.remove("");
        let s_hot = sc
            .into_iter()
            .max_by_key(|(k, c)| (*c, k.clone()))
            .unwrap()
            .0;
        let n_u = us.iter().filter(|&&x| x == u_hot).count();
        let n_s = ss.iter().filter(|x| **x == s_hot).count();
        assert!(n_u > 3 && n_s > 3);
        for (sql, want, val) in [
            (
                format!("SELECT u FROM t WHERE u = {u_hot}"),
                n_u,
                serde_json::json!(u_hot),
            ),
            (
                format!("SELECT u FROM t WHERE u = {u_hot} ORDER BY u LIMIT 3 OFFSET 1"),
                3,
                serde_json::json!(u_hot),
            ),
            (
                format!(
                    "SELECT u FROM t WHERE u = {u_hot} LIMIT 10 OFFSET {}",
                    n_u - 2
                ),
                2,
                serde_json::json!(u_hot),
            ),
            (
                "SELECT u FROM t WHERE u = 1".into(),
                0,
                serde_json::json!(1),
            ),
            (
                format!("SELECT s FROM t WHERE s = '{s_hot}'"),
                n_s,
                serde_json::json!(s_hot),
            ),
            (
                format!("SELECT s FROM t WHERE s = '{s_hot}' LIMIT 2"),
                2,
                serde_json::json!(s_hot),
            ),
            (
                "SELECT s FROM t WHERE s = 'absent'".into(),
                0,
                serde_json::json!("absent"),
            ),
        ] {
            let got = t.run(&sql, 4);
            assert_eq!(got.len(), want, "{sql}");
            let name = if sql.starts_with("SELECT u") {
                "u"
            } else {
                "s"
            };
            assert!(got.iter().all(|r| r[name] == val), "{sql}");
        }
    }

    /// `SELECT s FROM t [WHERE s <> ''] ORDER BY s [DESC] LIMIT l OFFSET o` from sorted
    /// dictionaries: one and several parts, values repeated across dictionary blocks and
    /// parts, NULLs first or last; equal to a brute-force sort.
    #[test]
    fn order_by_dict_matches_brute_force() {
        use crate::exec::{plan::NativePlanKind, test_util::Col::StrN};

        for n_parts in [1usize, 3] {
            let mut rng = Rng(51 + n_parts as u64);
            let mut all: Vec<Option<String>> = Vec::new();
            let mut cols = Vec::new();
            for p in 0..n_parts {
                let v: Vec<Option<String>> = (0..30_000)
                    .map(|_| match rng.below(20) {
                        0 => None,
                        1 | 2 => Some(String::new()),
                        // Over 4,096 distinct values: several dictionary blocks.
                        _ => Some(format!("k{:05}", skewed(&mut rng, 9_000) + p as u64 * 11)),
                    })
                    .collect();
                all.extend(v.iter().cloned());
                cols.push(vec![StrN(v)]);
            }
            let t = TestTable::new(&["s"], cols);
            for p in &t.desc.parts {
                let d = p.dict(0).unwrap().unwrap();
                assert!(d.is_sorted() && d.has_code_counts() && d.num_blocks() > 1);
            }
            for (dir, nonempty) in [("", false), (" DESC", false), ("", true), (" DESC", true)] {
                let mut want: Vec<Option<String>> = all
                    .iter()
                    .filter(|v| !nonempty || v.as_deref().is_some_and(|s| !s.is_empty()))
                    .cloned()
                    .collect();
                // Postgres defaults: NULLS LAST ascending, NULLS FIRST descending.
                want.sort_by(|a, b| match (a, b) {
                    (None, None) => std::cmp::Ordering::Equal,
                    (None, _) => std::cmp::Ordering::Greater,
                    (_, None) => std::cmp::Ordering::Less,
                    (Some(x), Some(y)) => x.as_bytes().cmp(y.as_bytes()),
                });
                if dir == " DESC" {
                    want.reverse();
                }
                let filter = if nonempty { " WHERE s <> ''" } else { "" };
                for (limit, offset) in [(10usize, 0usize), (25, 3_000), (1_000, 7), (5, 9_995)] {
                    let sql = format!(
                        "SELECT s FROM t{filter} ORDER BY s{dir} LIMIT {limit} OFFSET {offset}"
                    );
                    let plan = crate::exec::plan::try_lower_sql(&sql, "t", &t.desc.schema)
                        .expect("lowered");
                    let NativePlanKind::ScanSelect {
                        projections,
                        order_by,
                        limit: l,
                        offset: o,
                    } = &plan.kind
                    else {
                        panic!("not a scan: {sql}");
                    };
                    let fast = super::scan_order_by_dict(
                        &t.desc,
                        plan.filter.as_ref(),
                        projections,
                        order_by,
                        *l,
                        *o,
                    )
                    .unwrap()
                    .expect("fast path");
                    let expect: Vec<Option<String>> =
                        want.iter().skip(offset).take(limit).cloned().collect();
                    let got: Vec<Option<String>> = fast
                        .iter()
                        .map(|r| r["s"].as_str().map(str::to_string))
                        .collect();
                    assert_eq!(got, expect, "{n_parts} parts: {sql}");
                    assert_eq!(t.run(&sql, 4), fast, "{sql}");
                }
            }
            // Two projections of the column.
            let got = t.run("SELECT s AS a, s AS b FROM t ORDER BY s LIMIT 3", 4);
            assert_eq!(got.len(), 3);
            assert!(got.iter().all(|r| r["a"] == r["b"]));
        }
        // A window past the last row, and NULLs filling the window.
        let v: Vec<Option<String>> = (0..100)
            .map(|i| (i % 3 != 0).then(|| format!("v{}", i % 7)))
            .collect();
        let t = TestTable::new(&["s"], vec![vec![StrN(v.clone())]]);
        assert!(t
            .run("SELECT s FROM t ORDER BY s LIMIT 10 OFFSET 200", 4)
            .is_empty());
        let got = t.run("SELECT s FROM t ORDER BY s DESC LIMIT 5 OFFSET 30", 4);
        let nulls = v.iter().filter(|x| x.is_none()).count();
        assert_eq!(nulls, 34);
        assert!(got.iter().take(4).all(|r| r["s"].is_null()));
        assert!(!got[4]["s"].is_null());
    }
}
