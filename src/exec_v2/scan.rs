//! Shared scan and selection primitives for the specialized `GROUP BY` executors.
//!
//! - [`scan_chunks`] / [`selection`]: parallel per-granule folds with per-part ordered
//!   filter conjuncts;
//! - [`slices_by_part`] / [`par_map`]: work partitioning and ordered parallel maps;
//! - [`fill_i64`] / [`gather_i64`]: NULL-free integer granule decoding;
//! - [`top_k`] / [`kth_largest`] / [`having_min_count`]: bounded ranking helpers;
//! - [`fixed_zone_maps`] / [`const_granule_i64`]: zone-map skips of constant granules.

use std::{
    cmp::Reverse,
    collections::{BTreeMap, BinaryHeap},
    sync::{
        atomic::{AtomicUsize, Ordering as AtomOrd},
        Mutex,
    },
};

use crate::{
    exec_v2::{
        eval_conjuncts_on_granule,
        filter::{pred_cost, split_conjuncts, Selection},
        group_by::PartCursorPool,
        plan::{HavingPred, NativePred},
        pool::run_parallel,
    },
    format_v2::{
        index::{ColumnZoneMaps, FixedZoneMap},
        raw::RawGranule,
        reader::PartReader,
    },
    provider_v2::V2TableDesc,
};

/// Filter conjuncts ordered for `part`.
fn ordered_preds<'f>(filter: Option<&'f NativePred>, part: &PartReader) -> Vec<&'f NativePred> {
    let mut preds = Vec::new();
    if let Some(f) = filter {
        split_conjuncts(f, &mut preds);
        preds.sort_by_key(|p| pred_cost(p, part));
    }
    preds
}

/// Run `f(state, part index, part, granule, cursors, preds)` over every granule of every
/// chunk on up to `workers` threads, each thread folding into its own state from `init`.
pub(super) fn scan_chunks<S: Send>(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    workers: usize,
    init: impl Fn() -> S + Sync,
    f: impl Fn(
            &mut S,
            usize,
            &PartReader,
            usize,
            &mut PartCursorPool,
            &[&NativePred],
        ) -> Result<(), String>
        + Sync,
) -> Result<Vec<S>, String> {
    let next = AtomicUsize::new(0);
    let first_err: Mutex<Option<String>> = Mutex::new(None);
    let states = run_parallel(workers.min(chunks.len()).max(1), |_| {
        let mut state = init();
        let mut pool = PartCursorPool::new();
        let mut cur_part = None;
        let mut preds = Vec::new();
        loop {
            let i = next.fetch_add(1, AtomOrd::Relaxed);
            let Some((p, granules)) = chunks.get(i) else {
                break;
            };
            let part = &desc.parts[*p];
            if cur_part != Some(*p) {
                cur_part = Some(*p);
                pool.clear();
                preds = ordered_preds(filter, part);
            }
            if let Err(e) = granules
                .iter()
                .try_for_each(|&g| f(&mut state, *p, part, g, &mut pool, &preds))
            {
                first_err.lock().unwrap().get_or_insert(e);
                next.store(chunks.len(), AtomOrd::Relaxed);
                break;
            }
        }
        state
    });
    match first_err.into_inner().unwrap() {
        Some(e) => Err(e),
        None => Ok(states),
    }
}

/// Rows of granule `g` passing `preds` (all rows when there are none).
pub(super) fn selection(
    part: &PartReader,
    pool: &mut PartCursorPool,
    g: usize,
    rows: usize,
    preds: &[&NativePred],
) -> Result<Selection, String> {
    if preds.is_empty() {
        Ok(Selection::All)
    } else {
        eval_conjuncts_on_granule(part, &mut pool.cursors, g, rows, preds)
    }
}

/// Granules of one part scanned as a unit.
pub(super) struct PartSlice {
    pub(super) part: usize,
    pub(super) granules: Vec<usize>,
}

/// Group `chunks` by part and split each part into at most `per_part(parts)` contiguous
/// slices, largest first.
pub(super) fn slices_by_part(
    chunks: &[(usize, Vec<usize>)],
    per_part: impl Fn(usize) -> usize,
) -> Vec<PartSlice> {
    let mut by_part: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    for (p, gs) in chunks {
        by_part.entry(*p).or_default().extend_from_slice(gs);
    }
    let per_part = per_part(by_part.len()).max(1);
    let mut out = Vec::new();
    for (part, gs) in by_part {
        let step = gs.len().div_ceil(per_part).max(1);
        out.extend(gs.chunks(step).map(|piece| PartSlice {
            part,
            granules: piece.to_vec(),
        }));
    }
    // Largest first so the parallel tail stays short.
    out.sort_by_key(|s| Reverse(s.granules.len()));
    out
}

/// `f(item)` for every item on up to `workers` threads, in input order.
pub(super) fn par_map<I: Sync, T: Send>(
    items: &[I],
    workers: usize,
    f: impl Fn(&I) -> Result<T, String> + Sync,
) -> Result<Vec<T>, String> {
    let next = AtomicUsize::new(0);
    let done: Vec<Vec<(usize, Result<T, String>)>> =
        run_parallel(workers.min(items.len()).max(1), |_| {
            let mut out = Vec::new();
            loop {
                let i = next.fetch_add(1, AtomOrd::Relaxed);
                let Some(item) = items.get(i) else {
                    break;
                };
                let r = f(item);
                let failed = r.is_err();
                out.push((i, r));
                if failed {
                    break;
                }
            }
            out
        });
    let mut slots: Vec<Option<T>> = (0..items.len()).map(|_| None).collect();
    for (i, r) in done.into_iter().flatten() {
        slots[i] = Some(r?);
    }
    slots
        .into_iter()
        .map(|s| s.ok_or_else(|| "parallel task did not run".to_string()))
        .collect()
}

/// Integer values of a NULL-free fixed-width granule into `out`.
pub(super) fn fill_i64(raw: &RawGranule<'_>, rows: usize, out: &mut Vec<i64>) {
    out.clear();
    match raw {
        RawGranule::I16 {
            valid: None, bytes, ..
        } => out.extend(
            bytes.as_chunks::<2>().0[..rows]
                .iter()
                .map(|b| i16::from_le_bytes(*b) as i64),
        ),
        RawGranule::I32 {
            valid: None, bytes, ..
        }
        | RawGranule::Date32 {
            valid: None, bytes, ..
        } => out.extend(
            bytes.as_chunks::<4>().0[..rows]
                .iter()
                .map(|b| i32::from_le_bytes(*b) as i64),
        ),
        RawGranule::I64 {
            valid: None, bytes, ..
        }
        | RawGranule::TsMicro {
            valid: None, bytes, ..
        } => out.extend(
            bytes.as_chunks::<8>().0[..rows]
                .iter()
                .map(|b| i64::from_le_bytes(*b)),
        ),
        other => out.extend((0..rows).map(|r| other.get_i64(r).unwrap_or(0))),
    }
}

/// Integer values of a NULL-free granule at `rows` into `out` (cleared first).
pub(super) fn gather_i64(raw: &RawGranule<'_>, rows: &[u16], out: &mut Vec<i64>) {
    out.clear();
    let at = rows.iter().map(|&r| r as usize);
    match raw {
        RawGranule::I16 {
            valid: None, bytes, ..
        } => {
            let v = bytes.as_chunks::<2>().0;
            out.extend(at.map(|r| i16::from_le_bytes(v[r]) as i64));
        }
        RawGranule::I32 {
            valid: None, bytes, ..
        }
        | RawGranule::Date32 {
            valid: None, bytes, ..
        } => {
            let v = bytes.as_chunks::<4>().0;
            out.extend(at.map(|r| i32::from_le_bytes(v[r]) as i64));
        }
        RawGranule::I64 {
            valid: None, bytes, ..
        }
        | RawGranule::TsMicro {
            valid: None, bytes, ..
        } => {
            let v = bytes.as_chunks::<8>().0;
            out.extend(at.map(|r| i64::from_le_bytes(v[r])));
        }
        other => out.extend(at.map(|r| other.get_i64(r).unwrap_or(0))),
    }
}

/// Max-heap entry ordered by `value` only (the payload never takes part in comparisons).
struct ByValue<T>(u64, T);

impl<T> PartialEq for ByValue<T> {
    fn eq(&self, o: &Self) -> bool {
        self.0 == o.0
    }
}
impl<T> Eq for ByValue<T> {}
impl<T> PartialOrd for ByValue<T> {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl<T> Ord for ByValue<T> {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        self.0.cmp(&o.0)
    }
}

/// The `k` items with the largest values that are `>= min` (ties arbitrary), unordered.
pub(super) fn top_k<T>(
    items: impl IntoIterator<Item = (u64, T)>,
    k: usize,
    min: u64,
) -> Vec<(u64, T)> {
    let mut heap: BinaryHeap<Reverse<ByValue<T>>> = BinaryHeap::with_capacity(k.min(1024) + 1);
    for (v, t) in items {
        if v < min || k == 0 {
            continue;
        }
        if heap.len() < k {
            heap.push(Reverse(ByValue(v, t)));
        } else if heap.peek().is_some_and(|Reverse(w)| v > w.0) {
            heap.pop();
            heap.push(Reverse(ByValue(v, t)));
        }
    }
    heap.into_iter()
        .map(|Reverse(ByValue(v, t))| (v, t))
        .collect()
}

/// The `k`-th largest value among `values`, or 0 when there are fewer than `k`.
pub(super) fn kth_largest(mut values: Vec<u64>, k: usize) -> u64 {
    if k == 0 || values.len() < k {
        return 0;
    }
    let (_, kth, _) = values.select_nth_unstable_by(k - 1, |a, b| b.cmp(a));
    *kth
}

/// Smallest `COUNT(*)` a group needs to pass `HAVING` (at least 1: empty groups don't exist).
pub(super) fn having_min_count(having: Option<HavingPred>) -> u64 {
    match having {
        None => 1,
        Some(HavingPred::CountStarCmp {
            op: crate::exec_v2::plan::CmpOp::Gt,
            val,
        }) => val.saturating_add(1).max(1),
        Some(HavingPred::CountStarCmp {
            op: crate::exec_v2::plan::CmpOp::GtEq | crate::exec_v2::plan::CmpOp::Eq,
            val,
        }) => val.max(1),
        Some(HavingPred::CountStarCmp { .. }) => 1,
    }
}

/// `true` when `having` is `None` or a pure lower-bound `COUNT(*) > N` / `>= N` predicate
/// (so top-K pruning using `having_min_count` is exact).
pub(super) fn having_is_lower_bound_only(having: Option<HavingPred>) -> bool {
    matches!(
        having,
        None | Some(HavingPred::CountStarCmp {
            op: crate::exec_v2::plan::CmpOp::Gt | crate::exec_v2::plan::CmpOp::GtEq,
            ..
        })
    )
}

/// Fixed-width zone maps of `col` in `part` (`None` for string columns).
pub(super) fn fixed_zone_maps(
    part: &PartReader,
    col: usize,
) -> Result<Option<&[FixedZoneMap]>, String> {
    Ok(match part.zone_maps(col)? {
        ColumnZoneMaps::Fixed(v) => Some(v.as_slice()),
        ColumnZoneMaps::Utf8(_) => None,
    })
}

/// The value every row of granule `g` holds, when its zone map shows a NULL-free constant
/// (`min == max`): such a granule can be aggregated without decoding the column.
#[inline]
pub(super) fn const_granule_i64(zm: Option<&[FixedZoneMap]>, g: usize) -> Option<i64> {
    let m = zm?.get(g)?;
    (m.null_count == 0 && m.min_raw == m.max_raw).then(|| m.min_i64())
}
