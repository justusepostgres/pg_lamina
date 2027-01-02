//! Code-level execution on sorted dictionary string columns (`DictU16` / `DictU32`).
//!
//! Sorted per-part dictionaries make code order equal value order, so several queries can
//! run on integer codes and read only a handful of dictionary blocks:
//!
//! - [`count_codes`] / [`count_codes_lazy`]: per-part code histograms of the filtered
//!   rows with zero dictionary reads (shared by the string-key aggregations);
//! - [`count_star_from_code_counts`]: `COUNT(*)` with dictionary-string predicates,
//!   evaluated once per dictionary entry instead of once per row;
//! - [`count_distinct_dict`]: unfiltered `COUNT(DISTINCT str_col)` from the dictionaries
//!   alone (every entry occurs in its part), via a range-partitioned parallel k-way merge.
//!
//! Nothing here is cached across queries; all state is query-local.

use std::sync::{
    atomic::{AtomicUsize, Ordering as AtomOrd},
    Arc, Mutex,
};

use crate::{
    exec::{
        eval_conjuncts_on_granule,
        filter::{decode_col, is_dict_encoding, pred_cost, split_conjuncts, Selection},
        plan::{CmpOp, NativePred},
        pool::run_parallel,
        scan::slices_by_part,
    },
    format::{
        dict::{BlockCounts, DictBlock, DictBlockCursor},
        index::KeyValue,
        raw::{bit_is_set, RawBlockCursor, RawGranule},
        reader::StringDictionary,
        GRANULE_ROWS,
    },
    provider::TableDesc,
};

/// Every part's dictionary for `col`, if all parts encode it as a sorted dictionary whose
/// per-part row counts fit `u32` code counters.
pub(super) fn sorted_dicts(
    desc: &TableDesc,
    col: usize,
) -> Result<Option<Vec<Arc<StringDictionary>>>, String> {
    let mut out = Vec::with_capacity(desc.parts.len());
    for part in &desc.parts {
        if !is_dict_encoding(part.meta().columns[col].encoding)
            || part.meta().row_count > u32::MAX as u64
        {
            return Ok(None);
        }
        match part.dict(col)? {
            Some(d) if d.is_sorted() => out.push(d.clone()),
            _ => return Ok(None),
        }
    }
    Ok(Some(out))
}

/// Code counting costs O(dictionary) per scanned part on top of O(rows): worth it unless
/// the scan is selective (few surviving granules), where row hashing is cheaper.
pub(super) fn worth_code_counting(
    chunks: &[(usize, Vec<usize>)],
    dicts: &[Arc<StringDictionary>],
) -> bool {
    let scanned_rows: usize = chunks.iter().map(|(_, g)| g.len() * GRANULE_ROWS).sum();
    let mut scanned_parts: Vec<usize> = chunks.iter().map(|(p, _)| *p).collect();
    scanned_parts.sort_unstable();
    scanned_parts.dedup();
    let dict_entries: usize = scanned_parts.iter().map(|&p| dicts[p].len()).sum();
    scanned_rows >= dict_entries.saturating_mul(2)
}

/// Dictionaries at least this large get a bounded number of concurrent per-part histogram
/// slices (each slice allocates a private `ndv`-sized `u32` histogram).
const LARGE_NDV: usize = 256_000;
/// Memory budget for one part's concurrent private histograms.
const PART_HIST_BUDGET_BYTES: usize = 256 << 20;

/// Concurrent histogram slices allowed per part: unbounded for small dictionaries; for
/// large ones, as many as fit [`PART_HIST_BUDGET_BYTES`] but never fewer than 4. Keeps
/// 192+ vCPU hosts from allocating gigabytes of duplicate histograms for one part while
/// 12-16 core hosts keep their full per-part parallelism.
fn hist_slices_per_part(ndv: usize) -> usize {
    if ndv < LARGE_NDV {
        usize::MAX
    } else {
        (PART_HIST_BUDGET_BYTES / (ndv * 4)).max(4)
    }
}

/// Per-part code histograms of the rows that pass the filter.
pub(super) struct CodeCounts {
    /// `per_part[p][code]` = selected rows of part `p` with `code` (empty when no granule
    /// of the part was scanned or selected).
    pub(super) per_part: Vec<Vec<u32>>,
    /// `from_dict[p]`: part `p`'s histogram is the dictionary's stored per-code row counts
    /// (`LDK3`), i.e. every row of the part was selected except, under `col <> ''`, the
    /// empty string's (zeroed). Every other code then has a count `>= 1`, and whole-block
    /// sums equal [`StringDictionary::block_summary`].
    pub(super) from_dict: Vec<bool>,
    /// `false` when `from_dict` parts were left unmaterialized ([`count_codes_lazy`]): their
    /// `per_part` entry is empty and [`Self::block`] reads the stored counts per block.
    materialized: bool,
    /// Code whose count is forced to 0 in `from_dict` parts (the empty string under
    /// `col <> ''`), per part.
    zeroed: Vec<Option<u32>>,
}

/// Selected-row counts of one dictionary block (see [`CodeCounts::block`]).
pub(super) enum BlockCountView<'a> {
    /// Slice of a materialized histogram.
    Hist(&'a [u32]),
    /// The dictionary's stored counts, with local entry `zeroed` reading as 0.
    Dict(BlockCounts, Option<usize>),
}

impl BlockCountView<'_> {
    /// Call `f(local index, count)` for every entry of the block, in order.
    #[inline]
    pub(super) fn for_each(&self, mut f: impl FnMut(usize, u32)) {
        match self {
            Self::Hist(h) => h.iter().enumerate().for_each(|(i, &c)| f(i, c)),
            Self::Dict(c, z) => c
                .iter()
                .enumerate()
                .for_each(|(i, n)| f(i, if *z == Some(i) { 0 } else { n })),
        }
    }

    /// Selected rows holding local entry `i` of the block.
    #[inline]
    pub(super) fn get(&self, i: usize) -> u32 {
        match self {
            Self::Hist(h) => h[i],
            Self::Dict(c, z) => {
                if *z == Some(i) {
                    0
                } else {
                    c.get(i)
                }
            }
        }
    }
}

impl CodeCounts {
    /// `true` when part `p` has selected rows to visit.
    pub(super) fn is_live(&self, p: usize) -> bool {
        (self.from_dict[p] && !self.materialized) || !self.per_part[p].is_empty()
    }

    /// Selected-row counts of block `b` of part `p`'s dictionary `dict`.
    pub(super) fn block<'a>(
        &'a self,
        p: usize,
        dict: &StringDictionary,
        b: usize,
    ) -> Result<BlockCountView<'a>, String> {
        let codes = dict.block_codes(b);
        if self.from_dict[p] && !self.materialized {
            let z = self.zeroed[p]
                .filter(|c| codes.contains(c))
                .map(|c| (c - codes.start) as usize);
            return Ok(BlockCountView::Dict(dict.block_counts(b)?, z));
        }
        Ok(BlockCountView::Hist(
            &self.per_part[p][codes.start as usize..codes.end as usize],
        ))
    }

    /// `(rows, byte length sum)` of every selected row of block `b` in O(1), when the
    /// part's counts are the dictionary's stored ones and no code of the block is zeroed.
    pub(super) fn block_summary(
        &self,
        p: usize,
        dict: &StringDictionary,
        b: usize,
    ) -> Option<(u64, u64)> {
        if !self.from_dict[p] || self.zeroed[p].is_some_and(|c| dict.block_codes(b).contains(&c)) {
            return None;
        }
        dict.block_summary(b)
    }
}

/// `true` when the rows of `part` selected by `chunks` (its granules there) under `filter`
/// (`None` or exactly `col <> ''`, see `nonempty_only`) are, per code, exactly the rows
/// stored in the dictionary's counts: no deletes, counts present, and every granule left
/// out of the scan holds no row that would have been selected.
fn counts_cover_part(
    part: &crate::format::reader::PartReader,
    dict: &StringDictionary,
    col: usize,
    granules: &[bool],
    nonempty_only: bool,
) -> Result<bool, String> {
    // Parts are immutable and every stored row is live (a source-table UPDATE / DELETE
    // marks the table for a full rebuild), so per-code counts are exact.
    if !crate::dict_code_counts_enabled() || !dict.has_code_counts() {
        return Ok(false);
    }
    if granules.iter().all(|&g| g) {
        return Ok(true);
    }
    if !nonempty_only {
        return Ok(false);
    }
    // Skipped granules (pruned by `col <> ''`) must hold no non-empty value.
    let crate::format::index::ColumnZoneMaps::Utf8(zms) = part.zone_maps(col)? else {
        return Ok(false);
    };
    Ok(granules.iter().enumerate().all(|(g, &scanned)| {
        scanned
            || zms
                .get(g)
                .is_some_and(|z| z.min_non_empty_bytes().is_none())
    }))
}

/// `(part, per-code histogram)` pairs computed by one worker.
type PartHistograms = Vec<(usize, Vec<u32>)>;

/// The full per-code histogram of `dict` from its stored counts.
fn dict_histogram(dict: &StringDictionary) -> Result<Vec<u32>, String> {
    let mut out = Vec::with_capacity(dict.len());
    for b in 0..dict.num_blocks() {
        out.extend(dict.block_counts(b)?.iter());
    }
    if out.len() != dict.len() {
        return Err("dictionary counts do not cover the dictionary".into());
    }
    Ok(out)
}

/// Add the selected non-NULL rows of one dictionary granule to `counts`.
fn tally_granule(raw: &RawGranule<'_>, sel: &Selection, counts: &mut [u32]) -> Result<(), String> {
    let (valid, codes, width) = match raw {
        RawGranule::Utf8Dict {
            valid, codes_bytes, ..
        } => (*valid, *codes_bytes, 2usize),
        RawGranule::Utf8Dict32 {
            valid, codes_bytes, ..
        } => (*valid, *codes_bytes, 4usize),
        _ => return Err("expected a dictionary granule".into()),
    };
    const BAD: &str = "dictionary code out of range";
    if let (Selection::All, None) = (sel, valid) {
        if width == 4 {
            for c in codes.as_chunks::<4>().0 {
                let code = u32::from_le_bytes(*c) as usize;
                *counts.get_mut(code).ok_or(BAD)? += 1;
            }
        } else {
            for c in codes.as_chunks::<2>().0 {
                let code = u16::from_le_bytes(*c) as usize;
                *counts.get_mut(code).ok_or(BAD)? += 1;
            }
        }
        return Ok(());
    }
    let mut add = |r: usize| -> Result<(), String> {
        if valid.is_some_and(|bm| !bit_is_set(bm, r)) {
            return Ok(());
        }
        let code = if width == 4 {
            u32::from_le_bytes(codes[r * 4..r * 4 + 4].try_into().unwrap()) as usize
        } else {
            u16::from_le_bytes([codes[r * 2], codes[r * 2 + 1]]) as usize
        };
        *counts.get_mut(code).ok_or(BAD)? += 1;
        Ok(())
    };
    match sel {
        Selection::All => (0..codes.len() / width).try_for_each(&mut add),
        Selection::Rows(rows) => rows.iter().try_for_each(|&r| add(r as usize)),
        Selection::None => Ok(()),
    }
}

/// Single-column string exclusion filter (`col IS NOT NULL` or `col <> 'lit'`): counting
/// every row and zeroing the excluded literal's code (and NULLs) afterwards gives the same
/// histogram without a per-row filter pass.
fn single_col_str_exclusion<'a>(
    filter: Option<&'a NativePred>,
    col: usize,
) -> Option<Option<&'a [u8]>> {
    match filter {
        Some(NativePred::IsNull {
            col: c,
            negated: true,
        }) if *c == col => Some(None),
        Some(NativePred::Cmp {
            col: c,
            op: CmpOp::Neq,
            val: KeyValue::Utf8(s),
        }) if *c == col => Some(Some(s.as_bytes())),
        _ => None,
    }
}

/// Pass 1: count dictionary codes of `col` over the filtered rows. Work is handed out as
/// whole parts (split across at most `ceil(workers / parts)` tasks each), so every task
/// allocates one dense counter and folds it into its part's histogram once.
/// Reads no dictionary entries unless the filter itself needs them.
pub(super) fn count_codes(
    desc: &TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    col: usize,
    dicts: &[Arc<StringDictionary>],
    workers: usize,
) -> Result<CodeCounts, String> {
    count_codes_impl(desc, filter, chunks, col, dicts, workers, true)
}

/// [`count_codes`] that leaves `from_dict` parts unmaterialized: their counts are read per
/// block through [`CodeCounts::block`], so a consumer touching few blocks pays for few.
pub(super) fn count_codes_lazy(
    desc: &TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    col: usize,
    dicts: &[Arc<StringDictionary>],
    workers: usize,
) -> Result<CodeCounts, String> {
    count_codes_impl(desc, filter, chunks, col, dicts, workers, false)
}

fn count_codes_impl(
    desc: &TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    col: usize,
    dicts: &[Arc<StringDictionary>],
    workers: usize,
    materialize: bool,
) -> Result<CodeCounts, String> {
    let str_excl = single_col_str_exclusion(filter, col);
    let nonempty_only = matches!(str_excl, Some(Some(b"")));
    let filter = if str_excl.is_some() { None } else { filter };
    let shared: Vec<Mutex<Vec<u32>>> = desc.parts.iter().map(|_| Mutex::default()).collect();

    // Parts whose answer is the dictionary's stored per-code counts (`LDK3`): no row scan.
    let mut from_dict = vec![false; desc.parts.len()];
    if filter.is_none() {
        let mut scanned: Vec<Vec<bool>> = vec![Vec::new(); desc.parts.len()];
        for (p, gs) in chunks {
            let v = &mut scanned[*p];
            if v.is_empty() {
                v.resize(desc.parts[*p].meta().granule_count as usize, false);
            }
            for &g in gs {
                if let Some(slot) = v.get_mut(g) {
                    *slot = true;
                }
            }
        }
        for (p, granules) in scanned.iter().enumerate() {
            if !granules.is_empty() {
                from_dict[p] =
                    counts_cover_part(&desc.parts[p], &dicts[p], col, granules, nonempty_only)?;
            }
        }
    }
    let fast: Vec<usize> = if materialize {
        (0..desc.parts.len()).filter(|&p| from_dict[p]).collect()
    } else {
        Vec::new()
    };
    let next_fast = AtomicUsize::new(0);
    let fast_hists: Vec<Result<PartHistograms, String>> =
        run_parallel(workers.min(fast.len()).max(1), |_| {
            let mut out = Vec::new();
            while let Some(&p) = fast.get(next_fast.fetch_add(1, AtomOrd::Relaxed)) {
                out.push((p, dict_histogram(&dicts[p])?));
            }
            Ok(out)
        });
    for r in fast_hists {
        for (p, hist) in r? {
            *shared[p].lock().unwrap() = hist;
        }
    }
    let slow_chunks: Vec<(usize, Vec<usize>)>;
    let chunks: &[(usize, Vec<usize>)] = if !from_dict.contains(&true) {
        chunks
    } else {
        slow_chunks = chunks
            .iter()
            .filter(|(p, _)| !from_dict[*p])
            .cloned()
            .collect();
        &slow_chunks
    };

    let fold = |p: usize, local: Vec<u32>| {
        let mut dst = shared[p].lock().unwrap();
        if dst.is_empty() {
            *dst = local;
        } else {
            for (d, s) in dst.iter_mut().zip(local) {
                *d += s;
            }
        }
    };
    let max_ndv = chunks
        .iter()
        .map(|(p, _)| dicts[*p].len())
        .max()
        .unwrap_or(0);
    let slice_cap = hist_slices_per_part(max_ndv);
    let tasks = slices_by_part(chunks, |parts| {
        workers.div_ceil(parts.max(1)).min(slice_cap)
    });
    let next = AtomicUsize::new(0);
    let first_err: Mutex<Option<String>> = Mutex::new(None);
    run_parallel(workers.min(tasks.len()).max(1), |_| {
        if tasks.is_empty() {
            return;
        }
        let mut cursors: std::collections::BTreeMap<usize, RawBlockCursor> = Default::default();
        let mut preds: Vec<&NativePred> = Vec::new();
        loop {
            if first_err.lock().unwrap().is_some() {
                break;
            }
            let idx = next.fetch_add(1, AtomOrd::Relaxed);
            let Some(task) = tasks.get(idx) else {
                break;
            };
            let part = &desc.parts[task.part];
            cursors.clear();
            preds.clear();
            if let Some(f) = filter {
                split_conjuncts(f, &mut preds);
                preds.sort_by_key(|pr| pred_cost(pr, part));
            }
            let mut local = vec![0u32; dicts[task.part].len()];
            let res = task
                .granules
                .iter()
                .try_for_each(|&g| -> Result<(), String> {
                    let rows = part.meta().granule_row_count(g);
                    let sel = if preds.is_empty() {
                        Selection::All
                    } else {
                        eval_conjuncts_on_granule(part, &mut cursors, g, rows, &preds)?
                    };
                    if sel.is_empty() {
                        return Ok(());
                    }
                    let raw = decode_col(part, &mut cursors, col, g, rows)?;
                    tally_granule(&raw, &sel, &mut local)
                });
            if let Err(e) = res {
                first_err.lock().unwrap().get_or_insert(e);
                break;
            }
            fold(task.part, local);
        }
    });
    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }
    let mut per_part: Vec<Vec<u32>> = shared
        .into_iter()
        .map(|m| m.into_inner().unwrap())
        .collect();
    let mut zeroed: Vec<Option<u32>> = Vec::with_capacity(dicts.len());
    for dict in dicts {
        let z = match str_excl {
            Some(Some(b"")) => dict.empty_code(),
            Some(Some(lit)) => dict.try_binary_search(lit)?.ok(),
            _ => None,
        };
        zeroed.push(z);
    }
    for (hist, &z) in per_part.iter_mut().zip(&zeroed) {
        if let Some(slot) = z.and_then(|ec| hist.get_mut(ec as usize)) {
            *slot = 0;
        }
    }
    Ok(CodeCounts {
        per_part,
        materialized: materialize,
        zeroed,
        from_dict,
    })
}

/// `SELECT COUNT(*) ... WHERE <conjunction on one dictionary column>` from the `LDK3`
/// per-code row counts: the answer is the sum of `counts[code]` over codes satisfying every
/// conjunct (plus the column's NULL rows when they satisfy it, e.g. `IS NULL`). Only
/// count blocks holding a selected code are read, and a block whose codes are all
/// selected is answered from its header summary. Reads no `.bin` and, with a token-index
/// `LIKE` mask, no dictionary strings. `None` (caller scans rows) unless every surviving
/// part qualifies: a sorted dictionary with counts, no deletes, and conjuncts that reduce
/// to codes (see [`dict_leaf_mask`]).
pub(super) fn count_star_from_code_counts(
    desc: &TableDesc,
    filter: &NativePred,
    workers: usize,
) -> Result<Option<u64>, String> {
    if !crate::dict_code_counts_enabled() {
        return Ok(None);
    }
    let mut conj = Vec::new();
    split_conjuncts(filter, &mut conj);
    let leaf_col = |p: &NativePred| match p {
        NativePred::IsNull { col, .. } | NativePred::Like { col, .. } => Some(*col),
        NativePred::Cmp {
            col,
            val: KeyValue::Utf8(_),
            ..
        } => Some(*col),
        _ => None,
    };
    let Some(col) = conj.first().and_then(|p| leaf_col(p)) else {
        return Ok(None);
    };
    if conj.iter().any(|p| leaf_col(p) != Some(col)) {
        return Ok(None);
    }
    if desc
        .parts
        .iter()
        .any(|part| !is_dict_encoding(part.meta().columns[col].encoding))
    {
        return Ok(None);
    }
    // Parts are independent (each reads its own count blocks): count them in parallel.
    let next = AtomicUsize::new(0);
    let per_worker = run_parallel(workers.min(desc.parts.len()).max(1), |_| {
        let mut sum = Some(0u64);
        while let Some(part) = desc.parts.get(next.fetch_add(1, AtomOrd::Relaxed)) {
            match part_count_from_code_counts(part, col, filter, &conj)? {
                Some(n) => sum = sum.map(|s| s + n),
                None => sum = None,
            }
        }
        Ok::<_, String>(sum)
    });
    let mut total = 0u64;
    for r in per_worker {
        match r? {
            Some(n) => total += n,
            None => return Ok(None),
        }
    }
    Ok(Some(total))
}

pub(super) fn can_count_star_from_code_counts(
    desc: &TableDesc,
    filter: &NativePred,
) -> Result<bool, String> {
    if !crate::dict_code_counts_enabled() {
        return Ok(false);
    }
    let mut conj = Vec::new();
    split_conjuncts(filter, &mut conj);
    let leaf_col = |p: &NativePred| match p {
        NativePred::IsNull { col, .. } | NativePred::Like { col, .. } => Some(*col),
        NativePred::Cmp {
            col,
            val: KeyValue::Utf8(_),
            ..
        } => Some(*col),
        _ => None,
    };
    let Some(col) = conj.first().and_then(|p| leaf_col(p)) else {
        return Ok(false);
    };
    if conj.iter().any(|p| leaf_col(p) != Some(col)) {
        return Ok(false);
    }
    if desc
        .parts
        .iter()
        .any(|part| !is_dict_encoding(part.meta().columns[col].encoding))
    {
        return Ok(false);
    }
    for part in &desc.parts {
        if crate::exec::filter::prune_granules_native(part, Some(filter))?.is_empty() {
            continue;
        }
        let Some(dict) = part.dict(col)? else {
            return Ok(false);
        };
        if !dict.is_sorted() || dict.total_code_rows().is_none() {
            return Ok(false);
        }
        if let [NativePred::Like {
            dict_masks: Some(masks),
            ..
        }] = conj.as_slice()
        {
            if masks
                .get(part)
                .is_some_and(|m| m.len() == dict.len().div_ceil(64))
            {
                continue;
            }
        }
        for p in &conj {
            if crate::exec::filter::dict_leaf_mask(part, dict, p)?.is_none() {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

pub(super) fn can_count_distinct_dict(desc: &TableDesc, col: usize) -> Result<bool, String> {
    sorted_dicts(desc, col).map(|o| o.is_some())
}

/// One part's share of [`count_star_from_code_counts`]; `None` when it does not qualify.
fn part_count_from_code_counts(
    part: &crate::format::reader::PartReader,
    col: usize,
    filter: &NativePred,
    conj: &[&NativePred],
) -> Result<Option<u64>, String> {
    // Pruning is sound: a part with no surviving granule has no matching row.
    if crate::exec::filter::prune_granules_native(part, Some(filter))?.is_empty() {
        return Ok(Some(0));
    }
    let Some(dict) = part.dict(col)? else {
        return Ok(None);
    };
    let Some(non_null) = dict.total_code_rows().filter(|_| dict.is_sorted()) else {
        return Ok(None);
    };
    // A lone `[NOT] LIKE` with a prebuilt mask: count straight from the mask, no copy.
    if let [NativePred::Like {
        negated,
        dict_masks: Some(masks),
        ..
    }] = conj
    {
        if let Some(mask) = masks
            .get(part)
            .filter(|m| m.len() == dict.len().div_ceil(64))
        {
            let hits = count_masked_codes(dict, mask)?;
            // NULL satisfies neither `LIKE` nor `NOT LIKE`.
            return Ok(Some(if *negated { non_null - hits } else { hits }));
        }
    }
    let mut mask: Option<Vec<u64>> = None;
    let mut nulls_pass = true;
    for p in conj {
        let Some((m, null_ok)) = crate::exec::filter::dict_leaf_mask(part, dict, p)? else {
            return Ok(None);
        };
        nulls_pass &= null_ok;
        match &mut mask {
            None => mask = Some(m),
            Some(acc) => acc.iter_mut().zip(&m).for_each(|(a, b)| *a &= b),
        }
    }
    let mask = mask.unwrap_or_default();
    let mut total = count_masked_codes(dict, &mask)?;
    if nulls_pass {
        total += part.meta().row_count.saturating_sub(non_null);
    }
    Ok(Some(total))
}

/// Rows whose code is set in `mask`, from the dictionary's per-code counts.
fn count_masked_codes(dict: &StringDictionary, mask: &[u64]) -> Result<u64, String> {
    let mut total = 0u64;
    for b in 0..dict.num_blocks() {
        let codes = dict.block_codes(b);
        let (w0, w1) = (codes.start as usize / 64, (codes.end as usize).div_ceil(64));
        let words = &mask[w0..w1];
        let set: u64 = words.iter().map(|w| w.count_ones() as u64).sum();
        if set == 0 {
            continue;
        }
        if set == codes.len() as u64 {
            if let Some((rows, _)) = dict.block_summary(b) {
                total += rows;
                continue;
            }
        }
        let counts = dict.block_counts(b)?;
        for (wi, &w) in words.iter().enumerate() {
            let mut w = w;
            while w != 0 {
                let local = (w0 + wi) * 64 + w.trailing_zeros() as usize - codes.start as usize;
                total += counts.get(local) as u64;
                w &= w - 1;
            }
        }
    }
    Ok(total)
}

/// First code `>= key` of every key in ascending `keys`, through one block cursor: each
/// dictionary block is read at most once.
fn lower_bounds(dict: &StringDictionary, keys: &[&[u8]]) -> Result<Vec<u32>, String> {
    let mut cur = DictBlockCursor::new(dict);
    keys.iter()
        .map(|key| {
            let Some(b) = dict.block_for_key(key) else {
                return Ok(0);
            };
            let blk = cur.block(b)?;
            let (Ok(i) | Err(i)) = blk.search(key);
            Ok(blk.first_code() + i as u32)
        })
        .collect()
}

/// Per-worker scratch of [`count_distinct_in_range`], reused across ranges.
#[derive(Default)]
struct DistinctScratch {
    /// Open-addressing table of key hashes (`0` = empty slot).
    hashes: Vec<u64>,
    /// `(block slot, local index)` of the key in each occupied slot.
    keys: Vec<(u32, u32)>,
}

/// Distinct strings among the codes `start..end` of each `(dictionary, start, end)` span
/// (the spans of one key range): every key goes into a hash table sized for the range,
/// small enough to stay in L2, and a key whose 64-bit hash is already present is compared
/// byte for byte with the key stored there. Linear in the keys.
fn count_distinct_in_range(
    spans: &[(&StringDictionary, u32, u32)],
    hasher: &ahash::RandomState,
    scratch: &mut DistinctScratch,
) -> Result<u64, String> {
    let total: usize = spans.iter().map(|&(_, a, b)| (b - a) as usize).sum();
    if spans.iter().filter(|&&(_, a, b)| a < b).count() <= 1 {
        // Entries of one sorted dictionary are distinct.
        return Ok(total as u64);
    }
    let cap = (total * 2).next_power_of_two();
    let mask = cap - 1;
    let DistinctScratch { hashes, keys } = scratch;
    hashes.clear();
    hashes.resize(cap, 0);
    keys.resize(cap, (0, 0));
    let mut blocks: Vec<DictBlock<'_>> = Vec::new();
    let mut distinct = 0u64;
    for &(d, start, end) in spans {
        let mut code = start;
        while code < end {
            let blk = d.load_block(d.block_of(code))?;
            let first = blk.first_code();
            let stop = end.min(first + blk.len() as u32);
            let slot = blocks.len() as u32;
            for local in (code - first) as usize..(stop - first) as usize {
                let key = blk.entry(local);
                let h = hasher.hash_one(key) | 1;
                let mut i = h as usize & mask;
                loop {
                    let cur = hashes[i];
                    if cur == 0 {
                        hashes[i] = h;
                        keys[i] = (slot, local as u32);
                        distinct += 1;
                        break;
                    }
                    if cur == h {
                        let (bs, li) = keys[i];
                        let held = if bs == slot {
                            &blk
                        } else {
                            &blocks[bs as usize]
                        };
                        if held.entry(li as usize) == key {
                            break;
                        }
                    }
                    i = (i + 1) & mask;
                }
            }
            blocks.push(blk);
            code = stop;
        }
    }
    Ok(distinct)
}

/// Target keys (summed over parts) per [`count_distinct_dict`] range: an 8 Ki-slot table
/// of 8-byte hashes and 8-byte key refs (128 KiB) per worker stays in L2.
const DISTINCT_RANGE_KEYS: usize = 1 << 12;

/// Unfiltered `COUNT(DISTINCT col)` from sorted dictionaries alone: every dictionary entry
/// occurs (non-NULL) in its part, so one part needs no reads at all and several parts are
/// split into key ranges (at block first keys) whose distinct counts add up, counted in
/// parallel by hashing. `None` when some part is not a sorted dictionary.
pub(super) fn count_distinct_dict(
    desc: &TableDesc,
    col: usize,
    workers: usize,
) -> Result<Option<u64>, String> {
    let Some(dicts) = sorted_dicts(desc, col)? else {
        return Ok(None);
    };
    let dicts: Vec<Arc<StringDictionary>> = dicts.into_iter().filter(|d| d.len() > 0).collect();
    if dicts.len() <= 1 {
        return Ok(Some(dicts.first().map_or(0, |d| d.len() as u64)));
    }
    let mut keys: Vec<&[u8]> = dicts
        .iter()
        .flat_map(|d| (0..d.num_blocks()).map(move |b| d.block_first_key(b)))
        .collect();
    keys.sort_unstable();
    keys.dedup();
    let entries: usize = dicts.iter().map(|d| d.len()).sum();
    let ranges = (entries / DISTINCT_RANGE_KEYS)
        .max(workers * 4)
        .clamp(1, keys.len() + 1);
    let mut splits: Vec<&[u8]> = (1..ranges).map(|i| keys[i * keys.len() / ranges]).collect();
    splits.dedup();
    // `bounds[d][i]`: first code of dictionary `d` at or after split `i`, framed by the
    // dictionary's start and end. Range `i` is `bounds[d][i]..bounds[d][i + 1]`.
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
            b.extend(lower_bounds(d, &splits)?);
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
    let hasher = ahash::RandomState::with_seeds(0x9e37, 0x79b9, 0x7f4a, 0x7c15);
    let partial: Vec<Result<u64, String>> =
        run_parallel(workers.min(splits.len() + 1).max(1), |_| {
            let mut sum = 0u64;
            let mut scratch = DistinctScratch::default();
            let mut spans = Vec::with_capacity(dicts.len());
            loop {
                let i = next.fetch_add(1, AtomOrd::Relaxed);
                if i > splits.len() {
                    break;
                }
                spans.clear();
                spans.extend(
                    bounds
                        .iter()
                        .zip(&dicts)
                        .map(|((_, b), d)| (&**d, b[i], b[i + 1])),
                );
                sum += count_distinct_in_range(&spans, &hasher, &mut scratch)?;
            }
            Ok(sum)
        });
    partial.into_iter().sum::<Result<u64, String>>().map(Some)
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        fs,
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
    };

    use super::*;
    use crate::{
        exec::{plan::GroupKeyExpr, try_execute_native},
        format::{
            reader::PartReader,
            writer::{finalize_part_dir, write_i32_column, write_i64_column, write_utf8_column},
            ColEncoding, ColType, ColumnMeta, CompressionCodec, PartMetaExt,
        },
    };

    static SEQ: AtomicU64 = AtomicU64::new(0);

    struct Table {
        dir: PathBuf,
        desc: TableDesc,
        rows: Vec<(i32, Option<String>)>,
    }

    impl Drop for Table {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.dir);
        }
    }

    /// One part per entry of `parts`: column 0 = `k` (`i32`, row index % 5), column 1 =
    /// `u` (string, dictionary encoded), column 2 = `j` (`i64`, (row index % 7) * 1e9+7).
    fn table(parts: Vec<Vec<Option<String>>>) -> Table {
        let dir = std::env::temp_dir().join(format!(
            "pg_lamina_dictfast_{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        let mut readers = Vec::new();
        let mut rows = Vec::new();
        for (p, us) in parts.into_iter().enumerate() {
            let pdir = dir.join(format!("p{p}"));
            fs::create_dir_all(&pdir).unwrap();
            let ks: Vec<i32> = (0..us.len()).map(|r| (r % 5) as i32).collect();
            let wk = write_i32_column(&pdir, 0, &ks, None, CompressionCodec::Zstd).unwrap();
            let js: Vec<i64> = (0..us.len())
                .map(|r| (r % 7) as i64 * 1_000_000_007)
                .collect();
            let wj = write_i64_column(&pdir, 2, &js, None, CompressionCodec::Zstd).unwrap();
            let wu = write_utf8_column(
                &pdir,
                1,
                us.len(),
                |r| us[r].as_deref(),
                CompressionCodec::Zstd,
            )
            .unwrap();
            assert!(matches!(
                wu.encoding,
                ColEncoding::DictU16 | ColEncoding::DictU32
            ));
            let meta = |name: &str, col_type: ColType, w: &crate::format::writer::WrittenColumn| {
                ColumnMeta {
                    name: name.into(),
                    col_type,
                    pg_oid: col_type.default_pg_oid(),
                    nullable: true,
                    encoding: w.encoding,
                    codec: w.codec,
                    has_nulls: w.has_nulls,
                    data_bytes: w.data_bytes,
                }
            };
            finalize_part_dir(
                &pdir,
                us.len() as u64,
                vec![],
                vec![
                    meta("k", ColType::I32, &wk),
                    meta("u", ColType::Utf8, &wu),
                    meta("j", ColType::I64, &wj),
                ],
                None,
            )
            .unwrap();
            rows.extend(ks.into_iter().zip(us));
            readers.push(Arc::new(PartReader::open(&pdir).unwrap()));
        }
        let desc = TableDesc {
            table_id: 9,
            name: "t".into(),
            schema: readers[0].meta().arrow_schema(),
            sort_keys: vec![],
            row_count: rows.len() as u64,
            parts: readers,
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };
        Table { dir, desc, rows }
    }

    /// `n` filler values seen twice each (enough distinct values for a blocked dictionary).
    fn filler(tag: &str, n: usize) -> Vec<Option<String>> {
        (0..2 * n)
            .map(|i| Some(format!("https://{tag}.example/{:06}", i / 2)))
            .collect()
    }

    fn repeat(v: &str, n: usize) -> Vec<Option<String>> {
        vec![Some(v.to_string()); n]
    }

    fn run(t: &Table, sql: &str) -> Vec<serde_json::Value> {
        try_execute_native(sql, &t.desc, 4, crate::dialect::SqlDialect::Postgres)
            .unwrap()
            .unwrap_or_else(|| panic!("not native: {sql}"))
    }

    /// Brute-force group counts over rows passing `keep`.
    fn brute(t: &Table, keep: impl Fn(i32, Option<&str>) -> bool) -> HashMap<Option<String>, u64> {
        let mut m = HashMap::new();
        for (k, u) in &t.rows {
            if keep(*k, u.as_deref()) {
                *m.entry(u.clone()).or_insert(0) += 1;
            }
        }
        m
    }

    /// Results must be a valid top-`limit` under count desc: right count multiset, and each
    /// returned group's count is exact.
    fn assert_topk(got: &[serde_json::Value], want: &HashMap<Option<String>, u64>, limit: usize) {
        let mut want_counts: Vec<u64> = want.values().copied().collect();
        want_counts.sort_unstable_by(|a, b| b.cmp(a));
        want_counts.truncate(limit);
        let got_counts: Vec<u64> = got.iter().map(|r| r["c"].as_u64().unwrap()).collect();
        assert_eq!(got_counts, want_counts);
        for r in got {
            let key = r["u"].as_str().map(str::to_string);
            assert_eq!(want[&key], r["c"].as_u64().unwrap(), "group {key:?}");
        }
    }

    #[test]
    fn string_count_topk_finds_winner_missing_from_every_local_topk() {
        // "w" has 6 rows in each part (18 total) but is never a part's top-1; each part's
        // local winner has 10 rows.
        let mut parts = Vec::new();
        for (i, local) in ["x", "y", "z"].iter().enumerate() {
            let mut us = filler(&format!("p{i}"), 5_000);
            us.extend(repeat(local, 10));
            us.extend(repeat("w", 6));
            us.extend(repeat("", 3));
            us.push(None);
            parts.push(us);
        }
        let t = table(parts);
        assert!(t.desc.parts[0].dict(1).unwrap().unwrap().num_blocks() > 1);
        let got = run(
            &t,
            "SELECT u, COUNT(*) AS c FROM t GROUP BY u ORDER BY c DESC LIMIT 1",
        );
        assert_eq!(got, vec![serde_json::json!({"u": "w", "c": 18})]);

        let got = run(
            &t,
            "SELECT u, COUNT(*) AS c FROM t GROUP BY u ORDER BY c DESC LIMIT 5",
        );
        assert_topk(&got, &brute(&t, |_, _| true), 5);
        // `<> ''` filter, constant key, HAVING.
        let got = run(
            &t,
            "SELECT 1 AS one, u, COUNT(*) AS c FROM t WHERE u <> '' GROUP BY 1, u ORDER BY c DESC LIMIT 3",
        );
        assert_topk(&got, &brute(&t, |_, u| u.is_some_and(|s| !s.is_empty())), 3);
        assert!(got.iter().all(|r| r["one"] == 1));
        let got = run(
            &t,
            "SELECT u, COUNT(*) AS c FROM t GROUP BY u HAVING COUNT(*) > 10 ORDER BY c DESC LIMIT 10",
        );
        assert_eq!(got, vec![serde_json::json!({"u": "w", "c": 18})]);
        // A general (non-dictionary) filter goes through the same code counting.
        let got = run(
            &t,
            "SELECT u, COUNT(*) AS c FROM t WHERE k = 2 GROUP BY u ORDER BY c DESC LIMIT 4",
        );
        assert_topk(&got, &brute(&t, |k, _| k == 2), 4);
    }

    #[test]
    fn count_codes_fuses_nonempty_filter() {
        let mut parts = Vec::new();
        for p in 0..3 {
            let mut us = filler(&format!("p{p}"), 3_000);
            us.extend(repeat("", 40 + p));
            us.extend(std::iter::repeat_n(None, 5));
            parts.push(us);
        }
        let t = table(parts);
        let dicts = sorted_dicts(&t.desc, 1).unwrap().unwrap();
        let chunks = crate::exec::build_pruned_chunks(&t.desc.parts, None, 4).unwrap();
        let nonempty = NativePred::Cmp {
            col: 1,
            op: CmpOp::Neq,
            val: KeyValue::Utf8(String::new()),
        };
        assert_eq!(
            single_col_str_exclusion(Some(&nonempty), 1),
            Some(Some(&b""[..]))
        );
        assert_eq!(single_col_str_exclusion(Some(&nonempty), 0), None);
        let neq_hot = NativePred::Cmp {
            col: 1,
            op: CmpOp::Neq,
            val: KeyValue::Utf8("hot".into()),
        };
        assert_eq!(
            single_col_str_exclusion(Some(&neq_hot), 1),
            Some(Some(&b"hot"[..]))
        );
        let not_null = NativePred::IsNull {
            col: 1,
            negated: true,
        };
        assert_eq!(single_col_str_exclusion(Some(&not_null), 1), Some(None));
        for workers in [1, 2, 4, 16] {
            let all = count_codes(&t.desc, None, &chunks, 1, &dicts, workers).unwrap();
            let fused = count_codes(&t.desc, Some(&nonempty), &chunks, 1, &dicts, workers).unwrap();
            for (p, d) in dicts.iter().enumerate() {
                let ec = d.empty_code().unwrap() as usize;
                assert_eq!(all.per_part[p][ec], 40 + p as u32);
                let mut want = all.per_part[p].clone();
                want[ec] = 0;
                assert_eq!(fused.per_part[p], want);
            }
        }
    }

    #[test]
    fn topk_ties_nulls_and_single_part() {
        let mut us = filler("solo", 3_000);
        us.extend(repeat("b", 7));
        us.extend(repeat("a", 7));
        us.extend(std::iter::repeat_n(None, 9));
        let t = table(vec![us]);
        let got = run(
            &t,
            "SELECT u, COUNT(*) AS c FROM t GROUP BY u ORDER BY c DESC LIMIT 3",
        );
        assert_topk(&got, &brute(&t, |_, _| true), 3);
        // The NULL group leads (its key is omitted from the JSON row).
        assert!(got[0]["u"].is_null() && got[0]["c"] == 9, "{:?}", got[0]);
    }

    #[test]
    fn topk_matches_brute_force_on_skewed_multi_part_data() {
        // Zipf-like skew with different heavy hitters per part.
        let parts: Vec<Vec<Option<String>>> = (0..4)
            .map(|p| {
                (0..30_000usize)
                    .map(|i| {
                        let v = (i * 7 + p * 13) % 9_000;
                        let skewed = if i % 3 == 0 { v % (40 + p * 10) } else { v };
                        (i % 211 != 0).then(|| format!("/path/{skewed:05}"))
                    })
                    .collect()
            })
            .collect();
        let t = table(parts);
        for limit in [1, 10, 100] {
            let sql =
                format!("SELECT u, COUNT(*) AS c FROM t GROUP BY u ORDER BY c DESC LIMIT {limit}");
            assert_topk(&run(&t, &sql), &brute(&t, |_, _| true), limit);
        }
    }

    #[test]
    fn count_distinct_merges_overlapping_and_disjoint_dictionaries() {
        let mut a = filler("shared", 6_000);
        a.extend(filler("only-a", 2_000));
        a.extend(repeat("", 2));
        a.push(None);
        let mut b = filler("shared", 4_500);
        b.extend(filler("only-b", 5_000));
        b.push(None);
        let c = repeat("", 4);
        let t = table(vec![a, b, c]);
        let want = t
            .rows
            .iter()
            .filter_map(|(_, u)| u.clone())
            .collect::<std::collections::HashSet<_>>()
            .len() as u64;
        assert_eq!(count_distinct_dict(&t.desc, 1, 4).unwrap(), Some(want));
        assert_eq!(count_distinct_dict(&t.desc, 1, 1).unwrap(), Some(want));
        assert_eq!(count_distinct_dict(&t.desc, 1, 64).unwrap(), Some(want));
        let got = run(&t, "SELECT COUNT(DISTINCT u) AS d FROM t");
        assert_eq!(got, vec![serde_json::json!({"d": want})]);
        // Single part: dictionary length.
        let t1 = table(vec![filler("one", 5_000)]);
        assert_eq!(count_distinct_dict(&t1.desc, 1, 4).unwrap(), Some(5_000));
    }

    #[test]
    fn count_distinct_ranges_split_on_keys_shared_by_every_part() {
        // Identical key sets put the same keys at block starts in every dictionary, so the
        // range splits are keys present in all parts; plus part-specific keys, a
        // single-entry part, and a part holding only the empty string and NULLs.
        let mut parts: Vec<Vec<Option<String>>> = (0..4usize)
            .map(|p| {
                let mut v: Vec<Option<String>> =
                    (0..12_000).map(|i| Some(format!("k{i:06}"))).collect();
                v.extend((0..(p + 1) * 700).map(|i| Some(format!("k{:06}-{p}", i * 3))));
                // Each value twice, so the column is dictionary-encoded.
                v.extend(v.clone());
                v
            })
            .collect();
        parts.push(repeat("k005000", 3));
        let mut nulls = repeat("", 2);
        nulls.extend([None, None]);
        parts.push(nulls);
        let t = table(parts);
        let want = t
            .rows
            .iter()
            .filter_map(|(_, u)| u.clone())
            .collect::<std::collections::HashSet<_>>()
            .len() as u64;
        assert_eq!(want, 12_000 + 700 * (1 + 2 + 3 + 4) + 1);
        for workers in [1, 2, 7, 64] {
            assert_eq!(
                count_distinct_dict(&t.desc, 1, workers).unwrap(),
                Some(want),
                "{workers}"
            );
        }
    }

    #[test]
    fn count_distinct_merge_with_shared_long_prefixes() {
        // Keys that tie on their first 8 bytes (and short keys) across parts, so the
        // merge needs the full comparison; parts overlap partially.
        let parts: Vec<Vec<Option<String>>> = (0..5usize)
            .map(|p| {
                (0..6_000usize)
                    .map(|i| {
                        // Each part skips different values, so cursors do not move in
                        // lockstep.
                        let mut v = (i * 13 + p * 300) % 1_500;
                        if (v / 4) % 5 == p {
                            v = (v + 4) % 1_500;
                        }
                        Some(match v % 4 {
                            0 => format!("https://www.same-prefix/{v}"),
                            1 => format!("https://www.same-prefix/{v}/x"),
                            2 => format!("h{}", v % 50),
                            _ => format!("https:/{v}"),
                        })
                    })
                    .collect()
            })
            .collect();
        let t = table(parts);
        let want = t
            .rows
            .iter()
            .filter_map(|(_, u)| u.clone())
            .collect::<std::collections::HashSet<_>>()
            .len() as u64;
        for workers in [1, 3, 32] {
            assert_eq!(
                count_distinct_dict(&t.desc, 1, workers).unwrap(),
                Some(want)
            );
        }
    }

    #[test]
    fn count_star_with_like_and_comparisons_on_dictionary_codes() {
        let parts: Vec<Vec<Option<String>>> = (0..2)
            .map(|p| {
                (0..20_000usize)
                    .map(|i| match i % 13 {
                        0 => None,
                        1 => Some(String::new()),
                        _ => {
                            let v = (i * 7 + p) % 5_000;
                            Some(format!("https://site{}.test/q={v}", v % 97))
                        }
                    })
                    .collect()
            })
            .collect();
        let t = table(parts);
        let count = |sql: &str| run(&t, sql)[0]["c"].as_u64().unwrap();
        let brute = |f: &dyn Fn(&str) -> bool| {
            t.rows
                .iter()
                .filter(|(_, u)| u.as_deref().is_some_and(f))
                .count() as u64
        };
        assert_eq!(
            count("SELECT COUNT(*) AS c FROM t WHERE u LIKE '%site12%'"),
            brute(&|s| s.contains("site12"))
        );
        assert_eq!(
            count("SELECT COUNT(*) AS c FROM t WHERE u NOT LIKE '%q=1%'"),
            brute(&|s| !s.contains("q=1"))
        );
        assert_eq!(
            count("SELECT COUNT(*) AS c FROM t WHERE u <> ''"),
            brute(&|s| !s.is_empty())
        );
        assert_eq!(
            count("SELECT COUNT(*) AS c FROM t WHERE u = ''"),
            brute(&|s| s.is_empty())
        );
        assert_eq!(
            count("SELECT COUNT(*) AS c FROM t WHERE u > 'https://site3'"),
            brute(&|s| s > "https://site3")
        );
    }

    #[test]
    fn regexp_host_agg_on_sorted_dictionaries_matches_brute_force() {
        let hosts = [
            "http://www.alpha.com/",
            "https://alpha.com/",
            "https://www.beta.org/",
            "http://www./",
            "http://www.www.gamma.net/",
            "https://δέλτα.gr/",
            "http://nohost",
            "ftp://files.example/",
        ];
        let parts: Vec<Vec<Option<String>>> = (0..3)
            .map(|p| {
                (0..24_000usize)
                    .map(|i| match (i + p) % 29 {
                        0 => None,
                        1 => Some(String::new()),
                        _ => {
                            let h = hosts[(i * 7 + p) % hosts.len()];
                            Some(format!("{h}page/{:05}", (i * 31 + p) % 5_000))
                        }
                    })
                    .collect()
            })
            .collect();
        let t = table(parts);
        let dicts = sorted_dicts(&t.desc, 1).unwrap().unwrap();
        let chunks = crate::exec::build_pruned_chunks(&t.desc.parts, None, 4).unwrap();
        assert!(
            worth_code_counting(&chunks, &dicts),
            "exercise the dictionary path"
        );
        let plan = crate::exec::group_by_fast::detect_regexp_host_agg(
            &[GroupKeyExpr::RegexpReplace {
                col: 1,
                pattern: r"^https?://(?:www\.)?([^/]+)/.*$".into(),
                replacement: r"\1".into(),
            }],
            &[crate::exec::plan::AggItem {
                kind: crate::exec::plan::AggKind::CountStar,
                output_name: "c".into(),
            }],
        )
        .unwrap();
        let hs = ahash::RandomState::with_seeds(1, 2, 3, 4);
        let via_dict =
            crate::exec::group_by_fast::dict_host_buckets(&t.desc, None, &chunks, &plan, 4, &hs)
                .unwrap();
        assert!(
            via_dict.is_some(),
            "sorted dictionaries take the code-level path"
        );

        let rx = regex::bytes::Regex::new(r"(?s)^https?://(?:www\.)?([^/]+)/.*$").unwrap();
        let mut want: HashMap<String, (u64, u64, u64, String)> = HashMap::new();
        for (_, u) in &t.rows {
            let Some(u) = u.as_deref().filter(|u| !u.is_empty()) else {
                continue;
            };
            let host =
                String::from_utf8(rx.replace(u.as_bytes(), &b"$1"[..]).into_owned()).unwrap();
            let e = want.entry(host).or_insert((0, 0, 0, u.to_string()));
            e.0 += 1;
            e.1 += u.len() as u64;
            e.2 += u.chars().count() as u64;
            if u < e.3.as_str() {
                e.3 = u.to_string();
            }
        }
        for (avg_fn, having) in [
            ("octet_length", 0u64),
            ("length", 0),
            ("octet_length", 5_000),
        ] {
            let sql = format!(
                "SELECT REGEXP_REPLACE(u, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS host, \
                 AVG({avg_fn}(u)) AS l, COUNT(*) AS c, MIN(u) AS mn FROM t WHERE u <> '' \
                 GROUP BY host HAVING COUNT(*) > {having}"
            );
            let got = run(&t, &sql);
            let expected: Vec<_> = want.iter().filter(|(_, v)| v.0 > having).collect();
            assert_eq!(got.len(), expected.len(), "{sql}");
            assert!(!got.is_empty());
            for r in &got {
                let host = r["host"].as_str().unwrap();
                let (c, bytes, chars, mn) = &want[host];
                assert_eq!(r["c"].as_u64().unwrap(), *c, "{host}");
                let sum = if avg_fn == "length" { chars } else { bytes };
                let avg = r["l"].as_f64().unwrap();
                assert!((avg - *sum as f64 / *c as f64).abs() < 1e-9, "{host}");
                assert_eq!(r["mn"].as_str().unwrap(), mn, "{host}");
            }
        }
    }

    /// `(k, j, u)` brute-force counts over non-NULL `u`, optionally skipping empty strings.
    fn brute_int_str(t: &Table, skip_empty: bool) -> HashMap<(i64, i64, String), u64> {
        let mut m = HashMap::new();
        for (r, (k, u)) in t.rows.iter().enumerate() {
            let Some(u) = u else { continue };
            if skip_empty && u.is_empty() {
                continue;
            }
            // `j` restarts per part; recover it from the row's index within its part.
            let mut idx = r;
            for p in &t.desc.parts {
                let n = p.meta().row_count as usize;
                if idx < n {
                    break;
                }
                idx -= n;
            }
            let j = (idx % 7) as i64 * 1_000_000_007;
            *m.entry((*k as i64, j, u.clone())).or_insert(0) += 1;
        }
        m
    }

    /// Validate a `GROUP BY <int keys>, u ... ORDER BY c DESC LIMIT n` result against
    /// brute-force counts projected onto the queried integer keys.
    fn assert_int_str_topk(
        got: &[serde_json::Value],
        brute: &HashMap<(i64, i64, String), u64>,
        use_k: bool,
        use_j: bool,
        limit: usize,
    ) {
        let mut proj: HashMap<(i64, i64, String), u64> = HashMap::new();
        for ((k, j, u), c) in brute {
            let key = (
                if use_k { *k } else { 0 },
                if use_j { *j } else { 0 },
                u.clone(),
            );
            *proj.entry(key).or_insert(0) += c;
        }
        let mut want: Vec<u64> = proj.values().copied().collect();
        want.sort_unstable_by(|a, b| b.cmp(a));
        want.truncate(limit);
        let counts: Vec<u64> = got.iter().map(|r| r["c"].as_u64().unwrap()).collect();
        assert_eq!(counts, want);
        for r in got {
            let key = (
                if use_k { r["k"].as_i64().unwrap() } else { 0 },
                if use_j { r["j"].as_i64().unwrap() } else { 0 },
                r["u"].as_str().unwrap().to_string(),
            );
            assert_eq!(proj[&key], r["c"].as_u64().unwrap(), "{key:?}");
        }
    }

    fn search_phrase_parts(parts: usize, rows: usize, ndv: usize) -> Vec<Vec<Option<String>>> {
        (0..parts)
            .map(|p| {
                (0..rows)
                    .map(|i| {
                        // Mostly empty; skewed phrases so top groups are well separated.
                        Some(if i % 5 != 0 {
                            String::new()
                        } else if i % 3 == 0 {
                            format!("hot phrase {}", (i / 15 + p) % 40)
                        } else {
                            format!("phrase {:06}", (i / 5 * 7 + p) % ndv)
                        })
                    })
                    .collect()
            })
            .collect()
    }

    #[test]
    fn int_plus_dictionary_string_counts_match_brute_force() {
        // DictU16 (blocked) and DictU32 (blocked) string columns.
        for (rows, ndv, want_enc) in [
            (40_000, 6_000, ColEncoding::DictU16),
            (600_000, 100_000, ColEncoding::DictU32),
        ] {
            let t = table(search_phrase_parts(2, rows, ndv));
            assert_eq!(t.desc.parts[0].meta().columns[1].encoding, want_enc);
            let all = brute_int_str(&t, false);
            let nonempty = brute_int_str(&t, true);
            // One int key (fused `<> ''`, and unfiltered with empty-string runs).
            let q = "SELECT k, u, COUNT(*) AS c FROM t WHERE u <> '' GROUP BY k, u ORDER BY c DESC LIMIT 10";
            assert_int_str_topk(&run(&t, q), &nonempty, true, false, 10);
            let q = "SELECT k, u, COUNT(*) AS c FROM t GROUP BY k, u ORDER BY c DESC LIMIT 10";
            assert_int_str_topk(&run(&t, q), &all, true, false, 10);
            // i64 + i32 keys.
            let q =
                "SELECT j, k, u, COUNT(*) AS c FROM t GROUP BY j, k, u ORDER BY c DESC LIMIT 10";
            assert_int_str_topk(&run(&t, q), &all, true, true, 10);
            // Two i64-wide keys (u128 path).
            let q = "SELECT k, j, u, COUNT(*) AS c FROM t WHERE k <> 3 GROUP BY k, j, u ORDER BY c DESC LIMIT 10";
            let filtered: HashMap<_, _> = all
                .iter()
                .filter(|((k, _, _), _)| *k != 3)
                .map(|(a, b)| (a.clone(), *b))
                .collect();
            assert_int_str_topk(&run(&t, q), &filtered, true, true, 10);
        }
    }
}
