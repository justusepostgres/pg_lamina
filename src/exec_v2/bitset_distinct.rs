//! `GROUP BY dict_col` top-K with `COUNT(DISTINCT int_col)` over one part, counted in
//! shared bitsets over the distinct column's integer-dictionary codes.
//!
//! Within one part an `IntDictU16` / `IntDictU32` column's codes are a dense `0..ndv`
//! numbering of its values, so one group's distinct values fit a bitset of `ndv` bits.
//! The group column's per-code row counts are exact `COUNT(*)`s (the only filter allowed
//! is `col <> ''`, which drops one code), so the groups worth evaluating are known before
//! any row is read:
//!
//! - `ORDER BY COUNT(*) DESC LIMIT k`: the `k` most frequent codes are the answer's groups.
//! - `ORDER BY COUNT(DISTINCT d) DESC LIMIT k`: a group has at most `COUNT(*)` distinct
//!   values. The most frequent groups are evaluated first; the `k`-th largest distinct
//!   count `L` then rules out every group with `COUNT(*) <= L`, and the remaining ones are
//!   evaluated in further batches.
//!
//! A batch is one parallel pass over the granules holding its groups: group and distinct
//! columns are read as codes (no dictionary expansion), a code-to-slot table selects rows,
//! runs of equal `(group, value)` touch the bitset once, and a bit is written only when it
//! is not yet set (the bitset word is prefetched a few rows ahead). `SUM` / `AVG` /
//! `COUNT(*)` accumulate per thread, read straight from NULL-free column slices.
//!
//! Distinct values are first marked in one shared owner byte per distinct-column code
//! (`ndv` bytes for up to [`MAX_SLOTS`] groups, instead of one `ndv`-bit bitset per group):
//! `0` = unseen, `s + 1` = seen only by slot `s`, [`MULTI`] = seen by several slots. A
//! value moving to [`MULTI`] records its `(slot, code)` pairs in per-thread overflow lists,
//! deduplicated per slot at the end. When the groups share too many values (the overflow
//! would outgrow its cap) the pass is abandoned and the batch is evaluated with per-group
//! bitsets instead.
//!
//! Owner bytes and bitsets live in process-local scratch buffers that the next run reuses
//! (bounded by a fraction of RAM): every batch first zeroes, across all workers, whatever
//! an earlier batch or query set, so no fresh mapping is faulted in on each query.
//!
//! A granule whose zone map shows a NULL-free constant summed column adds `rows * value`
//! per slot without decoding the column.

use std::sync::{
    atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering as AtomOrd},
    Arc, Mutex,
};

use crate::{
    exec_v2::{
        codes::{decode_codes, is_int_dict, load_granules, CodeDict, CodeGranule, ReadAs},
        filter::decode_col,
        group_by::PartCursorPool,
        heavy_topk::mask_chunks,
        plan::{
            AggItem, AggKind, CmpOp, GroupKeyExpr, GroupOrderSpec, GroupOutputItem, GroupOutputRef,
            HavingPred, NativePred,
        },
        pool::run_parallel,
        scan::{const_granule_i64, fixed_zone_maps, scan_chunks},
    },
    format_v2::{
        block_cache::effective_ram_bytes,
        index::{FixedZoneMap, KeyValue},
        non_empty::NonEmptyIndex,
        raw::{bit_is_set, RawGranule},
        reader::PartReader,
        ColType,
    },
    provider_v2::V2TableDesc,
};

/// Largest distinct-column dictionary (one bitset is `ndv / 8` bytes).
const MAX_DISTINCT_NDV: usize = 32_000_000;
/// Largest group-column dictionary (its counts and slot table are read whole).
const MAX_GROUP_NDV: usize = 1 << 20;
/// Slot table entry of a code outside the batch.
const NO_SLOT: u8 = u8::MAX;
/// Slot table entry of a code past the dictionary (corrupt data).
const BAD_CODE: u8 = u8::MAX - 1;
/// Most groups per batch (slots fit a `u8` below [`BAD_CODE`], and owner tags `slot + 1`
/// stay below [`MULTI`]).
const MAX_SLOTS: usize = 250;
/// Owner byte of a value seen by two or more slots.
const MULTI: u8 = u8::MAX;
/// Fewest overflow entries allowed before an owner pass gives up.
const MIN_OVERFLOW_CAP: usize = 65_536;
/// Entries of the per-thread cache that drops repeated overflow pairs.
const OVERFLOW_CACHE: usize = 4096;
/// Largest owner buffer kept for the next run (bytes; also at most RAM / 32).
const MAX_RETAINED_OWNER: u64 = 64 << 20;
/// Bytes per parallel owner tally / zeroing task.
const OWNER_CHUNK: usize = 1 << 20;
/// Fewest groups the first batch of a `COUNT(DISTINCT)` order evaluates: enough that the
/// bound it yields usually leaves no second batch.
const MIN_FIRST_SLOTS: usize = 96;
/// Bitset memory when the RAM limit is unknown.
const DEFAULT_BITSET_BUDGET: u64 = 256 << 20;
/// Upper bound of the bitset memory.
const MAX_BITSET_BUDGET: u64 = 256 << 20;
/// Upper bound of the bitset memory on hosts with at least [`LARGE_HOST_RAM`].
const MAX_BITSET_BUDGET_LARGE: u64 = 384 << 20;
const LARGE_HOST_RAM: u64 = 16 << 30;
/// Largest bitset scratch buffer kept for the next run (bytes; also at most RAM / 16).
const MAX_RETAINED_SCRATCH: u64 = 256 << 20;
/// Rows ahead whose bitset word is prefetched.
const PREFETCH_AHEAD: usize = 16;
/// Words per parallel popcount task.
const POPCOUNT_CHUNK: usize = 1 << 15;
/// Fewest words per thread when zeroing.
const ZERO_MIN_WORDS: usize = 1 << 15;

/// Per-group aggregate other than the distinct count.
#[derive(Clone, Copy)]
enum Agg {
    CountStar,
    Distinct,
    /// `SUM` / `AVG` of the next column of [`Plan::sum_cols`].
    Sum {
        avg: bool,
    },
}

struct Plan {
    part: usize,
    group_col: usize,
    group_ty: ColType,
    group_dict: CodeDict,
    dist_col: usize,
    /// Distinct-column dictionary entries.
    ndv: usize,
    /// Words per group bitset.
    words: usize,
    aggs: Vec<Agg>,
    /// Columns summed, in [`Acc::sums`] order.
    sum_cols: Vec<(usize, i64)>,
    order_by_distinct: bool,
    having: Option<HavingPred>,
    /// `.nemp` bitmask of the group column under `group_col <> ''`.
    nemp: Option<Arc<NonEmptyIndex>>,
}

/// Accumulators of one group.
#[derive(Clone, Default)]
struct Acc {
    count: u64,
    /// `(sum, non-NULL count)` per summed column.
    sums: Vec<(i128, u64)>,
}

impl Acc {
    fn merge(&mut self, o: &Acc) {
        self.count += o.count;
        for (a, b) in self.sums.iter_mut().zip(&o.sums) {
            a.0 += b.0;
            a.1 += b.1;
        }
    }
}

/// One evaluated group.
struct Group {
    code: u32,
    distinct: u64,
    acc: Acc,
}

fn is_int_type(ty: ColType) -> bool {
    matches!(
        ty,
        ColType::Bool
            | ColType::I16
            | ColType::I32
            | ColType::I64
            | ColType::Date32
            | ColType::TsMicro
    )
}

#[allow(clippy::too_many_arguments)]
fn build_plan(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    part: usize,
    group_keys: &[GroupKeyExpr],
    aggs: &[AggItem],
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    order_by: &[GroupOrderSpec],
) -> Result<Option<Plan>, String> {
    let ([GroupKeyExpr::Col(group_col)], [order]) = (group_keys, order_by) else {
        return Ok(None);
    };
    let group_col = *group_col;
    let GroupOutputRef::Agg(order_agg) = outputs[order.output_idx].item_ref else {
        return Ok(None);
    };
    if !order.descending {
        return Ok(None);
    }
    // Only `group_col <> ''` may filter: it removes one code and keeps counts exact.
    let skip_empty = match filter {
        None => false,
        Some(NativePred::Cmp {
            col,
            op: CmpOp::Neq,
            val: KeyValue::Utf8(s),
        }) if *col == group_col && s.is_empty() => true,
        Some(_) => return Ok(None),
    };
    let mut dist_col = None;
    let mut plan_aggs = Vec::with_capacity(aggs.len());
    let mut sum_cols = Vec::new();
    for a in aggs {
        plan_aggs.push(match a.kind {
            AggKind::CountStar => Agg::CountStar,
            AggKind::CountDistinct(d) if dist_col.is_none_or(|x| x == d) => {
                dist_col = Some(d);
                Agg::Distinct
            }
            AggKind::SumCol { col, add_const } | AggKind::AvgCol { col, add_const }
                if is_int_type(col_types[col]) =>
            {
                sum_cols.push((col, add_const));
                Agg::Sum {
                    avg: matches!(a.kind, AggKind::AvgCol { .. }),
                }
            }
            _ => return Ok(None),
        });
    }
    let Some(dist_col) = dist_col else {
        return Ok(None);
    };
    let order_by_distinct = match aggs[order_agg].kind {
        AggKind::CountStar => false,
        AggKind::CountDistinct(_) => true,
        _ => return Ok(None),
    };
    let reader = &desc.parts[part];
    let cols = &reader.meta().columns;
    if dist_col == group_col || cols[group_col].has_nulls || !is_int_dict(reader, dist_col) {
        return Ok(None);
    }
    let Some(group_dict) = CodeDict::open(reader, group_col)? else {
        return Ok(None);
    };
    if skip_empty && !matches!(group_dict, CodeDict::Str(_)) {
        return Ok(None);
    }
    let Some(dist_dict) = reader.int_dict(dist_col)? else {
        return Ok(None);
    };
    if dist_dict.len() > MAX_DISTINCT_NDV || group_dict.len() > MAX_GROUP_NDV {
        return Ok(None);
    }
    let nemp = if skip_empty {
        reader.non_empty_index(group_col)?
    } else {
        None
    };
    Ok(Some(Plan {
        part,
        group_col,
        group_ty: col_types[group_col],
        group_dict,
        dist_col,
        ndv: dist_dict.len(),
        words: dist_dict.len().div_ceil(64).max(1),
        aggs: plan_aggs,
        sum_cols,
        order_by_distinct,
        having,
        nemp,
    }))
}

/// Overflow entries (16 bytes each, with bookkeeping) an owner pass may collect before it
/// gives up: a quarter of the distinct values, bounded by an eighth of the bitset budget
/// (3M on a 24 GiB host, 1M on a 2 GiB pod), never below [`MIN_OVERFLOW_CAP`].
fn overflow_cap(ndv: usize, budget: u64) -> usize {
    let ram_cap = (budget as usize / 16 / 8).max(MIN_OVERFLOW_CAP);
    (ndv / 4).max(MIN_OVERFLOW_CAP).min(ram_cap)
}

/// Groups per batch that fit the bitset memory budget.
fn max_slots(words: usize) -> usize {
    let per = (words as u64 * 8).max(1);
    ((bitset_budget() / per) as usize).min(MAX_SLOTS)
}

/// Bitset memory: a sixteenth of RAM, capped (higher cap on hosts with 16 GiB or more).
fn bitset_budget() -> u64 {
    match effective_ram_bytes() {
        None => DEFAULT_BITSET_BUDGET,
        Some(r) if r >= LARGE_HOST_RAM => (r / 16).min(MAX_BITSET_BUDGET_LARGE),
        Some(r) => (r / 16).min(MAX_BITSET_BUDGET),
    }
}

// `zeroed_words` reinterprets a `Vec<u64>` allocation as `Vec<AtomicU64>`.
const _: () = assert!(
    std::mem::size_of::<u64>() == std::mem::size_of::<AtomicU64>()
        && std::mem::align_of::<u64>() == std::mem::align_of::<AtomicU64>()
);

/// `len` zeroed words. The allocation comes from the zeroing allocator, so pages are
/// mapped lazily and nothing is written here.
fn zeroed_words(len: usize) -> Vec<AtomicU64> {
    let mut v = std::mem::ManuallyDrop::new(vec![0u64; len]);
    // SAFETY: `AtomicU64` has the size, alignment (asserted above) and bit validity of
    // `u64`, so the allocation, length and capacity describe a valid `Vec<AtomicU64>`; the
    // original vector is not dropped.
    unsafe { Vec::from_raw_parts(v.as_mut_ptr().cast::<AtomicU64>(), v.len(), v.capacity()) }
}

/// Process-local scratch words of the last bitset run, reused by the next one.
struct Scratch {
    bits: Vec<AtomicU64>,
    /// Prefix that may hold set bits; zeroed before the next use.
    dirty: usize,
}

/// One retained scratch buffer (none while a run holds it).
static SCRATCH: Mutex<Option<Scratch>> = Mutex::new(None);

/// Shared bitsets of a run, taken from [`SCRATCH`] and returned to it on drop. Each
/// batch starts with [`Bitsets::begin`], which zeroes whatever an earlier batch or query
/// left set.
struct Bitsets {
    words: usize,
    bits: Vec<AtomicU64>,
    dirty: usize,
}

impl Bitsets {
    /// Room for `slots` bitsets of `words` words.
    fn take(slots: usize, words: usize) -> Self {
        let len = slots * words;
        let pooled = SCRATCH.lock().ok().and_then(|mut s| s.take());
        let (bits, dirty) = match pooled {
            Some(s) if s.bits.len() >= len => (s.bits, s.dirty),
            _ => (zeroed_words(len), 0),
        };
        Self { words, bits, dirty }
    }

    /// Zero (in parallel) every word a previous use may have set, and mark the first
    /// `slots` bitsets as in use.
    fn begin(&mut self, slots: usize, workers: usize) -> Result<(), String> {
        if slots
            .checked_mul(self.words)
            .is_none_or(|n| n > self.bits.len())
        {
            return Err("internal: bitset batch too large".into());
        }
        zero_parallel(&self.bits[..self.dirty], workers);
        self.dirty = slots * self.words;
        Ok(())
    }

    #[inline(always)]
    fn prefetch(&self, slot: usize, code: u32) {
        #[cfg(target_arch = "x86_64")]
        {
            use std::arch::x86_64::{_mm_prefetch, _MM_HINT_T0};
            let p = self
                .bits
                .as_ptr()
                .wrapping_add(slot * self.words + (code as usize >> 6));
            // SAFETY: SSE is part of the x86_64 baseline, and a prefetch is only a hint:
            // it never dereferences `p` architecturally, so even a NULL row's arbitrary
            // code is harmless.
            unsafe { _mm_prefetch::<_MM_HINT_T0>(p.cast::<i8>()) };
        }
        #[cfg(not(target_arch = "x86_64"))]
        let _ = (slot, code);
    }

    #[inline(always)]
    fn set(&self, slot: usize, code: u32) -> Result<(), String> {
        let w = self
            .bits
            .get(slot * self.words + (code as usize >> 6))
            .filter(|_| (code as usize >> 6) < self.words)
            .ok_or("dictionary code out of range")?;
        let m = 1u64 << (code & 63);
        // Read first: most values repeat, and a load does not take the cache line.
        if w.load(AtomOrd::Relaxed) & m == 0 {
            w.fetch_or(m, AtomOrd::Relaxed);
        }
        Ok(())
    }

    /// Set bits of the first `slots` bitsets, counted in word ranges across `workers`.
    fn popcounts(&self, slots: usize, workers: usize) -> Vec<u64> {
        let per_slot = self.words.div_ceil(POPCOUNT_CHUNK).max(1);
        let tasks = slots * per_slot;
        let next = AtomicUsize::new(0);
        let parts = run_parallel(workers.clamp(1, tasks.max(1)), |_| {
            let mut out = vec![0u64; slots];
            loop {
                let t = next.fetch_add(1, AtomOrd::Relaxed);
                if t >= tasks {
                    break out;
                }
                let (s, c) = (t / per_slot, t % per_slot);
                let lo = s * self.words + c * POPCOUNT_CHUNK;
                let hi = (lo + POPCOUNT_CHUNK).min((s + 1) * self.words);
                out[s] += self.bits[lo..hi]
                    .iter()
                    .map(|w| u64::from(w.load(AtomOrd::Relaxed).count_ones()))
                    .sum::<u64>();
            }
        });
        let mut out = vec![0u64; slots];
        for p in parts {
            for (a, b) in out.iter_mut().zip(p) {
                *a += b;
            }
        }
        out
    }
}

/// Bytes a scratch buffer may keep for the next run: `ram / divisor`, at most `cap`.
fn retained_limit(divisor: u64, cap: u64) -> u64 {
    effective_ram_bytes().map_or(cap, |r| (r / divisor).min(cap))
}

/// Whether a scratch buffer of `bytes` is kept for the next run: only in the long-lived
/// background worker (and unit tests), and only within `ram / divisor` (at most `cap`).
/// Plain backends free their scratch after every query.
fn retain_scratch(bytes: u64, divisor: u64, cap: u64) -> bool {
    (crate::bgworker::is_serving() || cfg!(test)) && bytes <= retained_limit(divisor, cap)
}

impl Drop for Bitsets {
    fn drop(&mut self) {
        if !retain_scratch(self.bits.len() as u64 * 8, 16, MAX_RETAINED_SCRATCH) {
            return;
        }
        let bits = std::mem::take(&mut self.bits);
        if let Ok(mut s) = SCRATCH.lock() {
            // Keep the larger buffer.
            if s.as_ref().is_none_or(|o| o.bits.len() < bits.len()) {
                *s = Some(Scratch {
                    bits,
                    dirty: self.dirty,
                });
            }
        }
    }
}

/// Store zero to every word of `w`, split across `workers`.
fn zero_parallel(w: &[AtomicU64], workers: usize) {
    if w.is_empty() {
        return;
    }
    let n = workers.clamp(1, w.len().div_ceil(ZERO_MIN_WORDS));
    let per = w.len().div_ceil(n);
    run_parallel(n, |t| {
        let lo = (t * per).min(w.len());
        let hi = (lo + per).min(w.len());
        w[lo..hi].iter().for_each(|x| x.store(0, AtomOrd::Relaxed));
    });
}

/// Store zero to every byte of `w`, split across `workers`.
fn zero_parallel_u8(w: &[AtomicU8], workers: usize) {
    if w.is_empty() {
        return;
    }
    let n = workers.clamp(1, w.len().div_ceil(OWNER_CHUNK));
    let per = w.len().div_ceil(n);
    run_parallel(n, |t| {
        let lo = (t * per).min(w.len());
        let hi = (lo + per).min(w.len());
        w[lo..hi].iter().for_each(|x| x.store(0, AtomOrd::Relaxed));
    });
}

/// `len` zeroed owner bytes (lazily mapped, like [`zeroed_words`]).
fn zeroed_bytes(len: usize) -> Vec<AtomicU8> {
    let mut v = std::mem::ManuallyDrop::new(vec![0u8; len]);
    // SAFETY: `AtomicU8` has the size, alignment and bit validity of `u8`, so the
    // allocation, length and capacity describe a valid `Vec<AtomicU8>`; the original
    // vector is not dropped.
    unsafe { Vec::from_raw_parts(v.as_mut_ptr().cast::<AtomicU8>(), v.len(), v.capacity()) }
}

/// Process-local owner bytes of the last owner pass, reused by the next one.
struct OwnerScratch {
    bytes: Vec<AtomicU8>,
    /// Prefix that may be non-zero.
    dirty: usize,
}

/// One retained owner buffer (none while a run holds it).
static OWNER_SCRATCH: Mutex<Option<OwnerScratch>> = Mutex::new(None);

/// Shared owner bytes of a run (one per distinct-column code), taken from
/// [`OWNER_SCRATCH`] and returned to it on drop.
struct Owners {
    len: usize,
    bytes: Vec<AtomicU8>,
    dirty: usize,
}

impl Owners {
    fn take(len: usize) -> Self {
        let pooled = OWNER_SCRATCH.lock().ok().and_then(|mut s| s.take());
        let (bytes, dirty) = match pooled {
            Some(s) if s.bytes.len() >= len => (s.bytes, s.dirty),
            _ => (zeroed_bytes(len), 0),
        };
        Self { len, bytes, dirty }
    }

    /// Zero (in parallel) every byte a previous pass may have set.
    fn begin(&mut self, workers: usize) {
        zero_parallel_u8(&self.bytes[..self.dirty], workers);
        self.dirty = self.len;
    }

    fn owner(&self) -> &[AtomicU8] {
        &self.bytes[..self.len]
    }
}

impl Drop for Owners {
    fn drop(&mut self) {
        if !retain_scratch(self.bytes.len() as u64, 32, MAX_RETAINED_OWNER) {
            return;
        }
        let kept = std::mem::take(&mut self.bytes);
        if let Ok(mut s) = OWNER_SCRATCH.lock() {
            if s.as_ref().is_none_or(|o| o.bytes.len() < kept.len()) {
                *s = Some(OwnerScratch {
                    bytes: kept,
                    dirty: self.dirty,
                });
            }
        }
    }
}

/// Shared state of one owner pass over a batch.
struct OwnerPass<'a> {
    owner: &'a [AtomicU8],
    /// Overflow entries over all threads (updated once per granule).
    total: AtomicUsize,
    cap: usize,
    aborted: AtomicBool,
}

impl OwnerPass<'_> {
    /// Add a thread's `new` overflow entries (it now holds `held`); give up past the cap.
    fn note(&self, new: usize, held: usize) {
        if new == 0 {
            return;
        }
        let total = self.total.fetch_add(new, AtomOrd::Relaxed) + new;
        if total > self.cap || held > self.cap {
            self.aborted.store(true, AtomOrd::Relaxed);
        }
    }
}

/// Per-thread overflow of an owner pass: `(slot << 32) | code` pairs, and a direct-mapped
/// cache of recent pairs so a value repeated in a slot is not pushed again and again.
struct Overflow {
    pairs: Vec<u64>,
    cache: Vec<u64>,
}

impl Overflow {
    fn new() -> Self {
        Self {
            pairs: Vec::new(),
            cache: Vec::new(),
        }
    }

    #[inline(always)]
    fn push(&mut self, slot: u32, code: u32) {
        let pair = (u64::from(slot) << 32) | u64::from(code);
        if self.cache.is_empty() {
            // A slot is at most `MAX_SLOTS`, so no pair equals the empty mark.
            self.cache.resize(OVERFLOW_CACHE, u64::MAX);
        }
        let h = (pair.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 52) as usize & (OVERFLOW_CACHE - 1);
        if self.cache[h] != pair {
            self.cache[h] = pair;
            self.pairs.push(pair);
        }
    }
}

/// Where [`mark_distinct`] records a `(slot, code)` sighting.
trait Marker {
    fn prefetch(&self, slot: usize, code: u32);
    fn set(&mut self, slot: u8, code: u32) -> Result<(), String>;
}

impl Marker for &Bitsets {
    #[inline(always)]
    fn prefetch(&self, slot: usize, code: u32) {
        Bitsets::prefetch(self, slot, code);
    }

    #[inline(always)]
    fn set(&mut self, slot: u8, code: u32) -> Result<(), String> {
        Bitsets::set(self, slot as usize, code)
    }
}

/// [`Marker`] of one thread in an owner pass.
struct OwnerMark<'a> {
    owner: &'a [AtomicU8],
    overflow: &'a mut Overflow,
}

impl Marker for OwnerMark<'_> {
    #[inline(always)]
    fn prefetch(&self, _: usize, code: u32) {
        #[cfg(target_arch = "x86_64")]
        {
            use std::arch::x86_64::{_mm_prefetch, _MM_HINT_T0};
            let p = self.owner.as_ptr().wrapping_add(code as usize);
            // SAFETY: a prefetch is only a hint and never dereferences `p`
            // architecturally, so an out-of-range code is harmless.
            unsafe { _mm_prefetch::<_MM_HINT_T0>(p.cast::<i8>()) };
        }
        #[cfg(not(target_arch = "x86_64"))]
        let _ = code;
    }

    #[inline(always)]
    fn set(&mut self, slot: u8, code: u32) -> Result<(), String> {
        let cell = self
            .owner
            .get(code as usize)
            .ok_or("dictionary code out of range")?;
        let tag = slot + 1;
        let mut cur = cell.load(AtomOrd::Relaxed);
        if cur == tag {
            return Ok(());
        }
        if cur == 0 {
            match cell.compare_exchange(0, tag, AtomOrd::Relaxed, AtomOrd::Relaxed) {
                Ok(_) => return Ok(()),
                Err(actual) => cur = actual,
            }
            if cur == tag {
                return Ok(());
            }
        }
        if cur != MULTI {
            // Another slot owns the value. Cells only move `0 -> tag -> MULTI`, so a
            // failed exchange means another thread already moved it to `MULTI` (and
            // recorded the previous owner).
            if cell
                .compare_exchange(cur, MULTI, AtomOrd::Relaxed, AtomOrd::Relaxed)
                .is_ok()
            {
                self.overflow.push(u32::from(cur - 1), code);
            }
        }
        self.overflow.push(u32::from(slot), code);
        Ok(())
    }
}

/// Distinct counts of the first `slots` slots after an owner pass: owner bytes tallied in
/// parallel chunks, plus each slot's deduplicated overflow codes.
fn owner_counts(
    owner: &[AtomicU8],
    overflows: Vec<Vec<u64>>,
    slots: usize,
    workers: usize,
) -> Vec<u64> {
    let tasks = owner.len().div_ceil(OWNER_CHUNK);
    let next = AtomicUsize::new(0);
    let parts = run_parallel(workers.clamp(1, tasks.max(1)), |_| {
        let mut n = [0u64; 256];
        loop {
            let t = next.fetch_add(1, AtomOrd::Relaxed);
            if t >= tasks {
                break n;
            }
            let lo = t * OWNER_CHUNK;
            let hi = (lo + OWNER_CHUNK).min(owner.len());
            for b in &owner[lo..hi] {
                n[b.load(AtomOrd::Relaxed) as usize] += 1;
            }
        }
    });
    let mut out = vec![0u64; slots];
    for p in &parts {
        for (s, o) in out.iter_mut().enumerate() {
            *o += p[s + 1];
        }
    }
    // Overflow codes per slot, sorted and deduplicated in parallel across slots.
    let mut per_slot: Vec<Vec<u32>> = vec![Vec::new(); slots];
    for v in &overflows {
        for &x in v {
            per_slot[(x >> 32) as usize].push(x as u32);
        }
    }
    drop(overflows);
    let cells: Vec<Mutex<Vec<u32>>> = per_slot.into_iter().map(Mutex::new).collect();
    let next = AtomicUsize::new(0);
    let counted = run_parallel(workers.clamp(1, slots.max(1)), |_| {
        let mut got = Vec::new();
        loop {
            let s = next.fetch_add(1, AtomOrd::Relaxed);
            let Some(cell) = cells.get(s) else {
                break got;
            };
            let mut v = std::mem::take(&mut *cell.lock().unwrap());
            if !v.is_empty() {
                v.sort_unstable();
                v.dedup();
                got.push((s, v.len() as u64));
            }
        }
    });
    for (s, n) in counted.into_iter().flatten() {
        out[s] += n;
    }
    out
}

/// Append the rows of `gc` whose code has a slot in `lut` (at least `1 << 16` entries,
/// [`NO_SLOT`] for codes outside the batch, [`BAD_CODE`] past the dictionary).
fn gather_slots(
    gc: &CodeGranule<'_>,
    lut: &[u8],
    rows: &mut Vec<u16>,
    slots: &mut Vec<u8>,
) -> Result<(), String> {
    #[inline(always)]
    fn run<const W: usize>(
        codes: &[[u8; W]],
        slot_of: impl Fn([u8; W]) -> u8,
        rows: &mut [u16],
        slots: &mut [u8],
    ) -> (usize, bool) {
        let (mut k, mut bad) = (0usize, false);
        for (r, &b) in codes.iter().enumerate() {
            let s = slot_of(b);
            // Branch-free: always write, advance only on a slot.
            rows[k] = r as u16;
            slots[k] = s;
            k += usize::from(s < BAD_CODE);
            bad |= s == BAD_CODE;
        }
        (k, bad)
    }
    let (_, bytes, width) = gc.parts();
    let n = bytes.len() / width;
    rows.clear();
    slots.clear();
    rows.resize(n, 0);
    slots.resize(n, 0);
    let (k, bad) = if width == 2 {
        let lut16: &[u8; 1 << 16] = lut[..1 << 16].try_into().unwrap();
        run(
            bytes.as_chunks::<2>().0,
            |b| lut16[usize::from(u16::from_le_bytes(b))],
            rows,
            slots,
        )
    } else {
        run(
            bytes.as_chunks::<4>().0,
            |b| {
                lut.get(u32::from_le_bytes(b) as usize)
                    .copied()
                    .unwrap_or(BAD_CODE)
            },
            rows,
            slots,
        )
    };
    if bad {
        return Err("dictionary code out of range".into());
    }
    rows.truncate(k);
    slots.truncate(k);
    Ok(())
}

/// [`gather_slots`] restricted to the ascending rows `at`.
fn gather_slots_at(
    gc: &CodeGranule<'_>,
    lut: &[u8],
    at: &[u16],
    rows: &mut Vec<u16>,
    slots: &mut Vec<u8>,
) -> Result<(), String> {
    const BAD: &str = "dictionary code out of range";
    let (_, bytes, width) = gc.parts();
    rows.clear();
    slots.clear();
    for &r in at {
        let i = r as usize * width;
        let b = bytes.get(i..i + width).ok_or(BAD)?;
        let code = if width == 2 {
            usize::from(u16::from_le_bytes([b[0], b[1]]))
        } else {
            u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize
        };
        match lut.get(code).copied().unwrap_or(BAD_CODE) {
            BAD_CODE => return Err(BAD.into()),
            NO_SLOT => {}
            s => {
                rows.push(r);
                slots.push(s);
            }
        }
    }
    Ok(())
}

/// Mark every valid `(slot, code of dc at row)` pair, prefetching ahead.
fn mark_distinct<M: Marker>(
    dc: &CodeGranule<'_>,
    rows: &[u16],
    slots: &[u8],
    bits: &mut M,
) -> Result<(), String> {
    #[inline(always)]
    fn run<const W: usize, M: Marker>(
        codes: &[[u8; W]],
        dec: impl Fn([u8; W]) -> u32,
        valid: impl Fn(usize) -> bool,
        rows: &[u16],
        slots: &[u8],
        bits: &mut M,
    ) -> Result<(), String> {
        let mut prev = (NO_SLOT, u32::MAX);
        for (i, (&r, &s)) in rows.iter().zip(slots).enumerate() {
            if let (Some(&r2), Some(&s2)) =
                (rows.get(i + PREFETCH_AHEAD), slots.get(i + PREFETCH_AHEAD))
            {
                bits.prefetch(s2 as usize, dec(codes[r2 as usize]));
            }
            let r = r as usize;
            if !valid(r) {
                continue;
            }
            let d = dec(codes[r]);
            if (s, d) != prev {
                prev = (s, d);
                bits.set(s, d)?;
            }
        }
        Ok(())
    }
    let (valid, bytes, width) = dc.parts();
    let c2 = bytes.as_chunks::<2>().0;
    let c4 = bytes.as_chunks::<4>().0;
    let d2 = |b: [u8; 2]| u32::from(u16::from_le_bytes(b));
    match (valid, width) {
        (None, 2) => run(c2, d2, |_| true, rows, slots, bits),
        (None, _) => run(c4, u32::from_le_bytes, |_| true, rows, slots, bits),
        (Some(v), 2) => run(c2, d2, |r| bit_is_set(v, r), rows, slots, bits),
        (Some(v), _) => run(
            c4,
            u32::from_le_bytes,
            |r| bit_is_set(v, r),
            rows,
            slots,
            bits,
        ),
    }
}

/// Add column `j`'s values at `rows` into their slots' sums. `slot_rows` holds each
/// slot's row count in `rows`, used as the non-NULL count of a column without NULLs.
#[allow(clippy::too_many_arguments)]
fn sum_into(
    raw: &RawGranule<'_>,
    add: i64,
    j: usize,
    rows: &[u16],
    slots: &[u8],
    slot_rows: &[u32],
    accs: &mut [Acc],
    tmp: &mut Vec<i64>,
) -> Result<(), String> {
    /// Sum a non-NULL column of `W`-byte values into `i64` per slot (a granule of at most
    /// `1 << 16` rows of `i32` cannot overflow it).
    #[inline(always)]
    fn small<const W: usize>(
        bytes: &[u8],
        dec: impl Fn([u8; W]) -> i64,
        rows: &[u16],
        slots: &[u8],
        tmp: &mut [i64],
    ) {
        let vals = bytes.as_chunks::<W>().0;
        for (&r, &s) in rows.iter().zip(slots) {
            tmp[s as usize] += dec(vals[r as usize]);
        }
    }
    let fast = add == 0
        && match *raw {
            RawGranule::I16 {
                valid: None, bytes, ..
            } => {
                tmp.clear();
                tmp.resize(accs.len(), 0);
                small::<2>(
                    bytes,
                    |b| i64::from(i16::from_le_bytes(b)),
                    rows,
                    slots,
                    tmp,
                );
                true
            }
            RawGranule::I32 {
                valid: None, bytes, ..
            }
            | RawGranule::Date32 {
                valid: None, bytes, ..
            } => {
                tmp.clear();
                tmp.resize(accs.len(), 0);
                small::<4>(
                    bytes,
                    |b| i64::from(i32::from_le_bytes(b)),
                    rows,
                    slots,
                    tmp,
                );
                true
            }
            RawGranule::I64 {
                valid: None, bytes, ..
            }
            | RawGranule::TsMicro {
                valid: None, bytes, ..
            } => {
                let vals = bytes.as_chunks::<8>().0;
                for (&r, &s) in rows.iter().zip(slots) {
                    accs[s as usize].sums[j].0 += i128::from(i64::from_le_bytes(vals[r as usize]));
                }
                tmp.clear();
                tmp.resize(accs.len(), 0);
                true
            }
            _ => false,
        };
    if fast {
        for ((a, &t), &n) in accs.iter_mut().zip(tmp.iter()).zip(slot_rows) {
            a.sums[j].0 += i128::from(t);
            a.sums[j].1 += u64::from(n);
        }
        return Ok(());
    }
    for (&r, &s) in rows.iter().zip(slots) {
        if let Some(v) = raw.get_i64(r as usize) {
            if add != 0 {
                v.checked_add(add).ok_or("bigint out of range")?;
            }
            let e = &mut accs[s as usize].sums[j];
            e.0 += i128::from(v) + i128::from(add);
            e.1 += 1;
        }
    }
    Ok(())
}

/// Matched `(slot, code)` pairs a fused scan holds back after prefetching their bits.
const RING: usize = 16;

/// One fused pass over a granule: the slot of each row's group code (`slot_of`, a
/// [`NO_SLOT`] or [`BAD_CODE`] row is skipped), `on_row(row, slot)` for every matched row,
/// and every distinct-column code (no NULLs) marked. Marks are prefetched and applied
/// [`RING`] matches later; adjacent repeats are marked once.
#[inline(always)]
fn fused_scan<const GW: usize, const DW: usize, M: Marker>(
    gcodes: &[[u8; GW]],
    dcodes: &[[u8; DW]],
    slot_of: impl Fn([u8; GW]) -> u8,
    ddec: impl Fn([u8; DW]) -> u32,
    marker: &mut M,
    mut on_row: impl FnMut(usize, usize),
) -> Result<(), String> {
    let mut ring = [(NO_SLOT, 0u32); RING];
    let mut head = 0usize;
    let mut prev = (NO_SLOT, u32::MAX);
    let mut bad = false;
    for (r, (&g, &d)) in gcodes.iter().zip(dcodes).enumerate() {
        let s = slot_of(g);
        if s >= BAD_CODE {
            bad |= s == BAD_CODE;
            continue;
        }
        on_row(r, s as usize);
        let d = ddec(d);
        if (s, d) == prev {
            continue;
        }
        prev = (s, d);
        marker.prefetch(s as usize, d);
        let (old_s, old_d) = std::mem::replace(&mut ring[head], (s, d));
        head = (head + 1) % RING;
        if old_s != NO_SLOT {
            marker.set(old_s, old_d)?;
        }
    }
    for i in 0..RING {
        let (s, d) = ring[(head + i) % RING];
        if s != NO_SLOT {
            marker.set(s, d)?;
        }
    }
    if bad {
        return Err("dictionary code out of range".into());
    }
    Ok(())
}

/// [`fused_scan`] over little-endian group codes `gc` and distinct codes `dc` of `gw` and
/// `dw` bytes each, with group slots from `lut` (see [`gather_slots`]).
fn fused_scan_widths<M: Marker>(
    (gc, gw): (&[u8], usize),
    (dc, dw): (&[u8], usize),
    lut: &[u8],
    marker: &mut M,
    on_row: impl FnMut(usize, usize),
) -> Result<(), String> {
    let lut16: &[u8; 1 << 16] = lut[..1 << 16].try_into().unwrap();
    let s2 = |b: [u8; 2]| lut16[usize::from(u16::from_le_bytes(b))];
    let s4 = |b: [u8; 4]| {
        lut.get(u32::from_le_bytes(b) as usize)
            .copied()
            .unwrap_or(BAD_CODE)
    };
    let d2 = |b: [u8; 2]| u32::from(u16::from_le_bytes(b));
    let (g2, g4) = (gc.as_chunks::<2>().0, gc.as_chunks::<4>().0);
    let (c2, c4) = (dc.as_chunks::<2>().0, dc.as_chunks::<4>().0);
    match (gw, dw) {
        (2, 2) => fused_scan(g2, c2, s2, d2, marker, on_row),
        (2, _) => fused_scan(g2, c4, s2, u32::from_le_bytes, marker, on_row),
        (_, 2) => fused_scan(g4, c2, s4, d2, marker, on_row),
        _ => fused_scan(g4, c4, s4, u32::from_le_bytes, marker, on_row),
    }
}

/// `(little-endian bytes, width)` of a NULL-free code view or `I16` / `I32` / `Date32`
/// granule, `None` otherwise.
fn plain_bytes<'a>(raw: &RawGranule<'a>) -> Option<(&'a [u8], usize)> {
    match *raw {
        RawGranule::I16 {
            valid: None, bytes, ..
        } => Some((bytes, 2)),
        RawGranule::I32 {
            valid: None, bytes, ..
        }
        | RawGranule::Date32 {
            valid: None, bytes, ..
        } => Some((bytes, 4)),
        _ => None,
    }
}

/// Where one batch marks its distinct values.
#[derive(Clone, Copy)]
enum Marks<'a> {
    /// Per-slot bitsets, zero in the first `batch.len()` bitsets ([`Bitsets::begin`]).
    Bits(&'a Bitsets),
    /// Zeroed owner bytes ([`Owners::begin`]).
    Owner(&'a OwnerPass<'a>),
}

/// Evaluate the groups `batch` (group codes) in one pass; `batch_counts` holds their exact
/// row counts. `None` when an owner pass gave up (too many values shared between groups).
fn eval_batch(
    desc: &V2TableDesc,
    chunks: &[(usize, Vec<usize>)],
    plan: &Plan,
    batch: &[u32],
    batch_counts: &[u32],
    marks: Marks<'_>,
    workers: usize,
) -> Result<Option<Vec<Group>>, String> {
    let reader = &desc.parts[plan.part];
    let cols = &reader.meta().columns;
    let dict_len = plan.group_dict.len();
    let mut lut = vec![NO_SLOT; dict_len.max(1 << 16)];
    lut[dict_len..].fill(BAD_CODE);
    for (s, &c) in batch.iter().enumerate() {
        lut[c as usize] = s as u8;
    }
    let masked;
    let mut chunks = match reader.codes_to_granule_mask(plan.group_col, batch)? {
        Some(mask) => {
            masked = mask_chunks(chunks, &mask);
            &masked
        }
        None => chunks,
    };
    // Granules without a non-empty group value hold no row of the batch.
    let pruned: Vec<(usize, Vec<usize>)>;
    if let Some(nemp) = &plan.nemp {
        pruned = chunks
            .iter()
            .map(|(p, gs)| {
                let kept = gs.iter().copied().filter(|&g| nemp.granule_count(g) > 0);
                (*p, kept.collect::<Vec<_>>())
            })
            .filter(|(_, gs)| !gs.is_empty())
            .collect();
        chunks = &pruned;
    }
    // Zone maps of the summed columns: a NULL-free constant granule is summed unread.
    let zms: Vec<Option<&[FixedZoneMap]>> = plan
        .sum_cols
        .iter()
        .map(|&(c, _)| fixed_zone_maps(reader, c).ok().flatten())
        .collect();
    // Summed columns without NULLs: their non-NULL count is the group's row count.
    let no_nulls: Vec<bool> = plan
        .sum_cols
        .iter()
        .map(|&(c, _)| !cols[c].has_nulls)
        .collect();
    let dist_no_nulls = !cols[plan.dist_col].has_nulls;
    let num_cols = cols.len();
    let empty = Acc {
        count: 0,
        sums: vec![(0, 0); plan.sum_cols.len()],
    };
    let scans = scan_chunks(
        desc,
        None,
        chunks,
        workers,
        || Scan {
            accs: vec![empty.clone(); batch.len()],
            rows: Vec::new(),
            slots: Vec::new(),
            slot_rows: vec![0; batch.len()],
            tmp: Vec::new(),
            overflow: Overflow::new(),
            sparse: Vec::new(),
        },
        |st, _, part, g, pool, _| {
            if let Marks::Owner(o) = marks {
                if o.aborted.load(AtomOrd::Relaxed) {
                    return Ok(());
                }
            }
            let rows = part.meta().granule_row_count(g);
            // A sparse granule of the `.nemp` bitmask probes only its non-empty rows.
            let sparse = match &plan.nemp {
                Some(n) if (n.granule_count(g) as usize) * 2 < rows => {
                    n.collect_rows(g, rows, &mut st.sparse)?;
                    true
                }
                _ => false,
            };
            // Constant summed columns of this granule (zone maps), and the one other
            // summed column a fused pass can add inline.
            let mut tally = false;
            let mut fused = dist_no_nulls && !sparse;
            let mut inline_sum = None;
            for (j, &(col, add)) in plan.sum_cols.iter().enumerate() {
                match const_granule_i64(zms[j], g) {
                    Some(v) => tally |= v != 0 || add != 0 || !no_nulls[j],
                    // `SUM(x)` and `AVG(x)` share the one inline column.
                    None if add == 0 && inline_sum == Some(col) => {}
                    // The group and distinct columns are read as codes in the fused
                    // pass, so their values take the unfused path.
                    None if inline_sum.is_none()
                        && add == 0
                        && no_nulls[j]
                        && col != plan.group_col
                        && col != plan.dist_col
                        && matches!(
                            cols[col].col_type,
                            ColType::I16 | ColType::I32 | ColType::Date32
                        ) =>
                    {
                        inline_sum = Some(col)
                    }
                    None => fused = false,
                }
            }
            if fused
                && fused_granule(
                    st,
                    part,
                    pool,
                    g,
                    rows,
                    (plan, &lut, marks, num_cols),
                    tally,
                    inline_sum,
                )?
            {
                return add_const_sums(plan, &zms, g, &mut st.accs, &st.slot_rows, tally);
            }
            {
                let gc = decode_codes(part, &mut pool.cursors, plan.group_col, g, rows)?;
                if sparse {
                    gather_slots_at(&gc, &lut, &st.sparse, &mut st.rows, &mut st.slots)?;
                } else {
                    gather_slots(&gc, &lut, &mut st.rows, &mut st.slots)?;
                }
            }
            if st.rows.is_empty() {
                return Ok(());
            }
            if !plan.sum_cols.is_empty() {
                st.slot_rows.fill(0);
                for &s in &st.slots {
                    st.slot_rows[s as usize] += 1;
                }
            }
            {
                let dc = decode_codes(part, &mut pool.cursors, plan.dist_col, g, rows)?;
                match marks {
                    Marks::Bits(b) => mark_distinct(&dc, &st.rows, &st.slots, &mut &*b)?,
                    Marks::Owner(o) => {
                        let before = st.overflow.pairs.len();
                        let mut m = OwnerMark {
                            owner: o.owner,
                            overflow: &mut st.overflow,
                        };
                        mark_distinct(&dc, &st.rows, &st.slots, &mut m)?;
                        let held = st.overflow.pairs.len();
                        o.note(held - before, held);
                    }
                }
            }
            add_const_sums(plan, &zms, g, &mut st.accs, &st.slot_rows, true)?;
            for (j, &(col, add)) in plan.sum_cols.iter().enumerate() {
                if const_granule_i64(zms[j], g).is_some() {
                    continue;
                }
                let raw = decode_col(part, &mut pool.cursors, col, g, rows)?;
                sum_into(
                    &raw,
                    add,
                    j,
                    &st.rows,
                    &st.slots,
                    &st.slot_rows,
                    &mut st.accs,
                    &mut st.tmp,
                )?;
            }
            Ok(())
        },
    )?;
    if let Marks::Owner(o) = marks {
        if o.aborted.load(AtomOrd::Relaxed) {
            return Ok(None);
        }
    }
    let mut accs = vec![empty; batch.len()];
    let mut overflows = Vec::new();
    for s in scans {
        for (a, b) in accs.iter_mut().zip(&s.accs) {
            a.merge(b);
        }
        if !s.overflow.pairs.is_empty() {
            overflows.push(s.overflow.pairs);
        }
    }
    // Exact row counts: the group's `COUNT(*)`, and the non-NULL count of every summed
    // column without NULLs.
    for (a, &n) in accs.iter_mut().zip(batch_counts) {
        a.count = u64::from(n);
        for (e, _) in a.sums.iter_mut().zip(&no_nulls).filter(|(_, nn)| **nn) {
            e.1 = u64::from(n);
        }
    }
    let distinct = match marks {
        Marks::Bits(bits) => bits.popcounts(batch.len(), workers),
        Marks::Owner(o) => owner_counts(o.owner, overflows, batch.len(), workers),
    };
    Ok(Some(
        batch
            .iter()
            .zip(accs)
            .zip(distinct)
            .map(|((&code, acc), distinct)| Group {
                code,
                distinct,
                acc,
            })
            .collect(),
    ))
}

/// Add the zone-map constant summed columns of granule `g` into `accs` (`slot_rows`: the
/// granule's rows per slot, valid when `tally` is set; without it every constant is a
/// zero sum of a column without NULLs and only counts as skipped).
fn add_const_sums(
    plan: &Plan,
    zms: &[Option<&[FixedZoneMap]>],
    g: usize,
    accs: &mut [Acc],
    slot_rows: &[u32],
    tally: bool,
) -> Result<(), String> {
    // No row of the batch in this granule: nothing to add, and no constant to check.
    let tally = tally && slot_rows.iter().any(|&n| n > 0);
    for (j, &(_, add)) in plan.sum_cols.iter().enumerate() {
        let Some(v) = const_granule_i64(zms[j], g) else {
            continue;
        };
        #[cfg(test)]
        tests::ZM_SKIPS.with(|n| n.set(n.get() + 1));
        if !tally {
            continue;
        }
        if add != 0 {
            v.checked_add(add).ok_or("bigint out of range")?;
        }
        let per = i128::from(v) + i128::from(add);
        for (a, &n) in accs.iter_mut().zip(slot_rows) {
            a.sums[j].0 += per * i128::from(n);
            a.sums[j].1 += u64::from(n);
        }
    }
    Ok(())
}

/// Per-thread state of one batch scan.
struct Scan {
    accs: Vec<Acc>,
    rows: Vec<u16>,
    slots: Vec<u8>,
    /// Rows per slot in the current granule.
    slot_rows: Vec<u32>,
    tmp: Vec<i64>,
    overflow: Overflow,
    /// Non-empty rows of the current granule from the `.nemp` bitmask.
    sparse: Vec<u16>,
}

/// [`fused_scan_widths`] marking into `marks` (an owner pass records its overflow in
/// `overflow`).
fn fused_marks(
    gc: (&[u8], usize),
    dc: (&[u8], usize),
    lut: &[u8],
    marks: Marks<'_>,
    overflow: &mut Overflow,
    on_row: impl FnMut(usize, usize),
) -> Result<(), String> {
    match marks {
        Marks::Bits(b) => fused_scan_widths(gc, dc, lut, &mut &*b, on_row),
        Marks::Owner(o) => {
            let before = overflow.pairs.len();
            let mut m = OwnerMark {
                owner: o.owner,
                overflow,
            };
            fused_scan_widths(gc, dc, lut, &mut m, on_row)?;
            let held = m.overflow.pairs.len();
            o.note(held - before, held);
            Ok(())
        }
    }
}

/// Scan granule `g` in one fused pass (see [`fused_scan`]): group codes, distinct codes and
/// the summed column `inline_sum` (NULL-free `I16` / `I32` / `Date32`, added into every
/// sum of it without an added constant) read once, with no row or slot lists.
/// `slot_rows` is filled when `tally` is set. `false` (nothing done) when the granule's
/// codes or values hold NULLs.
#[allow(clippy::too_many_arguments)]
fn fused_granule(
    st: &mut Scan,
    part: &PartReader,
    pool: &mut PartCursorPool,
    g: usize,
    rows: usize,
    (plan, lut, marks, num_cols): (&Plan, &[u8], Marks<'_>, usize),
    tally: bool,
    inline_sum: Option<usize>,
) -> Result<bool, String> {
    let mut reads = vec![
        (plan.group_col, ReadAs::Codes),
        (plan.dist_col, ReadAs::Codes),
    ];
    if let Some(col) = inline_sum {
        reads.push((col, ReadAs::Values));
    }
    let decoded = load_granules(part, &mut pool.cursors, &reads, g, rows, num_cols)?;
    let view = |c: usize| decoded[c].as_ref().and_then(plain_bytes);
    let (Some(gc), Some(dc)) = (view(plan.group_col), view(plan.dist_col)) else {
        return Ok(false);
    };
    let sum = match inline_sum {
        Some(col) => match view(col) {
            Some(v) => Some((col, v)),
            None => return Ok(false),
        },
        None => None,
    };
    let Scan {
        accs,
        slot_rows,
        tmp,
        overflow,
        ..
    } = st;
    if tally {
        slot_rows.fill(0);
    }
    let Some((col, (vals, width))) = sum else {
        if tally {
            fused_marks(gc, dc, lut, marks, overflow, |_, s| slot_rows[s] += 1)?;
        } else {
            fused_marks(gc, dc, lut, marks, overflow, |_, _| {})?;
        }
        #[cfg(test)]
        tests::FUSED.with(|n| n.set(n.get() + 1));
        return Ok(true);
    };
    tmp.clear();
    tmp.resize(accs.len(), 0);
    // A granule of at most `1 << 16` rows of `i32` cannot overflow an `i64` sum.
    if width == 2 {
        let v = vals.as_chunks::<2>().0;
        fused_marks(gc, dc, lut, marks, overflow, |r, s| {
            tmp[s] += i64::from(i16::from_le_bytes(v[r]));
            slot_rows[s] += u32::from(tally);
        })?;
    } else {
        let v = vals.as_chunks::<4>().0;
        fused_marks(gc, dc, lut, marks, overflow, |r, s| {
            tmp[s] += i64::from(i32::from_le_bytes(v[r]));
            slot_rows[s] += u32::from(tally);
        })?;
    }
    for (j, _) in plan
        .sum_cols
        .iter()
        .enumerate()
        .filter(|(_, &x)| x == (col, 0))
    {
        for (a, &t) in accs.iter_mut().zip(tmp.iter()) {
            a.sums[j].0 += i128::from(t);
        }
    }
    #[cfg(test)]
    tests::FUSED.with(|n| n.set(n.get() + 1));
    Ok(true)
}

/// Evaluates batches: an owner pass when its bytes fit the memory budget, else (or when
/// the pass gives up) per-group bitsets in sub-batches that fit theirs.
struct Runner<'a> {
    desc: &'a V2TableDesc,
    chunks: &'a [(usize, Vec<usize>)],
    plan: &'a Plan,
    /// Row count of every group code.
    counts: &'a [u32],
    workers: usize,
    ndv: usize,
    owners: Option<Owners>,
    bits: Option<Bitsets>,
    /// Groups per bitset sub-batch.
    bit_slots: usize,
    /// Largest batch this runner is given.
    max_batch: usize,
}

impl Runner<'_> {
    /// The groups of `batch`, `None` when neither marking fits.
    fn eval(&mut self, batch: &[u32]) -> Result<Option<Vec<Group>>, String> {
        #[cfg(test)]
        tests::BATCHES.with(|n| n.set(n.get() + 1));
        let batch_counts: Vec<u32> = batch.iter().map(|&c| self.counts[c as usize]).collect();
        if let Some(owners) = self.owners.as_mut() {
            owners.begin(self.workers);
            let pass = OwnerPass {
                owner: owners.owner(),
                total: AtomicUsize::new(0),
                cap: overflow_cap(self.ndv, bitset_budget()),
                aborted: AtomicBool::new(false),
            };
            let got = eval_batch(
                self.desc,
                self.chunks,
                self.plan,
                batch,
                &batch_counts,
                Marks::Owner(&pass),
                self.workers,
            )?;
            if got.is_some() {
                return Ok(got);
            }
            #[cfg(test)]
            tests::OWNER_ABORTS.with(|n| n.set(n.get() + 1));
            // The values are shared too widely: stop trying owner passes in this run.
            self.owners = None;
        }
        if self.bit_slots == 0 {
            return Ok(None);
        }
        let mut out = Vec::with_capacity(batch.len());
        for (sub, sub_counts) in batch
            .chunks(self.bit_slots)
            .zip(batch_counts.chunks(self.bit_slots))
        {
            let bits = self.bits.get_or_insert_with(|| {
                Bitsets::take(self.bit_slots.min(self.max_batch), self.plan.words)
            });
            bits.begin(sub.len(), self.workers)?;
            let got = eval_batch(
                self.desc,
                self.chunks,
                self.plan,
                sub,
                sub_counts,
                Marks::Bits(bits),
                self.workers,
            )?;
            out.extend(got.ok_or("bitset pass cannot give up")?);
        }
        Ok(Some(out))
    }
}

/// The `k`-th largest distinct count of `groups`, if there are `k`.
fn kth_distinct(groups: &[Group], k: usize) -> Option<u64> {
    let mut d: Vec<u64> = groups.iter().map(|g| g.distinct).collect();
    if d.len() < k {
        return None;
    }
    d.select_nth_unstable_by(k - 1, |a, b| b.cmp(a));
    Some(d[k - 1])
}

/// Run the bitset distinct top-K. `None` when not applicable; otherwise the top
/// `limit + offset` groups (ties arbitrary) as output rows for the caller to order and
/// slice.
#[allow(clippy::too_many_arguments)]
pub(super) fn run_bitset_distinct(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    group_keys: &[GroupKeyExpr],
    aggs: &[AggItem],
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    order_by: &[GroupOrderSpec],
    limit: Option<usize>,
    offset: usize,
    workers: usize,
) -> Result<Option<Vec<Vec<KeyValue>>>, String> {
    let Some(&(part, _)) = chunks.first() else {
        return Ok(None);
    };
    let Some(k) = limit.map(|l| l.saturating_add(offset)) else {
        return Ok(None);
    };
    if k == 0 || chunks.iter().any(|(p, _)| *p != part) {
        return Ok(None);
    }
    let Some(plan) = build_plan(
        desc, filter, part, group_keys, aggs, col_types, outputs, having, order_by,
    )?
    else {
        return Ok(None);
    };
    // An owner pass needs one byte per distinct value for any number of groups; bitsets
    // one bit per value and group.
    let ndv = plan.ndv;
    let bit_slots = max_slots(plan.words);
    let owner_fits = ndv as u64 <= bitset_budget();
    let slots = if owner_fits { MAX_SLOTS } else { bit_slots };
    if slots == 0 {
        return Ok(None);
    }

    // Groups that can be output, most rows first.
    let skip = if filter.is_some() {
        plan.group_dict.empty_code()
    } else {
        None
    };
    let counts = plan.group_dict.all_counts()?;
    let mut order: Vec<(u32, u32)> = counts
        .iter()
        .enumerate()
        .map(|(c, &n)| (c as u32, n))
        .filter(|&(c, n)| {
            n > 0
                && Some(c) != skip
                && crate::exec_v2::group_by::passes_having(plan.having, u64::from(n))
        })
        .collect();
    order.sort_unstable_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));

    let mut groups: Vec<Group> = Vec::new();
    if plan.order_by_distinct {
        // Stage 1: the most frequent groups.
        let first = (k * 8).clamp(MIN_FIRST_SLOTS, MAX_SLOTS).min(slots);
        if first < k {
            return Ok(None);
        }
        let mut runner = Runner {
            desc,
            chunks,
            plan: &plan,
            counts: &counts,
            workers,
            ndv,
            owners: owner_fits.then(|| Owners::take(ndv)),
            bits: None,
            bit_slots,
            max_batch: first.min(order.len()),
        };
        let mut next = 0usize;
        while next < order.len() {
            // Stage 2: only groups whose row count exceeds the current k-th distinct count.
            let bound = kth_distinct(&groups, k);
            let batch: Vec<u32> = order[next..]
                .iter()
                .take(first)
                .take_while(|&&(_, n)| bound.is_none_or(|b| u64::from(n) > b))
                .map(|&(c, _)| c)
                .collect();
            if batch.is_empty() {
                break;
            }
            next += batch.len();
            let Some(got) = runner.eval(&batch)? else {
                return Ok(None);
            };
            groups.extend(got);
        }
        if groups.len() > k {
            groups.select_nth_unstable_by(k - 1, |a, b| b.distinct.cmp(&a.distinct));
            groups.truncate(k);
        }
    } else {
        // The k most frequent groups are the answer.
        order.truncate(k);
        if order.len() > slots {
            return Ok(None);
        }
        let batch: Vec<u32> = order.iter().map(|&(c, _)| c).collect();
        if !batch.is_empty() {
            let mut runner = Runner {
                desc,
                chunks,
                plan: &plan,
                counts: &counts,
                workers,
                ndv,
                owners: owner_fits.then(|| Owners::take(ndv)),
                bits: None,
                bit_slots,
                max_batch: batch.len(),
            };
            let Some(got) = runner.eval(&batch)? else {
                return Ok(None);
            };
            groups = got;
        }
    }

    let mut out = Vec::with_capacity(groups.len());
    for g in groups {
        let key = plan.group_dict.key_value(g.code, plan.group_ty)?;
        let mut sum_at = 0usize;
        let aggs_out: Vec<KeyValue> = plan
            .aggs
            .iter()
            .map(|a| -> Result<KeyValue, String> {
                Ok(match *a {
                    Agg::CountStar => KeyValue::I64(g.acc.count as i64),
                    Agg::Distinct => KeyValue::I64(g.distinct as i64),
                    Agg::Sum { avg, .. } => {
                        let (sum, n) = g.acc.sums[sum_at];
                        sum_at += 1;
                        if n == 0 {
                            KeyValue::Null
                        } else if avg {
                            KeyValue::F64(sum as f64 / n as f64)
                        } else {
                            KeyValue::I64(
                                i64::try_from(sum).map_err(|_| "SUM overflowed i64".to_string())?,
                            )
                        }
                    }
                })
            })
            .collect::<Result<_, _>>()?;
        out.push(
            outputs
                .iter()
                .map(|o| match o.item_ref {
                    GroupOutputRef::Key(_) => key.clone(),
                    GroupOutputRef::Agg(ai) => aggs_out[ai].clone(),
                })
                .collect(),
        );
    }
    Ok(Some(out))
}

#[cfg(test)]
mod tests {
    use std::{
        cell::Cell,
        collections::{HashMap, HashSet},
    };

    use crate::{
        exec_v2::test_util::{assert_topk_offset, kv_f64, kv_i64, Col, Rng, TestTable},
        format_v2::{index::KeyValue, ColEncoding},
    };

    thread_local! {
        /// Batches evaluated by this thread.
        pub(super) static BATCHES: Cell<usize> = const { Cell::new(0) };
        /// Owner passes given up (and redone with bitsets) by this thread.
        pub(super) static OWNER_ABORTS: Cell<usize> = const { Cell::new(0) };
        /// Constant granules summed from zone maps (by any thread of a run started here
        /// only when the scan runs on this thread, so tests read it with `workers = 1`).
        pub(super) static ZM_SKIPS: Cell<usize> = const { Cell::new(0) };
        /// Granules scanned in one fused pass (read with `workers = 1`, as `ZM_SKIPS`).
        pub(super) static FUSED: Cell<usize> = const { Cell::new(0) };
    }

    struct Row {
        r: i32,
        u: Option<i64>,
        a: i16,
        w: i16,
    }

    /// Regions `0..50` have many rows but few users; regions `50..150` fewer rows, each
    /// with its own user (a tenth NULL). More regions than the first batch holds.
    fn table() -> (TestTable, Vec<Row>) {
        let mut rng = Rng(5);
        let mut rows = Vec::new();
        for i in 0..50i32 {
            for _ in 0..1000 + 3 * i {
                rows.push(Row {
                    r: 7 * i - 100,
                    u: Some(rng.below(5) as i64 * 1_000_000_007),
                    a: rng.below(3) as i16,
                    w: rng.below(2000) as i16,
                });
            }
        }
        for j in 0..100i32 {
            for k in 0..600 + j {
                rows.push(Row {
                    r: 7 * (50 + j) - 100,
                    u: (k % 10 != 0).then_some(j as i64 * 10_000 + k as i64),
                    a: rng.below(3) as i16,
                    w: rng.below(2000) as i16,
                });
            }
        }
        for i in (1..rows.len()).rev() {
            rows.swap(i, rng.below(i as u64 + 1) as usize);
        }
        let t = TestTable::new(
            &["r", "u", "a", "w"],
            vec![vec![
                Col::I32(rows.iter().map(|x| x.r).collect()),
                Col::I64N(rows.iter().map(|x| x.u).collect()),
                Col::I16(rows.iter().map(|x| x.a).collect()),
                Col::I16(rows.iter().map(|x| x.w).collect()),
            ]],
        );
        assert_eq!(t.encoding(0, 0), ColEncoding::IntDictU16);
        assert_eq!(t.encoding(0, 1), ColEncoding::IntDictU16);
        (t, rows)
    }

    /// Run the fast path directly; also returns the batches it evaluated.
    fn bitset(t: &TestTable, sql: &str) -> (Option<Vec<Vec<KeyValue>>>, usize) {
        let before = BATCHES.with(Cell::get);
        let got = t.fast_path(super::run_bitset_distinct, sql, 4).unwrap();
        (got, BATCHES.with(Cell::get) - before)
    }

    #[derive(Default)]
    struct Agg {
        c: u64,
        sa: i64,
        sw: i64,
        users: HashSet<i64>,
    }

    fn brute(rows: &[Row]) -> HashMap<i64, Agg> {
        let mut m: HashMap<i64, Agg> = HashMap::new();
        for x in rows {
            let g = m.entry(x.r as i64).or_default();
            g.c += 1;
            g.sa += x.a as i64;
            g.sw += x.w as i64;
            if let Some(u) = x.u {
                g.users.insert(u);
            }
        }
        m
    }

    #[test]
    fn count_star_order_with_sum_avg_distinct() {
        let (t, rows) = table();
        let groups = brute(&rows);
        for (having, offset) in [("", 0usize), ("HAVING COUNT(*) > 1100", 2)] {
            let sql = format!(
                "SELECT r, SUM(a) AS sa, COUNT(*) AS c, AVG(w) AS aw, COUNT(DISTINCT u) AS du \
                 FROM t GROUP BY r {having} ORDER BY c DESC LIMIT 10 OFFSET {offset}"
            );
            let (got, batches) = bitset(&t, &sql);
            assert!(got.is_some() && batches == 1, "{sql}");
            let counts: HashMap<i64, u64> = groups
                .iter()
                .filter(|(_, g)| having.is_empty() || g.c > 1100)
                .map(|(k, g)| (*k, g.c))
                .collect();
            for workers in [1, 4] {
                let got = t.run(&sql, workers);
                assert_topk_offset(&got, &counts, offset, 10, "c", |r| r["r"].as_i64().unwrap());
                for r in &got {
                    let g = &groups[&r["r"].as_i64().unwrap()];
                    assert_eq!(r["sa"].as_i64(), Some(g.sa));
                    let aw = r["aw"].as_f64().unwrap();
                    assert!((aw - g.sw as f64 / g.c as f64).abs() < 1e-9);
                    assert_eq!(r["du"].as_u64(), Some(g.users.len() as u64));
                }
            }
        }
    }

    /// The most frequent regions have the fewest users: the answer comes from later
    /// batches.
    #[test]
    fn count_distinct_order_needs_stage_two() {
        let (t, rows) = table();
        let want: HashMap<i64, u64> = brute(&rows)
            .into_iter()
            .map(|(k, g)| (k, g.users.len() as u64))
            .collect();
        for (limit, offset) in [(10usize, 0usize), (10, 3), (1, 0)] {
            let sql = format!(
                "SELECT r, COUNT(DISTINCT u) AS d FROM t GROUP BY r \
                 ORDER BY d DESC LIMIT {limit} OFFSET {offset}"
            );
            let (got, batches) = bitset(&t, &sql);
            assert!(got.is_some() && batches >= 2, "{sql}: {batches} batches");
            for workers in [1, 4] {
                assert_topk_offset(&t.run(&sql, workers), &want, offset, limit, "d", |r| {
                    r["r"].as_i64().unwrap()
                });
            }
        }
    }

    /// A string group key with per-code statistics, under `key <> ''`.
    #[test]
    fn string_key_skips_empty() {
        let mut rng = Rng(11);
        let n = 120_000usize;
        let s: Vec<String> = (0..n)
            .map(|i| match i % 5 {
                0 | 1 => String::new(),
                _ => format!("s{}", rng.below(5_000)),
            })
            .collect();
        let u: Vec<Option<i64>> = (0..n)
            .map(|i| (i % 6 != 0).then(|| rng.below(3_000) as i64))
            .collect();
        let t = TestTable::new(
            &["s", "u"],
            vec![vec![Col::Str(s.clone()), Col::I64N(u.clone())]],
        );
        assert!(t.desc.parts[0].dict(0).unwrap().unwrap().has_code_counts());
        let mut want: HashMap<String, HashSet<i64>> = HashMap::new();
        for (s, u) in s.iter().zip(&u) {
            if !s.is_empty() {
                let e = want.entry(s.clone()).or_default();
                if let Some(u) = u {
                    e.insert(*u);
                }
            }
        }
        let want: HashMap<String, u64> =
            want.into_iter().map(|(k, v)| (k, v.len() as u64)).collect();
        let sql = "SELECT s, COUNT(DISTINCT u) AS d FROM t WHERE s <> '' GROUP BY s \
                   ORDER BY d DESC LIMIT 10";
        let got = bitset(&t, sql).0.expect("fast path");
        let mut got_vals: Vec<u64> = got
            .iter()
            .map(|r| {
                let (KeyValue::Utf8(k), KeyValue::I64(d)) = (&r[0], &r[1]) else {
                    panic!("row shape {r:?}");
                };
                assert_eq!(want[k], *d as u64, "{k}");
                *d as u64
            })
            .collect();
        got_vals.sort_unstable_by(|a, b| b.cmp(a));
        let mut all: Vec<u64> = want.values().copied().collect();
        all.sort_unstable_by(|a, b| b.cmp(a));
        assert_eq!(got_vals, all[..10]);
        // Through SQL as well (another path may answer; the result must match).
        assert_topk_offset(&t.run(sql, 4), &want, 0, 10, "d", |r| {
            r["s"].as_str().unwrap().to_string()
        });
    }

    /// A mostly empty string key under `key <> ''` with a `.nemp` bitmask: all-empty
    /// granules are skipped and sparse granules probe only their non-empty rows.
    #[test]
    fn sparse_string_key_uses_non_empty_bitmask() {
        let mut rng = Rng(12);
        let g = crate::format_v2::GRANULE_ROWS;
        let n = 16 * g + 500;
        let s: Vec<String> = (0..n)
            .map(|i| {
                if (i / g) % 4 == 1 || rng.below(4) != 0 {
                    String::new()
                } else {
                    format!("s{}", rng.below(5_000))
                }
            })
            .collect();
        let u: Vec<Option<i64>> = (0..n)
            .map(|i| (i % 6 != 0).then(|| rng.below(3_000) as i64))
            .collect();
        let x: Vec<i32> = (0..n).map(|_| rng.below(100) as i32).collect();
        let t = TestTable::new(
            &["s", "u", "x"],
            vec![vec![
                Col::Str(s.clone()),
                Col::I64N(u.clone()),
                Col::I32(x.clone()),
            ]],
        );
        let part = &t.desc.parts[0];
        assert!(part.dict(0).unwrap().unwrap().has_code_counts());
        let nemp = part.non_empty_index(0).unwrap().expect(".nemp written");
        let mut want: HashMap<String, (HashSet<i64>, u64, i64)> = HashMap::new();
        for i in (0..n).filter(|&i| !s[i].is_empty()) {
            let e = want.entry(s[i].clone()).or_default();
            if let Some(v) = u[i] {
                e.0.insert(v);
            }
            e.1 += 1;
            e.2 += i64::from(x[i]);
        }
        let distinct: HashMap<String, u64> = want
            .iter()
            .map(|(k, v)| (k.clone(), v.0.len() as u64))
            .collect();
        let sql = "SELECT s, COUNT(DISTINCT u) AS d, COUNT(*) AS c, SUM(x) AS sx FROM t \
                   WHERE s <> '' GROUP BY s ORDER BY d DESC LIMIT 10";
        let before = nemp.collect_calls();
        let got = bitset(&t, sql).0.expect("fast path");
        assert!(nemp.collect_calls() > before, "sparse rows not used");
        let mut got_vals = Vec::new();
        for r in &got {
            let (KeyValue::Utf8(k), KeyValue::I64(d), KeyValue::I64(c)) = (&r[0], &r[1], &r[2])
            else {
                panic!("row shape {r:?}");
            };
            let w = &want[k];
            assert_eq!((*d as u64, *c as u64), (w.0.len() as u64, w.1), "{k}");
            assert_eq!(kv_i64(&r[3]), w.2, "{k}");
            got_vals.push(*d as u64);
        }
        let mut all: Vec<u64> = distinct.values().copied().collect();
        all.sort_unstable_by(|a, b| b.cmp(a));
        got_vals.sort_unstable_by(|a, b| b.cmp(a));
        assert_eq!(got_vals, all[..10]);
        assert_topk_offset(&t.run(sql, 4), &distinct, 0, 10, "d", |r| {
            r["s"].as_str().unwrap().to_string()
        });
    }

    /// The overflow cap follows the bitset budget: unchanged for a 24 GiB host's 384 MiB
    /// budget at ClickBench sizes, 1M pairs on a 2 GiB pod.
    #[test]
    fn overflow_cap_scales_with_budget() {
        use super::{overflow_cap, MIN_OVERFLOW_CAP};
        let big = 384u64 << 20;
        assert_eq!(overflow_cap(1000, big), MIN_OVERFLOW_CAP);
        assert_eq!(overflow_cap(8_000_000, big), 2_000_000);
        assert_eq!(overflow_cap(100_000_000, big), 3 << 20);
        let pod = 128u64 << 20;
        assert_eq!(overflow_cap(100_000_000, pod), 1 << 20);
        assert_eq!(overflow_cap(100_000_000, 1 << 20), MIN_OVERFLOW_CAP);
        // Plain backends (not serving) keep scratch only in unit tests.
        assert!(super::retain_scratch(1 << 20, 16, 256 << 20));
        assert!(!super::retain_scratch(u64::MAX, 16, 256 << 20));
    }

    /// A buffer returned to the scratch pool comes back fully cleared, whatever the
    /// previous run left set.
    #[test]
    fn pooled_scratch_is_cleared_before_reuse() {
        let words = 4096;
        for round in 0..3 {
            let mut bits = super::Bitsets::take(8, words);
            bits.begin(8, 4).unwrap();
            assert_eq!(bits.popcounts(8, 4), vec![0; 8], "round {round}");
            // Leave every bit set for the next round.
            for s in 0..8 {
                for c in 0..(words * 64) as u32 {
                    bits.set(s, c).unwrap();
                }
            }
            assert_eq!(bits.popcounts(8, 3), vec![(words * 64) as u64; 8]);
            assert!(bits.set(0, (words * 64) as u32).is_err());
        }
        // A smaller run on the (possibly reused, larger) buffer starts clear as well.
        let mut bits = super::Bitsets::take(2, words);
        bits.begin(2, 4).unwrap();
        assert_eq!(bits.popcounts(2, 4), vec![0; 2]);
        // Later batches of one run start clear too.
        bits.set(1, 77).unwrap();
        bits.begin(2, 1).unwrap();
        assert_eq!(bits.popcounts(2, 1), vec![0; 2]);
        // A batch larger than the buffer is an error, not a panic.
        assert!(bits.begin(usize::MAX, 1).is_err());
        let room = bits.bits.len() / words;
        assert!(bits.begin(room + 1, 1).is_err());
        assert!(bits.begin(room, 1).is_ok());
    }

    struct Wide {
        g: i32,
        a: i16,
        b: i32,
        c: i64,
        x: Option<i32>,
        y: Option<i64>,
        d: i64,
        dn: Option<i64>,
    }

    /// 120 groups; `d` is a NULL-free `IntDictU16`, `dn` a nullable `IntDictU32`; summed
    /// columns with and without NULLs.
    fn wide() -> (TestTable, Vec<Wide>) {
        let mut rng = Rng(23);
        let rows: Vec<Wide> = (0..300_000)
            .map(|_| {
                // Skewed so groups have distinct row counts.
                let g = (rng.below(120) * rng.below(120) / 119) as i32;
                Wide {
                    g: 3 * g - 50,
                    a: rng.below(200) as i16 - 100,
                    b: rng.below(1 << 20) as i32 - (1 << 19),
                    c: rng.below(1 << 40) as i64 - (1 << 39),
                    x: (rng.below(5) != 0).then(|| rng.below(1000) as i32 - 500),
                    y: (rng.below(4) != 0).then(|| rng.below(1 << 30) as i64),
                    d: rng.below(500) as i64 * 13,
                    dn: (rng.below(8) != 0).then(|| rng.below(70_000) as i64 * 7),
                }
            })
            .collect();
        let t = TestTable::new(
            &["g", "a", "b", "c", "x", "y", "d", "dn"],
            vec![vec![
                Col::I32(rows.iter().map(|r| r.g).collect()),
                Col::I16(rows.iter().map(|r| r.a).collect()),
                Col::I32(rows.iter().map(|r| r.b).collect()),
                Col::I64(rows.iter().map(|r| r.c).collect()),
                Col::I32N(rows.iter().map(|r| r.x).collect()),
                Col::I64N(rows.iter().map(|r| r.y).collect()),
                Col::I64(rows.iter().map(|r| r.d).collect()),
                Col::I64N(rows.iter().map(|r| r.dn).collect()),
            ]],
        );
        assert_eq!(t.encoding(0, 6), ColEncoding::IntDictU16);
        assert_eq!(t.encoding(0, 7), ColEncoding::IntDictU32);
        (t, rows)
    }

    /// Every group in one batch of more than 64 slots; direct-slice sums (with and without
    /// NULLs, and with an added constant) and both code widths match brute force.
    #[test]
    fn wide_single_batch_matches_brute_force() {
        let (t, rows) = wide();
        #[derive(Default)]
        struct B {
            n: i64,
            a: i64,
            b: i64,
            b1: i64,
            c: i128,
            x: (i64, i64),
            y: (i128, i64),
            d: HashSet<i64>,
            dn: HashSet<i64>,
        }
        let mut want: HashMap<i64, B> = HashMap::new();
        for r in &rows {
            let e = want.entry(r.g as i64).or_default();
            e.n += 1;
            e.a += r.a as i64;
            e.b += r.b as i64;
            e.b1 += r.b as i64 + 1;
            e.c += r.c as i128;
            if let Some(x) = r.x {
                e.x.0 += x as i64;
                e.x.1 += 1;
            }
            if let Some(y) = r.y {
                e.y.0 += y as i128;
                e.y.1 += 1;
            }
            e.d.insert(r.d);
            if let Some(v) = r.dn {
                e.dn.insert(v);
            }
        }
        let groups = want.len();
        assert!(groups > 64 && groups <= super::MAX_SLOTS, "{groups} groups");
        for dcol in ["d", "dn"] {
            for order in ["c", "u"] {
                let sql = format!(
                    "SELECT g, COUNT(*) AS c, SUM(a) AS sa, SUM(b) AS sb, SUM(b + 1) AS sb1, \
                     SUM(c) AS sc, SUM(x) AS sx, AVG(y) AS ay, COUNT(DISTINCT {dcol}) AS u \
                     FROM t GROUP BY g ORDER BY {order} DESC LIMIT 16"
                );
                // `COUNT(*)` order with LIMIT >= groups evaluates every group at once.
                let sql = if order == "c" {
                    sql.replace("LIMIT 16", "LIMIT 128")
                } else {
                    sql
                };
                let (got, batches) = bitset(&t, &sql);
                let got = got.expect("fast path");
                assert_eq!(batches, 1, "{sql}");
                if order == "c" {
                    assert_eq!(got.len(), groups);
                } else {
                    assert_eq!(got.len(), 16);
                }
                for r in &got {
                    let KeyValue::I32(g) = r[0] else {
                        panic!("key {:?}", r[0]);
                    };
                    let w = &want[&(g as i64)];
                    let i = |v: &KeyValue| i128::from(kv_i64(v));
                    assert_eq!(i(&r[1]), w.n as i128);
                    assert_eq!(i(&r[2]), w.a as i128);
                    assert_eq!(i(&r[3]), w.b as i128);
                    assert_eq!(i(&r[4]), w.b1 as i128);
                    assert_eq!(i(&r[5]), w.c);
                    assert_eq!(i(&r[6]), w.x.0 as i128);
                    let KeyValue::F64(ay) = r[7] else {
                        panic!("avg {:?}", r[7]);
                    };
                    assert!((ay - w.y.0 as f64 / w.y.1 as f64).abs() < 1e-6);
                    let u = if dcol == "d" { w.d.len() } else { w.dn.len() };
                    assert_eq!(i(&r[8]), u as i128, "{sql} g={g}");
                }
                if order == "u" {
                    let mut all: Vec<usize> = want
                        .values()
                        .map(|w| if dcol == "d" { w.d.len() } else { w.dn.len() })
                        .collect();
                    all.sort_unstable_by(|a, b| b.cmp(a));
                    let mut top: Vec<usize> = got
                        .iter()
                        .map(|r| match r[8] {
                            KeyValue::I64(x) => x as usize,
                            _ => unreachable!(),
                        })
                        .collect();
                    top.sort_unstable_by(|a, b| b.cmp(a));
                    assert_eq!(top, all[..16]);
                }
                // Repeated runs reuse the scratch bitsets and must not see stale bits.
                assert_eq!(bitset(&t, &sql).0.unwrap().len(), got.len());
            }
        }
    }

    /// Owner marking from several threads, then the tally, equals the per-slot distinct
    /// sets of random `(slot, code)` sightings (1 slot, 120 slots, heavy overlap).
    #[test]
    fn owner_marks_match_brute_force() {
        use std::sync::atomic::AtomicUsize;

        use super::{owner_counts, Marker, Overflow, OwnerMark, Owners};
        use crate::exec_v2::pool::run_parallel;

        let mut rng = Rng(77);
        for (slots, ndv, n, shared) in [
            (1usize, 1000usize, 20_000usize, 0u64),
            (120, 50_000, 200_000, 10),
            (120, 3_000, 200_000, 90),
            (250, 70_000, 100_000, 50),
        ] {
            // Each slot draws from its own range, `shared` percent from a common pool.
            let pairs: Vec<(u8, u32)> = (0..n)
                .map(|_| {
                    let s = rng.below(slots as u64) as u8;
                    let c = if rng.below(100) < shared {
                        rng.below(ndv as u64 / 10 + 1) as u32
                    } else {
                        let span = (ndv / slots).max(1) as u64;
                        (s as u64 * span + rng.below(span)).min(ndv as u64 - 1) as u32
                    };
                    (s, c)
                })
                .collect();
            let mut want = vec![HashSet::new(); slots];
            for &(s, c) in &pairs {
                want[s as usize].insert(c);
            }
            let want: Vec<u64> = want.iter().map(|w| w.len() as u64).collect();
            for workers in [1usize, 4] {
                // Twice: the second run reuses (and must first clear) the pooled bytes.
                for _ in 0..2 {
                    let mut owners = Owners::take(ndv);
                    owners.begin(workers);
                    let owner = owners.owner();
                    let next = AtomicUsize::new(0);
                    let overflows = run_parallel(workers, |_| {
                        let mut of = Overflow::new();
                        let mut m = OwnerMark {
                            owner,
                            overflow: &mut of,
                        };
                        loop {
                            let i = next.fetch_add(1000, std::sync::atomic::Ordering::Relaxed);
                            if i >= pairs.len() {
                                break;
                            }
                            for &(s, c) in &pairs[i..(i + 1000).min(pairs.len())] {
                                m.prefetch(s as usize, c);
                                m.set(s, c).unwrap();
                            }
                        }
                        of.pairs
                    });
                    let got = owner_counts(owner, overflows, slots, workers);
                    assert_eq!(got, want, "slots {slots}, workers {workers}");
                }
            }
        }
        // A code past the dictionary is an error, not a silent miss.
        let mut owners = Owners::take(10);
        owners.begin(1);
        let mut of = Overflow::new();
        let mut m = OwnerMark {
            owner: owners.owner(),
            overflow: &mut of,
        };
        assert!(m.set(0, 9).is_ok());
        assert!(m.set(0, 10).is_err());
    }

    /// The fast path's queries above ran owner passes (no fallback), with NULLs in the
    /// distinct column and repeated runs reusing the pooled owner bytes.
    #[test]
    fn owner_pass_answers_without_fallback() {
        let (t, rows) = table();
        let groups = brute(&rows);
        let sql = "SELECT r, COUNT(DISTINCT u) AS du, COUNT(*) AS c FROM t GROUP BY r \
                   ORDER BY c DESC LIMIT 120";
        let aborts = OWNER_ABORTS.with(Cell::get);
        let first = bitset(&t, sql).0.expect("fast path");
        for _ in 0..3 {
            assert_eq!(bitset(&t, sql).0.unwrap(), first);
        }
        assert_eq!(OWNER_ABORTS.with(Cell::get), aborts, "owner pass gave up");
        assert_eq!(first.len(), 120);
        for r in &first {
            let KeyValue::I32(k) = r[0] else {
                panic!("{r:?}")
            };
            let g = &groups[&(k as i64)];
            assert_eq!(r[1], KeyValue::I64(g.users.len() as i64));
            assert_eq!(r[2], KeyValue::I64(g.c as i64));
        }
    }

    /// Every group sees nearly every value: the owner pass gives up and the batch is
    /// evaluated with bitsets, still exact.
    #[test]
    fn high_overlap_falls_back_to_bitsets() {
        let mut rng = Rng(3);
        let n = 400_000usize;
        let g: Vec<i32> = (0..n).map(|_| rng.below(100) as i32).collect();
        let d: Vec<i64> = (0..n).map(|_| rng.below(1_000) as i64 * 3).collect();
        let t = TestTable::new(
            &["g", "d"],
            vec![vec![Col::I32(g.clone()), Col::I64(d.clone())]],
        );
        let mut want: HashMap<i64, HashSet<i64>> = HashMap::new();
        for (g, d) in g.iter().zip(&d) {
            want.entry(*g as i64).or_default().insert(*d);
        }
        let want: HashMap<i64, u64> = want.into_iter().map(|(k, v)| (k, v.len() as u64)).collect();
        for order in ["c", "dd"] {
            let sql = format!(
                "SELECT g, COUNT(*) AS c, COUNT(DISTINCT d) AS dd FROM t GROUP BY g \
                 ORDER BY {order} DESC LIMIT 100"
            );
            let aborts = OWNER_ABORTS.with(Cell::get);
            let got = bitset(&t, &sql).0.expect("fast path");
            assert!(OWNER_ABORTS.with(Cell::get) > aborts, "{sql}");
            assert_eq!(got.len(), 100);
            for r in &got {
                let KeyValue::I32(k) = r[0] else {
                    panic!("{r:?}")
                };
                assert_eq!(r[2], KeyValue::I64(want[&(k as i64)] as i64), "{sql}");
            }
        }
    }

    /// `SUM` / `AVG` of a column constant within granules come from zone maps, with and
    /// without an added constant; a constant granule holding NULLs is decoded.
    #[test]
    fn constant_granule_sums_from_zone_maps() {
        let mut rng = Rng(19);
        let n = 8_192 * 12;
        let mut gs = Vec::new();
        let mut ds = Vec::new();
        let mut cs = Vec::new();
        let mut xs = Vec::new();
        for i in 0..n {
            let g = rng.below(30) as i32;
            gs.push(g);
            // Values of a group are its own (no owner-pass fallback).
            ds.push(g as i64 * 10_000 + rng.below(500) as i64);
            // Constant per granule (rows are not shuffled).
            cs.push((i / 8_192) as i64 * 1_000 - 4_000);
            // Constant per granule too, but NULL in a few rows of odd granules.
            let gi = i / 8_192;
            xs.push((gi % 2 == 0 || rng.below(50) != 0).then_some(gi as i32 * 7 - 30));
        }
        let t = TestTable::new(
            &["g", "d", "c", "x"],
            vec![vec![
                Col::I32(gs.clone()),
                Col::I64(ds.clone()),
                Col::I64(cs.clone()),
                Col::I32N(xs.clone()),
            ]],
        );
        #[derive(Default)]
        struct W {
            n: i128,
            c: i128,
            c5: i128,
            x: i128,
            xn: i128,
            d: HashSet<i64>,
        }
        let mut want: HashMap<i32, W> = HashMap::new();
        for i in 0..n {
            let w = want.entry(gs[i]).or_default();
            w.n += 1;
            w.c += cs[i] as i128;
            w.c5 += cs[i] as i128 - 5;
            if let Some(x) = xs[i] {
                w.x += x as i128;
                w.xn += 1;
            }
            w.d.insert(ds[i]);
        }
        let sql = "SELECT g, SUM(c) AS sc, SUM(c - 5) AS sc5, AVG(c) AS ac, SUM(x) AS sx, \
                   AVG(x) AS ax, COUNT(DISTINCT d) AS dd, COUNT(*) AS n FROM t GROUP BY g \
                   ORDER BY n DESC LIMIT 30";
        let skips = ZM_SKIPS.with(Cell::get);
        let aborts = OWNER_ABORTS.with(Cell::get);
        let got = t
            .fast_path(super::run_bitset_distinct, sql, 1)
            .unwrap()
            .expect("fast path");
        assert_eq!(OWNER_ABORTS.with(Cell::get), aborts);
        // `c` three times in all 12 granules, `x` in the 6 even (NULL-free) ones.
        assert_eq!(ZM_SKIPS.with(Cell::get) - skips, 12 * 3 + 6 * 2);
        assert_eq!(got.len(), 30);
        let (i, f) = (|v: &KeyValue| i128::from(kv_i64(v)), kv_f64);
        for r in &got {
            let KeyValue::I32(g) = r[0] else {
                panic!("{r:?}")
            };
            let w = &want[&g];
            assert_eq!(i(&r[1]), w.c);
            assert_eq!(i(&r[2]), w.c5);
            assert!((f(&r[3]) - w.c as f64 / w.n as f64).abs() < 1e-6);
            assert_eq!(i(&r[4]), w.x);
            assert!((f(&r[5]) - w.x as f64 / w.xn as f64).abs() < 1e-6);
            assert_eq!(i(&r[6]), w.d.len() as i128);
            assert_eq!(i(&r[7]), w.n);
        }
        // Through SQL with several workers as well.
        for r in &t.run(sql, 4) {
            let w = &want[&(r["g"].as_i64().unwrap() as i32)];
            assert_eq!(r["sc"].as_i64().unwrap() as i128, w.c);
            assert_eq!(r["sc5"].as_i64().unwrap() as i128, w.c5);
            assert_eq!(r["sx"].as_i64().unwrap() as i128, w.x);
        }
    }

    /// An added constant that overflows on a constant granule is an error, as when the
    /// column is decoded.
    #[test]
    fn constant_granule_add_overflow_is_an_error() {
        let n = 8_192 * 2;
        let t = TestTable::new(
            &["g", "d", "c"],
            vec![vec![
                Col::I32((0..n).map(|i| (i % 3) as i32).collect()),
                Col::I64((0..n).map(|i| (i % 7) as i64).collect()),
                Col::I64(vec![i64::MAX - 1; n]),
            ]],
        );
        let sql = "SELECT g, SUM(c + 5) AS s, COUNT(DISTINCT d) AS dd, COUNT(*) AS n \
                   FROM t GROUP BY g ORDER BY n DESC LIMIT 3";
        let got = t.fast_path(super::run_bitset_distinct, sql, 2);
        assert!(got.is_err());
    }

    /// The fused single-pass granule scan: no summed column, one NULL-free `I16` sum, a
    /// zero constant beside it, a non-zero constant (rows per slot tallied inline), and a
    /// nullable distinct column (the gather path) all match brute force.
    #[test]
    fn fused_scan_matches_brute_force() {
        let mut rng = Rng(41);
        let granules = 10;
        let n = 8_192 * granules;
        let (mut gs, mut ds, mut ws, mut zs, mut cs, mut dn) =
            (vec![], vec![], vec![], vec![], vec![], vec![]);
        for i in 0..n {
            let g = rng.below(40) as i32;
            gs.push(g * 3 - 7);
            ds.push(g as i64 * 100_000 + rng.below(700) as i64);
            ws.push(rng.below(4_000) as i16 - 2_000);
            zs.push(0i16);
            cs.push((i / 8_192) as i16 * 3 - 5);
            dn.push((rng.below(9) != 0).then(|| g as i64 * 100_000 + rng.below(50) as i64));
        }
        let t = TestTable::new(
            &["g", "d", "w", "z", "c", "dn"],
            vec![vec![
                Col::I32(gs.clone()),
                Col::I64(ds.clone()),
                Col::I16(ws.clone()),
                Col::I16(zs),
                Col::I16(cs.clone()),
                Col::I64N(dn.clone()),
            ]],
        );
        assert_eq!(t.encoding(0, 0), ColEncoding::IntDictU16);
        assert_eq!(t.encoding(0, 1), ColEncoding::IntDictU16);
        #[derive(Default)]
        struct W {
            n: i64,
            w: i64,
            c: i64,
            d: HashSet<i64>,
            dn: HashSet<i64>,
        }
        let mut want: HashMap<i32, W> = HashMap::new();
        for i in 0..n {
            let e = want.entry(gs[i]).or_default();
            e.n += 1;
            e.w += i64::from(ws[i]);
            e.c += i64::from(cs[i]);
            e.d.insert(ds[i]);
            if let Some(x) = dn[i] {
                e.dn.insert(x);
            }
        }
        // (query, granules scanned fused, constant granules)
        let cases = [
            (
                "SELECT g, COUNT(DISTINCT d) AS dd, COUNT(*) AS n FROM t GROUP BY g \
                 ORDER BY n DESC LIMIT 40",
                granules,
                0,
            ),
            (
                "SELECT g, SUM(w) AS sw, COUNT(*) AS n, COUNT(DISTINCT d) AS dd FROM t \
                 GROUP BY g ORDER BY dd DESC LIMIT 40",
                granules,
                0,
            ),
            (
                "SELECT g, SUM(z) AS sz, SUM(w) AS sw, AVG(w) AS aw, COUNT(*) AS n, \
                 COUNT(DISTINCT d) AS dd FROM t GROUP BY g ORDER BY n DESC LIMIT 40",
                granules,
                granules,
            ),
            (
                "SELECT g, SUM(c) AS sc, SUM(w) AS sw, COUNT(*) AS n, COUNT(DISTINCT d) AS dd \
                 FROM t GROUP BY g ORDER BY n DESC LIMIT 40",
                granules,
                granules,
            ),
            (
                "SELECT g, SUM(w) AS sw, COUNT(*) AS n, COUNT(DISTINCT dn) AS dd FROM t \
                 GROUP BY g ORDER BY n DESC LIMIT 40",
                0,
                0,
            ),
        ];
        for (sql, fused, consts) in cases {
            let q = t.group_by(sql);
            let (f0, z0) = (FUSED.with(Cell::get), ZM_SKIPS.with(Cell::get));
            let got = t
                .fast_path(super::run_bitset_distinct, sql, 1)
                .unwrap()
                .expect("fast path");
            assert_eq!(FUSED.with(Cell::get) - f0, fused, "{sql}");
            assert_eq!(ZM_SKIPS.with(Cell::get) - z0, consts, "{sql}");
            assert_eq!(got.len(), 40, "{sql}");
            let names: Vec<&str> = q.outputs.iter().map(|o| o.output_name.as_str()).collect();
            for r in &got {
                let KeyValue::I32(g) = r[0] else {
                    panic!("{r:?}")
                };
                let e = &want[&g];
                for (name, v) in names.iter().zip(r).skip(1) {
                    match *name {
                        "n" => assert_eq!(kv_i64(v), e.n, "{sql}"),
                        "sw" => assert_eq!(kv_i64(v), e.w, "{sql}"),
                        "sz" => assert_eq!(kv_i64(v), 0, "{sql}"),
                        "sc" => assert_eq!(kv_i64(v), e.c, "{sql}"),
                        "aw" => {
                            let x = kv_f64(v);
                            assert!((x - e.w as f64 / e.n as f64).abs() < 1e-9, "{sql}");
                        }
                        "dd" if sql.contains("dn") => {
                            assert_eq!(kv_i64(v), e.dn.len() as i64, "{sql}")
                        }
                        "dd" => assert_eq!(kv_i64(v), e.d.len() as i64, "{sql}"),
                        o => panic!("{o}"),
                    }
                }
            }
            // Through SQL with several workers.
            for r in &t.run(sql, 4) {
                let e = &want[&(r["g"].as_i64().unwrap() as i32)];
                assert_eq!(r["n"].as_i64(), Some(e.n), "{sql}");
                if let Some(sw) = r.get("sw") {
                    assert_eq!(sw.as_i64(), Some(e.w), "{sql}");
                }
            }
        }
    }

    /// Rows of the dictionary-coded `g` / `d` tests: `g` takes non-identity values, `d`
    /// negative values and values past its dictionary size.
    fn dict_group_rows(seed: u64) -> (Vec<i32>, Vec<i32>) {
        let mut rng = Rng(seed);
        let n = 8_192 * 6;
        let mut gs = Vec::with_capacity(n);
        let mut ds = Vec::with_capacity(n);
        for _ in 0..n {
            let g = rng.below(30) as i32;
            gs.push(g * 1_013 - 9_000);
            ds.push(g * 50_000 - 700_000 + rng.below(40) as i32 * 97);
        }
        (gs, ds)
    }

    /// Brute force `(count, distinct, sum)` of `vals` per group.
    fn dict_brute(gs: &[i32], ds: &[i32], vals: &[i32]) -> HashMap<i32, (i64, i64, i128)> {
        let mut m: HashMap<i32, (i64, HashSet<i32>, i128)> = HashMap::new();
        for ((&g, &d), &v) in gs.iter().zip(ds).zip(vals) {
            let e = m.entry(g).or_default();
            e.0 += 1;
            e.1.insert(d);
            e.2 += i128::from(v);
        }
        m.into_iter()
            .map(|(k, (c, d, s))| (k, (c, d.len() as i64, s)))
            .collect()
    }

    /// Check `g, COUNT(DISTINCT d), SUM(col), AVG(col), COUNT(*)` rows against brute force.
    fn check_dict_sums(got: &[Vec<KeyValue>], want: &HashMap<i32, (i64, i64, i128)>) {
        assert_eq!(got.len(), want.len());
        for r in got {
            let KeyValue::I32(g) = r[0] else {
                panic!("{r:?}")
            };
            let (c, dd, s) = want[&g];
            assert_eq!(kv_i64(&r[1]), dd, "{r:?}");
            assert_eq!(i128::from(kv_i64(&r[2])), s, "{r:?}");
            assert!((kv_f64(&r[3]) - s as f64 / c as f64).abs() < 1e-6, "{r:?}");
            assert_eq!(kv_i64(&r[4]), c, "{r:?}");
        }
    }

    /// `SUM` / `AVG` of the dictionary-coded distinct column sum its values, not its codes.
    #[test]
    fn sum_of_dict_distinct_column_matches_brute_force() {
        let (gs, ds) = dict_group_rows(71);
        let t = TestTable::new(
            &["g", "d"],
            vec![vec![Col::I32(gs.clone()), Col::I32(ds.clone())]],
        );
        assert_eq!(t.encoding(0, 0), ColEncoding::IntDictU16);
        assert_eq!(t.encoding(0, 1), ColEncoding::IntDictU16);
        let want = dict_brute(&gs, &ds, &ds);
        let sql = "SELECT g, COUNT(DISTINCT d) AS dd, SUM(d) AS sd, AVG(d) AS ad, \
                   COUNT(*) AS n FROM t GROUP BY g ORDER BY n DESC LIMIT 30";
        for workers in [1, 4] {
            let got = t
                .fast_path(super::run_bitset_distinct, sql, workers)
                .unwrap()
                .expect("fast path");
            check_dict_sums(&got, &want);
        }
    }

    /// `SUM` / `AVG` of the dictionary-coded group column sum its values, not its codes.
    #[test]
    fn sum_of_dict_group_column_matches_brute_force() {
        let (gs, ds) = dict_group_rows(73);
        let t = TestTable::new(
            &["g", "d"],
            vec![vec![Col::I32(gs.clone()), Col::I32(ds.clone())]],
        );
        assert_eq!(t.encoding(0, 0), ColEncoding::IntDictU16);
        let want = dict_brute(&gs, &ds, &gs);
        let sql = "SELECT g, COUNT(DISTINCT d) AS dd, SUM(g) AS sg, AVG(g) AS ag, \
                   COUNT(*) AS n FROM t GROUP BY g ORDER BY n DESC LIMIT 30";
        for workers in [1, 4] {
            let got = t
                .fast_path(super::run_bitset_distinct, sql, workers)
                .unwrap()
                .expect("fast path");
            check_dict_sums(&got, &want);
        }
    }

    /// A granule scanned for the batch but holding none of its rows adds nothing, so a
    /// constant `i64::MAX` there does not overflow `SUM(c + 1)`.
    #[test]
    fn zero_match_constant_granule_does_not_overflow() {
        let g = 8_192usize;
        let (mut gs, mut ds, mut cs) = (vec![], vec![], vec![]);
        for i in 0..3 * g {
            // Granules 0 and 2 hold groups `0..300`; granule 1 only small groups outside
            // the first batch, with a constant `i64::MAX`.
            let k = if i / g == 1 {
                1_000 + (i % 400) as i32
            } else {
                (i % 300) as i32
            };
            gs.push(k);
            ds.push(i64::from(k) * 10 + ((i / 400) % 5) as i64);
            cs.push(if i / g == 1 { i64::MAX } else { 0 });
        }
        let t = TestTable::new(
            &["g", "d", "c"],
            vec![vec![Col::I32(gs), Col::I64(ds), Col::I64(cs)]],
        );
        let sql = "SELECT g, SUM(c + 1) AS s, COUNT(DISTINCT d) AS dd, COUNT(*) AS n \
                   FROM t GROUP BY g ORDER BY n DESC LIMIT 3";
        for workers in [1, 2] {
            let got = t
                .fast_path(super::run_bitset_distinct, sql, workers)
                .unwrap()
                .expect("fast path");
            assert_eq!(got.len(), 3);
            for r in &got {
                let KeyValue::I32(k) = r[0] else {
                    panic!("{r:?}")
                };
                assert!(k < 300, "{r:?}");
                assert_eq!(kv_i64(&r[1]), kv_i64(&r[3]), "{r:?}");
                assert_eq!(kv_i64(&r[2]), 5, "{r:?}");
            }
        }
    }
}
