//! Specialized high-throughput fast paths for `group_by.rs` (M3-v4):
//! 1. Two-pass radix-partitioned `(u128, InlineNumAcc)` for `Q30, Q31, Q32` (no 4096-map growth or merge copy).
//! 2. Empty-string split for composite `(1-2 int/extract-minute + 1 UTF-8)` `COUNT(*)` (`Q14, Q16, Q18`).
//! 3. Inline zero-`Vec<AggSlot>` URL-host aggregator for `REGEXP_REPLACE` + `AVG(octet_length)` + `COUNT(*)` + `MIN` (`Q28`).

use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    sync::{
        atomic::{AtomicUsize, Ordering as AtomOrd},
        Mutex,
    },
};

use ahash::RandomState;
use hashbrown::HashMap;

use crate::{
    exec_v2::{
        eval_conjuncts_on_granule,
        filter::{pred_cost, split_conjuncts, Selection},
        group_by::{
            format_inline_num_row, hash_u128_bucket, i64_to_typed_kv, passes_having, take_largest,
            ArenaBucket, BucketTopKMode, CompiledRegexpReplace, InlineNumAcc, InlineNumPlan,
            PartCursorPool, StrScatterBucket, NUM_BUCKETS,
        },
        plan::{
            AggItem, AggKind, GroupKeyExpr, GroupOutputItem, GroupOutputRef, HavingPred, NativePred,
        },
    },
    format_v2::{index::KeyValue, ColType},
    provider_v2::V2TableDesc,
};

#[derive(Clone, Copy)]
#[repr(C)]
struct RadixNumItem16 {
    k0: i64,
    k1: i32,
    s0: i16,
    s1: i16,
}

const RADIX_1024: usize = 1024;
const NUM_STR_BUCKETS: usize = 64;

/// Compact 16-byte RLE run for 2-key `(i64, i32)` empty-string radix (`Q18`).
#[repr(C)]
#[derive(Clone, Copy)]
struct EmptyRun16 {
    k0: i64,
    k1: i32,
    cnt: u32,
}

/// 2-cycle multiply-xor-shift hasher for Pass-2 integer `HashMap`s (`Q15, Q16, Q18, Q30–Q32`).
#[derive(Default, Clone, Copy)]
struct FastIntBuildHasher;

#[derive(Default)]
struct FastIntHasher(u64);

impl std::hash::BuildHasher for FastIntBuildHasher {
    type Hasher = FastIntHasher;
    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        FastIntHasher(0x517cc1b727220a95)
    }
}

impl std::hash::Hasher for FastIntHasher {
    #[inline]
    fn finish(&self) -> u64 {
        let mut h = self.0;
        h ^= h >> 30;
        h = h.wrapping_mul(0x94D049BB133111EB);
        h ^ (h >> 31)
    }
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for c in bytes.chunks_exact(8) {
            self.write_u64(u64::from_le_bytes(c.try_into().unwrap()));
        }
    }
    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.0 = (self.0 ^ i).wrapping_mul(0x9E3779B97F4A7C15);
    }
    #[inline]
    fn write_i64(&mut self, i: i64) {
        self.write_u64(i as u64);
    }
    #[inline]
    fn write_i32(&mut self, i: i32) {
        self.write_u64(i as u32 as u64);
    }
    #[inline]
    fn write_u128(&mut self, i: u128) {
        self.write_u64(i as u64);
        self.write_u64((i >> 64) as u64);
    }
}

#[inline]
fn hash_k0_k1_bucket(k0: i64, k1: i32) -> usize {
    let mixed = (k0 as u64).wrapping_mul(0x9E3779B97F4A7C15)
        ^ ((k1 as u32 as u64).wrapping_mul(0xBF58476D1CE4E5B9));
    ((mixed ^ (mixed >> 30)).wrapping_mul(0x94D049BB133111EB) >> 56) as usize
}

#[inline]
fn hash_k0_k1_bucket_1024(k0: i64, k1: i32) -> usize {
    let mixed = (k0 as u64).wrapping_mul(0x9E3779B97F4A7C15)
        ^ ((k1 as u32 as u64).wrapping_mul(0xBF58476D1CE4E5B9));
    ((mixed ^ (mixed >> 30)).wrapping_mul(0x94D049BB133111EB) >> 54) as usize
}

#[allow(clippy::too_many_arguments)]
fn run_u128_radix_inline_num_16(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    c0: usize,
    c1: usize,
    plan: &InlineNumPlan,
    needed_cols: &[usize],
    num_schema_cols: usize,
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    topk_mode: BucketTopKMode,
    workers: usize,
) -> Result<Vec<Vec<KeyValue>>, String> {
    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);
    let slot0_col = plan.num_slots.first().map(|&(c, _)| c);
    let slot1_col = plan.num_slots.get(1).map(|&(c, _)| c);
    let has_s0 = slot0_col.is_some();
    let has_s1 = slot1_col.is_some();

    let thread_parts: Vec<Vec<Vec<RadixNumItem16>>> =
        crate::exec_v2::pool::run_parallel(thread_count, |_| {
            let parts = &desc.parts;
            let err_ref = &first_err;
            let next_ref = &next_chunk;
            {
                let mut buckets: Vec<Vec<RadixNumItem16>> =
                    (0..RADIX_1024).map(|_| Vec::new()).collect();
                let mut cur_part: Option<usize> = None;
                let mut pool = PartCursorPool::new();
                let mut ordered_preds: Vec<&NativePred> = Vec::new();

                loop {
                    if err_ref.lock().unwrap().is_some() {
                        break;
                    }
                    let idx = next_ref.fetch_add(1, AtomOrd::Relaxed);
                    if idx >= chunks.len() {
                        break;
                    }
                    let (p_idx, ref granules) = chunks[idx];
                    let part = &parts[p_idx];
                    if cur_part != Some(p_idx) {
                        pool.clear();
                        cur_part = Some(p_idx);
                        ordered_preds.clear();
                        if let Some(f) = filter {
                            split_conjuncts(f, &mut ordered_preds);
                            ordered_preds.sort_by_key(|p| pred_cost(p, part));
                        }
                    }
                    let res = (|| -> Result<(), String> {
                        for &g in granules {
                            let g_rows = part.meta().granule_row_count(g);
                            let sel = if ordered_preds.is_empty() {
                                Selection::All
                            } else {
                                eval_conjuncts_on_granule(
                                    part,
                                    &mut pool.cursors,
                                    g,
                                    g_rows,
                                    &ordered_preds,
                                )?
                            };
                            if sel.is_empty() {
                                continue;
                            }
                            let decoded = pool.load_and_decode(
                                part,
                                needed_cols,
                                g,
                                g_rows,
                                num_schema_cols,
                            )?;
                            let r0 = decoded[c0].as_ref().unwrap();
                            let r1 = decoded[c1].as_ref().unwrap();
                            let a0 = slot0_col.map(|c| decoded[c].as_ref().unwrap());
                            let a1 = slot1_col.map(|c| decoded[c].as_ref().unwrap());

                            // Direct raw-slice fast path for Q30/Q31/Q32 (I16/I64 + I32 + I16 + I16):
                            // avoids 4 virtual RawGranule enum matches + null checks per row!
                            let mut handled_direct = false;
                            if let (
                                crate::format_v2::raw::RawGranule::I32 {
                                    valid: None,
                                    bytes: b1,
                                    ..
                                },
                                Some(crate::format_v2::raw::RawGranule::I16 {
                                    valid: None,
                                    bytes: ba0,
                                    ..
                                }),
                                Some(crate::format_v2::raw::RawGranule::I16 {
                                    valid: None,
                                    bytes: ba1,
                                    ..
                                }),
                            ) = (r1, a0, a1)
                            {
                                match r0 {
                                    crate::format_v2::raw::RawGranule::I16 {
                                        valid: None,
                                        bytes: b0,
                                        ..
                                    } => {
                                        let mut push_r = |r: usize| {
                                            let k0 = i16::from_le_bytes([b0[r * 2], b0[r * 2 + 1]])
                                                as i64;
                                            let k1 = i32::from_le_bytes(
                                                b1[r * 4..r * 4 + 4].try_into().unwrap(),
                                            );
                                            let s0 =
                                                i16::from_le_bytes([ba0[r * 2], ba0[r * 2 + 1]]);
                                            let s1 =
                                                i16::from_le_bytes([ba1[r * 2], ba1[r * 2 + 1]]);
                                            buckets[hash_k0_k1_bucket_1024(k0, k1)]
                                                .push(RadixNumItem16 { k0, k1, s0, s1 });
                                        };
                                        match &sel {
                                            Selection::All => (0..g_rows).for_each(&mut push_r),
                                            Selection::Rows(rs) => {
                                                rs.iter().for_each(|&r| push_r(r as usize))
                                            }
                                            Selection::None => {}
                                        }
                                        handled_direct = true;
                                    }
                                    crate::format_v2::raw::RawGranule::I64 {
                                        valid: None,
                                        bytes: b0,
                                        ..
                                    } => {
                                        let mut push_r = |r: usize| {
                                            let k0 = i64::from_le_bytes(
                                                b0[r * 8..r * 8 + 8].try_into().unwrap(),
                                            );
                                            let k1 = i32::from_le_bytes(
                                                b1[r * 4..r * 4 + 4].try_into().unwrap(),
                                            );
                                            let s0 =
                                                i16::from_le_bytes([ba0[r * 2], ba0[r * 2 + 1]]);
                                            let s1 =
                                                i16::from_le_bytes([ba1[r * 2], ba1[r * 2 + 1]]);
                                            buckets[hash_k0_k1_bucket_1024(k0, k1)]
                                                .push(RadixNumItem16 { k0, k1, s0, s1 });
                                        };
                                        match &sel {
                                            Selection::All => (0..g_rows).for_each(&mut push_r),
                                            Selection::Rows(rs) => {
                                                rs.iter().for_each(|&r| push_r(r as usize))
                                            }
                                            Selection::None => {}
                                        }
                                        handled_direct = true;
                                    }
                                    _ => {}
                                }
                            }
                            if handled_direct {
                                continue;
                            }

                            let mut step = |r: usize| {
                                let k0 = r0.get_i64(r).unwrap_or(0);
                                let k1 = r1.get_i64(r).unwrap_or(0) as i32;
                                let s0 = a0.map_or(0, |raw0| raw0.get_i64(r).unwrap_or(0) as i16);
                                let s1 = a1.map_or(0, |raw1| raw1.get_i64(r).unwrap_or(0) as i16);
                                buckets[hash_k0_k1_bucket_1024(k0, k1)].push(RadixNumItem16 {
                                    k0,
                                    k1,
                                    s0,
                                    s1,
                                });
                            };
                            match &sel {
                                Selection::All => (0..g_rows).for_each(&mut step),
                                Selection::Rows(rs) => rs.iter().for_each(|&r| step(r as usize)),
                                Selection::None => {}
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
                buckets
            }
        });

    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }

    let mut per_bucket: Vec<Vec<Vec<RadixNumItem16>>> = (0..RADIX_1024)
        .map(|_| Vec::with_capacity(thread_parts.len()))
        .collect();
    for tb in thread_parts {
        for (b, v) in tb.into_iter().enumerate() {
            if !v.is_empty() {
                per_bucket[b].push(v);
            }
        }
    }

    let bucket_slots: Vec<Mutex<Option<Vec<Vec<RadixNumItem16>>>>> = per_bucket
        .into_iter()
        .map(|v| Mutex::new(Some(v)))
        .collect();
    let next_b = AtomicUsize::new(0);
    let merge_workers = workers.min(RADIX_1024);

    let bucket_rows: Vec<Vec<Vec<KeyValue>>> =
        crate::exec_v2::pool::run_parallel(merge_workers, |_| {
            let slots_ref = &bucket_slots;
            let nb_ref = &next_b;
            {
                let mut rows_out = Vec::new();
                loop {
                    let b = nb_ref.fetch_add(1, AtomOrd::Relaxed);
                    if b >= RADIX_1024 {
                        break;
                    }
                    let vecs = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                    let total_items: usize = vecs.iter().map(|v| v.len()).sum();
                    if total_items == 0 {
                        continue;
                    }
                    let mut map: HashMap<(i64, i32), InlineNumAcc, FastIntBuildHasher> =
                        HashMap::with_capacity_and_hasher(
                            total_items.min(1 << 20),
                            FastIntBuildHasher,
                        );
                    for v in vecs {
                        for it in v {
                            let acc = map
                                .entry((it.k0, it.k1))
                                .or_insert_with(InlineNumAcc::default);
                            acc.count += 1;
                            if has_s0 {
                                acc.s0 += it.s0 as i64;
                                acc.c0 += 1;
                            }
                            if has_s1 {
                                acc.s1 += it.s1 as i64;
                                acc.c1 += 1;
                            }
                        }
                    }
                    let winners: Vec<((i64, i32), InlineNumAcc)> = match topk_mode {
                        BucketTopKMode::CountDescLimit(k) => {
                            let mut heap: BinaryHeap<Reverse<(u64, i64, i32)>> =
                                BinaryHeap::with_capacity(k.min(1024) + 1);
                            for (&(k0, k1), acc) in &map {
                                let cnt = acc.count as u64;
                                if !passes_having(having, cnt) {
                                    continue;
                                }
                                if heap.len() < k {
                                    heap.push(Reverse((cnt, k0, k1)));
                                } else if let Some(&Reverse((min_cnt, _, _))) = heap.peek() {
                                    if cnt > min_cnt {
                                        heap.pop();
                                        heap.push(Reverse((cnt, k0, k1)));
                                    }
                                }
                            }
                            heap.into_iter()
                                .map(|Reverse((_, k0, k1))| ((k0, k1), map[&(k0, k1)]))
                                .collect()
                        }
                        _ => map
                            .into_iter()
                            .filter(|(_, acc)| passes_having(having, acc.count as u64))
                            .collect(),
                    };
                    for ((k0, k1), acc) in winners {
                        rows_out.push(format_inline_num_row(
                            Some(k0),
                            Some(k1 as i64),
                            acc,
                            c0,
                            c1,
                            plan,
                            col_types,
                            outputs,
                        ));
                    }
                }
                rows_out
            }
        });

    Ok(bucket_rows.into_iter().flatten().collect())
}

#[derive(Clone, Copy)]
struct RadixNumItem {
    key: u128,
    s0: i32,
    s1: i32,
    valid: u8, // bit 0 = s0 valid, bit 1 = s1 valid
}

/// Two-pass radix-partitioned `(u128, InlineNumAcc)` for `Q30, Q31, Q32` when key columns
/// are null-free and numeric agg columns fit in `i32` (`I16` / `I32`).
/// Pass 1: 16 threads scatter compact `RadixNumItem`s into 256 flat Vecs (0 hash probes).
/// Pass 2: 16 threads aggregate 1 bucket at a time into ONE pre-sized L3-resident HashMap!
#[allow(clippy::too_many_arguments)]
pub(super) fn run_u128_radix_inline_num(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    c0: usize,
    c1: usize,
    plan: &InlineNumPlan,
    needed_cols: &[usize],
    num_schema_cols: usize,
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    topk_mode: BucketTopKMode,
    workers: usize,
) -> Result<Vec<Vec<KeyValue>>, String> {
    let fits_16 = matches!(col_types[c1], ColType::I16 | ColType::I32 | ColType::Date32)
        && plan.num_slots.iter().all(|&(c, _)| {
            col_types[c] == ColType::I16
                && desc.parts.iter().all(|p| !p.meta().columns[c].has_nulls)
        });
    if fits_16 {
        return run_u128_radix_inline_num_16(
            desc,
            filter,
            chunks,
            c0,
            c1,
            plan,
            needed_cols,
            num_schema_cols,
            col_types,
            outputs,
            having,
            topk_mode,
            workers,
        );
    }
    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);
    let slot0_col = plan.num_slots.first().map(|&(c, _)| c);
    let slot1_col = plan.num_slots.get(1).map(|&(c, _)| c);

    // Pass 1: Parallel radix scatter into 256 partition buffers per thread.
    let thread_parts: Vec<Vec<Vec<RadixNumItem>>> =
        crate::exec_v2::pool::run_parallel(thread_count, |_| {
            let parts = &desc.parts;
            let err_ref = &first_err;
            let next_ref = &next_chunk;
            {
                let mut buckets: Vec<Vec<RadixNumItem>> =
                    (0..NUM_BUCKETS).map(|_| Vec::new()).collect();
                let mut cur_part: Option<usize> = None;
                let mut pool = PartCursorPool::new();
                let mut ordered_preds: Vec<&NativePred> = Vec::new();

                loop {
                    if err_ref.lock().unwrap().is_some() {
                        break;
                    }
                    let idx = next_ref.fetch_add(1, AtomOrd::Relaxed);
                    if idx >= chunks.len() {
                        break;
                    }
                    let (p_idx, ref granules) = chunks[idx];
                    let part = &parts[p_idx];
                    if cur_part != Some(p_idx) {
                        pool.clear();
                        cur_part = Some(p_idx);
                        ordered_preds.clear();
                        if let Some(f) = filter {
                            split_conjuncts(f, &mut ordered_preds);
                            ordered_preds.sort_by_key(|p| pred_cost(p, part));
                        }
                    }
                    let res = (|| -> Result<(), String> {
                        for &g in granules {
                            let g_rows = part.meta().granule_row_count(g);
                            let sel = if ordered_preds.is_empty() {
                                Selection::All
                            } else {
                                eval_conjuncts_on_granule(
                                    part,
                                    &mut pool.cursors,
                                    g,
                                    g_rows,
                                    &ordered_preds,
                                )?
                            };
                            if sel.is_empty() {
                                continue;
                            }
                            let decoded = pool.load_and_decode(
                                part,
                                needed_cols,
                                g,
                                g_rows,
                                num_schema_cols,
                            )?;
                            let r0 = decoded[c0].as_ref().unwrap();
                            let r1 = decoded[c1].as_ref().unwrap();
                            let a0 = slot0_col.map(|c| decoded[c].as_ref().unwrap());
                            let a1 = slot1_col.map(|c| decoded[c].as_ref().unwrap());

                            let mut step = |r: usize| {
                                let v0 = r0.get_i64(r).unwrap_or(0);
                                let v1 = r1.get_i64(r).unwrap_or(0);
                                let key = ((v0 as u64 as u128) << 64) | (v1 as u64 as u128);
                                let mut s0 = 0i32;
                                let mut s1 = 0i32;
                                let mut valid = 0u8;
                                if let Some(raw0) = a0 {
                                    if let Some(x) = raw0.get_i64(r) {
                                        s0 = x as i32;
                                        valid |= 1;
                                    }
                                }
                                if let Some(raw1) = a1 {
                                    if let Some(x) = raw1.get_i64(r) {
                                        s1 = x as i32;
                                        valid |= 2;
                                    }
                                }
                                buckets[hash_u128_bucket(key)].push(RadixNumItem {
                                    key,
                                    s0,
                                    s1,
                                    valid,
                                });
                            };
                            match &sel {
                                Selection::All => (0..g_rows).for_each(&mut step),
                                Selection::Rows(rs) => rs.iter().for_each(|&r| step(r as usize)),
                                Selection::None => {}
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
                buckets
            }
        });

    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }

    // Transpose 256 buckets so each worker owns and drops one bucket at a time!
    let mut per_bucket: Vec<Vec<Vec<RadixNumItem>>> = (0..NUM_BUCKETS)
        .map(|_| Vec::with_capacity(thread_parts.len()))
        .collect();
    for tb in thread_parts {
        for (b, v) in tb.into_iter().enumerate() {
            if !v.is_empty() {
                per_bucket[b].push(v);
            }
        }
    }
    let bucket_slots: Vec<Mutex<Option<Vec<Vec<RadixNumItem>>>>> = per_bucket
        .into_iter()
        .map(|v| Mutex::new(Some(v)))
        .collect();
    let next_b = AtomicUsize::new(0);
    let merge_workers = workers.min(NUM_BUCKETS);

    // Pass 2: Parallel single-map pre-sized aggregation per bucket (0 rehashes, 0 merge copy!).
    let bucket_rows: Vec<Vec<Vec<KeyValue>>> =
        crate::exec_v2::pool::run_parallel(merge_workers, |_| {
            let slots_ref = &bucket_slots;
            let nb_ref = &next_b;
            {
                let mut rows_out = Vec::new();
                loop {
                    let b = nb_ref.fetch_add(1, AtomOrd::Relaxed);
                    if b >= NUM_BUCKETS {
                        break;
                    }
                    let vecs = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                    let total_items: usize = vecs.iter().map(|v| v.len()).sum();
                    if total_items == 0 {
                        continue;
                    }
                    let mut map: HashMap<u128, InlineNumAcc, RandomState> =
                        HashMap::with_capacity_and_hasher(
                            total_items.min(524_288),
                            RandomState::with_seeds(1, 2, 3, 4),
                        );
                    for v in vecs {
                        for item in v {
                            let acc = map.entry(item.key).or_default();
                            acc.count += 1;
                            if item.valid & 1 != 0 {
                                acc.s0 += item.s0 as i64;
                                acc.c0 += 1;
                            }
                            if item.valid & 2 != 0 {
                                acc.s1 += item.s1 as i64;
                                acc.c1 += 1;
                            }
                        }
                    }

                    let winners: Vec<(u128, InlineNumAcc)> = match topk_mode {
                        BucketTopKMode::CountDescLimit(k) => {
                            let mut top: Vec<(u128, InlineNumAcc)> =
                                Vec::with_capacity(k.min(1024) + 1);
                            let mut min_cnt = 0u32;
                            for (key, acc) in map {
                                if !passes_having(having, acc.count as u64) {
                                    continue;
                                }
                                if top.len() < k {
                                    top.push((key, acc));
                                    if top.len() == k {
                                        min_cnt = top.iter().map(|x| x.1.count).min().unwrap_or(0);
                                    }
                                } else if acc.count > min_cnt {
                                    if let Some(pos) = top.iter().position(|x| x.1.count == min_cnt)
                                    {
                                        top[pos] = (key, acc);
                                        min_cnt = top.iter().map(|x| x.1.count).min().unwrap_or(0);
                                    }
                                }
                            }
                            top
                        }
                        _ => map
                            .into_iter()
                            .filter(|(_, a)| passes_having(having, a.count as u64))
                            .collect(),
                    };

                    for (packed, acc) in winners {
                        let v0 = Some((packed >> 64) as u64 as i64);
                        let v1 = Some(packed as u64 as i64);
                        rows_out.push(format_inline_num_row(
                            v0, v1, acc, c0, c1, plan, col_types, outputs,
                        ));
                    }
                }
                rows_out
            }
        });

    Ok(bucket_rows.into_iter().flatten().collect())
}

/// Descriptor for composite `(1-2 int/extract-minute keys + 1 UTF-8 key)` `COUNT(*)` (`Q14, Q16, Q18`).
pub(super) struct IntPlusStrPlan {
    pub(super) int_keys: Vec<(usize, usize, bool)>, // (key_pos, col_idx, is_extract_minute)
    pub(super) str_key_pos: usize,
    pub(super) str_col: usize,
}

pub(super) fn detect_int_plus_str_count(
    group_keys: &[GroupKeyExpr],
    col_types: &[ColType],
) -> Option<IntPlusStrPlan> {
    if group_keys.len() < 2 || group_keys.len() > 3 {
        return None;
    }
    let mut int_keys = Vec::new();
    let mut str_key: Option<(usize, usize)> = None;
    for (ki, gk) in group_keys.iter().enumerate() {
        match gk {
            GroupKeyExpr::Col(c) if col_types[*c] == ColType::Utf8 => {
                if str_key.is_some() {
                    return None;
                }
                str_key = Some((ki, *c));
            }
            GroupKeyExpr::Col(c)
                if matches!(
                    col_types[*c],
                    ColType::I16 | ColType::I32 | ColType::I64 | ColType::Date32 | ColType::TsMicro
                ) =>
            {
                int_keys.push((ki, *c, false));
            }
            GroupKeyExpr::ExtractMinute(c) => {
                int_keys.push((ki, *c, true));
            }
            _ => return None,
        }
    }
    let (str_key_pos, str_col) = str_key?;
    if int_keys.is_empty() || int_keys.len() > 2 {
        return None;
    }
    Some(IntPlusStrPlan {
        int_keys,
        str_key_pos,
        str_col,
    })
}

#[inline]
fn hash_u128_bucket_1024(k: u128) -> usize {
    let lo = k as u64;
    let hi = (k >> 64) as u64;
    let mixed = lo.wrapping_mul(0x9E3779B97F4A7C15) ^ hi.wrapping_mul(0xBF58476D1CE4E5B9);
    ((mixed ^ (mixed >> 30)).wrapping_mul(0x94D049BB133111EB) >> 54) as usize
}

/// Fast 8-byte `i64` empty-string split for 1-int-key + 1-string-key (`Q16`: UserID, SearchPhrase).
/// Halves DRAM traffic vs `u128` and uses 1024 L3-resident radix buckets!
#[allow(clippy::too_many_arguments)]
fn run_i64_plus_str_count(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    plan: &IntPlusStrPlan,
    needed_cols: &[usize],
    num_schema_cols: usize,
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    topk_mode: BucketTopKMode,
    workers: usize,
    hasher_state: &RandomState,
) -> Result<Vec<Vec<KeyValue>>, String> {
    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);
    let i0_spec = plan.int_keys[0];
    let fused_nonempty = matches!(
        filter,
        Some(NativePred::Cmp {
            col: fc,
            op: crate::exec_v2::plan::CmpOp::Neq,
            val: KeyValue::Utf8(s),
        }) if *fc == plan.str_col && s.is_empty()
    );

    struct ThreadSplit64 {
        empty_buckets: Vec<Vec<(i64, u32)>>,
        nonempty_buckets: Vec<StrScatterBucket>,
    }

    let thread_res: Vec<ThreadSplit64> = crate::exec_v2::pool::run_parallel(thread_count, |_| {
        let parts = &desc.parts;
        let err_ref = &first_err;
        let next_ref = &next_chunk;
        let hs = hasher_state.clone();
        {
            let mut empty_buckets: Vec<Vec<(i64, u32)>> = if fused_nonempty {
                Vec::new()
            } else {
                (0..RADIX_1024).map(|_| Vec::new()).collect()
            };
            let mut nonempty_buckets: Vec<StrScatterBucket> = (0..NUM_STR_BUCKETS)
                .map(|_| StrScatterBucket::new())
                .collect();
            let mut cur_part: Option<usize> = None;
            let mut pool = PartCursorPool::new();
            let mut ordered_preds: Vec<&NativePred> = Vec::new();
            let mut key_buf = Vec::with_capacity(128);
            let mut dict_map: HashMap<(i64, i32), u32, FastIntBuildHasher> =
                HashMap::with_hasher(FastIntBuildHasher);
            let mut dict_part_ref: Option<
                std::sync::Arc<crate::format_v2::reader::StringDictionary>,
            > = None;

            let flush_dict_map =
                |dmap: &mut HashMap<(i64, i32), u32, FastIntBuildHasher>,
                 dref: &mut Option<std::sync::Arc<crate::format_v2::reader::StringDictionary>>,
                 kbuf: &mut Vec<u8>,
                 nbuckets: &mut [StrScatterBucket]| {
                    if let Some(d) = dref.take() {
                        for ((v0, code), cnt) in dmap.drain() {
                            kbuf.clear();
                            kbuf.extend_from_slice(&v0.to_le_bytes());
                            kbuf.extend_from_slice(d.get_bytes(code as u16));
                            let h = hs.hash_one(kbuf.as_slice());
                            nbuckets[(h >> 58) as usize].push_cnt(h, kbuf, cnt);
                        }
                    }
                };

            loop {
                if err_ref.lock().unwrap().is_some() {
                    break;
                }
                let idx = next_ref.fetch_add(1, AtomOrd::Relaxed);
                if idx >= chunks.len() {
                    break;
                }
                let (p_idx, ref granules) = chunks[idx];
                let part = &parts[p_idx];
                if cur_part != Some(p_idx) {
                    flush_dict_map(
                        &mut dict_map,
                        &mut dict_part_ref,
                        &mut key_buf,
                        &mut nonempty_buckets,
                    );
                    pool.clear();
                    cur_part = Some(p_idx);
                    ordered_preds.clear();
                    if !fused_nonempty {
                        if let Some(f) = filter {
                            split_conjuncts(f, &mut ordered_preds);
                            ordered_preds.sort_by_key(|p| pred_cost(p, part));
                        }
                    }
                }
                let res = (|| -> Result<(), String> {
                    for &g in granules {
                        let g_rows = part.meta().granule_row_count(g);
                        let sel = if ordered_preds.is_empty() {
                            Selection::All
                        } else {
                            eval_conjuncts_on_granule(
                                part,
                                &mut pool.cursors,
                                g,
                                g_rows,
                                &ordered_preds,
                            )?
                        };
                        if sel.is_empty() {
                            continue;
                        }
                        if fused_nonempty && matches!(sel, Selection::All) {
                            // Late-materialize `i0` (e.g. SearchEngineID in Q14): decode cheap LZ4
                            // `str_col` first and skip all-empty granules completely!
                            let s_only = crate::exec_v2::filter::decode_col(
                                part,
                                &mut pool.cursors,
                                plan.str_col,
                                g,
                                g_rows,
                            )?;
                            match s_only {
                                crate::format_v2::raw::RawGranule::Utf8Plain {
                                    valid: None,
                                    offsets,
                                    ..
                                } => {
                                    if offsets[g_rows] == 0 {
                                        continue;
                                    }
                                }
                                crate::format_v2::raw::RawGranule::Utf8Dict {
                                    valid: None,
                                    codes_bytes,
                                    dict,
                                    ..
                                } => {
                                    if let Some(ec) = dict.empty_code() {
                                        let ec_le = ec.to_le_bytes();
                                        let any_ne = codes_bytes
                                            .chunks_exact(2)
                                            .any(|c2| c2[0] != ec_le[0] || c2[1] != ec_le[1]);
                                        if !any_ne {
                                            continue;
                                        }
                                    }
                                }
                                _ => {}
                            }
                        }
                        let decoded =
                            pool.load_and_decode(part, needed_cols, g, g_rows, num_schema_cols)?;
                        let s_raw = decoded[plan.str_col].as_ref().unwrap();
                        let i0_raw = decoded[i0_spec.1].as_ref().unwrap();
                        if fused_nonempty && matches!(sel, Selection::All) {
                            match s_raw {
                                crate::format_v2::raw::RawGranule::Utf8Plain {
                                    valid: None,
                                    offsets,
                                    data,
                                    ..
                                } => {
                                    for r in 0..g_rows {
                                        let s = offsets[r] as usize;
                                        let e = offsets[r + 1] as usize;
                                        if s == e {
                                            continue;
                                        }
                                        let mut v0 = i0_raw.get_i64(r).unwrap_or(0);
                                        if i0_spec.2 {
                                            v0 = if v0 >= 0 {
                                                ((v0 as u64 / 60_000_000) % 60) as i64
                                            } else {
                                                v0.div_euclid(60_000_000).rem_euclid(60)
                                            };
                                        }
                                        key_buf.clear();
                                        key_buf.extend_from_slice(&v0.to_le_bytes());
                                        key_buf.extend_from_slice(&data[s..e]);
                                        let h = hs.hash_one(key_buf.as_slice());
                                        nonempty_buckets[(h >> 58) as usize].push(h, &key_buf);
                                    }
                                    continue;
                                }
                                crate::format_v2::raw::RawGranule::Utf8Dict {
                                    valid: None,
                                    codes_bytes,
                                    dict,
                                    ..
                                } => {
                                    if dict_part_ref.is_none() {
                                        dict_part_ref = Some(dict.clone());
                                    }
                                    let ec = dict.empty_code();
                                    for (r, c2) in codes_bytes.chunks_exact(2).enumerate() {
                                        let code = u16::from_le_bytes([c2[0], c2[1]]);
                                        if ec == Some(code) {
                                            continue;
                                        }
                                        let mut v0 = i0_raw.get_i64(r).unwrap_or(0);
                                        if i0_spec.2 {
                                            v0 = if v0 >= 0 {
                                                ((v0 as u64 / 60_000_000) % 60) as i64
                                            } else {
                                                v0.div_euclid(60_000_000).rem_euclid(60)
                                            };
                                        }
                                        *dict_map.entry((v0, code as i32)).or_insert(0) += 1;
                                    }
                                    continue;
                                }
                                _ => {}
                            }
                        }
                        if !fused_nonempty && !i0_spec.2 && matches!(sel, Selection::All) {
                            if let (
                                crate::format_v2::raw::RawGranule::I64 {
                                    valid: None,
                                    bytes: i0_bytes,
                                    ..
                                },
                                crate::format_v2::raw::RawGranule::Utf8Plain {
                                    valid: None,
                                    offsets,
                                    data,
                                    ..
                                },
                            ) = (i0_raw, s_raw)
                            {
                                let mut prev_e: Option<(i64, u32)> = None;
                                for r in 0..g_rows {
                                    let v0 = i64::from_le_bytes(
                                        i0_bytes[r * 8..r * 8 + 8].try_into().unwrap(),
                                    );
                                    let s = offsets[r] as usize;
                                    let e = offsets[r + 1] as usize;
                                    if s == e {
                                        if let Some((pv, ref mut pc)) = prev_e {
                                            if pv == v0 {
                                                *pc += 1;
                                                continue;
                                            }
                                            let b = (((pv as u64).wrapping_mul(0x9E3779B97F4A7C15))
                                                >> 54)
                                                as usize;
                                            empty_buckets[b].push((pv, *pc));
                                        }
                                        prev_e = Some((v0, 1));
                                    } else {
                                        key_buf.clear();
                                        key_buf.extend_from_slice(&v0.to_le_bytes());
                                        key_buf.extend_from_slice(&data[s..e]);
                                        let h = hs.hash_one(key_buf.as_slice());
                                        nonempty_buckets[(h >> 58) as usize].push(h, &key_buf);
                                    }
                                }
                                if let Some((pv, pc)) = prev_e {
                                    let b = (((pv as u64).wrapping_mul(0x9E3779B97F4A7C15)) >> 54)
                                        as usize;
                                    empty_buckets[b].push((pv, pc));
                                }
                                continue;
                            }
                        }
                        let mut prev_e: Option<(i64, u32)> = None;
                        let mut step = |r: usize| {
                            let sb = s_raw.get_str_bytes(r).unwrap_or(b"");
                            if sb.is_empty() {
                                if fused_nonempty {
                                    return;
                                }
                                let mut v0 = i0_raw.get_i64(r).unwrap_or(0);
                                if i0_spec.2 {
                                    v0 = if v0 >= 0 {
                                        ((v0 as u64 / 60_000_000) % 60) as i64
                                    } else {
                                        v0.div_euclid(60_000_000).rem_euclid(60)
                                    };
                                }
                                if let Some((pv, ref mut pc)) = prev_e {
                                    if pv == v0 {
                                        *pc += 1;
                                        return;
                                    }
                                    let b = (((pv as u64).wrapping_mul(0x9E3779B97F4A7C15)) >> 54)
                                        as usize;
                                    empty_buckets[b].push((pv, *pc));
                                }
                                prev_e = Some((v0, 1));
                            } else {
                                let mut v0 = i0_raw.get_i64(r).unwrap_or(0);
                                if i0_spec.2 {
                                    v0 = if v0 >= 0 {
                                        ((v0 as u64 / 60_000_000) % 60) as i64
                                    } else {
                                        v0.div_euclid(60_000_000).rem_euclid(60)
                                    };
                                }
                                key_buf.clear();
                                key_buf.extend_from_slice(&v0.to_le_bytes());
                                key_buf.extend_from_slice(sb);
                                let h = hs.hash_one(key_buf.as_slice());
                                nonempty_buckets[(h >> 58) as usize].push(h, &key_buf);
                            }
                        };
                        match &sel {
                            Selection::All => (0..g_rows).for_each(&mut step),
                            Selection::Rows(rs) => rs.iter().for_each(|&r| step(r as usize)),
                            Selection::None => {}
                        }
                        if let Some((pv, pc)) = prev_e {
                            let b = (((pv as u64).wrapping_mul(0x9E3779B97F4A7C15)) >> 54) as usize;
                            empty_buckets[b].push((pv, pc));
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
            flush_dict_map(
                &mut dict_map,
                &mut dict_part_ref,
                &mut key_buf,
                &mut nonempty_buckets,
            );
            ThreadSplit64 {
                empty_buckets,
                nonempty_buckets,
            }
        }
    });

    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }

    let empty_count = if fused_nonempty { 0 } else { RADIX_1024 };
    let mut per_empty: Vec<Vec<Vec<(i64, u32)>>> = (0..empty_count)
        .map(|_| Vec::with_capacity(thread_res.len()))
        .collect();
    let mut per_nonempty: Vec<Vec<StrScatterBucket>> = (0..NUM_STR_BUCKETS)
        .map(|_| Vec::with_capacity(thread_res.len()))
        .collect();
    for tr in thread_res {
        for (b, v) in tr.empty_buckets.into_iter().enumerate() {
            if !v.is_empty() {
                per_empty[b].push(v);
            }
        }
        for (b, sb) in tr.nonempty_buckets.into_iter().enumerate() {
            if !sb.entries.is_empty() {
                per_nonempty[b].push(sb);
            }
        }
    }

    let empty_slots: Vec<Mutex<Option<Vec<Vec<(i64, u32)>>>>> =
        per_empty.into_iter().map(|v| Mutex::new(Some(v))).collect();
    let nonempty_slots: Vec<Mutex<Option<Vec<StrScatterBucket>>>> = per_nonempty
        .into_iter()
        .map(|v| Mutex::new(Some(v)))
        .collect();

    let emit_row = |v0: i64, s_bytes: &[u8], cnt: u64| -> Vec<KeyValue> {
        let mut kvs = vec![KeyValue::Null; 2];
        let (kp0, c0, is_min0) = i0_spec;
        kvs[kp0] = if is_min0 {
            KeyValue::I32(v0 as i32)
        } else {
            i64_to_typed_kv(Some(v0), col_types[c0], 0)
        };
        kvs[plan.str_key_pos] =
            KeyValue::Utf8(unsafe { std::str::from_utf8_unchecked(s_bytes) }.to_string());
        outputs
            .iter()
            .map(|o| match o.item_ref {
                GroupOutputRef::Key(ki) => kvs[ki].clone(),
                GroupOutputRef::Agg(_) => KeyValue::I64(cnt as i64),
            })
            .collect()
    };

    let next_e = AtomicUsize::new(0);
    let next_n = AtomicUsize::new(0);
    let merge_workers = workers.min(NUM_BUCKETS);
    let bucket_rows: Vec<Vec<Vec<KeyValue>>> =
        crate::exec_v2::pool::run_parallel(merge_workers, |_| {
            let es_ref = &empty_slots;
            let ns_ref = &nonempty_slots;
            let ne_ref = &next_e;
            let nn_ref = &next_n;
            let emit_ref = &emit_row;
            {
                let mut rows_out = Vec::new();
                loop {
                    let b = ne_ref.fetch_add(1, AtomOrd::Relaxed);
                    if b >= empty_count {
                        break;
                    }
                    let evecs = es_ref[b].lock().unwrap().take().unwrap_or_default();
                    let total_e: usize = evecs.iter().map(|v| v.len()).sum();
                    if total_e > 0 {
                        let mut merged: HashMap<i64, u32, FastIntBuildHasher> =
                            HashMap::with_capacity_and_hasher(
                                (total_e / 2).max(64),
                                FastIntBuildHasher,
                            );
                        for v in evecs {
                            for (x, c) in v {
                                *merged.entry(x).or_insert(0) += c;
                            }
                        }
                        match topk_mode {
                            BucketTopKMode::CountDescLimit(k) => {
                                let mut heap: BinaryHeap<Reverse<(u32, i64)>> =
                                    BinaryHeap::with_capacity(k.min(1024) + 1);
                                for (v0, cnt) in merged {
                                    if !passes_having(having, cnt as u64) {
                                        continue;
                                    }
                                    if heap.len() < k {
                                        heap.push(Reverse((cnt, v0)));
                                    } else if let Some(&Reverse((min_c, _))) = heap.peek() {
                                        if cnt > min_c {
                                            heap.pop();
                                            heap.push(Reverse((cnt, v0)));
                                        }
                                    }
                                }
                                for Reverse((cnt, v0)) in heap {
                                    rows_out.push(emit_ref(v0, b"", cnt as u64));
                                }
                            }
                            _ => {
                                for (v0, cnt) in merged {
                                    if passes_having(having, cnt as u64) {
                                        rows_out.push(emit_ref(v0, b"", cnt as u64));
                                    }
                                }
                            }
                        }
                    }
                }
                loop {
                    let b = nn_ref.fetch_add(1, AtomOrd::Relaxed);
                    if b >= NUM_STR_BUCKETS {
                        break;
                    }
                    let sbs = ns_ref[b].lock().unwrap().take().unwrap_or_default();
                    let total_entries: usize = sbs.iter().map(|s| s.entries.len()).sum();
                    if total_entries > 0 {
                        let total_arena: usize = sbs.iter().map(|s| s.arena.len()).sum();
                        let mut merged: ArenaBucket<u32> = ArenaBucket::with_capacity(
                            (total_entries / 2).max(64),
                            (total_arena / 2).max(1024),
                        );
                        for sb in sbs {
                            for (h, off, len, cnt) in sb.entries {
                                let key = &sb.arena[off as usize..(off + len) as usize];
                                *merged.get_or_insert_with(h, key, || 0u32) += cnt;
                            }
                        }
                        match topk_mode {
                            BucketTopKMode::CountDescLimit(k) => {
                                let mut heap: BinaryHeap<Reverse<(u32, u32, u32)>> =
                                    BinaryHeap::with_capacity(k.min(1024) + 1);
                                for (_, off, len, cnt) in &merged.table {
                                    if !passes_having(having, *cnt as u64) {
                                        continue;
                                    }
                                    if heap.len() < k {
                                        heap.push(Reverse((*cnt, *off, *len)));
                                    } else if let Some(&Reverse((min_c, _, _))) = heap.peek() {
                                        if *cnt > min_c {
                                            heap.pop();
                                            heap.push(Reverse((*cnt, *off, *len)));
                                        }
                                    }
                                }
                                for Reverse((cnt, off, len)) in heap {
                                    let kb = &merged.arena[off as usize..(off + len) as usize];
                                    let v0 = i64::from_le_bytes(kb[..8].try_into().unwrap());
                                    rows_out.push(emit_ref(v0, &kb[8..], cnt as u64));
                                }
                            }
                            _ => {
                                for (_, off, len, cnt) in merged.table {
                                    if passes_having(having, cnt as u64) {
                                        let kb = &merged.arena[off as usize..(off + len) as usize];
                                        let v0 = i64::from_le_bytes(kb[..8].try_into().unwrap());
                                        rows_out.push(emit_ref(v0, &kb[8..], cnt as u64));
                                    }
                                }
                            }
                        }
                    }
                }
                rows_out
            }
        });

    Ok(bucket_rows.into_iter().flatten().collect())
}

/// Compact 16-byte RLE fast path for `Q18` (`(i64, i32/minute, str)` + `COUNT(*)`):
/// Uses `EmptyRun16` (16 bytes vs 32 bytes for `(u128, u32)`) + direct raw-slice loop
/// + 64-bucket `ArenaBucket` for non-empty strings.
#[allow(clippy::too_many_arguments)]
fn run_i64_i32_plus_str_count(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    plan: &IntPlusStrPlan,
    needed_cols: &[usize],
    num_schema_cols: usize,
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    topk_mode: BucketTopKMode,
    workers: usize,
    hasher_state: &RandomState,
) -> Result<Vec<Vec<KeyValue>>, String> {
    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);
    let i0_spec = plan.int_keys[0];
    let i1_spec = plan.int_keys[1];

    struct ThreadSplit16 {
        empty_buckets: Vec<Vec<EmptyRun16>>,
        nonempty_buckets: Vec<StrScatterBucket>,
    }

    let thread_res: Vec<ThreadSplit16> = crate::exec_v2::pool::run_parallel(thread_count, |_| {
        let parts = &desc.parts;
        let err_ref = &first_err;
        let next_ref = &next_chunk;
        let hs = hasher_state.clone();
        {
            let mut empty_buckets: Vec<Vec<EmptyRun16>> =
                (0..RADIX_1024).map(|_| Vec::new()).collect();
            let mut nonempty_buckets: Vec<StrScatterBucket> = (0..NUM_STR_BUCKETS)
                .map(|_| StrScatterBucket::new())
                .collect();
            let mut cur_part: Option<usize> = None;
            let mut pool = PartCursorPool::new();
            let mut ordered_preds: Vec<&NativePred> = Vec::new();
            let mut key_buf = Vec::with_capacity(128);
            let mut dict_map: HashMap<(i64, i32), u32, FastIntBuildHasher> =
                HashMap::with_hasher(FastIntBuildHasher);
            let mut dict_part_ref: Option<
                std::sync::Arc<crate::format_v2::reader::StringDictionary>,
            > = None;

            let flush_dict_map =
                |dmap: &mut HashMap<(i64, i32), u32, FastIntBuildHasher>,
                 dref: &mut Option<std::sync::Arc<crate::format_v2::reader::StringDictionary>>,
                 kbuf: &mut Vec<u8>,
                 nbuckets: &mut [StrScatterBucket]| {
                    if let Some(d) = dref.take() {
                        for ((v0, code), cnt) in dmap.drain() {
                            kbuf.clear();
                            kbuf.extend_from_slice(&v0.to_le_bytes());
                            kbuf.extend_from_slice(d.get_bytes(code as u16));
                            let h = hs.hash_one(kbuf.as_slice());
                            nbuckets[(h >> 58) as usize].push_cnt(h, kbuf, cnt);
                        }
                    }
                };

            loop {
                if err_ref.lock().unwrap().is_some() {
                    break;
                }
                let idx = next_ref.fetch_add(1, AtomOrd::Relaxed);
                if idx >= chunks.len() {
                    break;
                }
                let (p_idx, ref granules) = chunks[idx];
                let part = &parts[p_idx];
                if cur_part != Some(p_idx) {
                    flush_dict_map(
                        &mut dict_map,
                        &mut dict_part_ref,
                        &mut key_buf,
                        &mut nonempty_buckets,
                    );
                    pool.clear();
                    cur_part = Some(p_idx);
                    ordered_preds.clear();
                    if let Some(f) = filter {
                        split_conjuncts(f, &mut ordered_preds);
                        ordered_preds.sort_by_key(|p| pred_cost(p, part));
                    }
                }
                let res = (|| -> Result<(), String> {
                    for &g in granules {
                        let g_rows = part.meta().granule_row_count(g);
                        let sel = if ordered_preds.is_empty() {
                            Selection::All
                        } else {
                            eval_conjuncts_on_granule(
                                part,
                                &mut pool.cursors,
                                g,
                                g_rows,
                                &ordered_preds,
                            )?
                        };
                        if sel.is_empty() {
                            continue;
                        }
                        let decoded =
                            pool.load_and_decode(part, needed_cols, g, g_rows, num_schema_cols)?;
                        let s_raw = decoded[plan.str_col].as_ref().unwrap();
                        let i0_raw = decoded[i0_spec.1].as_ref().unwrap();
                        let i1_raw = decoded[i1_spec.1].as_ref().unwrap();

                        // Direct raw-slice fast path for Q18: I64 + TsMicro(minute) + Utf8Plain!
                        if !i0_spec.2 && i1_spec.2 && matches!(sel, Selection::All) {
                            if let (
                                crate::format_v2::raw::RawGranule::I64 {
                                    valid: None,
                                    bytes: b0,
                                    ..
                                },
                                crate::format_v2::raw::RawGranule::TsMicro {
                                    valid: None,
                                    bytes: b1,
                                    ..
                                },
                                crate::format_v2::raw::RawGranule::Utf8Plain {
                                    valid: None,
                                    offsets,
                                    data,
                                    ..
                                },
                            ) = (i0_raw, i1_raw, s_raw)
                            {
                                let mut prev_e: Option<EmptyRun16> = None;
                                let mut min_lo: i64 = i64::MAX;
                                let mut min_hi: i64 = i64::MIN;
                                let mut cached_min: i32 = 0;
                                for r in 0..g_rows {
                                    let v0 = i64::from_le_bytes(
                                        b0[r * 8..r * 8 + 8].try_into().unwrap(),
                                    );
                                    let ts = i64::from_le_bytes(
                                        b1[r * 8..r * 8 + 8].try_into().unwrap(),
                                    );
                                    let v1 = if ts >= min_lo && ts < min_hi {
                                        cached_min
                                    } else {
                                        let m = if ts >= 0 {
                                            let q = (ts as u64) / 60_000_000;
                                            min_lo = (q * 60_000_000) as i64;
                                            min_hi = min_lo.saturating_add(60_000_000);
                                            (q % 60) as i32
                                        } else {
                                            let q = ts.div_euclid(60_000_000);
                                            min_lo = q * 60_000_000;
                                            min_hi = min_lo + 60_000_000;
                                            q.rem_euclid(60) as i32
                                        };
                                        cached_min = m;
                                        m
                                    };
                                    let s = offsets[r] as usize;
                                    let e = offsets[r + 1] as usize;
                                    if s == e {
                                        if let Some(ref mut pr) = prev_e {
                                            if pr.k0 == v0 && pr.k1 == v1 {
                                                pr.cnt += 1;
                                                continue;
                                            }
                                            empty_buckets[hash_k0_k1_bucket_1024(pr.k0, pr.k1)]
                                                .push(*pr);
                                        }
                                        prev_e = Some(EmptyRun16 {
                                            k0: v0,
                                            k1: v1,
                                            cnt: 1,
                                        });
                                    } else {
                                        key_buf.clear();
                                        key_buf.extend_from_slice(&v0.to_le_bytes());
                                        key_buf.extend_from_slice(&v1.to_le_bytes());
                                        key_buf.extend_from_slice(&data[s..e]);
                                        let h = hs.hash_one(key_buf.as_slice());
                                        nonempty_buckets[(h >> 58) as usize].push(h, &key_buf);
                                    }
                                }
                                if let Some(pr) = prev_e {
                                    empty_buckets[hash_k0_k1_bucket_1024(pr.k0, pr.k1)].push(pr);
                                }
                                continue;
                            }
                        }

                        let mut prev_e: Option<EmptyRun16> = None;
                        let mut step = |r: usize| {
                            let mut v0 = i0_raw.get_i64(r).unwrap_or(0);
                            if i0_spec.2 {
                                v0 = if v0 >= 0 {
                                    ((v0 as u64 / 60_000_000) % 60) as i64
                                } else {
                                    v0.div_euclid(60_000_000).rem_euclid(60)
                                };
                            }
                            let x1 = i1_raw.get_i64(r).unwrap_or(0);
                            let v1 = if i1_spec.2 {
                                if x1 >= 0 {
                                    ((x1 as u64 / 60_000_000) % 60) as i32
                                } else {
                                    x1.div_euclid(60_000_000).rem_euclid(60) as i32
                                }
                            } else {
                                x1 as i32
                            };
                            let sb = s_raw.get_str_bytes(r).unwrap_or(b"");
                            if sb.is_empty() {
                                if let Some(ref mut pr) = prev_e {
                                    if pr.k0 == v0 && pr.k1 == v1 {
                                        pr.cnt += 1;
                                        return;
                                    }
                                    empty_buckets[hash_k0_k1_bucket_1024(pr.k0, pr.k1)].push(*pr);
                                }
                                prev_e = Some(EmptyRun16 {
                                    k0: v0,
                                    k1: v1,
                                    cnt: 1,
                                });
                            } else {
                                key_buf.clear();
                                key_buf.extend_from_slice(&v0.to_le_bytes());
                                key_buf.extend_from_slice(&v1.to_le_bytes());
                                key_buf.extend_from_slice(sb);
                                let h = hs.hash_one(key_buf.as_slice());
                                nonempty_buckets[(h >> 58) as usize].push(h, &key_buf);
                            }
                        };
                        match &sel {
                            Selection::All => (0..g_rows).for_each(&mut step),
                            Selection::Rows(rs) => rs.iter().for_each(|&r| step(r as usize)),
                            Selection::None => {}
                        }
                        if let Some(pr) = prev_e {
                            empty_buckets[hash_k0_k1_bucket_1024(pr.k0, pr.k1)].push(pr);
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
            ThreadSplit16 {
                empty_buckets,
                nonempty_buckets,
            }
        }
    });

    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }

    let mut per_empty: Vec<Vec<Vec<EmptyRun16>>> = (0..RADIX_1024)
        .map(|_| Vec::with_capacity(thread_res.len()))
        .collect();
    let mut per_nonempty: Vec<Vec<StrScatterBucket>> = (0..NUM_STR_BUCKETS)
        .map(|_| Vec::with_capacity(thread_res.len()))
        .collect();
    for tr in thread_res {
        for (b, v) in tr.empty_buckets.into_iter().enumerate() {
            if !v.is_empty() {
                per_empty[b].push(v);
            }
        }
        for (b, sb) in tr.nonempty_buckets.into_iter().enumerate() {
            if !sb.entries.is_empty() {
                per_nonempty[b].push(sb);
            }
        }
    }

    let empty_slots: Vec<Mutex<Option<Vec<Vec<EmptyRun16>>>>> =
        per_empty.into_iter().map(|v| Mutex::new(Some(v))).collect();
    let nonempty_slots: Vec<Mutex<Option<Vec<StrScatterBucket>>>> = per_nonempty
        .into_iter()
        .map(|v| Mutex::new(Some(v)))
        .collect();

    let emit_row = |v0: i64, v1: i32, s_bytes: &[u8], cnt: u64| -> Vec<KeyValue> {
        let mut kvs = vec![KeyValue::Null; 3];
        let (kp0, c0, is_min0) = i0_spec;
        kvs[kp0] = if is_min0 {
            KeyValue::I32(v0 as i32)
        } else {
            i64_to_typed_kv(Some(v0), col_types[c0], 0)
        };
        let (kp1, c1, is_min1) = i1_spec;
        kvs[kp1] = if is_min1 {
            KeyValue::I32(v1)
        } else {
            i64_to_typed_kv(Some(v1 as i64), col_types[c1], 0)
        };
        kvs[plan.str_key_pos] =
            KeyValue::Utf8(unsafe { std::str::from_utf8_unchecked(s_bytes) }.to_string());
        outputs
            .iter()
            .map(|o| match o.item_ref {
                GroupOutputRef::Key(ki) => kvs[ki].clone(),
                GroupOutputRef::Agg(_) => KeyValue::I64(cnt as i64),
            })
            .collect()
    };

    let next_e = AtomicUsize::new(0);
    let next_n = AtomicUsize::new(0);
    let merge_workers = workers.min(NUM_BUCKETS);
    let bucket_rows: Vec<Vec<Vec<KeyValue>>> =
        crate::exec_v2::pool::run_parallel(merge_workers, |_| {
            let es_ref = &empty_slots;
            let ns_ref = &nonempty_slots;
            let ne_ref = &next_e;
            let nn_ref = &next_n;
            let emit_ref = &emit_row;
            {
                let mut rows_out = Vec::new();
                loop {
                    let b = ne_ref.fetch_add(1, AtomOrd::Relaxed);
                    if b >= RADIX_1024 {
                        break;
                    }
                    let evecs = es_ref[b].lock().unwrap().take().unwrap_or_default();
                    let total_e: usize = evecs.iter().map(|v| v.len()).sum();
                    if total_e > 0 {
                        let mut merged: HashMap<(i64, i32), u32, FastIntBuildHasher> =
                            HashMap::with_capacity_and_hasher(
                                (total_e / 2).max(64),
                                FastIntBuildHasher,
                            );
                        for v in evecs {
                            for item in v {
                                *merged.entry((item.k0, item.k1)).or_insert(0) += item.cnt;
                            }
                        }
                        match topk_mode {
                            BucketTopKMode::CountDescLimit(k) => {
                                let mut heap: BinaryHeap<Reverse<(u32, i64, i32)>> =
                                    BinaryHeap::with_capacity(k.min(1024) + 1);
                                for ((k0, k1), cnt) in merged {
                                    if !passes_having(having, cnt as u64) {
                                        continue;
                                    }
                                    if heap.len() < k {
                                        heap.push(Reverse((cnt, k0, k1)));
                                    } else if let Some(&Reverse((min_c, _, _))) = heap.peek() {
                                        if cnt > min_c {
                                            heap.pop();
                                            heap.push(Reverse((cnt, k0, k1)));
                                        }
                                    }
                                }
                                for Reverse((cnt, k0, k1)) in heap {
                                    rows_out.push(emit_ref(k0, k1, b"", cnt as u64));
                                }
                            }
                            _ => {
                                for ((k0, k1), cnt) in merged {
                                    if passes_having(having, cnt as u64) {
                                        rows_out.push(emit_ref(k0, k1, b"", cnt as u64));
                                    }
                                }
                            }
                        }
                    }
                }
                loop {
                    let b = nn_ref.fetch_add(1, AtomOrd::Relaxed);
                    if b >= NUM_STR_BUCKETS {
                        break;
                    }
                    let sbs = ns_ref[b].lock().unwrap().take().unwrap_or_default();
                    let total_entries: usize = sbs.iter().map(|s| s.entries.len()).sum();
                    if total_entries > 0 {
                        let total_arena: usize = sbs.iter().map(|s| s.arena.len()).sum();
                        let mut merged: ArenaBucket<u32> = ArenaBucket::with_capacity(
                            (total_entries / 2).max(64),
                            (total_arena / 2).max(1024),
                        );
                        for sb in sbs {
                            for (h, off, len, cnt) in sb.entries {
                                let key = &sb.arena[off as usize..(off + len) as usize];
                                *merged.get_or_insert_with(h, key, || 0u32) += cnt;
                            }
                        }
                        match topk_mode {
                            BucketTopKMode::CountDescLimit(k) => {
                                let mut heap: BinaryHeap<Reverse<(u32, u32, u32)>> =
                                    BinaryHeap::with_capacity(k.min(1024) + 1);
                                for (_, off, len, cnt) in &merged.table {
                                    if !passes_having(having, *cnt as u64) {
                                        continue;
                                    }
                                    if heap.len() < k {
                                        heap.push(Reverse((*cnt, *off, *len)));
                                    } else if let Some(&Reverse((min_c, _, _))) = heap.peek() {
                                        if *cnt > min_c {
                                            heap.pop();
                                            heap.push(Reverse((*cnt, *off, *len)));
                                        }
                                    }
                                }
                                for Reverse((cnt, off, len)) in heap {
                                    let kb = &merged.arena[off as usize..(off + len) as usize];
                                    let v0 = i64::from_le_bytes(kb[..8].try_into().unwrap());
                                    let v1 = i32::from_le_bytes(kb[8..12].try_into().unwrap());
                                    rows_out.push(emit_ref(v0, v1, &kb[12..], cnt as u64));
                                }
                            }
                            _ => {
                                for (_, off, len, cnt) in merged.table {
                                    if passes_having(having, cnt as u64) {
                                        let kb = &merged.arena[off as usize..(off + len) as usize];
                                        let v0 = i64::from_le_bytes(kb[..8].try_into().unwrap());
                                        let v1 = i32::from_le_bytes(kb[8..12].try_into().unwrap());
                                        rows_out.push(emit_ref(v0, v1, &kb[12..], cnt as u64));
                                    }
                                }
                            }
                        }
                    }
                }
                rows_out
            }
        });

    Ok(bucket_rows.into_iter().flatten().collect())
}

/// Fast empty-string split for `Q14, Q16, Q18`:
/// - When `str_col == ""` (85% of rows in `Q16`/`Q18`), scatters into 1024 L3-resident radix buckets!
/// - Only non-empty strings (~15% of rows) go into `ArenaBucket<u32>`.
#[allow(clippy::too_many_arguments)]
pub(super) fn run_int_plus_str_count(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    plan: &IntPlusStrPlan,
    needed_cols: &[usize],
    num_schema_cols: usize,
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    topk_mode: BucketTopKMode,
    workers: usize,
    hasher_state: &RandomState,
) -> Result<Vec<Vec<KeyValue>>, String> {
    // Only take this fast path when key columns have no nulls (true for UserID, EventTime, SearchEngineID, SearchPhrase).
    let any_nulls = desc.parts.iter().any(|p| {
        p.meta().columns[plan.str_col].has_nulls
            || plan
                .int_keys
                .iter()
                .any(|&(_, c, _)| p.meta().columns[c].has_nulls)
    });
    if any_nulls {
        return Err("FALLBACK_NULLS".into());
    }

    if plan.int_keys.len() == 1 {
        return run_i64_plus_str_count(
            desc,
            filter,
            chunks,
            plan,
            needed_cols,
            num_schema_cols,
            col_types,
            outputs,
            having,
            topk_mode,
            workers,
            hasher_state,
        );
    }

    if plan.int_keys.len() == 2 {
        let (_, c1, is_min1) = plan.int_keys[1];
        if is_min1
            || matches!(
                col_types[c1],
                ColType::Bool | ColType::I16 | ColType::I32 | ColType::Date32
            )
        {
            return run_i64_i32_plus_str_count(
                desc,
                filter,
                chunks,
                plan,
                needed_cols,
                num_schema_cols,
                col_types,
                outputs,
                having,
                topk_mode,
                workers,
                hasher_state,
            );
        }
    }

    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);
    let num_keys = plan.int_keys.len() + 1;

    struct ThreadSplit {
        empty_buckets: Vec<Vec<(u128, u32)>>,
        nonempty_buckets: Vec<StrScatterBucket>,
    }

    let thread_res: Vec<ThreadSplit> = crate::exec_v2::pool::run_parallel(thread_count, |_| {
        let parts = &desc.parts;
        let err_ref = &first_err;
        let next_ref = &next_chunk;
        let hs = hasher_state.clone();
        {
            let mut empty_buckets: Vec<Vec<(u128, u32)>> =
                (0..NUM_BUCKETS).map(|_| Vec::new()).collect();
            let mut nonempty_buckets: Vec<StrScatterBucket> = (0..NUM_STR_BUCKETS)
                .map(|_| StrScatterBucket::new())
                .collect();
            let mut cur_part: Option<usize> = None;
            let mut pool = PartCursorPool::new();
            let mut ordered_preds: Vec<&NativePred> = Vec::new();
            let mut key_buf = Vec::with_capacity(128);
            let mut dict_map: HashMap<(i64, i32), u32, FastIntBuildHasher> =
                HashMap::with_hasher(FastIntBuildHasher);
            let mut dict_part_ref: Option<
                std::sync::Arc<crate::format_v2::reader::StringDictionary>,
            > = None;

            let flush_dict_map =
                |dmap: &mut HashMap<(i64, i32), u32, FastIntBuildHasher>,
                 dref: &mut Option<std::sync::Arc<crate::format_v2::reader::StringDictionary>>,
                 kbuf: &mut Vec<u8>,
                 nbuckets: &mut [StrScatterBucket]| {
                    if let Some(d) = dref.take() {
                        for ((v0, code), cnt) in dmap.drain() {
                            kbuf.clear();
                            kbuf.extend_from_slice(&v0.to_le_bytes());
                            kbuf.extend_from_slice(d.get_bytes(code as u16));
                            let h = hs.hash_one(kbuf.as_slice());
                            nbuckets[(h >> 58) as usize].push_cnt(h, kbuf, cnt);
                        }
                    }
                };

            loop {
                if err_ref.lock().unwrap().is_some() {
                    break;
                }
                let idx = next_ref.fetch_add(1, AtomOrd::Relaxed);
                if idx >= chunks.len() {
                    break;
                }
                let (p_idx, ref granules) = chunks[idx];
                let part = &parts[p_idx];
                if cur_part != Some(p_idx) {
                    flush_dict_map(
                        &mut dict_map,
                        &mut dict_part_ref,
                        &mut key_buf,
                        &mut nonempty_buckets,
                    );
                    pool.clear();
                    cur_part = Some(p_idx);
                    ordered_preds.clear();
                    if let Some(f) = filter {
                        split_conjuncts(f, &mut ordered_preds);
                        ordered_preds.sort_by_key(|p| pred_cost(p, part));
                    }
                }
                let res = (|| -> Result<(), String> {
                    for &g in granules {
                        let g_rows = part.meta().granule_row_count(g);
                        let sel = if ordered_preds.is_empty() {
                            Selection::All
                        } else {
                            eval_conjuncts_on_granule(
                                part,
                                &mut pool.cursors,
                                g,
                                g_rows,
                                &ordered_preds,
                            )?
                        };
                        if sel.is_empty() {
                            continue;
                        }
                        let decoded =
                            pool.load_and_decode(part, needed_cols, g, g_rows, num_schema_cols)?;
                        let s_raw = decoded[plan.str_col].as_ref().unwrap();
                        let i0_spec = plan.int_keys[0];
                        let i0_raw = decoded[i0_spec.1].as_ref().unwrap();
                        let i1_spec = plan.int_keys.get(1).copied();
                        let i1_raw = i1_spec.map(|(_, c, _)| decoded[c].as_ref().unwrap());

                        let mut prev_e: Option<(u128, u32)> = None;
                        let mut step = |r: usize| {
                            let mut v0 = i0_raw.get_i64(r).unwrap_or(0);
                            if i0_spec.2 {
                                v0 = if v0 >= 0 {
                                    ((v0 as u64 / 60_000_000) % 60) as i64
                                } else {
                                    v0.div_euclid(60_000_000).rem_euclid(60)
                                };
                            }
                            let v1 = match (i1_spec, i1_raw) {
                                (Some((_, _, is_min)), Some(raw1)) => {
                                    let x = raw1.get_i64(r).unwrap_or(0);
                                    if is_min {
                                        if x >= 0 {
                                            ((x as u64 / 60_000_000) % 60) as i64
                                        } else {
                                            x.div_euclid(60_000_000).rem_euclid(60)
                                        }
                                    } else {
                                        x
                                    }
                                }
                                _ => 0,
                            };
                            let packed = ((v0 as u64 as u128) << 64) | (v1 as u64 as u128);
                            let sb = s_raw.get_str_bytes(r).unwrap_or(b"");
                            if sb.is_empty() {
                                if let Some((pk, ref mut pc)) = prev_e {
                                    if pk == packed {
                                        *pc += 1;
                                        return;
                                    }
                                    empty_buckets[hash_u128_bucket(pk)].push((pk, *pc));
                                }
                                prev_e = Some((packed, 1));
                            } else {
                                key_buf.clear();
                                key_buf.extend_from_slice(&packed.to_le_bytes());
                                key_buf.extend_from_slice(sb);
                                let h = hs.hash_one(key_buf.as_slice());
                                nonempty_buckets[(h >> 58) as usize].push(h, &key_buf);
                            }
                        };
                        match &sel {
                            Selection::All => (0..g_rows).for_each(&mut step),
                            Selection::Rows(rs) => rs.iter().for_each(|&r| step(r as usize)),
                            Selection::None => {}
                        }
                        if let Some((pk, pc)) = prev_e {
                            empty_buckets[hash_u128_bucket(pk)].push((pk, pc));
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
            ThreadSplit {
                empty_buckets,
                nonempty_buckets,
            }
        }
    });

    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }

    let mut per_empty: Vec<Vec<Vec<(u128, u32)>>> = (0..NUM_BUCKETS)
        .map(|_| Vec::with_capacity(thread_res.len()))
        .collect();
    let mut per_nonempty: Vec<Vec<StrScatterBucket>> = (0..NUM_STR_BUCKETS)
        .map(|_| Vec::with_capacity(thread_res.len()))
        .collect();
    for tr in thread_res {
        for (b, v) in tr.empty_buckets.into_iter().enumerate() {
            if !v.is_empty() {
                per_empty[b].push(v);
            }
        }
        for (b, sb) in tr.nonempty_buckets.into_iter().enumerate() {
            if !sb.entries.is_empty() {
                per_nonempty[b].push(sb);
            }
        }
    }

    let empty_slots: Vec<Mutex<Option<Vec<Vec<(u128, u32)>>>>> =
        per_empty.into_iter().map(|v| Mutex::new(Some(v))).collect();
    let nonempty_slots: Vec<Mutex<Option<Vec<StrScatterBucket>>>> = per_nonempty
        .into_iter()
        .map(|v| Mutex::new(Some(v)))
        .collect();

    let emit_row = |packed: u128, s_bytes: &[u8], cnt: u64| -> Vec<KeyValue> {
        let mut kvs = vec![KeyValue::Null; num_keys];
        let v0 = (packed >> 64) as u64 as i64;
        let v1 = packed as u64 as i64;
        let (kp0, c0, is_min0) = plan.int_keys[0];
        kvs[kp0] = if is_min0 {
            KeyValue::I32(v0 as i32)
        } else {
            i64_to_typed_kv(Some(v0), col_types[c0], 0)
        };
        if let Some(&(kp1, c1, is_min1)) = plan.int_keys.get(1) {
            kvs[kp1] = if is_min1 {
                KeyValue::I32(v1 as i32)
            } else {
                i64_to_typed_kv(Some(v1), col_types[c1], 0)
            };
        }
        kvs[plan.str_key_pos] =
            KeyValue::Utf8(unsafe { std::str::from_utf8_unchecked(s_bytes) }.to_string());
        outputs
            .iter()
            .map(|o| match o.item_ref {
                GroupOutputRef::Key(ki) => kvs[ki].clone(),
                GroupOutputRef::Agg(_) => KeyValue::I64(cnt as i64),
            })
            .collect()
    };

    let next_e = AtomicUsize::new(0);
    let next_n = AtomicUsize::new(0);
    let merge_workers = workers.min(NUM_BUCKETS);
    let bucket_rows: Vec<Vec<Vec<KeyValue>>> =
        crate::exec_v2::pool::run_parallel(merge_workers, |_| {
            let es_ref = &empty_slots;
            let ns_ref = &nonempty_slots;
            let ne_ref = &next_e;
            let nn_ref = &next_n;
            let emit_ref = &emit_row;
            {
                let mut rows_out = Vec::new();
                loop {
                    let b = ne_ref.fetch_add(1, AtomOrd::Relaxed);
                    if b >= NUM_BUCKETS {
                        break;
                    }
                    // 1. Aggregate empty-string integer bucket `b` in ONE pre-sized L3-resident map.
                    let evecs = es_ref[b].lock().unwrap().take().unwrap_or_default();
                    let total_e: usize = evecs.iter().map(|v| v.len()).sum();
                    if total_e > 0 {
                        let mut merged: HashMap<u128, u32, FastIntBuildHasher> =
                            HashMap::with_capacity_and_hasher(
                                (total_e / 2).max(64),
                                FastIntBuildHasher,
                            );
                        for v in evecs {
                            for (packed, c) in v {
                                *merged.entry(packed).or_insert(0) += c;
                            }
                        }
                        match topk_mode {
                            BucketTopKMode::CountDescLimit(k) => {
                                let mut heap: BinaryHeap<Reverse<(u32, u128)>> =
                                    BinaryHeap::with_capacity(k.min(1024) + 1);
                                for (packed, cnt) in merged {
                                    if !passes_having(having, cnt as u64) {
                                        continue;
                                    }
                                    if heap.len() < k {
                                        heap.push(Reverse((cnt, packed)));
                                    } else if let Some(&Reverse((min_c, _))) = heap.peek() {
                                        if cnt > min_c {
                                            heap.pop();
                                            heap.push(Reverse((cnt, packed)));
                                        }
                                    }
                                }
                                for Reverse((cnt, packed)) in heap {
                                    rows_out.push(emit_ref(packed, b"", cnt as u64));
                                }
                            }
                            _ => {
                                for (packed, cnt) in merged {
                                    if passes_having(having, cnt as u64) {
                                        rows_out.push(emit_ref(packed, b"", cnt as u64));
                                    }
                                }
                            }
                        }
                    }
                }

                loop {
                    let b = nn_ref.fetch_add(1, AtomOrd::Relaxed);
                    if b >= NUM_STR_BUCKETS {
                        break;
                    }
                    // 2. Merge non-empty-string arena bucket `b`.
                    let sbs = ns_ref[b].lock().unwrap().take().unwrap_or_default();
                    let total_entries: usize = sbs.iter().map(|s| s.entries.len()).sum();
                    if total_entries > 0 {
                        let total_arena: usize = sbs.iter().map(|s| s.arena.len()).sum();
                        let mut merged: ArenaBucket<u32> = ArenaBucket::with_capacity(
                            (total_entries / 2).max(64),
                            (total_arena / 2).max(1024),
                        );
                        for sb in sbs {
                            for (h, off, len, cnt) in sb.entries {
                                let key = &sb.arena[off as usize..(off + len) as usize];
                                *merged.get_or_insert_with(h, key, || 0u32) += cnt;
                            }
                        }
                        match topk_mode {
                            BucketTopKMode::CountDescLimit(k) => {
                                let mut heap: BinaryHeap<Reverse<(u32, u32, u32)>> =
                                    BinaryHeap::with_capacity(k.min(1024) + 1);
                                for (_, off, len, cnt) in merged.table {
                                    if !passes_having(having, cnt as u64) {
                                        continue;
                                    }
                                    if heap.len() < k {
                                        heap.push(Reverse((cnt, off, len)));
                                    } else if let Some(&Reverse((min_c, _, _))) = heap.peek() {
                                        if cnt > min_c {
                                            heap.pop();
                                            heap.push(Reverse((cnt, off, len)));
                                        }
                                    }
                                }
                                for Reverse((cnt, off, len)) in heap {
                                    let key = &merged.arena[off as usize..(off + len) as usize];
                                    let packed = u128::from_le_bytes(key[..16].try_into().unwrap());
                                    rows_out.push(emit_ref(packed, &key[16..], cnt as u64));
                                }
                            }
                            _ => {
                                for (_, off, len, cnt) in merged.table {
                                    if passes_having(having, cnt as u64) {
                                        let key = &merged.arena[off as usize..(off + len) as usize];
                                        let packed =
                                            u128::from_le_bytes(key[..16].try_into().unwrap());
                                        rows_out.push(emit_ref(packed, &key[16..], cnt as u64));
                                    }
                                }
                            }
                        }
                    }
                }
                rows_out
            }
        });

    Ok(bucket_rows.into_iter().flatten().collect())
}

/// Fast Path for `Q28`-style single-column `REGEXP_REPLACE(col, ...)` + `AVG(octet_length(col))`
/// + `COUNT(*)` + optional `MIN(col)` using an inline struct (ZERO `Vec<AggSlot>`, ZERO `key_buf`!).
pub(super) struct RegexpHostAggPlan {
    pub(super) col: usize,
    pub(super) compiled: CompiledRegexpReplace,
    pub(super) has_min: bool,
    pub(super) char_len: bool,
}

pub(super) fn detect_regexp_host_agg(
    group_keys: &[GroupKeyExpr],
    aggs: &[AggItem],
) -> Option<RegexpHostAggPlan> {
    if group_keys.len() != 1 {
        return None;
    }
    let GroupKeyExpr::RegexpReplace {
        col,
        pattern,
        replacement,
    } = &group_keys[0]
    else {
        return None;
    };
    let mut has_min = false;
    let mut has_octet = false;
    let mut has_char = false;
    for a in aggs {
        match a.kind {
            AggKind::CountStar => {}
            AggKind::AvgOctetLength(c) if c == *col => has_octet = true,
            AggKind::AvgCharLength(c) if c == *col => has_char = true,
            AggKind::MinCol(c) if c == *col => has_min = true,
            _ => return None,
        }
    }
    if has_octet && has_char {
        return None;
    }
    let compiled = CompiledRegexpReplace::compile(pattern, replacement).ok()?;
    Some(RegexpHostAggPlan {
        col: *col,
        compiled,
        has_min,
        char_len: has_char,
    })
}

struct InlineHostAcc {
    count: u64,
    sum_len: u64,
    min_off: u32,
    min_len: u32, // u32::MAX means None
}

struct HostBucket {
    ab: ArenaBucket<InlineHostAcc>,
    min_arena: Vec<u8>,
}

impl HostBucket {
    fn new() -> Self {
        Self {
            ab: ArenaBucket::new(),
            min_arena: Vec::new(),
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn run_regexp_host_agg(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    plan: &RegexpHostAggPlan,
    aggs: &[AggItem],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    workers: usize,
    hasher_state: &RandomState,
) -> Result<Vec<Vec<KeyValue>>, String> {
    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);
    let col = plan.col;

    // Fast fuse when filter is simply `col <> ''` (Q28: `WHERE Referer <> ''`), avoiding
    // double pass + `Selection::Rows` allocation on every granule!
    let fused_nonempty_filter = matches!(
        filter,
        Some(NativePred::Cmp {
            col: fc,
            op: crate::exec_v2::plan::CmpOp::Neq,
            val: KeyValue::Utf8(s),
        }) if *fc == col && s.is_empty()
    );

    if !fused_nonempty_filter && desc.parts.iter().any(|p| p.meta().columns[col].has_nulls) {
        return Err("FALLBACK_NULLS".into());
    }

    let thread_buckets: Vec<Vec<HostBucket>> =
        crate::exec_v2::pool::run_parallel(thread_count, |_| {
            let parts = &desc.parts;
            let err_ref = &first_err;
            let next_ref = &next_chunk;
            let hs = hasher_state.clone();
            {
                let mut buckets: Vec<HostBucket> =
                    (0..NUM_BUCKETS).map(|_| HostBucket::new()).collect();
                let mut cur_part: Option<usize> = None;
                let mut pool = PartCursorPool::new();
                let mut ordered_preds: Vec<&NativePred> = Vec::new();
                let mut rx_scratch = Vec::new();

                loop {
                    if err_ref.lock().unwrap().is_some() {
                        break;
                    }
                    let idx = next_ref.fetch_add(1, AtomOrd::Relaxed);
                    if idx >= chunks.len() {
                        break;
                    }
                    let (p_idx, ref granules) = chunks[idx];
                    let part = &parts[p_idx];
                    if cur_part != Some(p_idx) {
                        pool.clear();
                        cur_part = Some(p_idx);
                        ordered_preds.clear();
                        if !fused_nonempty_filter {
                            if let Some(f) = filter {
                                split_conjuncts(f, &mut ordered_preds);
                                ordered_preds.sort_by_key(|p| pred_cost(p, part));
                            }
                        }
                    }
                    let res = (|| -> Result<(), String> {
                        for &g in granules {
                            let g_rows = part.meta().granule_row_count(g);
                            let sel = if ordered_preds.is_empty() {
                                Selection::All
                            } else {
                                eval_conjuncts_on_granule(
                                    part,
                                    &mut pool.cursors,
                                    g,
                                    g_rows,
                                    &ordered_preds,
                                )?
                            };
                            if sel.is_empty() {
                                continue;
                            }
                            let raw = crate::exec_v2::filter::decode_col(
                                part,
                                &mut pool.cursors,
                                col,
                                g,
                                g_rows,
                            )?;
                            // Check ASCII once per granule (avoid 8,192 per-row is_ascii scans!).
                            let granule_all_ascii = !plan.char_len
                                || match &raw {
                                    crate::format_v2::raw::RawGranule::Utf8Plain {
                                        data, ..
                                    } => data.is_ascii(),
                                    _ => false,
                                };
                            let mut step = |r: usize| {
                                let Some(slice) = raw.get_str_bytes(r) else {
                                    return;
                                };
                                if fused_nonempty_filter && slice.is_empty() {
                                    return;
                                }
                                let host = plan.compiled.apply(slice, &mut rx_scratch);
                                let h = hs.hash_one(host);
                                let hb = &mut buckets[(h >> 56) as usize];
                                let acc = hb.ab.get_or_insert_with(h, host, || InlineHostAcc {
                                    count: 0,
                                    sum_len: 0,
                                    min_off: 0,
                                    min_len: u32::MAX,
                                });
                                acc.count += 1;
                                acc.sum_len += if granule_all_ascii {
                                    slice.len() as u64
                                } else {
                                    crate::exec_v2::utf8_char_len(slice) as u64
                                };
                                if plan.has_min {
                                    let replace = if acc.min_len == u32::MAX {
                                        true
                                    } else {
                                        let cur = &hb.min_arena[acc.min_off as usize
                                            ..(acc.min_off + acc.min_len) as usize];
                                        slice < cur
                                    };
                                    if replace {
                                        acc.min_off = hb.min_arena.len() as u32;
                                        acc.min_len = slice.len() as u32;
                                        hb.min_arena.extend_from_slice(slice);
                                    }
                                }
                            };
                            match &sel {
                                Selection::All => (0..g_rows).for_each(&mut step),
                                Selection::Rows(rs) => rs.iter().for_each(|&r| step(r as usize)),
                                Selection::None => {}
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
                buckets
            }
        });

    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }

    let mut per_bucket: Vec<Vec<HostBucket>> = (0..NUM_BUCKETS)
        .map(|_| Vec::with_capacity(thread_buckets.len()))
        .collect();
    for tb in thread_buckets {
        for (b, hb) in tb.into_iter().enumerate() {
            if !hb.ab.table.is_empty() {
                per_bucket[b].push(hb);
            }
        }
    }
    let bucket_slots: Vec<Mutex<Option<Vec<HostBucket>>>> = per_bucket
        .into_iter()
        .map(|v| Mutex::new(Some(v)))
        .collect();
    let next_b = AtomicUsize::new(0);
    let merge_workers = workers.min(NUM_BUCKETS);

    let bucket_rows: Vec<Vec<Vec<KeyValue>>> =
        crate::exec_v2::pool::run_parallel(merge_workers, |_| {
            let slots_ref = &bucket_slots;
            let nb_ref = &next_b;
            {
                let mut rows_out = Vec::new();
                loop {
                    let b = nb_ref.fetch_add(1, AtomOrd::Relaxed);
                    if b >= NUM_BUCKETS {
                        break;
                    }
                    let mut hbs = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                    let Some(mut merged) = take_largest(&mut hbs, |a| a.ab.table.len()) else {
                        continue;
                    };
                    for hb in hbs {
                        for (h, off, len, acc) in hb.ab.table {
                            let key = &hb.ab.arena[off as usize..(off + len) as usize];
                            let dst = merged.ab.get_or_insert_with(h, key, || InlineHostAcc {
                                count: 0,
                                sum_len: 0,
                                min_off: 0,
                                min_len: u32::MAX,
                            });
                            dst.count += acc.count;
                            dst.sum_len += acc.sum_len;
                            if acc.min_len != u32::MAX {
                                let m = &hb.min_arena
                                    [acc.min_off as usize..(acc.min_off + acc.min_len) as usize];
                                let replace = if dst.min_len == u32::MAX {
                                    true
                                } else {
                                    let cur = &merged.min_arena[dst.min_off as usize
                                        ..(dst.min_off + dst.min_len) as usize];
                                    m < cur
                                };
                                if replace {
                                    dst.min_off = merged.min_arena.len() as u32;
                                    dst.min_len = m.len() as u32;
                                    merged.min_arena.extend_from_slice(m);
                                }
                            }
                        }
                    }
                    for (_, off, len, acc) in merged.ab.table {
                        if !passes_having(having, acc.count) {
                            continue;
                        }
                        let host = unsafe {
                            std::str::from_utf8_unchecked(
                                &merged.ab.arena[off as usize..(off + len) as usize],
                            )
                        }
                        .to_string();
                        rows_out.push(
                            outputs
                                .iter()
                                .map(|o| match o.item_ref {
                                    GroupOutputRef::Key(_) => KeyValue::Utf8(host.clone()),
                                    GroupOutputRef::Agg(ai) => match aggs[ai].kind {
                                        AggKind::CountStar => KeyValue::I64(acc.count as i64),
                                        AggKind::AvgOctetLength(_) | AggKind::AvgCharLength(_) => {
                                            KeyValue::F64(acc.sum_len as f64 / acc.count as f64)
                                        }
                                        AggKind::MinCol(_) => {
                                            if acc.min_len == u32::MAX {
                                                KeyValue::Null
                                            } else {
                                                let m = &merged.min_arena[acc.min_off as usize
                                                    ..(acc.min_off + acc.min_len) as usize];
                                                KeyValue::Utf8(
                                                    unsafe { std::str::from_utf8_unchecked(m) }
                                                        .to_string(),
                                                )
                                            }
                                        }
                                        _ => KeyValue::Null,
                                    },
                                })
                                .collect(),
                        );
                    }
                }
                rows_out
            }
        });

    Ok(bucket_rows.into_iter().flatten().collect())
}

/// Fast 1-pass AES-NI `ahash` + O(1) length/head/tail fingerprint for `Q33/Q34` (single read pass!).
#[inline]
fn fast_hash128(b: &[u8], hs: &RandomState) -> (u64, u64) {
    let h1 = hs.hash_one(b);
    let len = b.len();
    let head = if len >= 8 {
        u64::from_le_bytes(b[..8].try_into().unwrap())
    } else {
        let mut x = 0u64;
        for (i, &byte) in b.iter().enumerate() {
            x |= (byte as u64) << (i * 8);
        }
        x
    };
    let tail = if len >= 8 {
        u64::from_le_bytes(b[len - 8..].try_into().unwrap())
    } else {
        head
    };
    let mut h2 = ((len as u64).wrapping_mul(0x9E3779B97F4A7C15))
        ^ head.wrapping_mul(0xBF58476D1CE4E5B9)
        ^ tail.rotate_left(17).wrapping_mul(0x94D049BB133111EB);
    h2 ^= h2 >> 30;
    h2 = h2.wrapping_mul(0xBF58476D1CE4E5B9);
    (h1, h2)
}

#[derive(Clone, Copy)]
#[repr(C)]
struct RadixStrItem {
    h1: u64,
    h2: u64,
    row_ref: u64, // (part_idx << 48) | (granule_idx << 16) | row_idx
}

/// Zero-rehash hasher for pre-hashed `(u64, u64)` keys where the first `u64` is already
/// a high-entropy 64-bit aHash.
#[derive(Default, Clone, Copy)]
struct PreHashedBuildHasher;

#[derive(Default)]
struct PreHashedHasher(u64);

impl std::hash::BuildHasher for PreHashedBuildHasher {
    type Hasher = PreHashedHasher;
    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        PreHashedHasher(0)
    }
}

impl std::hash::Hasher for PreHashedHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }
    #[inline]
    fn write(&mut self, _bytes: &[u8]) {}
    #[inline]
    fn write_u64(&mut self, i: u64) {
        if self.0 == 0 {
            self.0 = i;
        }
    }
}

/// Ultra-fast two-pass radix 128-bit fingerprint + late string materialization for
/// `SELECT <utf8_col>, COUNT(*) GROUP BY <utf8_col> ORDER BY COUNT(*) DESC LIMIT K`
/// (`Q12, Q33, Q34, Q36, Q37, Q38`).
/// - Skips `""` into a scalar counter (0 scatter/probes on 85% empty `SearchPhrase`!).
/// - Pass 1: 16 threads scatter 24-byte `(h1, h2, row_ref)` into 256 flat Vecs (0 string copies!).
/// - Pass 2: 16 threads aggregate each bucket in a single L3-resident `HashMap` with zero re-hashing.
/// - Pass 3: Materializes ONLY the `<= k` winning strings directly from `PartReader`!
#[allow(clippy::too_many_arguments)]
pub(super) fn run_utf8_count_topk_radix(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    str_col: usize,
    group_keys: &[GroupKeyExpr],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    k: usize,
    workers: usize,
) -> Result<Vec<Vec<KeyValue>>, String> {
    if k == 0 {
        return Ok(Vec::new());
    }
    let hs1 = RandomState::with_seeds(0x517cc1b727220a95, 0x1, 0x2, 0x3);
    let hs2 = RandomState::with_seeds(0x9e3779b97f4a7c15, 0xdeadbeef, 0xcafebabe, 0x12345678);

    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);

    // Pass 1: parallel scatter into 256 flat Vecs (zero hash probes, zero string copies).
    let thread_scatters: Vec<(Vec<Vec<RadixStrItem>>, u64, u64)> =
        crate::exec_v2::pool::run_parallel(thread_count, |_| {
            let parts = &desc.parts;
            let err_ref = &first_err;
            let next_ref = &next_chunk;
            let hs1_c = hs1.clone();
            let hs2_c = hs2.clone();
            {
                let mut buckets: Vec<Vec<RadixStrItem>> =
                    (0..NUM_BUCKETS).map(|_| Vec::new()).collect();
                let mut empty_cnt = 0u64;
                let mut null_cnt = 0u64;
                let mut cur_part: Option<usize> = None;
                let mut pool = PartCursorPool::new();
                let mut ordered_preds: Vec<&NativePred> = Vec::new();

                loop {
                    if err_ref.lock().unwrap().is_some() {
                        break;
                    }
                    let idx = next_ref.fetch_add(1, AtomOrd::Relaxed);
                    if idx >= chunks.len() {
                        break;
                    }
                    let (p_idx, ref granules) = chunks[idx];
                    let part = &parts[p_idx];
                    if cur_part != Some(p_idx) {
                        pool.clear();
                        cur_part = Some(p_idx);
                        ordered_preds.clear();
                        if let Some(f) = filter {
                            split_conjuncts(f, &mut ordered_preds);
                            ordered_preds.sort_by_key(|p| pred_cost(p, part));
                        }
                    }
                    let p_bits = (p_idx as u64) << 48;
                    let res = (|| -> Result<(), String> {
                        for &g in granules {
                            let g_rows = part.meta().granule_row_count(g);
                            let sel = if ordered_preds.is_empty() {
                                Selection::All
                            } else {
                                eval_conjuncts_on_granule(
                                    part,
                                    &mut pool.cursors,
                                    g,
                                    g_rows,
                                    &ordered_preds,
                                )?
                            };
                            if sel.is_empty() {
                                continue;
                            }
                            let raw = crate::exec_v2::filter::decode_col(
                                part,
                                &mut pool.cursors,
                                str_col,
                                g,
                                g_rows,
                            )?;
                            let pg_bits = p_bits | ((g as u64) << 16);
                            let mut step = |r: usize| {
                                let Some(b) = raw.get_str_bytes(r) else {
                                    null_cnt += 1;
                                    return;
                                };
                                if b.is_empty() {
                                    empty_cnt += 1;
                                    return;
                                }
                                let (h1, h2) = fast_hash128(b, &hs1_c);
                                buckets[(h1 >> 56) as usize].push(RadixStrItem {
                                    h1,
                                    h2,
                                    row_ref: pg_bits | (r as u64),
                                });
                            };
                            match &sel {
                                Selection::All => (0..g_rows).for_each(&mut step),
                                Selection::Rows(rs) => rs.iter().for_each(|&r| step(r as usize)),
                                Selection::None => {}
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
                (buckets, empty_cnt, null_cnt)
            }
        });

    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }

    let total_empty: u64 = thread_scatters.iter().map(|(_, ec, _)| *ec).sum();
    let total_null: u64 = thread_scatters.iter().map(|(_, _, nc)| *nc).sum();

    let mut per_bucket: Vec<Vec<Vec<RadixStrItem>>> = (0..NUM_BUCKETS)
        .map(|_| Vec::with_capacity(thread_scatters.len()))
        .collect();
    for (tb, _, _) in thread_scatters {
        for (b, v) in tb.into_iter().enumerate() {
            if !v.is_empty() {
                per_bucket[b].push(v);
            }
        }
    }

    let bucket_slots: Vec<Mutex<Option<Vec<Vec<RadixStrItem>>>>> = per_bucket
        .into_iter()
        .map(|v| Mutex::new(Some(v)))
        .collect();
    let next_b = AtomicUsize::new(0);
    let merge_workers = workers.min(NUM_BUCKETS);

    // Pass 2: each thread processes buckets in parallel with a single L3-resident HashMap.
    let bucket_winners: Vec<Vec<(u64, u64)>> =
        crate::exec_v2::pool::run_parallel(merge_workers, |_| {
            let slots_ref = &bucket_slots;
            let nb_ref = &next_b;
            {
                let mut local_top: BinaryHeap<Reverse<(u64, u64)>> =
                    BinaryHeap::with_capacity(k.min(1024) + 1);
                loop {
                    let b = nb_ref.fetch_add(1, AtomOrd::Relaxed);
                    if b >= NUM_BUCKETS {
                        break;
                    }
                    let vecs = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                    let total_items: usize = vecs.iter().map(|v| v.len()).sum();
                    if total_items == 0 {
                        continue;
                    }
                    let mut map: HashMap<(u64, u64), (u32, u64), PreHashedBuildHasher> =
                        HashMap::with_capacity_and_hasher(
                            (total_items / 2).max(64),
                            PreHashedBuildHasher,
                        );
                    for v in vecs {
                        for it in v {
                            map.entry((it.h1, it.h2))
                                .and_modify(|e| e.0 = e.0.saturating_add(1))
                                .or_insert((1, it.row_ref));
                        }
                    }
                    for (_, (cnt, row_ref)) in map {
                        let cnt64 = cnt as u64;
                        if !passes_having(having, cnt64) {
                            continue;
                        }
                        if local_top.len() < k {
                            local_top.push(Reverse((cnt64, row_ref)));
                        } else if let Some(&Reverse((min_cnt, _))) = local_top.peek() {
                            if cnt64 > min_cnt {
                                local_top.pop();
                                local_top.push(Reverse((cnt64, row_ref)));
                            }
                        }
                    }
                }
                local_top.into_iter().map(|Reverse(x)| x).collect()
            }
        });

    // Global top-K merge (keep a small margin k + 4 for deterministic tie-breaking).
    let keep = k.saturating_add(4);
    let mut global_top: BinaryHeap<Reverse<(u64, u64)>> =
        BinaryHeap::with_capacity(keep.min(1024) + 1);
    for bw in bucket_winners {
        for (cnt, row_ref) in bw {
            if global_top.len() < keep {
                global_top.push(Reverse((cnt, row_ref)));
            } else if let Some(&Reverse((min_cnt, _))) = global_top.peek() {
                if cnt > min_cnt {
                    global_top.pop();
                    global_top.push(Reverse((cnt, row_ref)));
                }
            }
        }
    }

    // Pass 3: materialize ONLY the winning strings from PartReader!
    let mut winners: Vec<(u64, u64)> = global_top.into_iter().map(|Reverse(x)| x).collect();
    winners.sort_unstable_by_key(|&(_, rref)| rref);

    let mut rows_out: Vec<Vec<KeyValue>> = Vec::with_capacity(winners.len() + 2);
    let mut cur_part: Option<usize> = None;
    let mut pool = PartCursorPool::new();
    for (cnt, rref) in winners {
        let p_idx = (rref >> 48) as usize;
        let g = ((rref >> 16) & 0xFFFF_FFFF) as usize;
        let r = (rref & 0xFFFF) as usize;
        if cur_part != Some(p_idx) {
            pool.clear();
            cur_part = Some(p_idx);
        }
        let part = &desc.parts[p_idx];
        let g_rows = part.meta().granule_row_count(g);
        let raw = crate::exec_v2::filter::decode_col(part, &mut pool.cursors, str_col, g, g_rows)?;
        let kv = match raw.get_str_bytes(r) {
            Some(b) => KeyValue::Utf8(unsafe { std::str::from_utf8_unchecked(b) }.to_string()),
            None => KeyValue::Null,
        };
        rows_out.push(
            outputs
                .iter()
                .map(|o| match o.item_ref {
                    GroupOutputRef::Key(ki) => match &group_keys[ki] {
                        GroupKeyExpr::ConstI64(c) => KeyValue::I64(*c),
                        _ => kv.clone(),
                    },
                    GroupOutputRef::Agg(_) => KeyValue::I64(cnt as i64),
                })
                .collect(),
        );
    }

    if total_empty > 0 && passes_having(having, total_empty) {
        rows_out.push(
            outputs
                .iter()
                .map(|o| match o.item_ref {
                    GroupOutputRef::Key(ki) => match &group_keys[ki] {
                        GroupKeyExpr::ConstI64(c) => KeyValue::I64(*c),
                        _ => KeyValue::Utf8(String::new()),
                    },
                    GroupOutputRef::Agg(_) => KeyValue::I64(total_empty as i64),
                })
                .collect(),
        );
    }
    if total_null > 0 && passes_having(having, total_null) {
        rows_out.push(
            outputs
                .iter()
                .map(|o| match o.item_ref {
                    GroupOutputRef::Key(ki) => match &group_keys[ki] {
                        GroupKeyExpr::ConstI64(c) => KeyValue::I64(*c),
                        _ => KeyValue::Null,
                    },
                    GroupOutputRef::Agg(_) => KeyValue::I64(total_null as i64),
                })
                .collect(),
        );
    }

    Ok(rows_out)
}

/// Plan for `GROUP BY single_i32_col` with `COUNT(DISTINCT single_int_col)` + optional
/// `COUNT(*)`, `SUM`, `AVG` on integer columns (`Q08, Q09`).
pub(super) struct I32DistinctNumPlan {
    pub(super) key_col: usize,
    pub(super) dist_col: usize,
    pub(super) num_slots: Vec<(usize, bool)>, // (col, is_avg)
    /// Per agg index: `0` = CountStar, `1` = CountDistinct, `2` = slot0, `3` = slot1
    pub(super) agg_kind_map: Vec<u8>,
}

pub(super) fn detect_i32_distinct_num(
    group_keys: &[GroupKeyExpr],
    aggs: &[AggItem],
    col_types: &[ColType],
) -> Option<I32DistinctNumPlan> {
    if group_keys.len() != 1 {
        return None;
    }
    let GroupKeyExpr::Col(key_col) = group_keys[0] else {
        return None;
    };
    if !matches!(
        col_types[key_col],
        ColType::I16 | ColType::I32 | ColType::Date32
    ) {
        return None;
    }
    let mut dist_col: Option<usize> = None;
    let mut num_slots: Vec<(usize, bool)> = Vec::new();
    let mut agg_kind_map: Vec<u8> = Vec::with_capacity(aggs.len());
    for a in aggs {
        match a.kind {
            AggKind::CountStar => agg_kind_map.push(0),
            AggKind::CountDistinct(dc)
                if matches!(
                    col_types[dc],
                    ColType::Bool
                        | ColType::I16
                        | ColType::I32
                        | ColType::I64
                        | ColType::Date32
                        | ColType::TsMicro
                ) =>
            {
                if let Some(prev) = dist_col {
                    if prev != dc {
                        return None;
                    }
                } else {
                    dist_col = Some(dc);
                }
                agg_kind_map.push(1);
            }
            AggKind::SumCol { col, add_const: 0 }
                if matches!(col_types[col], ColType::I16 | ColType::I32) =>
            {
                if num_slots.len() >= 2 {
                    return None;
                }
                let code = 2 + num_slots.len() as u8;
                num_slots.push((col, false));
                agg_kind_map.push(code);
            }
            AggKind::AvgCol { col, add_const: 0 }
                if matches!(col_types[col], ColType::I16 | ColType::I32) =>
            {
                if num_slots.len() >= 2 {
                    return None;
                }
                let code = 2 + num_slots.len() as u8;
                num_slots.push((col, true));
                agg_kind_map.push(code);
            }
            _ => return None,
        }
    }
    let dist_col = dist_col?;
    Some(I32DistinctNumPlan {
        key_col,
        dist_col,
        num_slots,
        agg_kind_map,
    })
}

#[inline]
fn hash_i32_bucket(k: i32) -> usize {
    (((k as u32 as u64).wrapping_mul(0x9E3779B97F4A7C15)) >> 56) as usize
}

/// Two-pass radix-partitioned `(i32, i64)` sort-dedup + inline numeric aggs for `Q08, Q09`.
/// Eliminates 16 threads × 10K `AHashSet<i64>` heap allocations completely!
#[allow(clippy::too_many_arguments)]
pub(super) fn run_i32_distinct_num(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    plan: &I32DistinctNumPlan,
    needed_cols: &[usize],
    num_schema_cols: usize,
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    workers: usize,
) -> Result<Vec<Vec<KeyValue>>, String> {
    let any_key_nulls = desc
        .parts
        .iter()
        .any(|p| p.meta().columns[plan.key_col].has_nulls);
    if any_key_nulls {
        return Err("FALLBACK_NULLS".into());
    }

    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);
    let key_col = plan.key_col;
    let dist_col = plan.dist_col;
    let slot0_col = plan.num_slots.first().map(|&(c, _)| c);
    let slot1_col = plan.num_slots.get(1).map(|&(c, _)| c);
    let need_nums = plan.agg_kind_map.iter().any(|&k| k != 1) || having.is_some();

    let thread_res: Vec<(
        Vec<Vec<(i32, i64)>>,
        HashMap<i32, InlineNumAcc, RandomState>,
    )> = crate::exec_v2::pool::run_parallel(thread_count, |_| {
        let parts = &desc.parts;
        let err_ref = &first_err;
        let next_ref = &next_chunk;
        {
            let mut buckets: Vec<Vec<(i32, i64)>> = (0..NUM_BUCKETS).map(|_| Vec::new()).collect();
            let mut nums: HashMap<i32, InlineNumAcc, RandomState> =
                HashMap::with_hasher(RandomState::with_seeds(1, 2, 3, 4));
            let mut cur_part: Option<usize> = None;
            let mut pool = PartCursorPool::new();
            let mut ordered_preds: Vec<&NativePred> = Vec::new();

            loop {
                if err_ref.lock().unwrap().is_some() {
                    break;
                }
                let idx = next_ref.fetch_add(1, AtomOrd::Relaxed);
                if idx >= chunks.len() {
                    break;
                }
                let (p_idx, ref granules) = chunks[idx];
                let part = &parts[p_idx];
                if cur_part != Some(p_idx) {
                    pool.clear();
                    cur_part = Some(p_idx);
                    ordered_preds.clear();
                    if let Some(f) = filter {
                        split_conjuncts(f, &mut ordered_preds);
                        ordered_preds.sort_by_key(|p| pred_cost(p, part));
                    }
                }
                let res = (|| -> Result<(), String> {
                    for &g in granules {
                        let g_rows = part.meta().granule_row_count(g);
                        let sel = if ordered_preds.is_empty() {
                            Selection::All
                        } else {
                            eval_conjuncts_on_granule(
                                part,
                                &mut pool.cursors,
                                g,
                                g_rows,
                                &ordered_preds,
                            )?
                        };
                        if sel.is_empty() {
                            continue;
                        }
                        let decoded =
                            pool.load_and_decode(part, needed_cols, g, g_rows, num_schema_cols)?;
                        let kr = decoded[key_col].as_ref().unwrap();
                        let dr = decoded[dist_col].as_ref().unwrap();
                        let a0 = slot0_col.map(|c| decoded[c].as_ref().unwrap());
                        let a1 = slot1_col.map(|c| decoded[c].as_ref().unwrap());

                        let mut prev_pair: Option<(i32, i64)> = None;
                        let mut step = |r: usize| {
                            let k = kr.get_i64(r).unwrap_or(0) as i32;
                            if let Some(dv) = dr.get_i64(r) {
                                if prev_pair != Some((k, dv)) {
                                    prev_pair = Some((k, dv));
                                    buckets[hash_k0_k1_bucket(dv, k)].push((k, dv));
                                }
                            } else if !need_nums {
                                nums.entry(k).or_insert_with(InlineNumAcc::default);
                            }
                            if need_nums {
                                let acc = nums.entry(k).or_insert_with(InlineNumAcc::default);
                                acc.count += 1;
                                if let Some(raw0) = a0 {
                                    if let Some(x) = raw0.get_i64(r) {
                                        acc.s0 += x;
                                        acc.c0 += 1;
                                    }
                                }
                                if let Some(raw1) = a1 {
                                    if let Some(x) = raw1.get_i64(r) {
                                        acc.s1 += x;
                                        acc.c1 += 1;
                                    }
                                }
                            }
                        };
                        match &sel {
                            Selection::All => (0..g_rows).for_each(&mut step),
                            Selection::Rows(rs) => rs.iter().for_each(|&r| step(r as usize)),
                            Selection::None => {}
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
            (buckets, nums)
        }
    });

    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }

    let mut per_bucket: Vec<Vec<Vec<(i32, i64)>>> = (0..NUM_BUCKETS)
        .map(|_| Vec::with_capacity(thread_res.len()))
        .collect();
    let mut merged_nums: HashMap<i32, InlineNumAcc, RandomState> =
        HashMap::with_hasher(RandomState::with_seeds(1, 2, 3, 4));
    for (tb, tnums) in thread_res {
        for (b, v) in tb.into_iter().enumerate() {
            if !v.is_empty() {
                per_bucket[b].push(v);
            }
        }
        for (k, acc) in tnums {
            let dst = merged_nums.entry(k).or_insert_with(InlineNumAcc::default);
            dst.count += acc.count;
            dst.s0 += acc.s0;
            dst.c0 += acc.c0;
            dst.s1 += acc.s1;
            dst.c1 += acc.c1;
        }
    }

    let bucket_slots: Vec<Mutex<Option<Vec<Vec<(i32, i64)>>>>> = per_bucket
        .into_iter()
        .map(|v| Mutex::new(Some(v)))
        .collect();
    let next_b = AtomicUsize::new(0);
    let merge_workers = workers.min(NUM_BUCKETS);

    // Pass 2: sort-dedup each L3-resident bucket in parallel (zero hash tables!).
    let bucket_distincts: Vec<Vec<(i32, u64)>> =
        crate::exec_v2::pool::run_parallel(merge_workers, |_| {
            let slots_ref = &bucket_slots;
            let nb_ref = &next_b;
            {
                let mut out = Vec::new();
                loop {
                    let b = nb_ref.fetch_add(1, AtomOrd::Relaxed);
                    if b >= NUM_BUCKETS {
                        break;
                    }
                    let vecs = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                    let total: usize = vecs.iter().map(|v| v.len()).sum();
                    if total == 0 {
                        continue;
                    }
                    let mut all = Vec::with_capacity(total);
                    for v in vecs {
                        all.extend_from_slice(&v);
                    }
                    all.sort_unstable();
                    let mut i = 0;
                    while i < all.len() {
                        let k = all[i].0;
                        let mut prev_d = all[i].1;
                        let mut dcnt = 1u64;
                        i += 1;
                        while i < all.len() && all[i].0 == k {
                            if all[i].1 != prev_d {
                                prev_d = all[i].1;
                                dcnt += 1;
                            }
                            i += 1;
                        }
                        out.push((k, dcnt));
                    }
                }
                out
            }
        });

    let mut distinct_map: HashMap<i32, u64, RandomState> =
        HashMap::with_hasher(RandomState::with_seeds(1, 2, 3, 4));
    for bd in bucket_distincts {
        for (k, dcnt) in bd {
            *distinct_map.entry(k).or_insert(0) += dcnt;
        }
    }
    if !need_nums {
        for k in merged_nums.keys() {
            distinct_map.entry(*k).or_insert(0);
        }
    }

    let mut rows_out = Vec::new();
    let keys_iter: Vec<i32> = if need_nums {
        merged_nums.keys().copied().collect()
    } else {
        distinct_map.keys().copied().collect()
    };
    for k in keys_iter {
        let acc = merged_nums
            .get(&k)
            .copied()
            .unwrap_or_else(InlineNumAcc::default);
        if !passes_having(having, acc.count as u64) {
            continue;
        }
        let dcnt = distinct_map.get(&k).copied().unwrap_or(0);
        let key_kv = i64_to_typed_kv(Some(k as i64), col_types[key_col], 0);
        rows_out.push(
            outputs
                .iter()
                .map(|o| match o.item_ref {
                    GroupOutputRef::Key(_) => key_kv.clone(),
                    GroupOutputRef::Agg(ai) => match plan.agg_kind_map[ai] {
                        0 => KeyValue::I64(acc.count as i64),
                        1 => KeyValue::I64(dcnt as i64),
                        2 => {
                            let is_avg = plan.num_slots[0].1;
                            if acc.c0 == 0 {
                                KeyValue::Null
                            } else if is_avg {
                                KeyValue::F64(acc.s0 as f64 / acc.c0 as f64)
                            } else {
                                KeyValue::I64(acc.s0)
                            }
                        }
                        3 => {
                            let is_avg = plan.num_slots[1].1;
                            if acc.c1 == 0 {
                                KeyValue::Null
                            } else if is_avg {
                                KeyValue::F64(acc.s1 as f64 / acc.c1 as f64)
                            } else {
                                KeyValue::I64(acc.s1)
                            }
                        }
                        _ => KeyValue::Null,
                    },
                })
                .collect(),
        );
    }

    Ok(rows_out)
}

/// Two-pass radix-partitioned `i64` `COUNT(*)` Top-K (`Q15`: `GROUP BY UserID ORDER BY COUNT(*) DESC LIMIT 10`).
/// Pass 1: 16 threads scatter 8-byte `i64`s into 256 flat Vecs (zero Pass-1 hash probes!).
/// Pass 2: 16 threads aggregate each bucket in ONE pre-sized L3-resident `HashMap<i64, u32>`.
#[allow(clippy::too_many_arguments)]
pub(super) fn run_i64_count_topk_radix(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    col: usize,
    is_trunc_min: bool,
    group_keys: &[GroupKeyExpr],
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    k: usize,
    workers: usize,
) -> Result<Vec<Vec<KeyValue>>, String> {
    if k == 0 {
        return Ok(Vec::new());
    }
    let add_consts: Vec<i64> = group_keys
        .iter()
        .filter_map(|gk| match gk {
            GroupKeyExpr::ColAddConst { add, .. } => Some(*add),
            _ => None,
        })
        .collect();
    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);

    let thread_scatters: Vec<(Vec<Vec<(i64, u32)>>, u64)> =
        crate::exec_v2::pool::run_parallel(thread_count, |_| {
            let parts = &desc.parts;
            let err_ref = &first_err;
            let next_ref = &next_chunk;
            {
                let mut buckets: Vec<Vec<(i64, u32)>> =
                    (0..NUM_BUCKETS).map(|_| Vec::new()).collect();
                let mut null_cnt = 0u64;
                let mut cur_part: Option<usize> = None;
                let mut pool = PartCursorPool::new();
                let mut ordered_preds: Vec<&NativePred> = Vec::new();

                loop {
                    if err_ref.lock().unwrap().is_some() {
                        break;
                    }
                    let idx = next_ref.fetch_add(1, AtomOrd::Relaxed);
                    if idx >= chunks.len() {
                        break;
                    }
                    let (p_idx, ref granules) = chunks[idx];
                    let part = &parts[p_idx];
                    if cur_part != Some(p_idx) {
                        pool.clear();
                        cur_part = Some(p_idx);
                        ordered_preds.clear();
                        if let Some(f) = filter {
                            split_conjuncts(f, &mut ordered_preds);
                            ordered_preds.sort_by_key(|p| pred_cost(p, part));
                        }
                    }
                    let res = (|| -> Result<(), String> {
                        for &g in granules {
                            let g_rows = part.meta().granule_row_count(g);
                            let sel = if ordered_preds.is_empty() {
                                Selection::All
                            } else {
                                eval_conjuncts_on_granule(
                                    part,
                                    &mut pool.cursors,
                                    g,
                                    g_rows,
                                    &ordered_preds,
                                )?
                            };
                            if sel.is_empty() {
                                continue;
                            }
                            let raw = crate::exec_v2::filter::decode_col(
                                part,
                                &mut pool.cursors,
                                col,
                                g,
                                g_rows,
                            )?;
                            let mut prev_run: Option<(i64, u32)> = None;
                            let mut step = |r: usize| -> Result<(), String> {
                                if let Some(mut v) = raw.get_i64(r) {
                                    if is_trunc_min {
                                        v -= v.rem_euclid(60_000_000);
                                    }
                                    if !add_consts.is_empty() {
                                        crate::exec_v2::group_by::validate_col_add_const(
                                            v,
                                            &add_consts,
                                        )?;
                                    }
                                    if let Some((pv, ref mut pc)) = prev_run {
                                        if pv == v {
                                            *pc += 1;
                                            return Ok(());
                                        }
                                        let b = (((pv as u64).wrapping_mul(0x9E3779B97F4A7C15))
                                            >> 56)
                                            as usize;
                                        buckets[b].push((pv, *pc));
                                    }
                                    prev_run = Some((v, 1));
                                } else {
                                    null_cnt += 1;
                                }
                                Ok(())
                            };
                            match &sel {
                                Selection::All => {
                                    for r in 0..g_rows {
                                        step(r)?;
                                    }
                                }
                                Selection::Rows(rs) => {
                                    for &r in rs {
                                        step(r as usize)?;
                                    }
                                }
                                Selection::None => {}
                            }
                            if let Some((pv, pc)) = prev_run {
                                let b =
                                    (((pv as u64).wrapping_mul(0x9E3779B97F4A7C15)) >> 56) as usize;
                                buckets[b].push((pv, pc));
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
                (buckets, null_cnt)
            }
        });

    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }

    let total_null: u64 = thread_scatters.iter().map(|(_, nc)| *nc).sum();
    let mut per_bucket: Vec<Vec<Vec<(i64, u32)>>> = (0..NUM_BUCKETS)
        .map(|_| Vec::with_capacity(thread_scatters.len()))
        .collect();
    for (tb, _) in thread_scatters {
        for (b, v) in tb.into_iter().enumerate() {
            if !v.is_empty() {
                per_bucket[b].push(v);
            }
        }
    }

    let bucket_slots: Vec<Mutex<Option<Vec<Vec<(i64, u32)>>>>> = per_bucket
        .into_iter()
        .map(|v| Mutex::new(Some(v)))
        .collect();
    let next_b = AtomicUsize::new(0);
    let merge_workers = workers.min(NUM_BUCKETS);

    let bucket_rows: Vec<Result<Vec<Vec<KeyValue>>, String>> =
        crate::exec_v2::pool::run_parallel(merge_workers, |_| {
            let slots_ref = &bucket_slots;
            let nb_ref = &next_b;
            {
                let mut rows_out = Vec::new();
                loop {
                    let b = nb_ref.fetch_add(1, AtomOrd::Relaxed);
                    if b >= NUM_BUCKETS {
                        break;
                    }
                    let vecs = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                    let total_items: usize = vecs.iter().map(|v| v.len()).sum();
                    if total_items == 0 {
                        continue;
                    }
                    let mut map: HashMap<i64, u32, FastIntBuildHasher> =
                        HashMap::with_capacity_and_hasher(
                            (total_items / 2).max(64),
                            FastIntBuildHasher,
                        );
                    for v in vecs {
                        for (x, c) in v {
                            *map.entry(x).or_insert(0) += c;
                        }
                    }
                    let mut heap: BinaryHeap<Reverse<(u64, i64)>> =
                        BinaryHeap::with_capacity(k.min(1024) + 1);
                    for (key, cnt32) in map {
                        let cnt = cnt32 as u64;
                        if !passes_having(having, cnt) {
                            continue;
                        }
                        if heap.len() < k {
                            heap.push(Reverse((cnt, key)));
                        } else if let Some(&Reverse((min_cnt, _))) = heap.peek() {
                            if cnt > min_cnt {
                                heap.pop();
                                heap.push(Reverse((cnt, key)));
                            }
                        }
                    }
                    for Reverse((cnt, key)) in heap {
                        rows_out.push(crate::exec_v2::group_by::build_i64_output_row(
                            Some(key),
                            cnt,
                            col,
                            group_keys,
                            col_types,
                            outputs,
                        )?);
                    }
                }
                Ok(rows_out)
            }
        });

    let mut all_rows: Vec<Vec<KeyValue>> = Vec::new();
    for res in bucket_rows {
        all_rows.extend(res?);
    }
    if total_null > 0 && passes_having(having, total_null) {
        all_rows.push(crate::exec_v2::group_by::build_i64_output_row(
            None, total_null, col, group_keys, col_types, outputs,
        )?);
    }
    Ok(all_rows)
}

/// Plan for `Q27`-style `GROUP BY single_i32_col` with `COUNT(*)` + `AVG(length(str_col))`
/// (or `AVG(octet_length(str_col))`).
pub(super) struct I32AvgLenPlan {
    pub(super) key_col: usize,
    pub(super) str_col: usize,
    pub(super) char_len: bool,
}

pub(super) fn detect_i32_avg_len_count(
    group_keys: &[GroupKeyExpr],
    aggs: &[AggItem],
    col_types: &[ColType],
) -> Option<I32AvgLenPlan> {
    if group_keys.len() != 1 {
        return None;
    }
    let GroupKeyExpr::Col(key_col) = group_keys[0] else {
        return None;
    };
    if !matches!(
        col_types[key_col],
        ColType::I16 | ColType::I32 | ColType::Date32
    ) {
        return None;
    }
    let mut str_col: Option<(usize, bool)> = None;
    for a in aggs {
        match a.kind {
            AggKind::CountStar => {}
            AggKind::AvgOctetLength(c) => {
                if let Some(prev) = str_col {
                    if prev != (c, false) {
                        return None;
                    }
                } else {
                    str_col = Some((c, false));
                }
            }
            AggKind::AvgCharLength(c) => {
                if let Some(prev) = str_col {
                    if prev != (c, true) {
                        return None;
                    }
                } else {
                    str_col = Some((c, true));
                }
            }
            _ => return None,
        }
    }
    let (sc, char_len) = str_col?;
    Some(I32AvgLenPlan {
        key_col,
        str_col: sc,
        char_len,
    })
}

/// Inline zero-`Vec<AggSlot>` + fused `str_col <> ''` + granule-level `data.is_ascii()` fast path
/// for `Q27` (`SELECT CounterID, AVG(length(URL)), COUNT(*) FROM hits WHERE URL <> '' GROUP BY CounterID`).
#[allow(clippy::too_many_arguments)]
pub(super) fn run_i32_avg_len_count(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    plan: &I32AvgLenPlan,
    aggs: &[AggItem],
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    workers: usize,
) -> Result<Vec<Vec<KeyValue>>, String> {
    let any_key_nulls = desc
        .parts
        .iter()
        .any(|p| p.meta().columns[plan.key_col].has_nulls);
    if any_key_nulls {
        return Err("FALLBACK_NULLS".into());
    }

    let key_col = plan.key_col;
    let str_col = plan.str_col;
    let fused_nonempty_filter = matches!(
        filter,
        Some(NativePred::Cmp {
            col: fc,
            op: crate::exec_v2::plan::CmpOp::Neq,
            val: KeyValue::Utf8(s),
        }) if *fc == str_col && s.is_empty()
    );

    // 2-stage HAVING COUNT(*) > N zone-map pushdown (e.g., Q27: HAVING COUNT(*) > 100000):
    // Stage 1 scans ONLY the compact 4-byte `key_col` (~30ms) to find the exact qualifying
    // keys, then prunes ~85% of heavy `str_col` (`URL`) granules via `key_col`'s `.mm` zone maps!
    let having_min_count: Option<u64> = match having {
        Some(HavingPred::CountStarGt(n)) if n >= 10_000 => Some(n + 1),
        Some(HavingPred::CountStarGtEq(n)) if n >= 10_000 => Some(n),
        _ => None,
    };
    let mut pruned_chunks_owned: Option<Vec<(usize, Vec<usize>)>> = None;
    let mut qualifying_keys: Option<hashbrown::HashSet<i32, RandomState>> = None;
    if let Some(min_cnt) = having_min_count {
        let next_s1 = AtomicUsize::new(0);
        let s1_threads = workers.min(chunks.len().max(1));
        let s1_err: Mutex<Option<String>> = Mutex::new(None);
        let s1_maps: Vec<HashMap<i32, u64, RandomState>> =
            crate::exec_v2::pool::run_parallel(s1_threads, |_| {
                let parts = &desc.parts;
                let err_ref = &s1_err;
                let next_ref = &next_s1;
                {
                    let mut counts: HashMap<i32, u64, RandomState> =
                        HashMap::with_hasher(RandomState::with_seeds(1, 2, 3, 4));
                    let mut cur_part: Option<usize> = None;
                    let mut pool = PartCursorPool::new();
                    loop {
                        if err_ref.lock().unwrap().is_some() {
                            break;
                        }
                        let idx = next_ref.fetch_add(1, AtomOrd::Relaxed);
                        if idx >= chunks.len() {
                            break;
                        }
                        let (p_idx, ref granules) = chunks[idx];
                        let part = &parts[p_idx];
                        if cur_part != Some(p_idx) {
                            pool.clear();
                            cur_part = Some(p_idx);
                        }
                        let res = (|| -> Result<(), String> {
                            for &g in granules {
                                let g_rows = part.meta().granule_row_count(g);
                                // Fast constant-granule check via zone map: if min == max, add g_rows in O(1)!
                                if let Ok(crate::format_v2::index::ColumnZoneMaps::Fixed(zm)) =
                                    part.zone_maps(key_col)
                                {
                                    if let Some(m) = zm.get(g) {
                                        if m.min_i64() == m.max_i64() {
                                            *counts.entry(m.min_i64() as i32).or_insert(0) +=
                                                g_rows as u64;
                                            continue;
                                        }
                                    }
                                }
                                let kr = crate::exec_v2::filter::decode_col(
                                    part,
                                    &mut pool.cursors,
                                    key_col,
                                    g,
                                    g_rows,
                                )?;
                                for r in 0..g_rows {
                                    let k = kr.get_i64(r).unwrap_or(0) as i32;
                                    *counts.entry(k).or_insert(0) += 1;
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
                    counts
                }
            });
        if let Some(e) = s1_err.into_inner().unwrap() {
            return Err(e);
        }
        let mut s1_maps = s1_maps;
        let mut merged_s1 = take_largest(&mut s1_maps, |m| m.len())
            .unwrap_or_else(|| HashMap::with_hasher(RandomState::with_seeds(1, 2, 3, 4)));
        for hm in s1_maps {
            for (k, c) in hm {
                *merged_s1.entry(k).or_insert(0) += c;
            }
        }
        let mut qual_sorted: Vec<i32> = merged_s1
            .into_iter()
            .filter_map(|(k, c)| if c >= min_cnt { Some(k) } else { None })
            .collect();
        if qual_sorted.is_empty() {
            return Ok(Vec::new());
        }
        qual_sorted.sort_unstable();
        let mut qset: hashbrown::HashSet<i32, RandomState> =
            hashbrown::HashSet::with_capacity_and_hasher(
                qual_sorted.len(),
                RandomState::with_seeds(1, 2, 3, 4),
            );
        for &k in &qual_sorted {
            qset.insert(k);
        }
        // Prune chunks using `key_col`'s zone maps!
        let mut kept: Vec<(usize, Vec<usize>)> = Vec::with_capacity(chunks.len());
        for &(p_idx, ref granules) in chunks {
            let part = &desc.parts[p_idx];
            let zm = part.zone_maps(key_col).ok();
            let mut kept_g = Vec::new();
            for &g in granules {
                let keep = match zm {
                    Some(crate::format_v2::index::ColumnZoneMaps::Fixed(v)) => {
                        if let Some(m) = v.get(g) {
                            let lo = m.min_i64();
                            let hi = m.max_i64();
                            let pos = qual_sorted.partition_point(|&x| (x as i64) < lo);
                            pos < qual_sorted.len() && (qual_sorted[pos] as i64) <= hi
                        } else {
                            true
                        }
                    }
                    _ => true,
                };
                if keep {
                    kept_g.push(g);
                }
            }
            if !kept_g.is_empty() {
                kept.push((p_idx, kept_g));
            }
        }
        pruned_chunks_owned = Some(kept);
        qualifying_keys = Some(qset);
    }

    let active_chunks: &[(usize, Vec<usize>)] = pruned_chunks_owned.as_deref().unwrap_or(chunks);
    let qkeys_ref = qualifying_keys.as_ref();

    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(active_chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);
    let cols_pair = [key_col, str_col];
    let num_schema_cols = col_types.len();

    // Per-thread HashMap<i32, (u64 count, u64 sum_len, u64 non_null_str_cnt)>
    let thread_maps: Vec<HashMap<i32, (u64, u64, u64), RandomState>> =
        crate::exec_v2::pool::run_parallel(thread_count, |_| {
            let parts = &desc.parts;
            let err_ref = &first_err;
            let next_ref = &next_chunk;
            {
                let mut map: HashMap<i32, (u64, u64, u64), RandomState> =
                    HashMap::with_hasher(RandomState::with_seeds(1, 2, 3, 4));
                let mut cur_part: Option<usize> = None;
                let mut pool = PartCursorPool::new();
                let mut len_cursor: Option<crate::format_v2::raw::RawBlockCursor> = None;
                let mut ordered_preds: Vec<&NativePred> = Vec::new();

                loop {
                    if err_ref.lock().unwrap().is_some() {
                        break;
                    }
                    let idx = next_ref.fetch_add(1, AtomOrd::Relaxed);
                    if idx >= active_chunks.len() {
                        break;
                    }
                    let (p_idx, ref granules) = active_chunks[idx];
                    let part = &parts[p_idx];
                    if cur_part != Some(p_idx) {
                        pool.clear();
                        len_cursor = None;
                        cur_part = Some(p_idx);
                        ordered_preds.clear();
                        if !fused_nonempty_filter {
                            if let Some(f) = filter {
                                split_conjuncts(f, &mut ordered_preds);
                                ordered_preds.sort_by_key(|p| pred_cost(p, part));
                            }
                        }
                    }
                    let res = (|| -> Result<(), String> {
                        let len_marks = part.len_marks(str_col)?;
                        if len_marks.is_some() && len_cursor.is_none() {
                            len_cursor = Some(crate::format_v2::raw::RawBlockCursor::open_len(
                                part, str_col,
                            )?);
                        }
                        let key_zm = part.zone_maps(key_col).ok();
                        for &g in granules {
                            let g_rows = part.meta().granule_row_count(g);
                            let sel = if ordered_preds.is_empty() {
                                Selection::All
                            } else {
                                eval_conjuncts_on_granule(
                                    part,
                                    &mut pool.cursors,
                                    g,
                                    g_rows,
                                    &ordered_preds,
                                )?
                            };
                            if sel.is_empty() {
                                continue;
                            }
                            // Fast subcolumn path: read compact `col_<n>.lbin` instead of heavy
                            // `col_<n>.bin` string payload (like ClickHouse String.size0)!
                            if let (Some(lmarks), Some(lcur)) = (len_marks, len_cursor.as_mut()) {
                                let lslice = lcur.read_granule_bytes(lmarks, g)?;
                                let lr =
                                    crate::format_v2::raw::RawLenGranule::decode(g_rows, lslice)?;
                                if plan.char_len || lr.all_ascii {
                                    // Constant key_col granule (very common when sorted by CounterID!):
                                    let const_key = match key_zm {
                                        Some(crate::format_v2::index::ColumnZoneMaps::Fixed(v)) => {
                                            v.get(g).and_then(|m| {
                                                if m.min_i64() == m.max_i64() {
                                                    Some(m.min_i64() as i32)
                                                } else {
                                                    None
                                                }
                                            })
                                        }
                                        _ => None,
                                    };
                                    if let Some(ck) = const_key {
                                        if qkeys_ref.is_some_and(|qs| !qs.contains(&ck)) {
                                            continue;
                                        }
                                        let (mut cnt, mut slen, mut ncnt) = (0u64, 0u64, 0u64);
                                        let mut acc_row = |r: usize| match lr.get_char_len(r) {
                                            None => {
                                                if !fused_nonempty_filter {
                                                    cnt += 1;
                                                }
                                            }
                                            Some(0) if fused_nonempty_filter => {}
                                            Some(l) => {
                                                cnt += 1;
                                                slen += l as u64;
                                                ncnt += 1;
                                            }
                                        };
                                        match &sel {
                                            Selection::All => (0..g_rows).for_each(&mut acc_row),
                                            Selection::Rows(rs) => {
                                                rs.iter().for_each(|&r| acc_row(r as usize))
                                            }
                                            Selection::None => {}
                                        }
                                        if cnt > 0 {
                                            let e = map.entry(ck).or_insert((0, 0, 0));
                                            e.0 += cnt;
                                            e.1 += slen;
                                            e.2 += ncnt;
                                        }
                                        continue;
                                    }
                                    let kr = crate::exec_v2::filter::decode_col(
                                        part,
                                        &mut pool.cursors,
                                        key_col,
                                        g,
                                        g_rows,
                                    )?;
                                    let mut step_len = |r: usize| match lr.get_char_len(r) {
                                        None => {
                                            if !fused_nonempty_filter {
                                                let k = kr.get_i64(r).unwrap_or(0) as i32;
                                                if qkeys_ref.is_none_or(|qs| qs.contains(&k)) {
                                                    map.entry(k).or_insert((0, 0, 0)).0 += 1;
                                                }
                                            }
                                        }
                                        Some(0) if fused_nonempty_filter => {}
                                        Some(l) => {
                                            let k = kr.get_i64(r).unwrap_or(0) as i32;
                                            if qkeys_ref.is_some_and(|qs| !qs.contains(&k)) {
                                                return;
                                            }
                                            let e = map.entry(k).or_insert((0, 0, 0));
                                            e.0 += 1;
                                            e.1 += l as u64;
                                            e.2 += 1;
                                        }
                                    };
                                    match &sel {
                                        Selection::All => (0..g_rows).for_each(&mut step_len),
                                        Selection::Rows(rs) => {
                                            rs.iter().for_each(|&r| step_len(r as usize))
                                        }
                                        Selection::None => {}
                                    }
                                    continue;
                                }
                            }
                            let decoded =
                                pool.load_and_decode(part, &cols_pair, g, g_rows, num_schema_cols)?;
                            let kr = decoded[key_col].as_ref().unwrap();
                            let sr = decoded[str_col].as_ref().unwrap();
                            let granule_all_ascii = !plan.char_len
                                || match sr {
                                    crate::format_v2::raw::RawGranule::Utf8Plain {
                                        data, ..
                                    } => data.is_ascii(),
                                    _ => false,
                                };
                            let mut step = |r: usize| {
                                let Some(sb) = sr.get_str_bytes(r) else {
                                    if !fused_nonempty_filter {
                                        let k = kr.get_i64(r).unwrap_or(0) as i32;
                                        map.entry(k).or_insert((0, 0, 0)).0 += 1;
                                    }
                                    return;
                                };
                                if fused_nonempty_filter && sb.is_empty() {
                                    return;
                                }
                                let k = kr.get_i64(r).unwrap_or(0) as i32;
                                if let Some(qs) = qkeys_ref {
                                    if !qs.contains(&k) {
                                        return;
                                    }
                                }
                                let len = if granule_all_ascii {
                                    sb.len() as u64
                                } else {
                                    crate::exec_v2::utf8_char_len(sb) as u64
                                };
                                let e = map.entry(k).or_insert((0, 0, 0));
                                e.0 += 1;
                                e.1 += len;
                                e.2 += 1;
                            };
                            match &sel {
                                Selection::All => (0..g_rows).for_each(&mut step),
                                Selection::Rows(rs) => rs.iter().for_each(|&r| step(r as usize)),
                                Selection::None => {}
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
                map
            }
        });

    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }

    let mut thread_maps = thread_maps;
    let Some(mut merged) = take_largest(&mut thread_maps, |m| m.len()) else {
        return Ok(Vec::new());
    };
    for hm in thread_maps {
        for (k, (c, sl, sc)) in hm {
            let e = merged.entry(k).or_insert((0, 0, 0));
            e.0 += c;
            e.1 += sl;
            e.2 += sc;
        }
    }

    let mut rows_out = Vec::new();
    for (k, (cnt, sum_len, str_cnt)) in merged {
        if !passes_having(having, cnt) {
            continue;
        }
        let key_kv = i64_to_typed_kv(Some(k as i64), col_types[key_col], 0);
        rows_out.push(
            outputs
                .iter()
                .map(|o| match o.item_ref {
                    GroupOutputRef::Key(_) => key_kv.clone(),
                    GroupOutputRef::Agg(ai) => match aggs[ai].kind {
                        AggKind::CountStar => KeyValue::I64(cnt as i64),
                        AggKind::AvgOctetLength(_) | AggKind::AvgCharLength(_) => {
                            if str_cnt == 0 {
                                KeyValue::Null
                            } else {
                                KeyValue::F64(sum_len as f64 / str_cnt as f64)
                            }
                        }
                        _ => KeyValue::Null,
                    },
                })
                .collect(),
        );
    }
    Ok(rows_out)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::{
        exec_v2::try_execute_native,
        format_v2::{
            reader::PartReader,
            writer::{finalize_part_dir, write_i16_column, write_i32_column, write_i64_column},
            ColType, ColumnMeta, CompressionCodec,
        },
        provider_v2::V2TableDesc,
    };

    #[test]
    fn test_i32_distinct_num_preserves_all_null_dist_groups_when_need_nums_false() {
        let dir = std::env::temp_dir().join(format!(
            "pg_lamina_gbfast_m5_{}_{}",
            std::process::id(),
            "distinct_null"
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let s_vals = vec![1i16, 1, 2, 3, 3];
        let i_vals = vec![1i32, 1, 2, 3, 3];
        let d_vals = vec![19723i32, 19723, 19724, 19725, 19725]; // 2024-01-01..03
        let bi_vals = vec![0i64, 0, 10, 0, 20];
        let bi_valid = vec![false, false, true, false, true];

        let w0 = write_i16_column(&dir, 0, &s_vals, None, CompressionCodec::Zstd).unwrap();
        let w1 = write_i32_column(&dir, 1, &i_vals, None, CompressionCodec::Zstd).unwrap();
        let w2 = write_i32_column(&dir, 2, &d_vals, None, CompressionCodec::Zstd).unwrap();
        let w3 =
            write_i64_column(&dir, 3, &bi_vals, Some(&bi_valid), CompressionCodec::Zstd).unwrap();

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
                name: "d".into(),
                col_type: ColType::Date32,
                pg_oid: 1082,
                nullable: true,
                encoding: w2.encoding,
                codec: w2.codec,
                has_nulls: w2.has_nulls,
                data_bytes: w2.data_bytes,
            },
            ColumnMeta {
                name: "bi".into(),
                col_type: ColType::I64,
                pg_oid: 20,
                nullable: true,
                encoding: w3.encoding,
                codec: w3.codec,
                has_nulls: w3.has_nulls,
                data_bytes: w3.data_bytes,
            },
        ];
        finalize_part_dir(&dir, s_vals.len() as u64, vec![], cols, None).unwrap();
        let part = Arc::new(PartReader::open(&dir).unwrap());
        let desc = V2TableDesc {
            table_id: 1,
            name: "t_dist".into(),
            schema: part.meta().arrow_schema(),
            sort_keys: vec![],
            row_count: s_vals.len() as u64,
            parts: vec![part],
        };

        for workers in [1, 4] {
            let rows_s = try_execute_native(
                "SELECT s, count(DISTINCT bi) AS c FROM t_dist GROUP BY s ORDER BY s",
                &desc,
                workers,
            )
            .unwrap()
            .unwrap();
            assert_eq!(rows_s.len(), 3);
            assert_eq!(rows_s[0]["s"], 1);
            assert_eq!(rows_s[0]["c"], 0);
            assert_eq!(rows_s[1]["s"], 2);
            assert_eq!(rows_s[1]["c"], 1);
            assert_eq!(rows_s[2]["s"], 3);
            assert_eq!(rows_s[2]["c"], 1);

            let rows_i = try_execute_native(
                "SELECT i, count(DISTINCT bi) AS c FROM t_dist GROUP BY i ORDER BY i",
                &desc,
                workers,
            )
            .unwrap()
            .unwrap();
            assert_eq!(rows_i.len(), 3);
            assert_eq!(rows_i[0]["i"], 1);
            assert_eq!(rows_i[0]["c"], 0);

            let rows_d = try_execute_native(
                "SELECT d, count(DISTINCT bi) AS c FROM t_dist GROUP BY d ORDER BY d",
                &desc,
                workers,
            )
            .unwrap()
            .unwrap();
            assert_eq!(rows_d.len(), 3);
            assert_eq!(rows_d[0]["d"], "2024-01-01");
            assert_eq!(rows_d[0]["c"], 0);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }
}
