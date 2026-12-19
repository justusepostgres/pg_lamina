//! Specialized high-throughput fast paths for `group_by.rs`:
//! 1. Two-pass radix-partitioned `(u128, InlineNumAcc)` (no 4096-map growth or merge copy).
//! 2. Empty-string split for composite `(1-2 int/extract-minute + 1 UTF-8)` `COUNT(*)`.
//! 3. Inline zero-`Vec<AggSlot>` URL-host aggregator for `REGEXP_REPLACE` + `AVG(octet_length)` + `COUNT(*)` + `MIN`.

use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    sync::{
        atomic::{AtomicUsize, Ordering as AtomOrd},
        Arc, Mutex,
    },
};

use ahash::RandomState;
use hashbrown::HashMap;

use crate::{
    exec_v2::{
        eval_conjuncts_on_granule,
        filter::{decode_col, pred_cost, split_conjuncts, Selection},
        flat_map::{for_each_marking_first, radix_256, FlatI64CountMap, FlatKey, FlatMap, PairKey},
        group_by::{
            format_inline_num_row, hash_u128_bucket, i64_to_typed_kv, passes_having, take_largest,
            ArenaBucket, BucketTopKMode, CompiledRegexpReplace, InlineNumAcc, InlineNumPlan,
            PartCursorPool, StrScatterBucket, NUM_BUCKETS,
        },
        plan::{
            AggItem, AggKind, GroupKeyExpr, GroupOutputItem, GroupOutputRef, HavingPred, NativePred,
        },
    },
    format_v2::{
        dict::DictBlockCursor, index::KeyValue, raw::RawGranule, reader::StringDictionary, ColType,
    },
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

/// Compact 16-byte RLE run for 2-key `(i64, i32)` empty-string radix.
#[repr(C)]
#[derive(Clone, Copy)]
struct EmptyRun16 {
    k0: i64,
    k1: i32,
    cnt: u32,
}

/// 2-cycle multiply-xor-shift hasher for Pass-2 integer `HashMap`s.
#[derive(Default, Clone, Copy)]
pub(super) struct FastIntBuildHasher;

#[derive(Default)]
pub(super) struct FastIntHasher(u64);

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
    fn write_u32(&mut self, i: u32) {
        self.write_u64(i as u64);
    }
    #[inline]
    fn write_u128(&mut self, i: u128) {
        self.write_u64(i as u64);
        self.write_u64((i >> 64) as u64);
    }
}

/// Dictionary code of row `r` of a dictionary granule (`None` for NULL rows and
/// non-dictionary granules), with the granule's dictionary.
#[inline]
fn dict_code_of<'g>(
    raw: &'g crate::format_v2::raw::RawGranule<'_>,
    r: usize,
) -> Option<(u32, &'g Arc<StringDictionary>)> {
    let dict = raw.dict()?;
    if !raw.is_valid(r) {
        return None;
    }
    Some((raw.dict_code(r)?, dict))
}

/// `true` for a NULL-free dictionary granule whose rows are all the empty string.
pub(super) fn dict_granule_all_empty(raw: &crate::format_v2::raw::RawGranule<'_>) -> bool {
    use crate::format_v2::raw::RawGranule;
    let (codes, width, dict) = match raw {
        RawGranule::Utf8Dict {
            valid: None,
            codes_bytes,
            dict,
            ..
        } => (*codes_bytes, 2, dict),
        RawGranule::Utf8Dict32 {
            valid: None,
            codes_bytes,
            dict,
            ..
        } => (*codes_bytes, 4, dict),
        _ => return false,
    };
    let Some(ec) = dict.empty_code() else {
        return false;
    };
    let ec = ec.to_le_bytes();
    codes.chunks_exact(width).all(|c| c == &ec[..width])
}

/// Per-part `(integer keys, dictionary code) -> count` aggregation of non-empty dictionary
/// strings: scanned rows never read the dictionary; each distinct pair's string is
/// resolved once when the part is flushed, in ascending code order so dictionary blocks
/// are read sequentially through a cursor (nothing pinned).
struct DictCodeAgg<K> {
    map: HashMap<(K, u32), u32, FastIntBuildHasher>,
    dict: Option<Arc<StringDictionary>>,
}

impl<K: std::hash::Hash + Eq + Copy> DictCodeAgg<K> {
    fn new() -> Self {
        Self {
            map: HashMap::with_hasher(FastIntBuildHasher),
            dict: None,
        }
    }

    #[inline]
    fn add(&mut self, dict: &Arc<StringDictionary>, key: K, code: u32) {
        let held = self.dict.get_or_insert_with(|| dict.clone());
        debug_assert!(Arc::ptr_eq(held, dict), "flush before switching parts");
        *self.map.entry((key, code)).or_insert(0) += 1;
    }

    /// Resolve and push every pending pair as `key bytes ++ string` into `buckets`.
    fn flush(
        &mut self,
        hs: &RandomState,
        key_buf: &mut Vec<u8>,
        write_key: impl Fn(&K, &mut Vec<u8>),
        buckets: &mut [StrScatterBucket],
    ) -> Result<(), String> {
        let Some(dict) = self.dict.take() else {
            return Ok(());
        };
        let mut pending: Vec<((K, u32), u32)> = self.map.drain().collect();
        pending.sort_unstable_by_key(|((_, code), _)| *code);
        let mut cursor = DictBlockCursor::new(&dict);
        for ((key, code), cnt) in pending {
            key_buf.clear();
            write_key(&key, key_buf);
            key_buf.extend_from_slice(cursor.get(code)?);
            let h = hs.hash_one(key_buf.as_slice());
            buckets[(h >> 58) as usize].push_cnt(h, key_buf, cnt);
        }
        Ok(())
    }
}

#[inline]
fn hash_k0_k1_bucket_1024(k0: i64, k1: i32) -> usize {
    let mixed = (k0 as u64).wrapping_mul(0x9E3779B97F4A7C15)
        ^ ((k1 as u32 as u64).wrapping_mul(0xBF58476D1CE4E5B9));
    ((mixed ^ (mixed >> 30)).wrapping_mul(0x94D049BB133111EB) >> 54) as usize
}

/// `(k0, k1)` with `k0` in `i32` range as one `i64` (`k0` high, `k1` low).
#[inline]
fn pack_i32_pair(k0: i64, k1: i32) -> i64 {
    ((k0 as i32 as i64) << 32) | (k1 as u32 as i64)
}

#[inline]
fn unpack_i32_pair(key: i64) -> (i64, i32) {
    ((key >> 32) as i32 as i64, key as i32)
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

                            // Direct raw-slice fast path for (I16/I64 + I32 + I16 + I16) keys and sums:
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
    let packed = matches!(col_types[c0], ColType::I16 | ColType::I32 | ColType::Date32);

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
                    let add = |acc: &mut InlineNumAcc, it: RadixNumItem16| {
                        acc.count += 1;
                        if has_s0 {
                            acc.s0 += it.s0 as i64;
                            acc.c0 += 1;
                        }
                        if has_s1 {
                            acc.s1 += it.s1 as i64;
                            acc.c1 += 1;
                        }
                    };
                    // Groups passing `HAVING`, cut to the bucket's top-k for `ORDER BY
                    // COUNT(*) DESC LIMIT k`.
                    let pick = |groups: &mut dyn Iterator<Item = ((i64, i32), InlineNumAcc)>| {
                        let groups =
                            groups.filter(|(_, acc)| passes_having(having, acc.count as u64));
                        match topk_mode {
                            BucketTopKMode::CountDescLimit(k) => super::scan::top_k(
                                groups.map(|(key, acc)| (acc.count as u64, (key, acc))),
                                k,
                                1,
                            )
                            .into_iter()
                            .map(|(_, g)| g)
                            .collect(),
                            _ => groups.collect::<Vec<_>>(),
                        }
                    };
                    let winners = if packed {
                        // Both keys fit `i32`: one packed `i64` key in a flat table.
                        let mut map =
                            FlatMap::<i64, InlineNumAcc>::with_capacity(total_items.min(1 << 20));
                        for v in &vecs {
                            map.update_each(v, |it| pack_i32_pair(it.k0, it.k1), add);
                        }
                        let mut groups = map.iter().map(|(key, acc)| (unpack_i32_pair(key), acc));
                        pick(&mut groups)
                    } else {
                        let mut map: HashMap<(i64, i32), InlineNumAcc, FastIntBuildHasher> =
                            HashMap::with_capacity_and_hasher(
                                total_items.min(1 << 20),
                                FastIntBuildHasher,
                            );
                        for it in vecs.iter().flatten() {
                            add(map.entry((it.k0, it.k1)).or_default(), *it);
                        }
                        pick(&mut map.into_iter())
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

/// Two-pass radix-partitioned `(u128, InlineNumAcc)` for `GROUP BY a, b` + `COUNT(*)` +
/// integer `SUM` / `AVG` when key columns are null-free and numeric agg columns fit in
/// `i32` (`I16` / `I32`).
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
                            let mut top: Vec<(u128, InlineNumAcc)> = Vec::with_capacity(k + 1);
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

/// Descriptor for composite `(1-2 int/extract-minute keys + 1 UTF-8 key)` `COUNT(*)`.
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

/// Fast 8-byte `i64` empty-string split for 1-int-key + 1-string-key (e.g. a user id and a search phrase).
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
            let mut dict_agg: DictCodeAgg<i64> = DictCodeAgg::new();
            let write_key = |k: &i64, b: &mut Vec<u8>| b.extend_from_slice(&k.to_le_bytes());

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
                    if let Err(e) =
                        dict_agg.flush(&hs, &mut key_buf, write_key, &mut nonempty_buckets)
                    {
                        err_ref.lock().unwrap().get_or_insert(e);
                        break;
                    }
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
                            // Late-materialize `i0` (e.g. a small engine id column): decode cheap LZ4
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
                                ref dg if dict_granule_all_empty(dg) => continue,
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
                                    dict,
                                    ..
                                }
                                | crate::format_v2::raw::RawGranule::Utf8Dict32 {
                                    valid: None,
                                    dict,
                                    ..
                                } => {
                                    let ec = dict.empty_code();
                                    for r in 0..g_rows {
                                        let code = s_raw.dict_code(r).unwrap_or(0);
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
                                        dict_agg.add(dict, v0, code);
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
                            // Non-empty dictionary strings aggregate on codes (no dictionary
                            // read per row); empty ones fall through to the run-length path.
                            if let Some((code, dict)) = dict_code_of(s_raw, r) {
                                if dict.empty_code() != Some(code) {
                                    let mut v0 = i0_raw.get_i64(r).unwrap_or(0);
                                    if i0_spec.2 {
                                        v0 = if v0 >= 0 {
                                            ((v0 as u64 / 60_000_000) % 60) as i64
                                        } else {
                                            v0.div_euclid(60_000_000).rem_euclid(60)
                                        };
                                    }
                                    dict_agg.add(dict, v0, code);
                                    return;
                                }
                            }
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
            if let Err(e) = dict_agg.flush(&hs, &mut key_buf, write_key, &mut nonempty_buckets) {
                err_ref.lock().unwrap().get_or_insert(e);
            }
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
                                    BinaryHeap::with_capacity(k + 1);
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
                                    BinaryHeap::with_capacity(k + 1);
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

/// Compact 16-byte RLE fast path (`(i64, i32/minute, str)` + `COUNT(*)`):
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
            let mut dict_agg: DictCodeAgg<(i64, i32)> = DictCodeAgg::new();
            let write_key = |k: &(i64, i32), b: &mut Vec<u8>| {
                b.extend_from_slice(&k.0.to_le_bytes());
                b.extend_from_slice(&k.1.to_le_bytes());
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
                    if let Err(e) =
                        dict_agg.flush(&hs, &mut key_buf, write_key, &mut nonempty_buckets)
                    {
                        err_ref.lock().unwrap().get_or_insert(e);
                        break;
                    }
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

                        // Direct raw-slice fast path: I64 + TsMicro(minute) + Utf8Plain!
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
                            if let Some((code, dict)) = dict_code_of(s_raw, r) {
                                if dict.empty_code() != Some(code) {
                                    dict_agg.add(dict, (v0, v1), code);
                                    return;
                                }
                            }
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
                                    BinaryHeap::with_capacity(k + 1);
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
                                    BinaryHeap::with_capacity(k + 1);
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

/// Fast empty-string split:
/// - When `str_col == ""` (the vast majority of rows for sparse search-phrase columns), scatters into 1024 L3-resident radix buckets!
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
            let mut dict_agg: DictCodeAgg<u128> = DictCodeAgg::new();
            let write_key = |k: &u128, b: &mut Vec<u8>| b.extend_from_slice(&k.to_le_bytes());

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
                    if let Err(e) =
                        dict_agg.flush(&hs, &mut key_buf, write_key, &mut nonempty_buckets)
                    {
                        err_ref.lock().unwrap().get_or_insert(e);
                        break;
                    }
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
                            if let Some((code, dict)) = dict_code_of(s_raw, r) {
                                if dict.empty_code() != Some(code) {
                                    dict_agg.add(dict, packed, code);
                                    return;
                                }
                            }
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
                                    BinaryHeap::with_capacity(k + 1);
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
                                    BinaryHeap::with_capacity(k + 1);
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

/// Single-column `REGEXP_REPLACE(col, ...)` + `AVG(octet_length(col))`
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

pub(super) struct HostBucket {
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

/// Fold one `(host, count, length sum, min input)` group into a thread's host buckets.
fn add_host_group(
    buckets: &mut [HostBucket],
    hs: &RandomState,
    has_min: bool,
    host: &[u8],
    count: u64,
    sum_len: u64,
    min: &[u8],
) {
    let h = hs.hash_one(host);
    let hb = &mut buckets[(h >> 56) as usize];
    let acc = hb.ab.get_or_insert_with(h, host, || InlineHostAcc {
        count: 0,
        sum_len: 0,
        min_off: 0,
        min_len: u32::MAX,
    });
    acc.count += count;
    acc.sum_len += sum_len;
    if has_min {
        let replace = acc.min_len == u32::MAX
            || min < &hb.min_arena[acc.min_off as usize..(acc.min_off + acc.min_len) as usize];
        if replace {
            acc.min_off = hb.min_arena.len() as u32;
            acc.min_len = min.len() as u32;
            hb.min_arena.extend_from_slice(min);
        }
    }
}

/// Length of the prefix of `s` that fixes its URL host under
/// [`CompiledRegexpReplace::UrlHost`]: the scheme and everything up to and including the
/// first `/` after it, when that `/` ends a non-empty host. Every string sharing this
/// prefix has the same host.
fn url_host_prefix_len(s: &[u8]) -> Option<usize> {
    let scheme = if s.starts_with(b"http://") {
        7
    } else if s.starts_with(b"https://") {
        8
    } else {
        return None;
    };
    let slash = memchr::memchr(b'/', &s[scheme..])?;
    (slash > 0).then_some(scheme + slash + 1)
}

/// `true` when every entry of a sorted dictionary block has the same URL host: its first
/// and last entries share a host-fixing prefix, so (sorted order) all entries between do.
pub(super) fn block_has_single_host(blk: &crate::format_v2::dict::DictBlock<'_>) -> bool {
    if blk.len() == 0 {
        return false;
    }
    let (first, last) = (blk.entry(0), blk.entry(blk.len() - 1));
    match (url_host_prefix_len(first), url_host_prefix_len(last)) {
        (Some(a), Some(b)) => a == b && first[..a] == last[..b],
        _ => false,
    }
}

/// `(rows, byte length sum)` of block `b` when the resident index alone proves that all
/// its entries share one URL host: the block's first key has a host-fixing prefix that the
/// next block's first key also starts with, so (sorted order) every entry in between
/// does. The empty string has no such prefix, so a block holding it never qualifies. The
/// last block (no successor key) never qualifies. Requires per-code counts.
pub(super) fn header_single_host_block(dict: &StringDictionary, b: usize) -> Option<(u64, u64)> {
    if b + 1 >= dict.num_blocks() {
        return None;
    }
    let first = dict.block_first_key(b);
    let n = url_host_prefix_len(first)?;
    if !dict.block_first_key(b + 1).starts_with(&first[..n]) {
        return None;
    }
    dict.block_summary(b).filter(|&(rows, _)| rows > 0)
}

/// Result of [`dict_host_buckets`]: per-thread host buckets, plus what a deferred `MIN`
/// needs when pass 2 skipped it.
pub(super) struct DictHostScan {
    pub(super) buckets: Vec<Vec<HostBucket>>,
    /// Set when `MIN(col)` was not tracked in pass 2: it is computed afterwards, only for
    /// the hosts that pass `HAVING`, by [`url_host_min_input`].
    pub(super) deferred_min: Option<DeferredHostMin>,
}

/// Sorted dictionaries and selected-code histograms for computing a deferred `MIN`.
pub(super) struct DeferredHostMin {
    dicts: Vec<Arc<StringDictionary>>,
    counts: super::dict_fast::CodeCounts,
}

/// Upper bound on dictionary lookups a deferred `MIN` may cost (surviving-host bound ×
/// scanned parts × 5 candidate ranges); above it pass 2 tracks `MIN` itself.
const DEFERRED_MIN_MAX_LOOKUPS: u64 = 1 << 16;

/// `true` when pass 2 should skip `MIN` and leave it to [`url_host_min_input`]: the
/// `HAVING` count floor bounds the number of surviving hosts (each needs at least `floor`
/// selected rows), so a few dictionary lookups per survivor beat copying and comparing a
/// minimum for every host.
fn defer_url_host_min(
    plan: &RegexpHostAggPlan,
    having: Option<HavingPred>,
    counts: &super::dict_fast::CodeCounts,
) -> bool {
    if !plan.has_min || !matches!(plan.compiled, CompiledRegexpReplace::UrlHost) {
        return false;
    }
    let floor = super::scan::having_min_count(having);
    if floor <= 1 {
        return false;
    }
    let live_parts = counts.per_part.iter().filter(|h| !h.is_empty()).count() as u64;
    let selected: u64 = counts
        .per_part
        .iter()
        .flat_map(|h| h.iter())
        .map(|&c| c as u64)
        .sum();
    (selected / floor).saturating_mul(live_parts.max(1) * 5) <= DEFERRED_MIN_MAX_LOOKUPS
}

/// First entry of a sorted dictionary at or after `prefix` that starts with `prefix` (equals
/// it when `exact`) and has a selected row, or `None`.
fn first_selected_with_prefix(
    cur: &mut DictBlockCursor<'_>,
    dict: &StringDictionary,
    counts: &[u32],
    prefix: &[u8],
    exact: bool,
) -> Result<Option<Vec<u8>>, String> {
    let start_block = dict.block_for_key(prefix).unwrap_or(0);
    for b in start_block..dict.num_blocks() {
        let blk = cur.block(b)?;
        let from = if b == start_block {
            blk.search(prefix).unwrap_or_else(|i| i)
        } else {
            0
        };
        let first = blk.first_code() as usize;
        for i in from..blk.len() {
            let e = blk.entry(i);
            if !e.starts_with(prefix) || (exact && e.len() != prefix.len()) {
                return Ok(None);
            }
            if counts.get(first + i).is_some_and(|&c| c > 0) {
                return Ok(Some(e.to_vec()));
            }
        }
    }
    Ok(None)
}

/// Exact `MIN(col)` over the selected rows whose [`url_host`] is `host`, from the sorted
/// dictionaries alone. Every input mapping to `host` either equals it (not a URL) or starts
/// with `http[s]://[www.]host/` (the pattern strips at most one `www.`), and each such
/// prefix fixes the host, so per part the minimum is the first selected entry of one of
/// these five sorted ranges ([`super::heavy_host::host_ranges`]).
///
/// [`url_host`]: super::group_by::url_host
fn url_host_min_input(dm: &DeferredHostMin, host: &[u8]) -> Result<Option<Vec<u8>>, String> {
    use super::group_by::url_host;
    let ranges = super::heavy_host::host_ranges(host);
    let mut best: Option<Vec<u8>> = None;
    let mut offer = |cand: Option<Vec<u8>>| {
        if let Some(c) = cand {
            debug_assert_eq!(url_host(&c), host);
            if best.as_ref().is_none_or(|b| c < *b) {
                best = Some(c);
            }
        }
    };
    for (dict, counts) in dm.dicts.iter().zip(&dm.counts.per_part) {
        if counts.is_empty() {
            continue;
        }
        let mut cur = DictBlockCursor::new(dict);
        // A prefix range (`Some(end)`) or the single entry equal to `start` (`None`).
        for (start, end) in &ranges {
            offer(first_selected_with_prefix(
                &mut cur,
                dict,
                counts,
                start,
                end.is_none(),
            )?);
        }
    }
    Ok(best)
}

/// Host aggregation on sorted dictionary columns: pass 1 counts codes (no dictionary
/// reads), pass 2 visits each `(part, dictionary block)` with selected rows once, in
/// parallel. Tasks are ordered by block first key and handed out as contiguous ranges, so
/// each worker sees a narrow alphabetical (hence host) range and keeps small tables.
/// Within a block, consecutive entries with the same host (adjacent because the dictionary
/// is sorted) are merged in registers before touching the hash table, and the first entry
/// of such a run is its minimum; a block whose entries all share one URL host is summed
/// from its offsets without evaluating the host per entry. Under a selective `HAVING`
/// floor, `MIN` is deferred (see [`defer_url_host_min`]). `None` when the column is not a
/// sorted dictionary in every part or the scan is too selective to pay for code counting.
#[allow(clippy::too_many_arguments)]
pub(super) fn dict_host_buckets(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    plan: &RegexpHostAggPlan,
    having: Option<HavingPred>,
    workers: usize,
    hasher_state: &RandomState,
) -> Result<Option<DictHostScan>, String> {
    use super::{dict_fast, group_by::url_host};
    let Some(dicts) = dict_fast::sorted_dicts(desc, plan.col)? else {
        return Ok(None);
    };
    if !dict_fast::worth_code_counting(chunks, &dicts) {
        return Ok(None);
    }
    let counts = dict_fast::count_codes(desc, filter, chunks, plan.col, &dicts, workers)?;
    let defer_min = defer_url_host_min(plan, having, &counts);
    let track_min = plan.has_min && !defer_min;
    let mut tasks: Vec<(usize, usize)> = (0..dicts.len())
        .filter(|&p| !counts.per_part[p].is_empty())
        .flat_map(|p| (0..dicts[p].num_blocks()).map(move |b| (p, b)))
        .filter(|&(p, b)| {
            let codes = dicts[p].block_codes(b);
            counts.per_part[p][codes.start as usize..codes.end as usize]
                .iter()
                .any(|&c| c > 0)
        })
        .collect();
    tasks.sort_by(|&(p, b), &(q, c)| dicts[p].block_first_key(b).cmp(dicts[q].block_first_key(c)));
    // A few contiguous ranges per worker: narrow host ranges, still dynamically balanced.
    let ranges: Vec<&[(usize, usize)]> = tasks
        .chunks(tasks.len().div_ceil(workers.max(1) * 4).max(1))
        .collect();
    let is_url_host = matches!(plan.compiled, CompiledRegexpReplace::UrlHost);
    let single_host_ok = is_url_host && !plan.char_len;
    let next = AtomicUsize::new(0);
    let results: Vec<Result<Vec<HostBucket>, String>> =
        crate::exec_v2::pool::run_parallel(workers.min(ranges.len()).max(1), |_| {
            let hs = hasher_state.clone();
            let mut buckets: Vec<HostBucket> =
                (0..NUM_BUCKETS).map(|_| HostBucket::new()).collect();
            let mut rx_scratch = Vec::new();
            // Host of the current run for regexes whose output may not borrow the input.
            let mut owned_host: Vec<u8> = Vec::new();
            let mut range_tasks: &[(usize, usize)] = &[];
            loop {
                let Some((&(p, b), rest)) = range_tasks.split_first() else {
                    let r = next.fetch_add(1, AtomOrd::Relaxed);
                    match ranges.get(r) {
                        Some(range) => {
                            range_tasks = range;
                            continue;
                        }
                        None => break,
                    }
                };
                range_tasks = rest;
                // Whole block from the `LDK3` header: no string or counts read at all.
                if single_host_ok && counts.from_dict[p] {
                    if let Some((rows, bytes)) = header_single_host_block(&dicts[p], b) {
                        let min = dicts[p].block_first_key(b);
                        add_host_group(
                            &mut buckets,
                            &hs,
                            track_min,
                            url_host(min),
                            rows,
                            bytes,
                            min,
                        );
                        continue;
                    }
                }
                let blk = dicts[p].load_block(b)?;
                let first = blk.first_code() as usize;
                let hist = &counts.per_part[p][first..first + blk.len()];
                if single_host_ok && block_has_single_host(&blk) {
                    let (mut c, mut sum, mut min_i) = (0u64, 0u64, None);
                    for (i, &cnt) in hist.iter().enumerate() {
                        if cnt > 0 {
                            let len = (blk.offset(i + 1) - blk.offset(i)) as u64;
                            c += cnt as u64;
                            sum += cnt as u64 * len;
                            min_i.get_or_insert(i);
                        }
                    }
                    if let Some(min_i) = min_i {
                        let min = blk.entry(min_i);
                        add_host_group(&mut buckets, &hs, track_min, url_host(min), c, sum, min);
                    }
                    continue;
                }
                // Current run: (count, length sum, local index of its first entry). The
                // run's host is `url_host(entry(first))` (borrowed from the block) for
                // `UrlHost`, else `owned_host`.
                let mut run: Option<(u64, u64, usize)> = None;
                // `UrlHost`: the current run's host, borrowed from the block.
                let mut run_host: &[u8] = &[];
                let flush =
                    |buckets: &mut [HostBucket], run: (u64, u64, usize), owned_host: &[u8]| {
                        let (c, sum, min_i) = run;
                        let min = blk.entry(min_i);
                        let host = if is_url_host {
                            url_host(min)
                        } else {
                            owned_host
                        };
                        add_host_group(buckets, &hs, track_min, host, c, sum, min);
                    };
                for (i, &cnt) in hist.iter().enumerate() {
                    if cnt == 0 {
                        continue;
                    }
                    let s = blk.entry(i);
                    let cnt = cnt as u64;
                    let len = if plan.char_len {
                        crate::exec_v2::utf8_char_len(s) as u64
                    } else {
                        s.len() as u64
                    };
                    // Only non-`UrlHost` regexes need the scratch buffer.
                    let general = (!is_url_host).then(|| plan.compiled.apply(s, &mut rx_scratch));
                    let same = match (run, general) {
                        (None, _) => false,
                        (Some(_), Some(h)) => h == owned_host.as_slice(),
                        (Some(_), None) => url_host(s) == run_host,
                    };
                    if same {
                        let r = run.as_mut().unwrap();
                        r.0 += cnt;
                        r.1 += cnt * len;
                        continue;
                    }
                    if let Some(r) = run {
                        flush(&mut buckets, r, &owned_host);
                    }
                    match general {
                        Some(h) => {
                            owned_host.clear();
                            owned_host.extend_from_slice(h);
                        }
                        None => run_host = url_host(s),
                    }
                    run = Some((cnt, cnt * len, i));
                }
                if let Some(r) = run {
                    flush(&mut buckets, r, &owned_host);
                }
            }
            Ok(buckets)
        });
    let buckets = results.into_iter().collect::<Result<Vec<_>, _>>()?;
    Ok(Some(DictHostScan {
        buckets,
        deferred_min: defer_min.then_some(DeferredHostMin { dicts, counts }),
    }))
}

/// Output row of one host group (`AVG` over `count` rows summing to `sum_len`).
fn host_output_row(
    outputs: &[GroupOutputItem],
    aggs: &[AggItem],
    host: &[u8],
    count: u64,
    sum_len: u64,
    min: Option<&[u8]>,
) -> Vec<KeyValue> {
    let text = |b: &[u8]| KeyValue::Utf8(String::from_utf8_lossy(b).into_owned());
    outputs
        .iter()
        .map(|o| match o.item_ref {
            GroupOutputRef::Key(_) => text(host),
            GroupOutputRef::Agg(ai) => match aggs[ai].kind {
                AggKind::CountStar => KeyValue::I64(count as i64),
                AggKind::AvgOctetLength(_) | AggKind::AvgCharLength(_) => {
                    KeyValue::F64(sum_len as f64 / count as f64)
                }
                AggKind::MinCol(_) => min.map_or(KeyValue::Null, text),
                _ => KeyValue::Null,
            },
        })
        .collect()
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

    // Fast fuse when filter is simply `col <> ''` (e.g. `WHERE Referer <> ''`), avoiding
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

    if let Some(groups) =
        super::heavy_host::heavy_host_groups(desc, filter, chunks, plan, having, workers)?
    {
        return Ok(groups
            .iter()
            .map(|g| host_output_row(outputs, aggs, &g.host, g.count, g.sum_len, g.min.as_deref()))
            .collect());
    }
    let dict_scan = dict_host_buckets(desc, filter, chunks, plan, having, workers, hasher_state)?;
    let mut deferred_min: Option<DeferredHostMin> = None;
    let thread_buckets: Vec<Vec<HostBucket>> = if let Some(scan) = dict_scan {
        deferred_min = scan.deferred_min;
        scan.buckets
    } else {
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
        })
    };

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
    let merge_err: Mutex<Option<String>> = Mutex::new(None);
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
                        let host = &merged.ab.arena[off as usize..(off + len) as usize];
                        let deferred = match deferred_min.as_ref() {
                            Some(dm) => match url_host_min_input(dm, host) {
                                Ok(m) => Some(m),
                                Err(e) => {
                                    merge_err.lock().unwrap().get_or_insert(e);
                                    continue;
                                }
                            },
                            None => None,
                        };
                        let min = match &deferred {
                            Some(m) => m.as_deref(),
                            None if acc.min_len == u32::MAX => None,
                            None => Some(
                                &merged.min_arena
                                    [acc.min_off as usize..(acc.min_off + acc.min_len) as usize],
                            ),
                        };
                        rows_out.push(host_output_row(
                            outputs,
                            aggs,
                            host,
                            acc.count,
                            acc.sum_len,
                            min,
                        ));
                    }
                }
                rows_out
            }
        });

    if let Some(e) = merge_err.into_inner().unwrap() {
        return Err(e);
    }
    Ok(bucket_rows.into_iter().flatten().collect())
}

/// Fast 1-pass AES-NI `ahash` + O(1) length/head/tail fingerprint (single read pass!).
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
/// `SELECT <utf8_col>, COUNT(*) GROUP BY <utf8_col> ORDER BY COUNT(*) DESC LIMIT K`.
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
                    BinaryHeap::with_capacity(k + 1);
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
    let mut global_top: BinaryHeap<Reverse<(u64, u64)>> = BinaryHeap::with_capacity(keep + 1);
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
/// `COUNT(*)`, `SUM`, `AVG` on integer columns.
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

/// Per-thread numeric accumulators of a small-integer group key: a dense array over the
/// key's zone-map range (no hashing per row), with a map for anything outside it.
struct KeyAccs {
    base: i64,
    dense: Vec<InlineNumAcc>,
    seen: Vec<bool>,
    sparse: HashMap<i32, InlineNumAcc, RandomState>,
}

/// Widest key range accumulated densely (entries per thread; e.g. `RegionID` spans ~131K).
const DENSE_KEY_RANGE: i64 = 1 << 18;
/// Bytes all threads' dense per-key arrays may use together.
const DENSE_KEY_BUDGET_BYTES: usize = 256 << 20;

/// Widest dense key range for `threads` per-thread arrays of `slot_bytes` per key:
/// [`DENSE_KEY_RANGE`] unless `threads * range * slot_bytes` would exceed
/// [`DENSE_KEY_BUDGET_BYTES`] (only on very wide hosts; 12-16 cores keep the full range).
fn dense_key_range(threads: usize, slot_bytes: usize) -> i64 {
    let fit = DENSE_KEY_BUDGET_BYTES / (threads.max(1) * slot_bytes.max(1));
    (fit as i64).min(DENSE_KEY_RANGE)
}

impl KeyAccs {
    /// Bytes per dense key (accumulator + `seen` flag).
    const SLOT_BYTES: usize = std::mem::size_of::<InlineNumAcc>() + 1;

    /// Dense over `bounds` (inclusive) when narrower than `max_range`, else hash-only.
    fn new(bounds: Option<(i64, i64)>, max_range: i64) -> Self {
        let (base, len) = match bounds {
            Some((lo, hi)) if hi >= lo && hi - lo < max_range => (lo, (hi - lo + 1) as usize),
            _ => (0, 0),
        };
        Self {
            base,
            dense: vec![InlineNumAcc::default(); len],
            seen: vec![false; len],
            sparse: HashMap::with_hasher(RandomState::with_seeds(1, 2, 3, 4)),
        }
    }

    #[inline]
    fn get(&mut self, k: i32) -> &mut InlineNumAcc {
        let i = (k as i64).wrapping_sub(self.base) as u64 as usize;
        match self.dense.get_mut(i) {
            Some(acc) => {
                self.seen[i] = true;
                acc
            }
            None => self.sparse.entry(k).or_default(),
        }
    }

    fn into_entries(self) -> impl Iterator<Item = (i32, InlineNumAcc)> {
        let base = self.base;
        let seen = self.seen;
        self.dense
            .into_iter()
            .enumerate()
            .filter(move |&(i, _)| seen[i])
            .map(move |(i, acc)| ((base + i as i64) as i32, acc))
            .chain(self.sparse)
    }
}

/// Inclusive `[min, max]` of a NULL-free fixed-width column over all parts' zone maps.
fn zone_map_bounds(desc: &V2TableDesc, col: usize) -> Result<Option<(i64, i64)>, String> {
    let mut bounds: Option<(i64, i64)> = None;
    for part in &desc.parts {
        let crate::format_v2::index::ColumnZoneMaps::Fixed(zms) = part.zone_maps(col)? else {
            return Ok(None);
        };
        for z in zms {
            let (lo, hi) = bounds.get_or_insert((z.min_i64(), z.max_i64()));
            *lo = (*lo).min(z.min_i64());
            *hi = (*hi).max(z.max_i64());
        }
    }
    Ok(bounds)
}

/// `GROUP BY small_int` + `COUNT(DISTINCT int)` + inline numeric aggs: distinct
/// `(key, value)` pairs are radix-partitioned into 256 buckets, then deduplicated per bucket
/// with cache-resident flat sets.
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
    let need_nums = plan.agg_kind_map.iter().any(|&k| k != 1) || having.is_some();
    let key_bounds = zone_map_bounds(desc, plan.key_col)?;

    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let dense_range = dense_key_range(thread_count, KeyAccs::SLOT_BYTES);
    let first_err: Mutex<Option<String>> = Mutex::new(None);
    let key_col = plan.key_col;
    let dist_col = plan.dist_col;
    let slot0_col = plan.num_slots.first().map(|&(c, _)| c);
    let slot1_col = plan.num_slots.get(1).map(|&(c, _)| c);

    let thread_res: Vec<(Vec<Vec<PairKey>>, KeyAccs)> =
        crate::exec_v2::pool::run_parallel(thread_count, |_| {
            let parts = &desc.parts;
            let err_ref = &first_err;
            let next_ref = &next_chunk;
            {
                let mut buckets: Vec<Vec<PairKey>> = (0..NUM_BUCKETS).map(|_| Vec::new()).collect();
                let mut nums = KeyAccs::new(key_bounds, dense_range);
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
                                        let pair = PairKey(dv, k);
                                        buckets[radix_256(pair.bits())].push(pair);
                                    }
                                } else if !need_nums {
                                    nums.get(k);
                                }
                                if need_nums {
                                    let acc = nums.get(k);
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

    let mut thread_buckets = Vec::with_capacity(thread_res.len());
    let mut merged_nums: HashMap<i32, InlineNumAcc, RandomState> =
        HashMap::with_hasher(RandomState::with_seeds(1, 2, 3, 4));
    for (tb, tnums) in thread_res {
        thread_buckets.push(tb);
        for (k, acc) in tnums.into_entries() {
            merge_num_acc(merged_nums.entry(k).or_default(), &acc);
        }
    }
    let mut distinct_map = pair_distincts(thread_buckets, workers);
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
        let acc = merged_nums.get(&k).copied().unwrap_or_default();
        if !passes_having(having, acc.count as u64) {
            continue;
        }
        let dcnt = distinct_map.get(&k).copied().unwrap_or(0);
        rows_out.push(distinct_num_row(plan, col_types, outputs, k, &acc, dcnt));
    }

    Ok(rows_out)
}

#[inline]
fn merge_num_acc(dst: &mut InlineNumAcc, acc: &InlineNumAcc) {
    dst.count += acc.count;
    dst.s0 += acc.s0;
    dst.c0 += acc.c0;
    dst.s1 += acc.s1;
    dst.c1 += acc.c1;
}

/// Distinct values per group key from per-thread radix buckets of `(value, key)` pairs:
/// each pair lives in one bucket, so a pair's first sighting in its bucket is one more
/// distinct value of its key.
fn pair_distincts(
    thread_buckets: Vec<Vec<Vec<PairKey>>>,
    workers: usize,
) -> HashMap<i32, u64, RandomState> {
    let mut per_bucket: Vec<Vec<Vec<PairKey>>> = (0..NUM_BUCKETS)
        .map(|_| Vec::with_capacity(thread_buckets.len()))
        .collect();
    for tb in thread_buckets {
        for (b, v) in tb.into_iter().enumerate() {
            if !v.is_empty() {
                per_bucket[b].push(v);
            }
        }
    }
    let bucket_slots: Vec<Mutex<Option<Vec<Vec<PairKey>>>>> = per_bucket
        .into_iter()
        .map(|v| Mutex::new(Some(v)))
        .collect();
    let next_b = AtomicUsize::new(0);
    let bucket_distincts: Vec<FlatI64CountMap> =
        crate::exec_v2::pool::run_parallel(workers.clamp(1, NUM_BUCKETS), |_| {
            let mut distinct = FlatI64CountMap::default();
            loop {
                let b = next_b.fetch_add(1, AtomOrd::Relaxed);
                if b >= NUM_BUCKETS {
                    break;
                }
                let vecs = bucket_slots[b].lock().unwrap().take().unwrap_or_default();
                for_each_marking_first(&vecs, |PairKey(_, k), first| {
                    if first {
                        distinct.add(k as i64, 1);
                    }
                });
            }
            distinct
        });
    let mut distinct_map: HashMap<i32, u64, RandomState> =
        HashMap::with_hasher(RandomState::with_seeds(1, 2, 3, 4));
    for bd in bucket_distincts {
        for (k, dcnt) in bd.iter() {
            *distinct_map.entry(k as i32).or_insert(0) += dcnt;
        }
    }
    distinct_map
}

/// One output row of [`run_i32_distinct_num`].
fn distinct_num_row(
    plan: &I32DistinctNumPlan,
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
    k: i32,
    acc: &InlineNumAcc,
    dcnt: u64,
) -> Vec<KeyValue> {
    let key_kv = i64_to_typed_kv(Some(k as i64), col_types[plan.key_col], 0);
    let num = |c: u32, s: i64, is_avg: bool| {
        if c == 0 {
            KeyValue::Null
        } else if is_avg {
            KeyValue::F64(s as f64 / c as f64)
        } else {
            KeyValue::I64(s)
        }
    };
    outputs
        .iter()
        .map(|o| match o.item_ref {
            GroupOutputRef::Key(_) => key_kv.clone(),
            GroupOutputRef::Agg(ai) => match plan.agg_kind_map[ai] {
                0 => KeyValue::I64(acc.count as i64),
                1 => KeyValue::I64(dcnt as i64),
                2 => num(acc.c0, acc.s0, plan.num_slots[0].1),
                3 => num(acc.c1, acc.s1, plan.num_slots[1].1),
                _ => KeyValue::Null,
            },
        })
        .collect()
}

/// Radix buckets of [`count_i64_key_buckets`] (few enough to stay TLB friendly).
const KEY_BUCKETS: usize = 256;
/// Exact row count of every value of an integer column, radix-partitioned.
struct KeyCounts {
    /// Bucket `radix_256(v)` holds `v -> rows`.
    buckets: Vec<FlatI64CountMap>,
    /// Selected rows where the column is NULL.
    nulls: u64,
}

/// `f(value)` (`None` = NULL) for the selected rows of an integer granule (the generic
/// path: NULL-free fixed-width granules with every row selected use [`scatter_runs`]).
#[inline]
fn for_each_key(
    raw: &RawGranule<'_>,
    sel: &Selection,
    rows: usize,
    mut f: impl FnMut(Option<i64>),
) {
    match sel {
        Selection::All => (0..rows).for_each(|r| f(raw.get_i64(r))),
        Selection::Rows(rs) => rs.iter().for_each(|&r| f(raw.get_i64(r as usize))),
        Selection::None => {}
    }
}

/// Push `(value, rows)` runs of adjacent equal values of a NULL-free fixed-width granule.
#[inline(always)]
fn scatter_runs<const W: usize>(
    chunks: &[[u8; W]],
    decode: impl Fn([u8; W]) -> i64,
    map: &impl Fn(i64) -> i64,
    buckets: &mut [Vec<(i64, u32)>],
) {
    let mut it = chunks.iter();
    let Some(&first) = it.next() else {
        return;
    };
    let (mut pv, mut n) = (map(decode(first)), 1u32);
    for &b in it {
        let v = map(decode(b));
        if v == pv {
            n += 1;
        } else {
            buckets[radix_256(pv as u64)].push((pv, n));
            (pv, n) = (v, 1);
        }
    }
    buckets[radix_256(pv as u64)].push((pv, n));
}

/// Exact `map(value) -> rows` of integer column `col` over the rows passing `filter`.
fn count_i64_key_buckets(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    col: usize,
    workers: usize,
    map: impl Fn(i64) -> i64 + Sync,
) -> Result<KeyCounts, String> {
    struct Scatter {
        buckets: Vec<Vec<(i64, u32)>>,
        nulls: u64,
    }
    // Reserve each thread's share of runs up front (assuming about two rows per run) so
    // the scatter vectors do not regrow and copy while scanning. Total upfront reserve
    // across all threads is bounded by effective RAM (1/16, clamped to 64 MiB..1 GiB) so
    // small containers and very large tables never OOM; filtered scans reserve nothing.
    let scanned_rows: usize = chunks
        .iter()
        .map(|(p, gs)| {
            let meta = desc.parts[*p].meta();
            gs.iter().map(|&g| meta.granule_row_count(g)).sum::<usize>()
        })
        .sum();
    let threads = workers.min(chunks.len()).max(1);
    let reserve = if filter.is_some() {
        0
    } else {
        let ram = crate::format_v2::block_cache::effective_ram_bytes();
        let max_scatter_bytes = ram
            .map_or(64 << 20, |r| (r / 16).min(usize::MAX as u64) as usize)
            .clamp(64 << 20, 1024 << 20);
        let denom = threads
            .saturating_mul(KEY_BUCKETS)
            .saturating_mul(std::mem::size_of::<(i64, u32)>())
            .max(1);
        let max_reserve = max_scatter_bytes / denom;
        (scanned_rows / (threads * KEY_BUCKETS) / 2).min(max_reserve)
    };
    let per_thread = super::scan::scan_chunks(
        desc,
        filter,
        chunks,
        workers,
        || Scatter {
            buckets: (0..KEY_BUCKETS)
                .map(|_| Vec::with_capacity(reserve))
                .collect(),
            nulls: 0,
        },
        |st, _, part, g, pool, preds| {
            let rows = part.meta().granule_row_count(g);
            let sel = super::scan::selection(part, pool, g, rows, preds)?;
            if sel.is_empty() {
                return Ok(());
            }
            let raw = decode_col(part, &mut pool.cursors, col, g, rows)?;
            let Scatter { buckets, nulls } = st;
            // Adjacent equal values collapse into one run (granules are at most 8,192 rows).
            match (&raw, &sel) {
                (
                    RawGranule::I64 {
                        valid: None, bytes, ..
                    }
                    | RawGranule::TsMicro {
                        valid: None, bytes, ..
                    },
                    Selection::All,
                ) => {
                    scatter_runs(
                        &bytes.as_chunks::<8>().0[..rows],
                        i64::from_le_bytes,
                        &map,
                        buckets,
                    );
                    return Ok(());
                }
                (
                    RawGranule::I32 {
                        valid: None, bytes, ..
                    },
                    Selection::All,
                ) => {
                    scatter_runs(
                        &bytes.as_chunks::<4>().0[..rows],
                        |b| i32::from_le_bytes(b) as i64,
                        &map,
                        buckets,
                    );
                    return Ok(());
                }
                _ => {}
            }
            let mut run: Option<(i64, u32)> = None;
            for_each_key(&raw, &sel, rows, |v| match v {
                Some(v) => {
                    let v = map(v);
                    match &mut run {
                        Some((pv, n)) if *pv == v => *n += 1,
                        _ => {
                            if let Some((pv, n)) = run.replace((v, 1)) {
                                buckets[radix_256(pv as u64)].push((pv, n));
                            }
                        }
                    }
                }
                None => *nulls += 1,
            });
            if let Some((pv, n)) = run {
                buckets[radix_256(pv as u64)].push((pv, n));
            }
            Ok(())
        },
    )?;
    let mut nulls = 0;
    let mut per_bucket: Vec<Vec<Vec<(i64, u32)>>> = (0..KEY_BUCKETS).map(|_| Vec::new()).collect();
    for t in per_thread {
        nulls += t.nulls;
        for (b, v) in t.buckets.into_iter().enumerate() {
            if !v.is_empty() {
                per_bucket[b].push(v);
            }
        }
    }
    let buckets = super::scan::par_map(&per_bucket, workers, |vecs| {
        let runs: usize = vecs.iter().map(Vec::len).sum();
        // Runs repeat keys, so start smaller and let the table grow if needed.
        let mut m = FlatI64CountMap::with_capacity(runs / 4);
        for v in vecs {
            m.add_each(v, |(v, n)| (v, n as u64));
        }
        Ok(m)
    })?;
    Ok(KeyCounts { buckets, nulls })
}

/// `i64` `COUNT(*)` top-K (`GROUP BY id ORDER BY COUNT(*) DESC LIMIT k`, or
/// `GROUP BY ip, ip - 1, ...`): exact per-key counts from
/// [`count_i64_key_buckets`] (run-collapsed,
/// 256 radix buckets, flat tables), then a top-K per bucket in parallel.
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
    let counts = count_i64_key_buckets(desc, filter, chunks, col, workers, |v| {
        if is_trunc_min {
            v.saturating_sub(v.rem_euclid(60_000_000))
        } else {
            v
        }
    })?;
    let tops = super::scan::par_map(&counts.buckets, workers, |m| {
        // Every key is validated, as it would be when its row is projected.
        if !add_consts.is_empty() {
            for (v, _) in m.iter() {
                crate::exec_v2::group_by::validate_col_add_const(v, &add_consts)?;
            }
        }
        Ok(super::scan::top_k(
            m.iter()
                .filter(|&(_, n)| passes_having(having, n))
                .map(|(v, n)| (n, v)),
            k,
            1,
        ))
    })?;
    let mut all_rows = Vec::with_capacity(k + 1);
    for (cnt, key) in super::scan::top_k(tops.into_iter().flatten(), k, 1) {
        all_rows.push(crate::exec_v2::group_by::build_i64_output_row(
            Some(key),
            cnt,
            col,
            group_keys,
            col_types,
            outputs,
        )?);
    }
    if counts.nulls > 0 && passes_having(having, counts.nulls) {
        all_rows.push(crate::exec_v2::group_by::build_i64_output_row(
            None,
            counts.nulls,
            col,
            group_keys,
            col_types,
            outputs,
        )?);
    }
    Ok(all_rows)
}

/// Exact `key_col` values with at least `min_cnt` rows in the granules of `chunks`
/// (filter ignored: a superset of the keys that can pass `HAVING`), ascending, from a
/// scan of `key_col` alone.
fn scan_keys_at_least(
    desc: &V2TableDesc,
    chunks: &[(usize, Vec<usize>)],
    key_col: usize,
    min_cnt: u64,
    workers: usize,
) -> Result<Vec<i32>, String> {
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
    qual_sorted.sort_unstable();
    Ok(qual_sorted)
}

/// [`scan_keys_at_least`] from a single part's integer dictionary of `key_col`: values
/// whose stored row count is at least `min_cnt`, reading only the count blocks whose
/// largest count reaches it. `None` (caller scans) unless the table has exactly one part
/// and it stores `key_col` as an integer dictionary.
fn int_dict_keys_at_least(
    desc: &V2TableDesc,
    key_col: usize,
    min_cnt: u64,
) -> Result<Option<Vec<i32>>, String> {
    let [part] = desc.parts.as_slice() else {
        return Ok(None);
    };
    let Some(d) = part.int_dict(key_col)? else {
        return Ok(None);
    };
    let mut out = Vec::new();
    for b in 0..d.num_blocks() {
        use crate::format_v2::code_stats::CodeStatsView;
        if d.block_max_count(b).is_some_and(|m| (m as u64) < min_cnt) {
            continue;
        }
        let codes = d.block_codes(b);
        for (i, n) in d.block_counts(b)?.iter().enumerate() {
            if n as u64 >= min_cnt {
                let v = d.value_unpinned(codes.start + i as u32)?;
                out.push(i32::try_from(v).map_err(|_| "integer key out of i32 range")?);
            }
        }
    }
    Ok(Some(out))
}

/// Plan for `GROUP BY single_i32_col` with `COUNT(*)` + `AVG(length(str_col))`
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
/// (`SELECT k, AVG(length(s)), COUNT(*) FROM t WHERE s <> '' GROUP BY k`).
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

    // 2-stage HAVING COUNT(*) > N zone-map pushdown (e.g. `HAVING COUNT(*) > 100000`):
    // Stage 1 scans ONLY the compact 4-byte `key_col` (~30ms) to find the exact qualifying
    // keys, then prunes ~85% of heavy `str_col` (`URL`) granules via `key_col`'s `.mm` zone maps!
    let having_min_count: Option<u64> = match having {
        Some(HavingPred::CountStarGt(n)) if n >= 10_000 => Some(n.saturating_add(1)),
        Some(HavingPred::CountStarGtEq(n)) if n >= 10_000 => Some(n),
        _ => None,
    };
    let mut pruned_chunks_owned: Option<Vec<(usize, Vec<usize>)>> = None;
    let mut qualifying_keys: Option<hashbrown::HashSet<i32, RandomState>> = None;
    if let Some(min_cnt) = having_min_count {
        let qual_sorted = match int_dict_keys_at_least(desc, key_col, min_cnt)? {
            Some(q) => q,
            None => scan_keys_at_least(desc, chunks, key_col, min_cnt, workers)?,
        };
        if qual_sorted.is_empty() {
            return Ok(Vec::new());
        }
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
                        // Per-granule length sums (`.lmm`): a constant-key granule whose rows
                        // are all selected needs no `.lbin` read at all.
                        let len_zm = part.len_zone_maps(str_col)?;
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
                                let zm = len_zm.and_then(|z| z.get(g));
                                if let (Some(ck), Some(z), Selection::All) = (const_key, zm, &sel) {
                                    if qkeys_ref.is_some_and(|qs| !qs.contains(&ck)) {
                                        continue;
                                    }
                                    // COUNT(*) counts every selected row (NULL `str_col`
                                    // included) unless fused `<> ''` keeps non-empty ones;
                                    // AVG counts non-NULL lengths (empty ones add 0).
                                    let non_null = (g_rows as u64)
                                        .checked_sub(z.null_count as u64)
                                        .ok_or("corrupt .lmm null count")?;
                                    let (cnt, ncnt) = if fused_nonempty_filter {
                                        (z.non_empty_count as u64, z.non_empty_count as u64)
                                    } else {
                                        (g_rows as u64, non_null)
                                    };
                                    let slen = if plan.char_len {
                                        z.sum_char_len
                                    } else {
                                        z.sum_byte_len
                                    };
                                    if cnt > 0 {
                                        let e = map.entry(ck).or_insert((0, 0, 0));
                                        e.0 += cnt;
                                        e.1 += slen;
                                        e.2 += ncnt;
                                    }
                                    continue;
                                }
                                let lslice = lcur.read_granule_bytes(lmarks, g)?;
                                let lr =
                                    crate::format_v2::raw::RawLenGranule::decode(g_rows, lslice)?;
                                // Char lengths are always present; byte lengths
                                // (`octet_length`) when ASCII or written with them.
                                let char_len = plan.char_len;
                                if char_len || lr.has_byte_lens() {
                                    if let Some(ck) = const_key {
                                        if qkeys_ref.is_some_and(|qs| !qs.contains(&ck)) {
                                            continue;
                                        }
                                        let (mut cnt, mut slen, mut ncnt) = (0u64, 0u64, 0u64);
                                        let mut acc_row = |r: usize| match lr.get_len(r, char_len) {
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
                                    let mut step_len = |r: usize| match lr.get_len(r, char_len) {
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
        exec_v2::{test_util::TestTable, try_execute_native},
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

    #[test]
    fn url_host_prefix_fixes_the_host() {
        use super::{url_host_prefix_len, CompiledRegexpReplace};
        let rx = CompiledRegexpReplace::UrlHost;
        let host = |s: &str| {
            let mut scratch = Vec::new();
            rx.apply(s.as_bytes(), &mut scratch).to_vec()
        };
        let cases = [
            ("http://a.ru/x", Some(12)),
            ("https://www.a.ru/", Some(17)),
            ("http://www./q", Some(12)),
            ("http:///q", None),
            ("http://www.", None),
            ("ftp://a/", None),
            ("https://a", None),
        ];
        for (s, want) in cases {
            assert_eq!(url_host_prefix_len(s.as_bytes()), want, "{s}");
            // Every extension of a host-fixing prefix keeps the host.
            if let Some(n) = want {
                for tail in ["", "z", "/x/y", "\nq", "www.b/"] {
                    let ext = format!("{}{tail}", &s[..n]);
                    assert_eq!(host(&ext), host(s), "{ext}");
                }
            }
        }
    }

    #[test]
    fn dict_host_buckets_single_host_blocks_match_brute_force() {
        use std::collections::HashMap;

        use crate::exec_v2::test_util::{Col, TestTable};

        // Whole dictionary blocks of one host, hosts straddling blocks, and odd URLs.
        let mut parts = Vec::new();
        for p in 0..3usize {
            let mut urls = Vec::new();
            // Each URL repeats ~4 times so code counting pays off.
            for (h, n) in [
                ("big.ru", 80_000usize),
                ("www.mid.com", 20_000),
                ("tiny.org", 120),
            ] {
                for i in 0..n {
                    let v = (i * 7 + p) % (n / 4);
                    let scheme = if v % 3 == 0 { "https" } else { "http" };
                    urls.push(format!("{scheme}://{h}/page/{v:05}/{}", "x".repeat(v % 5)));
                }
            }
            for odd in [
                "http:///nohost",
                "https://www./w",
                "http://www.",
                "plain",
                "",
                "http://nl/a\nb",
            ] {
                urls.push(odd.to_string());
            }
            parts.push(vec![Col::Str(urls)]);
        }
        let t = TestTable::new(&["u"], parts.clone());
        let dicts = crate::exec_v2::dict_fast::sorted_dicts(&t.desc, 0)
            .unwrap()
            .unwrap();
        let chunks = crate::exec_v2::build_pruned_chunks(&t.desc.parts, None, 4).unwrap();
        assert!(crate::exec_v2::dict_fast::worth_code_counting(
            &chunks, &dicts
        ));
        let single = (0..dicts[0].num_blocks())
            .filter(|&b| super::block_has_single_host(&dicts[0].load_block(b).unwrap()))
            .count();
        assert!(single >= 1 && single < dicts[0].num_blocks(), "{single}");
        let rx = regex::bytes::Regex::new(r"(?s)^https?://(?:www\.)?([^/]+)/.*$").unwrap();
        let mut want: HashMap<String, (u64, u64, String)> = HashMap::new();
        for part in &parts {
            let Col::Str(urls) = &part[0] else {
                unreachable!()
            };
            for u in urls.iter().filter(|u| !u.is_empty()) {
                let host =
                    String::from_utf8(rx.replace(u.as_bytes(), &b"$1"[..]).into_owned()).unwrap();
                let e = want.entry(host).or_insert((0, 0, u.clone()));
                e.0 += 1;
                e.1 += u.len() as u64;
                if u < &e.2 {
                    e.2 = u.clone();
                }
            }
        }
        for workers in [1, 3, 8] {
            let got = t.run(
                "SELECT REGEXP_REPLACE(u, '(?s)^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS k, \
                 AVG(octet_length(u)) AS l, COUNT(*) AS c, MIN(u) AS mn FROM t WHERE u <> '' GROUP BY k",
                workers,
            );
            assert_eq!(got.len(), want.len());
            for r in &got {
                let k = r["k"].as_str().unwrap();
                let (c, bytes, mn) = &want[k];
                assert_eq!(r["c"].as_u64().unwrap(), *c, "{k}");
                assert!(
                    (r["l"].as_f64().unwrap() - *bytes as f64 / *c as f64).abs() < 1e-9,
                    "{k}"
                );
                assert_eq!(r["mn"].as_str().unwrap(), mn, "{k}");
            }
        }
    }

    #[test]
    fn deferred_url_host_min_matches_brute_force() {
        use std::collections::HashMap;

        use ahash::RandomState;

        use crate::exec_v2::{
            plan::{AggItem, AggKind, GroupKeyExpr, HavingPred},
            test_util::{Col, Rng, TestTable},
        };

        // Hosts whose inputs exercise every prefix form: `www.` stripped once
        // (`www.www.foo.com` -> `www.foo.com`), the bare `www.` host, inputs that are not
        // URLs (passed through, some containing `/`), and per-part minimums that the
        // filter removes (`k = 0` rows carry the smallest URL of each host).
        let forms: [&[&str]; 6] = [
            &[
                "http://foo.com/",
                "https://www.foo.com/",
                "http://www.foo.com/",
            ],
            &["http://www.www.foo.com/", "https://www.www.foo.com/"],
            &["http://www./", "https://www./"],
            &["plain", "plain/x"],
            &["http://www.", "https://nohost"],
            &["http://a.b/", "https://www.a.b/", "http://www.www.a.b/"],
        ];
        let mut rng = Rng(7);
        let mut parts = Vec::new();
        for p in 0..3usize {
            let (mut us, mut ks) = (Vec::new(), Vec::new());
            for (fi, f) in forms.iter().enumerate() {
                let n = 3_000 + 1_000 * fi;
                for i in 0..n {
                    let base = f[(i + p) % f.len()];
                    let tail = if base.ends_with('/') {
                        format!("p{}", rng.below(50))
                    } else {
                        String::new()
                    };
                    us.push(format!("{base}{tail}"));
                    ks.push(1 + (i % 3) as i32);
                }
                // The smallest input of each form, filtered out in this part only.
                us.push(f.iter().min().unwrap().to_string());
                ks.push(0);
            }
            us.push(String::new());
            ks.push(1);
            parts.push(vec![Col::Str(us), Col::I32(ks)]);
        }
        let t = TestTable::new(&["u", "k"], parts.clone());
        let rx = regex::bytes::Regex::new(r"(?s)^https?://(?:www\.)?([^/]+)/.*$").unwrap();
        let mut want: HashMap<String, (u64, String)> = HashMap::new();
        for part in &parts {
            let (Col::Str(us), Col::I32(ks)) = (&part[0], &part[1]) else {
                unreachable!()
            };
            for (u, &k) in us.iter().zip(ks) {
                if u.is_empty() || k <= 0 {
                    continue;
                }
                let host =
                    String::from_utf8(rx.replace(u.as_bytes(), &b"$1"[..]).into_owned()).unwrap();
                let e = want.entry(host).or_insert((0, u.clone()));
                e.0 += 1;
                if u < &e.1 {
                    e.1 = u.clone();
                }
            }
        }
        assert!(want.contains_key("www.foo.com") && want.contains_key("www."));

        // The deferred path is actually taken for this floor.
        let plan = super::detect_regexp_host_agg(
            &[GroupKeyExpr::RegexpReplace {
                col: 0,
                pattern: r"^https?://(?:www\.)?([^/]+)/.*$".into(),
                replacement: r"\1".into(),
            }],
            &[AggItem {
                kind: AggKind::MinCol(0),
                output_name: "m".into(),
            }],
        )
        .unwrap();
        let chunks = crate::exec_v2::build_pruned_chunks(&t.desc.parts, None, 4).unwrap();
        let hs = RandomState::with_seeds(1, 2, 3, 4);
        let scan = super::dict_host_buckets(
            &t.desc,
            None,
            &chunks,
            &plan,
            Some(HavingPred::CountStarGt(100)),
            4,
            &hs,
        )
        .unwrap()
        .unwrap();
        assert!(scan.deferred_min.is_some());
        let dm = scan.deferred_min.as_ref().unwrap();
        assert_eq!(super::url_host_min_input(dm, b"nope.org").unwrap(), None);

        for having in [0u64, 100, 9_000] {
            for workers in [1, 4] {
                let got = t.run(
                    &format!(
                        "SELECT REGEXP_REPLACE(u, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS h, \
                         COUNT(*) AS c, MIN(u) AS mn FROM t WHERE u <> '' AND k > 0 \
                         GROUP BY h HAVING COUNT(*) > {having}"
                    ),
                    workers,
                );
                let expected = want.iter().filter(|(_, v)| v.0 > having).count();
                assert_eq!(got.len(), expected, "having {having}");
                for r in &got {
                    let h = r["h"].as_str().unwrap();
                    let (c, mn) = &want[h];
                    assert_eq!(r["c"].as_u64().unwrap(), *c, "{h}");
                    assert_eq!(r["mn"].as_str().unwrap(), mn, "{h}");
                }
            }
        }
    }

    #[test]
    fn i32_distinct_num_dense_and_sparse_keys_match_brute_force() {
        use std::collections::{HashMap, HashSet};

        use crate::exec_v2::test_util::{assert_topk, Col, Rng, TestTable};

        // `r` (narrow range: dense accumulators), `w` (wide range: hash), `u` repeats in
        // runs so adjacent `(key, u)` pairs collapse, `a` summed.
        let mut rng = Rng(21);
        let mut rows = Vec::new();
        let mut parts = Vec::new();
        for _ in 0..3 {
            let (mut r, mut w, mut u, mut a) = (vec![], vec![], vec![], vec![]);
            let mut user = 0i64;
            for i in 0..30_000 {
                if i % 4 == 0 {
                    user = rng.below(2_000) as i64;
                }
                let region = (rng.below(300) as i32) - 50;
                let wide = rng.below(5) as i32 * 1_000_000;
                let adv = rng.below(3) as i16;
                rows.push((region, wide, user, adv));
                r.push(region);
                w.push(wide);
                u.push(user);
                a.push(adv);
            }
            parts.push(vec![Col::I32(r), Col::I32(w), Col::I64(u), Col::I16(a)]);
        }
        let t = TestTable::new(&["r", "w", "u", "a"], parts);
        for (key, pick) in [("r", 0usize), ("w", 1)] {
            let mut want: HashMap<i64, (HashSet<i64>, u64, i64)> = HashMap::new();
            for &(r, w, u, a) in &rows {
                let k = if pick == 0 { r } else { w } as i64;
                let e = want.entry(k).or_default();
                e.0.insert(u);
                e.1 += 1;
                e.2 += a as i64;
            }
            for workers in [1, 4] {
                let got = t.run(
                    &format!("SELECT {key}, COUNT(DISTINCT u) AS d FROM t GROUP BY {key} ORDER BY d DESC LIMIT 10"),
                    workers,
                );
                let d: HashMap<i64, u64> =
                    want.iter().map(|(k, v)| (*k, v.0.len() as u64)).collect();
                assert_topk(&got, &d, 10, "d", |r| r[key].as_i64().unwrap());
                let got = t.run(
                    &format!(
                        "SELECT {key}, SUM(a) AS s, COUNT(*) AS c, COUNT(DISTINCT u) AS d FROM t \
                         GROUP BY {key} ORDER BY c DESC LIMIT 10"
                    ),
                    workers,
                );
                let c: HashMap<i64, u64> = want.iter().map(|(k, v)| (*k, v.1)).collect();
                assert_topk(&got, &c, 10, "c", |r| r[key].as_i64().unwrap());
                for r in &got {
                    let e = &want[&r[key].as_i64().unwrap()];
                    assert_eq!(r["s"].as_i64().unwrap(), e.2);
                    assert_eq!(r["d"].as_u64().unwrap(), e.0.len() as u64);
                }
            }
        }
    }

    /// Rows `(key, user, adv, width)` split over `parts` parts.
    fn distinct_topk_table(rows: &[(i32, i64, i16, i16)], parts: usize) -> TestTable {
        use crate::exec_v2::test_util::Col;
        let per = rows.len().div_ceil(parts);
        let cols = rows
            .chunks(per)
            .map(|ch| {
                vec![
                    Col::I32(ch.iter().map(|r| r.0).collect()),
                    Col::I64(ch.iter().map(|r| r.1).collect()),
                    Col::I16(ch.iter().map(|r| r.2).collect()),
                    Col::I16(ch.iter().map(|r| r.3).collect()),
                ]
            })
            .collect();
        TestTable::new(&["r", "u", "a", "w"], cols)
    }

    /// Brute-force `(count, distinct users, sum(a), sum(w))` per key.
    fn distinct_topk_brute(
        rows: &[(i32, i64, i16, i16)],
    ) -> std::collections::HashMap<i64, (u64, u64, i64, i64)> {
        let mut m: std::collections::HashMap<i64, (u64, std::collections::HashSet<i64>, i64, i64)> =
            Default::default();
        for &(r, u, a, w) in rows {
            let e = m.entry(r as i64).or_default();
            e.0 += 1;
            e.1.insert(u);
            e.2 += a as i64;
            e.3 += w as i64;
        }
        m.into_iter()
            .map(|(k, (c, us, a, w))| (k, (c, us.len() as u64, a, w)))
            .collect()
    }

    fn check_distinct_topk(t: &TestTable, rows: &[(i32, i64, i16, i16)]) {
        use std::collections::HashMap;

        use crate::exec_v2::test_util::assert_topk;
        let want = distinct_topk_brute(rows);
        for workers in [1, 3, 8] {
            for limit in [1usize, 5, 10] {
                let got = t.run(
                    &format!(
                        "SELECT r, SUM(a) AS s, COUNT(*) AS c, AVG(w) AS aw, COUNT(DISTINCT u) AS d \
                         FROM t GROUP BY r ORDER BY c DESC LIMIT {limit}"
                    ),
                    workers,
                );
                let c: HashMap<i64, u64> = want.iter().map(|(k, v)| (*k, v.0)).collect();
                assert_topk(&got, &c, limit, "c", |r| r["r"].as_i64().unwrap());
                for r in &got {
                    let e = want[&r["r"].as_i64().unwrap()];
                    assert_eq!(r["d"].as_u64().unwrap(), e.1);
                    assert_eq!(r["s"].as_i64().unwrap(), e.2);
                    let aw = r["aw"].as_f64().unwrap();
                    assert!((aw - e.3 as f64 / e.0 as f64).abs() < 1e-9, "{aw} {e:?}");
                }
                let got = t.run(
                    &format!(
                        "SELECT r, COUNT(DISTINCT u) AS d FROM t GROUP BY r ORDER BY d DESC LIMIT {limit}"
                    ),
                    workers,
                );
                let d: HashMap<i64, u64> = want.iter().map(|(k, v)| (*k, v.1)).collect();
                assert_topk(&got, &d, limit, "d", |r| r["r"].as_i64().unwrap());
            }
        }
    }

    #[test]
    fn distinct_num_topk_by_count_with_ties_at_the_kth_count() {
        // Keys 0..4 lead; keys 10..30 all tie on the next count, so LIMIT 5..10 cuts a tie.
        let mut rows = Vec::new();
        for key in 0..40i32 {
            let n = match key {
                0..=3 => 900 + key as usize * 10,
                10..=29 => 400,
                _ => 50 + key as usize,
            };
            for i in 0..n {
                rows.push((
                    key,
                    (i % 97) as i64 * 13 + key as i64,
                    (i % 3) as i16,
                    (i % 11) as i16 * 100,
                ));
            }
        }
        let t = distinct_topk_table(&rows, 3);
        check_distinct_topk(&t, &rows);
    }

    #[test]
    fn distinct_num_topk_by_distinct_finds_low_count_high_distinct_winners() {
        // Keys 0..20 have the most rows but few users; keys 100..120 have fewer rows, every
        // row a new user: the top-10 by distinct are all outside the count-based seeds.
        let mut rows = Vec::new();
        let mut user = 0i64;
        for key in 0..20i32 {
            for i in 0..1_000 {
                rows.push((key, (i % 5) as i64, 1, 1));
            }
        }
        for key in 100..120i32 {
            for _ in 0..(300 + key as usize) {
                user += 1;
                rows.push((key, user, 2, 3));
            }
        }
        let t = distinct_topk_table(&rows, 4);
        check_distinct_topk(&t, &rows);
        // The most frequent keys are also the most distinct.
        let mut rows = Vec::new();
        let mut user = 0i64;
        for key in 0..30i32 {
            let n = if key < 20 { 2_000 + key as usize } else { 100 };
            for _ in 0..n {
                user += 1;
                rows.push((key, user, 0, 0));
            }
        }
        let t = distinct_topk_table(&rows, 3);
        check_distinct_topk(&t, &rows);
    }

    #[test]
    fn distinct_num_topk_with_400_tied_keys() {
        // 400 keys with equal counts and one user each: every key ties.
        let mut rows = Vec::new();
        for key in 0..400i32 {
            for i in 0..20 {
                rows.push((key * 3 - 500, 7, (i % 2) as i16, 4));
            }
        }
        let t = distinct_topk_table(&rows, 2);
        check_distinct_topk(&t, &rows);
    }

    #[test]
    fn packed_i32_pair_round_trips_and_keeps_pairs_apart() {
        use super::{pack_i32_pair, unpack_i32_pair};
        let edge = [i32::MIN, -1, 0, 1, i32::MAX];
        let mut seen = std::collections::HashSet::new();
        for &a in &edge {
            for &b in &edge {
                let key = pack_i32_pair(a as i64, b);
                assert_eq!(unpack_i32_pair(key), (a as i64, b));
                assert!(seen.insert(key));
            }
        }
    }

    #[test]
    fn two_int_keys_inline_num_match_brute_force() {
        use std::collections::HashMap;

        use crate::exec_v2::test_util::{assert_topk, Col, Rng};
        // `e` (i16) and `b` (i64) as first key, `ip` (i32 incl. extremes) second; `r`, `w`
        // (i16) summed / averaged; `s` filters like `SearchPhrase <> ''`.
        let mut rng = Rng(9);
        let mut rows = Vec::new();
        let mut parts = Vec::new();
        for _ in 0..3 {
            let mut cols = (vec![], vec![], vec![], vec![], vec![], vec![]);
            for i in 0..20_000 {
                let e = rng.below(5) as i16 - 2;
                let ip = match rng.below(50) {
                    0 => i32::MIN,
                    1 => i32::MAX,
                    2..=20 => rng.below(40) as i32 - 20,
                    _ => rng.below(30_000) as i32 * 7_919 - 100_000_000,
                };
                let r = rng.below(2) as i16;
                let w = rng.below(2_000) as i16;
                let s = if i % 3 == 0 {
                    String::new()
                } else {
                    format!("p{}", i % 50)
                };
                let b = e as i64 * 10_000_000_000;
                rows.push((e, ip, r, w, s.clone(), b));
                cols.0.push(e);
                cols.1.push(ip);
                cols.2.push(r);
                cols.3.push(w);
                cols.4.push(s);
                cols.5.push(b);
            }
            parts.push(vec![
                Col::I16(cols.0),
                Col::I32(cols.1),
                Col::I16(cols.2),
                Col::I16(cols.3),
                Col::Str(cols.4),
                Col::I64(cols.5),
            ]);
        }
        let t = TestTable::new(&["e", "ip", "r", "w", "s", "b"], parts);
        for key in ["e", "b"] {
            let mut want: HashMap<(i64, i64), (u64, i64, i64)> = HashMap::new();
            for (e, ip, r, w, s, b) in &rows {
                if s.is_empty() {
                    continue;
                }
                let k0 = if key == "e" { *e as i64 } else { *b };
                let g = want.entry((k0, *ip as i64)).or_default();
                g.0 += 1;
                g.1 += *r as i64;
                g.2 += *w as i64;
            }
            for workers in [1, 4] {
                let got = t.run(
                    &format!(
                        "SELECT {key}, ip, COUNT(*) AS c, SUM(r) AS sr, AVG(w) AS aw FROM t \
                         WHERE s <> '' GROUP BY {key}, ip ORDER BY c DESC LIMIT 10"
                    ),
                    workers,
                );
                let key_of =
                    |r: &serde_json::Value| (r[key].as_i64().unwrap(), r["ip"].as_i64().unwrap());
                let c: HashMap<(i64, i64), u64> = want.iter().map(|(k, v)| (*k, v.0)).collect();
                assert_topk(&got, &c, 10, "c", key_of);
                for r in &got {
                    let g = want[&key_of(r)];
                    assert_eq!(r["sr"].as_i64().unwrap(), g.1);
                    let aw = r["aw"].as_f64().unwrap();
                    assert!((aw - g.2 as f64 / g.0 as f64).abs() < 1e-9);
                }
                // HAVING without LIMIT: every group above the threshold.
                let got = t.run(
                    &format!(
                        "SELECT {key}, ip, COUNT(*) AS c FROM t WHERE s <> '' \
                         GROUP BY {key}, ip HAVING COUNT(*) > 20 ORDER BY c DESC"
                    ),
                    workers,
                );
                let want_n = c.values().filter(|&&n| n > 20).count();
                assert_eq!(got.len(), want_n);
                for r in &got {
                    assert_eq!(r["c"].as_u64(), c.get(&key_of(r)).copied());
                }
            }
        }
    }

    /// `k` (i32) in long runs (granules holding one key, and boundary granules holding
    /// two) followed by a mixed tail; `u` mixes ASCII, multibyte and empty strings.
    fn avg_len_parts(n_parts: usize) -> Vec<(Vec<i32>, Vec<String>)> {
        let mut rng = super::super::test_util::Rng(5);
        (0..n_parts)
            .map(|p| {
                let (mut k, mut u) = (Vec::new(), Vec::new());
                for i in 0..120_000usize {
                    k.push(if i < 90_000 {
                        (i / 21_000) as i32 + p as i32
                    } else {
                        10 + rng.below(5) as i32
                    });
                    let n = rng.below(40) as usize;
                    u.push(match rng.below(6) {
                        0 => String::new(),
                        1 => "δé".repeat(n % 7 + 8),
                        2 if i % 8_192 < 4_096 => {
                            format!("https://ü.example/{}", "€".repeat(n % 5))
                        }
                        _ => format!("https://a.example/{}", "x".repeat(n)),
                    });
                }
                (k, u)
            })
            .collect()
    }

    #[test]
    fn i32_avg_len_count_from_len_zone_maps_matches_brute_force() {
        use std::collections::HashMap;

        use super::super::test_util::Col;
        for n_parts in [1, 2] {
            let parts = avg_len_parts(n_parts);
            let t = TestTable::new(
                &["k", "u"],
                parts
                    .iter()
                    .map(|(k, u)| vec![Col::I32(k.clone()), Col::Str(u.clone())])
                    .collect(),
            );
            for p in &t.desc.parts {
                assert!(p.len_zone_maps(1).unwrap().is_some(), ".lmm written");
                assert!(p.int_dict(0).unwrap().is_some(), "k is IntDict");
            }
            for (len_fn, chars) in [("length", true), ("octet_length", false)] {
                for (filter, nonempty) in [("", false), ("WHERE u <> ''", true)] {
                    for (having, min) in [("", 0u64), ("HAVING COUNT(*) > 10000", 10_001)] {
                        let sql = format!(
                            "SELECT k, AVG({len_fn}(u)) AS l, COUNT(*) AS c FROM t {filter} \
                             GROUP BY k {having}"
                        );
                        let mut want: HashMap<i64, (u64, u64)> = HashMap::new();
                        for (k, u) in &parts {
                            for (&k, u) in k.iter().zip(u) {
                                if nonempty && u.is_empty() {
                                    continue;
                                }
                                let len = if chars { u.chars().count() } else { u.len() };
                                let e = want.entry(k as i64).or_default();
                                e.0 += 1;
                                e.1 += len as u64;
                            }
                        }
                        want.retain(|_, v| v.0 >= min);
                        for workers in [1, 4] {
                            let got = t.run(&sql, workers);
                            assert_eq!(got.len(), want.len(), "{sql}");
                            for r in &got {
                                let (c, sum) = want[&r["k"].as_i64().unwrap()];
                                assert_eq!(r["c"].as_u64(), Some(c), "{sql}");
                                let l = r["l"].as_f64().unwrap();
                                assert!((l - sum as f64 / c as f64).abs() < 1e-9, "{sql}");
                            }
                        }
                    }
                }
            }
        }
    }
}
