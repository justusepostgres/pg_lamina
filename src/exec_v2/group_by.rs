//! Two-level open-addressing native hash aggregation engine for Format v2.
//!
//! Key performance architectures:
//! - Unified `PartCursorPool`: filter evaluation and aggregation share the same
//!   `RawBlockCursor` map so each compressed granule is decompressed AT MOST ONCE.
//! - Direct-slice UTF-8 `GROUP BY` (`run_utf8_count_only`):
//!   hashes `&data[s..e]` directly with zero `key_buf` copy + move-largest-bucket merge.
//! - Two-stage flat `(u32, i64)` dedup (`run_utf8_distinct_i64`):
//!   zero per-group `AHashSet` heap allocations; sorts `(phrase_id, val)` per bucket in L2.
//! - Null-free `HashMap<u128, InlineNumAcc>` + move-largest merge.
//! - Streaming fixed-key early-stop for unordered `GROUP BY ... LIMIT K`.

use std::{
    cmp::{Ordering, Reverse},
    collections::{BTreeMap, BTreeSet, BinaryHeap},
    sync::{
        atomic::{AtomicUsize, Ordering as AtomOrd},
        Mutex,
    },
};

use ahash::{AHashSet, RandomState};
use arrow::{
    array::{
        ArrayRef, BooleanArray, Date32Array, Float64Array, Int16Array, Int32Array, Int64Array,
        StringArray, TimestampMicrosecondArray,
    },
    datatypes::{Field, Schema},
    record_batch::RecordBatch,
};
use hashbrown::{HashMap, HashTable};
use regex::bytes::{Regex as BytesRegex, RegexBuilder as BytesRegexBuilder};
use serde_json::Value;

use crate::{
    dialect::SqlDialect,
    exec_v2::generic::budget::{MemGuard, MemoryBudget},
    exec_v2::{
        build_pruned_chunks_with_stats,
        codes::{code_of_view, code_width, decode_codes, load_granules, CodeDict, ReadAs},
        eval_conjuncts_on_granule,
        filter::{decode_col, pred_cost, split_conjuncts, Selection},
        plan::{
            AggItem, AggKind, CmpOp, GroupKeyExpr, GroupOrderSpec, GroupOutputItem, GroupOutputRef,
            HavingPred, NativePred, TimeUnit,
        },
        serialize_batch_to_json, ExecPath, ExecStats, MAX_RESULT_ROWS,
    },
    format_v2::{
        index::{
            canonical_f64_bits, pg_f64_max, pg_f64_min, trim_bpchar_bytes, KeyValue,
            KeyValueBpcharExt,
        },
        raw::{RawBlockCursor, RawGranule},
        reader::PartReader,
        ColEncoding, ColType, ColTypeExt,
    },
    provider_v2::V2TableDesc,
};

pub(super) const NUM_BUCKETS: usize = 256;

/// Zero-heap-allocation inline accumulator for `COUNT(*)` + up to 2 integer `SUM`/`AVG`
/// aggregates: 32 bytes inline, zero heap allocations per group.
#[derive(Clone, Copy, Default)]
pub(super) struct InlineNumAcc {
    pub(super) count: u32,
    pub(super) c0: u32,
    pub(super) s0: i64,
    pub(super) c1: u32,
    pub(super) s1: i64,
}

impl InlineNumAcc {
    #[inline]
    fn merge_from(&mut self, other: Self) {
        self.count += other.count;
        self.c0 += other.c0;
        self.s0 += other.s0;
        self.c1 += other.c1;
        self.s1 += other.s1;
    }
}

/// General per-aggregate slot for arbitrary multi-aggregate queries.
enum AggSlot {
    Count(u64),
    SumI128 {
        sum: i128,
        count: u64,
    },
    SumF64 {
        sum: f64,
        count: u64,
        overflowed: bool,
    },
    AvgLen {
        sum_bytes: u64,
        count: u64,
    },
    MinI64(Option<i64>),
    MaxI64(Option<i64>),
    MinF64(Option<f64>),
    MaxF64(Option<f64>),
    MinStr(Option<Vec<u8>>, bool),
    MaxStr(Option<Vec<u8>>, bool),
    DistinctI64(AHashSet<i64>),
    DistinctF64(AHashSet<u64>),
    DistinctUtf8(AHashSet<Vec<u8>>, bool),
}

pub(super) struct GeneralAcc {
    pub(super) count_star: u64,
    slots: Vec<AggSlot>,
    key_reps: Vec<Option<Vec<u8>>>,
}

impl GeneralAcc {
    pub(super) fn new_typed(
        aggs: &[AggItem],
        col_types: &[ColType],
        pg_oids: &[u32],
        num_key_reps: usize,
    ) -> Self {
        let slots = aggs
            .iter()
            .map(|a| match a.kind {
                AggKind::CountStar | AggKind::CountNull | AggKind::CountCol(_) => AggSlot::Count(0),
                AggKind::SumCol { col, .. } | AggKind::AvgCol { col, .. } => {
                    if col_types[col] == ColType::F64 {
                        AggSlot::SumF64 {
                            sum: 0.0,
                            count: 0,
                            overflowed: false,
                        }
                    } else {
                        AggSlot::SumI128 { sum: 0, count: 0 }
                    }
                }
                AggKind::SumOctetLength(_)
                | AggKind::SumCharLength(_)
                | AggKind::AvgOctetLength(_)
                | AggKind::AvgCharLength(_) => AggSlot::AvgLen {
                    sum_bytes: 0,
                    count: 0,
                },
                AggKind::MinCol(col) => match col_types[col] {
                    ColType::F64 => AggSlot::MinF64(None),
                    ColType::Utf8 => AggSlot::MinStr(None, pg_oids.get(col).copied() == Some(1042)),
                    _ => AggSlot::MinI64(None),
                },
                AggKind::MaxCol(col) => match col_types[col] {
                    ColType::F64 => AggSlot::MaxF64(None),
                    ColType::Utf8 => AggSlot::MaxStr(None, pg_oids.get(col).copied() == Some(1042)),
                    _ => AggSlot::MaxI64(None),
                },
                AggKind::CountDistinct(col) => {
                    if col_types[col] == ColType::Utf8 {
                        AggSlot::DistinctUtf8(
                            AHashSet::new(),
                            pg_oids.get(col).copied() == Some(1042),
                        )
                    } else if col_types[col] == ColType::F64 {
                        AggSlot::DistinctF64(AHashSet::new())
                    } else {
                        AggSlot::DistinctI64(AHashSet::new())
                    }
                }
            })
            .collect();
        Self {
            count_star: 0,
            slots,
            key_reps: if num_key_reps > 0 {
                vec![None; num_key_reps]
            } else {
                Vec::new()
            },
        }
    }

    #[inline]
    fn capture_key_reps(
        &mut self,
        group_keys: &[GroupKeyExpr],
        pg_oids: &[u32],
        decoded: &[Option<RawGranule<'_>>],
        row: usize,
    ) {
        if self.key_reps.is_empty() {
            return;
        }
        for (ki, expr) in group_keys.iter().enumerate() {
            match expr {
                GroupKeyExpr::Col(c) if pg_oids.get(*c).copied() == Some(1042) => {
                    let raw = decoded[*c].as_ref().unwrap();
                    if let Some(b) = raw.get_str_bytes(row) {
                        if self.key_reps[ki]
                            .as_ref()
                            .is_none_or(|cur| b.len() > cur.len())
                        {
                            self.key_reps[ki] = Some(b.to_vec());
                        }
                    }
                }
                GroupKeyExpr::CaseWhenZero {
                    cond_cols,
                    then_col,
                    ..
                } if pg_oids.get(*then_col).copied() == Some(1042) => {
                    let all_zero = cond_cols.iter().all(|&cc| {
                        decoded[cc]
                            .as_ref()
                            .unwrap()
                            .get_i64(row)
                            .is_some_and(|v| v == 0)
                    });
                    if all_zero {
                        let raw = decoded[*then_col].as_ref().unwrap();
                        if let Some(b) = raw.get_str_bytes(row) {
                            if self.key_reps[ki]
                                .as_ref()
                                .is_none_or(|cur| b.len() > cur.len())
                            {
                                self.key_reps[ki] = Some(b.to_vec());
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }

    /// Output value of aggregate `ai`.
    pub(super) fn output(
        &self,
        ai: usize,
        aggs: &[AggItem],
        col_types: &[ColType],
        dialect: SqlDialect,
    ) -> Result<KeyValue, String> {
        agg_slot_to_key_value(&self.slots[ai], &aggs[ai], col_types, dialect)
    }

    /// Distinct values seen by a `COUNT(DISTINCT)` slot `ai`, `None` for other slots.
    pub(super) fn distinct_len(&self, ai: usize) -> Option<u64> {
        match &self.slots[ai] {
            AggSlot::DistinctI64(s) => Some(s.len() as u64),
            AggSlot::DistinctF64(s) => Some(s.len() as u64),
            AggSlot::DistinctUtf8(s, _) => Some(s.len() as u64),
            _ => None,
        }
    }

    pub(super) fn merge_from(&mut self, other: Self) {
        self.count_star += other.count_star;
        if self.key_reps.len() < other.key_reps.len() {
            self.key_reps.resize(other.key_reps.len(), None);
        }
        for (dst, src) in self.key_reps.iter_mut().zip(other.key_reps.into_iter()) {
            if let Some(sb) = src {
                if dst.as_ref().is_none_or(|cur| sb.len() > cur.len()) {
                    *dst = Some(sb);
                }
            }
        }
        for (dst, src) in self.slots.iter_mut().zip(other.slots.into_iter()) {
            match (dst, src) {
                (AggSlot::Count(a), AggSlot::Count(b)) => *a += b,
                (
                    AggSlot::SumI128 { sum: s1, count: c1 },
                    AggSlot::SumI128 { sum: s2, count: c2 },
                ) => {
                    *s1 += s2;
                    *c1 += c2;
                }
                (
                    AggSlot::SumF64 {
                        sum: s1,
                        count: c1,
                        overflowed: o1,
                    },
                    AggSlot::SumF64 {
                        sum: s2,
                        count: c2,
                        overflowed: o2,
                    },
                ) => {
                    lamina_core::agg::f64_sum_merge(s1, o1, s2, o2);
                    *c1 += c2;
                }
                (
                    AggSlot::AvgLen {
                        sum_bytes: s1,
                        count: c1,
                    },
                    AggSlot::AvgLen {
                        sum_bytes: s2,
                        count: c2,
                    },
                ) => {
                    *s1 += s2;
                    *c1 += c2;
                }
                (AggSlot::MinI64(a), AggSlot::MinI64(Some(b))) => {
                    *a = Some(a.map_or(b, |c| c.min(b)));
                }
                (AggSlot::MaxI64(a), AggSlot::MaxI64(Some(b))) => {
                    *a = Some(a.map_or(b, |c| c.max(b)));
                }
                (AggSlot::MinF64(a), AggSlot::MinF64(Some(b))) => {
                    *a = Some(a.map_or(b, |c| pg_f64_min(c, b)));
                }
                (AggSlot::MaxF64(a), AggSlot::MaxF64(Some(b))) => {
                    *a = Some(a.map_or(b, |c| pg_f64_max(c, b)));
                }
                (AggSlot::MinStr(a, is_bp), AggSlot::MinStr(Some(b), _)) => {
                    let bb = if *is_bp {
                        trim_bpchar_bytes(&b)
                    } else {
                        b.as_slice()
                    };
                    if a.as_ref().map_or(true, |c| {
                        let cb = if *is_bp {
                            trim_bpchar_bytes(c)
                        } else {
                            c.as_slice()
                        };
                        bb < cb
                    }) {
                        *a = Some(b);
                    }
                }
                (AggSlot::MaxStr(a, is_bp), AggSlot::MaxStr(Some(b), _)) => {
                    let bb = if *is_bp {
                        trim_bpchar_bytes(&b)
                    } else {
                        b.as_slice()
                    };
                    if a.as_ref().map_or(true, |c| {
                        let cb = if *is_bp {
                            trim_bpchar_bytes(c)
                        } else {
                            c.as_slice()
                        };
                        bb > cb
                    }) {
                        *a = Some(b);
                    }
                }
                (AggSlot::DistinctI64(a), AggSlot::DistinctI64(b)) => {
                    if a.len() < b.len() {
                        let mut big = b;
                        big.extend(a.iter().copied());
                        *a = big;
                    } else {
                        a.extend(b);
                    }
                }
                (AggSlot::DistinctF64(a), AggSlot::DistinctF64(b)) => {
                    if a.len() < b.len() {
                        let mut big = b;
                        big.extend(a.iter().copied());
                        *a = big;
                    } else {
                        a.extend(b);
                    }
                }
                (AggSlot::DistinctUtf8(a, _), AggSlot::DistinctUtf8(b, _)) => {
                    if a.len() < b.len() {
                        let mut big = b;
                        for x in a.drain() {
                            big.insert(x);
                        }
                        *a = big;
                    } else {
                        for x in b {
                            a.insert(x);
                        }
                    }
                }
                _ => {}
            }
        }
    }
}

#[inline]
fn validate_general_acc_overflow(acc: &GeneralAcc, aggs: &[AggItem]) -> Result<(), String> {
    for (slot, agg) in acc.slots.iter().zip(aggs.iter()) {
        if let (AggSlot::SumI128 { sum, count }, AggKind::SumCol { .. }) = (slot, &agg.kind) {
            if *count > 0 && i64::try_from(*sum).is_err() {
                return Err("SUM overflowed i64".to_string());
            }
        }
    }
    Ok(())
}

/// Arena-backed open-addressing hash bucket (zero per-key heap allocations!).
pub(super) struct ArenaBucket<V> {
    pub(super) arena: Vec<u8>,
    pub(super) table: HashTable<(u64, u32, u32, V)>,
}

impl<V> ArenaBucket<V> {
    pub(super) fn new() -> Self {
        Self {
            arena: Vec::new(),
            table: HashTable::new(),
        }
    }

    pub(super) fn with_capacity(entries: usize, arena_bytes: usize) -> Self {
        Self {
            arena: Vec::with_capacity(arena_bytes),
            table: HashTable::with_capacity(entries),
        }
    }

    #[inline]
    pub(super) fn get_or_insert_with(
        &mut self,
        hash: u64,
        key: &[u8],
        init: impl FnOnce() -> V,
    ) -> &mut V {
        let arena = &mut self.arena;
        match self.table.entry(
            hash,
            |&(h, off, len, _)| h == hash && &arena[off as usize..(off + len) as usize] == key,
            |&(h, _, _, _)| h,
        ) {
            hashbrown::hash_table::Entry::Occupied(o) => &mut o.into_mut().3,
            hashbrown::hash_table::Entry::Vacant(v) => {
                let off = arena.len() as u32;
                let len = key.len() as u32;
                arena.extend_from_slice(key);
                &mut v.insert((hash, off, len, init())).into_mut().3
            }
        }
    }

    pub(super) fn estimated_bytes(&self) -> usize {
        self.arena.len() + self.table.len() * (std::mem::size_of::<(u64, u32, u32, V)>() + 16)
    }
}

pub(super) fn arena_buckets_bytes<V>(buckets: &[ArenaBucket<V>]) -> usize {
    buckets.iter().map(|b| b.estimated_bytes()).sum()
}

/// Zero-hash-table flat sequential scatter bucket for high-cardinality string keys
/// Pass 1 appends sequentially with automatic 1-element RLE
/// collapse (ZERO random hash probes or table resizes!); Pass 2 builds ONE pre-sized
/// `ArenaBucket` per bucket.
pub(crate) struct StrScatterBucket {
    pub(crate) entries: Vec<(u64, u32, u32, u32)>,
    pub(crate) arena: Vec<u8>,
}

impl StrScatterBucket {
    pub(crate) fn new() -> Self {
        Self {
            entries: Vec::new(),
            arena: Vec::new(),
        }
    }

    #[inline]
    pub(crate) fn push(&mut self, hash: u64, key: &[u8]) {
        self.push_cnt(hash, key, 1);
    }

    #[inline]
    pub(crate) fn push_cnt(&mut self, hash: u64, key: &[u8], cnt: u32) {
        if let Some(last) = self.entries.last_mut() {
            if last.0 == hash
                && last.2 as usize == key.len()
                && &self.arena[last.1 as usize..(last.1 + last.2) as usize] == key
            {
                last.3 += cnt;
                return;
            }
        }
        let off = self.arena.len() as u32;
        let len = key.len() as u32;
        self.arena.extend_from_slice(key);
        self.entries.push((hash, off, len, cnt));
    }

    pub(crate) fn estimated_bytes(&self) -> usize {
        self.arena.len() + self.entries.len() * std::mem::size_of::<(u64, u32, u32, u32)>()
    }
}

pub(super) fn scatter_buckets_bytes(buckets: &[StrScatterBucket]) -> usize {
    buckets.iter().map(|b| b.estimated_bytes()).sum()
}

/// Unified per-part cursor pool shared between `eval_conjuncts_on_granule` AND
/// multi-column aggregation decoding so every compressed granule is decompressed AT MOST ONCE!
pub(super) struct PartCursorPool {
    pub(super) cursors: BTreeMap<usize, RawBlockCursor>,
}

impl PartCursorPool {
    pub(super) fn new() -> Self {
        Self {
            cursors: BTreeMap::new(),
        }
    }

    pub(super) fn clear(&mut self) {
        self.cursors.clear();
    }

    pub(super) fn load_and_decode<'a>(
        &'a mut self,
        part: &PartReader,
        needed_cols: &[usize],
        g: usize,
        g_rows: usize,
        num_schema_cols: usize,
    ) -> Result<Vec<Option<RawGranule<'a>>>, String> {
        let mut ranges: Vec<(usize, usize, usize)> = Vec::with_capacity(needed_cols.len());
        for &c in needed_cols {
            if !self.cursors.contains_key(&c) {
                self.cursors.insert(c, RawBlockCursor::open(part, c)?);
            }
            let marks = part.marks(c)?;
            let cm = &part.meta().columns[c];
            let cur = self.cursors.get_mut(&c).unwrap();
            let (st, en) = cur.load_granule(marks, g)?;
            if cm.col_type == ColType::Utf8 && cm.encoding == crate::format_v2::ColEncoding::Plain {
                cur.prepare_utf8_offsets(st, en, g_rows)?;
            }
            ranges.push((c, st, en));
        }
        let mut decoded: Vec<Option<RawGranule<'a>>> = (0..num_schema_cols).map(|_| None).collect();
        for (c, st, en) in ranges {
            let cm = &part.meta().columns[c];
            let dict = part.dict(c)?.cloned();
            let cur = &self.cursors[&c];
            let sl = cur.slice(st, en);
            decoded[c] = Some(RawGranule::decode_with_offsets(
                cm.col_type,
                cm.encoding,
                dict,
                g_rows,
                sl,
                cur.utf8_offsets(),
                cur.utf8_data_rel(),
            )?);
        }
        Ok(decoded)
    }
}

/// Pick the largest element from `vec` via `swap_remove` so bucket merging avoids
/// copying the largest thread's hash table / arena.
pub(super) fn take_largest<T>(vec: &mut Vec<T>, len_fn: impl Fn(&T) -> usize) -> Option<T> {
    if vec.is_empty() {
        return None;
    }
    let mut best_i = 0usize;
    let mut best_len = len_fn(&vec[0]);
    for i in 1..vec.len() {
        let l = len_fn(&vec[i]);
        if l > best_len {
            best_len = l;
            best_i = i;
        }
    }
    Some(vec.swap_remove(best_i))
}

#[derive(Clone, Copy)]
pub(super) enum BucketTopKMode {
    All,
    UnorderedLimit(usize),
    CountDescLimit(usize),
}

fn detect_bucket_topk_mode(
    aggs: &[AggItem],
    outputs: &[GroupOutputItem],
    order_by: &[GroupOrderSpec],
    limit: Option<usize>,
    offset: usize,
) -> BucketTopKMode {
    let Some(lim) = limit else {
        return BucketTopKMode::All;
    };
    let k = lim.saturating_add(offset);
    if k == 0 {
        return BucketTopKMode::UnorderedLimit(0);
    }
    if order_by.is_empty() {
        return BucketTopKMode::UnorderedLimit(k);
    }
    if order_by.len() == 1 && order_by[0].descending {
        let out_idx = order_by[0].output_idx;
        if let GroupOutputRef::Agg(ai) = outputs[out_idx].item_ref {
            if matches!(aggs[ai].kind, AggKind::CountStar) {
                return BucketTopKMode::CountDescLimit(k);
            }
        }
    }
    BucketTopKMode::All
}

pub(super) enum CompiledRegexpReplace {
    /// General fast path for anchored ASCII prefix + single delimited capture patterns
    /// of the form `^(?:\(\?s\))?<steps>([^<delim>]+)<delim>.*$` with replacement `\1`.
    /// Delegates to `lamina_core::codec::extract_delimited_field_bytes` and falls back
    /// to `fallback` when optional-prefix backtracking is required.
    Delimited {
        prefixes: Vec<(Vec<u8>, bool)>,
        delim: u8,
        fallback: BytesRegex,
        repl: Vec<u8>,
    },
    General {
        regex: BytesRegex,
        repl: Vec<u8>,
    },
}

/// Parse an anchored delimited-capture regex of the form
/// `^(?:\(\?s\))?<ascii literal/optional steps>([^<delim>]+)<delim>.*$` with replacement `\1`.
/// Returns `(prefixes, delim)` where each prefix step is `(ascii_bytes, optional)`.
fn parse_delimited_capture_pattern(
    pattern: &str,
    replacement: &str,
) -> Option<(Vec<(Vec<u8>, bool)>, u8)> {
    if replacement != r"\1" {
        return None;
    }
    let body = pattern.strip_prefix("(?s)").unwrap_or(pattern);
    let body = body.strip_prefix('^')?.strip_suffix(".*$")?;
    let bytes = body.as_bytes();
    if bytes.is_empty() || !bytes.is_ascii() {
        return None;
    }
    // Find the single capture group `([^<delim>]+)<delim>` at the end of `body`.
    let (prefix_part, delim) = {
        let len = bytes.len();
        // Trailing delimiter (either `<c>` or `\<c>`).
        let (before_delim, delim) = if len >= 2 && bytes[len - 2] == b'\\' {
            (&bytes[..len - 2], bytes[len - 1])
        } else {
            (&bytes[..len - 1], bytes[len - 1])
        };
        if delim >= 0x80 {
            return None;
        }
        // Match `([^<delim>]+)` or `([^\<delim>]+)` immediately preceding the delimiter.
        let before_close = before_delim.strip_suffix(b"]+)")?;
        let (before_cls_delim, cls_delim) =
            if before_close.len() >= 2 && before_close[before_close.len() - 2] == b'\\' {
                (
                    &before_close[..before_close.len() - 2],
                    before_close[before_close.len() - 1],
                )
            } else if !before_close.is_empty() {
                (
                    &before_close[..before_close.len() - 1],
                    before_close[before_close.len() - 1],
                )
            } else {
                return None;
            };
        if cls_delim != delim {
            return None;
        }
        let prefix_part = before_cls_delim.strip_suffix(b"([^")?;
        (prefix_part, delim)
    };

    // Parse `prefix_part` into a sequence of `(ascii_bytes, optional)` steps.
    let mut steps: Vec<(Vec<u8>, bool)> = Vec::new();
    let mut cur: Vec<u8> = Vec::new();
    let mut i = 0;
    while i < prefix_part.len() {
        match prefix_part[i] {
            b'(' => {
                // Only non-capturing optional literal groups `(?:<lit>)?`
                if !prefix_part[i..].starts_with(b"(?:") {
                    return None;
                }
                if !cur.is_empty() {
                    steps.push((std::mem::take(&mut cur), false));
                }
                i += 3;
                let mut grp = Vec::new();
                while i < prefix_part.len() && prefix_part[i] != b')' {
                    match prefix_part[i] {
                        b'\\' => {
                            i += 1;
                            if i >= prefix_part.len() {
                                return None;
                            }
                            let c = prefix_part[i];
                            // Reject character-class escapes like \d, \w, \s, \b
                            if c.is_ascii_alphabetic() {
                                return None;
                            }
                            grp.push(c);
                            i += 1;
                        }
                        b'.' | b'*' | b'+' | b'?' | b'[' | b']' | b'(' | b'|' | b'^' | b'$'
                        | b'{' | b'}' => return None,
                        c => {
                            grp.push(c);
                            i += 1;
                        }
                    }
                }
                if i + 1 >= prefix_part.len()
                    || prefix_part[i] != b')'
                    || prefix_part[i + 1] != b'?'
                    || grp.is_empty()
                {
                    return None;
                }
                steps.push((grp, true));
                i += 2;
            }
            b'\\' => {
                i += 1;
                if i >= prefix_part.len() {
                    return None;
                }
                let c = prefix_part[i];
                if c.is_ascii_alphabetic() {
                    return None;
                }
                i += 1;
                if i < prefix_part.len() && prefix_part[i] == b'?' {
                    if !cur.is_empty() {
                        steps.push((std::mem::take(&mut cur), false));
                    }
                    steps.push((vec![c], true));
                    i += 1;
                } else {
                    cur.push(c);
                }
            }
            b'.' | b'*' | b'+' | b'?' | b'[' | b']' | b')' | b'|' | b'^' | b'$' | b'{' | b'}' => {
                return None;
            }
            c => {
                i += 1;
                if i < prefix_part.len() && prefix_part[i] == b'?' {
                    if !cur.is_empty() {
                        steps.push((std::mem::take(&mut cur), false));
                    }
                    steps.push((vec![c], true));
                    i += 1;
                } else {
                    cur.push(c);
                }
            }
        }
    }
    if !cur.is_empty() {
        steps.push((cur, false));
    }
    Some((steps, delim))
}

impl CompiledRegexpReplace {
    pub(super) fn compile(pattern: &str, replacement: &str) -> Result<Self, String> {
        let regex = BytesRegexBuilder::new(pattern)
            .dot_matches_new_line(true)
            .build()
            .map_err(|e| format!("compile regex: {e}"))?;
        let mut rust_repl = String::with_capacity(replacement.len());
        let mut chars = replacement.chars().peekable();
        while let Some(c) = chars.next() {
            match c {
                '$' => rust_repl.push_str("$$"),
                '\\' => match chars.peek().copied() {
                    Some('\\') => {
                        chars.next();
                        rust_repl.push('\\');
                    }
                    Some('&') => {
                        chars.next();
                        rust_repl.push_str("${0}");
                    }
                    Some(d @ '1'..='9') => {
                        chars.next();
                        rust_repl.push_str("${");
                        rust_repl.push(d);
                        rust_repl.push('}');
                    }
                    _ => rust_repl.push('\\'),
                },
                _ => rust_repl.push(c),
            }
        }
        let repl = rust_repl.into_bytes();
        if let Some((prefixes, delim)) = parse_delimited_capture_pattern(pattern, replacement) {
            return Ok(Self::Delimited {
                prefixes,
                delim,
                fallback: regex,
                repl,
            });
        }
        Ok(Self::General { regex, repl })
    }

    #[inline]
    pub(super) fn apply_borrowed<'a>(&self, input: &'a [u8]) -> Option<&'a [u8]> {
        match self {
            Self::Delimited {
                prefixes, delim, ..
            } => {
                // Fast stack-allocated slice list for common small prefix counts.
                let mut stack: [(&[u8], bool); 8] = [(&[], false); 8];
                if prefixes.len() <= stack.len() {
                    for (slot, (lit, opt)) in stack.iter_mut().zip(prefixes.iter()) {
                        *slot = (lit.as_slice(), *opt);
                    }
                    lamina_core::codec::extract_delimited_field_bytes(
                        input,
                        &stack[..prefixes.len()],
                        *delim,
                    )
                } else {
                    let heap: Vec<(&[u8], bool)> =
                        prefixes.iter().map(|(l, o)| (l.as_slice(), *o)).collect();
                    lamina_core::codec::extract_delimited_field_bytes(input, &heap, *delim)
                }
            }
            Self::General { .. } => None,
        }
    }

    #[inline]
    pub(super) fn apply<'a>(&self, input: &'a [u8], scratch: &'a mut Vec<u8>) -> &'a [u8] {
        if let Some(borrowed) = self.apply_borrowed(input) {
            return borrowed;
        }
        let (regex, repl) = match self {
            Self::Delimited { fallback, repl, .. } => (fallback, repl),
            Self::General { regex, repl } => (regex, repl),
        };
        match regex.replace(input, repl.as_slice()) {
            std::borrow::Cow::Borrowed(b) => b,
            std::borrow::Cow::Owned(v) => {
                *scratch = v;
                scratch.as_slice()
            }
        }
    }
}

#[inline]
fn civil_from_days(days_since_epoch: i64) -> (i32, u32, u32) {
    let z = days_since_epoch + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    (year as i32, m as u32, d as u32)
}

#[inline]
pub(super) fn eval_extract_i64(raw: i64, ct: ColType, unit: TimeUnit) -> i64 {
    match ct {
        ColType::Date32 => {
            let (y, m, d) = civil_from_days(raw);
            match unit {
                TimeUnit::Year => y as i64,
                TimeUnit::Month => m as i64,
                TimeUnit::Day => d as i64,
                _ => 0,
            }
        }
        ColType::TsMicro => match unit {
            TimeUnit::Second => raw.div_euclid(1_000_000).rem_euclid(60),
            TimeUnit::Minute => raw.div_euclid(60_000_000).rem_euclid(60),
            TimeUnit::Hour => raw.div_euclid(3_600_000_000).rem_euclid(24),
            TimeUnit::Day | TimeUnit::Month | TimeUnit::Year => {
                let (y, m, d) = civil_from_days(raw.div_euclid(86_400_000_000));
                match unit {
                    TimeUnit::Year => y as i64,
                    TimeUnit::Month => m as i64,
                    TimeUnit::Day => d as i64,
                    _ => unreachable!(),
                }
            }
        },
        _ => 0,
    }
}

#[inline]
pub(super) fn eval_date_trunc_ts(ts: i64, unit: TimeUnit) -> i64 {
    let span = match unit {
        TimeUnit::Second => 1_000_000,
        TimeUnit::Minute => 60_000_000,
        TimeUnit::Hour => 3_600_000_000,
        TimeUnit::Day => 86_400_000_000,
        TimeUnit::Month | TimeUnit::Year => 86_400_000_000,
    };
    ts - ts.rem_euclid(span)
}

fn encode_key_row(
    group_keys: &[GroupKeyExpr],
    col_types: &[ColType],
    decoded: &[Option<RawGranule<'_>>],
    regexes: &[Option<CompiledRegexpReplace>],
    row: usize,
    out: &mut Vec<u8>,
    rx_scratch: &mut Vec<u8>,
) -> Result<(), String> {
    encode_key_row_typed(
        group_keys,
        col_types,
        &[],
        decoded,
        regexes,
        row,
        out,
        rx_scratch,
    )
}

#[allow(clippy::too_many_arguments)]
fn encode_key_row_typed(
    group_keys: &[GroupKeyExpr],
    col_types: &[ColType],
    pg_oids: &[u32],
    decoded: &[Option<RawGranule<'_>>],
    regexes: &[Option<CompiledRegexpReplace>],
    row: usize,
    out: &mut Vec<u8>,
    rx_scratch: &mut Vec<u8>,
) -> Result<(), String> {
    out.clear();
    for (ki, expr) in group_keys.iter().enumerate() {
        match expr {
            GroupKeyExpr::ConstI64(_) => {}
            GroupKeyExpr::Col(c) => {
                let raw = decoded[*c].as_ref().unwrap();
                if !raw.is_valid(row) {
                    out.push(0);
                } else {
                    out.push(1);
                    match col_types[*c] {
                        ColType::Utf8 => {
                            let raw_b = raw.get_str_bytes(row).unwrap();
                            let b = if pg_oids.get(*c).copied() == Some(1042) {
                                trim_bpchar_bytes(raw_b)
                            } else {
                                raw_b
                            };
                            out.extend_from_slice(&(b.len() as u32).to_le_bytes());
                            out.extend_from_slice(b);
                        }
                        ColType::F64 => {
                            let v = raw.get_f64(row).unwrap();
                            out.extend_from_slice(&canonical_f64_bits(v).to_le_bytes());
                        }
                        _ => {
                            let v = raw.get_i64(row).unwrap();
                            out.extend_from_slice(&v.to_le_bytes());
                        }
                    }
                }
            }
            GroupKeyExpr::ColAddConst { col, add } => {
                let raw = decoded[*col].as_ref().unwrap();
                if !raw.is_valid(row) {
                    out.push(0);
                } else {
                    let v = raw.get_i64(row).unwrap();
                    v.checked_add(*add)
                        .ok_or_else(|| "integer out of range in col + const".to_string())?;
                    out.push(1);
                    out.extend_from_slice(&v.to_le_bytes());
                }
            }
            GroupKeyExpr::Extract { col: c, unit } => {
                let raw = decoded[*c].as_ref().unwrap();
                if !raw.is_valid(row) {
                    out.push(0);
                } else {
                    out.push(1);
                    let v = eval_extract_i64(raw.get_i64(row).unwrap(), col_types[*c], *unit);
                    out.extend_from_slice(&v.to_le_bytes());
                }
            }
            GroupKeyExpr::DateTrunc { col: c, unit } => {
                let raw = decoded[*c].as_ref().unwrap();
                if !raw.is_valid(row) {
                    out.push(0);
                } else {
                    out.push(1);
                    let trunc = eval_date_trunc_ts(raw.get_i64(row).unwrap(), *unit);
                    out.extend_from_slice(&trunc.to_le_bytes());
                }
            }
            GroupKeyExpr::RegexpReplace { col, .. } => {
                let raw = decoded[*col].as_ref().unwrap();
                if !raw.is_valid(row) {
                    out.push(0);
                } else {
                    out.push(1);
                    let raw_b = raw.get_str_bytes(row).unwrap();
                    let b = if pg_oids.get(*col).copied() == Some(1042) {
                        trim_bpchar_bytes(raw_b)
                    } else {
                        raw_b
                    };
                    let replaced = regexes[ki].as_ref().unwrap().apply(b, rx_scratch);
                    out.extend_from_slice(&(replaced.len() as u32).to_le_bytes());
                    out.extend_from_slice(replaced);
                }
            }
            GroupKeyExpr::CaseWhenZero {
                cond_cols,
                then_col,
                else_lit,
            } => {
                let all_zero = cond_cols.iter().all(|&cc| {
                    decoded[cc]
                        .as_ref()
                        .unwrap()
                        .get_i64(row)
                        .is_some_and(|v| v == 0)
                });
                if all_zero {
                    let raw = decoded[*then_col].as_ref().unwrap();
                    if !raw.is_valid(row) {
                        out.push(0);
                    } else {
                        out.push(1);
                        let raw_b = raw.get_str_bytes(row).unwrap();
                        let b = if pg_oids.get(*then_col).copied() == Some(1042) {
                            trim_bpchar_bytes(raw_b)
                        } else {
                            raw_b
                        };
                        out.extend_from_slice(&(b.len() as u32).to_le_bytes());
                        out.extend_from_slice(b);
                    }
                } else {
                    out.push(1);
                    let b = else_lit.as_bytes();
                    out.extend_from_slice(&(b.len() as u32).to_le_bytes());
                    out.extend_from_slice(b);
                }
            }
        }
    }
    Ok(())
}

fn decode_key_bytes(
    bytes: &[u8],
    group_keys: &[GroupKeyExpr],
    col_types: &[ColType],
) -> Result<Vec<KeyValue>, String> {
    let mut pos = 0usize;
    let mut vals = Vec::with_capacity(group_keys.len());
    for expr in group_keys {
        match expr {
            GroupKeyExpr::ConstI64(k) => vals.push(KeyValue::I64(*k)),
            GroupKeyExpr::Col(c) => {
                let present = bytes[pos];
                pos += 1;
                if present == 0 {
                    vals.push(KeyValue::Null);
                } else {
                    match col_types[*c] {
                        ColType::Utf8 => {
                            let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap())
                                as usize;
                            pos += 4;
                            let s =
                                unsafe { std::str::from_utf8_unchecked(&bytes[pos..pos + len]) }
                                    .to_string();
                            pos += len;
                            vals.push(KeyValue::Utf8(s));
                        }
                        ColType::F64 => {
                            let bits = u64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
                            pos += 8;
                            vals.push(KeyValue::F64(f64::from_bits(bits)));
                        }
                        ColType::Bool => {
                            let v = i64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
                            pos += 8;
                            vals.push(KeyValue::Bool(v != 0));
                        }
                        ColType::I16 => {
                            let v = i64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
                            pos += 8;
                            vals.push(KeyValue::I16(v as i16));
                        }
                        ColType::I32 => {
                            let v = i64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
                            pos += 8;
                            vals.push(KeyValue::I32(v as i32));
                        }
                        ColType::Date32 => {
                            let v = i64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
                            pos += 8;
                            vals.push(KeyValue::Date32(v as i32));
                        }
                        ColType::I64 => {
                            let v = i64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
                            pos += 8;
                            vals.push(KeyValue::I64(v));
                        }
                        ColType::TsMicro => {
                            let v = i64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
                            pos += 8;
                            vals.push(KeyValue::TsMicro(v));
                        }
                    }
                }
            }
            GroupKeyExpr::ColAddConst { add, .. } => {
                let present = bytes[pos];
                pos += 1;
                if present == 0 {
                    vals.push(KeyValue::Null);
                } else {
                    let v = i64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
                    pos += 8;
                    vals.push(col_add_const_kv(Some(v), *add)?);
                }
            }
            GroupKeyExpr::Extract { .. } => {
                let present = bytes[pos];
                pos += 1;
                if present == 0 {
                    vals.push(KeyValue::Null);
                } else {
                    let v = i64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
                    pos += 8;
                    vals.push(KeyValue::I32(v as i32));
                }
            }
            GroupKeyExpr::DateTrunc { .. } => {
                let present = bytes[pos];
                pos += 1;
                if present == 0 {
                    vals.push(KeyValue::Null);
                } else {
                    let v = i64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
                    pos += 8;
                    vals.push(KeyValue::TsMicro(v));
                }
            }
            GroupKeyExpr::RegexpReplace { .. } | GroupKeyExpr::CaseWhenZero { .. } => {
                let present = bytes[pos];
                pos += 1;
                if present == 0 {
                    vals.push(KeyValue::Null);
                } else {
                    let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
                    pos += 4;
                    let s = unsafe { std::str::from_utf8_unchecked(&bytes[pos..pos + len]) }
                        .to_string();
                    pos += len;
                    vals.push(KeyValue::Utf8(s));
                }
            }
        }
    }
    Ok(vals)
}

#[inline]
pub(super) fn update_general_acc(
    acc: &mut GeneralAcc,
    aggs: &[AggItem],
    col_types: &[ColType],
    pg_oids: &[u32],
    decoded: &[Option<RawGranule<'_>>],
    row: usize,
) -> Result<(), String> {
    acc.count_star += 1;
    for (ai, agg) in aggs.iter().enumerate() {
        match (&mut acc.slots[ai], &agg.kind) {
            (AggSlot::Count(c), AggKind::CountStar) => *c += 1,
            (AggSlot::Count(_), AggKind::CountNull) => {}
            (AggSlot::Count(c), AggKind::CountCol(col)) => {
                if decoded[*col].as_ref().unwrap().is_valid(row) {
                    *c += 1;
                }
            }
            (
                AggSlot::SumI128 { sum, count },
                AggKind::SumCol { col, add_const } | AggKind::AvgCol { col, add_const },
            ) => {
                if let Some(v) = decoded[*col].as_ref().unwrap().get_i64(row) {
                    if *add_const != 0 {
                        v.checked_add(*add_const)
                            .ok_or_else(|| "bigint out of range".to_string())?;
                    }
                    *sum += (v as i128) + (*add_const as i128);
                    *count += 1;
                }
            }
            (
                AggSlot::SumF64 {
                    sum,
                    count,
                    overflowed,
                },
                AggKind::SumCol { col, add_const } | AggKind::AvgCol { col, add_const },
            ) => {
                if let Some(v) = decoded[*col].as_ref().unwrap().get_f64(row) {
                    let term = v + *add_const as f64;
                    if term.is_infinite() && v.is_finite() {
                        *overflowed = true;
                    }
                    lamina_core::agg::f64_sum_step(sum, overflowed, term);
                    *count += 1;
                }
            }
            (
                AggSlot::AvgLen { sum_bytes, count },
                AggKind::AvgOctetLength(col) | AggKind::SumOctetLength(col),
            ) => {
                if let Some(b) = decoded[*col].as_ref().unwrap().get_str_bytes(row) {
                    *sum_bytes += b.len() as u64;
                    *count += 1;
                }
            }
            (
                AggSlot::AvgLen { sum_bytes, count },
                AggKind::AvgCharLength(col) | AggKind::SumCharLength(col),
            ) => {
                if let Some(b) = decoded[*col].as_ref().unwrap().get_str_bytes(row) {
                    let tb = if pg_oids.get(*col).copied() == Some(1042) {
                        trim_bpchar_bytes(b)
                    } else {
                        b
                    };
                    *sum_bytes += crate::exec_v2::utf8_char_len(tb) as u64;
                    *count += 1;
                }
            }
            (AggSlot::MinI64(cur), AggKind::MinCol(col)) => {
                if let Some(v) = decoded[*col].as_ref().unwrap().get_i64(row) {
                    *cur = Some(cur.map_or(v, |c| c.min(v)));
                }
            }
            (AggSlot::MaxI64(cur), AggKind::MaxCol(col)) => {
                if let Some(v) = decoded[*col].as_ref().unwrap().get_i64(row) {
                    *cur = Some(cur.map_or(v, |c| c.max(v)));
                }
            }
            (AggSlot::MinF64(cur), AggKind::MinCol(col)) => {
                if let Some(v) = decoded[*col].as_ref().unwrap().get_f64(row) {
                    *cur = Some(cur.map_or(v, |c| pg_f64_min(c, v)));
                }
            }
            (AggSlot::MaxF64(cur), AggKind::MaxCol(col)) => {
                if let Some(v) = decoded[*col].as_ref().unwrap().get_f64(row) {
                    *cur = Some(cur.map_or(v, |c| pg_f64_max(c, v)));
                }
            }
            (AggSlot::MinStr(cur, is_bp), AggKind::MinCol(col)) => {
                if let Some(b) = decoded[*col].as_ref().unwrap().get_str_bytes(row) {
                    let bb = if *is_bp { trim_bpchar_bytes(b) } else { b };
                    if cur.as_deref().map_or(true, |c| {
                        let cb = if *is_bp { trim_bpchar_bytes(c) } else { c };
                        bb < cb
                    }) {
                        *cur = Some(b.to_vec());
                    }
                }
            }
            (AggSlot::MaxStr(cur, is_bp), AggKind::MaxCol(col)) => {
                if let Some(b) = decoded[*col].as_ref().unwrap().get_str_bytes(row) {
                    let bb = if *is_bp { trim_bpchar_bytes(b) } else { b };
                    if cur.as_deref().map_or(true, |c| {
                        let cb = if *is_bp { trim_bpchar_bytes(c) } else { c };
                        bb > cb
                    }) {
                        *cur = Some(b.to_vec());
                    }
                }
            }
            (AggSlot::DistinctI64(set), AggKind::CountDistinct(col)) => {
                if let Some(v) = decoded[*col].as_ref().unwrap().get_i64(row) {
                    set.insert(v);
                }
            }
            (AggSlot::DistinctF64(set), AggKind::CountDistinct(col)) => {
                if let Some(v) = decoded[*col].as_ref().unwrap().get_f64(row) {
                    set.insert(canonical_f64_bits(v));
                }
            }
            (AggSlot::DistinctUtf8(set, is_bp), AggKind::CountDistinct(col)) => {
                if let Some(b) = decoded[*col].as_ref().unwrap().get_str_bytes(row) {
                    let tb = if *is_bp { trim_bpchar_bytes(b) } else { b };
                    if !set.contains(tb) {
                        set.insert(tb.to_vec());
                    }
                }
            }
            _ => {
                let _ = col_types;
            }
        }
    }
    Ok(())
}

fn agg_slot_to_key_value(
    slot: &AggSlot,
    agg: &AggItem,
    col_types: &[ColType],
    dialect: SqlDialect,
) -> Result<KeyValue, String> {
    Ok(match (slot, &agg.kind) {
        (AggSlot::Count(c), _) => KeyValue::I64(*c as i64),
        (AggSlot::SumI128 { sum, count }, AggKind::SumCol { .. }) => {
            if *count == 0 {
                if dialect.is_clickhouse() {
                    KeyValue::I64(0)
                } else {
                    KeyValue::Null
                }
            } else {
                i64::try_from(*sum)
                    .map(KeyValue::I64)
                    .map_err(|_| "SUM overflowed i64".to_string())?
            }
        }
        (AggSlot::SumI128 { sum, count }, AggKind::AvgCol { .. }) => {
            if *count == 0 {
                KeyValue::Null
            } else {
                KeyValue::F64((*sum as f64) / (*count as f64))
            }
        }
        (
            AggSlot::SumF64 {
                sum,
                count,
                overflowed,
            },
            AggKind::SumCol { .. },
        ) => {
            if *count == 0 {
                if dialect.is_clickhouse() {
                    KeyValue::F64(0.0)
                } else {
                    KeyValue::Null
                }
            } else if *overflowed {
                return Err("value out of range: overflow".to_string());
            } else {
                KeyValue::F64(*sum)
            }
        }
        (
            AggSlot::SumF64 {
                sum,
                count,
                overflowed,
            },
            AggKind::AvgCol { .. },
        ) => {
            if *count == 0 {
                KeyValue::Null
            } else if *overflowed {
                return Err("value out of range: overflow".to_string());
            } else {
                KeyValue::F64(*sum / (*count as f64))
            }
        }
        (
            AggSlot::AvgLen { sum_bytes, count },
            AggKind::SumOctetLength(_) | AggKind::SumCharLength(_),
        ) => {
            if *count == 0 {
                if dialect.is_clickhouse() {
                    KeyValue::I64(0)
                } else {
                    KeyValue::Null
                }
            } else {
                KeyValue::I64(*sum_bytes as i64)
            }
        }
        (AggSlot::AvgLen { sum_bytes, count }, _) => {
            if *count == 0 {
                KeyValue::Null
            } else {
                KeyValue::F64((*sum_bytes as f64) / (*count as f64))
            }
        }
        (AggSlot::MinI64(v), AggKind::MinCol(c)) | (AggSlot::MaxI64(v), AggKind::MaxCol(c)) => {
            match v {
                None => KeyValue::Null,
                Some(x) => match col_types[*c] {
                    ColType::Bool => KeyValue::Bool(*x != 0),
                    ColType::I16 => KeyValue::I16(*x as i16),
                    ColType::I32 => KeyValue::I32(*x as i32),
                    ColType::Date32 => KeyValue::Date32(*x as i32),
                    ColType::TsMicro => KeyValue::TsMicro(*x),
                    _ => KeyValue::I64(*x),
                },
            }
        }
        (AggSlot::MinF64(v), _) | (AggSlot::MaxF64(v), _) => {
            v.map_or(KeyValue::Null, KeyValue::F64)
        }
        (AggSlot::MinStr(v, _), _) | (AggSlot::MaxStr(v, _), _) => match v {
            None => KeyValue::Null,
            Some(b) => KeyValue::Utf8(unsafe { std::str::from_utf8_unchecked(b) }.to_string()),
        },
        (AggSlot::DistinctI64(s), _) => KeyValue::I64(s.len() as i64),
        (AggSlot::DistinctF64(s), _) => KeyValue::I64(s.len() as i64),
        (AggSlot::DistinctUtf8(s, _), _) => KeyValue::I64(s.len() as i64),
        _ => KeyValue::Null,
    })
}

#[inline]
pub(super) fn passes_having(having: Option<HavingPred>, count_star: u64) -> bool {
    match having {
        None => true,
        Some(HavingPred::CountStarCmp { op, val }) => match op {
            CmpOp::Eq => count_star == val,
            CmpOp::Neq => count_star != val,
            CmpOp::Lt => count_star < val,
            CmpOp::LtEq => count_star <= val,
            CmpOp::Gt => count_star > val,
            CmpOp::GtEq => count_star >= val,
        },
    }
}

#[inline]
pub(super) fn hash_u128_bucket(k: u128) -> usize {
    let lo = k as u64;
    let hi = (k >> 64) as u64;
    let mixed = lo.wrapping_mul(0x9E3779B97F4A7C15) ^ hi.wrapping_mul(0xBF58476D1CE4E5B9);
    ((mixed ^ (mixed >> 30)).wrapping_mul(0x94D049BB133111EB) >> 56) as usize
}

#[inline]
fn hash_i64_bucket(k: i64) -> usize {
    (((k as u64).wrapping_mul(0x9E3779B97F4A7C15)) >> 56) as usize
}

pub(super) struct InlineNumPlan {
    pub(super) num_slots: Vec<(usize, bool)>,
    pub(super) agg_map: Vec<Option<usize>>,
}

fn try_build_inline_num_plan(aggs: &[AggItem], col_types: &[ColType]) -> Option<InlineNumPlan> {
    let mut num_slots: Vec<(usize, bool)> = Vec::new();
    let mut agg_map = Vec::with_capacity(aggs.len());
    for a in aggs {
        match a.kind {
            AggKind::CountStar => agg_map.push(None),
            AggKind::SumCol { col, add_const: 0 }
                if matches!(col_types[col], ColType::I16 | ColType::I32) =>
            {
                if num_slots.len() >= 2 {
                    return None;
                }
                let idx = num_slots.len();
                num_slots.push((col, false));
                agg_map.push(Some(idx));
            }
            AggKind::AvgCol { col, add_const: 0 }
                if matches!(col_types[col], ColType::I16 | ColType::I32) =>
            {
                if num_slots.len() >= 2 {
                    return None;
                }
                let idx = num_slots.len();
                num_slots.push((col, true));
                agg_map.push(Some(idx));
            }
            _ => return None,
        }
    }
    Some(InlineNumPlan { num_slots, agg_map })
}

/// Detect single UTF-8 column (plus optional `ConstI64` keys).
fn detect_single_utf8_key(group_keys: &[GroupKeyExpr], col_types: &[ColType]) -> Option<usize> {
    let mut found: Option<usize> = None;
    for gk in group_keys {
        match gk {
            GroupKeyExpr::ConstI64(_) => {}
            GroupKeyExpr::Col(c) if col_types[*c] == ColType::Utf8 => {
                if found.is_some() {
                    return None;
                }
                found = Some(*c);
            }
            _ => return None,
        }
    }
    found
}

/// Detect `GROUP BY single_utf8_col` with ONLY `COUNT(DISTINCT single_int_col)`.
fn detect_utf8_distinct_i64(
    group_keys: &[GroupKeyExpr],
    aggs: &[AggItem],
    col_types: &[ColType],
) -> Option<(usize, usize)> {
    if group_keys.len() != 1 || aggs.len() != 1 {
        return None;
    }
    let GroupKeyExpr::Col(str_col) = group_keys[0] else {
        return None;
    };
    if col_types[str_col] != ColType::Utf8 {
        return None;
    }
    let AggKind::CountDistinct(dist_col) = aggs[0].kind else {
        return None;
    };
    if matches!(
        col_types[dist_col],
        ColType::Bool
            | ColType::I16
            | ColType::I32
            | ColType::I64
            | ColType::Date32
            | ColType::TsMicro
    ) {
        Some((str_col, dist_col))
    } else {
        None
    }
}

/// Output of a specialized `GROUP BY` strategy.
enum SpecializedResult {
    /// Candidate group rows; the caller orders, limits and serializes them.
    Raw(Vec<Vec<KeyValue>>),
    /// The exact final rows, already ordered and cut to `OFFSET .. OFFSET + LIMIT`.
    Final(Vec<Vec<KeyValue>>),
}

/// Specialized top-K strategies, tried in strict cost order; `None` when none applies
/// (the caller runs the general hash aggregation). Each strategy checks its own
/// preconditions and declines without reading rows when they do not hold:
///
/// 1. [`run_header_count_topk`](super::dict_header::run_header_count_topk): `COUNT(*)`
///    top-K on one dictionary key, unfiltered or `col <> ''`, from dictionary statistics
///    alone (zero row reads).
/// 2. [`run_single_part_code_keyed`](super::code_keyed::run_single_part_code_keyed):
///    `ORDER BY COUNT(*) DESC LIMIT` over one part, hashing dictionary codes instead of
///    values; yields the final rows.
#[allow(clippy::too_many_arguments)]
fn try_specialized_group_by(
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
    topk_mode: BucketTopKMode,
    count_only: bool,
    workers: usize,
) -> Result<Option<SpecializedResult>, String> {
    use SpecializedResult::{Final, Raw};

    if let BucketTopKMode::CountDescLimit(k) = topk_mode {
        if count_only {
            if let Some(rows) = super::dict_header::run_header_count_topk(
                desc, filter, group_keys, col_types, outputs, having, k, workers,
            )? {
                return Ok(Some(Raw(rows)));
            }
        }
    }

    if let Some(l) = limit {
        if let Some(rows) = super::code_keyed::run_single_part_code_keyed(
            desc, filter, chunks, group_keys, aggs, col_types, outputs, having, order_by, l,
            offset, workers,
        )? {
            return Ok(Some(Final(rows)));
        }
    }
    Ok(None)
}

/// Main entrypoint for native two-level `GROUP BY` execution.
#[allow(clippy::too_many_arguments)]
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn exec_group_by(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    group_keys: &[GroupKeyExpr],
    aggs: &[AggItem],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    order_by: &[GroupOrderSpec],
    limit: Option<usize>,
    offset: usize,
    workers: usize,
) -> Result<Vec<Value>, String> {
    exec_group_by_with_stats(
        desc,
        filter,
        group_keys,
        aggs,
        outputs,
        having,
        order_by,
        limit,
        offset,
        workers,
        0,
        SqlDialect::Postgres,
    )
    .map(|(rows, _)| rows)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn plan_explain_group_by(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    group_keys: &[GroupKeyExpr],
    aggs: &[AggItem],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    order_by: &[GroupOrderSpec],
    limit: Option<usize>,
    offset: usize,
) -> Result<ExecStats, String> {
    let col_types: Vec<ColType> = desc
        .schema
        .fields()
        .iter()
        .map(|f| ColType::from_arrow(f.data_type()))
        .collect::<Result<Vec<_>, _>>()?;
    let parts_total = desc.total_parts();
    let granules_total = desc.total_granules();
    let has_bpchar_key = group_keys.iter().any(|gk| match gk {
        GroupKeyExpr::Col(c) => desc.is_bpchar(*c),
        GroupKeyExpr::CaseWhenZero { then_col, .. } => desc.is_bpchar(*then_col),
        GroupKeyExpr::RegexpReplace { col, .. } => desc.is_bpchar(*col),
        _ => false,
    });
    let count_only = aggs.iter().all(|a| matches!(a.kind, AggKind::CountStar));
    let capped_limit = limit.map(|l| l.min(MAX_RESULT_ROWS + 1));
    if capped_limit == Some(0) {
        return Ok(ExecStats {
            execution_path: ExecPath::FastPath,
            mode: "group_by",
            parts_total,
            parts_pruned: parts_total,
            granules_total,
            granules_scanned: 0,
            granules_pruned: granules_total,
            rows_scanned: 0,
            peak_memory_bytes: 0,
            projection_used: None,
        });
    }
    let topk_mode = detect_bucket_topk_mode(aggs, outputs, order_by, capped_limit, offset);
    if !has_bpchar_key && count_only && matches!(topk_mode, BucketTopKMode::CountDescLimit(_)) {
        if super::dict_header::can_header_count_topk(desc, filter, group_keys, &col_types, having)?
        {
            return Ok(ExecStats {
                execution_path: ExecPath::FastPath,
                mode: "dict_header_topk",
                parts_total,
                parts_pruned: parts_total,
                granules_total,
                granules_scanned: 0,
                granules_pruned: granules_total,
                rows_scanned: 0,
                peak_memory_bytes: 0,
                projection_used: None,
            });
        }
    }
    let (_, mut stats) = build_pruned_chunks_with_stats(&desc.parts, filter, 1)?;
    stats.add_pre_pruned(desc.pruned_parts, desc.pruned_granules);
    stats.execution_path = ExecPath::FastPath;
    stats.mode = "group_by";
    stats.rows_scanned = 0;
    Ok(stats)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn exec_group_by_with_stats(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    group_keys: &[GroupKeyExpr],
    aggs: &[AggItem],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    order_by: &[GroupOrderSpec],
    limit: Option<usize>,
    offset: usize,
    workers: usize,
    max_memory_mb: usize,
    dialect: SqlDialect,
) -> Result<(Vec<Value>, ExecStats), String> {
    let col_types: Vec<ColType> = desc
        .schema
        .fields()
        .iter()
        .map(|f| ColType::from_arrow(f.data_type()))
        .collect::<Result<Vec<_>, _>>()?;

    let regexes: Vec<Option<CompiledRegexpReplace>> = group_keys
        .iter()
        .map(|gk| match gk {
            GroupKeyExpr::RegexpReplace {
                pattern,
                replacement,
                ..
            } => CompiledRegexpReplace::compile(pattern, replacement).map(Some),
            _ => Ok(None),
        })
        .collect::<Result<Vec<_>, _>>()?;

    let capped_limit = limit.map(|l| l.min(MAX_RESULT_ROWS + 1));
    if capped_limit == Some(0) {
        let parts_total = desc.total_parts();
        let granules_total = desc.total_granules();
        return Ok((
            Vec::new(),
            ExecStats {
                execution_path: ExecPath::FastPath,
                mode: "group_by",
                parts_total,
                parts_pruned: parts_total,
                granules_total,
                granules_scanned: 0,
                granules_pruned: granules_total,
                rows_scanned: 0,
                peak_memory_bytes: 0,
                projection_used: None,
            },
        ));
    }

    let mut needed_cols: BTreeSet<usize> = BTreeSet::new();
    for gk in group_keys {
        match gk {
            GroupKeyExpr::Col(c)
            | GroupKeyExpr::ColAddConst { col: c, .. }
            | GroupKeyExpr::Extract { col: c, .. }
            | GroupKeyExpr::DateTrunc { col: c, .. }
            | GroupKeyExpr::RegexpReplace { col: c, .. } => {
                needed_cols.insert(*c);
            }
            GroupKeyExpr::CaseWhenZero {
                cond_cols,
                then_col,
                ..
            } => {
                for &c in cond_cols {
                    needed_cols.insert(c);
                }
                needed_cols.insert(*then_col);
            }
            GroupKeyExpr::ConstI64(_) => {}
        }
    }
    for a in aggs {
        match a.kind {
            AggKind::CountStar | AggKind::CountNull => {}
            AggKind::CountCol(c)
            | AggKind::CountDistinct(c)
            | AggKind::SumCol { col: c, .. }
            | AggKind::AvgCol { col: c, .. }
            | AggKind::SumOctetLength(c)
            | AggKind::SumCharLength(c)
            | AggKind::AvgOctetLength(c)
            | AggKind::AvgCharLength(c)
            | AggKind::MinCol(c)
            | AggKind::MaxCol(c) => {
                needed_cols.insert(c);
            }
        }
    }
    let needed_col_list: Vec<usize> = needed_cols.into_iter().collect();
    let num_schema_cols = col_types.len();
    let pg_oids = desc.pg_oids_from_parts();
    let has_bpchar_key = group_keys.iter().any(|gk| match gk {
        GroupKeyExpr::Col(c) => desc.is_bpchar(*c),
        GroupKeyExpr::CaseWhenZero { then_col, .. } => desc.is_bpchar(*then_col),
        GroupKeyExpr::RegexpReplace { col, .. } => desc.is_bpchar(*col),
        _ => false,
    });

    let count_only = aggs.iter().all(|a| matches!(a.kind, AggKind::CountStar));
    let topk_mode = detect_bucket_topk_mode(aggs, outputs, order_by, capped_limit, offset);
    let (chunks, mut scan_stats) = build_pruned_chunks_with_stats(&desc.parts, filter, workers)?;
    scan_stats.add_pre_pruned(desc.pruned_parts, desc.pruned_granules);
    scan_stats.execution_path = ExecPath::FastPath;
    scan_stats.mode = "group_by";
    let budget = MemoryBudget::new(super::max_memory_bytes_from_mb(max_memory_mb));
    let hasher_state = RandomState::with_seeds(0x517cc1b727220a95, 0x1, 0x2, 0x3);

    // Check specialized fast paths in priority order:
    let single_int_col: Option<(usize, bool)> = if group_keys.len() == 1 {
        match &group_keys[0] {
            GroupKeyExpr::Col(c)
                if matches!(
                    col_types[*c],
                    ColType::Bool
                        | ColType::I16
                        | ColType::I32
                        | ColType::I64
                        | ColType::Date32
                        | ColType::TsMicro
                ) =>
            {
                Some((*c, false))
            }
            GroupKeyExpr::DateTrunc {
                col: c,
                unit: TimeUnit::Minute,
            } => Some((*c, true)),
            _ => None,
        }
    } else if group_keys.iter().all(|gk| match gk {
        GroupKeyExpr::Col(c) | GroupKeyExpr::ColAddConst { col: c, .. } => {
            matches!(col_types[*c], ColType::I16 | ColType::I32 | ColType::I64)
        }
        _ => false,
    }) {
        let first_col = match &group_keys[0] {
            GroupKeyExpr::Col(c) | GroupKeyExpr::ColAddConst { col: c, .. } => *c,
            _ => unreachable!(),
        };
        if group_keys.iter().all(|gk| match gk {
            GroupKeyExpr::Col(c) | GroupKeyExpr::ColAddConst { col: c, .. } => *c == first_col,
            _ => false,
        }) {
            Some((first_col, false))
        } else {
            None
        }
    } else {
        None
    };

    let pair_int_cols: Option<(usize, usize)> = if single_int_col.is_none() && group_keys.len() == 2
    {
        match (&group_keys[0], &group_keys[1]) {
            (GroupKeyExpr::Col(c0), GroupKeyExpr::Col(c1))
                if matches!(
                    col_types[*c0],
                    ColType::I16 | ColType::I32 | ColType::I64 | ColType::Date32 | ColType::TsMicro
                ) && matches!(
                    col_types[*c1],
                    ColType::I16 | ColType::I32 | ColType::I64 | ColType::Date32 | ColType::TsMicro
                ) =>
            {
                Some((*c0, *c1))
            }
            _ => None,
        }
    } else {
        None
    };

    let mut used_header_topk = false;
    let specialized_rows = if has_bpchar_key {
        None
    } else {
        match try_specialized_group_by(
            desc,
            filter,
            &chunks,
            group_keys,
            aggs,
            &col_types,
            outputs,
            having,
            order_by,
            capped_limit,
            offset,
            topk_mode,
            count_only,
            workers,
        )? {
            Some(SpecializedResult::Final(rows)) => {
                if rows.len() > MAX_RESULT_ROWS {
                    return Err(
                        "prototype output limit is 10000 rows; use aggregation or LIMIT".into(),
                    );
                }
                if capped_limit == Some(0) {
                    scan_stats.parts_pruned = scan_stats.parts_total;
                    scan_stats.granules_scanned = 0;
                    scan_stats.granules_pruned = scan_stats.granules_total;
                    scan_stats.rows_scanned = 0;
                }
                let json_rows =
                    serialize_output_rows(&rows, group_keys, aggs, outputs, &col_types)?;
                return Ok((json_rows, scan_stats));
            }
            Some(SpecializedResult::Raw(rows)) => {
                used_header_topk = true;
                Some(rows)
            }
            None => None,
        }
    };
    let single_str_key = if count_only {
        detect_single_utf8_key(group_keys, &col_types)
    } else {
        None
    };

    let mut final_rows: Vec<Vec<KeyValue>> = if let Some(rows) = specialized_rows {
        rows
    } else if let Some((col, is_trunc_min)) = single_int_col {
        if count_only {
            if let BucketTopKMode::CountDescLimit(k) = topk_mode {
                if k <= 1024 {
                    super::group_by_fast::run_i64_count_topk_radix(
                        desc,
                        filter,
                        &chunks,
                        col,
                        is_trunc_min,
                        group_keys,
                        &col_types,
                        outputs,
                        having,
                        k,
                        workers,
                    )?
                } else {
                    run_i64_count_only(
                        desc,
                        filter,
                        &chunks,
                        col,
                        is_trunc_min,
                        group_keys,
                        &col_types,
                        outputs,
                        having,
                        topk_mode,
                        workers,
                    )?
                }
            } else {
                run_i64_count_only(
                    desc,
                    filter,
                    &chunks,
                    col,
                    is_trunc_min,
                    group_keys,
                    &col_types,
                    outputs,
                    having,
                    topk_mode,
                    workers,
                )?
            }
        } else if let Some(dplan) =
            super::group_by_fast::detect_i32_distinct_num(group_keys, aggs, &col_types)
        {
            match super::group_by_fast::run_i32_distinct_num(
                desc,
                filter,
                &chunks,
                &dplan,
                &needed_col_list,
                num_schema_cols,
                &col_types,
                outputs,
                having,
                workers,
                dialect,
            ) {
                Ok(rows) => rows,
                Err(e) if e == "FALLBACK_NULLS" => run_i64_general(
                    desc,
                    filter,
                    &chunks,
                    col,
                    is_trunc_min,
                    group_keys,
                    aggs,
                    &needed_col_list,
                    num_schema_cols,
                    &col_types,
                    &pg_oids,
                    outputs,
                    having,
                    topk_mode,
                    workers,
                    dialect,
                )?,
                Err(e) => return Err(e),
            }
        } else if let Some(avglen_plan) =
            super::group_by_fast::detect_i32_avg_len_count(group_keys, aggs, &col_types)
                .filter(|p| !desc.is_bpchar(p.str_col))
        {
            match super::group_by_fast::run_i32_avg_len_count(
                desc,
                filter,
                &chunks,
                &avglen_plan,
                aggs,
                &col_types,
                outputs,
                having,
                workers,
                dialect,
            ) {
                Ok(rows) => rows,
                Err(e) if e == "FALLBACK_NULLS" => run_i64_general(
                    desc,
                    filter,
                    &chunks,
                    col,
                    is_trunc_min,
                    group_keys,
                    aggs,
                    &needed_col_list,
                    num_schema_cols,
                    &col_types,
                    &pg_oids,
                    outputs,
                    having,
                    topk_mode,
                    workers,
                    dialect,
                )?,
                Err(e) => return Err(e),
            }
        } else {
            run_i64_general(
                desc,
                filter,
                &chunks,
                col,
                is_trunc_min,
                group_keys,
                aggs,
                &needed_col_list,
                num_schema_cols,
                &col_types,
                &pg_oids,
                outputs,
                having,
                topk_mode,
                workers,
                dialect,
            )?
        }
    } else if let Some((c0, c1)) = pair_int_cols {
        if count_only {
            run_u128_count_only(
                desc, filter, &chunks, c0, c1, &col_types, outputs, having, topk_mode, workers,
            )?
        } else if let Some(inline_plan) = try_build_inline_num_plan(aggs, &col_types) {
            run_u128_inline_num(
                desc,
                filter,
                &chunks,
                c0,
                c1,
                &inline_plan,
                &needed_col_list,
                num_schema_cols,
                &col_types,
                outputs,
                having,
                topk_mode,
                workers,
                dialect,
            )?
        } else {
            run_u128_general(
                desc,
                filter,
                &chunks,
                c0,
                c1,
                aggs,
                &needed_col_list,
                num_schema_cols,
                &col_types,
                &pg_oids,
                outputs,
                having,
                topk_mode,
                workers,
                dialect,
            )?
        }
    } else if let Some((str_col, dist_col)) = (!has_bpchar_key)
        .then(|| detect_utf8_distinct_i64(group_keys, aggs, &col_types))
        .flatten()
    {
        if having.is_none() {
            let distinct_top_k = if order_by.len() == 1
                && order_by[0].descending
                && matches!(
                    outputs[order_by[0].output_idx].item_ref,
                    GroupOutputRef::Agg(0)
                ) {
                capped_limit.map(|l| l.saturating_add(offset))
            } else {
                None
            };
            run_utf8_distinct_i64(
                desc,
                filter,
                &chunks,
                str_col,
                dist_col,
                outputs,
                distinct_top_k,
                workers,
                &hasher_state,
            )?
        } else {
            run_arena_general(
                desc,
                filter,
                &chunks,
                group_keys,
                aggs,
                &regexes,
                &needed_col_list,
                num_schema_cols,
                &col_types,
                &pg_oids,
                has_bpchar_key,
                outputs,
                having,
                topk_mode,
                workers,
                &hasher_state,
                &budget,
                dialect,
            )?
        }
    } else if count_only && !has_bpchar_key {
        if let Some(str_col) = single_str_key {
            if let BucketTopKMode::CountDescLimit(k) = topk_mode {
                if k <= 1024 {
                    super::group_by_fast::run_utf8_count_topk_radix(
                        desc, filter, &chunks, str_col, group_keys, outputs, having, k, workers,
                    )?
                } else {
                    run_utf8_count_only(
                        desc,
                        filter,
                        &chunks,
                        str_col,
                        group_keys,
                        outputs,
                        having,
                        topk_mode,
                        workers,
                        &hasher_state,
                        &budget,
                    )?
                }
            } else {
                run_utf8_count_only(
                    desc,
                    filter,
                    &chunks,
                    str_col,
                    group_keys,
                    outputs,
                    having,
                    topk_mode,
                    workers,
                    &hasher_state,
                    &budget,
                )?
            }
        } else if let BucketTopKMode::UnorderedLimit(k) = topk_mode {
            let has_col_add_const = group_keys
                .iter()
                .any(|gk| matches!(gk, GroupKeyExpr::ColAddConst { .. }));
            if having.is_none() && k > 0 && k <= MAX_RESULT_ROWS && !has_col_add_const {
                run_arena_count_unordered_limit(
                    desc,
                    filter,
                    &chunks,
                    group_keys,
                    &regexes,
                    &needed_col_list,
                    num_schema_cols,
                    &col_types,
                    outputs,
                    k,
                    workers,
                    &hasher_state,
                )?
            } else {
                run_arena_count_only(
                    desc,
                    filter,
                    &chunks,
                    group_keys,
                    &regexes,
                    &needed_col_list,
                    num_schema_cols,
                    &col_types,
                    outputs,
                    having,
                    topk_mode,
                    workers,
                    &hasher_state,
                    &budget,
                )?
            }
        } else if let Some(ips_plan) =
            super::group_by_fast::detect_int_plus_str_count(group_keys, &col_types)
        {
            match super::group_by_fast::run_int_plus_str_count(
                desc,
                filter,
                &chunks,
                &ips_plan,
                &needed_col_list,
                num_schema_cols,
                &col_types,
                outputs,
                having,
                topk_mode,
                workers,
                &hasher_state,
                &budget,
            ) {
                Ok(rows) => rows,
                Err(e) if e == "FALLBACK_NULLS" => run_arena_count_only(
                    desc,
                    filter,
                    &chunks,
                    group_keys,
                    &regexes,
                    &needed_col_list,
                    num_schema_cols,
                    &col_types,
                    outputs,
                    having,
                    topk_mode,
                    workers,
                    &hasher_state,
                    &budget,
                )?,
                Err(e) => return Err(e),
            }
        } else {
            run_arena_count_only(
                desc,
                filter,
                &chunks,
                group_keys,
                &regexes,
                &needed_col_list,
                num_schema_cols,
                &col_types,
                outputs,
                having,
                topk_mode,
                workers,
                &hasher_state,
                &budget,
            )?
        }
    } else if let Some(host_plan) = (!has_bpchar_key)
        .then(|| super::group_by_fast::detect_regexp_host_agg(group_keys, aggs))
        .flatten()
    {
        match super::group_by_fast::run_regexp_host_agg(
            desc,
            filter,
            &chunks,
            &host_plan,
            aggs,
            outputs,
            having,
            workers,
            &hasher_state,
            dialect,
        ) {
            Ok(rows) => rows,
            Err(e) if e == "FALLBACK_NULLS" => run_arena_general(
                desc,
                filter,
                &chunks,
                group_keys,
                aggs,
                &regexes,
                &needed_col_list,
                num_schema_cols,
                &col_types,
                &pg_oids,
                has_bpchar_key,
                outputs,
                having,
                topk_mode,
                workers,
                &hasher_state,
                &budget,
                dialect,
            )?,
            Err(e) => return Err(e),
        }
    } else {
        run_arena_general(
            desc,
            filter,
            &chunks,
            group_keys,
            aggs,
            &regexes,
            &needed_col_list,
            num_schema_cols,
            &col_types,
            &pg_oids,
            has_bpchar_key,
            outputs,
            having,
            topk_mode,
            workers,
            &hasher_state,
            &budget,
            dialect,
        )?
    };

    if !order_by.is_empty() {
        let output_is_bpchar: Vec<bool> = outputs
            .iter()
            .map(|o| match o.item_ref {
                GroupOutputRef::Key(ki) => match &group_keys[ki] {
                    GroupKeyExpr::Col(c) => desc.is_bpchar(*c),
                    GroupKeyExpr::CaseWhenZero { then_col, .. } => desc.is_bpchar(*then_col),
                    _ => false,
                },
                GroupOutputRef::Agg(ai) => match aggs[ai].kind {
                    AggKind::MinCol(c) | AggKind::MaxCol(c) => desc.is_bpchar(c),
                    _ => false,
                },
            })
            .collect();
        final_rows.sort_unstable_by(|a, b| cmp_output_rows(a, b, order_by, &output_is_bpchar));
    }

    let avail = final_rows.len().saturating_sub(offset);
    let out_len = match limit {
        Some(l) => avail.min(l),
        None => avail,
    };
    if out_len > MAX_RESULT_ROWS {
        return Err("prototype output limit is 10000 rows; use aggregation or LIMIT".into());
    }
    let sliced: Vec<Vec<KeyValue>> = match limit {
        Some(l) => final_rows.into_iter().skip(offset).take(l).collect(),
        None => final_rows.into_iter().skip(offset).collect(),
    };

    let json_rows = serialize_output_rows(&sliced, group_keys, aggs, outputs, &col_types)?;
    if used_header_topk {
        scan_stats.mode = "dict_header_topk";
        scan_stats.parts_pruned = scan_stats.parts_total;
        scan_stats.granules_scanned = 0;
        scan_stats.granules_pruned = scan_stats.granules_total;
        scan_stats.rows_scanned = 0;
    }
    scan_stats.peak_memory_bytes = scan_stats.peak_memory_bytes.max(budget.peak_bytes());
    Ok((json_rows, scan_stats))
}

/// Direct-slice UTF-8 `GROUP BY` + `COUNT(*)`.
/// Hashes `&data[s..e]` directly with ZERO `key_buf` copy, uses compact `u32` counts,
/// unified `PartCursorPool` (no double decompression), and move-largest-bucket merge!
#[allow(clippy::too_many_arguments)]
fn run_utf8_count_only(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    str_col: usize,
    group_keys: &[GroupKeyExpr],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    topk_mode: BucketTopKMode,
    workers: usize,
    hasher_state: &RandomState,
    budget: &MemoryBudget,
) -> Result<Vec<Vec<KeyValue>>, String> {
    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);

    let thread_buckets: Vec<(Vec<ArenaBucket<u32>>, u64)> =
        crate::exec_v2::pool::run_parallel(thread_count, |_| {
            let parts = &desc.parts;
            let err_ref = &first_err;
            let next_ref = &next_chunk;
            let hs = hasher_state.clone();
            {
                let mut buckets: Vec<ArenaBucket<u32>> =
                    (0..NUM_BUCKETS).map(|_| ArenaBucket::new()).collect();
                let mut buckets_guard = MemGuard::empty(budget);
                let mut null_cnt = 0u64;
                let mut cur_part: Option<usize> = None;
                let mut pool = PartCursorPool::new();
                let mut ordered_preds: Vec<&NativePred> = Vec::new();

                loop {
                    if err_ref.lock().unwrap().is_some() || budget.is_cancelled() {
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
                    let res =
                        (|| -> Result<(), String> {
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
                                let raw = decode_col(part, &mut pool.cursors, str_col, g, g_rows)?;
                                match (&raw, &sel) {
                                    // Ultra-fast null-free Plain UTF-8 direct slice loop!
                                    (
                                        RawGranule::Utf8Plain {
                                            valid: None,
                                            offsets,
                                            data,
                                            ..
                                        },
                                        Selection::All,
                                    ) => {
                                        let mut prev_off = 0usize;
                                        for r in 0..g_rows {
                                            let end = offsets[r + 1] as usize;
                                            let slice = &data[prev_off..end];
                                            prev_off = end;
                                            let h = hs.hash_one(slice);
                                            *buckets[(h >> 56) as usize].get_or_insert_with(
                                                h,
                                                slice,
                                                || 0u32,
                                            ) += 1;
                                        }
                                    }
                                    _ => {
                                        let mut step =
                                            |r: usize| {
                                                if let Some(slice) = raw.get_str_bytes(r) {
                                                    let h = hs.hash_one(slice);
                                                    *buckets[(h >> 56) as usize]
                                                        .get_or_insert_with(h, slice, || 0u32) += 1;
                                                } else {
                                                    null_cnt += 1;
                                                }
                                            };
                                        match &sel {
                                            Selection::All => (0..g_rows).for_each(&mut step),
                                            Selection::Rows(rs) => {
                                                rs.iter().for_each(|&r| step(r as usize))
                                            }
                                            Selection::None => {}
                                        }
                                    }
                                }
                                buckets_guard.resize(arena_buckets_bytes(&buckets))?;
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
    budget.check_not_cancelled()?;

    let total_null: u64 = thread_buckets.iter().map(|(_, nc)| *nc).sum();
    let mut per_bucket: Vec<Vec<ArenaBucket<u32>>> = (0..NUM_BUCKETS)
        .map(|_| Vec::with_capacity(thread_buckets.len()))
        .collect();
    for (tb, _) in thread_buckets {
        for (b, ab) in tb.into_iter().enumerate() {
            if !ab.table.is_empty() {
                per_bucket[b].push(ab);
            }
        }
    }
    let bucket_slots: Vec<Mutex<Option<Vec<ArenaBucket<u32>>>>> = per_bucket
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
                    let mut abs = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                    let Some(mut merged) = take_largest(&mut abs, |a| a.table.len()) else {
                        continue;
                    };
                    for ab in abs {
                        for (h, off, len, cnt) in ab.table {
                            let key = &ab.arena[off as usize..(off + len) as usize];
                            *merged.get_or_insert_with(h, key, || 0u32) += cnt;
                        }
                    }

                    let emit = |s_opt: Option<&[u8]>, cnt: u64| -> Vec<KeyValue> {
                        let str_kv = match s_opt {
                            Some(b) => KeyValue::Utf8(
                                unsafe { std::str::from_utf8_unchecked(b) }.to_string(),
                            ),
                            None => KeyValue::Null,
                        };
                        outputs
                            .iter()
                            .map(|o| match o.item_ref {
                                GroupOutputRef::Agg(_) => KeyValue::I64(cnt as i64),
                                GroupOutputRef::Key(ki) => match group_keys[ki] {
                                    GroupKeyExpr::ConstI64(k) => KeyValue::I64(k),
                                    _ => str_kv.clone(),
                                },
                            })
                            .collect()
                    };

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
                                } else if let Some(&Reverse((min_cnt, _, _))) = heap.peek() {
                                    if cnt > min_cnt {
                                        heap.pop();
                                        heap.push(Reverse((cnt, off, len)));
                                    }
                                }
                            }
                            for Reverse((cnt, off, len)) in heap {
                                let key = &merged.arena[off as usize..(off + len) as usize];
                                rows_out.push(emit(Some(key), cnt as u64));
                            }
                        }
                        _ => {
                            for (_, off, len, cnt) in merged.table {
                                if !passes_having(having, cnt as u64) {
                                    continue;
                                }
                                let key = &merged.arena[off as usize..(off + len) as usize];
                                rows_out.push(emit(Some(key), cnt as u64));
                            }
                        }
                    }
                }
                rows_out
            }
        });

    let mut all: Vec<Vec<KeyValue>> = bucket_rows.into_iter().flatten().collect();
    if total_null > 0 && passes_having(having, total_null) {
        all.push(
            outputs
                .iter()
                .map(|o| match o.item_ref {
                    GroupOutputRef::Agg(_) => KeyValue::I64(total_null as i64),
                    GroupOutputRef::Key(ki) => match group_keys[ki] {
                        GroupKeyExpr::ConstI64(k) => KeyValue::I64(k),
                        _ => KeyValue::Null,
                    },
                })
                .collect(),
        );
    }
    Ok(all)
}

/// Two-stage flat `(u32, i64)` dedup for `GROUP BY single_utf8_col` +
/// `COUNT(DISTINCT single_int_col)`, with zero per-group `AHashSet`s.
#[allow(clippy::too_many_arguments)]
fn run_utf8_distinct_i64(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    str_col: usize,
    dist_col: usize,
    outputs: &[GroupOutputItem],
    top_k: Option<usize>,
    workers: usize,
    hasher_state: &RandomState,
) -> Result<Vec<Vec<KeyValue>>, String> {
    struct ThreadDistinctScatter {
        entries: Vec<(u64, u32, u32, i64)>,
        null_entries: Vec<(u64, u32, u32)>,
        arena: Vec<u8>,
    }
    impl ThreadDistinctScatter {
        fn new() -> Self {
            Self {
                entries: Vec::new(),
                null_entries: Vec::new(),
                arena: Vec::new(),
            }
        }
        #[inline]
        fn push(&mut self, hash: u64, key: &[u8], dv: i64) {
            let off = self.arena.len() as u32;
            let len = key.len() as u32;
            self.arena.extend_from_slice(key);
            self.entries.push((hash, off, len, dv));
        }
        #[inline]
        fn push_null(&mut self, hash: u64, key: &[u8]) {
            let off = self.arena.len() as u32;
            let len = key.len() as u32;
            self.arena.extend_from_slice(key);
            self.null_entries.push((hash, off, len));
        }
        #[inline]
        fn is_empty(&self) -> bool {
            self.entries.is_empty() && self.null_entries.is_empty()
        }
    }

    let fused_nonempty = matches!(
        filter,
        Some(NativePred::Cmp {
            col: fc,
            op: crate::exec_v2::plan::CmpOp::Neq,
            val: KeyValue::Utf8(s),
        }) if *fc == str_col && s.is_empty()
    );
    let needed = [str_col, dist_col];
    let num_schema_cols = desc.schema.fields().len();
    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);

    const DISTINCT_BUCKETS: usize = 64;
    let thread_buckets: Vec<(Vec<ThreadDistinctScatter>, Vec<i64>, bool)> =
        crate::exec_v2::pool::run_parallel(thread_count, |_| {
            let parts = &desc.parts;
            let err_ref = &first_err;
            let next_ref = &next_chunk;
            let hs = hasher_state.clone();
            {
                let mut buckets: Vec<ThreadDistinctScatter> = (0..DISTINCT_BUCKETS)
                    .map(|_| ThreadDistinctScatter::new())
                    .collect();
                let mut null_vals: Vec<i64> = Vec::new();
                let mut has_null_key = false;
                let mut cur_part: Option<usize> = None;
                let mut pool = PartCursorPool::new();
                let mut ordered_preds: Vec<&NativePred> = Vec::new();
                let mut nonempty_rows: Vec<u16> = Vec::with_capacity(1024);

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
                            if fused_nonempty {
                                // Late-materialize `dist_col` (e.g. UserID): decode cheap LZ4
                                // `str_col` first and skip granules with 0 non-empty strings!
                                let s_raw = crate::exec_v2::filter::decode_col(
                                    part,
                                    &mut pool.cursors,
                                    str_col,
                                    g,
                                    g_rows,
                                )?;
                                nonempty_rows.clear();
                                if let RawGranule::Utf8Plain {
                                    valid: None,
                                    offsets,
                                    ..
                                } = s_raw
                                {
                                    if offsets[g_rows] == 0 {
                                        continue;
                                    }
                                    for r in 0..g_rows {
                                        if offsets[r] != offsets[r + 1] {
                                            nonempty_rows.push(r as u16);
                                        }
                                    }
                                } else if let RawGranule::Utf8Dict {
                                    valid: None,
                                    codes_bytes,
                                    dict,
                                    ..
                                } = s_raw
                                {
                                    if let Some(ec) = dict.empty_code() {
                                        for (r, c2) in codes_bytes.chunks_exact(2).enumerate() {
                                            if u16::from_le_bytes([c2[0], c2[1]]) != ec as u16 {
                                                nonempty_rows.push(r as u16);
                                            }
                                        }
                                    } else {
                                        for r in 0..g_rows {
                                            nonempty_rows.push(r as u16);
                                        }
                                    }
                                } else {
                                    for r in 0..g_rows {
                                        if let Some(sb) = s_raw.get_str_bytes(r) {
                                            if !sb.is_empty() {
                                                nonempty_rows.push(r as u16);
                                            }
                                        }
                                    }
                                }
                                if nonempty_rows.is_empty() {
                                    continue;
                                }
                                let decoded = pool.load_and_decode(
                                    part,
                                    &needed,
                                    g,
                                    g_rows,
                                    num_schema_cols,
                                )?;
                                let s_raw = decoded[str_col].as_ref().unwrap();
                                let d_raw = decoded[dist_col].as_ref().unwrap();
                                let mut prev_slice: &[u8] = b"";
                                let mut prev_dv: i64 = 0;
                                let mut has_prev = false;
                                let mut prev_null_slice: &[u8] = b"";
                                let mut has_prev_null = false;
                                for &r16 in &nonempty_rows {
                                    let r = r16 as usize;
                                    let slice = s_raw.get_str_bytes(r).unwrap();
                                    let Some(dv) = d_raw.get_i64(r) else {
                                        if has_prev_null && slice == prev_null_slice {
                                            continue;
                                        }
                                        has_prev_null = true;
                                        prev_null_slice = slice;
                                        let h = hs.hash_one(slice);
                                        buckets[(h >> 58) as usize].push_null(h, slice);
                                        continue;
                                    };
                                    if has_prev && dv == prev_dv && slice == prev_slice {
                                        continue;
                                    }
                                    has_prev = true;
                                    prev_dv = dv;
                                    prev_slice = slice;
                                    let h = hs.hash_one(slice);
                                    buckets[(h >> 58) as usize].push(h, slice, dv);
                                }
                                continue;
                            }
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
                                pool.load_and_decode(part, &needed, g, g_rows, num_schema_cols)?;
                            let s_raw = decoded[str_col].as_ref().unwrap();
                            let d_raw = decoded[dist_col].as_ref().unwrap();

                            let mut step =
                                |r: usize| match (s_raw.get_str_bytes(r), d_raw.get_i64(r)) {
                                    (Some(slice), Some(dv)) => {
                                        let h = hs.hash_one(slice);
                                        buckets[(h >> 58) as usize].push(h, slice, dv);
                                    }
                                    (Some(slice), None) => {
                                        let h = hs.hash_one(slice);
                                        buckets[(h >> 58) as usize].push_null(h, slice);
                                    }
                                    (None, Some(dv)) => {
                                        has_null_key = true;
                                        null_vals.push(dv);
                                    }
                                    (None, None) => {
                                        has_null_key = true;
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
                (buckets, null_vals, has_null_key)
            }
        });

    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }

    let mut null_all: Vec<i64> = Vec::new();
    let mut has_null_key = false;
    let mut per_bucket: Vec<Vec<ThreadDistinctScatter>> = (0..DISTINCT_BUCKETS)
        .map(|_| Vec::with_capacity(thread_buckets.len()))
        .collect();
    for (tb, mut nv, t_null) in thread_buckets {
        has_null_key |= t_null;
        null_all.append(&mut nv);
        for (b, tds) in tb.into_iter().enumerate() {
            if !tds.is_empty() {
                per_bucket[b].push(tds);
            }
        }
    }
    let bucket_slots: Vec<Mutex<Option<Vec<ThreadDistinctScatter>>>> = per_bucket
        .into_iter()
        .map(|v| Mutex::new(Some(v)))
        .collect();
    let next_b = AtomicUsize::new(0);
    let merge_workers = workers.min(DISTINCT_BUCKETS);

    let bucket_rows: Vec<Vec<Vec<KeyValue>>> =
        crate::exec_v2::pool::run_parallel(merge_workers, |_| {
            let slots_ref = &bucket_slots;
            let nb_ref = &next_b;
            {
                let mut rows_out = Vec::new();
                loop {
                    let b = nb_ref.fetch_add(1, AtomOrd::Relaxed);
                    if b >= DISTINCT_BUCKETS {
                        break;
                    }
                    let tdss = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                    let total_pairs: usize = tdss.iter().map(|x| x.entries.len()).sum();
                    let total_nulls: usize = tdss.iter().map(|x| x.null_entries.len()).sum();
                    if total_pairs == 0 && total_nulls == 0 {
                        continue;
                    }
                    let total_keys = total_pairs + total_nulls;
                    let total_arena: usize = tdss.iter().map(|x| x.arena.len()).sum();
                    let mut merged_dict: ArenaBucket<u32> = ArenaBucket::with_capacity(
                        (total_keys / 2).max(64),
                        (total_arena / 2).max(1024),
                    );
                    let mut next_gid = 0u32;
                    let mut id_to_slice: Vec<(u32, u32)> =
                        Vec::with_capacity((total_keys / 2).max(64));
                    let mut all_pairs: Vec<(u32, i64)> = Vec::with_capacity(total_pairs);

                    for tds in tdss {
                        for (h, off, len, dv) in tds.entries {
                            let key = &tds.arena[off as usize..(off + len) as usize];
                            let mut is_new = false;
                            let gid = *merged_dict.get_or_insert_with(h, key, || {
                                is_new = true;
                                let assigned = next_gid;
                                next_gid += 1;
                                assigned
                            });
                            if is_new {
                                let new_off = (merged_dict.arena.len() - key.len()) as u32;
                                id_to_slice.push((new_off, len));
                            }
                            all_pairs.push((gid, dv));
                        }
                        for (h, off, len) in tds.null_entries {
                            let key = &tds.arena[off as usize..(off + len) as usize];
                            let mut is_new = false;
                            let _ = merged_dict.get_or_insert_with(h, key, || {
                                is_new = true;
                                let assigned = next_gid;
                                next_gid += 1;
                                assigned
                            });
                            if is_new {
                                let new_off = (merged_dict.arena.len() - key.len()) as u32;
                                id_to_slice.push((new_off, len));
                            }
                        }
                    }

                    // Sort `(gid, dv)` in L2 cache and count distinct `dv` per `gid` in 1 linear pass!
                    all_pairs.sort_unstable();
                    let mut distinct_counts = vec![0u64; next_gid as usize];
                    let mut i = 0usize;
                    while i < all_pairs.len() {
                        let gid = all_pairs[i].0;
                        let mut prev_v = all_pairs[i].1;
                        let mut distinct_cnt = 1u64;
                        i += 1;
                        while i < all_pairs.len() && all_pairs[i].0 == gid {
                            let v = all_pairs[i].1;
                            if v != prev_v {
                                distinct_cnt += 1;
                                prev_v = v;
                            }
                            i += 1;
                        }
                        distinct_counts[gid as usize] = distinct_cnt;
                    }
                    let mut top_heap: BinaryHeap<Reverse<(u64, u32)>> =
                        BinaryHeap::with_capacity(top_k.unwrap_or(16).min(1024) + 1);
                    for gid in 0..next_gid {
                        let distinct_cnt = distinct_counts[gid as usize];
                        if let Some(k) = top_k {
                            if top_heap.len() < k {
                                top_heap.push(Reverse((distinct_cnt, gid)));
                            } else if let Some(&Reverse((min_c, _))) = top_heap.peek() {
                                if distinct_cnt > min_c {
                                    top_heap.pop();
                                    top_heap.push(Reverse((distinct_cnt, gid)));
                                }
                            }
                        } else {
                            let (off, len) = id_to_slice[gid as usize];
                            let s = unsafe {
                                std::str::from_utf8_unchecked(
                                    &merged_dict.arena[off as usize..(off + len) as usize],
                                )
                            }
                            .to_string();
                            rows_out.push(
                                outputs
                                    .iter()
                                    .map(|o| match o.item_ref {
                                        GroupOutputRef::Key(_) => KeyValue::Utf8(s.clone()),
                                        GroupOutputRef::Agg(_) => {
                                            KeyValue::I64(distinct_cnt as i64)
                                        }
                                    })
                                    .collect(),
                            );
                        }
                    }

                    if top_k.is_some() {
                        for Reverse((distinct_cnt, gid)) in top_heap {
                            let (off, len) = id_to_slice[gid as usize];
                            let s = unsafe {
                                std::str::from_utf8_unchecked(
                                    &merged_dict.arena[off as usize..(off + len) as usize],
                                )
                            }
                            .to_string();
                            rows_out.push(
                                outputs
                                    .iter()
                                    .map(|o| match o.item_ref {
                                        GroupOutputRef::Key(_) => KeyValue::Utf8(s.clone()),
                                        GroupOutputRef::Agg(_) => {
                                            KeyValue::I64(distinct_cnt as i64)
                                        }
                                    })
                                    .collect(),
                            );
                        }
                    }
                }
                rows_out
            }
        });

    let mut all: Vec<Vec<KeyValue>> = bucket_rows.into_iter().flatten().collect();
    if has_null_key {
        let cnt = if null_all.is_empty() {
            0i64
        } else {
            null_all.sort_unstable();
            null_all.dedup();
            null_all.len() as i64
        };
        all.push(
            outputs
                .iter()
                .map(|o| match o.item_ref {
                    GroupOutputRef::Key(_) => KeyValue::Null,
                    GroupOutputRef::Agg(_) => KeyValue::I64(cnt),
                })
                .collect(),
        );
    }
    Ok(all)
}

/// Whether a non-`Col` key expression reads column `col`.
fn derived_key_reads(col: usize, group_keys: &[GroupKeyExpr]) -> bool {
    group_keys.iter().any(|gk| match gk {
        GroupKeyExpr::Col(_) | GroupKeyExpr::ConstI64(_) => false,
        GroupKeyExpr::ColAddConst { col: c, .. }
        | GroupKeyExpr::Extract { col: c, .. }
        | GroupKeyExpr::DateTrunc { col: c, .. }
        | GroupKeyExpr::RegexpReplace { col: c, .. } => *c == col,
        GroupKeyExpr::CaseWhenZero {
            cond_cols,
            then_col,
            ..
        } => *then_col == col || cond_cols.contains(&col),
    })
}

/// Granules of `part` that may hold one of `seed_keys`: the intersection of the
/// `codes_to_granule_mask` of every code-keyed column of `code_keys` that is non-NULL in
/// every seed key. `None` when no such column has granule statistics.
fn seed_code_mask(
    part: &PartReader,
    code_keys: &[(usize, CodeDict, usize)],
    seed_keys: &[Vec<u8>],
    group_keys: &[GroupKeyExpr],
    key_types: &[ColType],
) -> Result<Option<Vec<bool>>, String> {
    let decoded: Vec<Vec<KeyValue>> = seed_keys
        .iter()
        .map(|k| decode_key_bytes(k, group_keys, key_types))
        .collect::<Result<_, _>>()?;
    let mut out: Option<Vec<bool>> = None;
    for &(c, _, width) in code_keys {
        let Some(ki) = group_keys
            .iter()
            .position(|gk| matches!(gk, GroupKeyExpr::Col(k) if *k == c))
        else {
            continue;
        };
        let codes: Option<Vec<u32>> = decoded
            .iter()
            .map(|kvs| match kvs[ki] {
                KeyValue::I64(x) => Some(code_of_view(x, width)),
                _ => None,
            })
            .collect();
        let Some(mut codes) = codes else {
            continue;
        };
        codes.sort_unstable();
        codes.dedup();
        let Some(mask) = part.codes_to_granule_mask(c, &codes)? else {
            continue;
        };
        out = Some(match out {
            None => mask,
            Some(acc) => acc.iter().zip(&mask).map(|(&a, &b)| a && b).collect(),
        });
    }
    Ok(out)
}

/// Unordered LIMIT fast path: exact streaming fixed-key counting for unordered `GROUP BY ... LIMIT K`
/// with `HAVING IS NULL`. Collects the first `K` distinct keys, then counts ONLY those `K`
/// keys across all remaining granules in a tiny L1-resident table!
#[allow(clippy::too_many_arguments)]
fn run_arena_count_unordered_limit(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    group_keys: &[GroupKeyExpr],
    regexes: &[Option<CompiledRegexpReplace>],
    needed_cols: &[usize],
    num_schema_cols: usize,
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
    k: usize,
    workers: usize,
    hasher_state: &RandomState,
) -> Result<Vec<Vec<KeyValue>>, String> {
    // One part: dictionary-encoded keys (integer or string) are grouped by their codes (a
    // code view whose `i64` is injective in the code, so key bytes stay unique), and only
    // the output keys are resolved to values: no dictionary expansion in the scan.
    let code_keys: Vec<(usize, CodeDict, usize)> = match desc.parts.as_slice() {
        [part] => {
            let mut v = Vec::new();
            for gk in group_keys {
                if let GroupKeyExpr::Col(c) = *gk {
                    // A column that a derived key also reads (e.g. `ts` with
                    // `extract(minute FROM ts)`) must stay as values: the derived key
                    // would otherwise be computed from dictionary codes.
                    if derived_key_reads(c, group_keys) {
                        continue;
                    }
                    let enc = part.meta().columns[c].encoding;
                    let dict = if let Some(d) = part.int_dict(c)? {
                        Some(CodeDict::Int(d.clone()))
                    } else if matches!(enc, ColEncoding::DictU16 | ColEncoding::DictU32) {
                        part.dict(c)?.map(|d| CodeDict::Str(d.clone()))
                    } else {
                        None
                    };
                    if let (Some(w), Some(d)) = (code_width(enc), dict) {
                        v.push((c, d, w));
                    }
                }
            }
            v
        }
        _ => Vec::new(),
    };
    let reads: Vec<(usize, ReadAs)> = needed_cols
        .iter()
        .map(|&c| {
            let how = if code_keys.iter().any(|&(k, ..)| k == c) {
                ReadAs::Codes
            } else {
                ReadAs::Values
            };
            (c, how)
        })
        .collect();
    // Key encoding types: a code-keyed column is encoded as its integer code view.
    let mut key_types = col_types.to_vec();
    for &(c, ..) in &code_keys {
        key_types[c] = ColType::I64;
    }
    let key_types = key_types.as_slice();
    // Dictionary code of key `ki` of an encoded key, `None` when NULL.
    let key_code = |kvs: &[KeyValue], ki: usize, width: usize| match kvs[ki] {
        KeyValue::I64(x) => Some(code_of_view(x, width)),
        _ => None,
    };
    // Key values of an encoded key, with code views resolved through their dictionaries.
    let resolve = |key: &[u8]| -> Result<Vec<KeyValue>, String> {
        let mut kvs = decode_key_bytes(key, group_keys, key_types)?;
        for (ki, gk) in group_keys.iter().enumerate() {
            let GroupKeyExpr::Col(c) = *gk else {
                continue;
            };
            let Some((_, dict, width)) = code_keys.iter().find(|&&(k, ..)| k == c) else {
                continue;
            };
            if let Some(code) = key_code(&kvs, ki, *width) {
                kvs[ki] = dict.key_value(code, col_types[c])?;
            }
        }
        Ok(kvs)
    };

    // Phase 1: Collect up to `k` distinct keys from the leading granules (usually 1 granule = < 1 ms!).
    let mut seed_keys: Vec<Vec<u8>> = Vec::with_capacity(k);
    let mut seed_set: AHashSet<Vec<u8>> = AHashSet::with_capacity(k);
    let mut seed_pool = PartCursorPool::new();
    'seed: for &(p_idx, ref granules) in chunks {
        let part = &desc.parts[p_idx];
        seed_pool.clear();
        let mut ordered_preds = Vec::new();
        if let Some(f) = filter {
            split_conjuncts(f, &mut ordered_preds);
            ordered_preds.sort_by_key(|p| pred_cost(p, part));
        }
        let mut key_buf = Vec::with_capacity(256);
        let mut rx_scratch = Vec::new();
        for &g in granules {
            let g_rows = part.meta().granule_row_count(g);
            let sel = if ordered_preds.is_empty() {
                Selection::All
            } else {
                eval_conjuncts_on_granule(part, &mut seed_pool.cursors, g, g_rows, &ordered_preds)?
            };
            if sel.is_empty() {
                continue;
            }
            let decoded = load_granules(
                part,
                &mut seed_pool.cursors,
                &reads,
                g,
                g_rows,
                num_schema_cols,
            )?;
            let mut try_add = |r: usize| -> Result<bool, String> {
                encode_key_row(
                    group_keys,
                    key_types,
                    &decoded,
                    regexes,
                    r,
                    &mut key_buf,
                    &mut rx_scratch,
                )?;
                if !seed_set.contains(&key_buf) {
                    seed_set.insert(key_buf.clone());
                    seed_keys.push(key_buf.clone());
                    if seed_keys.len() >= k {
                        return Ok(true);
                    }
                }
                Ok(false)
            };
            match &sel {
                Selection::All => {
                    for r in 0..g_rows {
                        if try_add(r)? {
                            break 'seed;
                        }
                    }
                }
                Selection::Rows(rs) => {
                    for &r in rs {
                        if try_add(r as usize)? {
                            break 'seed;
                        }
                    }
                }
                Selection::None => {}
            }
        }
    }

    if seed_keys.is_empty() {
        return Ok(Vec::new());
    }

    let seed_vals: Vec<Vec<KeyValue>> = seed_keys
        .iter()
        .map(|k| resolve(k))
        .collect::<Result<_, _>>()?;

    // Extract per-int-column exact target value sets from the `<= k` seed keys so we can
    // prune granules via `.mm` zone maps before Phase 2!
    let mut int_pruners: Vec<(usize, Vec<i64>)> = Vec::new();
    for (ki, gk) in group_keys.iter().enumerate() {
        if let GroupKeyExpr::Col(c) = *gk {
            if matches!(
                col_types[c],
                ColType::I16 | ColType::I32 | ColType::I64 | ColType::Date32 | ColType::TsMicro
            ) {
                let mut vals: Vec<i64> = Vec::with_capacity(seed_keys.len());
                let mut ok = true;
                for decoded_k in &seed_vals {
                    match decoded_k.get(ki) {
                        Some(&KeyValue::I16(x)) => vals.push(x as i64),
                        Some(&KeyValue::I32(x)) | Some(&KeyValue::Date32(x)) => vals.push(x as i64),
                        Some(&KeyValue::I64(x)) | Some(&KeyValue::TsMicro(x)) => vals.push(x),
                        _ => {
                            ok = false;
                            break;
                        }
                    }
                }
                if ok && !vals.is_empty() {
                    vals.sort_unstable();
                    vals.dedup();
                    int_pruners.push((c, vals));
                }
            }
        }
    }

    let mut pruned_chunks: Vec<(usize, Vec<usize>)> = if int_pruners.is_empty() {
        chunks.to_vec()
    } else {
        let mut kept = Vec::with_capacity(chunks.len());
        for &(p_idx, ref granules) in chunks {
            let part = &desc.parts[p_idx];
            let mut kept_g = Vec::new();
            for &g in granules {
                let mut keep = true;
                for (col, vals) in &int_pruners {
                    if let Ok(crate::format_v2::index::ColumnZoneMaps::Fixed(zm)) =
                        part.zone_maps(*col)
                    {
                        if let Some(m) = zm.get(g) {
                            let lo = m.min_i64();
                            let hi = m.max_i64();
                            let pos = vals.partition_point(|&v| v < lo);
                            if !(pos < vals.len() && vals[pos] <= hi) {
                                keep = false;
                                break;
                            }
                        }
                    }
                }
                if keep {
                    kept_g.push(g);
                }
            }
            if !kept_g.is_empty() {
                kept.push((p_idx, kept_g));
            }
        }
        kept
    };

    // Dictionary pruning: only granules that hold one of the seed codes of every
    // code-keyed column can hold a seed key (the mask is a superset of those granules).
    if let [part] = desc.parts.as_slice() {
        if let Some(mask) = seed_code_mask(part, &code_keys, &seed_keys, group_keys, key_types)? {
            pruned_chunks = pruned_chunks
                .into_iter()
                .filter_map(|(p, gs)| {
                    let kept: Vec<usize> = gs
                        .into_iter()
                        .filter(|&g| mask.get(g).copied().unwrap_or(false))
                        .collect();
                    (!kept.is_empty()).then_some((p, kept))
                })
                .collect();
        }
    }

    #[cfg(test)]
    unordered_limit_tests::PHASE2_GRANULES
        .with(|n| n.set(pruned_chunks.iter().map(|(_, g)| g.len()).sum()));
    // Build an immutable L1-resident lookup table of the `<= k` fixed keys.
    let mut fixed_map: HashMap<Vec<u8>, usize, RandomState> =
        HashMap::with_capacity_and_hasher(seed_keys.len(), hasher_state.clone());
    for (i, key) in seed_keys.iter().enumerate() {
        fixed_map.insert(key.clone(), i);
    }

    // Phase 2: All 16 threads count exact occurrences of ONLY those `<= k` keys (0 allocations!).
    // Late-materialize heavy string columns: pre-filter each granule against the first integer
    // pruner (e.g. the <= 10 target keys of a small LIMIT), skipping 99.5%+ of granules without ever
    // decoding `SearchPhrase` or calling `encode_key_row`!
    let lead_int_pruner: Option<(usize, &[i64])> = if needed_cols.len() > 1 {
        int_pruners.first().map(|(c, v)| (*c, v.as_slice()))
    } else {
        None
    };
    // The lead pruner's seed codes when its column is grouped by codes.
    let lead_codes: Option<Vec<u32>> = lead_int_pruner.and_then(|(pcol, _)| {
        let ki = group_keys
            .iter()
            .position(|gk| matches!(gk, GroupKeyExpr::Col(c) if *c == pcol))?;
        let &(_, _, width) = code_keys.iter().find(|&&(k, ..)| k == pcol)?;
        let mut codes: Vec<u32> = seed_keys
            .iter()
            .filter_map(|k| key_code(&decode_key_bytes(k, group_keys, key_types).ok()?, ki, width))
            .collect();
        codes.sort_unstable();
        codes.dedup();
        Some(codes)
    });
    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(pruned_chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);
    let num_fixed = seed_keys.len();

    let thread_counts: Vec<Vec<u64>> = crate::exec_v2::pool::run_parallel(thread_count, |_| {
        let parts = &desc.parts;
        let err_ref = &first_err;
        let next_ref = &next_chunk;
        let fmap = &fixed_map;
        let pchunks = &pruned_chunks;
        {
            let mut counts = vec![0u64; num_fixed];
            let mut cur_part: Option<usize> = None;
            let mut pool = PartCursorPool::new();
            let mut ordered_preds: Vec<&NativePred> = Vec::new();
            let mut key_buf = Vec::with_capacity(256);
            let mut rx_scratch = Vec::new();
            let mut matched_rows: Vec<u16> = Vec::with_capacity(64);

            loop {
                if err_ref.lock().unwrap().is_some() {
                    break;
                }
                let idx = next_ref.fetch_add(1, AtomOrd::Relaxed);
                if idx >= pchunks.len() {
                    break;
                }
                let (p_idx, ref granules) = pchunks[idx];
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
                        let mut sel = if ordered_preds.is_empty() {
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
                        if let (Some((pcol, _)), Some(pcodes)) = (lead_int_pruner, &lead_codes) {
                            let gc = decode_codes(part, &mut pool.cursors, pcol, g, g_rows)?;
                            let in_sel = match &sel {
                                Selection::Rows(rs) => Some(rs.as_slice()),
                                _ => None,
                            };
                            matched_rows.clear();
                            gc.filter(in_sel, &mut matched_rows, |c| {
                                pcodes.binary_search(&c).is_ok()
                            });
                            if matched_rows.is_empty() {
                                continue;
                            }
                            sel = Selection::Rows(matched_rows.clone());
                        } else if let Some((pcol, pvals)) = lead_int_pruner {
                            let iraw = crate::exec_v2::filter::decode_col(
                                part,
                                &mut pool.cursors,
                                pcol,
                                g,
                                g_rows,
                            )?;
                            matched_rows.clear();
                            let pmin = pvals.iter().copied().min().unwrap_or(i64::MAX);
                            let pmax = pvals.iter().copied().max().unwrap_or(i64::MIN);
                            if let (
                                RawGranule::I64 {
                                    valid: None, bytes, ..
                                },
                                Selection::All,
                            ) = (&iraw, &sel)
                            {
                                for (r, c8) in bytes.chunks_exact(8).enumerate() {
                                    let v = i64::from_le_bytes(c8.try_into().unwrap());
                                    if v >= pmin && v <= pmax && pvals.contains(&v) {
                                        matched_rows.push(r as u16);
                                    }
                                }
                            } else {
                                let mut check_i = |r: usize| {
                                    if let Some(v) = iraw.get_i64(r) {
                                        if v >= pmin && v <= pmax && pvals.contains(&v) {
                                            matched_rows.push(r as u16);
                                        }
                                    }
                                };
                                match &sel {
                                    Selection::All => (0..g_rows).for_each(&mut check_i),
                                    Selection::Rows(rs) => {
                                        rs.iter().for_each(|&r| check_i(r as usize))
                                    }
                                    Selection::None => {}
                                }
                            }
                            if matched_rows.is_empty() {
                                continue;
                            }
                            sel = Selection::Rows(matched_rows.clone());
                        }
                        let decoded = load_granules(
                            part,
                            &mut pool.cursors,
                            &reads,
                            g,
                            g_rows,
                            num_schema_cols,
                        )?;
                        let mut step = |r: usize| -> Result<(), String> {
                            encode_key_row(
                                group_keys,
                                key_types,
                                &decoded,
                                regexes,
                                r,
                                &mut key_buf,
                                &mut rx_scratch,
                            )?;
                            if let Some(&slot) = fmap.get(key_buf.as_slice()) {
                                counts[slot] += 1;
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

    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }

    let mut totals = vec![0u64; num_fixed];
    for tc in thread_counts {
        for i in 0..num_fixed {
            totals[i] += tc[i];
        }
    }

    let mut rows = Vec::with_capacity(num_fixed);
    for (i, kvs) in seed_vals.iter().enumerate() {
        rows.push(
            outputs
                .iter()
                .map(|o| match o.item_ref {
                    GroupOutputRef::Key(ki) => kvs[ki].clone(),
                    GroupOutputRef::Agg(_) => KeyValue::I64(totals[i] as i64),
                })
                .collect(),
        );
    }
    Ok(rows)
}

pub(super) fn cmp_output_rows(
    a: &[KeyValue],
    b: &[KeyValue],
    order_by: &[GroupOrderSpec],
    output_is_bpchar: &[bool],
) -> Ordering {
    for spec in order_by {
        let ka = &a[spec.output_idx];
        let kb = &b[spec.output_idx];
        let ord = match (ka, kb) {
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
                let is_bp = output_is_bpchar
                    .get(spec.output_idx)
                    .copied()
                    .unwrap_or(false);
                let base = ka.cmp_asc_nulls_last_bpchar(kb, is_bp);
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
    Ordering::Equal
}

#[inline]
pub(super) fn validate_col_add_const(v: i64, add_consts: &[i64]) -> Result<(), String> {
    for &add in add_consts {
        if v.checked_add(add).is_none() {
            return Err("integer out of range in col + const".to_string());
        }
    }
    Ok(())
}

pub(super) fn col_add_const_kv(v: Option<i64>, add: i64) -> Result<KeyValue, String> {
    match v {
        None => Ok(KeyValue::Null),
        Some(x) => x
            .checked_add(add)
            .map(KeyValue::I64)
            .ok_or_else(|| "integer out of range in col + const".to_string()),
    }
}

pub(super) fn i64_to_typed_kv(v: Option<i64>, col_type: ColType, add: i64) -> KeyValue {
    match v {
        None => KeyValue::Null,
        Some(x) => {
            let x = x + add;
            match col_type {
                ColType::Bool => KeyValue::Bool(x != 0),
                ColType::I16 => KeyValue::I16(x as i16),
                ColType::I32 => KeyValue::I32(x as i32),
                ColType::Date32 => KeyValue::Date32(x as i32),
                ColType::TsMicro => KeyValue::TsMicro(x),
                _ => KeyValue::I64(x),
            }
        }
    }
}

/// Fast Path 1A: Single fixed-width integer key + `COUNT(*)` only.
#[allow(clippy::too_many_arguments)]
fn run_i64_count_only(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    col: usize,
    is_trunc_min: bool,
    group_keys: &[GroupKeyExpr],
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    topk_mode: BucketTopKMode,
    workers: usize,
) -> Result<Vec<Vec<KeyValue>>, String> {
    let add_consts: Vec<i64> = group_keys
        .iter()
        .filter_map(|gk| match gk {
            GroupKeyExpr::ColAddConst { add, .. } => Some(*add),
            _ => None,
        })
        .collect();
    // Ultra-fast direct-array path for I16 keys (e.g. `GROUP BY` a small-domain `i16` column):
    // 0 HashMaps, 0 hashing, and fuses `col <> val` directly in a tight 2-byte slice loop!
    if col_types[col] == ColType::I16 && !is_trunc_min {
        let fused_neq: Option<i16> = match filter {
            Some(NativePred::Cmp {
                col: fc,
                op: crate::exec_v2::plan::CmpOp::Neq,
                val,
            }) if *fc == col => val.to_raw_i64().and_then(|yv| {
                let y = yv as i16;
                if y as i64 == yv {
                    Some(y)
                } else {
                    None
                }
            }),
            _ => None,
        };
        let next_chunk = AtomicUsize::new(0);
        let thread_count = workers.min(chunks.len().max(1));
        let first_err: Mutex<Option<String>> = Mutex::new(None);
        let thread_counts: Vec<(Vec<u64>, u64)> =
            crate::exec_v2::pool::run_parallel(thread_count, |_| {
                let parts = &desc.parts;
                let err_ref = &first_err;
                let next_ref = &next_chunk;
                let mut counts = vec![0u64; 65536];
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
                        if fused_neq.is_none() {
                            if let Some(f) = filter {
                                split_conjuncts(f, &mut ordered_preds);
                                ordered_preds.sort_by_key(|p| pred_cost(p, part));
                            }
                        }
                    }
                    let res = (|| -> Result<(), String> {
                        for &g in granules {
                            let g_rows = part.meta().granule_row_count(g);
                            if let Some(excl) = fused_neq {
                                let raw = decode_col(part, &mut pool.cursors, col, g, g_rows)?;
                                if let RawGranule::I16 {
                                    valid: None, bytes, ..
                                } = raw
                                {
                                    for c2 in bytes.chunks_exact(2) {
                                        let v = i16::from_le_bytes([c2[0], c2[1]]);
                                        if v != excl {
                                            counts[v as u16 as usize] += 1;
                                        }
                                    }
                                    continue;
                                }
                                for r in 0..g_rows {
                                    if let Some(v) = raw.get_i64(r) {
                                        let vi = v as i16;
                                        if vi != excl {
                                            counts[vi as u16 as usize] += 1;
                                        }
                                    }
                                }
                                continue;
                            }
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
                            let raw = decode_col(part, &mut pool.cursors, col, g, g_rows)?;
                            match (&raw, &sel) {
                                (
                                    RawGranule::I16 {
                                        valid: None, bytes, ..
                                    },
                                    Selection::All,
                                ) => {
                                    for c2 in bytes.chunks_exact(2) {
                                        let v = i16::from_le_bytes([c2[0], c2[1]]);
                                        counts[v as u16 as usize] += 1;
                                    }
                                }
                                (
                                    RawGranule::I16 {
                                        valid: None, bytes, ..
                                    },
                                    Selection::Rows(rs),
                                ) => {
                                    for &r in rs {
                                        let o = (r as usize) * 2;
                                        let v = i16::from_le_bytes([bytes[o], bytes[o + 1]]);
                                        counts[v as u16 as usize] += 1;
                                    }
                                }
                                _ => {
                                    let mut step = |r: usize| {
                                        if let Some(v) = raw.get_i64(r) {
                                            counts[v as i16 as u16 as usize] += 1;
                                        } else {
                                            null_cnt += 1;
                                        }
                                    };
                                    match &sel {
                                        Selection::All => (0..g_rows).for_each(&mut step),
                                        Selection::Rows(rs) => {
                                            rs.iter().for_each(|&r| step(r as usize))
                                        }
                                        Selection::None => {}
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
                (counts, null_cnt)
            });
        if let Some(e) = first_err.into_inner().unwrap() {
            return Err(e);
        }
        let mut merged = vec![0u64; 65536];
        let mut total_null = 0u64;
        for (tc, nc) in thread_counts {
            total_null += nc;
            for (m, &c) in merged.iter_mut().zip(tc.iter()) {
                *m += c;
            }
        }
        let mut out_rows = Vec::new();
        for (u, &cnt) in merged.iter().enumerate() {
            if cnt > 0 {
                let key = (u as u16) as i16 as i64;
                if !add_consts.is_empty() {
                    validate_col_add_const(key, &add_consts)?;
                }
                if passes_having(having, cnt) {
                    out_rows.push(build_i64_output_row(
                        Some(key),
                        cnt,
                        col,
                        group_keys,
                        col_types,
                        outputs,
                    )?);
                }
            }
        }
        if total_null > 0 && passes_having(having, total_null) {
            out_rows.push(build_i64_output_row(
                None, total_null, col, group_keys, col_types, outputs,
            )?);
        }
        return Ok(out_rows);
    }

    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);

    let thread_maps: Vec<(Vec<HashMap<i64, u64, RandomState>>, u64)> =
        crate::exec_v2::pool::run_parallel(thread_count, |_| {
            let parts = &desc.parts;
            let err_ref = &first_err;
            let next_ref = &next_chunk;
            {
                let mut buckets: Vec<HashMap<i64, u64, RandomState>> = (0..NUM_BUCKETS)
                    .map(|_| HashMap::with_hasher(RandomState::with_seeds(1, 2, 3, 4)))
                    .collect();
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
                            let raw = decode_col(part, &mut pool.cursors, col, g, g_rows)?;
                            if !is_trunc_min
                                && add_consts.is_empty()
                                && matches!(sel, Selection::All)
                            {
                                match raw {
                                    RawGranule::I64 {
                                        valid: None, bytes, ..
                                    } => {
                                        let mut prev: Option<(i64, u64)> = None;
                                        for c8 in bytes.chunks_exact(8) {
                                            let v = i64::from_le_bytes(c8.try_into().unwrap());
                                            if let Some((pv, ref mut pc)) = prev {
                                                if pv == v {
                                                    *pc += 1;
                                                    continue;
                                                }
                                                *buckets[hash_i64_bucket(pv)]
                                                    .entry(pv)
                                                    .or_insert(0) += *pc;
                                            }
                                            prev = Some((v, 1));
                                        }
                                        if let Some((pv, pc)) = prev {
                                            *buckets[hash_i64_bucket(pv)].entry(pv).or_insert(0) +=
                                                pc;
                                        }
                                        continue;
                                    }
                                    RawGranule::I32 {
                                        valid: None, bytes, ..
                                    } => {
                                        let mut prev: Option<(i64, u64)> = None;
                                        for c4 in bytes.chunks_exact(4) {
                                            let v =
                                                i32::from_le_bytes(c4.try_into().unwrap()) as i64;
                                            if let Some((pv, ref mut pc)) = prev {
                                                if pv == v {
                                                    *pc += 1;
                                                    continue;
                                                }
                                                *buckets[hash_i64_bucket(pv)]
                                                    .entry(pv)
                                                    .or_insert(0) += *pc;
                                            }
                                            prev = Some((v, 1));
                                        }
                                        if let Some((pv, pc)) = prev {
                                            *buckets[hash_i64_bucket(pv)].entry(pv).or_insert(0) +=
                                                pc;
                                        }
                                        continue;
                                    }
                                    _ => {}
                                }
                            }
                            let mut step = |r: usize| -> Result<(), String> {
                                if let Some(mut v) = raw.get_i64(r) {
                                    if is_trunc_min {
                                        v -= v.rem_euclid(60_000_000);
                                    }
                                    if !add_consts.is_empty() {
                                        validate_col_add_const(v, &add_consts)?;
                                    }
                                    *buckets[hash_i64_bucket(v)].entry(v).or_insert(0) += 1;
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

    let total_null: u64 = thread_maps.iter().map(|(_, nc)| *nc).sum();
    let mut per_bucket: Vec<Vec<HashMap<i64, u64, RandomState>>> = (0..NUM_BUCKETS)
        .map(|_| Vec::with_capacity(thread_maps.len()))
        .collect();
    for (tb, _) in thread_maps {
        for (b, hm) in tb.into_iter().enumerate() {
            if !hm.is_empty() {
                per_bucket[b].push(hm);
            }
        }
    }
    let bucket_slots: Vec<Mutex<Option<Vec<HashMap<i64, u64, RandomState>>>>> = per_bucket
        .into_iter()
        .map(|v| Mutex::new(Some(v)))
        .collect();
    let next_b = AtomicUsize::new(0);
    let found_unordered = AtomicUsize::new(0);
    let merge_workers = workers.min(NUM_BUCKETS);

    let bucket_rows: Vec<Result<Vec<Vec<KeyValue>>, String>> =
        crate::exec_v2::pool::run_parallel(merge_workers, |_| {
            let slots_ref = &bucket_slots;
            let nb_ref = &next_b;
            let fu_ref = &found_unordered;
            {
                let mut rows_out = Vec::new();
                loop {
                    if let BucketTopKMode::UnorderedLimit(k) = topk_mode {
                        if fu_ref.load(AtomOrd::Relaxed) >= k {
                            break;
                        }
                    }
                    let b = nb_ref.fetch_add(1, AtomOrd::Relaxed);
                    if b >= NUM_BUCKETS {
                        break;
                    }
                    let mut maps = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                    let Some(mut merged) = take_largest(&mut maps, |m| m.len()) else {
                        continue;
                    };
                    for hm in maps {
                        for (k, cnt) in hm {
                            *merged.entry(k).or_insert(0) += cnt;
                        }
                    }
                    match topk_mode {
                        BucketTopKMode::CountDescLimit(k) => {
                            let mut heap: BinaryHeap<Reverse<(u64, i64)>> =
                                BinaryHeap::with_capacity(k.min(1024) + 1);
                            for (key, cnt) in merged {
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
                                rows_out.push(build_i64_output_row(
                                    Some(key),
                                    cnt,
                                    col,
                                    group_keys,
                                    col_types,
                                    outputs,
                                )?);
                            }
                        }
                        BucketTopKMode::UnorderedLimit(k) => {
                            for (key, cnt) in merged {
                                if !passes_having(having, cnt) {
                                    continue;
                                }
                                if fu_ref.fetch_add(1, AtomOrd::Relaxed) >= k {
                                    break;
                                }
                                rows_out.push(build_i64_output_row(
                                    Some(key),
                                    cnt,
                                    col,
                                    group_keys,
                                    col_types,
                                    outputs,
                                )?);
                            }
                        }
                        BucketTopKMode::All => {
                            for (key, cnt) in merged {
                                if !passes_having(having, cnt) {
                                    continue;
                                }
                                rows_out.push(build_i64_output_row(
                                    Some(key),
                                    cnt,
                                    col,
                                    group_keys,
                                    col_types,
                                    outputs,
                                )?);
                            }
                        }
                    }
                }
                Ok(rows_out)
            }
        });

    let mut all: Vec<Vec<KeyValue>> = Vec::new();
    for res in bucket_rows {
        all.extend(res?);
    }
    if total_null > 0 && passes_having(having, total_null) {
        all.push(build_i64_output_row(
            None, total_null, col, group_keys, col_types, outputs,
        )?);
    }
    Ok(all)
}

pub(super) fn build_i64_output_row(
    key: Option<i64>,
    cnt: u64,
    base_col: usize,
    group_keys: &[GroupKeyExpr],
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
) -> Result<Vec<KeyValue>, String> {
    outputs
        .iter()
        .map(|o| match o.item_ref {
            GroupOutputRef::Agg(_) => Ok(KeyValue::I64(cnt as i64)),
            GroupOutputRef::Key(ki) => match &group_keys[ki] {
                GroupKeyExpr::ColAddConst { add, .. } => col_add_const_kv(key, *add),
                GroupKeyExpr::DateTrunc { .. } => Ok(key.map_or(KeyValue::Null, KeyValue::TsMicro)),
                _ => Ok(i64_to_typed_kv(key, col_types[base_col], 0)),
            },
        })
        .collect()
}

/// Fast Path 1B: Single fixed-width integer key + general aggs.
#[allow(clippy::too_many_arguments)]
fn run_i64_general(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    col: usize,
    is_trunc_min: bool,
    group_keys: &[GroupKeyExpr],
    aggs: &[AggItem],
    needed_cols: &[usize],
    num_schema_cols: usize,
    col_types: &[ColType],
    pg_oids: &[u32],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    topk_mode: BucketTopKMode,
    workers: usize,
    dialect: SqlDialect,
) -> Result<Vec<Vec<KeyValue>>, String> {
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

    let thread_maps: Vec<(
        Vec<HashMap<i64, GeneralAcc, RandomState>>,
        Option<GeneralAcc>,
    )> = crate::exec_v2::pool::run_parallel(thread_count, |_| {
        let parts = &desc.parts;
        let err_ref = &first_err;
        let next_ref = &next_chunk;
        {
            let mut buckets: Vec<HashMap<i64, GeneralAcc, RandomState>> = (0..NUM_BUCKETS)
                .map(|_| HashMap::with_hasher(RandomState::with_seeds(1, 2, 3, 4)))
                .collect();
            let mut null_acc: Option<GeneralAcc> = None;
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
                        let key_raw = decoded[col].as_ref().unwrap();
                        let mut step = |r: usize| -> Result<(), String> {
                            if let Some(mut v) = key_raw.get_i64(r) {
                                if is_trunc_min {
                                    v -= v.rem_euclid(60_000_000);
                                }
                                if !add_consts.is_empty() {
                                    validate_col_add_const(v, &add_consts)?;
                                }
                                let acc =
                                    buckets[hash_i64_bucket(v)].entry(v).or_insert_with(|| {
                                        GeneralAcc::new_typed(aggs, col_types, pg_oids, 0)
                                    });
                                update_general_acc(acc, aggs, col_types, pg_oids, &decoded, r)?;
                            } else {
                                let acc = null_acc.get_or_insert_with(|| {
                                    GeneralAcc::new_typed(aggs, col_types, pg_oids, 0)
                                });
                                update_general_acc(acc, aggs, col_types, pg_oids, &decoded, r)?;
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
            (buckets, null_acc)
        }
    });

    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }

    let mut thread_maps = thread_maps;
    let mut merged_null: Option<GeneralAcc> = None;
    for (_, na) in &mut thread_maps {
        if let Some(acc) = na.take() {
            match &mut merged_null {
                Some(cur) => cur.merge_from(acc),
                None => merged_null = Some(acc),
            }
        }
    }

    let mut per_bucket: Vec<Vec<HashMap<i64, GeneralAcc, RandomState>>> = (0..NUM_BUCKETS)
        .map(|_| Vec::with_capacity(thread_maps.len()))
        .collect();
    for (t_buckets, _) in thread_maps {
        for (b, hm) in t_buckets.into_iter().enumerate() {
            if !hm.is_empty() {
                per_bucket[b].push(hm);
            }
        }
    }

    let bucket_slots: Vec<Mutex<Option<Vec<HashMap<i64, GeneralAcc, RandomState>>>>> = per_bucket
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
                    let mut maps = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                    let Some(mut merged) = take_largest(&mut maps, |m| m.len()) else {
                        continue;
                    };
                    for hm in maps {
                        for (k, acc) in hm {
                            match merged.entry(k) {
                                hashbrown::hash_map::Entry::Occupied(mut o) => {
                                    o.get_mut().merge_from(acc);
                                }
                                hashbrown::hash_map::Entry::Vacant(v) => {
                                    v.insert(acc);
                                }
                            }
                        }
                    }
                    let entries: Vec<(i64, GeneralAcc)> = match topk_mode {
                        BucketTopKMode::CountDescLimit(k) if merged.len() > k => {
                            let mut v: Vec<(i64, GeneralAcc)> = merged
                                .into_iter()
                                .filter(|(_, a)| passes_having(having, a.count_star))
                                .collect();
                            if v.len() > k {
                                for (_, acc) in &v {
                                    validate_general_acc_overflow(acc, aggs)?;
                                }
                                v.select_nth_unstable_by(k, |a, b| {
                                    b.1.count_star.cmp(&a.1.count_star)
                                });
                                v.truncate(k);
                            }
                            v
                        }
                        _ => merged
                            .into_iter()
                            .filter(|(_, a)| passes_having(having, a.count_star))
                            .collect(),
                    };
                    for (k, acc) in entries {
                        let kvs = group_keys
                            .iter()
                            .map(|gk| match gk {
                                GroupKeyExpr::ColAddConst { add, .. } => {
                                    col_add_const_kv(Some(k), *add)
                                }
                                GroupKeyExpr::DateTrunc { .. } => Ok(KeyValue::TsMicro(k)),
                                _ => Ok(i64_to_typed_kv(Some(k), col_types[col], 0)),
                            })
                            .collect::<Result<Vec<_>, _>>()?;
                        rows_out.push(build_general_output_row(
                            &kvs, &acc, aggs, col_types, outputs, dialect,
                        )?);
                    }
                }
                Ok(rows_out)
            }
        });

    let mut all: Vec<Vec<KeyValue>> = Vec::new();
    for res in bucket_rows {
        all.extend(res?);
    }
    if let Some(acc) = merged_null {
        if passes_having(having, acc.count_star) {
            let nulls = vec![KeyValue::Null; group_keys.len()];
            all.push(build_general_output_row(
                &nulls, &acc, aggs, col_types, outputs, dialect,
            )?);
        }
    }
    Ok(all)
}

/// Fast Path 2A: Two fixed-width integer keys packed into `u128` + `COUNT(*)` only.
#[allow(clippy::too_many_arguments)]
fn run_u128_count_only(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    c0: usize,
    c1: usize,
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    topk_mode: BucketTopKMode,
    workers: usize,
) -> Result<Vec<Vec<KeyValue>>, String> {
    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);
    let pair_cols = [c0, c1];

    let thread_maps: Vec<Vec<HashMap<(u128, u8), u64, RandomState>>> =
        crate::exec_v2::pool::run_parallel(thread_count, |_| {
            let parts = &desc.parts;
            let err_ref = &first_err;
            let next_ref = &next_chunk;
            {
                let mut buckets: Vec<HashMap<(u128, u8), u64, RandomState>> = (0..NUM_BUCKETS)
                    .map(|_| HashMap::with_hasher(RandomState::with_seeds(1, 2, 3, 4)))
                    .collect();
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
                                pool.load_and_decode(part, &pair_cols, g, g_rows, col_types.len())?;
                            let r0 = decoded[c0].as_ref().unwrap();
                            let r1 = decoded[c1].as_ref().unwrap();
                            let mut step = |r: usize| {
                                let v0 = r0.get_i64(r);
                                let v1 = r1.get_i64(r);
                                let nulls = u8::from(v0.is_none()) | (u8::from(v1.is_none()) << 1);
                                let packed = ((v0.unwrap_or(0) as u64 as u128) << 64)
                                    | (v1.unwrap_or(0) as u64 as u128);
                                *buckets[hash_u128_bucket(packed)]
                                    .entry((packed, nulls))
                                    .or_insert(0) += 1;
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

    let mut per_bucket: Vec<Vec<HashMap<(u128, u8), u64, RandomState>>> = (0..NUM_BUCKETS)
        .map(|_| Vec::with_capacity(thread_maps.len()))
        .collect();
    for tb in thread_maps {
        for (b, hm) in tb.into_iter().enumerate() {
            if !hm.is_empty() {
                per_bucket[b].push(hm);
            }
        }
    }
    let bucket_slots: Vec<Mutex<Option<Vec<HashMap<(u128, u8), u64, RandomState>>>>> = per_bucket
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
                    let mut maps = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                    let Some(mut merged) = take_largest(&mut maps, |m| m.len()) else {
                        continue;
                    };
                    for hm in maps {
                        for (k, cnt) in hm {
                            *merged.entry(k).or_insert(0) += cnt;
                        }
                    }
                    let winners: Vec<((u128, u8), u64)> = match topk_mode {
                        BucketTopKMode::CountDescLimit(k) => {
                            let mut heap: BinaryHeap<Reverse<(u64, u128, u8)>> =
                                BinaryHeap::with_capacity(k.min(1024) + 1);
                            for ((packed, nulls), cnt) in merged {
                                if !passes_having(having, cnt) {
                                    continue;
                                }
                                if heap.len() < k {
                                    heap.push(Reverse((cnt, packed, nulls)));
                                } else if let Some(&Reverse((min_cnt, _, _))) = heap.peek() {
                                    if cnt > min_cnt {
                                        heap.pop();
                                        heap.push(Reverse((cnt, packed, nulls)));
                                    }
                                }
                            }
                            heap.into_iter()
                                .map(|Reverse((cnt, p, n))| ((p, n), cnt))
                                .collect()
                        }
                        _ => merged
                            .into_iter()
                            .filter(|&(_, cnt)| passes_having(having, cnt))
                            .collect(),
                    };
                    for ((packed, nulls), cnt) in winners {
                        let v0 = if nulls & 1 != 0 {
                            None
                        } else {
                            Some((packed >> 64) as u64 as i64)
                        };
                        let v1 = if nulls & 2 != 0 {
                            None
                        } else {
                            Some(packed as u64 as i64)
                        };
                        let kvs = [
                            i64_to_typed_kv(v0, col_types[c0], 0),
                            i64_to_typed_kv(v1, col_types[c1], 0),
                        ];
                        rows_out.push(
                            outputs
                                .iter()
                                .map(|o| match o.item_ref {
                                    GroupOutputRef::Key(ki) => kvs[ki].clone(),
                                    GroupOutputRef::Agg(_) => KeyValue::I64(cnt as i64),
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

/// Fast Path 2B (ZERO-HEAP-ALLOCATION + NULL-FREE `u128`): Two fixed-width integer keys
/// + `InlineNumAcc` (32 bytes inline!).
/// Uses compact `u128` key (16 bytes instead of 24 bytes!) when both key columns have no nulls!
#[allow(clippy::too_many_arguments)]
fn run_u128_inline_num(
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
    dialect: SqlDialect,
) -> Result<Vec<Vec<KeyValue>>, String> {
    let any_key_nulls = desc
        .parts
        .iter()
        .any(|p| p.meta().columns[c0].has_nulls || p.meta().columns[c1].has_nulls);
    if !any_key_nulls {
        let all_slots_fit_i32 = plan
            .num_slots
            .iter()
            .all(|&(c, _)| matches!(col_types[c], ColType::I16 | ColType::I32));
        if all_slots_fit_i32 {
            return super::group_by_fast::run_u128_radix_inline_num(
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
                dialect,
            );
        }
        return run_u128_inline_num_not_null(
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
            dialect,
        );
    }

    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);
    let slot0_col = plan.num_slots.first().map(|&(c, _)| c);
    let slot1_col = plan.num_slots.get(1).map(|&(c, _)| c);

    let thread_maps: Vec<Vec<HashMap<(u128, u8), InlineNumAcc, RandomState>>> =
        crate::exec_v2::pool::run_parallel(thread_count, |_| {
            let parts = &desc.parts;
            let err_ref = &first_err;
            let next_ref = &next_chunk;
            {
                let mut buckets: Vec<HashMap<(u128, u8), InlineNumAcc, RandomState>> = (0
                    ..NUM_BUCKETS)
                    .map(|_| HashMap::with_hasher(RandomState::with_seeds(1, 2, 3, 4)))
                    .collect();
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
                                let v0 = r0.get_i64(r);
                                let v1 = r1.get_i64(r);
                                let nulls = u8::from(v0.is_none()) | (u8::from(v1.is_none()) << 1);
                                let packed = ((v0.unwrap_or(0) as u64 as u128) << 64)
                                    | (v1.unwrap_or(0) as u64 as u128);
                                let acc = buckets[hash_u128_bucket(packed)]
                                    .entry((packed, nulls))
                                    .or_default();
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

    let mut per_bucket: Vec<Vec<HashMap<(u128, u8), InlineNumAcc, RandomState>>> = (0..NUM_BUCKETS)
        .map(|_| Vec::with_capacity(thread_maps.len()))
        .collect();
    for t_buckets in thread_maps {
        for (b, hm) in t_buckets.into_iter().enumerate() {
            if !hm.is_empty() {
                per_bucket[b].push(hm);
            }
        }
    }
    let bucket_slots: Vec<Mutex<Option<Vec<HashMap<(u128, u8), InlineNumAcc, RandomState>>>>> =
        per_bucket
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
                    let mut maps = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                    let Some(mut merged) = take_largest(&mut maps, |m| m.len()) else {
                        continue;
                    };
                    for hm in maps {
                        for (k, acc) in hm {
                            merged.entry(k).or_default().merge_from(acc);
                        }
                    }
                    let winners: Vec<((u128, u8), InlineNumAcc)> = match topk_mode {
                        BucketTopKMode::CountDescLimit(k) => {
                            let mut top: Vec<((u128, u8), InlineNumAcc)> =
                                Vec::with_capacity(k.min(1024) + 1);
                            let mut min_cnt = 0u32;
                            for (key, acc) in merged {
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
                        _ => merged
                            .into_iter()
                            .filter(|(_, a)| passes_having(having, a.count as u64))
                            .collect(),
                    };
                    for ((packed, nulls), acc) in winners {
                        let v0 = if nulls & 1 != 0 {
                            None
                        } else {
                            Some((packed >> 64) as u64 as i64)
                        };
                        let v1 = if nulls & 2 != 0 {
                            None
                        } else {
                            Some(packed as u64 as i64)
                        };
                        rows_out.push(format_inline_num_row(
                            v0, v1, acc, c0, c1, plan, col_types, outputs, dialect,
                        ));
                    }
                }
                rows_out
            }
        });

    Ok(bucket_rows.into_iter().flatten().collect())
}

/// Ultra-compact null-free `HashMap<u128, InlineNumAcc>` path:
/// 16-byte key + 32-byte inline value = 48 bytes/entry, move-largest merge, top-K extraction!
#[allow(clippy::too_many_arguments)]
fn run_u128_inline_num_not_null(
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
    dialect: SqlDialect,
) -> Result<Vec<Vec<KeyValue>>, String> {
    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);
    let slot0_col = plan.num_slots.first().map(|&(c, _)| c);
    let slot1_col = plan.num_slots.get(1).map(|&(c, _)| c);

    let thread_maps: Vec<Vec<HashMap<u128, InlineNumAcc, RandomState>>> =
        crate::exec_v2::pool::run_parallel(thread_count, |_| {
            let parts = &desc.parts;
            let err_ref = &first_err;
            let next_ref = &next_chunk;
            {
                let mut buckets: Vec<HashMap<u128, InlineNumAcc, RandomState>> = (0..NUM_BUCKETS)
                    .map(|_| HashMap::with_hasher(RandomState::with_seeds(1, 2, 3, 4)))
                    .collect();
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
                                let packed = ((v0 as u64 as u128) << 64) | (v1 as u64 as u128);
                                let acc =
                                    buckets[hash_u128_bucket(packed)].entry(packed).or_default();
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

    let mut per_bucket: Vec<Vec<HashMap<u128, InlineNumAcc, RandomState>>> = (0..NUM_BUCKETS)
        .map(|_| Vec::with_capacity(thread_maps.len()))
        .collect();
    for t_buckets in thread_maps {
        for (b, hm) in t_buckets.into_iter().enumerate() {
            if !hm.is_empty() {
                per_bucket[b].push(hm);
            }
        }
    }
    let bucket_slots: Vec<Mutex<Option<Vec<HashMap<u128, InlineNumAcc, RandomState>>>>> =
        per_bucket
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
                    let mut maps = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                    let Some(mut merged) = take_largest(&mut maps, |m| m.len()) else {
                        continue;
                    };
                    for hm in maps {
                        for (k, acc) in hm {
                            merged.entry(k).or_default().merge_from(acc);
                        }
                    }
                    let winners: Vec<(u128, InlineNumAcc)> = match topk_mode {
                        BucketTopKMode::CountDescLimit(k) => {
                            let mut top: Vec<(u128, InlineNumAcc)> =
                                Vec::with_capacity(k.min(1024) + 1);
                            let mut min_cnt = 0u32;
                            for (key, acc) in merged {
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
                        _ => merged
                            .into_iter()
                            .filter(|(_, a)| passes_having(having, a.count as u64))
                            .collect(),
                    };
                    for (packed, acc) in winners {
                        let v0 = Some((packed >> 64) as u64 as i64);
                        let v1 = Some(packed as u64 as i64);
                        rows_out.push(format_inline_num_row(
                            v0, v1, acc, c0, c1, plan, col_types, outputs, dialect,
                        ));
                    }
                }
                rows_out
            }
        });

    Ok(bucket_rows.into_iter().flatten().collect())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn format_inline_num_row(
    v0: Option<i64>,
    v1: Option<i64>,
    acc: InlineNumAcc,
    c0: usize,
    c1: usize,
    plan: &InlineNumPlan,
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
    dialect: SqlDialect,
) -> Vec<KeyValue> {
    let kvs = [
        i64_to_typed_kv(v0, col_types[c0], 0),
        i64_to_typed_kv(v1, col_types[c1], 0),
    ];
    outputs
        .iter()
        .map(|o| match o.item_ref {
            GroupOutputRef::Key(ki) => kvs[ki].clone(),
            GroupOutputRef::Agg(ai) => match plan.agg_map[ai] {
                None => KeyValue::I64(acc.count as i64),
                Some(0) => {
                    let is_avg = plan.num_slots[0].1;
                    if acc.c0 == 0 {
                        if !is_avg && dialect.is_clickhouse() {
                            KeyValue::I64(0)
                        } else {
                            KeyValue::Null
                        }
                    } else if is_avg {
                        KeyValue::F64(acc.s0 as f64 / acc.c0 as f64)
                    } else {
                        KeyValue::I64(acc.s0)
                    }
                }
                Some(_) => {
                    let is_avg = plan.num_slots[1].1;
                    if acc.c1 == 0 {
                        if !is_avg && dialect.is_clickhouse() {
                            KeyValue::I64(0)
                        } else {
                            KeyValue::Null
                        }
                    } else if is_avg {
                        KeyValue::F64(acc.s1 as f64 / acc.c1 as f64)
                    } else {
                        KeyValue::I64(acc.s1)
                    }
                }
            },
        })
        .collect()
}

/// Fallback Fast Path 2C: Two fixed-width integer keys + arbitrary general aggs.
#[allow(clippy::too_many_arguments)]
fn run_u128_general(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    c0: usize,
    c1: usize,
    aggs: &[AggItem],
    needed_cols: &[usize],
    num_schema_cols: usize,
    col_types: &[ColType],
    pg_oids: &[u32],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    topk_mode: BucketTopKMode,
    workers: usize,
    dialect: SqlDialect,
) -> Result<Vec<Vec<KeyValue>>, String> {
    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);

    let thread_maps: Vec<Vec<HashMap<(u128, u8), GeneralAcc, RandomState>>> =
        crate::exec_v2::pool::run_parallel(thread_count, |_| {
            let parts = &desc.parts;
            let err_ref = &first_err;
            let next_ref = &next_chunk;
            {
                let mut buckets: Vec<HashMap<(u128, u8), GeneralAcc, RandomState>> = (0
                    ..NUM_BUCKETS)
                    .map(|_| HashMap::with_hasher(RandomState::with_seeds(1, 2, 3, 4)))
                    .collect();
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
                            let mut step = |r: usize| -> Result<(), String> {
                                let v0 = r0.get_i64(r);
                                let v1 = r1.get_i64(r);
                                let nulls = u8::from(v0.is_none()) | (u8::from(v1.is_none()) << 1);
                                let packed = ((v0.unwrap_or(0) as u64 as u128) << 64)
                                    | (v1.unwrap_or(0) as u64 as u128);
                                let acc = buckets[hash_u128_bucket(packed)]
                                    .entry((packed, nulls))
                                    .or_insert_with(|| {
                                        GeneralAcc::new_typed(aggs, col_types, pg_oids, 0)
                                    });
                                update_general_acc(acc, aggs, col_types, pg_oids, &decoded, r)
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

    let mut per_bucket: Vec<Vec<HashMap<(u128, u8), GeneralAcc, RandomState>>> = (0..NUM_BUCKETS)
        .map(|_| Vec::with_capacity(thread_maps.len()))
        .collect();
    for t_buckets in thread_maps {
        for (b, hm) in t_buckets.into_iter().enumerate() {
            if !hm.is_empty() {
                per_bucket[b].push(hm);
            }
        }
    }
    let bucket_slots: Vec<Mutex<Option<Vec<HashMap<(u128, u8), GeneralAcc, RandomState>>>>> =
        per_bucket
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
                    let mut maps = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                    let Some(mut merged) = take_largest(&mut maps, |m| m.len()) else {
                        continue;
                    };
                    for hm in maps {
                        for (k, acc) in hm {
                            match merged.entry(k) {
                                hashbrown::hash_map::Entry::Occupied(mut o) => {
                                    o.get_mut().merge_from(acc);
                                }
                                hashbrown::hash_map::Entry::Vacant(v) => {
                                    v.insert(acc);
                                }
                            }
                        }
                    }
                    let entries: Vec<((u128, u8), GeneralAcc)> = match topk_mode {
                        BucketTopKMode::CountDescLimit(k) if merged.len() > k => {
                            let mut v: Vec<((u128, u8), GeneralAcc)> = merged
                                .into_iter()
                                .filter(|(_, a)| passes_having(having, a.count_star))
                                .collect();
                            if v.len() > k {
                                for (_, acc) in &v {
                                    validate_general_acc_overflow(acc, aggs)?;
                                }
                                v.select_nth_unstable_by(k, |a, b| {
                                    b.1.count_star.cmp(&a.1.count_star)
                                });
                                v.truncate(k);
                            }
                            v
                        }
                        _ => merged
                            .into_iter()
                            .filter(|(_, a)| passes_having(having, a.count_star))
                            .collect(),
                    };
                    for ((packed, nulls), acc) in entries {
                        let v0 = if nulls & 1 != 0 {
                            None
                        } else {
                            Some((packed >> 64) as u64 as i64)
                        };
                        let v1 = if nulls & 2 != 0 {
                            None
                        } else {
                            Some(packed as u64 as i64)
                        };
                        let kvs = [
                            i64_to_typed_kv(v0, col_types[c0], 0),
                            i64_to_typed_kv(v1, col_types[c1], 0),
                        ];
                        rows_out.push(build_general_output_row(
                            &kvs, &acc, aggs, col_types, outputs, dialect,
                        )?);
                    }
                }
                Ok(rows_out)
            }
        });

    let mut all = Vec::new();
    for res in bucket_rows {
        all.extend(res?);
    }
    Ok(all)
}

/// Arena-backed 256-bucket `COUNT(*)`-only hash aggregation for composite keys
///, using compact `u32` counts + unified `PartCursorPool` + move-largest merge.
#[allow(clippy::too_many_arguments)]
fn run_arena_count_only(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    group_keys: &[GroupKeyExpr],
    regexes: &[Option<CompiledRegexpReplace>],
    needed_cols: &[usize],
    num_schema_cols: usize,
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    topk_mode: BucketTopKMode,
    workers: usize,
    hasher_state: &RandomState,
    budget: &MemoryBudget,
) -> Result<Vec<Vec<KeyValue>>, String> {
    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);

    let thread_buckets: Vec<Vec<ArenaBucket<u32>>> =
        crate::exec_v2::pool::run_parallel(thread_count, |_| {
            let parts = &desc.parts;
            let err_ref = &first_err;
            let next_ref = &next_chunk;
            let hs = hasher_state.clone();
            {
                let mut buckets: Vec<ArenaBucket<u32>> =
                    (0..NUM_BUCKETS).map(|_| ArenaBucket::new()).collect();
                let mut buckets_guard = MemGuard::empty(budget);
                let mut cur_part: Option<usize> = None;
                let mut pool = PartCursorPool::new();
                let mut ordered_preds: Vec<&NativePred> = Vec::new();
                let mut key_buf = Vec::with_capacity(256);
                let mut rx_scratch = Vec::new();

                loop {
                    if err_ref.lock().unwrap().is_some() || budget.is_cancelled() {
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
                            let mut step = |r: usize| -> Result<(), String> {
                                encode_key_row(
                                    group_keys,
                                    col_types,
                                    &decoded,
                                    regexes,
                                    r,
                                    &mut key_buf,
                                    &mut rx_scratch,
                                )?;
                                let h = hs.hash_one(key_buf.as_slice());
                                let b = (h >> 56) as usize;
                                *buckets[b].get_or_insert_with(h, &key_buf, || 0u32) += 1;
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
                            buckets_guard.resize(arena_buckets_bytes(&buckets))?;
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
    budget.check_not_cancelled()?;

    let mut per_bucket: Vec<Vec<ArenaBucket<u32>>> = (0..NUM_BUCKETS)
        .map(|_| Vec::with_capacity(thread_buckets.len()))
        .collect();
    for tb in thread_buckets {
        for (b, ab) in tb.into_iter().enumerate() {
            if !ab.table.is_empty() {
                per_bucket[b].push(ab);
            }
        }
    }
    let bucket_slots: Vec<Mutex<Option<Vec<ArenaBucket<u32>>>>> = per_bucket
        .into_iter()
        .map(|v| Mutex::new(Some(v)))
        .collect();
    let next_b = AtomicUsize::new(0);
    let found_unordered = AtomicUsize::new(0);
    let merge_workers = workers.min(NUM_BUCKETS);

    let bucket_rows: Vec<Result<Vec<Vec<KeyValue>>, String>> =
        crate::exec_v2::pool::run_parallel(merge_workers, |_| {
            let slots_ref = &bucket_slots;
            let nb_ref = &next_b;
            let fu_ref = &found_unordered;
            {
                let mut rows_out = Vec::new();
                loop {
                    if let BucketTopKMode::UnorderedLimit(k) = topk_mode {
                        if fu_ref.load(AtomOrd::Relaxed) >= k {
                            break;
                        }
                    }
                    let b = nb_ref.fetch_add(1, AtomOrd::Relaxed);
                    if b >= NUM_BUCKETS {
                        break;
                    }
                    let mut abs = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                    let Some(mut merged) = take_largest(&mut abs, |a| a.table.len()) else {
                        continue;
                    };
                    for ab in abs {
                        for (h, off, len, cnt) in ab.table {
                            let key = &ab.arena[off as usize..(off + len) as usize];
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
                                } else if let Some(&Reverse((min_cnt, _, _))) = heap.peek() {
                                    if cnt > min_cnt {
                                        heap.pop();
                                        heap.push(Reverse((cnt, off, len)));
                                    }
                                }
                            }
                            for Reverse((cnt, off, len)) in heap {
                                let key = &merged.arena[off as usize..(off + len) as usize];
                                let kvs = decode_key_bytes(key, group_keys, col_types)?;
                                rows_out.push(
                                    outputs
                                        .iter()
                                        .map(|o| match o.item_ref {
                                            GroupOutputRef::Key(ki) => kvs[ki].clone(),
                                            GroupOutputRef::Agg(_) => KeyValue::I64(cnt as i64),
                                        })
                                        .collect(),
                                );
                            }
                        }
                        BucketTopKMode::UnorderedLimit(k) => {
                            for (_, off, len, cnt) in merged.table {
                                if !passes_having(having, cnt as u64) {
                                    continue;
                                }
                                if fu_ref.fetch_add(1, AtomOrd::Relaxed) >= k {
                                    break;
                                }
                                let key = &merged.arena[off as usize..(off + len) as usize];
                                let kvs = decode_key_bytes(key, group_keys, col_types)?;
                                rows_out.push(
                                    outputs
                                        .iter()
                                        .map(|o| match o.item_ref {
                                            GroupOutputRef::Key(ki) => kvs[ki].clone(),
                                            GroupOutputRef::Agg(_) => KeyValue::I64(cnt as i64),
                                        })
                                        .collect(),
                                );
                            }
                        }
                        BucketTopKMode::All => {
                            for (_, off, len, cnt) in merged.table {
                                if !passes_having(having, cnt as u64) {
                                    continue;
                                }
                                let key = &merged.arena[off as usize..(off + len) as usize];
                                let kvs = decode_key_bytes(key, group_keys, col_types)?;
                                rows_out.push(
                                    outputs
                                        .iter()
                                        .map(|o| match o.item_ref {
                                            GroupOutputRef::Key(ki) => kvs[ki].clone(),
                                            GroupOutputRef::Agg(_) => KeyValue::I64(cnt as i64),
                                        })
                                        .collect(),
                                );
                            }
                        }
                    }
                }
                Ok(rows_out)
            }
        });

    let mut all = Vec::new();
    for res in bucket_rows {
        all.extend(res?);
    }
    Ok(all)
}

/// Arena-backed 256-bucket general hash aggregation for string & composite keys
///, with unified `PartCursorPool` + move-largest merge.
#[allow(clippy::too_many_arguments)]
fn run_arena_general(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    group_keys: &[GroupKeyExpr],
    aggs: &[AggItem],
    regexes: &[Option<CompiledRegexpReplace>],
    needed_cols: &[usize],
    num_schema_cols: usize,
    col_types: &[ColType],
    pg_oids: &[u32],
    has_bpchar_key: bool,
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    topk_mode: BucketTopKMode,
    workers: usize,
    hasher_state: &RandomState,
    budget: &MemoryBudget,
    dialect: SqlDialect,
) -> Result<Vec<Vec<KeyValue>>, String> {
    let num_key_reps = if has_bpchar_key { group_keys.len() } else { 0 };
    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);

    let thread_buckets: Vec<Vec<ArenaBucket<GeneralAcc>>> =
        crate::exec_v2::pool::run_parallel(thread_count, |_| {
            let parts = &desc.parts;
            let err_ref = &first_err;
            let next_ref = &next_chunk;
            let hs = hasher_state.clone();
            {
                let mut buckets: Vec<ArenaBucket<GeneralAcc>> =
                    (0..NUM_BUCKETS).map(|_| ArenaBucket::new()).collect();
                let mut buckets_guard = MemGuard::empty(budget);
                let mut cur_part: Option<usize> = None;
                let mut pool = PartCursorPool::new();
                let mut ordered_preds: Vec<&NativePred> = Vec::new();
                let mut key_buf = Vec::with_capacity(256);
                let mut rx_scratch = Vec::new();

                loop {
                    if err_ref.lock().unwrap().is_some() || budget.is_cancelled() {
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
                            let mut step = |r: usize| -> Result<(), String> {
                                encode_key_row_typed(
                                    group_keys,
                                    col_types,
                                    pg_oids,
                                    &decoded,
                                    regexes,
                                    r,
                                    &mut key_buf,
                                    &mut rx_scratch,
                                )?;
                                let h = hs.hash_one(key_buf.as_slice());
                                let b = (h >> 56) as usize;
                                let acc = buckets[b].get_or_insert_with(h, &key_buf, || {
                                    GeneralAcc::new_typed(aggs, col_types, pg_oids, num_key_reps)
                                });
                                if num_key_reps > 0 {
                                    acc.capture_key_reps(group_keys, pg_oids, &decoded, r);
                                }
                                update_general_acc(acc, aggs, col_types, pg_oids, &decoded, r)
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
                            buckets_guard.resize(arena_buckets_bytes(&buckets))?;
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
    budget.check_not_cancelled()?;

    let mut per_bucket: Vec<Vec<ArenaBucket<GeneralAcc>>> = (0..NUM_BUCKETS)
        .map(|_| Vec::with_capacity(thread_buckets.len()))
        .collect();
    for tb in thread_buckets {
        for (b, ab) in tb.into_iter().enumerate() {
            if !ab.table.is_empty() {
                per_bucket[b].push(ab);
            }
        }
    }
    let bucket_slots: Vec<Mutex<Option<Vec<ArenaBucket<GeneralAcc>>>>> = per_bucket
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
                    let mut abs = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                    let Some(mut merged) = take_largest(&mut abs, |a| a.table.len()) else {
                        continue;
                    };
                    for ab in abs {
                        for (h, off, len, acc) in ab.table {
                            let key = &ab.arena[off as usize..(off + len) as usize];
                            let dst = merged.get_or_insert_with(h, key, || {
                                GeneralAcc::new_typed(aggs, col_types, pg_oids, num_key_reps)
                            });
                            dst.merge_from(acc);
                        }
                    }
                    let entries: Vec<(u32, u32, GeneralAcc)> = match topk_mode {
                        BucketTopKMode::CountDescLimit(k) if merged.table.len() > k => {
                            let mut v: Vec<(u32, u32, GeneralAcc)> = merged
                                .table
                                .into_iter()
                                .filter(|(_, _, _, a)| passes_having(having, a.count_star))
                                .map(|(_, o, l, a)| (o, l, a))
                                .collect();
                            if v.len() > k {
                                for (_, _, acc) in &v {
                                    validate_general_acc_overflow(acc, aggs)?;
                                }
                                v.select_nth_unstable_by(k, |a, b| {
                                    b.2.count_star.cmp(&a.2.count_star)
                                });
                                v.truncate(k);
                            }
                            v
                        }
                        _ => merged
                            .table
                            .into_iter()
                            .filter(|(_, _, _, a)| passes_having(having, a.count_star))
                            .map(|(_, o, l, a)| (o, l, a))
                            .collect(),
                    };
                    for (off, len, acc) in entries {
                        let key = &merged.arena[off as usize..(off + len) as usize];
                        let kvs = decode_key_bytes(key, group_keys, col_types)?;
                        rows_out.push(build_general_output_row(
                            &kvs, &acc, aggs, col_types, outputs, dialect,
                        )?);
                    }
                }
                Ok(rows_out)
            }
        });

    let mut all = Vec::new();
    for res in bucket_rows {
        all.extend(res?);
    }
    Ok(all)
}

fn build_general_output_row(
    key_vals: &[KeyValue],
    acc: &GeneralAcc,
    aggs: &[AggItem],
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
    dialect: SqlDialect,
) -> Result<Vec<KeyValue>, String> {
    outputs
        .iter()
        .map(|o| match o.item_ref {
            GroupOutputRef::Key(ki) => {
                if let Some(Some(rep)) = acc.key_reps.get(ki) {
                    Ok(KeyValue::Utf8(
                        unsafe { std::str::from_utf8_unchecked(rep) }.to_string(),
                    ))
                } else {
                    Ok(key_vals[ki].clone())
                }
            }
            GroupOutputRef::Agg(ai) => {
                agg_slot_to_key_value(&acc.slots[ai], &aggs[ai], col_types, dialect)
            }
        })
        .collect()
}

fn output_col_type(
    item: &GroupOutputItem,
    group_keys: &[GroupKeyExpr],
    aggs: &[AggItem],
    col_types: &[ColType],
) -> ColType {
    match item.item_ref {
        GroupOutputRef::Key(ki) => match &group_keys[ki] {
            GroupKeyExpr::Col(c) => col_types[*c],
            GroupKeyExpr::ColAddConst { .. } => ColType::I64,
            GroupKeyExpr::ConstI64(_) => ColType::I64,
            GroupKeyExpr::Extract { .. } => ColType::I32,
            GroupKeyExpr::DateTrunc { .. } => ColType::TsMicro,
            GroupKeyExpr::RegexpReplace { .. } | GroupKeyExpr::CaseWhenZero { .. } => ColType::Utf8,
        },
        GroupOutputRef::Agg(ai) => match aggs[ai].kind {
            AggKind::CountStar
            | AggKind::CountNull
            | AggKind::CountCol(_)
            | AggKind::CountDistinct(_)
            | AggKind::SumOctetLength(_)
            | AggKind::SumCharLength(_) => ColType::I64,
            AggKind::SumCol { col, .. } => {
                if col_types[col] == ColType::F64 {
                    ColType::F64
                } else {
                    ColType::I64
                }
            }
            AggKind::AvgCol { .. } | AggKind::AvgOctetLength(_) | AggKind::AvgCharLength(_) => {
                ColType::F64
            }
            AggKind::MinCol(col) | AggKind::MaxCol(col) => col_types[col],
        },
    }
}

fn serialize_output_rows(
    rows: &[Vec<KeyValue>],
    group_keys: &[GroupKeyExpr],
    aggs: &[AggItem],
    outputs: &[GroupOutputItem],
    col_types: &[ColType],
) -> Result<Vec<Value>, String> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let mut fields = Vec::with_capacity(outputs.len());
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(outputs.len());

    for (oi, out_item) in outputs.iter().enumerate() {
        let ct = output_col_type(out_item, group_keys, aggs, col_types);
        fields.push(Field::new(&out_item.output_name, ct.to_arrow(), true));
        let arr: ArrayRef = match ct {
            ColType::Bool => std::sync::Arc::new(BooleanArray::from(
                rows.iter()
                    .map(|r| match r[oi] {
                        KeyValue::Bool(b) => Some(b),
                        _ => None,
                    })
                    .collect::<Vec<_>>(),
            )),
            ColType::I16 => std::sync::Arc::new(Int16Array::from(
                rows.iter()
                    .map(|r| match r[oi] {
                        KeyValue::I16(x) => Some(x),
                        _ => None,
                    })
                    .collect::<Vec<_>>(),
            )),
            ColType::I32 => std::sync::Arc::new(Int32Array::from(
                rows.iter()
                    .map(|r| match r[oi] {
                        KeyValue::I32(x) => Some(x),
                        _ => None,
                    })
                    .collect::<Vec<_>>(),
            )),
            ColType::Date32 => std::sync::Arc::new(Date32Array::from(
                rows.iter()
                    .map(|r| match r[oi] {
                        KeyValue::Date32(x) => Some(x),
                        _ => None,
                    })
                    .collect::<Vec<_>>(),
            )),
            ColType::I64 => std::sync::Arc::new(Int64Array::from(
                rows.iter()
                    .map(|r| match r[oi] {
                        KeyValue::I64(x) => Some(x),
                        _ => None,
                    })
                    .collect::<Vec<_>>(),
            )),
            ColType::TsMicro => std::sync::Arc::new(TimestampMicrosecondArray::from(
                rows.iter()
                    .map(|r| match r[oi] {
                        KeyValue::TsMicro(x) => Some(x),
                        _ => None,
                    })
                    .collect::<Vec<_>>(),
            )),
            ColType::F64 => std::sync::Arc::new(Float64Array::from(
                rows.iter()
                    .map(|r| match r[oi] {
                        KeyValue::F64(x) => Some(x),
                        _ => None,
                    })
                    .collect::<Vec<_>>(),
            )),
            ColType::Utf8 => std::sync::Arc::new(StringArray::from(
                rows.iter()
                    .map(|r| match &r[oi] {
                        KeyValue::Utf8(s) => Some(s.clone()),
                        _ => None,
                    })
                    .collect::<Vec<_>>(),
            )),
        };
        arrays.push(arr);
    }

    let batch = RecordBatch::try_new(std::sync::Arc::new(Schema::new(fields)), arrays)
        .map_err(|e| format!("build group_by batch: {e}"))?;
    serialize_batch_to_json(&batch)
}

#[cfg(test)]
mod tests {
    use super::CompiledRegexpReplace;

    fn apply_rr(pattern: &str, replacement: &str, input: &str) -> String {
        let compiled = CompiledRegexpReplace::compile(pattern, replacement).unwrap();
        let mut scratch = Vec::new();
        let out = compiled.apply(input.as_bytes(), &mut scratch);
        String::from_utf8(out.to_vec()).unwrap()
    }

    #[test]
    fn test_regexp_replace_delimited_capture_and_backtracking() {
        for pat in [
            r"^https?://(?:www\.)?([^/]+)/.*$",
            r"(?s)^https?://(?:www\.)?([^/]+)/.*$",
        ] {
            let compiled = CompiledRegexpReplace::compile(pat, r"\1").unwrap();
            assert!(matches!(compiled, CompiledRegexpReplace::Delimited { .. }));
            assert_eq!(apply_rr(pat, r"\1", "http://www./foo"), "www.");
            assert_eq!(apply_rr(pat, r"\1", "http://www.//foo"), "www.");
            assert_eq!(apply_rr(pat, r"\1", "https://www./"), "www.");
            assert_eq!(apply_rr(pat, r"\1", "http://www."), "http://www.");
            assert_eq!(apply_rr(pat, r"\1", "http://www/foo"), "www");
            assert_eq!(apply_rr(pat, r"\1", "http://www.a/b"), "a");
            assert_eq!(apply_rr(pat, r"\1", "http://www.www./foo"), "www.");
            assert_eq!(apply_rr(pat, r"\1", "http:///foo"), "http:///foo");
            assert_eq!(
                apply_rr(pat, r"\1", "https://example.com/foo\nbar"),
                "example.com"
            );
            assert_eq!(
                apply_rr(pat, r"\1", "https://ex\nample.com/foo"),
                "ex\nample.com"
            );
            assert_eq!(apply_rr(pat, r"\1", ""), "");
            assert_eq!(apply_rr(pat, r"\1", "abc"), "abc");
        }
        // Arbitrary non-URL delimited patterns also compile to Delimited
        let user_pat = r"^user:(?:admin_)?([^:]+):.*$";
        assert!(matches!(
            CompiledRegexpReplace::compile(user_pat, r"\1").unwrap(),
            CompiledRegexpReplace::Delimited { .. }
        ));
        assert_eq!(apply_rr(user_pat, r"\1", "user:admin_alice:42"), "alice");
        assert_eq!(apply_rr(user_pat, r"\1", "user:bob:42"), "bob");
        assert_eq!(apply_rr(user_pat, r"\1", "user:admin_:42"), "admin_");
        assert_eq!(apply_rr(user_pat, r"\1", "other:bob:42"), "other:bob:42");
    }

    #[test]
    fn test_regexp_replace_general_pg17_semantics() {
        // $1 must NOT trigger Delimited fast path
        let c = CompiledRegexpReplace::compile(r"^https?://(?:www\.)?([^/]+)/.*$", "$1").unwrap();
        assert!(matches!(c, CompiledRegexpReplace::General { .. }));
        assert_eq!(
            apply_rr(
                r"^https?://(?:www\.)?([^/]+)/.*$",
                "$1",
                "http://www.example.com/foo"
            ),
            "$1"
        );
        assert_eq!(
            apply_rr(
                r"^https?://(?:www\.)?([^/]+)/.*$",
                "$1",
                "https://example.com/foo\nbar"
            ),
            "$1"
        );
        assert_eq!(
            apply_rr(r"^https?://(?:www\.)?([^/]+)/.*$", "$1", "abc"),
            "abc"
        );

        // PG17 default ARE mode matches \n with '.'
        assert_eq!(apply_rr("a.b", "X", "a\nb"), "X");
        assert_eq!(apply_rr("^a.*b$", "X", "a\nb"), "X");
        assert_eq!(apply_rr("^b", "X", "a\nb"), "a\nb");

        // Literal $, \&, \\, \0, \x, trailing \, braced \1..\9, first-match-only
        assert_eq!(apply_rr("a", "$1", "abc"), "$1bc");
        assert_eq!(apply_rr("(a)", "$$1", "abc"), "$$1bc");
        assert_eq!(apply_rr("(a)", r"\&", "abc"), "abc");
        assert_eq!(apply_rr("foo", r"\\&", "foo_mid_bar"), r"\&_mid_bar");
        assert_eq!(apply_rr("(a)", r"\\", "abc"), r"\bc");
        assert_eq!(apply_rr("(a)", r"\\1", "abc"), r"\1bc");
        assert_eq!(apply_rr("(a)", r"\\\1", "abc"), r"\abc");
        assert_eq!(apply_rr("(a)", r"\0", "abc"), r"\0bc");
        assert_eq!(apply_rr("(a)", r"\x", "abc"), r"\xbc");
        assert_eq!(apply_rr("(a)", r"\", "abc"), r"\bc");
        assert_eq!(
            apply_rr(
                "(a)(1)(b)(2)(c)(3)(d)(4)(e)(5)",
                r"\10",
                "a1b2c3d4e5f6g7h8i9j0"
            ),
            "a0f6g7h8i9j0"
        );
        assert_eq!(apply_rr("(a)", r"\1foo", "abc"), "afoobc");
        assert_eq!(apply_rr("(a)|(z)", r"\1-\2", "abc"), "a-bc");
        assert_eq!(apply_rr("a", "X", "aba"), "Xba");
        assert_eq!(
            apply_rr(r"^(https?)://([^/]+)/.*$", r"\1:$2:\2", "http://www./foo"),
            "http:$2:www."
        );
    }

    #[test]
    fn test_utf8_distinct_i64_preserves_all_null_groups_and_null_keys() {
        use std::sync::Arc;

        use crate::{
            exec_v2::try_execute_native,
            format_v2::{
                reader::PartReader,
                writer::{finalize_part_dir, write_i64_column, write_utf8_column},
                ColType, ColumnMeta, CompressionCodec, PartMetaExt,
            },
            provider_v2::V2TableDesc,
        };

        let dir = std::env::temp_dir().join(format!(
            "pg_lamina_gb_m5_{}_{}",
            std::process::id(),
            "utf8_distinct_null"
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let txts = vec![
            Some("only_null"),
            Some("only_null"),
            None,
            None,
            Some(""),
            Some("has_val"),
            Some("has_val"),
            Some("has_val"),
        ];
        let bi_vals = vec![0i64, 0, 0, 0, 1, 10, 0, 10];
        let bi_valid = vec![false, false, false, false, true, true, false, true];

        let w0 =
            write_utf8_column(&dir, 0, txts.len(), |r| txts[r], CompressionCodec::Zstd).unwrap();
        let w1 =
            write_i64_column(&dir, 1, &bi_vals, Some(&bi_valid), CompressionCodec::Zstd).unwrap();

        let cols = vec![
            ColumnMeta {
                name: "txt".into(),
                col_type: ColType::Utf8,
                pg_oid: 25,
                nullable: true,
                encoding: w0.encoding,
                codec: w0.codec,
                has_nulls: w0.has_nulls,
                data_bytes: w0.data_bytes,
            },
            ColumnMeta {
                name: "bi".into(),
                col_type: ColType::I64,
                pg_oid: 20,
                nullable: true,
                encoding: w1.encoding,
                codec: w1.codec,
                has_nulls: w1.has_nulls,
                data_bytes: w1.data_bytes,
            },
        ];
        finalize_part_dir(&dir, txts.len() as u64, vec![], cols, None).unwrap();
        let part = Arc::new(PartReader::open(&dir).unwrap());
        let desc = V2TableDesc {
            table_id: 2,
            name: "t_utf8_dist".into(),
            schema: part.meta().arrow_schema(),
            sort_keys: vec![],
            row_count: txts.len() as u64,
            parts: vec![part],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };

        for workers in [1, 4] {
            let rows = try_execute_native(
                "SELECT txt, count(DISTINCT bi) AS c FROM t_utf8_dist GROUP BY txt ORDER BY txt ASC NULLS LAST",
                &desc,
                workers,
                crate::dialect::SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(rows.len(), 4);
            assert_eq!(rows[0]["txt"], "");
            assert_eq!(rows[0]["c"], 1);
            assert_eq!(rows[1]["txt"], "has_val");
            assert_eq!(rows[1]["c"], 1);
            assert_eq!(rows[2]["txt"], "only_null");
            assert_eq!(rows[2]["c"], 0);
            assert_eq!(rows[3].get("txt"), Some(&serde_json::Value::Null));
            assert_eq!(rows[3]["c"], 0);

            // Fused non-empty fast path: WHERE txt <> ''
            let rows_fused = try_execute_native(
                "SELECT txt, count(DISTINCT bi) AS c FROM t_utf8_dist WHERE txt <> '' GROUP BY txt ORDER BY txt ASC",
                &desc,
                workers,
                crate::dialect::SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(rows_fused.len(), 2);
            assert_eq!(rows_fused[0]["txt"], "has_val");
            assert_eq!(rows_fused[0]["c"], 1);
            assert_eq!(rows_fused[1]["txt"], "only_null");
            assert_eq!(rows_fused[1]["c"], 0);

            // Top-K path: ORDER BY c DESC LIMIT 3
            let rows_topk = try_execute_native(
                "SELECT txt, count(DISTINCT bi) AS c FROM t_utf8_dist GROUP BY txt ORDER BY c DESC, txt ASC NULLS LAST LIMIT 4",
                &desc,
                workers,
                crate::dialect::SqlDialect::Postgres,
            )
            .unwrap()
            .unwrap();
            assert_eq!(rows_topk.len(), 4);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod unordered_limit_tests {
    use std::{
        cell::Cell,
        collections::{HashMap, HashSet},
    };

    use crate::{
        exec_v2::test_util::{Col, Rng, TestTable},
        format_v2::ColEncoding,
    };

    thread_local! {
        /// Granules left for the counting pass of the last unordered LIMIT run on this thread.
        pub(super) static PHASE2_GRANULES: Cell<usize> = const { Cell::new(0) };
    }

    /// `GROUP BY int_dict_key, str_key LIMIT k` (no `ORDER BY`): any `k` groups, each with
    /// its exact count, keys resolved from codes back to values.
    #[test]
    fn code_keys_resolve_to_exact_groups() {
        let mut rng = Rng(9);
        // Over 65,536 distinct `u` values, each repeated: a `u32`-code integer dictionary.
        let n = 280_000usize;
        let u: Vec<i64> = (0..n)
            .map(|_| rng.below(70_000) as i64 * 1_000_003 - 9_000_000_000)
            .collect();
        let r: Vec<i32> = (0..n).map(|_| rng.below(500) as i32 - 250).collect();
        let p: Vec<String> = (0..n)
            .map(|_| match rng.below(4) {
                0 => String::new(),
                _ => format!("p{}", rng.below(30)),
            })
            .collect();
        let t = TestTable::new(
            &["u", "r", "p"],
            vec![vec![
                Col::I64(u.clone()),
                Col::I32(r.clone()),
                Col::Str(p.clone()),
            ]],
        );
        assert_eq!(t.encoding(0, 0), ColEncoding::IntDictU32);
        assert_eq!(t.encoding(0, 1), ColEncoding::IntDictU16);
        let mut by_up: HashMap<(i64, String), u64> = HashMap::new();
        let mut by_rp: HashMap<(i64, String), u64> = HashMap::new();
        let mut by_rp_ne: HashMap<(i64, String), u64> = HashMap::new();
        for i in 0..n {
            *by_up.entry((u[i], p[i].clone())).or_default() += 1;
            *by_rp.entry((r[i] as i64, p[i].clone())).or_default() += 1;
            if !p[i].is_empty() {
                *by_rp_ne.entry((r[i] as i64, p[i].clone())).or_default() += 1;
            }
        }
        let check = |sql: &str, col: &str, want: &HashMap<(i64, String), u64>, k: usize| {
            for workers in [1, 4] {
                let got = t.run(sql, workers);
                assert_eq!(got.len(), k.min(want.len()), "{sql}");
                let mut seen = HashSet::new();
                for row in &got {
                    let key = (
                        row[col].as_i64().unwrap(),
                        row["p"].as_str().unwrap().to_string(),
                    );
                    assert_eq!(want.get(&key).copied(), row["c"].as_u64(), "{key:?}");
                    assert!(seen.insert(key));
                }
            }
        };
        check(
            "SELECT u, p, COUNT(*) AS c FROM t GROUP BY u, p LIMIT 10",
            "u",
            &by_up,
            10,
        );
        check(
            "SELECT r, p, COUNT(*) AS c FROM t GROUP BY r, p LIMIT 25",
            "r",
            &by_rp,
            25,
        );
        check(
            "SELECT p, r, COUNT(*) AS c FROM t WHERE p <> '' GROUP BY p, r LIMIT 7",
            "r",
            &by_rp_ne,
            7,
        );
    }

    /// `GROUP BY ts, extract(minute FROM ts) LIMIT k` and `GROUP BY h, CASE WHEN h = 0 ..`
    /// on integer-dictionary columns: the derived keys must see values, not codes.
    #[test]
    fn arena_unordered_limit_derived_keys_on_int_dict_cols() {
        use std::collections::HashMap;

        use ahash::RandomState;

        use crate::{
            exec_v2::test_util::{kv_i64, Col, Rng, TestTable},
            format_v2::index::KeyValue,
        };

        let mut rng = Rng(77);
        let n = 30_000usize;
        let (mut ts, mut h, mut url) = (vec![], vec![], vec![]);
        for _ in 0..n {
            let u = rng.below(300) as i64;
            ts.push(1_600_000_000_000_000 + u * 7_777_777_777);
            let v = rng.below(40) as i64;
            h.push((v - 3).wrapping_mul(0x9E37_79B9_7F4A_7C15_u64 as i64));
            url.push(format!("http://site/{}", rng.below(5)));
        }
        let t = TestTable::new(
            &["ts", "h", "url"],
            vec![vec![
                Col::Ts(ts.clone()),
                Col::I64(h.clone()),
                Col::Str(url.clone()),
            ]],
        );
        assert!(
            t.desc.parts[0].int_dict(0).unwrap().is_some(),
            "ts is IntDict"
        );
        assert!(
            t.desc.parts[0].int_dict(1).unwrap().is_some(),
            "h is IntDict"
        );
        let minute = |x: i64| x.div_euclid(60_000_000).rem_euclid(60);
        let num = kv_i64;
        let mut by_ts: HashMap<i64, i64> = HashMap::new();
        let mut by_case: HashMap<(i64, String), i64> = HashMap::new();
        for i in 0..n {
            *by_ts.entry(ts[i]).or_default() += 1;
            let s = if h[i] == 0 {
                url[i].clone()
            } else {
                "x".into()
            };
            *by_case.entry((h[i], s)).or_default() += 1;
        }
        let direct = |sql: &str| {
            let q = t.group_by(sql);
            let mut needed: Vec<usize> = (0..3).collect();
            needed.retain(|&c| sql.contains(["ts", "h", "url"][c]));
            super::run_arena_count_unordered_limit(
                &t.desc,
                None,
                &q.chunks,
                &q.group_keys,
                &(0..q.group_keys.len()).map(|_| None).collect::<Vec<_>>(),
                &needed,
                3,
                &t.col_types(),
                &q.outputs,
                10,
                4,
                &RandomState::with_seeds(1, 2, 3, 4),
            )
            .unwrap()
        };

        let sql = "SELECT ts, extract(minute FROM ts) AS m, COUNT(*) AS c FROM t \
                   GROUP BY ts, m LIMIT 10";
        let rows = direct(sql);
        assert_eq!(rows.len(), 10);
        for r in &rows {
            let (x, m, c) = (num(&r[0]), num(&r[1]), num(&r[2]));
            assert_eq!(m, minute(x), "minute of {x}");
            assert_eq!(Some(&c), by_ts.get(&x), "count of {x}");
        }
        for r in t.run(sql, 4) {
            let m = r["m"].as_f64().unwrap() as i64;
            // Timestamps may render as text; then only the minute range is checked.
            if let Some(x) = r["ts"].as_i64() {
                assert_eq!(m, minute(x));
            }
            assert!((0..60).contains(&m));
        }

        let sql = "SELECT h, CASE WHEN h = 0 THEN url ELSE 'x' END AS s, COUNT(*) AS c \
                   FROM t GROUP BY h, s LIMIT 10";
        let rows = direct(sql);
        assert_eq!(rows.len(), 10);
        for r in &rows {
            let KeyValue::Utf8(s) = &r[1] else {
                panic!("case key: {:?}", r[1]);
            };
            let key = (num(&r[0]), s.clone());
            assert_eq!(by_case.get(&key), Some(&num(&r[2])), "{key:?}");
        }
        let got = t.run(sql, 4);
        assert_eq!(got.len(), 10);
        for r in got {
            let key = (
                r["h"].as_i64().unwrap(),
                r["s"].as_str().unwrap().to_string(),
            );
            assert_eq!(by_case.get(&key).copied(), r["c"].as_i64(), "{key:?}");
        }
    }

    /// Unordered `GROUP BY ... LIMIT k` keyed by string and integer dictionary codes
    /// (`u16` and `u32` codes, NULL keys): exact counts, and granules without a seed code
    /// are pruned before the counting pass.
    #[test]
    fn arena_unordered_limit_dict_code_keys_and_granule_pruning() {
        use std::collections::HashMap;

        use ahash::RandomState;

        use crate::{
            exec_v2::test_util::{kv_i64, Col, TestTable},
            format_v2::{index::KeyValue, ColEncoding, GRANULE_ROWS},
        };

        let g = GRANULE_ROWS;
        let n = 20 * g;
        let (mut s, mut s2, mut d, mut w) = (vec![], vec![], vec![], vec![]);
        for r in 0..n {
            let early = r < 2 * g;
            s.push(if early && r % 11 == 0 {
                None
            } else if early {
                Some(format!("a{}", r % 5))
            } else {
                Some(format!("b{}", r % 7))
            });
            // Over 4,096 distinct values: a blocked dictionary with granule spans.
            s2.push(if early {
                format!("x{}", r % 3)
            } else {
                format!("y{:06}", r % 5_000)
            });
            // The early `d` values come back in granules 4 and 5 (with other `s2`).
            d.push(if early || (4 * g..6 * g).contains(&r) {
                (r % 4) as i64 * 1_000_003
            } else {
                10_000_000 + (r % 9) as i64 * 77
            });
            // 65,536 distinct values (over the `u16` code range), 2 or 3 rows each.
            w.push(format!("w{:012}", r * 2 / 5));
        }
        let t = TestTable::new(
            &["s", "s2", "d", "w"],
            vec![vec![
                Col::StrN(s.clone()),
                Col::Str(s2.clone()),
                Col::I64(d.clone()),
                Col::Str(w.clone()),
            ]],
        );
        assert_eq!(t.encoding(0, 0), ColEncoding::DictU16);
        assert_eq!(t.encoding(0, 1), ColEncoding::DictU16);
        assert_eq!(t.encoding(0, 2), ColEncoding::IntDictU16);
        assert_eq!(t.encoding(0, 3), ColEncoding::DictU32);

        let text = |v: &KeyValue| match v {
            KeyValue::Utf8(x) => Some(x.clone()),
            KeyValue::Null => None,
            o => panic!("not a string: {o:?}"),
        };
        let int = kv_i64;
        // Runs `sql` with `needed` columns; returns the rows and the granules counted.
        let direct = |sql: &str, needed: &[usize], k: usize| {
            let q = t.group_by(sql);
            let rows = super::run_arena_count_unordered_limit(
                &t.desc,
                None,
                &q.chunks,
                &q.group_keys,
                &(0..q.group_keys.len()).map(|_| None).collect::<Vec<_>>(),
                needed,
                4,
                &t.col_types(),
                &q.outputs,
                k,
                4,
                &RandomState::with_seeds(1, 2, 3, 4),
            )
            .unwrap();
            (rows, PHASE2_GRANULES.with(Cell::get))
        };

        // NULL string keys: `s` is not used for pruning, `d` keeps granules 0, 1, 4, 5.
        let mut want: HashMap<(Option<String>, i64), i64> = HashMap::new();
        for r in 0..n {
            *want.entry((s[r].clone(), d[r])).or_default() += 1;
        }
        let (rows, kept) = direct(
            "SELECT s, d, COUNT(*) AS c FROM t GROUP BY s, d LIMIT 10",
            &[0, 2],
            10,
        );
        assert_eq!(rows.len(), 10);
        assert!(rows.iter().any(|r| r[0] == KeyValue::Null), "a NULL key");
        for r in &rows {
            let key = (text(&r[0]), int(&r[1]));
            assert_eq!(want.get(&key), Some(&int(&r[2])), "{key:?}");
        }
        assert_eq!(kept, 4, "granules 0, 1, 4, 5");

        // Two code-keyed columns: the masks intersect to granules 0 and 1.
        let mut want: HashMap<(String, i64), i64> = HashMap::new();
        for r in 0..n {
            *want.entry((s2[r].clone(), d[r])).or_default() += 1;
        }
        let (rows, kept) = direct(
            "SELECT s2, d, COUNT(*) AS c FROM t GROUP BY s2, d LIMIT 7",
            &[1, 2],
            7,
        );
        assert_eq!(rows.len(), 7);
        for r in &rows {
            let key = (text(&r[0]).unwrap(), int(&r[1]));
            assert_eq!(want.get(&key), Some(&int(&r[2])), "{key:?}");
        }
        assert_eq!(kept, 2);

        // `u32` string codes: the first keys live in granule 0 only.
        let (rows, kept) = direct("SELECT w, COUNT(*) AS c FROM t GROUP BY w LIMIT 5", &[3], 5);
        assert_eq!(rows.len(), 5);
        for r in &rows {
            let v = text(&r[0]).unwrap();
            let x = v[1..].parse::<usize>().unwrap();
            assert!(x < g * 2 / 5, "{v}");
            let want = (0..n).filter(|r| r * 2 / 5 == x).count() as i64;
            assert_eq!(int(&r[1]), want, "{v}");
        }
        assert_eq!(kept, 1);

        // Every `s` group (the NULL group included) through the full executor.
        let mut want: HashMap<Option<String>, u64> = HashMap::new();
        for v in &s {
            *want.entry(v.clone()).or_default() += 1;
        }
        let sql = "SELECT s, COUNT(*) AS c FROM t GROUP BY s LIMIT 20";
        for workers in [1, 4] {
            let got = t.run(sql, workers);
            assert_eq!(got.len(), want.len(), "{sql}");
            for r in got {
                let key = r["s"].as_str().map(str::to_string);
                assert_eq!(want.get(&key).copied(), r["c"].as_u64(), "{key:?}");
            }
        }
    }
}
