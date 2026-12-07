//! Two-level open-addressing native hash aggregation engine for Format v2.
//!
//! Uses 256-bucket thread-local partitioning followed by lock-free parallel bucket
//! merging across all worker threads, with:
//! - Flat `i64` / `u128` `hashbrown::HashMap` fast paths for 1–2 fixed-width integer keys.
//! - Arena-backed `hashbrown::HashTable` (zero per-key heap allocations) for string and
//!   composite keys.
//! - Compact `u64` value slot for `COUNT(*)`-only queries (8 bytes/group).

use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
    sync::{
        atomic::{AtomicUsize, Ordering as AtomOrd},
        Mutex,
    },
};

use ahash::{AHashSet, RandomState};
use datafusion::arrow::{
    array::{
        ArrayRef, BooleanArray, Date32Array, Float64Array, Int16Array, Int32Array, Int64Array,
        StringArray, TimestampMicrosecondArray,
    },
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use hashbrown::{HashMap, HashTable};
use regex::bytes::Regex as BytesRegex;
use serde_json::Value;

use crate::{
    exec_v2::{
        build_pruned_chunks, eval_conjuncts_on_granule, extract_key_value,
        filter::{decode_col, pred_cost, split_conjuncts, Selection},
        plan::{
            AggItem, AggKind, GroupKeyExpr, GroupOrderSpec, GroupOutputItem, GroupOutputRef,
            HavingPred, NativePred,
        },
        serialize_batch_to_json, MAX_RESULT_ROWS,
    },
    format_v2::{
        index::KeyValue,
        raw::{RawBlockCursor, RawGranule},
        ColType,
    },
    provider_v2::V2TableDesc,
};

const NUM_BUCKETS: usize = 256;

/// Trait for per-group aggregate accumulator state.
trait GroupAcc: Send + Sized {
    fn new_empty(aggs: &[AggItem]) -> Self;
    fn merge_from(&mut self, other: Self);
    fn count_star(&self) -> u64;
}

/// Ultra-compact 8-byte accumulator for `COUNT(*)`-only queries (`Q07, Q12, Q14-Q18, Q33-Q42`).
#[derive(Clone, Copy, Default)]
struct CountOnlyAcc(u64);

impl GroupAcc for CountOnlyAcc {
    #[inline]
    fn new_empty(_aggs: &[AggItem]) -> Self {
        Self(0)
    }
    #[inline]
    fn merge_from(&mut self, other: Self) {
        self.0 += other.0;
    }
    #[inline]
    fn count_star(&self) -> u64 {
        self.0
    }
}

/// General per-aggregate slot for arbitrary multi-aggregate queries.
enum AggSlot {
    Count(u64),
    SumI128 { sum: i128, count: u64 },
    SumF64 { sum: f64, count: u64 },
    AvgLen { sum_bytes: u64, count: u64 },
    MinI64(Option<i64>),
    MaxI64(Option<i64>),
    MinF64(Option<f64>),
    MaxF64(Option<f64>),
    MinStr(Option<Vec<u8>>),
    MaxStr(Option<Vec<u8>>),
    DistinctI64(AHashSet<i64>),
    DistinctUtf8(AHashSet<Vec<u8>>),
}

struct GeneralAcc {
    count_star: u64,
    slots: Vec<AggSlot>,
}

impl GeneralAcc {
    fn new_typed(aggs: &[AggItem], col_types: &[ColType]) -> Self {
        let slots = aggs
            .iter()
            .map(|a| match a.kind {
                AggKind::CountStar | AggKind::CountCol(_) => AggSlot::Count(0),
                AggKind::SumCol { col, .. } | AggKind::AvgCol { col, .. } => {
                    if col_types[col] == ColType::F64 {
                        AggSlot::SumF64 { sum: 0.0, count: 0 }
                    } else {
                        AggSlot::SumI128 { sum: 0, count: 0 }
                    }
                }
                AggKind::AvgOctetLength(_) => AggSlot::AvgLen {
                    sum_bytes: 0,
                    count: 0,
                },
                AggKind::MinCol(col) => match col_types[col] {
                    ColType::F64 => AggSlot::MinF64(None),
                    ColType::Utf8 => AggSlot::MinStr(None),
                    _ => AggSlot::MinI64(None),
                },
                AggKind::MaxCol(col) => match col_types[col] {
                    ColType::F64 => AggSlot::MaxF64(None),
                    ColType::Utf8 => AggSlot::MaxStr(None),
                    _ => AggSlot::MaxI64(None),
                },
                AggKind::CountDistinct(col) => {
                    if col_types[col] == ColType::Utf8 {
                        AggSlot::DistinctUtf8(AHashSet::new())
                    } else {
                        AggSlot::DistinctI64(AHashSet::new())
                    }
                }
            })
            .collect();
        Self {
            count_star: 0,
            slots,
        }
    }

    fn merge_from(&mut self, other: Self) {
        self.count_star += other.count_star;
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
                    AggSlot::SumF64 { sum: s1, count: c1 },
                    AggSlot::SumF64 { sum: s2, count: c2 },
                ) => {
                    *s1 += s2;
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
                    *a = Some(a.map_or(b, |c| c.min(b)));
                }
                (AggSlot::MaxF64(a), AggSlot::MaxF64(Some(b))) => {
                    *a = Some(a.map_or(b, |c| c.max(b)));
                }
                (AggSlot::MinStr(a), AggSlot::MinStr(Some(b))) => {
                    if a.as_ref().map_or(true, |c| &b < c) {
                        *a = Some(b);
                    }
                }
                (AggSlot::MaxStr(a), AggSlot::MaxStr(Some(b))) => {
                    if a.as_ref().map_or(true, |c| &b > c) {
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
                (AggSlot::DistinctUtf8(a), AggSlot::DistinctUtf8(b)) => {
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

/// Arena-backed open-addressing hash bucket (zero per-key heap allocations!).
struct ArenaBucket<V> {
    arena: Vec<u8>,
    table: HashTable<(u64, u32, u32, V)>,
}

impl<V> ArenaBucket<V> {
    fn new() -> Self {
        Self {
            arena: Vec::new(),
            table: HashTable::new(),
        }
    }

    #[inline]
    fn get_or_insert_with(&mut self, hash: u64, key: &[u8], init: impl FnOnce() -> V) -> &mut V {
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
}

/// Compiled `REGEXP_REPLACE` evaluator (fast byte path for URL domain extraction,
/// general compiled `regex::bytes::Regex` for any other pattern).
enum CompiledRegexpReplace {
    UrlHost,
    General { regex: BytesRegex, repl: Vec<u8> },
}

impl CompiledRegexpReplace {
    fn compile(pattern: &str, replacement: &str) -> Result<Self, String> {
        if (pattern == r"(?s)^https?://(?:www\.)?([^/]+)/.*$"
            || pattern == r"^https?://(?:www\.)?([^/]+)/.*$")
            && (replacement == r"\1" || replacement == "$1")
        {
            return Ok(Self::UrlHost);
        }
        let regex = BytesRegex::new(pattern).map_err(|e| format!("compile regex: {e}"))?;
        // Convert PostgreSQL `\1`..`\9` capture references to Rust regex `$1`..`$9`.
        let mut rust_repl = String::with_capacity(replacement.len());
        let mut chars = replacement.chars().peekable();
        while let Some(c) = chars.next() {
            if c == '\\' {
                if let Some(&next) = chars.peek() {
                    if next.is_ascii_digit() {
                        rust_repl.push('$');
                        rust_repl.push(chars.next().unwrap());
                        continue;
                    }
                }
            }
            rust_repl.push(c);
        }
        Ok(Self::General {
            regex,
            repl: rust_repl.into_bytes(),
        })
    }

    #[inline]
    fn apply<'a>(&self, input: &'a [u8], scratch: &'a mut Vec<u8>) -> &'a [u8] {
        match self {
            Self::UrlHost => {
                let rest = if let Some(r) = input.strip_prefix(b"http://") {
                    r
                } else if let Some(r) = input.strip_prefix(b"https://") {
                    r
                } else {
                    return input;
                };
                let rest = rest.strip_prefix(b"www.").unwrap_or(rest);
                if let Some(slash) = memchr::memchr(b'/', rest) {
                    if slash > 0 {
                        return &rest[..slash];
                    }
                }
                input
            }
            Self::General { regex, repl } => match regex.replace(input, repl.as_slice()) {
                std::borrow::Cow::Borrowed(b) => b,
                std::borrow::Cow::Owned(v) => {
                    *scratch = v;
                    scratch.as_slice()
                }
            },
        }
    }
}

/// Evaluate group-key expressions for a single row into a compact byte buffer `out`
/// (with exact reversible decoding for final output materialization).
fn encode_key_row(
    group_keys: &[GroupKeyExpr],
    col_types: &[ColType],
    decoded: &[Option<RawGranule<'_>>],
    regexes: &[Option<CompiledRegexpReplace>],
    row: usize,
    out: &mut Vec<u8>,
    rx_scratch: &mut Vec<u8>,
) {
    out.clear();
    for (ki, expr) in group_keys.iter().enumerate() {
        match expr {
            GroupKeyExpr::ConstI64(_) => {
                // Constant key needs 0 bytes in hash key (reconstructed directly at output!).
            }
            GroupKeyExpr::Col(c) => {
                let raw = decoded[*c].as_ref().unwrap();
                if !raw.is_valid(row) {
                    out.push(0);
                } else {
                    out.push(1);
                    match col_types[*c] {
                        ColType::Utf8 => {
                            let b = raw.get_str_bytes(row).unwrap();
                            out.extend_from_slice(&(b.len() as u32).to_le_bytes());
                            out.extend_from_slice(b);
                        }
                        ColType::F64 => {
                            let v = raw.get_f64(row).unwrap();
                            out.extend_from_slice(&v.to_bits().to_le_bytes());
                        }
                        _ => {
                            let v = raw.get_i64(row).unwrap();
                            out.extend_from_slice(&v.to_le_bytes());
                        }
                    }
                }
            }
            GroupKeyExpr::ColAddConst { col, .. } => {
                // Only needed if base col wasn't already encoded; encode base col value.
                let raw = decoded[*col].as_ref().unwrap();
                if !raw.is_valid(row) {
                    out.push(0);
                } else {
                    out.push(1);
                    out.extend_from_slice(&raw.get_i64(row).unwrap().to_le_bytes());
                }
            }
            GroupKeyExpr::ExtractMinute(c) => {
                let raw = decoded[*c].as_ref().unwrap();
                if !raw.is_valid(row) {
                    out.push(0);
                } else {
                    out.push(1);
                    let ts = raw.get_i64(row).unwrap();
                    let min = ts.div_euclid(60_000_000).rem_euclid(60);
                    out.extend_from_slice(&min.to_le_bytes());
                }
            }
            GroupKeyExpr::DateTruncMinute(c) => {
                let raw = decoded[*c].as_ref().unwrap();
                if !raw.is_valid(row) {
                    out.push(0);
                } else {
                    out.push(1);
                    let ts = raw.get_i64(row).unwrap();
                    let trunc = ts - ts.rem_euclid(60_000_000);
                    out.extend_from_slice(&trunc.to_le_bytes());
                }
            }
            GroupKeyExpr::RegexpReplace { col, .. } => {
                let raw = decoded[*col].as_ref().unwrap();
                if !raw.is_valid(row) {
                    out.push(0);
                } else {
                    out.push(1);
                    let b = raw.get_str_bytes(row).unwrap();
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
                        let b = raw.get_str_bytes(row).unwrap();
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
}

fn decode_key_bytes(
    bytes: &[u8],
    group_keys: &[GroupKeyExpr],
    col_types: &[ColType],
) -> Vec<KeyValue> {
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
            GroupKeyExpr::ColAddConst { col, add } => {
                let present = bytes[pos];
                pos += 1;
                if present == 0 {
                    vals.push(KeyValue::Null);
                } else {
                    let v = i64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap()) + *add;
                    pos += 8;
                    vals.push(match col_types[*col] {
                        ColType::I16 => KeyValue::I16(v as i16),
                        ColType::I32 => KeyValue::I32(v as i32),
                        _ => KeyValue::I64(v),
                    });
                }
            }
            GroupKeyExpr::ExtractMinute(_) => {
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
            GroupKeyExpr::DateTruncMinute(_) => {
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
    vals
}

#[inline]
fn update_general_acc(
    acc: &mut GeneralAcc,
    aggs: &[AggItem],
    col_types: &[ColType],
    decoded: &[Option<RawGranule<'_>>],
    row: usize,
) {
    acc.count_star += 1;
    for (ai, agg) in aggs.iter().enumerate() {
        match (&mut acc.slots[ai], &agg.kind) {
            (AggSlot::Count(c), AggKind::CountStar) => *c += 1,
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
                    *sum += (v + *add_const) as i128;
                    *count += 1;
                }
            }
            (
                AggSlot::SumF64 { sum, count },
                AggKind::SumCol { col, add_const } | AggKind::AvgCol { col, add_const },
            ) => {
                if let Some(v) = decoded[*col].as_ref().unwrap().get_f64(row) {
                    *sum += v + *add_const as f64;
                    *count += 1;
                }
            }
            (AggSlot::AvgLen { sum_bytes, count }, AggKind::AvgOctetLength(col)) => {
                if let Some(b) = decoded[*col].as_ref().unwrap().get_str_bytes(row) {
                    *sum_bytes += b.len() as u64;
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
                    if !v.is_nan() {
                        *cur = Some(cur.map_or(v, |c| c.min(v)));
                    }
                }
            }
            (AggSlot::MaxF64(cur), AggKind::MaxCol(col)) => {
                if let Some(v) = decoded[*col].as_ref().unwrap().get_f64(row) {
                    if !v.is_nan() {
                        *cur = Some(cur.map_or(v, |c| c.max(v)));
                    }
                }
            }
            (AggSlot::MinStr(cur), AggKind::MinCol(col)) => {
                if let Some(b) = decoded[*col].as_ref().unwrap().get_str_bytes(row) {
                    if cur.as_deref().map_or(true, |c| b < c) {
                        *cur = Some(b.to_vec());
                    }
                }
            }
            (AggSlot::MaxStr(cur), AggKind::MaxCol(col)) => {
                if let Some(b) = decoded[*col].as_ref().unwrap().get_str_bytes(row) {
                    if cur.as_deref().map_or(true, |c| b > c) {
                        *cur = Some(b.to_vec());
                    }
                }
            }
            (AggSlot::DistinctI64(set), AggKind::CountDistinct(col)) => {
                if let Some(v) = decoded[*col].as_ref().unwrap().get_i64(row) {
                    set.insert(v);
                }
            }
            (AggSlot::DistinctUtf8(set), AggKind::CountDistinct(col)) => {
                if let Some(b) = decoded[*col].as_ref().unwrap().get_str_bytes(row) {
                    if !set.contains(b) {
                        set.insert(b.to_vec());
                    }
                }
            }
            _ => {
                let _ = col_types;
            }
        }
    }
}

fn agg_slot_to_key_value(slot: &AggSlot, agg: &AggItem, col_types: &[ColType]) -> KeyValue {
    match (slot, &agg.kind) {
        (AggSlot::Count(c), _) => KeyValue::I64(*c as i64),
        (AggSlot::SumI128 { sum, count }, AggKind::SumCol { .. }) => {
            if *count == 0 {
                KeyValue::Null
            } else {
                KeyValue::I64(*sum as i64)
            }
        }
        (AggSlot::SumI128 { sum, count }, AggKind::AvgCol { .. }) => {
            if *count == 0 {
                KeyValue::Null
            } else {
                KeyValue::F64((*sum as f64) / (*count as f64))
            }
        }
        (AggSlot::SumF64 { sum, count }, AggKind::SumCol { .. }) => {
            if *count == 0 {
                KeyValue::Null
            } else {
                KeyValue::F64(*sum)
            }
        }
        (AggSlot::SumF64 { sum, count }, AggKind::AvgCol { .. }) => {
            if *count == 0 {
                KeyValue::Null
            } else {
                KeyValue::F64(*sum / (*count as f64))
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
        (AggSlot::MinStr(v), _) | (AggSlot::MaxStr(v), _) => match v {
            None => KeyValue::Null,
            Some(b) => KeyValue::Utf8(unsafe { std::str::from_utf8_unchecked(b) }.to_string()),
        },
        (AggSlot::DistinctI64(s), _) => KeyValue::I64(s.len() as i64),
        (AggSlot::DistinctUtf8(s), _) => KeyValue::I64(s.len() as i64),
        _ => KeyValue::Null,
    }
}

#[inline]
fn passes_having(having: Option<HavingPred>, count_star: u64) -> bool {
    match having {
        None => true,
        Some(HavingPred::CountStarGt(n)) => count_star > n,
        Some(HavingPred::CountStarGtEq(n)) => count_star >= n,
    }
}

#[inline]
fn hash_u128_bucket(k: u128) -> usize {
    let lo = k as u64;
    let hi = (k >> 64) as u64;
    let mixed = lo.wrapping_mul(0x9E3779B97F4A7C15) ^ hi.wrapping_mul(0xBF58476D1CE4E5B9);
    ((mixed ^ (mixed >> 30)).wrapping_mul(0x94D049BB133111EB) >> 56) as usize
}

#[inline]
fn hash_i64_bucket(k: i64) -> usize {
    (((k as u64).wrapping_mul(0x9E3779B97F4A7C15)) >> 56) as usize
}

/// Main entrypoint for native two-level `GROUP BY` execution.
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

    // Collect all columns required for group keys and aggregates.
    let mut needed_cols: BTreeSet<usize> = BTreeSet::new();
    for gk in group_keys {
        match gk {
            GroupKeyExpr::Col(c)
            | GroupKeyExpr::ColAddConst { col: c, .. }
            | GroupKeyExpr::ExtractMinute(c)
            | GroupKeyExpr::DateTruncMinute(c)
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
            AggKind::CountStar => {}
            AggKind::CountCol(c)
            | AggKind::CountDistinct(c)
            | AggKind::SumCol { col: c, .. }
            | AggKind::AvgCol { col: c, .. }
            | AggKind::AvgOctetLength(c)
            | AggKind::MinCol(c)
            | AggKind::MaxCol(c) => {
                needed_cols.insert(c);
            }
        }
    }
    let needed_col_list: Vec<usize> = needed_cols.into_iter().collect();
    let num_schema_cols = col_types.len();

    let count_only = aggs.iter().all(|a| matches!(a.kind, AggKind::CountStar));
    let chunks = build_pruned_chunks(&desc.parts, filter)?;
    let hasher_state = RandomState::with_seeds(0x517cc1b727220a95, 0x1, 0x2, 0x3);

    // Check if we can use the zero-allocation flat i64 / u128 key fast paths:
    // Fast Path 1: single fixed-width non-f64 column (or ColAddConst of same base col like Q35,
    // or DateTruncMinute like Q42).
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
            GroupKeyExpr::DateTruncMinute(c) => Some((*c, true)),
            _ => None,
        }
    } else if group_keys.iter().all(|gk| match gk {
        GroupKeyExpr::Col(c) | GroupKeyExpr::ColAddConst { col: c, .. } => {
            matches!(col_types[*c], ColType::I16 | ColType::I32 | ColType::I64)
        }
        _ => false,
    }) {
        // Check if all keys derive from the exact same base column (e.g., Q35: ClientIP, ClientIP-1, -2, -3)!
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

    // Fast Path 2: two fixed-width non-f64 columns packed into `u128` (Q30, Q31, Q32, Q40, Q41)!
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

    // Execute the selected specialized 256-bucket two-level hash aggregation!
    let mut final_rows: Vec<Vec<KeyValue>> = if let Some((col, is_trunc_min)) = single_int_col {
        if count_only {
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
                workers,
            )?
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
                outputs,
                having,
                workers,
            )?
        }
    } else if let Some((c0, c1)) = pair_int_cols {
        if count_only {
            run_u128_count_only(
                desc, filter, &chunks, c0, c1, &col_types, outputs, having, workers,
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
                outputs,
                having,
                workers,
            )?
        }
    } else if count_only {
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
            outputs,
            having,
            workers,
            &hasher_state,
        )?
    };

    // Sort by ORDER BY + apply OFFSET / LIMIT.
    if !order_by.is_empty() {
        final_rows.sort_unstable_by(|a, b| cmp_output_rows(a, b, order_by));
    }

    let sliced: Vec<Vec<KeyValue>> = match limit {
        Some(l) => final_rows.into_iter().skip(offset).take(l).collect(),
        None => {
            if final_rows.len().saturating_sub(offset) > MAX_RESULT_ROWS {
                return Err(
                    "prototype output limit is 10000 rows; use aggregation or LIMIT".into(),
                );
            }
            final_rows.into_iter().skip(offset).collect()
        }
    };

    serialize_output_rows(&sliced, group_keys, aggs, outputs, &col_types)
}

fn cmp_output_rows(a: &[KeyValue], b: &[KeyValue], order_by: &[GroupOrderSpec]) -> Ordering {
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
                let base = ka.cmp_asc_nulls_last(kb);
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

fn i64_to_typed_kv(v: Option<i64>, col_type: ColType, add: i64) -> KeyValue {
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

/// Fast Path 1A: Single fixed-width integer key + `COUNT(*)` only (`Q07, Q15, Q35, Q42`).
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
    workers: usize,
) -> Result<Vec<Vec<KeyValue>>, String> {
    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);

    let thread_maps: Vec<(Vec<HashMap<i64, u64, RandomState>>, u64)> = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(thread_count);
        for _ in 0..thread_count {
            let parts = &desc.parts;
            let err_ref = &first_err;
            let next_ref = &next_chunk;
            handles.push(s.spawn(move || {
                let mut buckets: Vec<HashMap<i64, u64, RandomState>> = (0..NUM_BUCKETS)
                    .map(|_| HashMap::with_hasher(RandomState::with_seeds(1, 2, 3, 4)))
                    .collect();
                let mut null_cnt = 0u64;
                let mut cur_part: Option<usize> = None;
                let mut cursors: BTreeMap<usize, RawBlockCursor> = BTreeMap::new();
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
                        cursors.clear();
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
                                    &mut cursors,
                                    g,
                                    g_rows,
                                    &ordered_preds,
                                )?
                            };
                            if sel.is_empty() {
                                continue;
                            }
                            let raw = decode_col(part, &mut cursors, col, g, g_rows)?;
                            let mut step = |r: usize| {
                                if let Some(mut v) = raw.get_i64(r) {
                                    if is_trunc_min {
                                        v -= v.rem_euclid(60_000_000);
                                    }
                                    *buckets[hash_i64_bucket(v)].entry(v).or_insert(0) += 1;
                                } else {
                                    null_cnt += 1;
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
                (buckets, null_cnt)
            }));
        }
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }

    let total_null: u64 = thread_maps.iter().map(|(_, nc)| *nc).sum();
    let next_b = AtomicUsize::new(0);
    let merge_workers = workers.min(NUM_BUCKETS);
    let bucket_rows: Vec<Vec<Vec<KeyValue>>> = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(merge_workers);
        for _ in 0..merge_workers {
            let tm_ref = &thread_maps;
            let nb_ref = &next_b;
            handles.push(s.spawn(move || {
                let mut rows_out = Vec::new();
                loop {
                    let b = nb_ref.fetch_add(1, AtomOrd::Relaxed);
                    if b >= NUM_BUCKETS {
                        break;
                    }
                    let mut merged: HashMap<i64, u64, RandomState> =
                        HashMap::with_hasher(RandomState::with_seeds(1, 2, 3, 4));
                    for (t_buckets, _) in tm_ref {
                        for (&k, &cnt) in &t_buckets[b] {
                            *merged.entry(k).or_insert(0) += cnt;
                        }
                    }
                    for (k, cnt) in merged {
                        if !passes_having(having, cnt) {
                            continue;
                        }
                        rows_out.push(build_i64_output_row(
                            Some(k),
                            cnt,
                            col,
                            group_keys,
                            col_types,
                            outputs,
                        ));
                    }
                }
                rows_out
            }));
        }
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    let mut all: Vec<Vec<KeyValue>> = bucket_rows.into_iter().flatten().collect();
    if total_null > 0 && passes_having(having, total_null) {
        all.push(build_i64_output_row(
            None, total_null, col, group_keys, col_types, outputs,
        ));
    }
    Ok(all)
}

fn build_i64_output_row(
    key: Option<i64>,
    cnt: u64,
    base_col: usize,
    group_keys: &[GroupKeyExpr],
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
) -> Vec<KeyValue> {
    outputs
        .iter()
        .map(|o| match o.item_ref {
            GroupOutputRef::Agg(_) => KeyValue::I64(cnt as i64),
            GroupOutputRef::Key(ki) => match &group_keys[ki] {
                GroupKeyExpr::ColAddConst { add, .. } => {
                    i64_to_typed_kv(key, col_types[base_col], *add)
                }
                GroupKeyExpr::DateTruncMinute(_) => key.map_or(KeyValue::Null, KeyValue::TsMicro),
                _ => i64_to_typed_kv(key, col_types[base_col], 0),
            },
        })
        .collect()
}

/// Fast Path 1B: Single fixed-width integer key + general aggs (`Q08, Q09, Q27`).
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
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    workers: usize,
) -> Result<Vec<Vec<KeyValue>>, String> {
    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);

    let thread_maps: Vec<(
        Vec<HashMap<i64, GeneralAcc, RandomState>>,
        Option<GeneralAcc>,
    )> = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(thread_count);
        for _ in 0..thread_count {
            let parts = &desc.parts;
            let err_ref = &first_err;
            let next_ref = &next_chunk;
            handles.push(s.spawn(move || {
                let mut buckets: Vec<HashMap<i64, GeneralAcc, RandomState>> = (0..NUM_BUCKETS)
                    .map(|_| HashMap::with_hasher(RandomState::with_seeds(1, 2, 3, 4)))
                    .collect();
                let mut null_acc: Option<GeneralAcc> = None;
                let mut cur_part: Option<usize> = None;
                let mut cursors: BTreeMap<usize, RawBlockCursor> = BTreeMap::new();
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
                        cursors.clear();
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
                                    &mut cursors,
                                    g,
                                    g_rows,
                                    &ordered_preds,
                                )?
                            };
                            if sel.is_empty() {
                                continue;
                            }
                            // Decode all needed columns for this granule into owned cursor cache.
                            // Since `decode_col` borrows `cursors` mutably, open separate cursors per col
                            // by extracting bytes into a small per-granule vec!
                            let mut raw_bufs: Vec<Option<Vec<u8>>> = vec![None; num_schema_cols];
                            for &nc in needed_cols {
                                if !cursors.contains_key(&nc) {
                                    cursors.insert(nc, RawBlockCursor::open(part, nc)?);
                                }
                                let marks = part.marks(nc)?;
                                let sl =
                                    cursors.get_mut(&nc).unwrap().read_granule_bytes(marks, g)?;
                                raw_bufs[nc] = Some(sl.to_vec());
                            }
                            let mut decoded: Vec<Option<RawGranule<'_>>> =
                                (0..num_schema_cols).map(|_| None).collect();
                            for &nc in needed_cols {
                                let cm = &part.meta().columns[nc];
                                let dict = part.dict(nc)?.cloned();
                                let sl = raw_bufs[nc].as_deref().unwrap();
                                decoded[nc] = Some(RawGranule::decode(
                                    cm.col_type,
                                    cm.encoding,
                                    dict,
                                    g_rows,
                                    sl,
                                )?);
                            }
                            let key_raw = decoded[col].as_ref().unwrap();
                            let mut step = |r: usize| {
                                if let Some(mut v) = key_raw.get_i64(r) {
                                    if is_trunc_min {
                                        v -= v.rem_euclid(60_000_000);
                                    }
                                    let acc = buckets[hash_i64_bucket(v)]
                                        .entry(v)
                                        .or_insert_with(|| GeneralAcc::new_typed(aggs, col_types));
                                    update_general_acc(acc, aggs, col_types, &decoded, r);
                                } else {
                                    let acc = null_acc.get_or_insert_with(|| {
                                        GeneralAcc::new_typed(aggs, col_types)
                                    });
                                    update_general_acc(acc, aggs, col_types, &decoded, r);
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
                (buckets, null_acc)
            }));
        }
        handles.into_iter().map(|h| h.join().unwrap()).collect()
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

    // Transpose buckets so each bucket `b` is merged exclusively by one worker thread.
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

    let bucket_rows: Vec<Vec<Vec<KeyValue>>> = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(merge_workers);
        for _ in 0..merge_workers {
            let slots_ref = &bucket_slots;
            let nb_ref = &next_b;
            handles.push(s.spawn(move || {
                let mut rows_out = Vec::new();
                loop {
                    let b = nb_ref.fetch_add(1, AtomOrd::Relaxed);
                    if b >= NUM_BUCKETS {
                        break;
                    }
                    let maps = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                    let mut iter = maps.into_iter();
                    let Some(mut merged) = iter.next() else {
                        continue;
                    };
                    for hm in iter {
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
                    for (k, acc) in merged {
                        if !passes_having(having, acc.count_star) {
                            continue;
                        }
                        rows_out.push(build_general_output_row(
                            &group_keys
                                .iter()
                                .map(|gk| match gk {
                                    GroupKeyExpr::ColAddConst { add, .. } => {
                                        i64_to_typed_kv(Some(k), col_types[col], *add)
                                    }
                                    GroupKeyExpr::DateTruncMinute(_) => KeyValue::TsMicro(k),
                                    _ => i64_to_typed_kv(Some(k), col_types[col], 0),
                                })
                                .collect::<Vec<_>>(),
                            &acc,
                            aggs,
                            col_types,
                            outputs,
                        ));
                    }
                }
                rows_out
            }));
        }
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    let mut all: Vec<Vec<KeyValue>> = bucket_rows.into_iter().flatten().collect();
    if let Some(acc) = merged_null {
        if passes_having(having, acc.count_star) {
            let nulls = vec![KeyValue::Null; group_keys.len()];
            all.push(build_general_output_row(
                &nulls, &acc, aggs, col_types, outputs,
            ));
        }
    }
    Ok(all)
}

/// Fast Path 2A: Two fixed-width integer keys packed into `u128` + `COUNT(*)` only (`Q40, Q41`).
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
    workers: usize,
) -> Result<Vec<Vec<KeyValue>>, String> {
    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);

    let thread_maps: Vec<Vec<HashMap<(u128, u8), u64, RandomState>>> = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(thread_count);
        for _ in 0..thread_count {
            let parts = &desc.parts;
            let err_ref = &first_err;
            let next_ref = &next_chunk;
            handles.push(s.spawn(move || {
                let mut buckets: Vec<HashMap<(u128, u8), u64, RandomState>> = (0..NUM_BUCKETS)
                    .map(|_| HashMap::with_hasher(RandomState::with_seeds(1, 2, 3, 4)))
                    .collect();
                let mut cur_part: Option<usize> = None;
                let mut cursors: BTreeMap<usize, RawBlockCursor> = BTreeMap::new();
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
                        cursors.clear();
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
                                    &mut cursors,
                                    g,
                                    g_rows,
                                    &ordered_preds,
                                )?
                            };
                            if sel.is_empty() {
                                continue;
                            }
                            let b0 = {
                                if !cursors.contains_key(&c0) {
                                    cursors.insert(c0, RawBlockCursor::open(part, c0)?);
                                }
                                cursors
                                    .get_mut(&c0)
                                    .unwrap()
                                    .read_granule_bytes(part.marks(c0)?, g)?
                                    .to_vec()
                            };
                            let b1 = {
                                if !cursors.contains_key(&c1) {
                                    cursors.insert(c1, RawBlockCursor::open(part, c1)?);
                                }
                                cursors
                                    .get_mut(&c1)
                                    .unwrap()
                                    .read_granule_bytes(part.marks(c1)?, g)?
                                    .to_vec()
                            };
                            let r0 = RawGranule::decode(
                                part.meta().columns[c0].col_type,
                                part.meta().columns[c0].encoding,
                                None,
                                g_rows,
                                &b0,
                            )?;
                            let r1 = RawGranule::decode(
                                part.meta().columns[c1].col_type,
                                part.meta().columns[c1].encoding,
                                None,
                                g_rows,
                                &b1,
                            )?;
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
            }));
        }
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }

    let next_b = AtomicUsize::new(0);
    let merge_workers = workers.min(NUM_BUCKETS);
    let bucket_rows: Vec<Vec<Vec<KeyValue>>> = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(merge_workers);
        for _ in 0..merge_workers {
            let tm_ref = &thread_maps;
            let nb_ref = &next_b;
            handles.push(s.spawn(move || {
                let mut rows_out = Vec::new();
                loop {
                    let b = nb_ref.fetch_add(1, AtomOrd::Relaxed);
                    if b >= NUM_BUCKETS {
                        break;
                    }
                    let mut merged: HashMap<(u128, u8), u64, RandomState> =
                        HashMap::with_hasher(RandomState::with_seeds(1, 2, 3, 4));
                    for t_buckets in tm_ref {
                        for (&k, &cnt) in &t_buckets[b] {
                            *merged.entry(k).or_insert(0) += cnt;
                        }
                    }
                    for ((packed, nulls), cnt) in merged {
                        if !passes_having(having, cnt) {
                            continue;
                        }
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
            }));
        }
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    Ok(bucket_rows.into_iter().flatten().collect())
}

/// Fast Path 2B: Two fixed-width integer keys packed into `u128` + general aggs (`Q30, Q31, Q32`)!
/// On `Q32` (`WatchID, ClientIP` 100M rows), 256-bucket parallel merge eliminates all contention.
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
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    workers: usize,
) -> Result<Vec<Vec<KeyValue>>, String> {
    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);

    let thread_maps: Vec<Vec<HashMap<(u128, u8), GeneralAcc, RandomState>>> =
        std::thread::scope(|s| {
            let mut handles = Vec::with_capacity(thread_count);
            for _ in 0..thread_count {
                let parts = &desc.parts;
                let err_ref = &first_err;
                let next_ref = &next_chunk;
                handles.push(s.spawn(move || {
                    let mut buckets: Vec<HashMap<(u128, u8), GeneralAcc, RandomState>> = (0
                        ..NUM_BUCKETS)
                        .map(|_| HashMap::with_hasher(RandomState::with_seeds(1, 2, 3, 4)))
                        .collect();
                    let mut cur_part: Option<usize> = None;
                    let mut cursors: BTreeMap<usize, RawBlockCursor> = BTreeMap::new();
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
                            cursors.clear();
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
                                        &mut cursors,
                                        g,
                                        g_rows,
                                        &ordered_preds,
                                    )?
                                };
                                if sel.is_empty() {
                                    continue;
                                }
                                let mut raw_bufs: Vec<Option<Vec<u8>>> =
                                    vec![None; num_schema_cols];
                                for &nc in needed_cols {
                                    if !cursors.contains_key(&nc) {
                                        cursors.insert(nc, RawBlockCursor::open(part, nc)?);
                                    }
                                    let sl = cursors
                                        .get_mut(&nc)
                                        .unwrap()
                                        .read_granule_bytes(part.marks(nc)?, g)?;
                                    raw_bufs[nc] = Some(sl.to_vec());
                                }
                                let mut decoded: Vec<Option<RawGranule<'_>>> =
                                    (0..num_schema_cols).map(|_| None).collect();
                                for &nc in needed_cols {
                                    let cm = &part.meta().columns[nc];
                                    let dict = part.dict(nc)?.cloned();
                                    let sl = raw_bufs[nc].as_deref().unwrap();
                                    decoded[nc] = Some(RawGranule::decode(
                                        cm.col_type,
                                        cm.encoding,
                                        dict,
                                        g_rows,
                                        sl,
                                    )?);
                                }
                                let r0 = decoded[c0].as_ref().unwrap();
                                let r1 = decoded[c1].as_ref().unwrap();
                                let mut step = |r: usize| {
                                    let v0 = r0.get_i64(r);
                                    let v1 = r1.get_i64(r);
                                    let nulls =
                                        u8::from(v0.is_none()) | (u8::from(v1.is_none()) << 1);
                                    let packed = ((v0.unwrap_or(0) as u64 as u128) << 64)
                                        | (v1.unwrap_or(0) as u64 as u128);
                                    let acc = buckets[hash_u128_bucket(packed)]
                                        .entry((packed, nulls))
                                        .or_insert_with(|| GeneralAcc::new_typed(aggs, col_types));
                                    update_general_acc(acc, aggs, col_types, &decoded, r);
                                };
                                match &sel {
                                    Selection::All => (0..g_rows).for_each(&mut step),
                                    Selection::Rows(rs) => {
                                        rs.iter().for_each(|&r| step(r as usize))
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
                }));
            }
            handles.into_iter().map(|h| h.join().unwrap()).collect()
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

    let bucket_rows: Vec<Vec<Vec<KeyValue>>> = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(merge_workers);
        for _ in 0..merge_workers {
            let slots_ref = &bucket_slots;
            let nb_ref = &next_b;
            handles.push(s.spawn(move || {
                let mut rows_out = Vec::new();
                loop {
                    let b = nb_ref.fetch_add(1, AtomOrd::Relaxed);
                    if b >= NUM_BUCKETS {
                        break;
                    }
                    let maps = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                    let mut iter = maps.into_iter();
                    let Some(mut merged) = iter.next() else {
                        continue;
                    };
                    for hm in iter {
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
                    for ((packed, nulls), acc) in merged {
                        if !passes_having(having, acc.count_star) {
                            continue;
                        }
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
                            &kvs, &acc, aggs, col_types, outputs,
                        ));
                    }
                }
                rows_out
            }));
        }
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    Ok(bucket_rows.into_iter().flatten().collect())
}

/// Arena-backed 256-bucket `COUNT(*)`-only hash aggregation for string & composite keys
/// (`Q12, Q14, Q16, Q17, Q18, Q33, Q34, Q36, Q37, Q38, Q39`).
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
    workers: usize,
    hasher_state: &RandomState,
) -> Result<Vec<Vec<KeyValue>>, String> {
    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);

    let thread_buckets: Vec<Vec<ArenaBucket<u64>>> = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(thread_count);
        for _ in 0..thread_count {
            let parts = &desc.parts;
            let err_ref = &first_err;
            let next_ref = &next_chunk;
            let hs = hasher_state.clone();
            handles.push(s.spawn(move || {
                let mut buckets: Vec<ArenaBucket<u64>> =
                    (0..NUM_BUCKETS).map(|_| ArenaBucket::new()).collect();
                let mut cur_part: Option<usize> = None;
                let mut cursors: BTreeMap<usize, RawBlockCursor> = BTreeMap::new();
                let mut ordered_preds: Vec<&NativePred> = Vec::new();
                let mut key_buf = Vec::with_capacity(256);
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
                        cursors.clear();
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
                                    &mut cursors,
                                    g,
                                    g_rows,
                                    &ordered_preds,
                                )?
                            };
                            if sel.is_empty() {
                                continue;
                            }
                            let mut raw_bufs: Vec<Option<Vec<u8>>> = vec![None; num_schema_cols];
                            for &nc in needed_cols {
                                if !cursors.contains_key(&nc) {
                                    cursors.insert(nc, RawBlockCursor::open(part, nc)?);
                                }
                                let sl = cursors
                                    .get_mut(&nc)
                                    .unwrap()
                                    .read_granule_bytes(part.marks(nc)?, g)?;
                                raw_bufs[nc] = Some(sl.to_vec());
                            }
                            let mut decoded: Vec<Option<RawGranule<'_>>> =
                                (0..num_schema_cols).map(|_| None).collect();
                            for &nc in needed_cols {
                                let cm = &part.meta().columns[nc];
                                let dict = part.dict(nc)?.cloned();
                                let sl = raw_bufs[nc].as_deref().unwrap();
                                decoded[nc] = Some(RawGranule::decode(
                                    cm.col_type,
                                    cm.encoding,
                                    dict,
                                    g_rows,
                                    sl,
                                )?);
                            }
                            let mut step = |r: usize| {
                                encode_key_row(
                                    group_keys,
                                    col_types,
                                    &decoded,
                                    regexes,
                                    r,
                                    &mut key_buf,
                                    &mut rx_scratch,
                                );
                                let h = hs.hash_one(key_buf.as_slice());
                                let b = (h >> 56) as usize;
                                *buckets[b].get_or_insert_with(h, &key_buf, || 0u64) += 1;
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
            }));
        }
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }

    let mut per_bucket: Vec<Vec<ArenaBucket<u64>>> = (0..NUM_BUCKETS)
        .map(|_| Vec::with_capacity(thread_buckets.len()))
        .collect();
    for tb in thread_buckets {
        for (b, ab) in tb.into_iter().enumerate() {
            if !ab.table.is_empty() {
                per_bucket[b].push(ab);
            }
        }
    }
    let bucket_slots: Vec<Mutex<Option<Vec<ArenaBucket<u64>>>>> = per_bucket
        .into_iter()
        .map(|v| Mutex::new(Some(v)))
        .collect();
    let next_b = AtomicUsize::new(0);
    let merge_workers = workers.min(NUM_BUCKETS);

    let bucket_rows: Vec<Vec<Vec<KeyValue>>> = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(merge_workers);
        for _ in 0..merge_workers {
            let slots_ref = &bucket_slots;
            let nb_ref = &next_b;
            handles.push(s.spawn(move || {
                let mut rows_out = Vec::new();
                loop {
                    let b = nb_ref.fetch_add(1, AtomOrd::Relaxed);
                    if b >= NUM_BUCKETS {
                        break;
                    }
                    let abs = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                    let mut iter = abs.into_iter();
                    let Some(mut merged) = iter.next() else {
                        continue;
                    };
                    for ab in iter {
                        for (h, off, len, cnt) in ab.table {
                            let key = &ab.arena[off as usize..(off + len) as usize];
                            *merged.get_or_insert_with(h, key, || 0u64) += cnt;
                        }
                    }
                    for (_, off, len, cnt) in merged.table {
                        if !passes_having(having, cnt) {
                            continue;
                        }
                        let key = &merged.arena[off as usize..(off + len) as usize];
                        let kvs = decode_key_bytes(key, group_keys, col_types);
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
            }));
        }
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    Ok(bucket_rows.into_iter().flatten().collect())
}

/// Arena-backed 256-bucket general hash aggregation for string & composite keys
/// (`Q10, Q11, Q13, Q21, Q22, Q28`).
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
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    workers: usize,
    hasher_state: &RandomState,
) -> Result<Vec<Vec<KeyValue>>, String> {
    let next_chunk = AtomicUsize::new(0);
    let thread_count = workers.min(chunks.len().max(1));
    let first_err: Mutex<Option<String>> = Mutex::new(None);

    let thread_buckets: Vec<Vec<ArenaBucket<GeneralAcc>>> = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(thread_count);
        for _ in 0..thread_count {
            let parts = &desc.parts;
            let err_ref = &first_err;
            let next_ref = &next_chunk;
            let hs = hasher_state.clone();
            handles.push(s.spawn(move || {
                let mut buckets: Vec<ArenaBucket<GeneralAcc>> =
                    (0..NUM_BUCKETS).map(|_| ArenaBucket::new()).collect();
                let mut cur_part: Option<usize> = None;
                let mut cursors: BTreeMap<usize, RawBlockCursor> = BTreeMap::new();
                let mut ordered_preds: Vec<&NativePred> = Vec::new();
                let mut key_buf = Vec::with_capacity(256);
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
                        cursors.clear();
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
                                    &mut cursors,
                                    g,
                                    g_rows,
                                    &ordered_preds,
                                )?
                            };
                            if sel.is_empty() {
                                continue;
                            }
                            let mut raw_bufs: Vec<Option<Vec<u8>>> = vec![None; num_schema_cols];
                            for &nc in needed_cols {
                                if !cursors.contains_key(&nc) {
                                    cursors.insert(nc, RawBlockCursor::open(part, nc)?);
                                }
                                let sl = cursors
                                    .get_mut(&nc)
                                    .unwrap()
                                    .read_granule_bytes(part.marks(nc)?, g)?;
                                raw_bufs[nc] = Some(sl.to_vec());
                            }
                            let mut decoded: Vec<Option<RawGranule<'_>>> =
                                (0..num_schema_cols).map(|_| None).collect();
                            for &nc in needed_cols {
                                let cm = &part.meta().columns[nc];
                                let dict = part.dict(nc)?.cloned();
                                let sl = raw_bufs[nc].as_deref().unwrap();
                                decoded[nc] = Some(RawGranule::decode(
                                    cm.col_type,
                                    cm.encoding,
                                    dict,
                                    g_rows,
                                    sl,
                                )?);
                            }
                            let mut step = |r: usize| {
                                encode_key_row(
                                    group_keys,
                                    col_types,
                                    &decoded,
                                    regexes,
                                    r,
                                    &mut key_buf,
                                    &mut rx_scratch,
                                );
                                let h = hs.hash_one(key_buf.as_slice());
                                let b = (h >> 56) as usize;
                                let acc = buckets[b].get_or_insert_with(h, &key_buf, || {
                                    GeneralAcc::new_typed(aggs, col_types)
                                });
                                update_general_acc(acc, aggs, col_types, &decoded, r);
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
            }));
        }
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }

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

    let bucket_rows: Vec<Vec<Vec<KeyValue>>> = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(merge_workers);
        for _ in 0..merge_workers {
            let slots_ref = &bucket_slots;
            let nb_ref = &next_b;
            handles.push(s.spawn(move || {
                let mut rows_out = Vec::new();
                loop {
                    let b = nb_ref.fetch_add(1, AtomOrd::Relaxed);
                    if b >= NUM_BUCKETS {
                        break;
                    }
                    let abs = slots_ref[b].lock().unwrap().take().unwrap_or_default();
                    let mut iter = abs.into_iter();
                    let Some(mut merged) = iter.next() else {
                        continue;
                    };
                    for ab in iter {
                        for (h, off, len, acc) in ab.table {
                            let key = &ab.arena[off as usize..(off + len) as usize];
                            let dst = merged.get_or_insert_with(h, key, || {
                                GeneralAcc::new_typed(aggs, col_types)
                            });
                            dst.merge_from(acc);
                        }
                    }
                    for (_, off, len, acc) in merged.table {
                        if !passes_having(having, acc.count_star) {
                            continue;
                        }
                        let key = &merged.arena[off as usize..(off + len) as usize];
                        let kvs = decode_key_bytes(key, group_keys, col_types);
                        rows_out.push(build_general_output_row(
                            &kvs, &acc, aggs, col_types, outputs,
                        ));
                    }
                }
                rows_out
            }));
        }
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    Ok(bucket_rows.into_iter().flatten().collect())
}

fn build_general_output_row(
    key_vals: &[KeyValue],
    acc: &GeneralAcc,
    aggs: &[AggItem],
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
) -> Vec<KeyValue> {
    outputs
        .iter()
        .map(|o| match o.item_ref {
            GroupOutputRef::Key(ki) => key_vals[ki].clone(),
            GroupOutputRef::Agg(ai) => agg_slot_to_key_value(&acc.slots[ai], &aggs[ai], col_types),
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
            GroupKeyExpr::Col(c) | GroupKeyExpr::ColAddConst { col: c, .. } => col_types[*c],
            GroupKeyExpr::ConstI64(_) => ColType::I64,
            GroupKeyExpr::ExtractMinute(_) => ColType::I32,
            GroupKeyExpr::DateTruncMinute(_) => ColType::TsMicro,
            GroupKeyExpr::RegexpReplace { .. } | GroupKeyExpr::CaseWhenZero { .. } => ColType::Utf8,
        },
        GroupOutputRef::Agg(ai) => match aggs[ai].kind {
            AggKind::CountStar | AggKind::CountCol(_) | AggKind::CountDistinct(_) => ColType::I64,
            AggKind::SumCol { col, .. } => {
                if col_types[col] == ColType::F64 {
                    ColType::F64
                } else {
                    ColType::I64
                }
            }
            AggKind::AvgCol { .. } | AggKind::AvgOctetLength(_) => ColType::F64,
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
