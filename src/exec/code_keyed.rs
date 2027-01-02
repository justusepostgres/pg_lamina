//! `COUNT(*)` top-K over integer and dictionary-string group keys of a single part.
//!
//! When every scanned granule belongs to one part, each string key (a dictionary column,
//! or `CASE WHEN cond_cols = 0 THEN dict_col ELSE 'lit' END`) and each integer-dictionary
//! key is identified by its code in that part's dictionary. Each key becomes a fixed-width
//! bit lane of one `u128`, filled column by column from the granule slices, so grouping
//! hashes integers only and reads no dictionary entries (integer dictionaries are not
//! expanded either). Groups are cut to the requested `OFFSET .. OFFSET + LIMIT` window
//! before any value is resolved: ordered by `COUNT(*)` alone the result is final; with
//! further order keys only the groups whose count can reach the window are resolved and
//! ordered.

use std::sync::Arc;

use hashbrown::HashMap;

use crate::{
    exec::{
        codes::{code_of_view, load_granules, ReadAs},
        filter::Selection,
        flat_map::FlatSet,
        group_by::{cmp_output_rows, i64_to_typed_kv, passes_having},
        group_by_fast::FastIntBuildHasher,
        plan::{
            AggItem, AggKind, GroupKeyExpr, GroupOrderSpec, GroupOutputItem, GroupOutputRef,
            HavingPred, NativePred,
        },
        scan::{scan_chunks, selection},
    },
    format::{
        dict::DictBlockCursor, index::KeyValue, int_dict::IntDictionary, raw::RawGranule,
        reader::StringDictionary, ColType,
    },
    provider::TableDesc,
};

/// String lane values: `NULL`, the `ELSE` literal (when the dictionary lacks it), then
/// `code + STR_BASE`.
const STR_NULL: u128 = 0;
const STR_ELSE: u128 = 1;
const STR_BASE: u128 = 2;

enum LaneKind {
    Const(i64),
    /// Integer column: low `bits - nullable` bits hold the value, the top bit (when
    /// nullable) marks a non-NULL value.
    Int {
        col: usize,
        ty: ColType,
    },
    Str {
        col: usize,
        dict: Arc<StringDictionary>,
    },
    /// Integer-dictionary column read as codes: `0` = NULL, `code + 1` otherwise.
    IntDict {
        col: usize,
        dict: Arc<IntDictionary>,
        ty: ColType,
        /// Code width in bytes.
        width: usize,
    },
    /// `CASE WHEN every cond col = 0 THEN col ELSE else_lit END`; `else_val` is the lane
    /// value of `else_lit` (its dictionary code when present).
    Case {
        cond_cols: Vec<usize>,
        col: usize,
        dict: Arc<StringDictionary>,
        else_lit: String,
        else_val: u128,
    },
}

struct Lane {
    kind: LaneKind,
    shift: u32,
    bits: u32,
    nullable: bool,
}

/// Bits holding `n` distinct values.
fn bits_for(n: u128) -> u32 {
    128 - n.saturating_sub(1).leading_zeros()
}

/// Mask of the low `bits` bits (`bits <= 128`).
fn low_mask(bits: u32) -> u128 {
    u128::MAX.checked_shr(128 - bits).unwrap_or(0)
}

fn int_bits(ty: ColType) -> Option<u32> {
    match ty {
        ColType::Bool => Some(1),
        ColType::I16 => Some(16),
        ColType::I32 | ColType::Date32 => Some(32),
        ColType::I64 | ColType::TsMicro => Some(64),
        _ => None,
    }
}

/// The part's dictionary of `col`, if it encodes `col` as one.
fn part_dict(
    desc: &TableDesc,
    part: usize,
    col: usize,
) -> Result<Option<Arc<StringDictionary>>, String> {
    Ok(desc.parts[part].dict(col)?.cloned())
}

/// Lane layout of `group_keys` in `part`, or `None` when a key is not supported or the
/// lanes need more than 128 bits.
fn build_lanes(
    desc: &TableDesc,
    part: usize,
    group_keys: &[GroupKeyExpr],
    col_types: &[ColType],
) -> Result<Option<Vec<Lane>>, String> {
    let reader = &desc.parts[part];
    let cols = &reader.meta().columns;
    // Columns a `CASE` condition compares by value.
    let cond_cols: Vec<usize> = group_keys
        .iter()
        .flat_map(|gk| match gk {
            GroupKeyExpr::CaseWhenZero { cond_cols, .. } => cond_cols.clone(),
            _ => Vec::new(),
        })
        .collect();
    let mut lanes = Vec::with_capacity(group_keys.len());
    let mut shift = 0u32;
    for gk in group_keys {
        let (kind, bits, nullable) = match gk {
            GroupKeyExpr::ConstI64(v) => (LaneKind::Const(*v), 0, false),
            GroupKeyExpr::Col(c) if col_types[*c] == ColType::Utf8 => {
                let Some(dict) = part_dict(desc, part, *c)? else {
                    return Ok(None);
                };
                let bits = bits_for(dict.len() as u128 + STR_BASE);
                (LaneKind::Str { col: *c, dict }, bits, false)
            }
            GroupKeyExpr::Col(c)
                if cols[*c].encoding.int_dict_width().is_some()
                    && int_bits(col_types[*c]).is_some()
                    && !cond_cols.contains(c) =>
            {
                let (Some(width), Some(dict)) =
                    (cols[*c].encoding.int_dict_width(), reader.int_dict(*c)?)
                else {
                    return Ok(None);
                };
                let bits = bits_for(dict.len() as u128 + 1);
                let kind = LaneKind::IntDict {
                    col: *c,
                    dict: dict.clone(),
                    ty: col_types[*c],
                    width,
                };
                (kind, bits, false)
            }
            GroupKeyExpr::Col(c) => {
                let Some(b) = int_bits(col_types[*c]) else {
                    return Ok(None);
                };
                let nullable = cols[*c].has_nulls;
                let kind = LaneKind::Int {
                    col: *c,
                    ty: col_types[*c],
                };
                (kind, b + u32::from(nullable), nullable)
            }
            GroupKeyExpr::CaseWhenZero {
                cond_cols,
                then_col,
                else_lit,
            } => {
                if col_types[*then_col] != ColType::Utf8
                    || cond_cols.iter().any(|&c| int_bits(col_types[c]).is_none())
                {
                    return Ok(None);
                }
                let Some(dict) = part_dict(desc, part, *then_col)? else {
                    return Ok(None);
                };
                // `ELSE ''` must be the same group as an empty `then` string, so the
                // literal takes the dictionary's code when it has one.
                let code = if else_lit.is_empty() {
                    dict.empty_code()
                } else if dict.is_sorted() {
                    DictBlockCursor::new(&dict).find(else_lit.as_bytes())?
                } else {
                    return Ok(None);
                };
                let else_val = code.map_or(STR_ELSE, |c| c as u128 + STR_BASE);
                let bits = bits_for(dict.len() as u128 + STR_BASE);
                let kind = LaneKind::Case {
                    cond_cols: cond_cols.clone(),
                    col: *then_col,
                    dict,
                    else_lit: else_lit.clone(),
                    else_val,
                };
                (kind, bits, false)
            }
            _ => return Ok(None),
        };
        lanes.push(Lane {
            kind,
            shift,
            bits,
            nullable,
        });
        shift += bits;
        if shift > 128 {
            return Ok(None);
        }
    }
    Ok(Some(lanes))
}

#[inline]
fn str_lane(raw: &RawGranule<'_>, r: usize) -> u128 {
    if raw.is_valid(r) {
        raw.dict_code(r).map_or(STR_NULL, |c| c as u128 + STR_BASE)
    } else {
        STR_NULL
    }
}

/// Lane value of row `r`.
#[inline]
fn lane_value(lane: &Lane, decoded: &[Option<RawGranule<'_>>], r: usize) -> u128 {
    let raw = |c: usize| decoded[c].as_ref().unwrap();
    match &lane.kind {
        LaneKind::Const(_) => 0,
        LaneKind::Int { col, .. } => match raw(*col).get_i64(r) {
            None => 0,
            Some(v) => {
                let value_bits = lane.bits - u32::from(lane.nullable);
                let v = v as u64 as u128 & low_mask(value_bits);
                if lane.nullable {
                    v | (1 << value_bits)
                } else {
                    v
                }
            }
        },
        LaneKind::Str { col, .. } => str_lane(raw(*col), r),
        LaneKind::IntDict { col, width, .. } => raw(*col)
            .get_i64(r)
            .map_or(0, |v| u128::from(code_of_view(v, *width)) + 1),
        LaneKind::Case {
            cond_cols,
            col,
            else_val,
            ..
        } => {
            if cond_cols
                .iter()
                .all(|&c| raw(c).get_i64(r).is_some_and(|v| v == 0))
            {
                str_lane(raw(*col), r)
            } else {
                *else_val
            }
        }
    }
}

/// OR lane `lane` of rows `rs` into `keys` (one per row), straight from NULL-free slices;
/// other granules go through [`lane_value`] per row.
fn fill_lane(lane: &Lane, decoded: &[Option<RawGranule<'_>>], rs: &[u16], keys: &mut [u128]) {
    #[inline(always)]
    fn each<const W: usize>(
        bytes: &[u8],
        rs: &[u16],
        keys: &mut [u128],
        shift: u32,
        f: impl Fn([u8; W]) -> u128,
    ) {
        let vals = bytes.as_chunks::<W>().0;
        for (k, &r) in keys.iter_mut().zip(rs) {
            *k |= f(vals[r as usize]) << shift;
        }
    }
    let raw = |c: usize| decoded[c].as_ref().unwrap();
    let sh = lane.shift;
    match &lane.kind {
        LaneKind::Const(_) => return,
        LaneKind::Int { col, .. } if !lane.nullable => {
            let m = low_mask(lane.bits);
            match *raw(*col) {
                RawGranule::I16 {
                    valid: None, bytes, ..
                } => {
                    return each::<2>(bytes, rs, keys, sh, |b| {
                        u128::from(i16::from_le_bytes(b) as i64 as u64) & m
                    })
                }
                RawGranule::I32 {
                    valid: None, bytes, ..
                }
                | RawGranule::Date32 {
                    valid: None, bytes, ..
                } => {
                    return each::<4>(bytes, rs, keys, sh, |b| {
                        u128::from(i32::from_le_bytes(b) as i64 as u64) & m
                    })
                }
                RawGranule::I64 {
                    valid: None, bytes, ..
                }
                | RawGranule::TsMicro {
                    valid: None, bytes, ..
                } => {
                    return each::<8>(bytes, rs, keys, sh, |b| {
                        u128::from(u64::from_le_bytes(b)) & m
                    })
                }
                _ => {}
            }
        }
        LaneKind::Str { col, .. } => match *raw(*col) {
            RawGranule::Utf8Dict {
                valid: None,
                codes_bytes,
                ..
            } => {
                return each::<2>(codes_bytes, rs, keys, sh, |b| {
                    u128::from(u16::from_le_bytes(b)) + STR_BASE
                })
            }
            RawGranule::Utf8Dict32 {
                valid: None,
                codes_bytes,
                ..
            } => {
                return each::<4>(codes_bytes, rs, keys, sh, |b| {
                    u128::from(u32::from_le_bytes(b)) + STR_BASE
                })
            }
            _ => {}
        },
        LaneKind::IntDict { col, .. } => match *raw(*col) {
            // Code views: `u16` / `u32` codes in `I16` / `I32` granules.
            RawGranule::I16 {
                valid: None, bytes, ..
            } => {
                return each::<2>(bytes, rs, keys, sh, |b| {
                    u128::from(u16::from_le_bytes(b)) + 1
                })
            }
            RawGranule::I32 {
                valid: None, bytes, ..
            } => {
                return each::<4>(bytes, rs, keys, sh, |b| {
                    u128::from(u32::from_le_bytes(b)) + 1
                })
            }
            _ => {}
        },
        _ => {}
    }
    for (k, &r) in keys.iter_mut().zip(rs) {
        *k |= lane_value(lane, decoded, r as usize) << sh;
    }
}

/// Output value of a lane.
fn lane_key_value(lane: &Lane, key: u128) -> Result<KeyValue, String> {
    let v = if lane.bits == 0 {
        0
    } else {
        (key >> lane.shift) & low_mask(lane.bits)
    };
    let string = |dict: &StringDictionary, v: u128| -> Result<KeyValue, String> {
        let bytes = dict.try_get_bytes((v - STR_BASE) as u32)?;
        Ok(KeyValue::Utf8(
            String::from_utf8(bytes.to_vec()).map_err(|_| "invalid UTF-8 in dictionary")?,
        ))
    };
    Ok(match &lane.kind {
        LaneKind::Const(c) => KeyValue::I64(*c),
        LaneKind::Int { ty, .. } => {
            let value_bits = lane.bits - u32::from(lane.nullable);
            if lane.nullable && v >> value_bits == 0 {
                KeyValue::Null
            } else {
                let v = (v & low_mask(value_bits)) as u64;
                let x = match ty {
                    ColType::I16 => v as u16 as i16 as i64,
                    ColType::I32 | ColType::Date32 => v as u32 as i32 as i64,
                    _ => v as i64,
                };
                i64_to_typed_kv(Some(x), *ty, 0)
            }
        }
        LaneKind::Str { dict, .. } => match v {
            STR_NULL => KeyValue::Null,
            v => string(dict, v)?,
        },
        LaneKind::IntDict { dict, ty, .. } => match v {
            0 => KeyValue::Null,
            v => i64_to_typed_kv(Some(dict.value_unpinned((v - 1) as u32)?), *ty, 0),
        },
        LaneKind::Case { dict, else_lit, .. } => match v {
            STR_NULL => KeyValue::Null,
            STR_ELSE => KeyValue::Utf8(else_lit.clone()),
            v => string(dict, v)?,
        },
    })
}

/// `GROUP BY` integer / integer-dictionary / dictionary-string / `CASE WHEN .. = 0 THEN
/// dict_col ELSE lit END` keys with `COUNT(*)` plus optional `MIN` / `MAX` (fixed-width
/// values) and `COUNT(DISTINCT)` (dictionary codes), ordered by `COUNT(*) DESC` (then any
/// further keys) with a `LIMIT`, when every chunk is in one part. `None` when not
/// applicable; otherwise the final answer (ordered, `OFFSET` / `LIMIT` applied).
#[allow(clippy::too_many_arguments)]
pub(super) fn run_single_part_code_keyed(
    desc: &TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    group_keys: &[GroupKeyExpr],
    aggs: &[AggItem],
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    order_by: &[GroupOrderSpec],
    limit: usize,
    offset: usize,
    workers: usize,
) -> Result<Option<Vec<Vec<KeyValue>>>, String> {
    let Some(&(part, _)) = chunks.first() else {
        return Ok(None);
    };
    let count_first = order_by.first().is_some_and(|o| {
        o.descending
            && matches!(outputs[o.output_idx].item_ref, GroupOutputRef::Agg(ai)
                if matches!(aggs[ai].kind, AggKind::CountStar))
    });
    let string_keys = group_keys
        .iter()
        .filter(|gk| matches!(gk, GroupKeyExpr::Col(c) if col_types[*c] == ColType::Utf8))
        .count();
    let int_dict_keys = group_keys
        .iter()
        .filter(|gk| {
            matches!(gk, GroupKeyExpr::Col(c) if col_types[*c] != ColType::Utf8
                && desc.parts[part].meta().columns[*c].encoding.int_dict_width().is_some())
        })
        .count();
    let has_case = group_keys
        .iter()
        .any(|gk| matches!(gk, GroupKeyExpr::CaseWhenZero { .. }));
    let count_only = aggs.iter().all(|a| matches!(a.kind, AggKind::CountStar));
    if !count_first
        || chunks.iter().any(|(p, _)| *p != part)
        || !(has_case || string_keys >= 1 || int_dict_keys >= 1)
    {
        return Ok(None);
    }
    let extras = if count_only {
        Vec::new()
    } else {
        match extra_aggs(desc, part, aggs, col_types)? {
            Some(e) => e,
            None => return Ok(None),
        }
    };
    if limit == 0 {
        return Ok(Some(Vec::new()));
    }
    let Some(lanes) = build_lanes(desc, part, group_keys, col_types)? else {
        return Ok(None);
    };
    let mut reads: Vec<(usize, ReadAs)> = Vec::new();
    let mut add_read = |c: usize, how: ReadAs| -> bool {
        match reads.iter().find(|&&(rc, _)| rc == c) {
            Some(&(_, h)) => h == how,
            None => {
                reads.push((c, how));
                true
            }
        }
    };
    for l in &lanes {
        let cols: Vec<(usize, ReadAs)> = match &l.kind {
            LaneKind::Const(_) => vec![],
            LaneKind::Int { col, .. } | LaneKind::Str { col, .. } => vec![(*col, ReadAs::Values)],
            LaneKind::IntDict { col, .. } => vec![(*col, ReadAs::Codes)],
            LaneKind::Case { cond_cols, col, .. } => cond_cols
                .iter()
                .chain([col])
                .map(|&c| (c, ReadAs::Values))
                .collect(),
        };
        for (c, how) in cols {
            if !add_read(c, how) {
                return Ok(None);
            }
        }
    }
    for e in &extras {
        let (c, how) = e.read();
        // A column read two ways (values for a key, codes for an aggregate) is left to the
        // general path.
        if !add_read(c, how) {
            return Ok(None);
        }
    }
    let num_schema_cols = desc.schema.fields().len();
    let active: Vec<&Lane> = lanes.iter().filter(|l| l.bits > 0).collect();
    let total_bits: u32 = active.iter().map(|l| l.bits).sum();
    let ctx = ScanCtx {
        desc,
        filter,
        chunks,
        workers,
        reads: &reads,
        active: &active,
        num_schema_cols,
        extras: &extras,
    };

    let resolve_keys = |key: u128| -> Result<Vec<KeyValue>, String> {
        lanes.iter().map(|l| lane_key_value(l, key)).collect()
    };
    if count_only {
        // Compact keys: one 64-bit hash step per row instead of two.
        let mut groups: Vec<(u64, u128)> = if total_bits <= 64 {
            count_groups::<u64>(&ctx)?
        } else {
            count_groups::<u128>(&ctx)?
        };
        groups.retain(|&(n, _)| passes_having(having, n));
        let picked = window(&mut groups, offset, limit, order_by.len() > 1);
        #[cfg(test)]
        tests::RESOLVED.with(|c| c.set(picked.groups.len()));
        let mut rows = Vec::with_capacity(picked.groups.len());
        for &(n, key) in picked.groups {
            let kvs = resolve_keys(key)?;
            rows.push(
                outputs
                    .iter()
                    .map(|o| match o.item_ref {
                        GroupOutputRef::Key(ki) => kvs[ki].clone(),
                        GroupOutputRef::Agg(_) => KeyValue::I64(n as i64),
                    })
                    .collect(),
            );
        }
        return Ok(Some(finish_rows(rows, order_by, picked.skip, limit)));
    }

    let st = if total_bits <= 64 {
        agg_groups::<u64>(&ctx, max_distinct_entries())?
    } else {
        agg_groups::<u128>(&ctx, max_distinct_entries())?
    };
    // Too many distinct `(group, code)` pairs: the general path handles it.
    let Some(st) = st else {
        return Ok(None);
    };
    // `(count, gid)` ranked like `(count, key)`; keys resolve only for the window.
    let mut groups: Vec<(u64, u128)> = st
        .keys
        .iter()
        .enumerate()
        .filter(|&(g, _)| passes_having(having, st.counts[g]))
        .map(|(g, _)| (st.counts[g], g as u128))
        .collect();
    let picked = window(&mut groups, offset, limit, order_by.len() > 1);
    #[cfg(test)]
    tests::RESOLVED.with(|c| c.set(picked.groups.len()));
    let picked_gids: Vec<u32> = picked.groups.iter().map(|g| g.1 as u32).collect();
    let distinct = st.distinct_counts(&picked_gids, extras.len());
    let mut rows = Vec::with_capacity(picked_gids.len());
    for (i, &gid) in picked_gids.iter().enumerate() {
        let kvs = resolve_keys(st.keys[gid as usize])?;
        let mut row = Vec::with_capacity(outputs.len());
        for o in outputs {
            row.push(match o.item_ref {
                GroupOutputRef::Key(ki) => kvs[ki].clone(),
                GroupOutputRef::Agg(ai) => match agg_slot(aggs, &extras, ai) {
                    None => KeyValue::I64(st.counts[gid as usize] as i64),
                    Some(j) => match extras[j].kind {
                        ExtraKind::Distinct => KeyValue::I64(distinct[j][i] as i64),
                        _ => extras[j].output(st.vals[gid as usize * extras.len() + j])?,
                    },
                },
            });
        }
        rows.push(row);
    }
    Ok(Some(finish_rows(rows, order_by, picked.skip, limit)))
}

/// Order the resolved window rows by the further order keys (if any) and cut the window.
fn finish_rows(
    mut rows: Vec<Vec<KeyValue>>,
    order_by: &[GroupOrderSpec],
    skip: usize,
    limit: usize,
) -> Vec<Vec<KeyValue>> {
    if order_by.len() > 1 {
        let output_is_bpchar = vec![false; rows.first().map_or(0, Vec::len)];
        rows.sort_by(|a, b| cmp_output_rows(a, b, order_by, &output_is_bpchar));
        rows = rows.into_iter().skip(skip).take(limit).collect();
    }
    rows
}

/// A grouping key packed from the lanes: `u64` when they fit in 64 bits, else `u128`.
trait GroupKey: Copy + Eq + std::hash::Hash + Send + Sync + 'static {
    fn from_u128(k: u128) -> Self;
    fn to_u128(self) -> u128;
    /// 64 bits of the key for shard selection.
    fn fold(self) -> u64;
}

impl GroupKey for u64 {
    #[inline]
    fn from_u128(k: u128) -> Self {
        k as u64
    }
    #[inline]
    fn to_u128(self) -> u128 {
        self as u128
    }
    #[inline]
    fn fold(self) -> u64 {
        self
    }
}

impl GroupKey for u128 {
    #[inline]
    fn from_u128(k: u128) -> Self {
        k
    }
    #[inline]
    fn to_u128(self) -> u128 {
        self
    }
    #[inline]
    fn fold(self) -> u64 {
        self as u64 ^ (self >> 64) as u64
    }
}

/// Everything a scan of the code-keyed path needs.
struct ScanCtx<'a> {
    desc: &'a TableDesc,
    filter: Option<&'a NativePred>,
    chunks: &'a [(usize, Vec<usize>)],
    workers: usize,
    reads: &'a [(usize, ReadAs)],
    active: &'a [&'a Lane],
    num_schema_cols: usize,
    extras: &'a [ExtraAgg],
}

/// Scan every chunk, calling `f(state, decoded, rows, keys)` with the selected rows of
/// each granule and their packed keys.
fn scan_keys<S: Send>(
    ctx: &ScanCtx<'_>,
    init: impl Fn() -> S + Sync,
    f: impl Fn(&mut S, &[Option<RawGranule<'_>>], &[u16], &[u128]) -> Result<(), String> + Sync,
) -> Result<Vec<S>, String> {
    struct Scan<S> {
        inner: S,
        keys: Vec<u128>,
        all: Vec<u16>,
    }
    let states = scan_chunks(
        ctx.desc,
        ctx.filter,
        ctx.chunks,
        ctx.workers,
        || Scan {
            inner: init(),
            keys: Vec::new(),
            all: Vec::new(),
        },
        |st, _, part, g, pool, preds| {
            let rows = part.meta().granule_row_count(g);
            let sel = selection(part, pool, g, rows, preds)?;
            let rs: &[u16] = match &sel {
                Selection::None => return Ok(()),
                Selection::Rows(rs) if rs.is_empty() => return Ok(()),
                Selection::Rows(rs) => rs,
                Selection::All => {
                    if st.all.len() != rows {
                        st.all.clear();
                        st.all.extend((0..rows).map(|r| r as u16));
                    }
                    &st.all
                }
            };
            let decoded = load_granules(
                part,
                &mut pool.cursors,
                ctx.reads,
                g,
                rows,
                ctx.num_schema_cols,
            )?;
            // Keys column by column.
            st.keys.clear();
            st.keys.resize(rs.len(), 0);
            for l in ctx.active {
                fill_lane(l, &decoded, rs, &mut st.keys);
            }
            f(&mut st.inner, &decoded, rs, &st.keys)
        },
    )?;
    Ok(states.into_iter().map(|s| s.inner).collect())
}

/// `COUNT(*)` per group as `(count, key)`.
fn count_groups<K: GroupKey>(ctx: &ScanCtx<'_>) -> Result<Vec<(u64, u128)>, String> {
    type CountMap<K> = HashMap<K, u64, FastIntBuildHasher>;
    let maps = scan_keys(
        ctx,
        || CountMap::<K>::with_hasher(FastIntBuildHasher),
        |map, _, _, keys| {
            // One map update per run of equal keys.
            let mut i = 0;
            while let Some(&k) = keys.get(i) {
                let mut j = i + 1;
                while keys.get(j) == Some(&k) {
                    j += 1;
                }
                *map.entry(K::from_u128(k)).or_insert(0) += (j - i) as u64;
                i = j;
            }
            Ok(())
        },
    )?;
    Ok(merge_count_maps(maps, ctx.workers))
}

/// Total map entries from which [`merge_count_maps`] merges on several threads.
const PAR_MERGE_MIN_ENTRIES: usize = 32_768;
/// Most shards of the parallel merge.
const MERGE_MAX_SHARDS: usize = 16;

#[inline]
fn shard_of<K: GroupKey>(k: K, shards: usize) -> usize {
    (k.fold().wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 56) as usize % shards
}

/// Sum the workers' count maps into `(count, key)` pairs. Large merges run sharded: every
/// map is split by key hash into `P` shards, then each shard's parts merge on their own
/// thread (a key lives in exactly one shard).
fn merge_count_maps<K: GroupKey>(
    maps: Vec<HashMap<K, u64, FastIntBuildHasher>>,
    workers: usize,
) -> Vec<(u64, u128)> {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Mutex,
    };
    let entries: usize = maps.iter().map(|m| m.len()).sum();
    let shards = workers.min(MERGE_MAX_SHARDS);
    if maps.len() <= 1 || entries <= PAR_MERGE_MIN_ENTRIES || shards <= 1 {
        let mut maps = maps.into_iter();
        let mut total = maps.next().unwrap_or_default();
        for m in maps {
            for (key, n) in m {
                *total.entry(key).or_insert(0) += n;
            }
        }
        return total.into_iter().map(|(k, n)| (n, k.to_u128())).collect();
    }
    // Phase 1 (parallel over maps): split each map into shards.
    let slots: Vec<Mutex<Option<HashMap<K, u64, FastIntBuildHasher>>>> =
        maps.into_iter().map(|m| Mutex::new(Some(m))).collect();
    let next = AtomicUsize::new(0);
    let split: Vec<Vec<Vec<(K, u64)>>> =
        crate::exec::pool::run_parallel(shards.min(slots.len()), |_| {
            let mut local = Vec::new();
            loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                let Some(slot) = slots.get(i) else {
                    break;
                };
                let m = slot
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take()
                    .unwrap_or_default();
                let mut parts: Vec<Vec<(K, u64)>> = (0..shards)
                    .map(|_| Vec::with_capacity(m.len() / shards + 1))
                    .collect();
                for (k, n) in m {
                    parts[shard_of(k, shards)].push((k, n));
                }
                local.push(parts);
            }
            local
        })
        .into_iter()
        .flatten()
        .collect();
    // Regroup by shard; each shard's inputs are taken (and freed) as it merges, so peak
    // memory stays near one copy of the entries.
    type ShardInputs<K> = Vec<Vec<(K, u64)>>;
    let mut by_shard: Vec<ShardInputs<K>> = (0..shards)
        .map(|_| Vec::with_capacity(split.len()))
        .collect();
    for parts in split {
        for (s, part) in parts.into_iter().enumerate() {
            by_shard[s].push(part);
        }
    }
    let by_shard: Vec<Mutex<Option<ShardInputs<K>>>> =
        by_shard.into_iter().map(|v| Mutex::new(Some(v))).collect();
    // Phase 2 (parallel over shards): merge each shard across maps.
    let next = AtomicUsize::new(0);
    crate::exec::pool::run_parallel(shards, |_| {
        let mut out = Vec::new();
        loop {
            let s = next.fetch_add(1, Ordering::Relaxed);
            let Some(slot) = by_shard.get(s) else {
                break;
            };
            let parts = slot
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take()
                .unwrap_or_default();
            let n: usize = parts.iter().map(Vec::len).sum();
            let mut total: HashMap<K, u64, FastIntBuildHasher> =
                HashMap::with_capacity_and_hasher(n, FastIntBuildHasher);
            for part in parts {
                for (k, c) in part {
                    *total.entry(k).or_insert(0) += c;
                }
            }
            out.extend(total.into_iter().map(|(k, c)| (c, k.to_u128())));
        }
        out
    })
    .into_iter()
    .flatten()
    .collect()
}

/// A non-`COUNT(*)` aggregate the code-keyed path computes from codes or fixed-width
/// values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExtraKind {
    Min,
    Max,
    /// `COUNT(DISTINCT col)` over dictionary codes.
    Distinct,
}

/// How an aggregate column is read.
enum ExtraSrc {
    /// String dictionary codes (sorted dictionary for `MIN` / `MAX`).
    Dict(Arc<StringDictionary>),
    /// Integer dictionary codes (ascending values, so code order is value order).
    IntDict {
        dict: Arc<IntDictionary>,
        ty: ColType,
        width: usize,
    },
    /// Fixed-width integer values.
    Int(ColType),
}

struct ExtraAgg {
    kind: ExtraKind,
    col: usize,
    src: ExtraSrc,
}

impl ExtraAgg {
    fn read(&self) -> (usize, ReadAs) {
        match self.src {
            ExtraSrc::IntDict { .. } => (self.col, ReadAs::Codes),
            _ => (self.col, ReadAs::Values),
        }
    }

    /// Row `r`'s code (dictionaries) or value (integers); `None` for NULL.
    #[inline]
    fn value(&self, decoded: &[Option<RawGranule<'_>>], r: usize) -> Option<i64> {
        let raw = decoded[self.col].as_ref()?;
        match &self.src {
            ExtraSrc::Dict(_) => raw
                .is_valid(r)
                .then(|| raw.dict_code(r))
                .flatten()
                .map(i64::from),
            ExtraSrc::IntDict { width, .. } => {
                raw.get_i64(r).map(|v| i64::from(code_of_view(v, *width)))
            }
            ExtraSrc::Int(_) => raw.get_i64(r),
        }
    }

    /// Output value of a `MIN` / `MAX` state (codes resolved here, for the window only).
    fn output(&self, v: Option<i64>) -> Result<KeyValue, String> {
        let Some(v) = v else {
            return Ok(KeyValue::Null);
        };
        Ok(match &self.src {
            ExtraSrc::Dict(d) => {
                let bytes = d.try_get_bytes(v as u32)?;
                KeyValue::Utf8(
                    String::from_utf8(bytes.to_vec()).map_err(|_| "invalid UTF-8 in dictionary")?,
                )
            }
            ExtraSrc::IntDict { dict, ty, .. } => {
                i64_to_typed_kv(Some(dict.value_unpinned(v as u32)?), *ty, 0)
            }
            ExtraSrc::Int(ty) => i64_to_typed_kv(Some(v), *ty, 0),
        })
    }
}

/// The supported non-`COUNT(*)` aggregates of `aggs` (in order), or `None` when one is
/// not supported: `MIN` / `MAX` of a sorted string dictionary, an integer dictionary or a
/// fixed-width integer column, and `COUNT(DISTINCT)` of a (string or integer) dictionary.
fn extra_aggs(
    desc: &TableDesc,
    part: usize,
    aggs: &[AggItem],
    col_types: &[ColType],
) -> Result<Option<Vec<ExtraAgg>>, String> {
    let reader = &desc.parts[part];
    let cols = &reader.meta().columns;
    let mut out = Vec::new();
    for a in aggs {
        let (kind, col) = match a.kind {
            AggKind::CountStar => continue,
            AggKind::MinCol(c) => (ExtraKind::Min, c),
            AggKind::MaxCol(c) => (ExtraKind::Max, c),
            AggKind::CountDistinct(c) => (ExtraKind::Distinct, c),
            _ => return Ok(None),
        };
        let ty = col_types[col];
        let src = if ty == ColType::Utf8 {
            match reader.dict(col)? {
                Some(d) if kind == ExtraKind::Distinct || d.is_sorted() => {
                    ExtraSrc::Dict(d.clone())
                }
                _ => return Ok(None),
            }
        } else if let (Some(width), Some(_)) = (cols[col].encoding.int_dict_width(), int_bits(ty)) {
            let Some(dict) = reader.int_dict(col)? else {
                return Ok(None);
            };
            ExtraSrc::IntDict {
                dict: dict.clone(),
                ty,
                width,
            }
        } else if kind != ExtraKind::Distinct
            && matches!(
                ty,
                ColType::I16 | ColType::I32 | ColType::I64 | ColType::Date32 | ColType::TsMicro
            )
        {
            ExtraSrc::Int(ty)
        } else {
            return Ok(None);
        };
        out.push(ExtraAgg { kind, col, src });
    }
    Ok(Some(out))
}

/// Index into the extra aggregates of output aggregate `ai` (`None` for `COUNT(*)`).
fn agg_slot(aggs: &[AggItem], extras: &[ExtraAgg], ai: usize) -> Option<usize> {
    if matches!(aggs[ai].kind, AggKind::CountStar) {
        return None;
    }
    let j = aggs[..ai]
        .iter()
        .filter(|a| !matches!(a.kind, AggKind::CountStar))
        .count();
    debug_assert!(j < extras.len());
    Some(j)
}

/// Groups with aggregate states: group `gid` has key `keys[gid]`, `counts[gid]` rows and
/// `vals[gid * extras + j]` as the `MIN` / `MAX` state of extra aggregate `j`;
/// `sets[j]` holds `gid << 32 | code` for every distinct code of a `COUNT(DISTINCT)`.
struct Groups {
    keys: Vec<u128>,
    counts: Vec<u64>,
    vals: Vec<Option<i64>>,
    sets: Vec<FlatSet<u64>>,
}

/// [`Groups`] with the key -> group id map of one scan.
struct AggState<K: GroupKey> {
    map: HashMap<K, u32, FastIntBuildHasher>,
    groups: Groups,
}

impl<K: GroupKey> AggState<K> {
    fn new(n_extras: usize) -> Self {
        Self {
            map: HashMap::with_hasher(FastIntBuildHasher),
            groups: Groups {
                keys: Vec::new(),
                counts: Vec::new(),
                vals: Vec::new(),
                sets: (0..n_extras).map(|_| FlatSet::default()).collect(),
            },
        }
    }

    /// Group id of `key`, adding an empty group when new.
    #[inline]
    fn gid(&mut self, key: u128, n_extras: usize) -> u32 {
        let g = &mut self.groups;
        let next = g.keys.len() as u32;
        let gid = *self.map.entry(K::from_u128(key)).or_insert(next);
        if gid == next {
            g.keys.push(key);
            g.counts.push(0);
            g.vals.extend((0..n_extras).map(|_| None));
        }
        gid
    }
}

impl Groups {
    /// `COUNT(DISTINCT)` of every extra aggregate `j` for groups `gids` (zero for other
    /// aggregates): `out[j][i]` belongs to `gids[i]`.
    fn distinct_counts(&self, gids: &[u32], n_extras: usize) -> Vec<Vec<u64>> {
        let pos: HashMap<u32, usize, FastIntBuildHasher> =
            gids.iter().enumerate().map(|(i, &g)| (g, i)).collect();
        (0..n_extras)
            .map(|j| {
                let mut out = vec![0u64; gids.len()];
                for p in self.sets[j].iter() {
                    if let Some(&i) = pos.get(&((p >> 32) as u32)) {
                        out[i] += 1;
                    }
                }
                out
            })
            .collect()
    }
}

#[inline]
fn fold_extreme(slot: &mut Option<i64>, v: i64, kind: ExtraKind) {
    *slot = Some(match (*slot, kind) {
        (None, _) => v,
        (Some(c), ExtraKind::Min) => c.min(v),
        (Some(c), _) => c.max(v),
    });
}

/// Scan error that stops [`agg_groups`] once its distinct sets outgrow their cap.
const DISTINCT_CAP_EXCEEDED: &str = "code_keyed: COUNT(DISTINCT) entry cap exceeded";

/// Most `(group, code)` entries the `COUNT(DISTINCT)` sets of one query may hold across
/// all workers: 1/32 of RAM in 8-byte entries, between 2M and 32M entries.
fn max_distinct_entries() -> usize {
    #[cfg(test)]
    if let Some(cap) = tests::DISTINCT_CAP.with(std::cell::Cell::get) {
        return cap;
    }
    let ram = crate::format::block_cache::effective_ram_bytes().unwrap_or(4 << 30);
    (ram / 32).clamp(16 << 20, 256 << 20) as usize / 8
}

/// Groups with `COUNT(*)`, `MIN` / `MAX` and `COUNT(DISTINCT)` states, merged across
/// workers. Values are codes where the column is a dictionary: none is resolved here.
/// `None` when the distinct sets would hold more than `max_entries` entries in total.
fn agg_groups<K: GroupKey>(
    ctx: &ScanCtx<'_>,
    max_entries: usize,
) -> Result<Option<Groups>, String> {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let extras = ctx.extras;
    let ne = extras.len();
    let has_distinct = extras.iter().any(|e| e.kind == ExtraKind::Distinct);
    // Distinct entries of all workers, updated once per granule.
    let entries = AtomicUsize::new(0);
    let over = AtomicBool::new(false);
    let states = scan_keys(
        ctx,
        || (AggState::<K>::new(ne), 0usize),
        |(st, reported), decoded, rs, keys| {
            if over.load(Ordering::Relaxed) {
                return Err(DISTINCT_CAP_EXCEEDED.into());
            }
            let mut last: Option<(u128, u32)> = None;
            for (&k, &r) in keys.iter().zip(rs) {
                let gid = match last {
                    Some((lk, g)) if lk == k => g,
                    _ => {
                        let g = st.gid(k, ne);
                        last = Some((k, g));
                        g
                    }
                };
                let gs = &mut st.groups;
                gs.counts[gid as usize] += 1;
                for (j, e) in extras.iter().enumerate() {
                    let Some(v) = e.value(decoded, r as usize) else {
                        continue;
                    };
                    match e.kind {
                        ExtraKind::Distinct => {
                            gs.sets[j].insert((u64::from(gid) << 32) | (v as u32 as u64));
                        }
                        kind => fold_extreme(&mut gs.vals[gid as usize * ne + j], v, kind),
                    }
                }
            }
            if has_distinct {
                let now: usize = st.groups.sets.iter().map(FlatSet::len).sum();
                let added = now - *reported;
                *reported = now;
                if entries.fetch_add(added, Ordering::Relaxed) + added > max_entries {
                    over.store(true, Ordering::Relaxed);
                    return Err(DISTINCT_CAP_EXCEEDED.into());
                }
            }
            Ok(())
        },
    );
    let states = match states {
        Err(e) if e == DISTINCT_CAP_EXCEEDED => return Ok(None),
        r => r?,
    };
    let mut states = states.into_iter().map(|(st, _)| st);
    let mut total = states.next().unwrap_or_else(|| AggState::new(ne));
    for st in states {
        let st = st.groups;
        // Local group ids of `st` to merged ones.
        let mut remap = Vec::with_capacity(st.keys.len());
        for (lg, &key) in st.keys.iter().enumerate() {
            let g = total.gid(key, ne) as usize;
            remap.push(g as u32);
            let tg = &mut total.groups;
            tg.counts[g] += st.counts[lg];
            for (j, e) in extras.iter().enumerate() {
                if let (Some(v), ExtraKind::Min | ExtraKind::Max) = (st.vals[lg * ne + j], e.kind) {
                    fold_extreme(&mut tg.vals[g * ne + j], v, e.kind);
                }
            }
        }
        // Each worker's sets are consumed (and freed) as they merge.
        for (j, set) in st.sets.into_iter().enumerate() {
            for p in set.iter() {
                let g = remap[(p >> 32) as usize];
                total.groups.sets[j].insert((u64::from(g) << 32) | (p & u64::from(u32::MAX)));
            }
        }
    }
    Ok(Some(total.groups))
}

/// Groups to resolve for the window `offset .. offset + limit` (`limit > 0`) of `groups`
/// ranked by count descending.
struct Window<'g> {
    /// Without further order keys: exactly the window, count descending. With them:
    /// every group whose count lies within the window's count range.
    groups: &'g [(u64, u128)],
    /// Rows of the ordered `groups` before the window.
    skip: usize,
}

fn window(groups: &mut [(u64, u128)], offset: usize, limit: usize, tiebreak: bool) -> Window<'_> {
    let desc = |a: &(u64, u128), b: &(u64, u128)| b.0.cmp(&a.0);
    if groups.len() <= offset {
        return Window {
            groups: &[],
            skip: 0,
        };
    }
    if offset > 0 {
        groups.select_nth_unstable_by(offset, desc);
    }
    let len = groups.len();
    let rest = &mut groups[offset..];
    // Counts at the window's first rank (the largest after `offset`) and last rank.
    let hi = rest.iter().map(|g| g.0).max().unwrap_or(0);
    if rest.len() > limit {
        rest.select_nth_unstable_by(limit - 1, desc);
    }
    let lo = rest[..limit.min(rest.len())]
        .iter()
        .map(|g| g.0)
        .min()
        .unwrap_or(0);
    if !tiebreak {
        let end = offset.saturating_add(limit).min(len);
        let picked = &mut groups[offset..end];
        picked.sort_unstable_by(desc);
        return Window {
            groups: picked,
            skip: 0,
        };
    }
    let above = groups.iter().filter(|g| g.0 > hi).count();
    // Move the groups with `lo <= count <= hi` to the front.
    let mut n = 0;
    for i in 0..len {
        if (lo..=hi).contains(&groups[i].0) {
            groups.swap(n, i);
            n += 1;
        }
    }
    Window {
        groups: &groups[..n],
        skip: offset - above,
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, collections::HashMap};

    use serde_json::Value;

    use crate::exec::test_util::{assert_topk_offset, Col, Rng, TestTable};

    thread_local! {
        /// Groups whose values the last run on this thread resolved.
        pub(super) static RESOLVED: Cell<usize> = const { Cell::new(usize::MAX) };
        /// Overrides [`super::max_distinct_entries`] on this thread.
        pub(super) static DISTINCT_CAP: Cell<Option<usize>> = const { Cell::new(None) };
    }

    #[test]
    fn bits_for_counts_values() {
        assert_eq!(super::bits_for(1), 0);
        assert_eq!(super::low_mask(0), 0);
        assert_eq!(super::low_mask(65), (1u128 << 65) - 1);
        assert_eq!(super::low_mask(128), u128::MAX);
        assert_eq!(super::bits_for(2), 1);
        assert_eq!(super::bits_for(3), 2);
        assert_eq!(super::bits_for(256), 8);
        assert_eq!(super::bits_for(257), 9);
    }

    #[test]
    fn nullable_int_lanes_round_trip() {
        use super::{lane_key_value, lane_value, Lane, LaneKind};
        use crate::format::{index::KeyValue, raw::RawGranule, ColType};

        // Rows: -7, NULL, 0, i64::MIN (validity bitmap 0b1101).
        let vals = [-7i64, 0, 0, i64::MIN];
        let bytes: Vec<u8> = vals.iter().flat_map(|v| v.to_le_bytes()).collect();
        let valid = [0b1101u8];
        let raw = RawGranule::I64 {
            rows: 4,
            valid: Some(&valid),
            bytes: &bytes,
        };
        let decoded = vec![Some(raw)];
        let lane = Lane {
            kind: LaneKind::Int {
                col: 0,
                ty: ColType::I64,
            },
            shift: 40,
            bits: 65,
            nullable: true,
        };
        let want = [
            KeyValue::I64(-7),
            KeyValue::Null,
            KeyValue::I64(0),
            KeyValue::I64(i64::MIN),
        ];
        for (r, w) in want.iter().enumerate() {
            let key = lane_value(&lane, &decoded, r) << lane.shift;
            assert_eq!(&lane_key_value(&lane, key).unwrap(), w, "row {r}");
        }
        // NULL and 0 stay distinct groups.
        assert_ne!(
            lane_value(&lane, &decoded, 1),
            lane_value(&lane, &decoded, 2)
        );
    }

    #[test]
    fn multi_part_scans_take_another_path() {
        let parts: Vec<Vec<Col>> = (0..2)
            .map(|p| {
                vec![
                    Col::Str((0..3000).map(|i| format!("a{}", (i + p) % 7)).collect()),
                    Col::Str((0..3000).map(|i| format!("b{}", i % 5)).collect()),
                ]
            })
            .collect();
        let t = TestTable::new(&["a", "b"], parts);
        let chunks = crate::exec::build_pruned_chunks(&t.desc.parts, None, 4).unwrap();
        let q =
            t.group_by("SELECT a, b, COUNT(*) AS c FROM t GROUP BY a, b ORDER BY c DESC LIMIT 10");
        let got = super::run_single_part_code_keyed(
            &t.desc,
            None,
            &chunks,
            &q.group_keys,
            &q.aggs,
            &t.col_types(),
            &q.outputs,
            None,
            &q.order_by,
            10,
            0,
            4,
        )
        .unwrap();
        assert!(got.is_none());
        // Still exact through SQL.
        let rows = t.run(
            "SELECT a, b, COUNT(*) AS c FROM t GROUP BY a, b ORDER BY c DESC LIMIT 100",
            4,
        );
        let total: u64 = rows.iter().map(|r| r["c"].as_u64().unwrap()).sum();
        assert_eq!(total, 6000);
        assert_eq!(rows.len(), 35);
    }

    type Key = (i64, i64, String, String);

    /// `(src, se, case, dst)` groups of `rows` passing `c = 62`.
    fn brute(rows: &[(i64, i64, i64, String, String)], else_lit: &str) -> HashMap<Key, u64> {
        let mut m = HashMap::new();
        for (c, se, ae, r, u) in rows {
            if *c != 62 {
                continue;
            }
            let case = if *se == 0 && *ae == 0 {
                r.clone()
            } else {
                else_lit.to_string()
            };
            *m.entry((*se, *ae, case, u.clone())).or_default() += 1;
        }
        m
    }

    #[test]
    fn single_part_case_keys_match_brute_force_with_offset() {
        let mut rng = Rng(9);
        let mut rows = Vec::new();
        let (mut cs, mut ses, mut aes, mut rs, mut us) = (vec![], vec![], vec![], vec![], vec![]);
        for i in 0..40_000usize {
            // Sorted by counter, like a primary key: zone maps prune to one part.
            let c = if i < 20_000 { 62 } else { 63 };
            let se = rng.below(3) as i64 - 1;
            let ae = rng.below(2) as i64;
            let r = match rng.below(4) {
                0 => String::new(),
                1 => "other".to_string(),
                _ => format!("http://ref/{}", rng.below(30)),
            };
            let u = format!("http://dst/{}", rng.below(12));
            rows.push((c, se, ae, r.clone(), u.clone()));
            cs.push(c as i32);
            ses.push(se as i16);
            aes.push(ae as i16);
            rs.push(r);
            us.push(u);
        }
        // Part 0 holds `c = 62`, part 1 `c = 63`: the filter leaves one part.
        let part = |a: usize, b: usize| {
            vec![
                Col::I32(cs[a..b].to_vec()),
                Col::I16(ses[a..b].to_vec()),
                Col::I16(aes[a..b].to_vec()),
                Col::Str(rs[a..b].to_vec()),
                Col::Str(us[a..b].to_vec()),
            ]
        };
        let t = TestTable::new(
            &["c", "se", "ae", "r", "u"],
            vec![part(0, 20_000), part(20_000, 40_000)],
        );
        for (else_lit, n) in [("", 50usize), ("other", 40), ("zzz", 2000)] {
            let want = brute(&rows, else_lit);
            let mut counts: Vec<u64> = want.values().copied().collect();
            counts.sort_unstable_by(|a, b| b.cmp(a));
            for workers in [1, 4] {
                let sql = format!(
                    "SELECT se, ae, CASE WHEN (se = 0 AND ae = 0) THEN r ELSE '{else_lit}' END AS src, \
                     u AS dst, COUNT(*) AS pv FROM t WHERE c = 62 \
                     GROUP BY se, ae, src, dst ORDER BY pv DESC LIMIT {n} OFFSET 7"
                );
                let got = t.run(&sql, workers);
                let expect = counts.len().saturating_sub(7).min(n);
                assert_eq!(got.len(), expect, "{sql}");
                for (i, r) in got.iter().enumerate() {
                    let key = (
                        r["se"].as_i64().unwrap(),
                        r["ae"].as_i64().unwrap(),
                        r["src"].as_str().unwrap().to_string(),
                        r["dst"].as_str().unwrap().to_string(),
                    );
                    let c = r["pv"].as_u64().unwrap();
                    assert_eq!(want.get(&key).copied(), Some(c), "{key:?}");
                    assert_eq!(c, counts[7 + i], "rank {i}");
                }
            }
        }
    }

    /// Run the path directly on the query's chunks after `WHERE` pruning.
    fn keyed(t: &TestTable, sql: &str) -> Option<Vec<Vec<crate::format::index::KeyValue>>> {
        keyed_with(t, sql, 4)
    }

    fn keyed_with(
        t: &TestTable,
        sql: &str,
        workers: usize,
    ) -> Option<Vec<Vec<crate::format::index::KeyValue>>> {
        let q = t.group_by(sql);
        let chunks = crate::exec::build_pruned_chunks(&t.desc.parts, q.filter.as_ref(), 4).unwrap();
        super::run_single_part_code_keyed(
            &t.desc,
            q.filter.as_ref(),
            &chunks,
            &q.group_keys,
            &q.aggs,
            &t.col_types(),
            &q.outputs,
            q.having,
            &q.order_by,
            q.limit.unwrap(),
            q.offset,
            workers,
        )
        .unwrap()
    }

    struct Hits {
        c: Vec<i32>,
        url: Vec<String>,
        h: Vec<i64>,
        dt: Vec<i32>,
    }

    /// Two parts split on `c` (sorted, so `c = 62` prunes to part 0); a skewed URL, a
    /// 64-bit hash of it (integer dictionary) and a date.
    fn hits() -> (TestTable, Hits) {
        let mut rng = Rng(31);
        let n = 60_000usize;
        let mut h = Hits {
            c: vec![],
            url: vec![],
            h: vec![],
            dt: vec![],
        };
        for i in 0..n {
            h.c.push(if i < n / 2 { 62 } else { 63 });
            let a = rng.below(400);
            let u = rng.below(a + 1);
            h.url.push(format!("http://site/{u}"));
            h.h.push((u as i64).wrapping_mul(0x9E37_79B9_7F4A_7C15_u64 as i64));
            h.dt.push(19_000 + rng.below(7) as i32);
        }
        let part = |a: usize, b: usize| {
            vec![
                Col::I32(h.c[a..b].to_vec()),
                Col::Str(h.url[a..b].to_vec()),
                Col::I64(h.h[a..b].to_vec()),
                Col::I32(h.dt[a..b].to_vec()),
            ]
        };
        let t = TestTable::new(
            &["c", "url", "h", "dt"],
            vec![part(0, n / 2), part(n / 2, n)],
        );
        assert!(
            t.desc.parts[0].int_dict(2).unwrap().is_some(),
            "h is IntDict"
        );
        (t, h)
    }

    /// One string key under a selective filter, with `OFFSET`: exact, the offset applied
    /// once, and only the `LIMIT` window's groups resolved.
    #[test]
    fn single_string_key_window_matches_brute_force() {
        let (t, h) = hits();
        let mut want: HashMap<String, u64> = HashMap::new();
        for i in 0..h.c.len() {
            if h.c[i] == 62 {
                *want.entry(h.url[i].clone()).or_default() += 1;
            }
        }
        let sql = "SELECT url, COUNT(*) AS c FROM t WHERE c = 62 GROUP BY url \
                   ORDER BY c DESC LIMIT 10 OFFSET 50";
        let got = keyed(&t, sql).expect("fast path");
        assert_eq!(got.len(), 10);
        assert_eq!(RESOLVED.with(Cell::get), 10);
        for workers in [1, 4] {
            assert_topk_offset(&t.run(sql, workers), &want, 50, 10, "c", |r| {
                r["url"].as_str().unwrap().to_string()
            });
        }
        // Past the last group: nothing resolved.
        let sql = "SELECT url, COUNT(*) AS c FROM t WHERE c = 62 GROUP BY url \
                   ORDER BY c DESC LIMIT 10 OFFSET 100000";
        assert_eq!(keyed(&t, sql), Some(vec![]));
        assert_eq!(RESOLVED.with(Cell::get), 0);
        assert!(t.run(sql, 4).is_empty());
    }

    /// Integer-dictionary and integer keys (`GROUP BY h, dt`), with and without a
    /// tie-breaking order key.
    #[test]
    fn int_dict_keys_with_and_without_tiebreak() {
        let (t, h) = hits();
        let mut want: HashMap<(i64, i64), u64> = HashMap::new();
        for i in 0..h.c.len() {
            if h.c[i] == 62 {
                *want.entry((h.h[i], h.dt[i] as i64)).or_default() += 1;
            }
        }
        let key = |r: &Value| (r["h"].as_i64().unwrap(), r["dt"].as_i64().unwrap());
        let sql = "SELECT h, dt, COUNT(*) AS c FROM t WHERE c = 62 GROUP BY h, dt \
                   ORDER BY c DESC LIMIT 5 OFFSET 20";
        assert_eq!(keyed(&t, sql).expect("fast path").len(), 5);
        for workers in [1, 4] {
            assert_topk_offset(&t.run(sql, workers), &want, 20, 5, "c", key);
        }
        // Exact order with ties broken by the keys (`h` ascending, `dt` descending).
        let mut all: Vec<((i64, i64), u64)> = want.iter().map(|(k, c)| (*k, *c)).collect();
        all.sort_by(|a, b| {
            b.1.cmp(&a.1)
                .then(a.0 .0.cmp(&b.0 .0))
                .then(b.0 .1.cmp(&a.0 .1))
        });
        for (limit, offset) in [(5usize, 20usize), (30, 0), (7, 200), (3, all.len() - 2)] {
            let sql = format!(
                "SELECT h, dt, COUNT(*) AS c FROM t WHERE c = 62 GROUP BY h, dt \
                 ORDER BY c DESC, h ASC, dt DESC LIMIT {limit} OFFSET {offset}"
            );
            let fast = keyed(&t, &sql).expect("fast path");
            let expect: Vec<((i64, i64), u64)> =
                all.iter().skip(offset).take(limit).cloned().collect();
            assert_eq!(fast.len(), expect.len(), "{sql}");
            for workers in [1, 4] {
                let got = t.run(&sql, workers);
                let got: Vec<((i64, i64), u64)> = got
                    .iter()
                    .map(|r| (key(r), r["c"].as_u64().unwrap()))
                    .collect();
                assert_eq!(got, expect, "{sql}");
            }
        }
        // String key with a tie-breaker on the string.
        let mut by_url: Vec<(String, u64)> = {
            let mut m: HashMap<String, u64> = HashMap::new();
            for i in 0..h.c.len() {
                if h.c[i] == 62 {
                    *m.entry(h.url[i].clone()).or_default() += 1;
                }
            }
            m.into_iter().collect()
        };
        by_url.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
        let sql = "SELECT url, COUNT(*) AS c FROM t WHERE c = 62 GROUP BY url \
                   ORDER BY c DESC, url LIMIT 10 OFFSET 50";
        assert!(keyed(&t, sql).is_some());
        let got: Vec<(String, u64)> = t
            .run(sql, 4)
            .iter()
            .map(|r| {
                (
                    r["url"].as_str().unwrap().to_string(),
                    r["c"].as_u64().unwrap(),
                )
            })
            .collect();
        assert_eq!(got, by_url[50..60]);
    }

    /// `offset + limit` near `usize::MAX` neither overflows nor panics.
    #[test]
    fn window_saturates_huge_offset_and_limit() {
        let counts = [7u64, 5, 9, 1, 7, 3, 7, 5];
        let fresh = || -> Vec<(u64, u128)> {
            counts
                .iter()
                .enumerate()
                .map(|(i, &c)| (c, i as u128))
                .collect()
        };
        for tiebreak in [false, true] {
            let mut g = fresh();
            let w = super::window(&mut g, usize::MAX - 5, 10, tiebreak);
            assert!(w.groups.is_empty());
            let mut g = fresh();
            let w = super::window(&mut g, 3, usize::MAX, tiebreak);
            let mut kept: Vec<u64> = w.groups.iter().map(|g| g.0).collect();
            kept.sort_unstable_by(|a, b| b.cmp(a));
            assert_eq!(&kept[w.skip..], &[7, 5, 5, 3, 1], "tiebreak {tiebreak}");
        }
    }

    #[test]
    fn window_keeps_tie_range() {
        // Counts 9, 7, 7, 7, 5, 5, 3, 1 (keys are their index).
        let counts = [7u64, 5, 9, 1, 7, 3, 7, 5];
        for (offset, limit) in [(0usize, 1usize), (1, 2), (2, 3), (4, 10), (7, 1), (8, 2)] {
            let mut g: Vec<(u64, u128)> = counts
                .iter()
                .enumerate()
                .map(|(i, &c)| (c, i as u128))
                .collect();
            let w = super::window(&mut g, offset, limit, true);
            let mut sorted = counts.to_vec();
            sorted.sort_unstable_by(|a, b| b.cmp(a));
            let win: Vec<u64> = sorted.iter().skip(offset).take(limit).copied().collect();
            let mut kept: Vec<u64> = w.groups.iter().map(|g| g.0).collect();
            kept.sort_unstable_by(|a, b| b.cmp(a));
            let tail: Vec<u64> = kept.iter().skip(w.skip).take(limit).copied().collect();
            assert_eq!(tail, win, "offset {offset} limit {limit}");
            if let (Some(hi), Some(lo)) = (win.first(), win.last()) {
                assert!(kept.iter().all(|c| c <= hi && c >= lo));
            }
            let mut g2: Vec<(u64, u128)> = counts
                .iter()
                .enumerate()
                .map(|(i, &c)| (c, i as u128))
                .collect();
            let w = super::window(&mut g2, offset, limit, false);
            let got: Vec<u64> = w.groups.iter().map(|g| g.0).collect();
            assert_eq!(got, win);
        }
    }

    /// One-part table for the aggregate shapes: phrase `p`, URL `u`, title `ti` (sorted
    /// string dictionaries), user `uid` (integer dictionary), plain `x` (`I32`).
    #[allow(clippy::type_complexity)]
    fn agg_table() -> (TestTable, Vec<(String, String, String, Option<i64>, i32)>) {
        let mut rng = Rng(41);
        let n = 60_000usize;
        let mut rows = Vec::with_capacity(n);
        for i in 0..n {
            let p = match rng.below(6) {
                0 => String::new(),
                1 => format!("hot{}", rng.below(4)),
                _ => format!("phrase {}", rng.below(1500)),
            };
            let u = match i % 9 {
                0 => format!("http://www.google.com/{}", rng.below(400)),
                1 => format!("http://a.google.ru/{}", rng.below(300)),
                _ => format!("http://site{}.test/{}", rng.below(300), rng.below(30)),
            };
            let ti = match i % 4 {
                0 => format!("Google search {}", rng.below(800)),
                _ => format!("Title {}", rng.below(5000)),
            };
            let uid = (i % 17 != 3).then(|| (rng.below(3000) as i64 - 1000) * 1_000_003);
            let x = rng.below(1 << 20) as i32 - (1 << 19);
            rows.push((p, u, ti, uid, x));
        }
        let cols = vec![
            Col::Str(rows.iter().map(|r| r.0.clone()).collect()),
            Col::Str(rows.iter().map(|r| r.1.clone()).collect()),
            Col::Str(rows.iter().map(|r| r.2.clone()).collect()),
            Col::I64N(rows.iter().map(|r| r.3).collect()),
            Col::I32(rows.iter().map(|r| r.4).collect()),
        ];
        let t = TestTable::new(&["p", "u", "ti", "uid", "x"], vec![cols]);
        assert!(
            t.encoding(0, 3).int_dict_width().is_some(),
            "uid is an IntDict"
        );
        assert!(crate::exec::filter::is_dict_encoding(t.encoding(0, 1)));
        (t, rows)
    }

    #[derive(Default, Debug, Clone, PartialEq)]
    struct AggWant {
        c: u64,
        min_u: Option<String>,
        max_u: Option<String>,
        min_t: Option<String>,
        min_uid: Option<i64>,
        max_x: Option<i32>,
        users: std::collections::HashSet<i64>,
    }

    #[test]
    fn min_max_count_distinct_match_brute_force() {
        let (t, rows) = agg_table();
        type Filter = fn(&(String, String, String, Option<i64>, i32)) -> bool;
        let cases: [(&str, Filter); 4] = [
            // A substring filter plus a non-empty check.
            ("u LIKE '%google%' AND p <> ''", |r| {
                r.1.contains("google") && !r.0.is_empty()
            }),
            // Positive and negated substring filters.
            (
                "ti LIKE '%Google%' AND u NOT LIKE '%.google.%' AND p <> ''",
                |r| r.2.contains("Google") && !r.1.contains(".google.") && !r.0.is_empty(),
            ),
            ("p <> ''", |r| !r.0.is_empty()),
            ("x > 0", |r| r.4 > 0),
        ];
        for (where_sql, keep) in cases {
            let mut want: HashMap<String, AggWant> = HashMap::new();
            for r in rows.iter().filter(|r| keep(r)) {
                let w = want.entry(r.0.clone()).or_default();
                w.c += 1;
                let mn = |a: &mut Option<String>, v: &String| {
                    if a.as_ref().is_none_or(|x| v < x) {
                        *a = Some(v.clone());
                    }
                };
                mn(&mut w.min_u, &r.1);
                mn(&mut w.min_t, &r.2);
                if w.max_u.as_ref().is_none_or(|x| &r.1 > x) {
                    w.max_u = Some(r.1.clone());
                }
                if let Some(u) = r.3 {
                    w.users.insert(u);
                    w.min_uid = Some(w.min_uid.map_or(u, |m| m.min(u)));
                }
                w.max_x = Some(w.max_x.map_or(r.4, |m| m.max(r.4)));
            }
            let counts: HashMap<String, u64> = want.iter().map(|(k, v)| (k.clone(), v.c)).collect();
            for (offset, limit) in [(0usize, 10usize), (3, 25)] {
                let sql = format!(
                    "SELECT p, MIN(u) AS mu, MAX(u) AS xu, MIN(ti) AS mt, COUNT(*) AS c, \
                     COUNT(DISTINCT uid) AS du, MIN(uid) AS mi, MAX(x) AS mx FROM t \
                     WHERE {where_sql} GROUP BY p ORDER BY c DESC LIMIT {limit} OFFSET {offset}"
                );
                for workers in [1, 4] {
                    RESOLVED.with(|c| c.set(usize::MAX));
                    let got = t.run(&sql, workers);
                    assert_ne!(
                        RESOLVED.with(Cell::get),
                        usize::MAX,
                        "code-keyed path not taken: {sql}"
                    );
                    assert_topk_offset(&got, &counts, offset, limit, "c", |r| {
                        r["p"].as_str().unwrap().to_string()
                    });
                    for r in &got {
                        let w = &want[r["p"].as_str().unwrap()];
                        let s = |k: &str| r[k].as_str().map(str::to_string);
                        assert_eq!(s("mu"), w.min_u, "{sql}");
                        assert_eq!(s("xu"), w.max_u, "{sql}");
                        assert_eq!(s("mt"), w.min_t, "{sql}");
                        assert_eq!(r["du"].as_u64().unwrap(), w.users.len() as u64, "{sql}");
                        assert_eq!(r["mi"].as_i64(), w.min_uid, "{sql}");
                        assert_eq!(r["mx"].as_i64(), w.max_x.map(i64::from), "{sql}");
                    }
                }
            }
        }
        // Direct call with a tie-break order key.
        let got = keyed(
            &t,
            "SELECT p, MIN(u) AS mu, COUNT(*) AS c, COUNT(DISTINCT uid) AS du FROM t \
             WHERE p <> '' GROUP BY p ORDER BY c DESC, p LIMIT 7",
        )
        .expect("code-keyed");
        assert_eq!(got.len(), 7);
    }

    /// Past the distinct-entry cap the path gives up (`None`) and the general path still
    /// answers exactly.
    #[test]
    fn count_distinct_cap_falls_back() {
        let (t, rows) = agg_table();
        let sql = "SELECT p, COUNT(*) AS c, COUNT(DISTINCT uid) AS du FROM t \
                   WHERE p <> '' GROUP BY p ORDER BY c DESC, p LIMIT 7";
        assert!(keyed(&t, sql).is_some());
        let mut want: HashMap<String, (u64, std::collections::HashSet<i64>)> = HashMap::new();
        for r in rows.iter().filter(|r| !r.0.is_empty()) {
            let w = want.entry(r.0.clone()).or_default();
            w.0 += 1;
            if let Some(u) = r.3 {
                w.1.insert(u);
            }
        }
        DISTINCT_CAP.with(|c| c.set(Some(5)));
        for workers in [1, 4] {
            assert!(keyed_with(&t, sql, workers).is_none(), "workers {workers}");
        }
        let got = t.run(sql, 4);
        DISTINCT_CAP.with(|c| c.set(None));
        assert_eq!(got.len(), 7);
        for r in &got {
            let w = &want[r["p"].as_str().unwrap()];
            assert_eq!(r["c"].as_u64().unwrap(), w.0);
            assert_eq!(r["du"].as_u64().unwrap(), w.1.len() as u64);
        }
    }

    /// Compact `u64` keys (lanes within 64 bits) and the sharded parallel merge (more
    /// than 32K groups across workers) count like brute force; keys over 64 bits take the
    /// `u128` maps.
    #[test]
    fn compact_keys_and_sharded_merge_match_brute_force() {
        let mut rng = Rng(77);
        let n = 120_000usize;
        let a: Vec<String> = (0..n)
            .map(|i| format!("url/{}", (i * 7919) % 50_000))
            .collect();
        let b: Vec<i64> = (0..n)
            .map(|_| rng.below(40) as i64 * 1_000_000_007)
            .collect();
        let c: Vec<i64> = (0..n).map(|_| rng.below(1 << 40) as i64).collect();
        let t = TestTable::new(
            &["a", "b", "c"],
            vec![vec![
                Col::Str(a.clone()),
                Col::I64(b.clone()),
                Col::I64(c.clone()),
            ]],
        );
        // `a` alone (16 bits) and `a, b` (IntDict lane) fit in 64 bits; `a, c` does not.
        for (sql, key_of_row) in [
            (
                "SELECT a, COUNT(*) AS n FROM t GROUP BY a ORDER BY n DESC LIMIT 20",
                (|i: usize, a: &[String], _: &[i64], _: &[i64]| a[i].clone())
                    as fn(usize, &[String], &[i64], &[i64]) -> String,
            ),
            (
                "SELECT a, b, COUNT(*) AS n FROM t GROUP BY a, b ORDER BY n DESC LIMIT 20 OFFSET 5",
                |i, a, b, _| format!("{}|{}", a[i], b[i]),
            ),
            (
                "SELECT a, c, COUNT(*) AS n FROM t GROUP BY a, c ORDER BY n DESC LIMIT 20",
                |i, a, _, c| format!("{}|{}", a[i], c[i]),
            ),
        ] {
            let mut want: HashMap<String, u64> = HashMap::new();
            for i in 0..n {
                *want.entry(key_of_row(i, &a, &b, &c)).or_default() += 1;
            }
            let offset = if sql.contains("OFFSET") { 5 } else { 0 };
            for workers in [1, 4, 8] {
                use crate::format::index::KeyValue;
                // Other paths may answer these through SQL; run this one directly.
                let got: Vec<Value> = keyed_with(&t, sql, workers)
                    .expect("code-keyed")
                    .into_iter()
                    .map(|row| {
                        let key = row[..row.len() - 1]
                            .iter()
                            .map(|kv| match kv {
                                KeyValue::Utf8(s) => s.clone(),
                                KeyValue::I64(v) => v.to_string(),
                                other => panic!("{other:?}"),
                            })
                            .collect::<Vec<_>>()
                            .join("|");
                        let KeyValue::I64(n) = row[row.len() - 1] else {
                            panic!("count expected");
                        };
                        serde_json::json!({ "k": key, "n": n })
                    })
                    .collect();
                assert_topk_offset(&got, &want, offset, 20, "n", |r| {
                    r["k"].as_str().unwrap().to_string()
                });
            }
        }
        // The merge itself: sharded and sequential merges agree, for both key widths.
        let mk = |w: usize, m: u64| -> Vec<super::HashMap<u64, u64, super::FastIntBuildHasher>> {
            (0..w)
                .map(|t| {
                    let mut h = super::HashMap::with_hasher(super::FastIntBuildHasher);
                    for k in 0..20_000u64 {
                        *h.entry((k * m + t as u64) % 50_000).or_insert(0) += k % 3 + 1;
                    }
                    h
                })
                .collect()
        };
        let norm = |mut v: Vec<(u64, u128)>| {
            v.sort_unstable();
            v
        };
        let seq = norm(super::merge_count_maps(mk(4, 7), 1));
        let par = norm(super::merge_count_maps(mk(4, 7), 8));
        assert_eq!(seq, par);
        let total: u64 = seq.iter().map(|g| g.0).sum();
        assert_eq!(total, 4 * (0..20_000u64).map(|k| k % 3 + 1).sum::<u64>());
        let wide = |w: usize| -> Vec<super::HashMap<u128, u64, super::FastIntBuildHasher>> {
            (0..w)
                .map(|t| {
                    let mut h = super::HashMap::with_hasher(super::FastIntBuildHasher);
                    for k in 0..15_000u128 {
                        *h.entry(((k % 9_000) << 70) | (t as u128 % 2)).or_insert(0) += 1;
                    }
                    h
                })
                .collect()
        };
        assert_eq!(
            norm(super::merge_count_maps(wide(5), 1)),
            norm(super::merge_count_maps(wide(5), 16))
        );
    }
}
