//! Granule pruning (`primary.idx` + `.mm` zone maps) and vectorized per-granule
//! predicate evaluation with SIMD `memmem` substring matching and late materialization.

use std::collections::BTreeMap;

use memchr::memmem;

use crate::{
    exec_v2::plan::{CmpOp, LikePattern, NativePred},
    format_v2::{
        index::{ColumnZoneMaps, KeyValue},
        raw::{RawBlockCursor, RawGranule},
        reader::PartReader,
        ColType,
    },
};

/// Selection vector for a single 8,192-row granule.
#[derive(Debug, Clone)]
pub(crate) enum Selection {
    All,
    None,
    Rows(Vec<u16>),
}

impl Selection {
    pub(crate) fn is_empty(&self) -> bool {
        matches!(self, Self::None) || matches!(self, Self::Rows(v) if v.is_empty())
    }

    pub(crate) fn count(&self, granule_rows: usize) -> usize {
        match self {
            Self::All => granule_rows,
            Self::None => 0,
            Self::Rows(v) => v.len(),
        }
    }
}

/// Flatten top-level `AND` conjunctions and order fixed-width / dictionary predicates
/// before plain-string `LIKE` predicates (late materialization).
pub(crate) fn split_conjuncts<'a>(pred: &'a NativePred, out: &mut Vec<&'a NativePred>) {
    match pred {
        NativePred::And(l, r) => {
            split_conjuncts(l, out);
            split_conjuncts(r, out);
        }
        other => out.push(other),
    }
}

pub(crate) fn pred_cost(pred: &NativePred, part: &PartReader) -> u8 {
    match pred {
        NativePred::Cmp { col, .. }
        | NativePred::Between { col, .. }
        | NativePred::IsNull { col, .. } => {
            let cm = &part.meta().columns[*col];
            if cm.col_type.is_fixed_width() {
                0
            } else if cm.encoding == crate::format_v2::ColEncoding::DictU16 {
                1
            } else {
                2
            }
        }
        NativePred::InList { col, .. } => {
            if part.meta().columns[*col].col_type.is_fixed_width() {
                1
            } else {
                2
            }
        }
        NativePred::Like { col, .. } => {
            if part.meta().columns[*col].encoding == crate::format_v2::ColEncoding::DictU16 {
                1
            } else {
                3
            }
        }
        _ => 4,
    }
}

/// Prune granules of `part` using `primary.idx` + `.mm` zone maps.
/// Conservative: never returns a false negative.
pub(crate) fn prune_granules_native(
    part: &PartReader,
    pred: Option<&NativePred>,
) -> Result<Vec<usize>, String> {
    let meta = part.meta();
    let num_granules = meta.granule_count as usize;
    if num_granules == 0 {
        return Ok(Vec::new());
    }
    let Some(pred) = pred else {
        return Ok((0..num_granules).collect());
    };

    let mut conjuncts = Vec::new();
    split_conjuncts(pred, &mut conjuncts);

    // 1. Primary-key equality prefix binary search.
    let mut eq_map: BTreeMap<usize, &KeyValue> = BTreeMap::new();
    for c in &conjuncts {
        if let NativePred::Cmp {
            col,
            op: CmpOp::Eq,
            val,
        } = c
        {
            eq_map.insert(*col, val);
        }
    }
    let (mut lo, mut hi) = (0usize, num_granules);
    if !meta.sort_keys.is_empty() && !eq_map.is_empty() {
        let mut prefix = Vec::new();
        for &sk in &meta.sort_keys {
            if let Some(kv) = eq_map.get(&sk) {
                prefix.push((*kv).clone());
            } else {
                break;
            }
        }
        if !prefix.is_empty() {
            if let Some(pk_idx) = part.primary_index()? {
                let (plo, phi) = pk_idx.range_for_prefix(&prefix);
                lo = lo.max(plo);
                hi = hi.min(phi);
            }
        }
    }
    if lo >= hi {
        return Ok(Vec::new());
    }

    // 2. Per-granule zone-map pruning across all conjuncts.
    let mut surviving: Vec<usize> = (lo..hi).collect();
    for c in &conjuncts {
        match c {
            NativePred::Cmp { col, op, val } => {
                let zm = part.zone_maps(*col)?;
                let ct = meta.columns[*col].col_type;
                surviving.retain(|&g| {
                    let g_rows = meta.granule_row_count(g);
                    match op {
                        CmpOp::Eq => zm.may_match_eq(ct, g, val, g_rows),
                        CmpOp::Gt => zm.may_match_range(ct, g, Some((val, false)), None, g_rows),
                        CmpOp::GtEq => zm.may_match_range(ct, g, Some((val, true)), None, g_rows),
                        CmpOp::Lt => zm.may_match_range(ct, g, None, Some((val, false)), g_rows),
                        CmpOp::LtEq => zm.may_match_range(ct, g, None, Some((val, true)), g_rows),
                        CmpOp::Neq => {
                            // Prune granule if every row is null OR min == max == val!
                            may_match_neq(zm, ct, g, val, g_rows)
                        }
                    }
                });
            }
            NativePred::Between {
                col,
                lo,
                hi,
                negated: false,
            } => {
                let zm = part.zone_maps(*col)?;
                let ct = meta.columns[*col].col_type;
                surviving.retain(|&g| {
                    let g_rows = meta.granule_row_count(g);
                    zm.may_match_range(ct, g, Some((lo, true)), Some((hi, true)), g_rows)
                });
            }
            NativePred::InList {
                col,
                vals,
                negated: false,
            } => {
                let zm = part.zone_maps(*col)?;
                let ct = meta.columns[*col].col_type;
                surviving.retain(|&g| {
                    let g_rows = meta.granule_row_count(g);
                    vals.iter().any(|v| zm.may_match_eq(ct, g, v, g_rows))
                });
            }
            NativePred::IsNull { col, negated } => {
                let zm = part.zone_maps(*col)?;
                surviving.retain(|&g| {
                    let g_rows = meta.granule_row_count(g) as u32;
                    let nc = match zm {
                        ColumnZoneMaps::Fixed(v) => v[g].null_count,
                        ColumnZoneMaps::Utf8(v) => v[g].null_count,
                    };
                    if *negated {
                        nc < g_rows
                    } else {
                        nc > 0
                    }
                });
            }
            NativePred::Like {
                col,
                pattern,
                negated: false,
            } => {
                let needle = match pattern {
                    LikePattern::Contains(n)
                    | LikePattern::Prefix(n)
                    | LikePattern::Suffix(n)
                    | LikePattern::Exact(n) => n.as_slice(),
                };
                if needle.len() >= 3 {
                    if let Some(bf_all) = part.bloom_filters(*col)? {
                        let stride = crate::format_v2::BLOOM_BYTES_PER_GRANULE;
                        surviving.retain(|&g| {
                            let off = g * stride;
                            if off + stride <= bf_all.len() {
                                crate::format_v2::index::trigram_bloom_may_contain(
                                    &bf_all[off..off + stride],
                                    needle,
                                )
                            } else {
                                true
                            }
                        });
                    }
                }
            }
            _ => {}
        }
        if surviving.is_empty() {
            break;
        }
    }
    Ok(surviving)
}

fn may_match_neq(
    zm: &ColumnZoneMaps,
    ct: ColType,
    g: usize,
    val: &KeyValue,
    g_rows: usize,
) -> bool {
    match (zm, val) {
        (ColumnZoneMaps::Fixed(v), _) => {
            let e = v[g];
            if e.null_count as usize == g_rows {
                return false;
            }
            if ct == ColType::F64 {
                if let KeyValue::F64(x) = val {
                    return !(e.min_f64() == *x && e.max_f64() == *x);
                }
            } else if let Some(x) = val.to_raw_i64() {
                return !(e.min_i64() == x && e.max_i64() == x);
            }
            true
        }
        (ColumnZoneMaps::Utf8(v), KeyValue::Utf8(s)) => {
            let e = v[g];
            if e.null_count as usize == g_rows {
                return false;
            }
            if let Some(max_b) = e.max_bytes() {
                if e.min_bytes() == s.as_bytes() && max_b == s.as_bytes() {
                    return false;
                }
            }
            true
        }
        _ => true,
    }
}

/// Evaluate a single `NativePred` on granule `g` of `part`, refining `in_sel`.
pub(crate) fn eval_pred_on_granule(
    part: &PartReader,
    cursors: &mut BTreeMap<usize, RawBlockCursor>,
    g: usize,
    rows: usize,
    pred: &NativePred,
    in_sel: Selection,
) -> Result<Selection, String> {
    if in_sel.is_empty() {
        return Ok(Selection::None);
    }
    match pred {
        NativePred::And(l, r) => {
            let s1 = eval_pred_on_granule(part, cursors, g, rows, l, in_sel)?;
            eval_pred_on_granule(part, cursors, g, rows, r, s1)
        }
        NativePred::Or(l, r) => {
            let s1 = eval_pred_on_granule(part, cursors, g, rows, l, in_sel.clone())?;
            if matches!(s1, Selection::All) {
                return Ok(Selection::All);
            }
            let s2 = eval_pred_on_granule(part, cursors, g, rows, r, in_sel)?;
            Ok(union_selection(s1, s2))
        }
        NativePred::Not(inner) => {
            let matched = eval_pred_on_granule(part, cursors, g, rows, inner, in_sel.clone())?;
            Ok(subtract_selection(in_sel, matched, rows))
        }
        NativePred::Cmp { col, op, val } => {
            // Fast path 1: `col <> ''` on Utf8Plain / Utf8Dict!
            if *op == CmpOp::Neq {
                if let KeyValue::Utf8(ref target) = val {
                    if target.is_empty() {
                        let cm = &part.meta().columns[*col];
                        if cm.col_type == ColType::Utf8 && !cm.has_nulls {
                            if let Ok(ColumnZoneMaps::Utf8(zm_vec)) = part.zone_maps(*col) {
                                if !zm_vec[g].has_empty() {
                                    return Ok(in_sel);
                                }
                            }
                            if cm.encoding == crate::format_v2::ColEncoding::Plain
                                && matches!(in_sel, Selection::All)
                            {
                                if !cursors.contains_key(col) {
                                    cursors.insert(*col, RawBlockCursor::open(part, *col)?);
                                }
                                let marks = part.marks(*col)?;
                                let cur = cursors.get_mut(col).unwrap();
                                let (st, en) = cur.load_granule(marks, g)?;
                                let mut out = Vec::new();
                                if cur.scan_nonempty_varint(st, en, rows, &mut out) {
                                    return Ok(vec_to_sel(out, rows));
                                }
                            }
                        }
                    }
                }
            }

            let raw = decode_col(part, cursors, *col, g, rows)?;
            let mut out = Vec::new();

            // Fast path 2: Direct typed slice comparison for null-free fixed-width & DictU16!
            match (&raw, *op, val) {
                (
                    RawGranule::Utf8Dict {
                        valid: None,
                        codes_bytes,
                        dict,
                        ..
                    },
                    CmpOp::Neq,
                    KeyValue::Utf8(target),
                ) if target.is_empty() => {
                    if let Some(ec) = dict.empty_code() {
                        match &in_sel {
                            Selection::All => {
                                for (r, c2) in codes_bytes.chunks_exact(2).enumerate() {
                                    if u16::from_le_bytes([c2[0], c2[1]]) != ec {
                                        out.push(r as u16);
                                    }
                                }
                            }
                            Selection::Rows(sel) => {
                                for &r in sel {
                                    let o = (r as usize) * 2;
                                    if u16::from_le_bytes([codes_bytes[o], codes_bytes[o + 1]])
                                        != ec
                                    {
                                        out.push(r);
                                    }
                                }
                            }
                            Selection::None => {}
                        }
                        return Ok(vec_to_sel(out, rows));
                    } else {
                        return Ok(in_sel);
                    }
                }
                (
                    RawGranule::I16 {
                        valid: None, bytes, ..
                    },
                    op,
                    val,
                ) => {
                    if let Some(yv) = val.to_raw_i64() {
                        let y = yv as i16;
                        if y as i64 == yv {
                            filter_i16_slice(bytes, op, y, &in_sel, &mut out);
                            return Ok(vec_to_sel(out, rows));
                        }
                    }
                }
                (
                    RawGranule::I32 {
                        valid: None, bytes, ..
                    }
                    | RawGranule::Date32 {
                        valid: None, bytes, ..
                    },
                    op,
                    val,
                ) => {
                    if let Some(yv) = val.to_raw_i64() {
                        let y = yv as i32;
                        if y as i64 == yv {
                            filter_i32_slice(bytes, op, y, &in_sel, &mut out);
                            return Ok(vec_to_sel(out, rows));
                        }
                    }
                }
                (
                    RawGranule::I64 {
                        valid: None, bytes, ..
                    }
                    | RawGranule::TsMicro {
                        valid: None, bytes, ..
                    },
                    op,
                    val,
                ) => {
                    if let Some(y) = val.to_raw_i64() {
                        filter_i64_slice(bytes, op, y, &in_sel, &mut out);
                        return Ok(vec_to_sel(out, rows));
                    }
                }
                _ => {}
            }

            let check = |r: usize| -> bool {
                match raw {
                    RawGranule::Utf8Plain { .. } | RawGranule::Utf8Dict { .. } => {
                        let Some(b) = raw.get_str_bytes(r) else {
                            return false;
                        };
                        let KeyValue::Utf8(ref target) = val else {
                            return false;
                        };
                        cmp_ord(b.cmp(target.as_bytes()), *op)
                    }
                    RawGranule::F64 { .. } => {
                        let Some(x) = raw.get_f64(r) else {
                            return false;
                        };
                        let KeyValue::F64(y) = val else {
                            return false;
                        };
                        cmp_ord(x.total_cmp(y), *op)
                    }
                    _ => {
                        let Some(x) = raw.get_i64(r) else {
                            return false;
                        };
                        let Some(y) = val.to_raw_i64() else {
                            return false;
                        };
                        cmp_ord(x.cmp(&y), *op)
                    }
                }
            };
            filter_rows(rows, &in_sel, check, &mut out);
            Ok(vec_to_sel(out, rows))
        }
        NativePred::Between {
            col,
            lo,
            hi,
            negated,
        } => {
            let raw = decode_col(part, cursors, *col, g, rows)?;
            let mut out = Vec::new();
            let check = |r: usize| -> bool {
                let inside = match raw {
                    RawGranule::Utf8Plain { .. } | RawGranule::Utf8Dict { .. } => {
                        let Some(b) = raw.get_str_bytes(r) else {
                            return false;
                        };
                        let (KeyValue::Utf8(l), KeyValue::Utf8(h)) = (lo, hi) else {
                            return false;
                        };
                        b >= l.as_bytes() && b <= h.as_bytes()
                    }
                    RawGranule::F64 { .. } => {
                        let Some(x) = raw.get_f64(r) else {
                            return false;
                        };
                        let (KeyValue::F64(l), KeyValue::F64(h)) = (lo, hi) else {
                            return false;
                        };
                        x >= *l && x <= *h
                    }
                    _ => {
                        let Some(x) = raw.get_i64(r) else {
                            return false;
                        };
                        let (Some(l), Some(h)) = (lo.to_raw_i64(), hi.to_raw_i64()) else {
                            return false;
                        };
                        x >= l && x <= h
                    }
                };
                inside != *negated
            };
            filter_rows(rows, &in_sel, check, &mut out);
            Ok(vec_to_sel(out, rows))
        }
        NativePred::InList { col, vals, negated } => {
            let raw = decode_col(part, cursors, *col, g, rows)?;
            let mut out = Vec::new();
            let check = |r: usize| -> bool {
                let matched = match raw {
                    RawGranule::Utf8Plain { .. } | RawGranule::Utf8Dict { .. } => {
                        let Some(b) = raw.get_str_bytes(r) else {
                            return false;
                        };
                        vals.iter()
                            .any(|v| matches!(v, KeyValue::Utf8(s) if s.as_bytes() == b))
                    }
                    RawGranule::F64 { .. } => {
                        let Some(x) = raw.get_f64(r) else {
                            return false;
                        };
                        vals.iter()
                            .any(|v| matches!(v, KeyValue::F64(y) if *y == x))
                    }
                    _ => {
                        let Some(x) = raw.get_i64(r) else {
                            return false;
                        };
                        vals.iter().any(|v| v.to_raw_i64() == Some(x))
                    }
                };
                matched != *negated
            };
            filter_rows(rows, &in_sel, check, &mut out);
            Ok(vec_to_sel(out, rows))
        }
        NativePred::IsNull { col, negated } => {
            let raw = decode_col(part, cursors, *col, g, rows)?;
            let mut out = Vec::new();
            filter_rows(rows, &in_sel, |r| raw.is_valid(r) == *negated, &mut out);
            Ok(vec_to_sel(out, rows))
        }
        NativePred::Like {
            col,
            pattern,
            negated,
        } => {
            // Fast pre-check on raw granule bytes BEFORE decoding 8,192 varint offsets:
            // Only run whole-granule scan when `in_sel` is dense (All or >= 25% of rows).
            // When `in_sel` is sparse (e.g. Q21/Q22 after `SearchPhrase <> ''`), scanning all
            // 750 KB of URL wastes time; checking only the selected rows directly is much faster!
            let sel_is_dense = match &in_sel {
                Selection::All => true,
                Selection::Rows(v) => v.len() * 4 >= rows,
                Selection::None => return Ok(Selection::None),
            };
            if sel_is_dense {
                if let LikePattern::Contains(needle) = pattern {
                    if !needle.is_empty() {
                        let cm = &part.meta().columns[*col];
                        if cm.col_type == ColType::Utf8
                            && cm.encoding == crate::format_v2::ColEncoding::Plain
                        {
                            if !cursors.contains_key(col) {
                                cursors.insert(*col, RawBlockCursor::open(part, *col)?);
                            }
                            let marks = part.marks(*col)?;
                            let cur = cursors.get_mut(col).unwrap();
                            let (st, en) = cur.load_granule(marks, g)?;
                            let finder = memmem::Finder::new(needle);
                            if finder.find(cur.slice(st, en)).is_none() {
                                if !*negated {
                                    return Ok(Selection::None);
                                } else if !cm.has_nulls {
                                    return Ok(in_sel);
                                }
                            }
                        }
                    }
                }
            }
            let raw = decode_col(part, cursors, *col, g, rows)?;
            let mut out = Vec::new();
            match pattern {
                LikePattern::Contains(needle) => {
                    let finder = memmem::Finder::new(needle);
                    let sel_slice = match &in_sel {
                        Selection::All => None,
                        Selection::Rows(v) => Some(v.as_slice()),
                        Selection::None => return Ok(Selection::None),
                    };
                    raw.filter_substring_simd(&finder, needle.len(), *negated, sel_slice, &mut out);
                }
                LikePattern::Prefix(pfx) => {
                    filter_rows(
                        rows,
                        &in_sel,
                        |r| {
                            raw.get_str_bytes(r)
                                .is_some_and(|b| b.starts_with(pfx) != *negated)
                        },
                        &mut out,
                    );
                }
                LikePattern::Suffix(sfx) => {
                    filter_rows(
                        rows,
                        &in_sel,
                        |r| {
                            raw.get_str_bytes(r)
                                .is_some_and(|b| b.ends_with(sfx) != *negated)
                        },
                        &mut out,
                    );
                }
                LikePattern::Exact(ex) => {
                    filter_rows(
                        rows,
                        &in_sel,
                        |r| {
                            raw.get_str_bytes(r)
                                .is_some_and(|b| (b == ex.as_slice()) != *negated)
                        },
                        &mut out,
                    );
                }
            }
            Ok(vec_to_sel(out, rows))
        }
    }
}

pub(crate) fn decode_col<'a>(
    part: &PartReader,
    cursors: &'a mut BTreeMap<usize, RawBlockCursor>,
    col: usize,
    g: usize,
    rows: usize,
) -> Result<RawGranule<'a>, String> {
    if !cursors.contains_key(&col) {
        cursors.insert(col, RawBlockCursor::open(part, col)?);
    }
    let marks = part.marks(col)?;
    let cm = &part.meta().columns[col];
    let dict = part.dict(col)?.cloned();
    let cur = cursors.get_mut(&col).unwrap();
    let (st, en) = cur.load_granule(marks, g)?;
    if cm.col_type == ColType::Utf8 && cm.encoding == crate::format_v2::ColEncoding::Plain {
        cur.prepare_utf8_offsets(st, en, rows)?;
    }
    let slice = cur.slice(st, en);
    RawGranule::decode_with_offsets(
        cm.col_type,
        cm.encoding,
        dict,
        rows,
        slice,
        cur.utf8_offsets(),
        cur.utf8_data_rel(),
    )
}

#[inline]
fn cmp_ord(ord: std::cmp::Ordering, op: CmpOp) -> bool {
    use std::cmp::Ordering::*;
    match op {
        CmpOp::Eq => ord == Equal,
        CmpOp::Neq => ord != Equal,
        CmpOp::Lt => ord == Less,
        CmpOp::LtEq => ord != Greater,
        CmpOp::Gt => ord == Greater,
        CmpOp::GtEq => ord != Less,
    }
}

macro_rules! impl_filter_fixed_slice {
    ($fn_name:ident, $count_name:ident, $ty:ty, $width:expr) => {
        #[inline]
        fn $fn_name(bytes: &[u8], op: CmpOp, y: $ty, in_sel: &Selection, out: &mut Vec<u16>) {
            match in_sel {
                Selection::All => match op {
                    CmpOp::Eq => {
                        for (r, c) in bytes.chunks_exact($width).enumerate() {
                            if <$ty>::from_le_bytes(c.try_into().unwrap()) == y {
                                out.push(r as u16);
                            }
                        }
                    }
                    CmpOp::Neq => {
                        for (r, c) in bytes.chunks_exact($width).enumerate() {
                            if <$ty>::from_le_bytes(c.try_into().unwrap()) != y {
                                out.push(r as u16);
                            }
                        }
                    }
                    CmpOp::Lt => {
                        for (r, c) in bytes.chunks_exact($width).enumerate() {
                            if <$ty>::from_le_bytes(c.try_into().unwrap()) < y {
                                out.push(r as u16);
                            }
                        }
                    }
                    CmpOp::LtEq => {
                        for (r, c) in bytes.chunks_exact($width).enumerate() {
                            if <$ty>::from_le_bytes(c.try_into().unwrap()) <= y {
                                out.push(r as u16);
                            }
                        }
                    }
                    CmpOp::Gt => {
                        for (r, c) in bytes.chunks_exact($width).enumerate() {
                            if <$ty>::from_le_bytes(c.try_into().unwrap()) > y {
                                out.push(r as u16);
                            }
                        }
                    }
                    CmpOp::GtEq => {
                        for (r, c) in bytes.chunks_exact($width).enumerate() {
                            if <$ty>::from_le_bytes(c.try_into().unwrap()) >= y {
                                out.push(r as u16);
                            }
                        }
                    }
                },
                Selection::Rows(sel) => match op {
                    CmpOp::Eq => {
                        for &r in sel {
                            let o = (r as usize) * $width;
                            if <$ty>::from_le_bytes(bytes[o..o + $width].try_into().unwrap()) == y {
                                out.push(r);
                            }
                        }
                    }
                    CmpOp::Neq => {
                        for &r in sel {
                            let o = (r as usize) * $width;
                            if <$ty>::from_le_bytes(bytes[o..o + $width].try_into().unwrap()) != y {
                                out.push(r);
                            }
                        }
                    }
                    CmpOp::Lt => {
                        for &r in sel {
                            let o = (r as usize) * $width;
                            if <$ty>::from_le_bytes(bytes[o..o + $width].try_into().unwrap()) < y {
                                out.push(r);
                            }
                        }
                    }
                    CmpOp::LtEq => {
                        for &r in sel {
                            let o = (r as usize) * $width;
                            if <$ty>::from_le_bytes(bytes[o..o + $width].try_into().unwrap()) <= y {
                                out.push(r);
                            }
                        }
                    }
                    CmpOp::Gt => {
                        for &r in sel {
                            let o = (r as usize) * $width;
                            if <$ty>::from_le_bytes(bytes[o..o + $width].try_into().unwrap()) > y {
                                out.push(r);
                            }
                        }
                    }
                    CmpOp::GtEq => {
                        for &r in sel {
                            let o = (r as usize) * $width;
                            if <$ty>::from_le_bytes(bytes[o..o + $width].try_into().unwrap()) >= y {
                                out.push(r);
                            }
                        }
                    }
                },
                Selection::None => {}
            }
        }

        #[inline]
        fn $count_name(bytes: &[u8], op: CmpOp, y: $ty) -> u64 {
            let mut cnt = 0u64;
            match op {
                CmpOp::Eq => {
                    for c in bytes.chunks_exact($width) {
                        cnt += u64::from(<$ty>::from_le_bytes(c.try_into().unwrap()) == y);
                    }
                }
                CmpOp::Neq => {
                    for c in bytes.chunks_exact($width) {
                        cnt += u64::from(<$ty>::from_le_bytes(c.try_into().unwrap()) != y);
                    }
                }
                CmpOp::Lt => {
                    for c in bytes.chunks_exact($width) {
                        cnt += u64::from(<$ty>::from_le_bytes(c.try_into().unwrap()) < y);
                    }
                }
                CmpOp::LtEq => {
                    for c in bytes.chunks_exact($width) {
                        cnt += u64::from(<$ty>::from_le_bytes(c.try_into().unwrap()) <= y);
                    }
                }
                CmpOp::Gt => {
                    for c in bytes.chunks_exact($width) {
                        cnt += u64::from(<$ty>::from_le_bytes(c.try_into().unwrap()) > y);
                    }
                }
                CmpOp::GtEq => {
                    for c in bytes.chunks_exact($width) {
                        cnt += u64::from(<$ty>::from_le_bytes(c.try_into().unwrap()) >= y);
                    }
                }
            }
            cnt
        }
    };
}

impl_filter_fixed_slice!(filter_i16_slice, count_i16_slice, i16, 2);
impl_filter_fixed_slice!(filter_i32_slice, count_i32_slice, i32, 4);
impl_filter_fixed_slice!(filter_i64_slice, count_i64_slice, i64, 8);

/// Zero-allocation direct slice counter for `SELECT COUNT(*) WHERE col <op> val` (`Q01` etc.).
/// Returns `Ok(Some(count))` when handled by a direct null-free fixed-width loop.
pub(crate) fn try_count_single_pred_on_granule(
    part: &PartReader,
    cursors: &mut BTreeMap<usize, RawBlockCursor>,
    g: usize,
    rows: usize,
    pred: &NativePred,
) -> Result<Option<u64>, String> {
    let NativePred::Cmp { col, op, val } = pred else {
        return Ok(None);
    };
    let cm = &part.meta().columns[*col];
    if cm.has_nulls || !cm.col_type.is_fixed_width() || cm.col_type == ColType::F64 {
        return Ok(None);
    }
    let Some(yv) = val.to_raw_i64() else {
        return Ok(None);
    };
    let raw = decode_col(part, cursors, *col, g, rows)?;
    let cnt = match raw {
        RawGranule::I16 {
            valid: None, bytes, ..
        } => {
            let y = yv as i16;
            if y as i64 != yv {
                return Ok(None);
            }
            count_i16_slice(bytes, *op, y)
        }
        RawGranule::I32 {
            valid: None, bytes, ..
        }
        | RawGranule::Date32 {
            valid: None, bytes, ..
        } => {
            let y = yv as i32;
            if y as i64 != yv {
                return Ok(None);
            }
            count_i32_slice(bytes, *op, y)
        }
        RawGranule::I64 {
            valid: None, bytes, ..
        }
        | RawGranule::TsMicro {
            valid: None, bytes, ..
        } => count_i64_slice(bytes, *op, yv),
        _ => return Ok(None),
    };
    Ok(Some(cnt))
}

#[inline]
fn filter_rows(rows: usize, in_sel: &Selection, check: impl Fn(usize) -> bool, out: &mut Vec<u16>) {
    match in_sel {
        Selection::All => {
            for r in 0..rows {
                if check(r) {
                    out.push(r as u16);
                }
            }
        }
        Selection::Rows(sel) => {
            for &r in sel {
                if check(r as usize) {
                    out.push(r);
                }
            }
        }
        Selection::None => {}
    }
}

#[inline]
fn vec_to_sel(v: Vec<u16>, rows: usize) -> Selection {
    if v.is_empty() {
        Selection::None
    } else if v.len() == rows {
        Selection::All
    } else {
        Selection::Rows(v)
    }
}

fn union_selection(a: Selection, b: Selection) -> Selection {
    match (a, b) {
        (Selection::All, _) | (_, Selection::All) => Selection::All,
        (Selection::None, x) | (x, Selection::None) => x,
        (Selection::Rows(va), Selection::Rows(vb)) => {
            let mut out = Vec::with_capacity(va.len() + vb.len());
            let (mut i, mut j) = (0, 0);
            while i < va.len() && j < vb.len() {
                if va[i] < vb[j] {
                    out.push(va[i]);
                    i += 1;
                } else if vb[j] < va[i] {
                    out.push(vb[j]);
                    j += 1;
                } else {
                    out.push(va[i]);
                    i += 1;
                    j += 1;
                }
            }
            out.extend_from_slice(&va[i..]);
            out.extend_from_slice(&vb[j..]);
            Selection::Rows(out)
        }
    }
}

fn subtract_selection(base: Selection, sub: Selection, rows: usize) -> Selection {
    match (base, sub) {
        (Selection::None, _) | (_, Selection::All) => Selection::None,
        (b, Selection::None) => b,
        (Selection::All, Selection::Rows(sub_v)) => {
            let mut out = Vec::with_capacity(rows.saturating_sub(sub_v.len()));
            let mut si = 0;
            for r in 0..rows as u16 {
                while si < sub_v.len() && sub_v[si] < r {
                    si += 1;
                }
                if si < sub_v.len() && sub_v[si] == r {
                    continue;
                }
                out.push(r);
            }
            vec_to_sel(out, rows)
        }
        (Selection::Rows(base_v), Selection::Rows(sub_v)) => {
            let mut out = Vec::with_capacity(base_v.len());
            let mut si = 0;
            for r in base_v {
                while si < sub_v.len() && sub_v[si] < r {
                    si += 1;
                }
                if si < sub_v.len() && sub_v[si] == r {
                    continue;
                }
                out.push(r);
            }
            vec_to_sel(out, rows)
        }
    }
}
