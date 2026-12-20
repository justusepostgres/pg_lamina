//! Pure-Rust zone-map pruning predicates, selection vectors, and slice filter/count kernels.

use std::cmp::Ordering;

use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use vstd::utf8::encode_utf8;

#[cfg(verus_keep_ghost)]
use crate::index::{
    lemma_bytes_cmp_total_order, lemma_count_nulls_has_some, lemma_f64_pg_cmp_laws,
    lemma_f64_total_cmp_laws, spec_bytes_cmp, spec_f64_is_nan, spec_f64_pg_cmp_bits,
    spec_f64_pg_eq_bits, spec_f64_total_cmp_bits, spec_fixed_zm_covers_f64,
    spec_fixed_zm_covers_i64, spec_kv_bits_to_raw_i64, spec_string_zm_covers,
};
use crate::{
    format::ColType,
    index::{
        bytes_cmp, f64_is_nan_bits, kv_bits_to_raw_i64, ColumnZoneMaps, FixedZoneMap, KeyValue,
        KeyValueBits, StringZoneMap,
    },
};

verus! {

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    Neq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

/// Selection vector for a single 8,192-row granule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Selection {
    All,
    None,
    Rows(Vec<u16>),
}

impl Selection {
    pub fn is_empty(&self) -> bool {
        match self {
            Self::None => true,
            Self::Rows(v) => v.is_empty(),
            Self::All => false,
        }
    }

    pub fn count(&self, granule_rows: usize) -> usize {
        match self {
            Self::All => granule_rows,
            Self::None => 0,
            Self::Rows(v) => v.len(),
        }
    }
}

#[inline]
pub fn fixed_zm_may_match_neq_i64(
    v: &[FixedZoneMap],
    g: usize,
    x: i64,
    g_rows: usize,
) -> (res: bool)
    ensures
        g >= v@.len() ==> res,
        forall|rows: Seq<Option<i64>>, i: int|
            g < v@.len()
                && rows.len() == g_rows
                && spec_fixed_zm_covers_i64(v@[g as int], rows)
                && 0 <= i < rows.len()
                && (#[trigger] rows[i]) is Some
                && rows[i]->0 != x
                ==> res,
{
    if g >= v.len() {
        return true;
    }
    let e = v[g];
    if (e.null_count as usize) >= g_rows {
        proof {
            assert forall|rows: Seq<Option<i64>>, i: int|
                rows.len() == g_rows
                    && spec_fixed_zm_covers_i64(e, rows)
                    && 0 <= i < rows.len()
                    && (#[trigger] rows[i]) is Some
                    implies false by {
                lemma_count_nulls_has_some(rows, i);
            };
        }
        return false;
    }
    !(e.min_i64() == x && e.max_i64() == x)
}

#[inline]
pub fn fixed_zm_may_match_neq_f64_bits(
    v: &[FixedZoneMap],
    g: usize,
    xb: u64,
    g_rows: usize,
) -> (res: bool)
    ensures
        g >= v@.len() ==> res,
        forall|rows: Seq<Option<u64>>, i: int|
            g < v@.len()
                && rows.len() == g_rows
                && spec_fixed_zm_covers_f64(v@[g as int], rows)
                && 0 <= i < rows.len()
                && (#[trigger] rows[i]) is Some
                && (rows[i]->0 != xb || !spec_f64_pg_eq_bits(rows[i]->0, xb))
                ==> res,
{
    if g >= v.len() {
        return true;
    }
    let e = v[g];
    if (e.null_count as usize) >= g_rows {
        proof {
            assert forall|rows: Seq<Option<u64>>, i: int|
                rows.len() == g_rows
                    && spec_fixed_zm_covers_f64(e, rows)
                    && 0 <= i < rows.len()
                    && (#[trigger] rows[i]) is Some
                    implies false by {
                lemma_count_nulls_has_some(rows, i);
            };
        }
        return false;
    }
    if e.f64_has_nan() || f64_is_nan_bits(xb) {
        return true;
    }
    let mn = e.min_f64_bits();
    let mx = e.max_f64_bits();
    let res = !(mn == xb && mx == xb);
    proof {
        if !res {
            assert forall|rows: Seq<Option<u64>>, i: int|
                rows.len() == g_rows
                    && spec_fixed_zm_covers_f64(e, rows)
                    && 0 <= i < rows.len()
                    && (#[trigger] rows[i]) is Some
                    implies (rows[i]->0 == xb && spec_f64_pg_eq_bits(rows[i]->0, xb)) by {
                let r = rows[i]->0;
                lemma_f64_total_cmp_laws(r, xb, xb);
                lemma_f64_pg_cmp_laws(r, xb, xb);
            };
        }
    }
    res
}

#[inline]
pub fn string_zm_may_match_neq_bytes(
    v: &[StringZoneMap],
    g: usize,
    b: &[u8],
    g_rows: usize,
) -> (res: bool)
    ensures
        g >= v@.len() ==> res,
        forall|rows: Seq<Option<Seq<u8>>>, i: int|
            g < v@.len()
                && rows.len() == g_rows
                && spec_string_zm_covers(v@[g as int], rows)
                && 0 <= i < rows.len()
                && (#[trigger] rows[i]) is Some
                && !(rows[i]->0 =~= b@)
                ==> res,
{
    if g >= v.len() {
        return true;
    }
    let e = v[g];
    if (e.null_count as usize) >= g_rows {
        proof {
            assert forall|rows: Seq<Option<Seq<u8>>>, i: int|
                rows.len() == g_rows
                    && spec_string_zm_covers(e, rows)
                    && 0 <= i < rows.len()
                    && (#[trigger] rows[i]) is Some
                    implies false by {
                lemma_count_nulls_has_some(rows, i);
            };
        }
        return false;
    }
    if let Some(max_b) = e.max_bytes() {
        if matches!(bytes_cmp(e.min_bytes(), b), Ordering::Equal)
            && matches!(bytes_cmp(max_b, b), Ordering::Equal)
        {
            proof {
                assert forall|rows: Seq<Option<Seq<u8>>>, i: int|
                    rows.len() == g_rows
                        && spec_string_zm_covers(e, rows)
                        && 0 <= i < rows.len()
                        && (#[trigger] rows[i]) is Some
                        implies (rows[i]->0 =~= b@) by {
                    let s = rows[i]->0;
                    lemma_bytes_cmp_total_order(e.spec_min_bytes(), b@, s);
                    lemma_bytes_cmp_total_order(b@, s, max_b@);
                    lemma_bytes_cmp_total_order(s, max_b@, b@);
                    lemma_bytes_cmp_total_order(s, b@, s);
                };
            }
            return false;
        }
    }
    true
}

pub fn may_match_neq_bits(
    zm: &ColumnZoneMaps,
    ct: ColType,
    g: usize,
    val: &KeyValueBits,
    g_rows: usize,
) -> (res: bool)
    ensures
        match zm {
            ColumnZoneMaps::Fixed(v) => g >= v@.len() ==> res,
            ColumnZoneMaps::Utf8(v) => g >= v@.len() ==> res,
        },
        match (zm, ct, *val) {
            (ColumnZoneMaps::Fixed(_), ColType::F64, KeyValueBits::F64Bits(xb)) => (
                forall|rows: Seq<Option<u64>>, i: int|
                    g < zm->Fixed_0@.len()
                        && rows.len() == g_rows
                        && spec_fixed_zm_covers_f64(zm->Fixed_0@[g as int], rows)
                        && 0 <= i < rows.len()
                        && (#[trigger] rows[i]) is Some
                        && (rows[i]->0 != xb || !spec_f64_pg_eq_bits(rows[i]->0, xb))
                        ==> res
            ),
            (ColumnZoneMaps::Fixed(_), ColType::F64, _) => true,
            (ColumnZoneMaps::Fixed(_), _, _) => match spec_kv_bits_to_raw_i64(*val) {
                Some(xi) => (
                    forall|rows: Seq<Option<i64>>, i: int|
                        g < zm->Fixed_0@.len()
                            && rows.len() == g_rows
                            && spec_fixed_zm_covers_i64(zm->Fixed_0@[g as int], rows)
                            && 0 <= i < rows.len()
                            && (#[trigger] rows[i]) is Some
                            && rows[i]->0 != xi
                            ==> res
                ),
                None => true,
            },
            (ColumnZoneMaps::Utf8(_), _, KeyValueBits::Utf8(s)) => (
                forall|rows: Seq<Option<Seq<u8>>>, i: int|
                    g < zm->Utf8_0@.len()
                        && rows.len() == g_rows
                        && spec_string_zm_covers(zm->Utf8_0@[g as int], rows)
                        && 0 <= i < rows.len()
                        && (#[trigger] rows[i]) is Some
                        && !(rows[i]->0 =~= encode_utf8(s@))
                        ==> res
            ),
            _ => true,
        },
{
    match (zm, val) {
        (ColumnZoneMaps::Fixed(v), _) => {
            if matches!(ct, ColType::F64) {
                if let KeyValueBits::F64Bits(x) = val {
                    return fixed_zm_may_match_neq_f64_bits(v.as_slice(), g, *x, g_rows);
                }
            } else if let Some(x) = kv_bits_to_raw_i64(val) {
                return fixed_zm_may_match_neq_i64(v.as_slice(), g, x, g_rows);
            }
            true
        }
        (ColumnZoneMaps::Utf8(v), KeyValueBits::Utf8(s)) => {
            string_zm_may_match_neq_bytes(v.as_slice(), g, s.as_str().as_bytes(), g_rows)
        }
        _ => true,
    }
}

pub open spec fn spec_cmp_ord(ord: Ordering, op: CmpOp) -> bool {
    match op {
        CmpOp::Eq => ord == Ordering::Equal,
        CmpOp::Neq => ord != Ordering::Equal,
        CmpOp::Lt => ord == Ordering::Less,
        CmpOp::LtEq => ord != Ordering::Greater,
        CmpOp::Gt => ord == Ordering::Greater,
        CmpOp::GtEq => ord != Ordering::Less,
    }
}

#[inline]
pub fn cmp_ord(ord: Ordering, op: CmpOp) -> (res: bool)
    ensures
        res == spec_cmp_ord(ord, op),
{
    match op {
        CmpOp::Eq => matches!(ord, Ordering::Equal),
        CmpOp::Neq => !matches!(ord, Ordering::Equal),
        CmpOp::Lt => matches!(ord, Ordering::Less),
        CmpOp::LtEq => !matches!(ord, Ordering::Greater),
        CmpOp::Gt => matches!(ord, Ordering::Greater),
        CmpOp::GtEq => !matches!(ord, Ordering::Less),
    }
}

#[inline]
pub fn may_match_cmp_bits(
    zm: &ColumnZoneMaps,
    ct: ColType,
    g: usize,
    op: CmpOp,
    val: &KeyValueBits,
    g_rows: usize,
) -> (res: bool)
    ensures
        match zm {
            ColumnZoneMaps::Fixed(v) => g >= v@.len() ==> res,
            ColumnZoneMaps::Utf8(v) => g >= v@.len() ==> res,
        },
        match (zm, ct, *val) {
            (ColumnZoneMaps::Fixed(_), ColType::F64, KeyValueBits::F64Bits(xb)) => (
                forall|rows: Seq<Option<u64>>, i: int|
                    g < zm->Fixed_0@.len()
                        && rows.len() == g_rows
                        && spec_fixed_zm_covers_f64(zm->Fixed_0@[g as int], rows)
                        && 0 <= i < rows.len()
                        && (#[trigger] rows[i]) is Some
                        && (spec_cmp_ord(spec_f64_pg_cmp_bits(rows[i]->0, xb), op)
                            || spec_cmp_ord(spec_f64_total_cmp_bits(rows[i]->0, xb), op))
                        ==> res
            ),
            (ColumnZoneMaps::Fixed(_), ColType::F64, _) => true,
            (ColumnZoneMaps::Fixed(_), _, _) => match spec_kv_bits_to_raw_i64(*val) {
                Some(xi) => (
                    forall|rows: Seq<Option<i64>>, i: int|
                        g < zm->Fixed_0@.len()
                            && rows.len() == g_rows
                            && spec_fixed_zm_covers_i64(zm->Fixed_0@[g as int], rows)
                            && 0 <= i < rows.len()
                            && (#[trigger] rows[i]) is Some
                            && match op {
                                CmpOp::Eq => rows[i]->0 == xi,
                                CmpOp::Neq => rows[i]->0 != xi,
                                CmpOp::Lt => rows[i]->0 < xi,
                                CmpOp::LtEq => rows[i]->0 <= xi,
                                CmpOp::Gt => rows[i]->0 > xi,
                                CmpOp::GtEq => rows[i]->0 >= xi,
                            }
                            ==> res
                ),
                None => true,
            },
            (ColumnZoneMaps::Utf8(_), _, KeyValueBits::Utf8(s)) => (
                forall|rows: Seq<Option<Seq<u8>>>, i: int|
                    g < zm->Utf8_0@.len()
                        && rows.len() == g_rows
                        && spec_string_zm_covers(zm->Utf8_0@[g as int], rows)
                        && 0 <= i < rows.len()
                        && (#[trigger] rows[i]) is Some
                        && spec_cmp_ord(spec_bytes_cmp(rows[i]->0, encode_utf8(s@)), op)
                        ==> res
            ),
            _ => true,
        },
{
    match op {
        CmpOp::Eq => {
            let res = zm.may_match_eq_bits(ct, g, val, g_rows);
            proof {
                if let (ColumnZoneMaps::Fixed(_), ColType::F64, KeyValueBits::F64Bits(xb)) = (zm, ct, val) {
                    let xb = *xb;
                    assert forall|rows: Seq<Option<u64>>, i: int|
                        g < zm->Fixed_0@.len()
                            && rows.len() == g_rows
                            && spec_fixed_zm_covers_f64(zm->Fixed_0@[g as int], rows)
                            && 0 <= i < rows.len()
                            && (#[trigger] rows[i]) is Some
                            && (spec_cmp_ord(spec_f64_pg_cmp_bits(rows[i]->0, xb), op)
                                || spec_cmp_ord(spec_f64_total_cmp_bits(rows[i]->0, xb), op))
                            implies res by {
                        let r = rows[i]->0;
                        lemma_f64_total_cmp_laws(r, xb, r);
                        lemma_f64_pg_cmp_laws(r, xb, r);
                    };
                }
                if let (ColumnZoneMaps::Utf8(_), KeyValueBits::Utf8(s)) = (zm, val) {
                    assert forall|rows: Seq<Option<Seq<u8>>>, i: int|
                        g < zm->Utf8_0@.len()
                            && rows.len() == g_rows
                            && spec_string_zm_covers(zm->Utf8_0@[g as int], rows)
                            && 0 <= i < rows.len()
                            && (#[trigger] rows[i]) is Some
                            && spec_cmp_ord(spec_bytes_cmp(rows[i]->0, encode_utf8(s@)), op)
                            implies res by {
                        lemma_bytes_cmp_total_order(rows[i]->0, encode_utf8(s@), rows[i]->0);
                        assert(rows[i] == Some(encode_utf8(s@)));
                    };
                }
            }
            res
        }
        CmpOp::Gt => zm.may_match_range_bits(ct, g, Some((val, false)), None, g_rows),
        CmpOp::GtEq => zm.may_match_range_bits(ct, g, Some((val, true)), None, g_rows),
        CmpOp::Lt => zm.may_match_range_bits(ct, g, None, Some((val, false)), g_rows),
        CmpOp::LtEq => zm.may_match_range_bits(ct, g, None, Some((val, true)), g_rows),
        CmpOp::Neq => {
            let res = may_match_neq_bits(zm, ct, g, val, g_rows);
            proof {
                if let (ColumnZoneMaps::Fixed(_), ColType::F64, KeyValueBits::F64Bits(xb)) = (zm, ct, val) {
                    let xb = *xb;
                    assert forall|rows: Seq<Option<u64>>, i: int|
                        g < zm->Fixed_0@.len()
                            && rows.len() == g_rows
                            && spec_fixed_zm_covers_f64(zm->Fixed_0@[g as int], rows)
                            && 0 <= i < rows.len()
                            && (#[trigger] rows[i]) is Some
                            && (spec_cmp_ord(spec_f64_pg_cmp_bits(rows[i]->0, xb), op)
                                || spec_cmp_ord(spec_f64_total_cmp_bits(rows[i]->0, xb), op))
                            implies res by {
                        let r = rows[i]->0;
                        lemma_f64_total_cmp_laws(r, xb, r);
                        lemma_f64_pg_cmp_laws(r, xb, r);
                    };
                }
                if let (ColumnZoneMaps::Utf8(_), KeyValueBits::Utf8(s)) = (zm, val) {
                    assert forall|rows: Seq<Option<Seq<u8>>>, i: int|
                        g < zm->Utf8_0@.len()
                            && rows.len() == g_rows
                            && spec_string_zm_covers(zm->Utf8_0@[g as int], rows)
                            && 0 <= i < rows.len()
                            && (#[trigger] rows[i]) is Some
                            && spec_cmp_ord(spec_bytes_cmp(rows[i]->0, encode_utf8(s@)), op)
                            implies res by {
                        lemma_bytes_cmp_total_order(rows[i]->0, encode_utf8(s@), rows[i]->0);
                    };
                }
            }
            res
        }
    }
}

} // verus!

pub fn may_match_neq(
    zm: &ColumnZoneMaps,
    ct: ColType,
    g: usize,
    val: &KeyValue,
    g_rows: usize,
) -> bool {
    match (zm, val) {
        (ColumnZoneMaps::Fixed(v), _) => {
            if ct == ColType::F64 {
                if let KeyValue::F64(x) = val {
                    return fixed_zm_may_match_neq_f64_bits(v, g, x.to_bits(), g_rows);
                }
            } else if let Some(x) = val.to_raw_i64() {
                return fixed_zm_may_match_neq_i64(v, g, x, g_rows);
            }
            true
        }
        (ColumnZoneMaps::Utf8(v), KeyValue::Utf8(s)) => {
            string_zm_may_match_neq_bytes(v, g, s.as_bytes(), g_rows)
        }
        _ => true,
    }
}

#[inline]
pub fn may_match_cmp(
    zm: &ColumnZoneMaps,
    ct: ColType,
    g: usize,
    op: CmpOp,
    val: &KeyValue,
    g_rows: usize,
) -> bool {
    match op {
        CmpOp::Eq => zm.may_match_eq(ct, g, val, g_rows),
        CmpOp::Gt => zm.may_match_range(ct, g, Some((val, false)), None, g_rows),
        CmpOp::GtEq => zm.may_match_range(ct, g, Some((val, true)), None, g_rows),
        CmpOp::Lt => zm.may_match_range(ct, g, None, Some((val, false)), g_rows),
        CmpOp::LtEq => zm.may_match_range(ct, g, None, Some((val, true)), g_rows),
        CmpOp::Neq => may_match_neq(zm, ct, g, val, g_rows),
    }
}

macro_rules! impl_filter_fixed_slice {
    ($fn_name:ident, $count_name:ident, $ty:ty, $width:expr) => {
        #[inline]
        pub fn $fn_name(bytes: &[u8], op: CmpOp, y: $ty, in_sel: &Selection, out: &mut Vec<u16>) {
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
        pub fn $count_name(bytes: &[u8], op: CmpOp, y: $ty) -> u64 {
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

#[inline]
pub fn filter_rows(
    rows: usize,
    in_sel: &Selection,
    check: impl Fn(usize) -> bool,
    out: &mut Vec<u16>,
) {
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
pub fn vec_to_sel(v: Vec<u16>, rows: usize) -> Selection {
    if v.is_empty() {
        Selection::None
    } else if v.len() == rows {
        Selection::All
    } else {
        Selection::Rows(v)
    }
}

pub fn union_selection(a: Selection, b: Selection) -> Selection {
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

pub fn subtract_selection(base: Selection, sub: Selection, rows: usize) -> Selection {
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
