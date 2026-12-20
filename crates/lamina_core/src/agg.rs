//! Pure-Rust aggregation state, zone-map fast-path accumulators, UTF-8 char counting,
//! and generic RLE run collapsing (`RleRun`).

#[cfg_attr(not(verus_keep_ghost), allow(unused_imports))]
use std::cmp::Ordering;

use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use vstd::std_specs::cmp::PartialEqSpec;

#[cfg(verus_keep_ghost)]
use vstd::utf8::{
    decode_utf8, is_char_boundary, is_char_boundary_iff_not_is_continuation_byte,
    is_continuation_byte, is_leading_byte_width_1, is_leading_byte_width_2,
    is_leading_byte_width_3, is_leading_byte_width_4, length_of_first_scalar, pop_first_scalar,
    take_first_scalar, utf8_byte_ranges_bitwise, valid_utf8,
};

#[cfg(verus_keep_ghost)]
use crate::index::{
    lemma_bytes_cmp_total_order, lemma_f64_pg_cmp_laws, spec_bytes_cmp, spec_count_nulls,
    spec_f64_is_nan, spec_f64_pg_cmp_bits, spec_pg_f64_max_bits, spec_pg_f64_min_bits,
};
#[cfg(verus_keep_ghost)]
use crate::writer_core::{
    lemma_non_null_plus_null_eq_len, lemma_seq_f64_invariants, lemma_seq_i64_bounds,
    spec_seq_has_nan, spec_seq_has_non_nan, spec_seq_max_i64, spec_seq_max_non_nan_total_bits,
    spec_seq_min_i64, spec_seq_min_non_nan_total_bits, spec_seq_non_null_count,
    spec_seq_pg_max_f64_bits, spec_seq_pg_min_f64_bits, spec_seq_sum_i128,
};
use crate::{
    format::ColType,
    index::{bytes_cmp, pg_f64_max_bits, pg_f64_min_bits, FixedZoneMap, CANONICAL_NAN_BITS},
};

verus! {

/// Pure Verus mirror of `format::granule_row_count` with full arithmetic specification.
pub open spec fn spec_granule_row_count(row_count: nat, granule_rows: nat, granule: nat) -> nat {
    if granule_rows == 0 || granule > row_count / granule_rows {
        0nat
    } else {
        let start = granule * granule_rows;
        let rem = (row_count - start) as nat;
        if rem < granule_rows {
            rem
        } else {
            granule_rows
        }
    }
}

pub open spec fn spec_granule_count(row_count: nat, granule_rows: nat) -> nat {
    if row_count == 0 || granule_rows == 0 {
        0nat
    } else {
        ((row_count + granule_rows - 1) as nat) / granule_rows
    }
}

pub open spec fn spec_sum_granule_rows(row_count: nat, granule_rows: nat, k: nat) -> nat
    decreases k,
{
    if k == 0 {
        0nat
    } else {
        spec_sum_granule_rows(row_count, granule_rows, (k - 1) as nat)
            + spec_granule_row_count(row_count, granule_rows, (k - 1) as nat)
    }
}

pub proof fn lemma_granule_row_count_prefix_sum(row_count: nat, granule_rows: nat, k: nat)
    requires
        granule_rows > 0,
        k <= spec_granule_count(row_count, granule_rows),
    ensures
        k * granule_rows <= row_count ==> spec_sum_granule_rows(row_count, granule_rows, k) == k * granule_rows,
        k == spec_granule_count(row_count, granule_rows) ==> spec_sum_granule_rows(row_count, granule_rows, k) == row_count,
    decreases k,
{
    if k == 0 {
        if row_count > 0 {
            assert(spec_granule_count(row_count, granule_rows) >= 1) by (nonlinear_arith)
                requires row_count > 0, granule_rows > 0;
        }
    } else {
        let g = (k - 1) as nat;
        let gc = spec_granule_count(row_count, granule_rows);
        assert(g < gc);
        assert(g * granule_rows < row_count) by (nonlinear_arith)
            requires
                g < gc,
                gc == ((row_count + granule_rows - 1) as nat) / granule_rows,
                row_count > 0,
                granule_rows > 0;
        lemma_granule_row_count_prefix_sum(row_count, granule_rows, g);
        assert(g <= row_count / granule_rows) by (nonlinear_arith)
            requires g * granule_rows < row_count, granule_rows > 0;
        assert(k * granule_rows == g * granule_rows + granule_rows) by (nonlinear_arith)
            requires k == g + 1;
        if k == gc {
            assert(row_count - g * granule_rows <= granule_rows) by (nonlinear_arith)
                requires
                    k == ((row_count + granule_rows - 1) as nat) / granule_rows,
                    g + 1 == k,
                    row_count > 0,
                    granule_rows > 0;
        } else {
            assert(k * granule_rows < row_count) by (nonlinear_arith)
                requires
                    k < ((row_count + granule_rows - 1) as nat) / granule_rows,
                    row_count > 0,
                    granule_rows > 0;
        }
    }
}

pub proof fn lemma_granule_row_count_sum(row_count: nat, granule_rows: nat)
    requires
        granule_rows > 0,
    ensures
        spec_sum_granule_rows(row_count, granule_rows, spec_granule_count(row_count, granule_rows)) == row_count,
{
    let gc = spec_granule_count(row_count, granule_rows);
    lemma_granule_row_count_prefix_sum(row_count, granule_rows, gc);
}

pub fn agg_granule_row_count(row_count: usize, granule_rows: usize, granule: usize) -> (res: usize)
    ensures
        res as nat == spec_granule_row_count(row_count as nat, granule_rows as nat, granule as nat),
        res <= granule_rows,
        res <= row_count,
{
    if granule_rows == 0 || granule > row_count / granule_rows {
        0
    } else {
        proof {
            assert(granule * granule_rows <= row_count) by (nonlinear_arith)
                requires
                    granule <= row_count / granule_rows,
                    granule_rows > 0;
        }
        let start = granule * granule_rows;
        let rem = row_count - start;
        if rem < granule_rows {
            rem
        } else {
            granule_rows
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColAggFixedBits {
    pub count: u64,
    pub sum_i128: i128,
    pub min_i64: Option<i64>,
    pub max_i64: Option<i64>,
    pub min_f64_bits: Option<u64>,
    pub max_f64_bits: Option<u64>,
    pub has_nan: bool,
}

impl ColAggFixedBits {
    pub fn new() -> (res: Self)
        ensures
            res.count == 0,
            res.sum_i128 == 0,
            res.min_i64 is None,
            res.max_i64 is None,
            res.min_f64_bits is None,
            res.max_f64_bits is None,
            !res.has_nan,
    {
        Self {
            count: 0,
            sum_i128: 0,
            min_i64: None,
            max_i64: None,
            min_f64_bits: None,
            max_f64_bits: None,
            has_nan: false,
        }
    }
}

pub open spec fn spec_opt_min_i64(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    match (a, b) {
        (None, y) => y,
        (x, None) => x,
        (Some(x), Some(y)) => Some(if x < y { x } else { y }),
    }
}

pub open spec fn spec_opt_max_i64(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    match (a, b) {
        (None, y) => y,
        (x, None) => x,
        (Some(x), Some(y)) => Some(if x > y { x } else { y }),
    }
}

pub open spec fn spec_opt_pg_min_f64_bits(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    match (a, b) {
        (None, y) => y,
        (x, None) => x,
        (Some(x), Some(y)) => Some(spec_pg_f64_min_bits(x, y)),
    }
}

pub open spec fn spec_opt_pg_max_f64_bits(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    match (a, b) {
        (None, y) => y,
        (x, None) => x,
        (Some(x), Some(y)) => Some(spec_pg_f64_max_bits(x, y)),
    }
}

pub fn accumulate_fixed_zone_map_int(
    st: &mut ColAggFixedBits,
    e: &FixedZoneMap,
    g_rows: usize,
)
    requires
        (old(st).count as int) + (g_rows as int) <= u64::MAX as int,
        i128::MIN <= (old(st).sum_i128 as int) + (e.spec_sum_i128() as int) <= i128::MAX,
    ensures
        (e.null_count as usize) >= g_rows ==> *final(st) == *old(st),
        (e.null_count as usize) < g_rows ==> (
            final(st).count == old(st).count + ((g_rows - e.null_count as usize) as u64)
            && final(st).sum_i128 == old(st).sum_i128 + e.spec_sum_i128()
            && final(st).min_i64 == spec_opt_min_i64(old(st).min_i64, Some(e.spec_min_i64()))
            && final(st).max_i64 == spec_opt_max_i64(old(st).max_i64, Some(e.spec_max_i64()))
        ),
{
    if (e.null_count as usize) >= g_rows {
        return;
    }
    let non_null = (g_rows - e.null_count as usize) as u64;
    st.count += non_null;
    let lo = e.min_i64();
    let hi = e.max_i64();
    st.min_i64 = Some(match st.min_i64 {
        None => lo,
        Some(cur) => if cur < lo { cur } else { lo },
    });
    st.max_i64 = Some(match st.max_i64 {
        None => hi,
        Some(cur) => if cur > hi { cur } else { hi },
    });
    st.sum_i128 += e.sum_i128();
}

pub fn accumulate_fixed_zone_map_f64_bits(
    st: &mut ColAggFixedBits,
    e: &FixedZoneMap,
    g_rows: usize,
)
    requires
        (old(st).count as int) + (g_rows as int) <= u64::MAX as int,
    ensures
        (e.null_count as usize) >= g_rows ==> *final(st) == *old(st),
        (e.null_count as usize) < g_rows ==> (
            final(st).count == old(st).count + ((g_rows - e.null_count as usize) as u64)
            && final(st).min_f64_bits == spec_opt_pg_min_f64_bits(old(st).min_f64_bits, Some(e.spec_min_f64_bits()))
            && final(st).max_f64_bits == spec_opt_pg_max_f64_bits(
                old(st).max_f64_bits,
                Some(if e.spec_f64_has_nan() { CANONICAL_NAN_BITS } else { e.spec_max_f64_bits() }),
            )
            && final(st).has_nan == (old(st).has_nan || e.spec_f64_has_nan())
        ),
{
    if (e.null_count as usize) >= g_rows {
        return;
    }
    let non_null = (g_rows - e.null_count as usize) as u64;
    st.count += non_null;
    let lo = e.min_f64_bits();
    let has_nan = e.f64_has_nan();
    let hi = if has_nan { CANONICAL_NAN_BITS } else { e.max_f64_bits() };
    st.min_f64_bits = Some(match st.min_f64_bits {
        None => lo,
        Some(cur) => pg_f64_min_bits(cur, lo),
    });
    st.max_f64_bits = Some(match st.max_f64_bits {
        None => hi,
        Some(cur) => pg_f64_max_bits(cur, hi),
    });
    st.has_nan = st.has_nan || has_nan;
}

// =========================================================================
// Writer-to-Reader Aggregate Equivalence Specs & Theorems (R2.4 / F10)
// =========================================================================

pub open spec fn spec_zm_matches_granule_int(e: FixedZoneMap, rows: Seq<Option<i64>>) -> bool {
    &&& rows.len() <= u32::MAX as int
    &&& e.null_count as nat == spec_count_nulls(rows)
    &&& e.spec_sum_i128() as int == spec_seq_sum_i128(rows)
    &&& e.spec_min_i64() == match spec_seq_min_i64(rows) { Some(v) => v, None => 0i64 }
    &&& e.spec_max_i64() == match spec_seq_max_i64(rows) { Some(v) => v, None => 0i64 }
}

pub open spec fn spec_zm_matches_granule_f64(e: FixedZoneMap, rows: Seq<Option<u64>>) -> bool {
    &&& rows.len() <= u32::MAX as int
    &&& e.null_count as nat == spec_count_nulls(rows)
    &&& e.spec_f64_has_nan() == spec_seq_has_nan(rows)
    &&& (spec_seq_has_nan(rows) ==> spec_f64_is_nan(e.spec_sum_f64_bits()))
    &&& (spec_seq_non_null_count(rows) > 0 ==> (
        (match spec_seq_pg_min_f64_bits(rows) {
            Some(pmn) => spec_f64_pg_cmp_bits(e.spec_min_f64_bits(), pmn) == Ordering::Equal,
            None => false,
        })
        && (match spec_seq_pg_max_f64_bits(rows) {
            Some(pmx) => spec_f64_pg_cmp_bits(
                if e.spec_f64_has_nan() { CANONICAL_NAN_BITS } else { e.spec_max_f64_bits() },
                pmx,
            ) == Ordering::Equal,
            None => false,
        })
    ))
}

pub open spec fn spec_scan_all_int(granules: Seq<Seq<Option<i64>>>) -> (nat, int, Option<i64>, Option<i64>)
    decreases granules.len(),
{
    if granules.len() == 0 {
        (0nat, 0int, None, None)
    } else {
        let prev = spec_scan_all_int(granules.drop_last());
        let last = granules.last();
        (
            prev.0 + spec_seq_non_null_count(last),
            prev.1 + spec_seq_sum_i128(last),
            spec_opt_min_i64(prev.2, spec_seq_min_i64(last)),
            spec_opt_max_i64(prev.3, spec_seq_max_i64(last)),
        )
    }
}

pub open spec fn spec_scan_all_f64(granules: Seq<Seq<Option<u64>>>) -> (nat, Option<u64>, Option<u64>, bool)
    decreases granules.len(),
{
    if granules.len() == 0 {
        (0nat, None, None, false)
    } else {
        let prev = spec_scan_all_f64(granules.drop_last());
        let last = granules.last();
        (
            prev.0 + spec_seq_non_null_count(last),
            spec_opt_pg_min_f64_bits(prev.1, spec_seq_pg_min_f64_bits(last)),
            spec_opt_pg_max_f64_bits(prev.2, spec_seq_pg_max_f64_bits(last)),
            prev.3 || spec_seq_has_nan(last),
        )
    }
}

pub open spec fn spec_acc_entries_int(
    entries: Seq<FixedZoneMap>,
    row_count: nat,
    granule_rows: nat,
) -> (nat, int, Option<i64>, Option<i64>)
    decreases entries.len(),
{
    if entries.len() == 0 {
        (0nat, 0int, None, None)
    } else {
        let prev = spec_acc_entries_int(entries.drop_last(), row_count, granule_rows);
        let g = (entries.len() - 1) as nat;
        let g_rows = spec_granule_row_count(row_count, granule_rows, g);
        let e = entries.last();
        if (e.null_count as nat) >= g_rows {
            prev
        } else {
            (
                prev.0 + (g_rows - e.null_count as nat) as nat,
                prev.1 + (e.spec_sum_i128() as int),
                spec_opt_min_i64(prev.2, Some(e.spec_min_i64())),
                spec_opt_max_i64(prev.3, Some(e.spec_max_i64())),
            )
        }
    }
}

pub open spec fn spec_acc_entries_f64(
    entries: Seq<FixedZoneMap>,
    row_count: nat,
    granule_rows: nat,
) -> (nat, Option<u64>, Option<u64>, bool)
    decreases entries.len(),
{
    if entries.len() == 0 {
        (0nat, None, None, false)
    } else {
        let prev = spec_acc_entries_f64(entries.drop_last(), row_count, granule_rows);
        let g = (entries.len() - 1) as nat;
        let g_rows = spec_granule_row_count(row_count, granule_rows, g);
        let e = entries.last();
        if (e.null_count as nat) >= g_rows {
            prev
        } else {
            let lo = e.spec_min_f64_bits();
            let hi = if e.spec_f64_has_nan() { CANONICAL_NAN_BITS } else { e.spec_max_f64_bits() };
            (
                prev.0 + (g_rows - e.null_count as nat) as nat,
                spec_opt_pg_min_f64_bits(prev.1, Some(lo)),
                spec_opt_pg_max_f64_bits(prev.2, Some(hi)),
                prev.3 || e.spec_f64_has_nan(),
            )
        }
    }
}

pub proof fn lemma_zero_non_null_sum_zero(rows: Seq<Option<i64>>)
    requires
        spec_seq_non_null_count(rows) == 0,
    ensures
        spec_seq_sum_i128(rows) == 0,
    decreases rows.len(),
{
    if rows.len() > 0 {
        lemma_zero_non_null_sum_zero(rows.drop_last());
    }
}

pub proof fn lemma_zm_int_matches_scan_single(
    e: FixedZoneMap,
    rows: Seq<Option<i64>>,
    prev: (nat, int, Option<i64>, Option<i64>),
)
    requires
        spec_zm_matches_granule_int(e, rows),
    ensures
        ({
            let g_rows = rows.len();
            let res = if (e.null_count as nat) >= g_rows {
                prev
            } else {
                (
                    prev.0 + (g_rows - e.null_count as nat) as nat,
                    prev.1 + (e.spec_sum_i128() as int),
                    spec_opt_min_i64(prev.2, Some(e.spec_min_i64())),
                    spec_opt_max_i64(prev.3, Some(e.spec_max_i64())),
                )
            };
            res == (
                prev.0 + spec_seq_non_null_count(rows),
                prev.1 + spec_seq_sum_i128(rows),
                spec_opt_min_i64(prev.2, spec_seq_min_i64(rows)),
                spec_opt_max_i64(prev.3, spec_seq_max_i64(rows)),
            )
        }),
{
    lemma_non_null_plus_null_eq_len(rows);
    lemma_seq_i64_bounds(rows);
    let g_rows = rows.len();
    if (e.null_count as nat) >= g_rows {
        assert(spec_seq_non_null_count(rows) == 0);
        lemma_zero_non_null_sum_zero(rows);
        assert(spec_seq_min_i64(rows) is None);
        assert(spec_seq_max_i64(rows) is None);
        assert(spec_seq_sum_i128(rows) == 0);
    } else {
        assert(spec_seq_non_null_count(rows) == (g_rows - e.null_count as nat) as nat);
        assert(spec_seq_non_null_count(rows) > 0);
        assert(Some(e.spec_min_i64()) == spec_seq_min_i64(rows));
        assert(Some(e.spec_max_i64()) == spec_seq_max_i64(rows));
    }
}

pub proof fn lemma_zm_int_matches_scan_multi(
    entries: Seq<FixedZoneMap>,
    granules: Seq<Seq<Option<i64>>>,
    row_count: nat,
    granule_rows: nat,
)
    requires
        entries.len() == granules.len(),
        forall|g: int| 0 <= g < entries.len() ==> (
            granules[g].len() == spec_granule_row_count(row_count, granule_rows, g as nat)
            && spec_zm_matches_granule_int(entries[g], granules[g])
        ),
    ensures
        spec_acc_entries_int(entries, row_count, granule_rows) == spec_scan_all_int(granules),
    decreases entries.len(),
{
    if entries.len() > 0 {
        let pe = entries.drop_last();
        let pg = granules.drop_last();
        lemma_zm_int_matches_scan_multi(pe, pg, row_count, granule_rows);
        let g = entries.len() - 1;
        lemma_zm_int_matches_scan_single(entries[g], granules[g], spec_scan_all_int(pg));
    }
}

pub open spec fn spec_opt_f64_pg_eq(a: Option<u64>, b: Option<u64>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(x), Some(y)) => spec_f64_pg_cmp_bits(x, y) == Ordering::Equal,
        _ => false,
    }
}

proof fn lemma_pg_f64_min_max_congruence(a1: u64, a2: u64, b1: u64, b2: u64)
    requires
        spec_f64_pg_cmp_bits(a1, a2) == Ordering::Equal,
        spec_f64_pg_cmp_bits(b1, b2) == Ordering::Equal,
    ensures
        spec_f64_pg_cmp_bits(spec_pg_f64_min_bits(a1, b1), spec_pg_f64_min_bits(a2, b2)) == Ordering::Equal,
        spec_f64_pg_cmp_bits(spec_pg_f64_max_bits(a1, b1), spec_pg_f64_max_bits(a2, b2)) == Ordering::Equal,
{
    lemma_f64_pg_cmp_laws(a1, a2, b1);
    lemma_f64_pg_cmp_laws(b1, b2, a2);
    lemma_f64_pg_cmp_laws(a1, b1, a2);
    lemma_f64_pg_cmp_laws(a2, b2, a1);
    lemma_f64_pg_cmp_laws(a2, b1, b2);
}

pub proof fn lemma_zm_f64_matches_scan_single(
    e: FixedZoneMap,
    rows: Seq<Option<u64>>,
    prev_zm: (nat, Option<u64>, Option<u64>, bool),
    prev_scan: (nat, Option<u64>, Option<u64>, bool),
)
    requires
        spec_zm_matches_granule_f64(e, rows),
        prev_zm.0 == prev_scan.0,
        spec_opt_f64_pg_eq(prev_zm.1, prev_scan.1),
        spec_opt_f64_pg_eq(prev_zm.2, prev_scan.2),
        prev_zm.3 == prev_scan.3,
    ensures
        ({
            let g_rows = rows.len();
            let res_zm = if (e.null_count as nat) >= g_rows {
                prev_zm
            } else {
                let lo = e.spec_min_f64_bits();
                let hi = if e.spec_f64_has_nan() { CANONICAL_NAN_BITS } else { e.spec_max_f64_bits() };
                (
                    prev_zm.0 + (g_rows - e.null_count as nat) as nat,
                    spec_opt_pg_min_f64_bits(prev_zm.1, Some(lo)),
                    spec_opt_pg_max_f64_bits(prev_zm.2, Some(hi)),
                    prev_zm.3 || e.spec_f64_has_nan(),
                )
            };
            let res_scan = (
                prev_scan.0 + spec_seq_non_null_count(rows),
                spec_opt_pg_min_f64_bits(prev_scan.1, spec_seq_pg_min_f64_bits(rows)),
                spec_opt_pg_max_f64_bits(prev_scan.2, spec_seq_pg_max_f64_bits(rows)),
                prev_scan.3 || spec_seq_has_nan(rows),
            );
            res_zm.0 == res_scan.0
                && spec_opt_f64_pg_eq(res_zm.1, res_scan.1)
                && spec_opt_f64_pg_eq(res_zm.2, res_scan.2)
                && res_zm.3 == res_scan.3
        }),
{
    lemma_non_null_plus_null_eq_len(rows);
    lemma_seq_f64_invariants(rows);
    if (e.null_count as nat) < rows.len() {
        let lo = e.spec_min_f64_bits();
        let hi = if e.spec_f64_has_nan() { CANONICAL_NAN_BITS } else { e.spec_max_f64_bits() };
        let pmn = spec_seq_pg_min_f64_bits(rows)->0;
        let pmx = spec_seq_pg_max_f64_bits(rows)->0;
        if let (Some(a1), Some(a2)) = (prev_zm.1, prev_scan.1) {
            lemma_pg_f64_min_max_congruence(a1, a2, lo, pmn);
        }
        if let (Some(a1), Some(a2)) = (prev_zm.2, prev_scan.2) {
            lemma_pg_f64_min_max_congruence(a1, a2, hi, pmx);
        }
    }
}

pub proof fn lemma_zm_f64_matches_scan_multi(
    entries: Seq<FixedZoneMap>,
    granules: Seq<Seq<Option<u64>>>,
    row_count: nat,
    granule_rows: nat,
)
    requires
        entries.len() == granules.len(),
        forall|g: int| 0 <= g < entries.len() ==> (
            granules[g].len() == spec_granule_row_count(row_count, granule_rows, g as nat)
            && spec_zm_matches_granule_f64(entries[g], granules[g])
        ),
    ensures
        ({
            let zm = spec_acc_entries_f64(entries, row_count, granule_rows);
            let sc = spec_scan_all_f64(granules);
            zm.0 == sc.0
                && spec_opt_f64_pg_eq(zm.1, sc.1)
                && spec_opt_f64_pg_eq(zm.2, sc.2)
                && zm.3 == sc.3
        }),
    decreases entries.len(),
{
    if entries.len() > 0 {
        let pe = entries.drop_last();
        let pg = granules.drop_last();
        lemma_zm_f64_matches_scan_multi(pe, pg, row_count, granule_rows);
        let g = entries.len() - 1;
        lemma_zm_f64_matches_scan_single(
            entries[g],
            granules[g],
            spec_acc_entries_f64(pe, row_count, granule_rows),
            spec_scan_all_f64(pg),
        );
    }
}

pub fn accumulate_fixed_zone_maps_int(
    st: &mut ColAggFixedBits,
    entries: &[FixedZoneMap],
    row_count: usize,
    granule_rows: usize,
) -> (ok: bool)
    requires
        old(st).count == 0,
        old(st).sum_i128 == 0,
        old(st).min_i64 is None,
        old(st).max_i64 is None,
    ensures
        ok ==> (
            granule_rows > 0
            && (final(st).count as nat, final(st).sum_i128 as int, final(st).min_i64, final(st).max_i64)
                == spec_acc_entries_int(entries@, row_count as nat, granule_rows as nat)
        ),
{
    if granule_rows == 0 {
        return false;
    }
    let mut g: usize = 0;
    let n = entries.len();
    while g < n
        invariant
            0 <= g <= n == entries@.len(),
            granule_rows > 0,
            (st.count as nat, st.sum_i128 as int, st.min_i64, st.max_i64)
                == spec_acc_entries_int(entries@.subrange(0, g as int), row_count as nat, granule_rows as nat),
        decreases n - g,
    {
        let e = &entries[g];
        let g_rows = agg_granule_row_count(row_count, granule_rows, g);
        let sum_e = e.sum_i128();
        if (st.count as u128) + (g_rows as u128) > (u64::MAX as u128) {
            return false;
        }
        let Some(_next_sum) = st.sum_i128.checked_add(sum_e) else {
            return false;
        };
        let ghost prev_pref = entries@.subrange(0, g as int);
        let ghost next_pref = entries@.subrange(0, (g + 1) as int);
        accumulate_fixed_zone_map_int(st, e, g_rows);
        proof {
            assert(next_pref.drop_last() =~= prev_pref);
            assert(next_pref.last() == entries@[g as int]);
        }
        g += 1;
    }
    proof {
        assert(entries@.subrange(0, n as int) =~= entries@);
    }
    true
}

pub fn accumulate_fixed_zone_maps_f64_bits(
    st: &mut ColAggFixedBits,
    entries: &[FixedZoneMap],
    row_count: usize,
    granule_rows: usize,
) -> (ok: bool)
    requires
        old(st).count == 0,
        old(st).min_f64_bits is None,
        old(st).max_f64_bits is None,
        !old(st).has_nan,
    ensures
        ok ==> (
            granule_rows > 0
            && (final(st).count as nat, final(st).min_f64_bits, final(st).max_f64_bits, final(st).has_nan)
                == spec_acc_entries_f64(entries@, row_count as nat, granule_rows as nat)
        ),
{
    if granule_rows == 0 {
        return false;
    }
    let mut g: usize = 0;
    let n = entries.len();
    while g < n
        invariant
            0 <= g <= n == entries@.len(),
            granule_rows > 0,
            (st.count as nat, st.min_f64_bits, st.max_f64_bits, st.has_nan)
                == spec_acc_entries_f64(entries@.subrange(0, g as int), row_count as nat, granule_rows as nat),
        decreases n - g,
    {
        let e = &entries[g];
        let g_rows = agg_granule_row_count(row_count, granule_rows, g);
        if (st.count as u128) + (g_rows as u128) > (u64::MAX as u128) {
            return false;
        }
        let ghost prev_pref = entries@.subrange(0, g as int);
        let ghost next_pref = entries@.subrange(0, (g + 1) as int);
        accumulate_fixed_zone_map_f64_bits(st, e, g_rows);
        proof {
            assert(next_pref.drop_last() =~= prev_pref);
            assert(next_pref.last() == entries@[g as int]);
        }
        g += 1;
    }
    proof {
        assert(entries@.subrange(0, n as int) =~= entries@);
    }
    true
}

// =========================================================================
// R4.1 / F11: Parallel Reduction Algebra (ColAggState::merge)
// =========================================================================

pub ghost struct SpecColAgg {
    pub count: u64,
    pub sum_i128: i128,
    pub sum_char_len: i128,
    pub min_i64: Option<i64>,
    pub max_i64: Option<i64>,
    pub min_f64_bits: Option<u64>,
    pub max_f64_bits: Option<u64>,
    pub min_str: Option<Seq<u8>>,
    pub max_str: Option<Seq<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColAggExactBits {
    pub count: u64,
    pub sum_i128: i128,
    pub sum_char_len: i128,
    pub min_i64: Option<i64>,
    pub max_i64: Option<i64>,
    pub min_f64_bits: Option<u64>,
    pub max_f64_bits: Option<u64>,
    pub min_str: Option<Vec<u8>>,
    pub max_str: Option<Vec<u8>>,
}

pub open spec fn spec_opt_bytes_view(o: Option<Vec<u8>>) -> Option<Seq<u8>> {
    match o {
        None => None,
        Some(v) => Some(v@),
    }
}

impl View for ColAggExactBits {
    type V = SpecColAgg;

    open spec fn view(&self) -> SpecColAgg {
        SpecColAgg {
            count: self.count,
            sum_i128: self.sum_i128,
            sum_char_len: self.sum_char_len,
            min_i64: self.min_i64,
            max_i64: self.max_i64,
            min_f64_bits: self.min_f64_bits,
            max_f64_bits: self.max_f64_bits,
            min_str: spec_opt_bytes_view(self.min_str),
            max_str: spec_opt_bytes_view(self.max_str),
        }
    }
}

pub open spec fn spec_opt_min_bytes(a: Option<Seq<u8>>, b: Option<Seq<u8>>) -> Option<Seq<u8>> {
    match (a, b) {
        (None, y) => y,
        (x, None) => x,
        (Some(x), Some(y)) => Some(if spec_bytes_cmp(y, x) == Ordering::Less { y } else { x }),
    }
}

pub open spec fn spec_opt_max_bytes(a: Option<Seq<u8>>, b: Option<Seq<u8>>) -> Option<Seq<u8>> {
    match (a, b) {
        (None, y) => y,
        (x, None) => x,
        (Some(x), Some(y)) => Some(if spec_bytes_cmp(y, x) == Ordering::Greater { y } else { x }),
    }
}

pub open spec fn spec_col_agg_identity() -> SpecColAgg {
    SpecColAgg {
        count: 0u64,
        sum_i128: 0i128,
        sum_char_len: 0i128,
        min_i64: None,
        max_i64: None,
        min_f64_bits: None,
        max_f64_bits: None,
        min_str: None,
        max_str: None,
    }
}

pub open spec fn spec_col_agg_can_merge(a: SpecColAgg, b: SpecColAgg) -> bool {
    &&& (a.count as int) + (b.count as int) <= u64::MAX as int
    &&& i128::MIN as int <= (a.sum_i128 as int) + (b.sum_i128 as int) <= i128::MAX as int
    &&& i128::MIN as int <= (a.sum_char_len as int) + (b.sum_char_len as int) <= i128::MAX as int
}

pub open spec fn spec_col_agg_merge(a: SpecColAgg, b: SpecColAgg) -> SpecColAgg {
    SpecColAgg {
        count: (a.count + b.count) as u64,
        sum_i128: (a.sum_i128 + b.sum_i128) as i128,
        sum_char_len: (a.sum_char_len + b.sum_char_len) as i128,
        min_i64: spec_opt_min_i64(a.min_i64, b.min_i64),
        max_i64: spec_opt_max_i64(a.max_i64, b.max_i64),
        min_f64_bits: spec_opt_pg_min_f64_bits(a.min_f64_bits, b.min_f64_bits),
        max_f64_bits: spec_opt_pg_max_f64_bits(a.max_f64_bits, b.max_f64_bits),
        min_str: spec_opt_min_bytes(a.min_str, b.min_str),
        max_str: spec_opt_max_bytes(a.max_str, b.max_str),
    }
}

/// PostgreSQL-semantic equivalence on exact aggregation fields:
/// bitwise equality on all integer/string fields, and `spec_opt_f64_pg_eq` on `min_f64_bits` /
/// `max_f64_bits` (so `-0.0` vs `+0.0` and distinct `NaN` bit payloads are equated).
pub open spec fn spec_col_agg_equiv(a: SpecColAgg, b: SpecColAgg) -> bool {
    &&& a.count == b.count
    &&& a.sum_i128 == b.sum_i128
    &&& a.sum_char_len == b.sum_char_len
    &&& a.min_i64 == b.min_i64
    &&& a.max_i64 == b.max_i64
    &&& spec_opt_f64_pg_eq(a.min_f64_bits, b.min_f64_bits)
    &&& spec_opt_f64_pg_eq(a.max_f64_bits, b.max_f64_bits)
    &&& a.min_str == b.min_str
    &&& a.max_str == b.max_str
}

pub proof fn lemma_col_agg_merge_identity(a: SpecColAgg)
    ensures
        spec_col_agg_can_merge(a, spec_col_agg_identity()),
        spec_col_agg_can_merge(spec_col_agg_identity(), a),
        spec_col_agg_merge(a, spec_col_agg_identity()) == a,
        spec_col_agg_merge(spec_col_agg_identity(), a) == a,
{
    assert(spec_col_agg_merge(a, spec_col_agg_identity()) == a);
    assert(spec_col_agg_merge(spec_col_agg_identity(), a) == a);
}

proof fn lemma_opt_min_bytes_comm(a: Option<Seq<u8>>, b: Option<Seq<u8>>)
    ensures
        spec_opt_min_bytes(a, b) == spec_opt_min_bytes(b, a),
{
    if let (Some(x), Some(y)) = (a, b) {
        lemma_bytes_cmp_total_order(x, y, x);
        if spec_bytes_cmp(x, y) == Ordering::Equal {
            assert(x =~= y);
        }
    }
}

proof fn lemma_opt_max_bytes_comm(a: Option<Seq<u8>>, b: Option<Seq<u8>>)
    ensures
        spec_opt_max_bytes(a, b) == spec_opt_max_bytes(b, a),
{
    if let (Some(x), Some(y)) = (a, b) {
        lemma_bytes_cmp_total_order(x, y, x);
        if spec_bytes_cmp(x, y) == Ordering::Equal {
            assert(x =~= y);
        }
    }
}

proof fn lemma_opt_min_bytes_assoc(a: Option<Seq<u8>>, b: Option<Seq<u8>>, c: Option<Seq<u8>>)
    ensures
        spec_opt_min_bytes(spec_opt_min_bytes(a, b), c)
            == spec_opt_min_bytes(a, spec_opt_min_bytes(b, c)),
{
    if let (Some(x), Some(y), Some(z)) = (a, b, c) {
        lemma_bytes_cmp_total_order(x, y, z);
        lemma_bytes_cmp_total_order(y, z, x);
        lemma_bytes_cmp_total_order(z, x, y);
        lemma_bytes_cmp_total_order(z, y, x);
        lemma_bytes_cmp_total_order(y, x, z);
        lemma_bytes_cmp_total_order(x, z, y);
        if spec_bytes_cmp(x, y) == Ordering::Equal {
            assert(x =~= y);
        }
        if spec_bytes_cmp(y, z) == Ordering::Equal {
            assert(y =~= z);
        }
        if spec_bytes_cmp(x, z) == Ordering::Equal {
            assert(x =~= z);
        }
    }
}

proof fn lemma_opt_max_bytes_assoc(a: Option<Seq<u8>>, b: Option<Seq<u8>>, c: Option<Seq<u8>>)
    ensures
        spec_opt_max_bytes(spec_opt_max_bytes(a, b), c)
            == spec_opt_max_bytes(a, spec_opt_max_bytes(b, c)),
{
    if let (Some(x), Some(y), Some(z)) = (a, b, c) {
        lemma_bytes_cmp_total_order(x, y, z);
        lemma_bytes_cmp_total_order(y, z, x);
        lemma_bytes_cmp_total_order(z, x, y);
        lemma_bytes_cmp_total_order(z, y, x);
        lemma_bytes_cmp_total_order(y, x, z);
        lemma_bytes_cmp_total_order(x, z, y);
        if spec_bytes_cmp(x, y) == Ordering::Equal {
            assert(x =~= y);
        }
        if spec_bytes_cmp(y, z) == Ordering::Equal {
            assert(y =~= z);
        }
        if spec_bytes_cmp(x, z) == Ordering::Equal {
            assert(x =~= z);
        }
    }
}

proof fn lemma_opt_pg_min_comm(a: Option<u64>, b: Option<u64>)
    ensures
        spec_opt_f64_pg_eq(spec_opt_pg_min_f64_bits(a, b), spec_opt_pg_min_f64_bits(b, a)),
{
    if let (Some(x), Some(y)) = (a, b) {
        lemma_f64_pg_cmp_laws(x, y, x);
    }
}

proof fn lemma_opt_pg_max_comm(a: Option<u64>, b: Option<u64>)
    ensures
        spec_opt_f64_pg_eq(spec_opt_pg_max_f64_bits(a, b), spec_opt_pg_max_f64_bits(b, a)),
{
    if let (Some(x), Some(y)) = (a, b) {
        lemma_f64_pg_cmp_laws(x, y, x);
    }
}

proof fn lemma_opt_pg_min_assoc(a: Option<u64>, b: Option<u64>, c: Option<u64>)
    ensures
        spec_opt_f64_pg_eq(
            spec_opt_pg_min_f64_bits(spec_opt_pg_min_f64_bits(a, b), c),
            spec_opt_pg_min_f64_bits(a, spec_opt_pg_min_f64_bits(b, c)),
        ),
{
    if let (Some(x), Some(y), Some(z)) = (a, b, c) {
        lemma_f64_pg_cmp_laws(x, y, z);
        lemma_f64_pg_cmp_laws(y, z, x);
        lemma_f64_pg_cmp_laws(z, x, y);
        lemma_f64_pg_cmp_laws(z, y, x);
        lemma_f64_pg_cmp_laws(y, x, z);
        lemma_f64_pg_cmp_laws(x, z, y);
    }
}

proof fn lemma_opt_pg_max_assoc(a: Option<u64>, b: Option<u64>, c: Option<u64>)
    ensures
        spec_opt_f64_pg_eq(
            spec_opt_pg_max_f64_bits(spec_opt_pg_max_f64_bits(a, b), c),
            spec_opt_pg_max_f64_bits(a, spec_opt_pg_max_f64_bits(b, c)),
        ),
{
    if let (Some(x), Some(y), Some(z)) = (a, b, c) {
        lemma_f64_pg_cmp_laws(x, y, z);
        lemma_f64_pg_cmp_laws(y, z, x);
        lemma_f64_pg_cmp_laws(z, x, y);
        lemma_f64_pg_cmp_laws(z, y, x);
        lemma_f64_pg_cmp_laws(y, x, z);
        lemma_f64_pg_cmp_laws(x, z, y);
    }
}

pub proof fn lemma_col_agg_merge_comm(a: SpecColAgg, b: SpecColAgg)
    requires
        spec_col_agg_can_merge(a, b),
    ensures
        spec_col_agg_can_merge(b, a),
        ({
            let ab = spec_col_agg_merge(a, b);
            let ba = spec_col_agg_merge(b, a);
            &&& ab.count == ba.count
            &&& ab.sum_i128 == ba.sum_i128
            &&& ab.sum_char_len == ba.sum_char_len
            &&& ab.min_i64 == ba.min_i64
            &&& ab.max_i64 == ba.max_i64
            &&& ab.min_str == ba.min_str
            &&& ab.max_str == ba.max_str
            &&& spec_col_agg_equiv(ab, ba)
        }),
{
    lemma_opt_min_bytes_comm(a.min_str, b.min_str);
    lemma_opt_max_bytes_comm(a.max_str, b.max_str);
    lemma_opt_pg_min_comm(a.min_f64_bits, b.min_f64_bits);
    lemma_opt_pg_max_comm(a.max_f64_bits, b.max_f64_bits);
}

pub proof fn lemma_col_agg_merge_assoc(a: SpecColAgg, b: SpecColAgg, c: SpecColAgg)
    requires
        (a.count as int) + (b.count as int) + (c.count as int) <= u64::MAX as int,
        i128::MIN as int <= (a.sum_i128 as int) + (b.sum_i128 as int) <= i128::MAX as int,
        i128::MIN as int <= (b.sum_i128 as int) + (c.sum_i128 as int) <= i128::MAX as int,
        i128::MIN as int <= (a.sum_i128 as int) + (b.sum_i128 as int) + (c.sum_i128 as int) <= i128::MAX as int,
        i128::MIN as int <= (a.sum_char_len as int) + (b.sum_char_len as int) <= i128::MAX as int,
        i128::MIN as int <= (b.sum_char_len as int) + (c.sum_char_len as int) <= i128::MAX as int,
        i128::MIN as int <= (a.sum_char_len as int) + (b.sum_char_len as int) + (c.sum_char_len as int) <= i128::MAX as int,
    ensures
        ({
            let ab = spec_col_agg_merge(a, b);
            let bc = spec_col_agg_merge(b, c);
            let lhs = spec_col_agg_merge(ab, c);
            let rhs = spec_col_agg_merge(a, bc);
            &&& spec_col_agg_can_merge(a, b)
            &&& spec_col_agg_can_merge(ab, c)
            &&& spec_col_agg_can_merge(b, c)
            &&& spec_col_agg_can_merge(a, bc)
            &&& lhs.count == rhs.count
            &&& lhs.sum_i128 == rhs.sum_i128
            &&& lhs.sum_char_len == rhs.sum_char_len
            &&& lhs.min_i64 == rhs.min_i64
            &&& lhs.max_i64 == rhs.max_i64
            &&& lhs.min_str == rhs.min_str
            &&& lhs.max_str == rhs.max_str
            &&& spec_col_agg_equiv(lhs, rhs)
        }),
{
    lemma_opt_min_bytes_assoc(a.min_str, b.min_str, c.min_str);
    lemma_opt_max_bytes_assoc(a.max_str, b.max_str, c.max_str);
    lemma_opt_pg_min_assoc(a.min_f64_bits, b.min_f64_bits, c.min_f64_bits);
    lemma_opt_pg_max_assoc(a.max_f64_bits, b.max_f64_bits, c.max_f64_bits);
}

#[inline]
pub fn merge_col_agg_fields(
    count: &mut u64,
    sum_i128: &mut i128,
    sum_char_len: &mut i128,
    min_i64: &mut Option<i64>,
    max_i64: &mut Option<i64>,
    min_f64_bits: &mut Option<u64>,
    max_f64_bits: &mut Option<u64>,
    min_str: &mut Option<Vec<u8>>,
    max_str: &mut Option<Vec<u8>>,
    other_count: u64,
    other_sum_i128: i128,
    other_sum_char_len: i128,
    other_min_i64: Option<i64>,
    other_max_i64: Option<i64>,
    other_min_f64_bits: Option<u64>,
    other_max_f64_bits: Option<u64>,
    other_min_str: &Option<Vec<u8>>,
    other_max_str: &Option<Vec<u8>>,
)
    requires
        (*old(count) as int) + (other_count as int) <= u64::MAX as int,
        i128::MIN as int <= (*old(sum_i128) as int) + (other_sum_i128 as int) <= i128::MAX as int,
        i128::MIN as int <= (*old(sum_char_len) as int) + (other_sum_char_len as int) <= i128::MAX as int,
    ensures
        ({
            let a = SpecColAgg {
                count: *old(count),
                sum_i128: *old(sum_i128),
                sum_char_len: *old(sum_char_len),
                min_i64: *old(min_i64),
                max_i64: *old(max_i64),
                min_f64_bits: *old(min_f64_bits),
                max_f64_bits: *old(max_f64_bits),
                min_str: spec_opt_bytes_view(*old(min_str)),
                max_str: spec_opt_bytes_view(*old(max_str)),
            };
            let b = SpecColAgg {
                count: other_count,
                sum_i128: other_sum_i128,
                sum_char_len: other_sum_char_len,
                min_i64: other_min_i64,
                max_i64: other_max_i64,
                min_f64_bits: other_min_f64_bits,
                max_f64_bits: other_max_f64_bits,
                min_str: spec_opt_bytes_view(*other_min_str),
                max_str: spec_opt_bytes_view(*other_max_str),
            };
            let res = SpecColAgg {
                count: *final(count),
                sum_i128: *final(sum_i128),
                sum_char_len: *final(sum_char_len),
                min_i64: *final(min_i64),
                max_i64: *final(max_i64),
                min_f64_bits: *final(min_f64_bits),
                max_f64_bits: *final(max_f64_bits),
                min_str: spec_opt_bytes_view(*final(min_str)),
                max_str: spec_opt_bytes_view(*final(max_str)),
            };
            res == spec_col_agg_merge(a, b)
        }),
{
    *count += other_count;
    *sum_i128 += other_sum_i128;
    *sum_char_len += other_sum_char_len;
    if let Some(v) = other_min_i64 {
        *min_i64 = Some(match *min_i64 {
            None => v,
            Some(cur) => if v < cur { v } else { cur },
        });
    }
    if let Some(v) = other_max_i64 {
        *max_i64 = Some(match *max_i64 {
            None => v,
            Some(cur) => if v > cur { v } else { cur },
        });
    }
    if let Some(v) = other_min_f64_bits {
        *min_f64_bits = Some(match *min_f64_bits {
            None => v,
            Some(cur) => pg_f64_min_bits(cur, v),
        });
    }
    if let Some(v) = other_max_f64_bits {
        *max_f64_bits = Some(match *max_f64_bits {
            None => v,
            Some(cur) => pg_f64_max_bits(cur, v),
        });
    }
    if let Some(v) = other_min_str {
        let taken = min_str.take();
        match taken {
            None => {
                let mut nv: Vec<u8> = Vec::with_capacity(v.len());
                nv.extend_from_slice(v.as_slice());
                proof {
                    assert(nv@ == v@);
                }
                *min_str = Some(nv);
            }
            Some(mut cur) => {
                if matches!(bytes_cmp(v.as_slice(), cur.as_slice()), Ordering::Less) {
                    cur.clear();
                    cur.extend_from_slice(v.as_slice());
                    proof {
                        assert(cur@ == v@);
                    }
                }
                *min_str = Some(cur);
            }
        }
    }
    if let Some(v) = other_max_str {
        let taken = max_str.take();
        match taken {
            None => {
                let mut nv: Vec<u8> = Vec::with_capacity(v.len());
                nv.extend_from_slice(v.as_slice());
                proof {
                    assert(nv@ == v@);
                }
                *max_str = Some(nv);
            }
            Some(mut cur) => {
                if matches!(bytes_cmp(v.as_slice(), cur.as_slice()), Ordering::Greater) {
                    cur.clear();
                    cur.extend_from_slice(v.as_slice());
                    proof {
                        assert(cur@ == v@);
                    }
                }
                *max_str = Some(cur);
            }
        }
    }
}

impl ColAggExactBits {
    pub fn new() -> (res: Self)
        ensures
            res@ == spec_col_agg_identity(),
    {
        Self {
            count: 0,
            sum_i128: 0,
            sum_char_len: 0,
            min_i64: None,
            max_i64: None,
            min_f64_bits: None,
            max_f64_bits: None,
            min_str: None,
            max_str: None,
        }
    }

    pub fn merge(&mut self, other: &Self)
        requires
            spec_col_agg_can_merge(old(self)@, other@),
        ensures
            final(self)@ == spec_col_agg_merge(old(self)@, other@),
    {
        merge_col_agg_fields(
            &mut self.count,
            &mut self.sum_i128,
            &mut self.sum_char_len,
            &mut self.min_i64,
            &mut self.max_i64,
            &mut self.min_f64_bits,
            &mut self.max_f64_bits,
            &mut self.min_str,
            &mut self.max_str,
            other.count,
            other.sum_i128,
            other.sum_char_len,
            other.min_i64,
            other.max_i64,
            other.min_f64_bits,
            other.max_f64_bits,
            &other.min_str,
            &other.max_str,
        );
    }
}

// =========================================================================
// R4.2c: utf8_char_len Equivalence to decode_utf8(s).len()
// =========================================================================

pub open spec fn spec_count_non_cont_bytes(s: Seq<u8>) -> nat
    decreases s.len(),
{
    if s.len() == 0 {
        0nat
    } else {
        spec_count_non_cont_bytes(s.drop_last())
            + (if (s.last() & 0xC0u8) != 0x80u8 { 1nat } else { 0nat })
    }
}

proof fn lemma_spec_count_non_cont_concat(a: Seq<u8>, b: Seq<u8>)
    ensures
        spec_count_non_cont_bytes(a + b)
            == spec_count_non_cont_bytes(a) + spec_count_non_cont_bytes(b),
    decreases b.len(),
{
    if b.len() == 0 {
        assert(a + b =~= a);
    } else {
        let b_init = b.drop_last();
        lemma_spec_count_non_cont_concat(a, b_init);
        assert((a + b).drop_last() =~= a + b_init);
        assert((a + b).last() == b.last());
    }
}

pub proof fn lemma_non_cont_bytes_eq_decode_utf8_len(s: Seq<u8>)
    requires
        valid_utf8(s),
    ensures
        spec_count_non_cont_bytes(s) == decode_utf8(s).len(),
    decreases s.len(),
{
    if s.len() > 0 {
        let head = take_first_scalar(s);
        let tail = pop_first_scalar(s);
        let w = length_of_first_scalar(s);
        assert(1 <= w <= 4 && w <= s.len());
        assert(head.len() == w);
        assert(head + tail =~= s);
        lemma_spec_count_non_cont_concat(head, tail);
        lemma_non_cont_bytes_eq_decode_utf8_len(tail);

        let b0 = head[0];
        utf8_byte_ranges_bitwise(b0);
        assert(
            is_leading_byte_width_1(b0)
            || is_leading_byte_width_2(b0)
            || is_leading_byte_width_3(b0)
            || is_leading_byte_width_4(b0)
        );
        assert((b0 & 0xC0u8) != 0x80u8);

        if w == 1 {
            assert(head.drop_last() =~= seq![]);
            assert(spec_count_non_cont_bytes(seq![]) == 0nat);
            assert(spec_count_non_cont_bytes(head) == 1nat);
        } else if w == 2 {
            utf8_byte_ranges_bitwise(head[1]);
            assert(is_continuation_byte(head[1]));
            assert((head[1] & 0xC0u8) == 0x80u8);
            let h1 = seq![head[0]];
            assert(head.drop_last() =~= h1);
            assert(h1.drop_last() =~= seq![]);
            assert(spec_count_non_cont_bytes(seq![]) == 0nat);
            assert(spec_count_non_cont_bytes(h1) == 1nat);
            assert(spec_count_non_cont_bytes(head) == 1nat);
        } else if w == 3 {
            utf8_byte_ranges_bitwise(head[1]);
            utf8_byte_ranges_bitwise(head[2]);
            assert(is_continuation_byte(head[1]) && is_continuation_byte(head[2]));
            assert((head[1] & 0xC0u8) == 0x80u8 && (head[2] & 0xC0u8) == 0x80u8);
            let h1 = seq![head[0]];
            let h2 = seq![head[0], head[1]];
            assert(head.drop_last() =~= h2);
            assert(h2.drop_last() =~= h1);
            assert(h1.drop_last() =~= seq![]);
            assert(spec_count_non_cont_bytes(seq![]) == 0nat);
            assert(spec_count_non_cont_bytes(h1) == 1nat);
            assert(spec_count_non_cont_bytes(h2) == 1nat);
            assert(spec_count_non_cont_bytes(head) == 1nat);
        } else {
            utf8_byte_ranges_bitwise(head[1]);
            utf8_byte_ranges_bitwise(head[2]);
            utf8_byte_ranges_bitwise(head[3]);
            assert(
                is_continuation_byte(head[1])
                && is_continuation_byte(head[2])
                && is_continuation_byte(head[3])
            );
            assert(
                (head[1] & 0xC0u8) == 0x80u8
                && (head[2] & 0xC0u8) == 0x80u8
                && (head[3] & 0xC0u8) == 0x80u8
            );
            let h1 = seq![head[0]];
            let h2 = seq![head[0], head[1]];
            let h3 = seq![head[0], head[1], head[2]];
            assert(head.drop_last() =~= h3);
            assert(h3.drop_last() =~= h2);
            assert(h2.drop_last() =~= h1);
            assert(h1.drop_last() =~= seq![]);
            assert(spec_count_non_cont_bytes(seq![]) == 0nat);
            assert(spec_count_non_cont_bytes(h1) == 1nat);
            assert(spec_count_non_cont_bytes(h2) == 1nat);
            assert(spec_count_non_cont_bytes(h3) == 1nat);
            assert(spec_count_non_cont_bytes(head) == 1nat);
        }
    }
}

#[inline]
pub fn utf8_char_len(b: &[u8]) -> (res: usize)
    ensures
        res as nat == spec_count_non_cont_bytes(b@),
        res <= b@.len(),
        valid_utf8(b@) ==> res as nat == decode_utf8(b@).len(),
{
    let n = b.len();
    let mut cnt: usize = 0;
    let mut i: usize = 0;
    while i < n
        invariant
            0 <= i <= n == b@.len(),
            cnt <= i,
            cnt as nat == spec_count_non_cont_bytes(b@.subrange(0, i as int)),
        decreases n - i,
    {
        let ghost prev = b@.subrange(0, i as int);
        let ghost next = b@.subrange(0, (i + 1) as int);
        if (b[i] & 0xC0u8) != 0x80u8 {
            cnt += 1;
        }
        proof {
            assert(next.drop_last() =~= prev);
            assert(next.last() == b@[i as int]);
        }
        i += 1;
    }
    proof {
        assert(b@.subrange(0, n as int) =~= b@);
        if valid_utf8(b@) {
            lemma_non_cont_bytes_eq_decode_utf8_len(b@);
        }
    }
    cnt
}

// =========================================================================
// R4.2b: Generic RLE Run Collapsing
// =========================================================================

/// Compact run-length encoded `(k0, k1, cnt)` run with `u32` saturating flush.
///
/// Works for any `Copy + PartialEq` key pair `(K0, K1)` (including single-key runs
/// with `K1 = ()`) while preserving packed `#[repr(C)]` layout (e.g.
/// `RleRun<i64, i32>` is 16 bytes with no padding).
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RleRun<K0, K1 = ()> {
    pub k0: K0,
    pub k1: K1,
    pub cnt: u32,
}

pub open spec fn spec_count_key<K0, K1>(keys: Seq<(K0, K1)>, k0: K0, k1: K1) -> nat
    decreases keys.len(),
{
    if keys.len() == 0 {
        0nat
    } else {
        let last = keys.last();
        spec_count_key(keys.drop_last(), k0, k1)
            + (if last.0 == k0 && last.1 == k1 { 1nat } else { 0nat })
    }
}

pub open spec fn spec_sum_runs_key<K0, K1>(runs: Seq<RleRun<K0, K1>>, k0: K0, k1: K1) -> nat
    decreases runs.len(),
{
    if runs.len() == 0 {
        0nat
    } else {
        let last = runs.last();
        spec_sum_runs_key(runs.drop_last(), k0, k1)
            + (if last.k0 == k0 && last.k1 == k1 { last.cnt as nat } else { 0nat })
    }
}

pub open spec fn spec_opt_run_key_count<K0, K1>(
    opt: Option<RleRun<K0, K1>>,
    k0: K0,
    k1: K1,
) -> nat {
    match opt {
        None => 0nat,
        Some(p) => if p.k0 == k0 && p.k1 == k1 { p.cnt as nat } else { 0nat },
    }
}

pub open spec fn spec_state_key_count<K0, K1>(
    runs: Seq<RleRun<K0, K1>>,
    prev: Option<RleRun<K0, K1>>,
    k0: K0,
    k1: K1,
) -> nat {
    spec_sum_runs_key(runs, k0, k1) + spec_opt_run_key_count(prev, k0, k1)
}

#[inline]
pub fn step_rle_run<K0: Copy + PartialEq, K1: Copy + PartialEq>(
    prev: &mut Option<RleRun<K0, K1>>,
    v0: K0,
    v1: K1,
) -> (flushed: Option<RleRun<K0, K1>>)
    requires
        K0::obeys_eq_spec(),
        K1::obeys_eq_spec(),
        forall|a: K0, b: K0| #[trigger] a.eq_spec(&b) <==> a == b,
        forall|a: K1, b: K1| #[trigger] a.eq_spec(&b) <==> a == b,
    ensures
        *final(prev) matches Some(p) && p.cnt >= 1,
        flushed matches Some(r) ==> *old(prev) == Some(r),
        forall|k0: K0, k1: K1|
            #[trigger] spec_opt_run_key_count(flushed, k0, k1)
                + spec_opt_run_key_count(*final(prev), k0, k1)
            == spec_opt_run_key_count(*old(prev), k0, k1)
                + (if v0 == k0 && v1 == k1 { 1nat } else { 0nat }),
{
    match *prev {
        Some(mut pr) => {
            if pr.k0 == v0 && pr.k1 == v1 && pr.cnt < u32::MAX {
                pr.cnt = pr.cnt + 1;
                *prev = Some(pr);
                None
            } else {
                *prev = Some(RleRun { k0: v0, k1: v1, cnt: 1 });
                Some(pr)
            }
        }
        None => {
            *prev = Some(RleRun { k0: v0, k1: v1, cnt: 1 });
            None
        }
    }
}

#[inline]
pub fn flush_rle_run<K0: Copy, K1: Copy>(
    prev: &mut Option<RleRun<K0, K1>>,
) -> (flushed: Option<RleRun<K0, K1>>)
    ensures
        *final(prev) is None,
        flushed == *old(prev),
{
    let cur = *prev;
    *prev = None;
    cur
}

pub fn collapse_rle_runs<K0: Copy + PartialEq, K1: Copy + PartialEq>(
    keys: &[(K0, K1)],
    out: &mut Vec<RleRun<K0, K1>>,
)
    requires
        K0::obeys_eq_spec(),
        K1::obeys_eq_spec(),
        forall|a: K0, b: K0| #[trigger] a.eq_spec(&b) <==> a == b,
        forall|a: K1, b: K1| #[trigger] a.eq_spec(&b) <==> a == b,
    ensures
        final(out)@.len() >= old(out)@.len(),
        final(out)@.subrange(0, old(out)@.len() as int) =~= old(out)@,
        forall|i: int| old(out)@.len() <= i < final(out)@.len() ==> #[trigger] final(out)@[i].cnt >= 1,
        forall|k0: K0, k1: K1|
            #[trigger] spec_sum_runs_key(
                final(out)@.subrange(old(out)@.len() as int, final(out)@.len() as int),
                k0,
                k1,
            ) == spec_count_key(keys@, k0, k1),
{
    let ghost orig_len = out@.len();
    let mut prev: Option<RleRun<K0, K1>> = None;
    let mut i: usize = 0;
    let n = keys.len();
    while i < n
        invariant
            0 <= i <= n == keys@.len(),
            K0::obeys_eq_spec(),
            K1::obeys_eq_spec(),
            forall|a: K0, b: K0| #[trigger] a.eq_spec(&b) <==> a == b,
            forall|a: K1, b: K1| #[trigger] a.eq_spec(&b) <==> a == b,
            out@.len() >= orig_len,
            out@.subrange(0, orig_len as int) =~= old(out)@,
            forall|j: int| orig_len <= j < out@.len() ==> #[trigger] out@[j].cnt >= 1,
            prev matches Some(p) ==> p.cnt >= 1,
            forall|k0: K0, k1: K1|
                #[trigger] spec_state_key_count(
                    out@.subrange(orig_len as int, out@.len() as int),
                    prev,
                    k0,
                    k1,
                ) == spec_count_key(keys@.subrange(0, i as int), k0, k1),
        decreases n - i,
    {
        let (v0, v1) = keys[i];
        let ghost prev_keys = keys@.subrange(0, i as int);
        let ghost next_keys = keys@.subrange(0, (i + 1) as int);
        let ghost old_runs = out@.subrange(orig_len as int, out@.len() as int);
        let ghost old_prev = prev;
        let flushed = step_rle_run(&mut prev, v0, v1);
        if let Some(r) = flushed {
            out.push(r);
            proof {
                let new_runs = out@.subrange(orig_len as int, out@.len() as int);
                assert(new_runs.drop_last() =~= old_runs);
                assert(new_runs.last() == r);
            }
        }
        proof {
            let new_runs = out@.subrange(orig_len as int, out@.len() as int);
            assert(next_keys.drop_last() =~= prev_keys);
            assert(next_keys.last() == (v0, v1));
            assert forall|k0: K0, k1: K1|
                #[trigger] spec_state_key_count(new_runs, prev, k0, k1)
                    == spec_count_key(next_keys, k0, k1) by {
                let _ = spec_opt_run_key_count(flushed, k0, k1);
                let _ = spec_state_key_count(old_runs, old_prev, k0, k1);
            };
        }
        i += 1;
    }
    let ghost old_runs = out@.subrange(orig_len as int, out@.len() as int);
    let ghost old_prev = prev;
    if let Some(last) = flush_rle_run(&mut prev) {
        out.push(last);
        proof {
            let new_runs = out@.subrange(orig_len as int, out@.len() as int);
            assert(new_runs.drop_last() =~= old_runs);
            assert(new_runs.last() == last);
            assert forall|k0: K0, k1: K1|
                #[trigger] spec_sum_runs_key(new_runs, k0, k1) == spec_count_key(keys@, k0, k1) by {
                let _ = spec_state_key_count(old_runs, old_prev, k0, k1);
                assert(keys@.subrange(0, n as int) =~= keys@);
            };
        }
    } else {
        proof {
            assert(keys@.subrange(0, n as int) =~= keys@);
            assert forall|k0: K0, k1: K1|
                #[trigger] spec_sum_runs_key(old_runs, k0, k1) == spec_count_key(keys@, k0, k1) by {
                let _ = spec_state_key_count(old_runs, old_prev, k0, k1);
            };
        }
    }
}

} // verus!

#[inline]
pub fn pg_f64_min(a: f64, b: f64) -> f64 {
    f64::from_bits(pg_f64_min_bits(a.to_bits(), b.to_bits()))
}

#[inline]
pub fn pg_f64_max(a: f64, b: f64) -> f64 {
    f64::from_bits(pg_f64_max_bits(a.to_bits(), b.to_bits()))
}

/// Per-column accumulator state for ungrouped aggregates.
#[derive(Debug, Clone, PartialEq)]
pub struct ColAggState {
    pub count: u64,
    pub sum_i128: i128,
    pub sum_char_len: i128,
    pub sum_f64: f64,
    pub min_i64: Option<i64>,
    pub max_i64: Option<i64>,
    pub min_f64: Option<f64>,
    pub max_f64: Option<f64>,
    pub min_str: Option<Vec<u8>>,
    pub max_str: Option<Vec<u8>>,
}

impl Default for ColAggState {
    fn default() -> Self {
        Self::new()
    }
}

impl ColAggState {
    pub fn new() -> Self {
        Self {
            count: 0,
            sum_i128: 0,
            sum_char_len: 0,
            sum_f64: 0.0,
            min_i64: None,
            max_i64: None,
            min_f64: None,
            max_f64: None,
            min_str: None,
            max_str: None,
        }
    }

    pub fn merge(&mut self, other: &Self) {
        // Note: `sum_f64` uses standard IEEE-754 floating-point addition and is
        // intentionally excluded from the exact algebraic associativity/commutativity proof.
        self.sum_f64 += other.sum_f64;
        let mut min_f64_bits = self.min_f64.map(f64::to_bits);
        let mut max_f64_bits = self.max_f64.map(f64::to_bits);
        merge_col_agg_fields(
            &mut self.count,
            &mut self.sum_i128,
            &mut self.sum_char_len,
            &mut self.min_i64,
            &mut self.max_i64,
            &mut min_f64_bits,
            &mut max_f64_bits,
            &mut self.min_str,
            &mut self.max_str,
            other.count,
            other.sum_i128,
            other.sum_char_len,
            other.min_i64,
            other.max_i64,
            other.min_f64.map(f64::to_bits),
            other.max_f64.map(f64::to_bits),
            &other.min_str,
            &other.max_str,
        );
        self.min_f64 = min_f64_bits.map(f64::from_bits);
        self.max_f64 = max_f64_bits.map(f64::from_bits);
    }
}

pub fn accumulate_fixed_zone_map(
    st: &mut ColAggState,
    ct: ColType,
    e: &FixedZoneMap,
    g_rows: usize,
) {
    if (e.null_count as usize) >= g_rows {
        return;
    }
    let mut bits = ColAggFixedBits {
        count: st.count,
        sum_i128: st.sum_i128,
        min_i64: st.min_i64,
        max_i64: st.max_i64,
        min_f64_bits: st.min_f64.map(f64::to_bits),
        max_f64_bits: st.max_f64.map(f64::to_bits),
        has_nan: st.max_f64.is_some_and(f64::is_nan),
    };
    if ct == ColType::F64 {
        accumulate_fixed_zone_map_f64_bits(&mut bits, e, g_rows);
        st.count = bits.count;
        st.min_f64 = bits.min_f64_bits.map(f64::from_bits);
        st.max_f64 = bits.max_f64_bits.map(f64::from_bits);
        st.sum_f64 += e.sum_f64();
    } else {
        accumulate_fixed_zone_map_int(&mut bits, e, g_rows);
        st.count = bits.count;
        st.sum_i128 = bits.sum_i128;
        st.min_i64 = bits.min_i64;
        st.max_i64 = bits.max_i64;
    }
}

#[inline]
pub fn f64_sum_step(sum: &mut f64, overflowed: &mut bool, v: f64) {
    let next = *sum + v;
    if sum.is_finite() && v.is_finite() && next.is_infinite() {
        *overflowed = true;
    }
    *sum = next;
}

#[inline]
pub fn f64_sum_merge(
    dst_sum: &mut f64,
    dst_overflowed: &mut bool,
    src_sum: f64,
    src_overflowed: bool,
) {
    let next = *dst_sum + src_sum;
    let cross_ovf = dst_sum.is_finite() && src_sum.is_finite() && next.is_infinite();
    *dst_sum = next;
    *dst_overflowed = *dst_overflowed || src_overflowed || cross_ovf;
}

pub fn accumulate_fixed_zone_map_f64_checked(
    st: &mut ColAggState,
    f64_overflow: &mut bool,
    e: &FixedZoneMap,
    g_rows: usize,
) {
    if (e.null_count as usize) >= g_rows {
        return;
    }
    let e_sum = e.sum_f64();
    let e_ovf = e.f64_overflow()
        || (e_sum.is_infinite()
            && !e.f64_has_nan()
            && !f64::from_bits(e.min_f64_bits()).is_infinite()
            && !f64::from_bits(e.max_f64_bits()).is_infinite());
    f64_sum_merge(&mut st.sum_f64, f64_overflow, e_sum, e_ovf);

    let mut bits = ColAggFixedBits {
        count: st.count,
        sum_i128: st.sum_i128,
        min_i64: st.min_i64,
        max_i64: st.max_i64,
        min_f64_bits: st.min_f64.map(f64::to_bits),
        max_f64_bits: st.max_f64.map(f64::to_bits),
        has_nan: st.max_f64.is_some_and(f64::is_nan),
    };
    accumulate_fixed_zone_map_f64_bits(&mut bits, e, g_rows);
    st.count = bits.count;
    st.min_f64 = bits.min_f64_bits.map(f64::from_bits);
    st.max_f64 = bits.max_f64_bits.map(f64::from_bits);
}

pub fn accumulate_fixed_zone_maps_f64_checked(
    st: &mut ColAggState,
    f64_overflow: &mut bool,
    entries: &[FixedZoneMap],
    row_count: u64,
    granule_rows: u32,
) {
    if granule_rows == 0 {
        return;
    }
    for (g, e) in entries.iter().enumerate() {
        let g_rows = agg_granule_row_count(row_count as usize, granule_rows as usize, g);
        accumulate_fixed_zone_map_f64_checked(st, f64_overflow, e, g_rows);
    }
}

pub fn accumulate_fixed_zone_maps(
    st: &mut ColAggState,
    ct: ColType,
    entries: &[FixedZoneMap],
    row_count: u64,
    granule_rows: u32,
) {
    if granule_rows == 0 {
        return;
    }
    for (g, e) in entries.iter().enumerate() {
        let g_rows = agg_granule_row_count(row_count as usize, granule_rows as usize, g);
        accumulate_fixed_zone_map(st, ct, e, g_rows);
    }
}

#[inline]
pub fn push_rle_run<K0: Copy + PartialEq, K1: Copy + PartialEq>(
    prev: &mut Option<RleRun<K0, K1>>,
    v0: K0,
    v1: K1,
    mut emit: impl FnMut(RleRun<K0, K1>),
) {
    if let Some(flushed) = step_rle_run(prev, v0, v1) {
        emit(flushed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn col_agg_state_merge_basic() {
        let mut a = ColAggState::new();
        a.count = 3;
        a.sum_i128 = 10;
        a.min_i64 = Some(-5);
        a.max_i64 = Some(7);
        a.min_str = Some(b"beta".to_vec());
        a.max_str = Some(b"zeta".to_vec());

        let mut b = ColAggState::new();
        b.count = 2;
        b.sum_i128 = 5;
        b.min_i64 = Some(-10);
        b.max_i64 = Some(3);
        b.min_str = Some(b"alpha".to_vec());
        b.max_str = Some(b"zz".to_vec());

        a.merge(&b);
        assert_eq!(a.count, 5);
        assert_eq!(a.sum_i128, 15);
        assert_eq!(a.min_i64, Some(-10));
        assert_eq!(a.max_i64, Some(7));
        assert_eq!(a.min_str.as_deref(), Some(b"alpha".as_slice()));
        assert_eq!(a.max_str.as_deref(), Some(b"zz".as_slice()));
    }

    #[test]
    fn rle_run_collapsing() {
        assert_eq!(std::mem::size_of::<RleRun<i64, i32>>(), 16);
        let mut runs = Vec::new();
        let mut prev: Option<RleRun<i64, i32>> = None;
        push_rle_run(&mut prev, 1, 2, |r| runs.push(r));
        push_rle_run(&mut prev, 1, 2, |r| runs.push(r));
        push_rle_run(&mut prev, 1, 3, |r| runs.push(r));
        if let Some(last) = prev {
            runs.push(last);
        }
        assert_eq!(
            runs,
            vec![
                RleRun {
                    k0: 1,
                    k1: 2,
                    cnt: 2
                },
                RleRun {
                    k0: 1,
                    k1: 3,
                    cnt: 1
                }
            ]
        );
    }
}
