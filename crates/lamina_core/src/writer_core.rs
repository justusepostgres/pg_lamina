//! Pure-Rust Format v2 block framing state machine and granule/zone-map builders.

use std::cmp::Ordering;

use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use crate::format::{
    lemma_le_u64_roundtrip, lemma_mark_entry_roundtrip, spec_from_le_u64, spec_le_u64,
    spec_mark_entry_from_bytes, spec_mark_entry_to_bytes, spec_mark_entry_valid, MARK_ENTRY_BYTES,
};
#[cfg(verus_keep_ghost)]
use crate::index::{
    lemma_f64_pg_cmp_laws, lemma_f64_total_cmp_laws, lemma_le_i128_roundtrip, spec_count_nulls,
    spec_f64_is_nan, spec_f64_pg_cmp_bits, spec_f64_total_cmp_bits, spec_fixed_zm_covers_f64,
    spec_fixed_zm_covers_i64, spec_from_le_i128, spec_le_i128, spec_pg_f64_max_bits,
    spec_pg_f64_min_bits,
};
use crate::{
    codec::{encode_varint_u32, pack_bitmap},
    format::{push_u64_le, MarkEntry, BLOOM_BYTES_PER_GRANULE},
    index::{
        cmp_f64_total_bits, f64_is_nan_bits, trigram_bloom_insert, FixedZoneMap, StringZoneMap,
        CANONICAL_NAN_BITS,
    },
};

verus! {

/// Pure framing state machine backing `BlockPacker` (`col_<n>.bin` + `col_<n>.mrk`).
pub struct BlockFraming {
    target_block_bytes: usize,
    bin_offset: u64,
    mrk_buf: Vec<u8>,
    pending_raw: Vec<u8>,
    /// `(offset_in_block, granule_len)` for granules currently buffered in `pending_raw`.
    pending_granules: Vec<(u32, u32)>,
}

impl BlockFraming {
    pub closed spec fn spec_bin_offset(&self) -> u64 {
        self.bin_offset
    }

    pub closed spec fn spec_mrk_buf(&self) -> Seq<u8> {
        self.mrk_buf@
    }

    pub closed spec fn spec_pending_raw(&self) -> Seq<u8> {
        self.pending_raw@
    }

    pub closed spec fn spec_pending_granules(&self) -> Seq<(u32, u32)> {
        self.pending_granules@
    }

    pub closed spec fn well_formed(&self) -> bool {
        &&& self.pending_raw@.len() <= u32::MAX as int
        &&& (self.pending_granules@.len() == 0 ==> self.pending_raw@.len() == 0)
        &&& (self.mrk_buf@.len() % (MARK_ENTRY_BYTES as nat)) == 0
        &&& forall|i: int|
            0 <= i < self.pending_granules@.len() ==> (
                (#[trigger] self.pending_granules@[i]).0 as int
                + self.pending_granules@[i].1 as int <= self.pending_raw@.len()
            )
        &&& forall|k: int|
            0 <= k < (self.mrk_buf@.len() / (MARK_ENTRY_BYTES as nat)) ==> spec_mark_entry_valid(
                spec_mark_entry_from_bytes(
                    #[trigger] self.mrk_buf@.subrange(
                        k * (MARK_ENTRY_BYTES as int),
                        (k + 1) * (MARK_ENTRY_BYTES as int),
                    ),
                ),
            )
    }

    pub fn new(target_block_bytes: usize) -> (res: Self)
        ensures
            res.well_formed(),
            res.spec_bin_offset() == 0,
            res.spec_mrk_buf().len() == 0,
            res.spec_pending_raw().len() == 0,
            res.spec_pending_granules().len() == 0,
    {
        let cap = if target_block_bytes <= 16usize * 1024 * 1024 {
            target_block_bytes * 2
        } else {
            32usize * 1024 * 1024
        };
        Self {
            target_block_bytes,
            bin_offset: 0,
            mrk_buf: Vec::new(),
            pending_raw: Vec::with_capacity(cap),
            pending_granules: Vec::with_capacity(16),
        }
    }

    #[inline]
    pub fn should_flush_before_push(&self, payload_len: usize) -> bool {
        let limit = if self.target_block_bytes <= usize::MAX / 2 {
            self.target_block_bytes * 2
        } else {
            usize::MAX
        };
        let sum = match self.pending_raw.len().checked_add(payload_len) {
            Some(s) => s,
            None => usize::MAX,
        };
        !self.pending_raw.is_empty() && sum > limit
    }

    #[inline]
    pub fn should_flush_after_push(&self) -> bool {
        self.pending_raw.len() >= self.target_block_bytes
    }

    pub fn push_granule_to_pending(&mut self, payload: &[u8]) -> (res: Result<(), String>)
        requires
            old(self).well_formed(),
        ensures
            res is Ok ==> final(self).well_formed(),
            res is Err ==> *final(self) == *old(self),
    {
        let off = match u32::try_from(self.pending_raw.len()) {
            Ok(v) => v,
            Err(_) => return Err("granule offset in block overflows u32".to_string()),
        };
        let len = match u32::try_from(payload.len()) {
            Ok(v) => v,
            Err(_) => return Err("granule length overflows u32".to_string()),
        };
        let _new_len = match off.checked_add(len) {
            Some(v) => v,
            None => return Err("uncompressed block length overflows u32".to_string()),
        };
        self.pending_raw.extend_from_slice(payload);
        self.pending_granules.push((off, len));
        proof {
            assert(self.pending_raw@.len() == _new_len as int);
            assert forall|i: int| 0 <= i < self.pending_granules@.len() implies (
                (#[trigger] self.pending_granules@[i]).0 as int
                + self.pending_granules@[i].1 as int <= self.pending_raw@.len()
            ) by {
                if i < old(self).pending_granules@.len() as int {
                    assert(self.pending_granules@[i] == old(self).pending_granules@[i]);
                } else {
                    assert(i == old(self).pending_granules@.len() as int);
                }
            };
        }
        Ok(())
    }

    #[inline]
    pub fn has_pending(&self) -> bool {
        !self.pending_granules.is_empty()
    }

    #[inline]
    pub fn pending_raw(&self) -> &[u8] {
        &self.pending_raw
    }

    pub fn commit_flushed_block(&mut self, compressed_len_usize: usize) -> (res: Result<(), String>)
        requires
            old(self).well_formed(),
        ensures
            res is Ok ==> (
                final(self).well_formed()
                && final(self).spec_pending_raw().len() == 0
                && final(self).spec_pending_granules().len() == 0
            ),
            res is Err ==> *final(self) == *old(self),
    {
        if self.pending_granules.is_empty() {
            return Ok(());
        }
        let uncompressed_len = match u32::try_from(self.pending_raw.len()) {
            Ok(v) => v,
            Err(_) => return Err("uncompressed block length overflows u32".to_string()),
        };
        let compressed_len = match u32::try_from(compressed_len_usize) {
            Ok(v) => v,
            Err(_) => return Err("compressed block length overflows u32".to_string()),
        };
        let block_offset = self.bin_offset;
        let next_bin_offset = match self.bin_offset.checked_add(compressed_len as u64) {
            Some(v) => v,
            None => return Err("bin file offset overflows u64".to_string()),
        };
        self.bin_offset = next_bin_offset;

        let n = self.pending_granules.len();
        let mut idx: usize = 0;
        while idx < n
            invariant
                0 <= idx <= n,
                n == self.pending_granules@.len(),
                uncompressed_len as int == self.pending_raw@.len(),
                self.pending_raw@.len() <= u32::MAX as int,
                (self.mrk_buf@.len() % (MARK_ENTRY_BYTES as nat)) == 0,
                forall|i: int|
                    0 <= i < self.pending_granules@.len() ==> (
                        (#[trigger] self.pending_granules@[i]).0 as int
                        + self.pending_granules@[i].1 as int <= self.pending_raw@.len()
                    ),
                forall|k: int|
                    0 <= k < (self.mrk_buf@.len() / (MARK_ENTRY_BYTES as nat))
                        ==> spec_mark_entry_valid(
                        spec_mark_entry_from_bytes(
                            #[trigger] self.mrk_buf@.subrange(
                                k * (MARK_ENTRY_BYTES as int),
                                (k + 1) * (MARK_ENTRY_BYTES as int),
                            ),
                        ),
                    ),
            decreases n - idx,
        {
            let pair = self.pending_granules[idx];
            let offset_in_block = pair.0;
            let granule_len = pair.1;
            let entry = MarkEntry {
                block_offset,
                compressed_len,
                uncompressed_len,
                offset_in_block,
                granule_len,
            };
            let ghost prev_mrk = self.mrk_buf@;
            let ghost prev_cnt = prev_mrk.len() / (MARK_ENTRY_BYTES as nat);
            entry.write_to(&mut self.mrk_buf);
            proof {
                lemma_mark_entry_roundtrip(entry);
                assert(spec_mark_entry_valid(entry));
                assert((self.mrk_buf@.len() % (MARK_ENTRY_BYTES as nat)) == 0) by (nonlinear_arith)
                    requires
                        (prev_mrk.len() % (MARK_ENTRY_BYTES as nat)) == 0,
                        self.mrk_buf@.len() == prev_mrk.len() + (MARK_ENTRY_BYTES as nat),
                        MARK_ENTRY_BYTES == 24,
                ;
                assert(self.mrk_buf@.len() / (MARK_ENTRY_BYTES as nat) == prev_cnt + 1) by (nonlinear_arith)
                    requires
                        (prev_mrk.len() % (MARK_ENTRY_BYTES as nat)) == 0,
                        prev_cnt == prev_mrk.len() / (MARK_ENTRY_BYTES as nat),
                        self.mrk_buf@.len() == prev_mrk.len() + (MARK_ENTRY_BYTES as nat),
                        MARK_ENTRY_BYTES == 24,
                ;
                assert forall|k: int|
                    0 <= k < (self.mrk_buf@.len() / (MARK_ENTRY_BYTES as nat))
                    implies spec_mark_entry_valid(
                        spec_mark_entry_from_bytes(
                            #[trigger] self.mrk_buf@.subrange(
                                k * (MARK_ENTRY_BYTES as int),
                                (k + 1) * (MARK_ENTRY_BYTES as int),
                            ),
                        ),
                    ) by {
                    if k < prev_cnt {
                        let a = k * 24int;
                        let b = (k + 1) * 24int;
                        assert(0 <= k * 24int && (k + 1) * 24int <= prev_mrk.len()) by (nonlinear_arith)
                            requires
                                0 <= k < prev_cnt,
                                prev_cnt == prev_mrk.len() / 24nat,
                                (prev_mrk.len() % 24nat) == 0,
                        ;
                        assert(self.mrk_buf@.subrange(a, b) =~= prev_mrk.subrange(a, b));
                    } else {
                        assert(k == prev_cnt);
                        let a = (prev_cnt as int) * 24int;
                        assert((prev_mrk.len() / 24nat) * 24int == prev_mrk.len()) by (nonlinear_arith)
                            requires
                                (prev_mrk.len() % 24nat) == 0,
                        ;
                        assert(self.mrk_buf@.subrange(a, a + 24int)
                            =~= spec_mark_entry_to_bytes(entry));
                    }
                };
            }
            idx += 1;
        }
        self.pending_raw.clear();
        self.pending_granules.clear();
        Ok(())
    }

    #[inline]
    pub fn bin_offset(&self) -> u64 {
        self.bin_offset
    }

    #[inline]
    pub fn mrk_buf(&self) -> &[u8] {
        &self.mrk_buf
    }

    pub fn into_parts(self) -> (u64, Vec<u8>) {
        (self.bin_offset, self.mrk_buf)
    }
}

// =========================================================================
// Verified Fixed-Width Zone-Map Builders & Granule Encoders (R2.4 / F10)
// =========================================================================

pub open spec fn spec_seq_non_null_count<T>(s: Seq<Option<T>>) -> nat
    decreases s.len(),
{
    if s.len() == 0 {
        0nat
    } else {
        spec_seq_non_null_count(s.drop_last()) + (if s.last() is Some { 1nat } else { 0nat })
    }
}

pub proof fn lemma_non_null_plus_null_eq_len<T>(s: Seq<Option<T>>)
    ensures
        spec_seq_non_null_count(s) + spec_count_nulls(s) == s.len(),
    decreases s.len(),
{
    if s.len() > 0 {
        lemma_non_null_plus_null_eq_len(s.drop_last());
    }
}

pub open spec fn spec_seq_sum_i128(s: Seq<Option<i64>>) -> int
    decreases s.len(),
{
    if s.len() == 0 {
        0int
    } else {
        spec_seq_sum_i128(s.drop_last()) + match s.last() {
            Some(v) => v as int,
            None => 0int,
        }
    }
}

pub open spec fn spec_seq_min_i64(s: Seq<Option<i64>>) -> Option<i64>
    decreases s.len(),
{
    if s.len() == 0 {
        None
    } else {
        let prev = spec_seq_min_i64(s.drop_last());
        match s.last() {
            None => prev,
            Some(v) => match prev {
                None => Some(v),
                Some(p) => Some(if v < p { v } else { p }),
            },
        }
    }
}

pub open spec fn spec_seq_max_i64(s: Seq<Option<i64>>) -> Option<i64>
    decreases s.len(),
{
    if s.len() == 0 {
        None
    } else {
        let prev = spec_seq_max_i64(s.drop_last());
        match s.last() {
            None => prev,
            Some(v) => match prev {
                None => Some(v),
                Some(p) => Some(if v > p { v } else { p }),
            },
        }
    }
}

pub open spec fn spec_seq_has_nan(s: Seq<Option<u64>>) -> bool
    decreases s.len(),
{
    if s.len() == 0 {
        false
    } else {
        spec_seq_has_nan(s.drop_last()) || match s.last() {
            Some(b) => spec_f64_is_nan(b),
            None => false,
        }
    }
}

pub open spec fn spec_seq_has_non_nan(s: Seq<Option<u64>>) -> bool
    decreases s.len(),
{
    if s.len() == 0 {
        false
    } else {
        spec_seq_has_non_nan(s.drop_last()) || match s.last() {
            Some(b) => !spec_f64_is_nan(b),
            None => false,
        }
    }
}

pub open spec fn spec_seq_min_non_nan_total_bits(s: Seq<Option<u64>>) -> Option<u64>
    decreases s.len(),
{
    if s.len() == 0 {
        None
    } else {
        let prev = spec_seq_min_non_nan_total_bits(s.drop_last());
        match s.last() {
            Some(b) if !spec_f64_is_nan(b) => match prev {
                None => Some(b),
                Some(p) => Some(if spec_f64_total_cmp_bits(b, p) == Ordering::Less { b } else { p }),
            },
            _ => prev,
        }
    }
}

pub open spec fn spec_seq_max_non_nan_total_bits(s: Seq<Option<u64>>) -> Option<u64>
    decreases s.len(),
{
    if s.len() == 0 {
        None
    } else {
        let prev = spec_seq_max_non_nan_total_bits(s.drop_last());
        match s.last() {
            Some(b) if !spec_f64_is_nan(b) => match prev {
                None => Some(b),
                Some(p) => Some(if spec_f64_total_cmp_bits(b, p) == Ordering::Greater { b } else { p }),
            },
            _ => prev,
        }
    }
}

pub open spec fn spec_seq_pg_min_f64_bits(s: Seq<Option<u64>>) -> Option<u64>
    decreases s.len(),
{
    if s.len() == 0 {
        None
    } else {
        let prev = spec_seq_pg_min_f64_bits(s.drop_last());
        match s.last() {
            None => prev,
            Some(b) => match prev {
                None => Some(b),
                Some(p) => Some(spec_pg_f64_min_bits(p, b)),
            },
        }
    }
}

pub open spec fn spec_seq_pg_max_f64_bits(s: Seq<Option<u64>>) -> Option<u64>
    decreases s.len(),
{
    if s.len() == 0 {
        None
    } else {
        let prev = spec_seq_pg_max_f64_bits(s.drop_last());
        match s.last() {
            None => prev,
            Some(b) => match prev {
                None => Some(b),
                Some(p) => Some(spec_pg_f64_max_bits(p, b)),
            },
        }
    }
}

pub fn u64_to_le_bytes(x: u64) -> (res: [u8; 8])
    ensures
        res@ =~= spec_le_u64(x),
        spec_from_le_u64(res@) == x,
{
    let b0 = (x & 0xffu64) as u8;
    let b1 = ((x >> 8u64) & 0xffu64) as u8;
    let b2 = ((x >> 16u64) & 0xffu64) as u8;
    let b3 = ((x >> 24u64) & 0xffu64) as u8;
    let b4 = ((x >> 32u64) & 0xffu64) as u8;
    let b5 = ((x >> 40u64) & 0xffu64) as u8;
    let b6 = ((x >> 48u64) & 0xffu64) as u8;
    let b7 = ((x >> 56u64) & 0xffu64) as u8;
    let res = [b0, b1, b2, b3, b4, b5, b6, b7];
    proof {
        lemma_le_u64_roundtrip(x);
        assert(res@ =~= spec_le_u64(x));
    }
    res
}

pub fn i128_to_le_bytes(x: i128) -> (res: [u8; 16])
    ensures
        res@ =~= spec_le_i128(x),
        spec_from_le_i128(res@) == x,
{
    let u = x as u128;
    let lo = (u & 0xFFFF_FFFF_FFFF_FFFFu128) as u64;
    let hi = (u >> 64u128) as u64;
    let l = u64_to_le_bytes(lo);
    let h = u64_to_le_bytes(hi);
    let res = [
        l[0], l[1], l[2], l[3], l[4], l[5], l[6], l[7],
        h[0], h[1], h[2], h[3], h[4], h[5], h[6], h[7],
    ];
    proof {
        lemma_le_i128_roundtrip(x);
        assert(res@ =~= spec_le_i128(x));
    }
    res
}

pub proof fn lemma_seq_i64_bounds(s: Seq<Option<i64>>)
    ensures
        (s.len() as int) * (i64::MIN as int) <= spec_seq_sum_i128(s) <= (s.len() as int) * (i64::MAX as int),
        spec_seq_min_i64(s) is Some <==> spec_seq_non_null_count(s) > 0,
        spec_seq_max_i64(s) is Some <==> spec_seq_non_null_count(s) > 0,
        forall|i: int| 0 <= i < s.len() && (#[trigger] s[i]) is Some ==> (
            (match spec_seq_min_i64(s) { Some(mn) => mn <= s[i]->0, None => false })
                && (match spec_seq_max_i64(s) { Some(mx) => s[i]->0 <= mx, None => false })
        ),
    decreases s.len(),
{
    if s.len() > 0 {
        let p = s.drop_last();
        lemma_seq_i64_bounds(p);
        assert((s.len() as int) * (i64::MIN as int) == (p.len() as int) * (i64::MIN as int) + (i64::MIN as int)) by (nonlinear_arith)
            requires s.len() == p.len() + 1;
        assert((s.len() as int) * (i64::MAX as int) == (p.len() as int) * (i64::MAX as int) + (i64::MAX as int)) by (nonlinear_arith)
            requires s.len() == p.len() + 1;
        assert forall|i: int| 0 <= i < s.len() && (#[trigger] s[i]) is Some implies (
            (match spec_seq_min_i64(s) { Some(mn) => mn <= s[i]->0, None => false })
                && (match spec_seq_max_i64(s) { Some(mx) => s[i]->0 <= mx, None => false })
        ) by {
            if i < p.len() {
                assert(p[i] == s[i]);
            }
        };
    }
}

pub struct FixedIntZmBuilder {
    pub null_count: u32,
    pub min_v: i64,
    pub max_v: i64,
    pub sum_v: i128,
    pub has_non_null: bool,
    pub chunk_has_nulls: bool,
    pub rows: Ghost<Seq<Option<i64>>>,
}

impl FixedIntZmBuilder {
    pub open spec fn well_formed(&self) -> bool {
        &&& self.rows@.len() <= u32::MAX as int
        &&& self.null_count as nat == spec_count_nulls(self.rows@)
        &&& self.chunk_has_nulls <==> spec_count_nulls(self.rows@) > 0
        &&& self.has_non_null <==> spec_seq_non_null_count(self.rows@) > 0
        &&& self.sum_v as int == spec_seq_sum_i128(self.rows@)
        &&& match spec_seq_min_i64(self.rows@) {
            Some(mn) => self.has_non_null && self.min_v == mn,
            None => !self.has_non_null,
        }
        &&& match spec_seq_max_i64(self.rows@) {
            Some(mx) => self.has_non_null && self.max_v == mx,
            None => !self.has_non_null,
        }
    }

    pub fn new() -> (res: Self)
        ensures
            res.well_formed(),
            res.rows@ =~= Seq::<Option<i64>>::empty(),
    {
        Self {
            null_count: 0,
            min_v: i64::MAX,
            max_v: i64::MIN,
            sum_v: 0,
            has_non_null: false,
            chunk_has_nulls: false,
            rows: Ghost(Seq::empty()),
        }
    }

    #[inline]
    pub fn push(&mut self, val: i64, ok: bool)
        requires
            old(self).well_formed(),
            old(self).rows@.len() < u32::MAX as int,
        ensures
            final(self).well_formed(),
            final(self).rows@ =~= old(self).rows@.push(if ok { Some(val) } else { None }),
    {
        let ghost next_rows = self.rows@.push(if ok { Some(val) } else { None });
        proof {
            lemma_non_null_plus_null_eq_len(self.rows@);
            lemma_seq_i64_bounds(self.rows@);
            assert(next_rows.drop_last() =~= self.rows@);
            assert(next_rows.last() == if ok { Some(val) } else { None });
        }
        if !ok {
            self.null_count += 1;
            self.chunk_has_nulls = true;
        } else {
            proof {
                let n = self.rows@.len() as int;
                assert((-(u32::MAX as int)) * (-(i64::MIN as int)) >= i128::MIN) by (nonlinear_arith);
                assert((n * (i64::MIN as int) + (val as int)) >= i128::MIN as int) by (nonlinear_arith)
                    requires 0 <= n < u32::MAX as int;
                assert((n * (i64::MAX as int) + (val as int)) <= i128::MAX as int) by (nonlinear_arith)
                    requires 0 <= n < u32::MAX as int;
            }
            self.sum_v += val as i128;
            if !self.has_non_null {
                self.min_v = val;
                self.max_v = val;
                self.has_non_null = true;
            } else {
                if val < self.min_v {
                    self.min_v = val;
                }
                if val > self.max_v {
                    self.max_v = val;
                }
            }
        }
        self.rows = Ghost(next_rows);
    }

    pub fn finish(self) -> (res: (FixedZoneMap, bool))
        requires
            self.well_formed(),
        ensures
            res.0.null_count as nat == spec_count_nulls(self.rows@),
            res.0.spec_min_i64() == match spec_seq_min_i64(self.rows@) { Some(v) => v, None => 0i64 },
            res.0.spec_max_i64() == match spec_seq_max_i64(self.rows@) { Some(v) => v, None => 0i64 },
            res.0.spec_sum_i128() == spec_seq_sum_i128(self.rows@),
            spec_fixed_zm_covers_i64(res.0, self.rows@),
            res.1 == (spec_count_nulls(self.rows@) > 0),
    {
        let min_i = if self.has_non_null { self.min_v } else { 0i64 };
        let max_i = if self.has_non_null { self.max_v } else { 0i64 };
        let min_raw = u64_to_le_bytes(min_i as u64);
        let max_raw = u64_to_le_bytes(max_i as u64);
        let sum_raw = i128_to_le_bytes(self.sum_v);
        let zm = FixedZoneMap {
            null_count: self.null_count,
            min_raw,
            max_raw,
            sum_raw,
        };
        proof {
            lemma_seq_i64_bounds(self.rows@);
            assert((min_i as u64) as i64 == min_i) by (bit_vector);
            assert((max_i as u64) as i64 == max_i) by (bit_vector);
        }
        (zm, self.chunk_has_nulls)
    }
}

pub proof fn lemma_seq_f64_invariants(s: Seq<Option<u64>>)
    ensures
        spec_seq_has_nan(s) <==> exists|i: int| 0 <= i < s.len() && (#[trigger] s[i]) is Some && spec_f64_is_nan(s[i]->0),
        spec_seq_has_non_nan(s) <==> exists|i: int| 0 <= i < s.len() && (#[trigger] s[i]) is Some && !spec_f64_is_nan(s[i]->0),
        spec_seq_min_non_nan_total_bits(s) is Some <==> spec_seq_has_non_nan(s),
        spec_seq_max_non_nan_total_bits(s) is Some <==> spec_seq_has_non_nan(s),
        spec_seq_min_non_nan_total_bits(s) matches Some(mn) ==> !spec_f64_is_nan(mn),
        spec_seq_max_non_nan_total_bits(s) matches Some(mx) ==> !spec_f64_is_nan(mx),
        forall|i: int| 0 <= i < s.len() && (#[trigger] s[i]) is Some && !spec_f64_is_nan(s[i]->0) ==> (
            (match spec_seq_min_non_nan_total_bits(s) {
                Some(mn) => spec_f64_total_cmp_bits(mn, s[i]->0) != Ordering::Greater,
                None => false,
            })
            && (match spec_seq_max_non_nan_total_bits(s) {
                Some(mx) => spec_f64_total_cmp_bits(s[i]->0, mx) != Ordering::Greater,
                None => false,
            })
        ),
        (spec_seq_has_nan(s) || spec_seq_has_non_nan(s)) <==> spec_seq_non_null_count(s) > 0,
        spec_seq_pg_min_f64_bits(s) is Some <==> spec_seq_non_null_count(s) > 0,
        spec_seq_pg_max_f64_bits(s) is Some <==> spec_seq_non_null_count(s) > 0,
        spec_seq_has_non_nan(s) ==> (
            match (spec_seq_pg_min_f64_bits(s), spec_seq_min_non_nan_total_bits(s)) {
                (Some(pmn), Some(tmn)) => spec_f64_pg_cmp_bits(tmn, pmn) == Ordering::Equal,
                _ => false,
            }
        ),
        (!spec_seq_has_non_nan(s) && spec_seq_has_nan(s)) ==> (
            match spec_seq_pg_min_f64_bits(s) {
                Some(pmn) => spec_f64_is_nan(pmn),
                None => false,
            }
        ),
        spec_seq_has_nan(s) ==> (
            match spec_seq_pg_max_f64_bits(s) {
                Some(pmx) => spec_f64_is_nan(pmx),
                None => false,
            }
        ),
        (!spec_seq_has_nan(s) && spec_seq_has_non_nan(s)) ==> (
            match (spec_seq_pg_max_f64_bits(s), spec_seq_max_non_nan_total_bits(s)) {
                (Some(pmx), Some(tmx)) => spec_f64_pg_cmp_bits(tmx, pmx) == Ordering::Equal,
                _ => false,
            }
        ),
    decreases s.len(),
{
    if s.len() > 0 {
        let p = s.drop_last();
        lemma_seq_f64_invariants(p);
        if let Some(b) = s.last() {
            if let Some(tmn) = spec_seq_min_non_nan_total_bits(p) {
                lemma_f64_total_cmp_laws(b, tmn, b);
                lemma_f64_pg_cmp_laws(b, tmn, b);
                if let Some(pmn) = spec_seq_pg_min_f64_bits(p) {
                    lemma_f64_pg_cmp_laws(tmn, pmn, b);
                    lemma_f64_pg_cmp_laws(pmn, b, tmn);
                    lemma_f64_pg_cmp_laws(b, pmn, tmn);
                    lemma_f64_pg_cmp_laws(tmn, b, pmn);
                    lemma_f64_pg_cmp_laws(pmn, tmn, b);
                    lemma_f64_pg_cmp_laws(b, tmn, pmn);
                }
            }
            if let Some(tmx) = spec_seq_max_non_nan_total_bits(p) {
                lemma_f64_total_cmp_laws(b, tmx, b);
                lemma_f64_pg_cmp_laws(b, tmx, b);
                if let Some(pmx) = spec_seq_pg_max_f64_bits(p) {
                    lemma_f64_pg_cmp_laws(tmx, pmx, b);
                    lemma_f64_pg_cmp_laws(pmx, b, tmx);
                    lemma_f64_pg_cmp_laws(b, pmx, tmx);
                    lemma_f64_pg_cmp_laws(tmx, b, pmx);
                    lemma_f64_pg_cmp_laws(pmx, tmx, b);
                    lemma_f64_pg_cmp_laws(b, tmx, pmx);
                }
            }
            if let Some(pmn) = spec_seq_pg_min_f64_bits(p) {
                if !spec_seq_has_non_nan(p) {
                    assert(spec_seq_non_null_count(p) > 0);
                    assert(spec_seq_has_nan(p));
                    assert(spec_f64_is_nan(pmn));
                }
                lemma_f64_pg_cmp_laws(pmn, b, pmn);
                lemma_f64_pg_cmp_laws(b, pmn, b);
            }
            if let Some(pmx) = spec_seq_pg_max_f64_bits(p) {
                lemma_f64_pg_cmp_laws(pmx, b, pmx);
                lemma_f64_pg_cmp_laws(b, pmx, b);
            }
            if !spec_f64_is_nan(b) {
                lemma_f64_pg_cmp_laws(b, b, b);
            }
        }
        assert forall|i: int| 0 <= i < s.len() && (#[trigger] s[i]) is Some && spec_f64_is_nan(s[i]->0)
            implies spec_seq_has_nan(s) by {
            if i < p.len() {
                assert(p[i] == s[i]);
            }
        };
        assert forall|i: int| 0 <= i < s.len() && (#[trigger] s[i]) is Some && !spec_f64_is_nan(s[i]->0)
            implies spec_seq_has_non_nan(s) by {
            if i < p.len() {
                assert(p[i] == s[i]);
            }
        };
        assert forall|i: int| 0 <= i < s.len() && (#[trigger] s[i]) is Some && !spec_f64_is_nan(s[i]->0)
            implies (
                (match spec_seq_min_non_nan_total_bits(s) {
                    Some(mn) => spec_f64_total_cmp_bits(mn, s[i]->0) != Ordering::Greater,
                    None => false,
                })
                && (match spec_seq_max_non_nan_total_bits(s) {
                    Some(mx) => spec_f64_total_cmp_bits(s[i]->0, mx) != Ordering::Greater,
                    None => false,
                })
            ) by {
            if i < p.len() {
                assert(p[i] == s[i]);
                if let (Some(b), Some(tmn_p), Some(tmn_s)) = (s.last(), spec_seq_min_non_nan_total_bits(p), spec_seq_min_non_nan_total_bits(s)) {
                    lemma_f64_total_cmp_laws(tmn_s, tmn_p, s[i]->0);
                }
                if let (Some(b), Some(tmx_p), Some(tmx_s)) = (s.last(), spec_seq_max_non_nan_total_bits(p), spec_seq_max_non_nan_total_bits(s)) {
                    lemma_f64_total_cmp_laws(s[i]->0, tmx_p, tmx_s);
                }
            } else {
                if let Some(tmn_s) = spec_seq_min_non_nan_total_bits(s) {
                    lemma_f64_total_cmp_laws(tmn_s, s[i]->0, tmn_s);
                }
                if let Some(tmx_s) = spec_seq_max_non_nan_total_bits(s) {
                    lemma_f64_total_cmp_laws(s[i]->0, tmx_s, tmx_s);
                }
            }
        };
    }
}

pub struct FixedF64ZmBuilder {
    pub null_count: u32,
    pub min_bits: u64,
    pub max_bits: u64,
    pub has_non_nan: bool,
    pub has_nan: bool,
    pub chunk_has_nulls: bool,
    pub rows: Ghost<Seq<Option<u64>>>,
}

impl FixedF64ZmBuilder {
    pub open spec fn well_formed(&self) -> bool {
        &&& self.rows@.len() <= u32::MAX as int
        &&& self.null_count as nat == spec_count_nulls(self.rows@)
        &&& self.chunk_has_nulls <==> spec_count_nulls(self.rows@) > 0
        &&& self.has_nan == spec_seq_has_nan(self.rows@)
        &&& self.has_non_nan == spec_seq_has_non_nan(self.rows@)
        &&& match spec_seq_min_non_nan_total_bits(self.rows@) {
            Some(mn) => self.has_non_nan && self.min_bits == mn && !spec_f64_is_nan(mn),
            None => !self.has_non_nan,
        }
        &&& match spec_seq_max_non_nan_total_bits(self.rows@) {
            Some(mx) => self.has_non_nan && self.max_bits == mx && !spec_f64_is_nan(mx),
            None => !self.has_non_nan,
        }
    }

    pub fn new() -> (res: Self)
        ensures
            res.well_formed(),
            res.rows@ =~= Seq::<Option<u64>>::empty(),
    {
        Self {
            null_count: 0,
            min_bits: 0,
            max_bits: 0,
            has_non_nan: false,
            has_nan: false,
            chunk_has_nulls: false,
            rows: Ghost(Seq::empty()),
        }
    }

    #[inline]
    pub fn push_bits(&mut self, bits: u64, ok: bool)
        requires
            old(self).well_formed(),
            old(self).rows@.len() < u32::MAX as int,
        ensures
            final(self).well_formed(),
            final(self).rows@ =~= old(self).rows@.push(if ok { Some(bits) } else { None }),
    {
        let ghost next_rows = self.rows@.push(if ok { Some(bits) } else { None });
        proof {
            lemma_non_null_plus_null_eq_len(self.rows@);
            lemma_seq_f64_invariants(self.rows@);
            assert(next_rows.drop_last() =~= self.rows@);
            assert(next_rows.last() == if ok { Some(bits) } else { None });
        }
        if !ok {
            self.null_count += 1;
            self.chunk_has_nulls = true;
        } else if f64_is_nan_bits(bits) {
            self.has_nan = true;
        } else {
            if !self.has_non_nan {
                self.min_bits = bits;
                self.max_bits = bits;
                self.has_non_nan = true;
            } else {
                if matches!(cmp_f64_total_bits(bits, self.min_bits), Ordering::Less) {
                    self.min_bits = bits;
                }
                if matches!(cmp_f64_total_bits(bits, self.max_bits), Ordering::Greater) {
                    self.max_bits = bits;
                }
            }
        }
        self.rows = Ghost(next_rows);
    }

    pub fn finish(self, sum_bits: u64) -> (res: (FixedZoneMap, bool))
        requires
            self.well_formed(),
        ensures
            res.0.null_count as nat == spec_count_nulls(self.rows@),
            res.0.spec_f64_has_nan() == spec_seq_has_nan(self.rows@),
            !res.0.spec_f64_overflow(),
            spec_seq_has_nan(self.rows@) ==> spec_f64_is_nan(res.0.spec_sum_f64_bits()),
            !spec_seq_has_nan(self.rows@) && spec_seq_has_non_nan(self.rows@)
                ==> res.0.spec_sum_f64_bits() == sum_bits,
            !spec_seq_has_nan(self.rows@) && !spec_seq_has_non_nan(self.rows@)
                ==> res.0.spec_sum_f64_bits() == 0u64,
            spec_seq_has_non_nan(self.rows@) ==> (
                Some(res.0.spec_min_f64_bits()) == spec_seq_min_non_nan_total_bits(self.rows@)
                && Some(res.0.spec_max_f64_bits()) == spec_seq_max_non_nan_total_bits(self.rows@)
                && !spec_f64_is_nan(res.0.spec_min_f64_bits())
                && !spec_f64_is_nan(res.0.spec_max_f64_bits())
            ),
            !spec_seq_has_non_nan(self.rows@) && spec_seq_has_nan(self.rows@) ==> (
                res.0.spec_min_f64_bits() == CANONICAL_NAN_BITS
                && res.0.spec_max_f64_bits() == CANONICAL_NAN_BITS
            ),
            !spec_seq_has_non_nan(self.rows@) && !spec_seq_has_nan(self.rows@) ==> (
                res.0.spec_min_f64_bits() == 0u64
                && res.0.spec_max_f64_bits() == 0u64
            ),
            spec_seq_non_null_count(self.rows@) > 0 ==> (
                (match spec_seq_pg_min_f64_bits(self.rows@) {
                    Some(pmn) => spec_f64_pg_cmp_bits(res.0.spec_min_f64_bits(), pmn) == Ordering::Equal,
                    None => false,
                })
                && (match spec_seq_pg_max_f64_bits(self.rows@) {
                    Some(pmx) => spec_f64_pg_cmp_bits(
                        if res.0.spec_f64_has_nan() { CANONICAL_NAN_BITS } else { res.0.spec_max_f64_bits() },
                        pmx,
                    ) == Ordering::Equal,
                    None => false,
                })
            ),
            spec_fixed_zm_covers_f64(res.0, self.rows@),
            res.1 == (spec_count_nulls(self.rows@) > 0),
    {
        self.finish_with_overflow(sum_bits, false)
    }

    pub fn finish_with_overflow(self, sum_bits: u64, overflowed: bool) -> (res: (FixedZoneMap, bool))
        requires
            self.well_formed(),
        ensures
            res.0.null_count as nat == spec_count_nulls(self.rows@),
            res.0.spec_f64_has_nan() == spec_seq_has_nan(self.rows@),
            res.0.spec_f64_overflow() == overflowed,
            spec_seq_has_nan(self.rows@) ==> spec_f64_is_nan(res.0.spec_sum_f64_bits()),
            !spec_seq_has_nan(self.rows@) && spec_seq_has_non_nan(self.rows@)
                ==> res.0.spec_sum_f64_bits() == sum_bits,
            !spec_seq_has_nan(self.rows@) && !spec_seq_has_non_nan(self.rows@)
                ==> res.0.spec_sum_f64_bits() == 0u64,
            spec_seq_has_non_nan(self.rows@) ==> (
                Some(res.0.spec_min_f64_bits()) == spec_seq_min_non_nan_total_bits(self.rows@)
                && Some(res.0.spec_max_f64_bits()) == spec_seq_max_non_nan_total_bits(self.rows@)
                && !spec_f64_is_nan(res.0.spec_min_f64_bits())
                && !spec_f64_is_nan(res.0.spec_max_f64_bits())
            ),
            !spec_seq_has_non_nan(self.rows@) && spec_seq_has_nan(self.rows@) ==> (
                res.0.spec_min_f64_bits() == CANONICAL_NAN_BITS
                && res.0.spec_max_f64_bits() == CANONICAL_NAN_BITS
            ),
            !spec_seq_has_non_nan(self.rows@) && !spec_seq_has_nan(self.rows@) ==> (
                res.0.spec_min_f64_bits() == 0u64
                && res.0.spec_max_f64_bits() == 0u64
            ),
            spec_seq_non_null_count(self.rows@) > 0 ==> (
                (match spec_seq_pg_min_f64_bits(self.rows@) {
                    Some(pmn) => spec_f64_pg_cmp_bits(res.0.spec_min_f64_bits(), pmn) == Ordering::Equal,
                    None => false,
                })
                && (match spec_seq_pg_max_f64_bits(self.rows@) {
                    Some(pmx) => spec_f64_pg_cmp_bits(
                        if res.0.spec_f64_has_nan() { CANONICAL_NAN_BITS } else { res.0.spec_max_f64_bits() },
                        pmx,
                    ) == Ordering::Equal,
                    None => false,
                })
            ),
            spec_fixed_zm_covers_f64(res.0, self.rows@),
            res.1 == (spec_count_nulls(self.rows@) > 0),
    {
        let min_out = if self.has_non_nan {
            self.min_bits
        } else if self.has_nan {
            CANONICAL_NAN_BITS
        } else {
            0u64
        };
        let max_out = if self.has_non_nan {
            self.max_bits
        } else if self.has_nan {
            CANONICAL_NAN_BITS
        } else {
            0u64
        };
        let sum_out = if self.has_nan {
            CANONICAL_NAN_BITS
        } else if self.has_non_nan {
            sum_bits
        } else {
            0u64
        };
        let min_raw = u64_to_le_bytes(min_out);
        let max_raw = u64_to_le_bytes(max_out);
        let s = u64_to_le_bytes(sum_out);
        let nan_flag: u8 = if self.has_nan { 1u8 } else { 0u8 };
        let ovf_flag: u8 = if overflowed { 1u8 } else { 0u8 };
        let sum_raw: [u8; 16] = [
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
            nan_flag, ovf_flag, 0u8, 0u8, 0u8, 0u8, 0u8, 0u8,
        ];
        let zm = FixedZoneMap {
            null_count: self.null_count,
            min_raw,
            max_raw,
            sum_raw,
        };
        proof {
            lemma_seq_f64_invariants(self.rows@);
            assert(sum_raw@.subrange(0, 8) =~= s@);
            assert(spec_f64_is_nan(CANONICAL_NAN_BITS)) by (bit_vector);
            assert(!spec_f64_is_nan(0u64)) by (bit_vector);
            lemma_f64_pg_cmp_laws(min_out, min_out, max_out);
        }
        (zm, self.chunk_has_nulls)
    }
}

pub open spec fn spec_opt_bool_seq_to_i64(
    vals: Seq<bool>,
    valids: Option<Seq<bool>>,
) -> Seq<Option<i64>> {
    Seq::new(vals.len(), |i: int| match valids {
        Some(vs) => if vs[i] { Some(if vals[i] { 1i64 } else { 0i64 }) } else { None },
        None => Some(if vals[i] { 1i64 } else { 0i64 }),
    })
}

pub open spec fn spec_opt_u64_seq(
    vals: Seq<u64>,
    valids: Option<Seq<bool>>,
) -> Seq<Option<u64>> {
    Seq::new(vals.len(), |i: int| match valids {
        Some(vs) => if vs[i] { Some(vals[i]) } else { None },
        None => Some(vals[i]),
    })
}

pub fn encode_bool_granule(
    vals: &[bool],
    valids: Option<&[bool]>,
    granule_buf: &mut Vec<u8>,
) -> (res: (FixedZoneMap, bool))
    requires
        vals@.len() <= 0x1FFF_FFFF,
        valids matches Some(vs) ==> vs@.len() == vals@.len(),
    ensures
        res.0.null_count as nat == spec_count_nulls(spec_opt_bool_seq_to_i64(vals@, match valids { Some(vs) => Some(vs@), None => None })),
        spec_fixed_zm_covers_i64(res.0, spec_opt_bool_seq_to_i64(vals@, match valids { Some(vs) => Some(vs@), None => None })),
        res.0.spec_sum_i128() == spec_seq_sum_i128(spec_opt_bool_seq_to_i64(vals@, match valids { Some(vs) => Some(vs@), None => None })),
{
    granule_buf.clear();
    let mut builder = FixedIntZmBuilder::new();
    let ghost target = spec_opt_bool_seq_to_i64(vals@, match valids { Some(vs) => Some(vs@), None => None });

    if let Some(vs) = valids {
        let mut any_null = false;
        let mut k: usize = 0;
        while k < vs.len()
            invariant_except_break
                0 <= k <= vs@.len(),
                !any_null,
                forall|j: int| 0 <= j < k ==> vs@[j],
            ensures
                any_null <==> exists|j: int| 0 <= j < vs@.len() && !vs@[j],
            decreases vs@.len() - k,
        {
            if !vs[k] {
                any_null = true;
                break;
            }
            k += 1;
        }
        if any_null {
            granule_buf.push(1);
            proof {
                assert(granule_buf@.len() + ((vs@.len() + 7) / 8) <= usize::MAX) by (nonlinear_arith)
                    requires granule_buf@.len() == 1, vs@.len() <= 0x1FFF_FFFF;
            }
            pack_bitmap(vs, granule_buf);
        } else {
            granule_buf.push(0);
        }
        let mut i: usize = 0;
        while i < vals.len()
            invariant
                0 <= i <= vals@.len() == vs@.len(),
                valids matches Some(vs2) && vs2@ =~= vs@,
                target =~= spec_opt_bool_seq_to_i64(vals@, Some(vs@)),
                target.len() == vals@.len(),
                vals@.len() <= 0x1FFF_FFFF,
                builder.well_formed(),
                builder.rows@ =~= target.subrange(0, i as int),
                granule_buf@.len() <= 1 + ((vs@.len() + 7) / 8),
            decreases vals@.len() - i,
        {
            let x: i64 = if vals[i] { 1i64 } else { 0i64 };
            let ok = vs[i];
            let ghost prev_rows = builder.rows@;
            assert(builder.rows@.len() == i);
            builder.push(x, ok);
            proof {
                let next_pref = target.subrange(0, (i + 1) as int);
                assert forall|j: int| 0 <= j < i implies next_pref.drop_last()[j] == prev_rows[j] by {
                    assert(next_pref.drop_last()[j] == target[j]);
                    assert(prev_rows[j] == target[j]);
                };
                assert(next_pref.drop_last() =~= prev_rows);
                assert(target[i as int] == if ok { Some(x) } else { None });
                assert(next_pref[i as int] == target[i as int]);
                assert(next_pref.last() == target[i as int]);
                assert(next_pref.last() == if ok { Some(x) } else { None });
                assert(builder.rows@ =~= next_pref);
            }
            i += 1;
        }
    } else {
        granule_buf.push(0);
        let mut i: usize = 0;
        while i < vals.len()
            invariant
                0 <= i <= vals@.len(),
                valids is None,
                target =~= spec_opt_bool_seq_to_i64(vals@, None),
                target.len() == vals@.len(),
                vals@.len() <= 0x1FFF_FFFF,
                builder.well_formed(),
                builder.rows@ =~= target.subrange(0, i as int),
                granule_buf@.len() == 1,
            decreases vals@.len() - i,
        {
            let x: i64 = if vals[i] { 1i64 } else { 0i64 };
            let ghost prev_rows = builder.rows@;
            assert(builder.rows@.len() == i);
            builder.push(x, true);
            proof {
                let next_pref = target.subrange(0, (i + 1) as int);
                assert forall|j: int| 0 <= j < i implies next_pref.drop_last()[j] == prev_rows[j] by {
                    assert(next_pref.drop_last()[j] == target[j]);
                    assert(prev_rows[j] == target[j]);
                };
                assert(next_pref.drop_last() =~= prev_rows);
                assert(target[i as int] == Some(x));
                assert(next_pref[i as int] == target[i as int]);
                assert(next_pref.last() == target[i as int]);
                assert(next_pref.last() == Some(x));
                assert(builder.rows@ =~= next_pref);
            }
            i += 1;
        }
    }
    proof {
        assert(target.subrange(0, vals@.len() as int) =~= target);
        assert(granule_buf@.len() + ((vals@.len() + 7) / 8) <= usize::MAX) by (nonlinear_arith)
            requires granule_buf@.len() <= 1 + ((vals@.len() + 7) / 8), vals@.len() <= 0x1FFF_FFFF;
    }
    pack_bitmap(vals, granule_buf);
    builder.finish()
}

pub fn encode_f64_bits_granule(
    vals_bits: &[u64],
    valids: Option<&[bool]>,
    sum_bits: u64,
    granule_buf: &mut Vec<u8>,
) -> (res: (FixedZoneMap, bool))
    requires
        vals_bits@.len() <= 0x1FFF_FFFF,
        valids matches Some(vs) ==> vs@.len() == vals_bits@.len(),
    ensures
        res.0.null_count as nat == spec_count_nulls(spec_opt_u64_seq(vals_bits@, match valids { Some(vs) => Some(vs@), None => None })),
        res.0.spec_f64_has_nan() == spec_seq_has_nan(spec_opt_u64_seq(vals_bits@, match valids { Some(vs) => Some(vs@), None => None })),
        spec_fixed_zm_covers_f64(res.0, spec_opt_u64_seq(vals_bits@, match valids { Some(vs) => Some(vs@), None => None })),
{
    granule_buf.clear();
    let mut builder = FixedF64ZmBuilder::new();
    let ghost target = spec_opt_u64_seq(vals_bits@, match valids { Some(vs) => Some(vs@), None => None });

    if let Some(vs) = valids {
        let mut any_null = false;
        let mut k: usize = 0;
        while k < vs.len()
            invariant_except_break
                0 <= k <= vs@.len(),
                !any_null,
                forall|j: int| 0 <= j < k ==> vs@[j],
            ensures
                any_null <==> exists|j: int| 0 <= j < vs@.len() && !vs@[j],
            decreases vs@.len() - k,
        {
            if !vs[k] {
                any_null = true;
                break;
            }
            k += 1;
        }
        if any_null {
            granule_buf.push(1);
            proof {
                assert(granule_buf@.len() + ((vs@.len() + 7) / 8) <= usize::MAX) by (nonlinear_arith)
                    requires granule_buf@.len() == 1, vs@.len() <= 0x1FFF_FFFF;
            }
            pack_bitmap(vs, granule_buf);
        } else {
            granule_buf.push(0);
        }
        let mut i: usize = 0;
        while i < vals_bits.len()
            invariant
                0 <= i <= vals_bits@.len() == vs@.len(),
                valids matches Some(vs2) && vs2@ =~= vs@,
                target =~= spec_opt_u64_seq(vals_bits@, Some(vs@)),
                target.len() == vals_bits@.len(),
                vals_bits@.len() <= 0x1FFF_FFFF,
                builder.well_formed(),
                builder.rows@ =~= target.subrange(0, i as int),
            decreases vals_bits@.len() - i,
        {
            let b = vals_bits[i];
            let ok = vs[i];
            let ghost prev_rows = builder.rows@;
            assert(builder.rows@.len() == i);
            builder.push_bits(b, ok);
            push_u64_le(granule_buf, b);
            proof {
                let next_pref = target.subrange(0, (i + 1) as int);
                assert forall|j: int| 0 <= j < i implies next_pref.drop_last()[j] == prev_rows[j] by {
                    assert(next_pref.drop_last()[j] == target[j]);
                    assert(prev_rows[j] == target[j]);
                };
                assert(next_pref.drop_last() =~= prev_rows);
                assert(target[i as int] == if ok { Some(b) } else { None });
                assert(next_pref[i as int] == target[i as int]);
                assert(next_pref.last() == target[i as int]);
                assert(next_pref.last() == if ok { Some(b) } else { None });
                assert(builder.rows@ =~= next_pref);
            }
            i += 1;
        }
    } else {
        granule_buf.push(0);
        let mut i: usize = 0;
        while i < vals_bits.len()
            invariant
                0 <= i <= vals_bits@.len(),
                valids is None,
                target =~= spec_opt_u64_seq(vals_bits@, None),
                target.len() == vals_bits@.len(),
                vals_bits@.len() <= 0x1FFF_FFFF,
                builder.well_formed(),
                builder.rows@ =~= target.subrange(0, i as int),
            decreases vals_bits@.len() - i,
        {
            let b = vals_bits[i];
            let ghost prev_rows = builder.rows@;
            assert(builder.rows@.len() == i);
            builder.push_bits(b, true);
            push_u64_le(granule_buf, b);
            proof {
                let next_pref = target.subrange(0, (i + 1) as int);
                assert forall|j: int| 0 <= j < i implies next_pref.drop_last()[j] == prev_rows[j] by {
                    assert(next_pref.drop_last()[j] == target[j]);
                    assert(prev_rows[j] == target[j]);
                };
                assert(next_pref.drop_last() =~= prev_rows);
                assert(target[i as int] == Some(b));
                assert(next_pref[i as int] == target[i as int]);
                assert(next_pref.last() == target[i as int]);
                assert(next_pref.last() == Some(b));
                assert(builder.rows@ =~= next_pref);
            }
            i += 1;
        }
    }
    proof {
        assert(target.subrange(0, vals_bits@.len() as int) =~= target);
    }
    builder.finish(sum_bits)
}

} // verus!

pub fn encode_int_granule<T: Copy>(
    vals: &[T],
    valids: Option<&[bool]>,
    to_i64: impl Fn(&T) -> i64,
    write_le: impl Fn(&T, &mut Vec<u8>),
    granule_buf: &mut Vec<u8>,
) -> (FixedZoneMap, bool) {
    granule_buf.clear();
    let mut builder = FixedIntZmBuilder::new();

    if let Some(vs) = valids {
        let chunk_has_nulls = vs.iter().any(|&b| !b);
        if chunk_has_nulls {
            granule_buf.push(1);
            pack_bitmap(vs, granule_buf);
        } else {
            granule_buf.push(0);
        }
        for (v, &ok) in vals.iter().zip(vs.iter()) {
            builder.push(to_i64(v), ok);
            write_le(v, granule_buf);
        }
    } else {
        granule_buf.push(0);
        for v in vals {
            builder.push(to_i64(v), true);
            write_le(v, granule_buf);
        }
    }

    builder.finish()
}

pub fn encode_f64_granule(
    vals: &[f64],
    valids: Option<&[bool]>,
    granule_buf: &mut Vec<u8>,
) -> (FixedZoneMap, bool) {
    granule_buf.clear();
    let mut builder = FixedF64ZmBuilder::new();
    let mut sum_v = 0.0f64;
    let mut overflowed = false;

    if let Some(vs) = valids {
        let chunk_has_nulls = vs.iter().any(|&b| !b);
        if chunk_has_nulls {
            granule_buf.push(1);
            pack_bitmap(vs, granule_buf);
        } else {
            granule_buf.push(0);
        }
        for (&v, &ok) in vals.iter().zip(vs.iter()) {
            if ok {
                let next = sum_v + v;
                if sum_v.is_finite() && v.is_finite() && next.is_infinite() {
                    overflowed = true;
                }
                sum_v = next;
            }
            builder.push_bits(v.to_bits(), ok);
            granule_buf.extend_from_slice(&v.to_le_bytes());
        }
    } else {
        granule_buf.push(0);
        for &v in vals {
            let next = sum_v + v;
            if sum_v.is_finite() && v.is_finite() && next.is_infinite() {
                overflowed = true;
            }
            sum_v = next;
            builder.push_bits(v.to_bits(), true);
            granule_buf.extend_from_slice(&v.to_le_bytes());
        }
    }

    builder.finish_with_overflow(sum_v.to_bits(), overflowed)
}

pub fn encode_utf8_dict_granule<'a>(
    n_rows: usize,
    mut get_opt: impl FnMut(usize) -> Option<(&'a [u8], u16)>,
    granule_buf: &mut Vec<u8>,
    valid_buf: &mut Vec<bool>,
    codes_buf: &mut Vec<u16>,
) -> (StringZoneMap, bool) {
    granule_buf.clear();
    valid_buf.clear();
    codes_buf.clear();

    let mut null_count = 0u32;
    let mut has_empty = false;
    let mut min_ne: Option<&[u8]> = None;
    let mut max_s: Option<&[u8]> = None;

    for r in 0..n_rows {
        match get_opt(r) {
            Some((b, code)) => {
                valid_buf.push(true);
                codes_buf.push(code);
                if b.is_empty() {
                    has_empty = true;
                } else {
                    min_ne = Some(match min_ne {
                        Some(cur) if cur <= b => cur,
                        _ => b,
                    });
                }
                max_s = Some(match max_s {
                    Some(cur) if cur >= b => cur,
                    _ => b,
                });
            }
            None => {
                valid_buf.push(false);
                codes_buf.push(0u16);
                null_count += 1;
            }
        }
    }

    let chunk_has_nulls = null_count > 0;
    if chunk_has_nulls {
        granule_buf.push(1);
        pack_bitmap(valid_buf, granule_buf);
    } else {
        granule_buf.push(0);
    }
    for &code in codes_buf.iter() {
        granule_buf.extend_from_slice(&code.to_le_bytes());
    }

    let zm = StringZoneMap::from_min_max_with_empty(null_count, has_empty, min_ne, max_s);
    (zm, chunk_has_nulls)
}

pub fn encode_string_dict_payload(
    dict_vals: &[&str],
    dict_bytes_hint: usize,
) -> Result<Vec<u8>, String> {
    let dict_count =
        u32::try_from(dict_vals.len()).map_err(|_| "dictionary count overflows u32".to_string())?;
    let header_bytes = dict_vals
        .len()
        .checked_add(1)
        .and_then(|n| n.checked_mul(4))
        .and_then(|n| n.checked_add(4))
        .ok_or_else(|| "dictionary header size overflow".to_string())?;
    let mut dict_raw =
        Vec::with_capacity(header_bytes.saturating_add(dict_bytes_hint.min(64 * 1024 * 1024)));
    dict_raw.extend_from_slice(&dict_count.to_le_bytes());
    let mut off = 0u32;
    dict_raw.extend_from_slice(&off.to_le_bytes());
    for s in dict_vals {
        let slen =
            u32::try_from(s.len()).map_err(|_| "dictionary string length overflow".to_string())?;
        off = off
            .checked_add(slen)
            .ok_or_else(|| "dictionary byte length overflow".to_string())?;
        dict_raw.extend_from_slice(&off.to_le_bytes());
    }
    for s in dict_vals {
        dict_raw.extend_from_slice(s.as_bytes());
    }
    Ok(dict_raw)
}

#[allow(clippy::too_many_arguments)]
pub fn encode_utf8_plain_granule<'a>(
    n_rows: usize,
    mut get_opt: impl FnMut(usize) -> Option<&'a str>,
    granule_buf: &mut Vec<u8>,
    valid_buf: &mut Vec<bool>,
    offsets_buf: &mut Vec<u32>,
    bytes_buf: &mut Vec<u8>,
    mut bf_granule: Option<&mut [u8; BLOOM_BYTES_PER_GRANULE]>,
) -> Result<(StringZoneMap, u32, usize), String> {
    granule_buf.clear();
    valid_buf.clear();
    offsets_buf.clear();
    bytes_buf.clear();

    let mut null_count = 0u32;
    let mut has_empty = false;
    let mut min_ne: Option<&[u8]> = None;
    let mut max_s: Option<&[u8]> = None;
    let mut max_str_len = 0usize;
    offsets_buf.push(0);

    for r in 0..n_rows {
        match get_opt(r) {
            Some(s) => {
                valid_buf.push(true);
                let b = s.as_bytes();
                if b.is_empty() {
                    has_empty = true;
                } else {
                    if b.len() > max_str_len {
                        max_str_len = b.len();
                    }
                    if let Some(bf) = bf_granule.as_deref_mut() {
                        trigram_bloom_insert(bf, b);
                    }
                    min_ne = Some(match min_ne {
                        Some(cur) if cur <= b => cur,
                        _ => b,
                    });
                }
                max_s = Some(match max_s {
                    Some(cur) if cur >= b => cur,
                    _ => b,
                });
                let next_len = bytes_buf
                    .len()
                    .checked_add(b.len())
                    .and_then(|n| u32::try_from(n).ok())
                    .ok_or_else(|| "utf8 plain granule exceeds u32::MAX bytes".to_string())?;
                bytes_buf.extend_from_slice(b);
                offsets_buf.push(next_len);
            }
            None => {
                valid_buf.push(false);
                null_count += 1;
                let cur_len = u32::try_from(bytes_buf.len())
                    .map_err(|_| "utf8 plain granule exceeds u32::MAX bytes".to_string())?;
                offsets_buf.push(cur_len);
            }
        }
    }

    if null_count > 0 {
        granule_buf.push(1 | 2);
        pack_bitmap(valid_buf, granule_buf);
    } else {
        granule_buf.push(2);
    }
    for i in 0..n_rows {
        let len = offsets_buf[i + 1] - offsets_buf[i];
        encode_varint_u32(len, granule_buf);
    }
    granule_buf.extend_from_slice(bytes_buf);

    let zm = StringZoneMap::from_min_max_with_empty(null_count, has_empty, min_ne, max_s);
    Ok((zm, null_count, max_str_len))
}

pub fn encode_len_subcolumn_granule(
    n_rows: usize,
    null_count: u32,
    max_str_len: usize,
    valid_buf: &[bool],
    offsets_buf: &[u32],
    bytes_buf: &[u8],
    len_granule_buf: &mut Vec<u8>,
) {
    len_granule_buf.clear();
    let all_ascii = bytes_buf.is_ascii();
    let is_u32 = max_str_len > u16::MAX as usize;
    let flags: u8 = u8::from(null_count > 0) | (u8::from(all_ascii) << 1) | (u8::from(is_u32) << 2);
    len_granule_buf.push(flags);
    if null_count > 0 {
        pack_bitmap(valid_buf, len_granule_buf);
    }
    if is_u32 {
        for i in 0..n_rows {
            let s = offsets_buf[i] as usize;
            let e = offsets_buf[i + 1] as usize;
            let clen = if all_ascii {
                (e - s) as u32
            } else {
                bytes_buf[s..e]
                    .iter()
                    .filter(|&&x| (x & 0xC0) != 0x80)
                    .count() as u32
            };
            len_granule_buf.extend_from_slice(&clen.to_le_bytes());
        }
    } else {
        for i in 0..n_rows {
            let s = offsets_buf[i] as usize;
            let e = offsets_buf[i + 1] as usize;
            let clen = if all_ascii {
                (e - s) as u16
            } else {
                bytes_buf[s..e]
                    .iter()
                    .filter(|&&x| (x & 0xC0) != 0x80)
                    .count() as u16
            };
            len_granule_buf.extend_from_slice(&clen.to_le_bytes());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::{MARK_ENTRY_BYTES, TARGET_BLOCK_BYTES};

    #[test]
    fn block_framing_marks_within_uncompressed_block() {
        let mut framing = BlockFraming::new(64);
        for _ in 0..5 {
            let payload = vec![7u8; 30];
            if framing.should_flush_before_push(payload.len()) {
                let comp_len = framing.pending_raw().len() / 2;
                framing.commit_flushed_block(comp_len).unwrap();
            }
            framing.push_granule_to_pending(&payload).unwrap();
            if framing.should_flush_after_push() {
                let comp_len = framing.pending_raw().len() / 2;
                framing.commit_flushed_block(comp_len).unwrap();
            }
        }
        if framing.has_pending() {
            let comp_len = framing.pending_raw().len() / 2;
            framing.commit_flushed_block(comp_len).unwrap();
        }
        let mrk = framing.mrk_buf();
        assert_eq!(mrk.len(), 5 * MARK_ENTRY_BYTES);
        for chunk in mrk.chunks_exact(MARK_ENTRY_BYTES) {
            let m = MarkEntry::read_from(chunk).unwrap();
            assert!(m.offset_in_block + m.granule_len <= m.uncompressed_len);
        }
        let _ = TARGET_BLOCK_BYTES;
    }
}
