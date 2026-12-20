//! Per-granule zone maps (`.mm`), sparse primary-key index (`primary.idx`),
//! and trigram Bloom filters for O(log G) granule pruning in Format v2.

use std::cmp::Ordering;

use vstd::prelude::*;
use vstd::slice::slice_subrange;
#[cfg(verus_keep_ghost)]
use vstd::utf8::{encode_utf8, valid_utf8};

use crate::codec::is_valid_utf8;
#[cfg(verus_keep_ghost)]
use crate::codec::spec_bit_is_set;
#[cfg(verus_keep_ghost)]
use crate::format::{
    lemma_from_le_u16_roundtrip, lemma_from_le_u32_roundtrip, lemma_from_le_u64_roundtrip,
    lemma_le_u16_roundtrip, lemma_le_u32_roundtrip, lemma_le_u64_roundtrip, spec_from_le_u16,
    spec_from_le_u32, spec_from_le_u64, spec_le_u16, spec_le_u32, spec_le_u64,
};
use crate::format::{
    push_u16_le, push_u32_le, push_u64_le, read_u16_le, read_u32_le, read_u64_le, ColType,
    STRING_ZM_ENTRY_BYTES, STRING_ZM_PREFIX_LEN,
};

verus! {

pub const VERIFIED_BLOOM_BYTES: usize = 8192;
pub const VERIFIED_FIXED_ZM_BYTES: usize = 36;

pub open spec fn spec_ord_rev(o: Ordering) -> Ordering {
    match o {
        Ordering::Less => Ordering::Greater,
        Ordering::Greater => Ordering::Less,
        Ordering::Equal => Ordering::Equal,
    }
}

pub open spec fn spec_trigram_bloom_bits(b0: u8, b1: u8, b2: u8) -> (nat, nat) {
    let w: u32 = (b0 as u32) | ((b1 as u32) << 8u32) | ((b2 as u32) << 16u32);
    let h: u32 = ((w as nat * 0x9E37_79B1nat) % 0x1_0000_0000nat) as u32;
    let h1: nat = (h >> 16u32) as nat;
    let h2: nat = ((h ^ (h >> 11u32)) & 0xFFFFu32) as nat;
    (h1, h2)
}

pub open spec fn spec_bloom_has_trigram(bf: Seq<u8>, b0: u8, b1: u8, b2: u8) -> bool {
    let (h1, h2) = spec_trigram_bloom_bits(b0, b1, b2);
    spec_bit_is_set(bf, h1 as int) && spec_bit_is_set(bf, h2 as int)
}

pub open spec fn spec_bloom_has_all_trigrams(bf: Seq<u8>, s: Seq<u8>) -> bool {
    forall|j: int| 0 <= j <= s.len() - 3 ==> spec_bloom_has_trigram(bf, #[trigger] s[j], s[j + 1], s[j + 2])
}

/// Two 16-bit hash positions (`0..65536`) for a 3-byte trigram from a single 32-bit multiply.
#[inline]
pub fn trigram_bloom_bits(b0: u8, b1: u8, b2: u8) -> (res: (usize, usize))
    ensures
        res.0 < 65536,
        res.1 < 65536,
        (res.0 >> 3) < 8192,
        (res.1 >> 3) < 8192,
        (res.0 & 7) < 8,
        (res.1 & 7) < 8,
        (res.0 as nat, res.1 as nat) == spec_trigram_bloom_bits(b0, b1, b2),
{
    let w: u32 = (b0 as u32) | ((b1 as u32) << 8) | ((b2 as u32) << 16);
    let h: u32 = w.wrapping_mul(0x9E37_79B1);
    let h1: usize = (h >> 16) as usize;
    let h2: usize = ((h ^ (h >> 11)) & 0xFFFF) as usize;
    proof {
        assert((h >> 16u32) < 65536u32) by (bit_vector);
        assert(((h ^ (h >> 11u32)) & 0xFFFFu32) < 65536u32) by (bit_vector);
        assert(h1 < 65536 && h2 < 65536);
        assert((h1 >> 3usize) < 8192usize) by (bit_vector)
            requires h1 < 65536usize;
        assert((h2 >> 3usize) < 8192usize) by (bit_vector)
            requires h2 < 65536usize;
        assert((h1 & 7usize) < 8usize) by (bit_vector);
        assert((h2 & 7usize) < 8usize) by (bit_vector);
    }
    (h1, h2)
}

proof fn lemma_bloom_set_bit_byte(orig: u8, bit_pos: u8, k: u8)
    requires
        bit_pos < 8u8,
        k < 8u8,
    ensures
        k == bit_pos ==> (((orig | (1u8 << bit_pos)) >> k) & 1u8) == 1u8,
        k != bit_pos ==> (((orig | (1u8 << bit_pos)) >> k) & 1u8) == ((orig >> k) & 1u8),
{
    assert(
        (bit_pos < 8u8 && k < 8u8 && k == bit_pos) ==> (((orig | (1u8 << bit_pos)) >> k) & 1u8) == 1u8
    ) by (bit_vector);
    assert(
        (bit_pos < 8u8 && k < 8u8 && k != bit_pos) ==> (((orig | (1u8 << bit_pos)) >> k) & 1u8) == ((orig >> k) & 1u8)
    ) by (bit_vector);
}

proof fn lemma_bloom_bit_unpack(h: usize)
    requires
        h < 65536usize,
    ensures
        (h >> 3usize) == (h as int) / 8,
        (h & 7usize) == (h as int) % 8,
        (h >> 3usize) < 8192usize,
        (h & 7usize) < 8usize,
{
    assert((h >> 3usize) == h / 8usize && (h & 7usize) == h % 8usize) by (bit_vector);
    assert((h >> 3usize) < 8192usize) by (bit_vector)
        requires h < 65536usize;
    assert((h & 7usize) < 8usize) by (bit_vector);
}

/// Insert all 3-byte trigrams of `s` into a 65,536-bit (8 KiB) Bloom filter slice.
pub fn trigram_bloom_insert_slice(bf: &mut [u8], s: &[u8])
    requires
        old(bf)@.len() >= VERIFIED_BLOOM_BYTES,
    ensures
        final(bf)@.len() == old(bf)@.len(),
        forall|k: int| 0 <= k < 65536 && spec_bit_is_set(old(bf)@, k) ==> spec_bit_is_set(final(bf)@, k),
        spec_bloom_has_all_trigrams(final(bf)@, s@),
{
    if s.len() < 3 {
        return;
    }
    let s0 = s[0];
    let s1 = s[1];
    let mut w: u32 = ((s0 as u32) << 8) | ((s1 as u32) << 16);
    proof {
        assert((w >> 8u32) == ((s0 as u32) | ((s1 as u32) << 8u32))) by (bit_vector)
            requires w == (((s0 as u32) << 8u32) | ((s1 as u32) << 16u32));
    }
    let mut i: usize = 2;
    while i < s.len()
        invariant
            2 <= i <= s@.len(),
            bf@.len() == old(bf)@.len(),
            bf@.len() >= VERIFIED_BLOOM_BYTES,
            (w >> 8u32) == ((s@[i - 2] as u32) | ((s@[i - 1] as u32) << 8u32)),
            forall|k: int| 0 <= k < 65536 && spec_bit_is_set(old(bf)@, k) ==> spec_bit_is_set(bf@, k),
            forall|j: int| 0 <= j < (i - 2) ==> spec_bloom_has_trigram(bf@, #[trigger] s@[j], s@[j + 1], s@[j + 2]),
        decreases s@.len() - i,
    {
        let ghost b0 = s@[i - 2];
        let ghost b1 = s@[i - 1];
        let b = s[i];
        let next_w: u32 = (w >> 8) | ((b as u32) << 16);
        proof {
            assert(next_w == ((b0 as u32) | ((b1 as u32) << 8u32) | ((b as u32) << 16u32))) by (bit_vector)
                requires
                    (w >> 8u32) == ((b0 as u32) | ((b1 as u32) << 8u32)),
                    next_w == ((w >> 8u32) | ((b as u32) << 16u32));
            assert((next_w >> 8u32) == ((b1 as u32) | ((b as u32) << 8u32))) by (bit_vector)
                requires
                    next_w == ((b0 as u32) | ((b1 as u32) << 8u32) | ((b as u32) << 16u32));
        }
        w = next_w;
        let h: u32 = w.wrapping_mul(0x9E37_79B1);
        let h1: usize = (h >> 16) as usize;
        let h2: usize = ((h ^ (h >> 11)) & 0xFFFF) as usize;
        proof {
            assert((h >> 16u32) < 65536u32) by (bit_vector);
            assert(((h ^ (h >> 11u32)) & 0xFFFFu32) < 65536u32) by (bit_vector);
            lemma_bloom_bit_unpack(h1);
            lemma_bloom_bit_unpack(h2);
            assert((h1 as nat, h2 as nat) == spec_trigram_bloom_bits(b0, b1, b));
        }

        let idx1 = h1 >> 3;
        let bit1 = (h1 & 7) as u8;
        let cur1 = bf[idx1];
        let ghost bf_before_1 = bf@;
        bf[idx1] = cur1 | (1u8 << bit1);
        proof {
            assert forall|k: int| 0 <= k < 65536 && spec_bit_is_set(bf_before_1, k)
                implies spec_bit_is_set(bf@, k) by {
                assert(0 <= k / 8 < 8192) by (nonlinear_arith)
                    requires 0 <= k < 65536;
                if k / 8 == idx1 as int {
                    lemma_bloom_set_bit_byte(cur1, bit1, (k % 8) as u8);
                } else {
                    assert(bf@[k / 8] == bf_before_1[k / 8]);
                }
            };
            lemma_bloom_set_bit_byte(cur1, bit1, bit1);
            assert(spec_bit_is_set(bf@, h1 as int));
        }

        let idx2 = h2 >> 3;
        let bit2 = (h2 & 7) as u8;
        let cur2 = bf[idx2];
        let ghost bf_before_2 = bf@;
        bf[idx2] = cur2 | (1u8 << bit2);
        proof {
            assert forall|k: int| 0 <= k < 65536 && spec_bit_is_set(bf_before_2, k)
                implies spec_bit_is_set(bf@, k) by {
                assert(0 <= k / 8 < 8192) by (nonlinear_arith)
                    requires 0 <= k < 65536;
                if k / 8 == idx2 as int {
                    lemma_bloom_set_bit_byte(cur2, bit2, (k % 8) as u8);
                } else {
                    assert(bf@[k / 8] == bf_before_2[k / 8]);
                }
            };
            lemma_bloom_set_bit_byte(cur2, bit2, bit2);
            assert(spec_bit_is_set(bf@, h2 as int));
            assert(spec_bit_is_set(bf@, h1 as int));
            assert(spec_bloom_has_trigram(bf@, b0, b1, b));
        }

        let ghost next_loop_w: u32 = ((b1 as u32) << 8u32) | ((b as u32) << 16u32);
        proof {
            assert(((b1 as u32) << 8u32) | ((b as u32) << 16u32)
                == (((((b0 as u32) | ((b1 as u32) << 8u32) | ((b as u32) << 16u32)) >> 8u32) << 8u32))) by (bit_vector);
        }
        i += 1;
    }
}

/// Insert all 3-byte trigrams of `s` into a 65,536-bit (8 KiB) per-granule Bloom filter.
#[inline]
pub fn trigram_bloom_insert(bf: &mut [u8; VERIFIED_BLOOM_BYTES], s: &[u8])
    ensures
        forall|k: int| 0 <= k < 65536 && spec_bit_is_set(old(bf)@, k) ==> spec_bit_is_set(final(bf)@, k),
        spec_bloom_has_all_trigrams(final(bf)@, s@),
{
    trigram_bloom_insert_slice(bf, s);
}

/// Returns `true` if `needle` (length >= 3) may appear in the granule represented by `bf`.
/// Zero false negatives: if `false`, NO row in the granule can contain `needle`.
#[inline]
pub fn trigram_bloom_may_contain(bf: &[u8], needle: &[u8]) -> (res: bool)
    ensures
        res <==> (
            needle@.len() < 3
            || bf@.len() < VERIFIED_BLOOM_BYTES
            || spec_bloom_has_all_trigrams(bf@, needle@)
        ),
{
    if needle.len() < 3 || bf.len() < VERIFIED_BLOOM_BYTES {
        return true;
    }
    let limit = needle.len() - 3;
    let mut i: usize = 0;
    while i <= limit
        invariant
            0 <= i <= limit + 1,
            limit == needle@.len() - 3,
            needle@.len() >= 3,
            bf@.len() >= VERIFIED_BLOOM_BYTES,
            forall|j: int| 0 <= j < i ==> spec_bloom_has_trigram(bf@, #[trigger] needle@[j], needle@[j + 1], needle@[j + 2]),
        decreases limit + 1 - i,
    {
        let (h1, h2) = trigram_bloom_bits(needle[i], needle[i + 1], needle[i + 2]);
        proof {
            lemma_bloom_bit_unpack(h1);
            lemma_bloom_bit_unpack(h2);
        }
        let b1 = (bf[h1 >> 3] & (1u8 << ((h1 & 7) as u8))) != 0u8;
        let b2 = (bf[h2 >> 3] & (1u8 << ((h2 & 7) as u8))) != 0u8;
        proof {
            let byte1 = bf@[(h1 as int) / 8];
            let k1 = ((h1 as int) % 8) as u8;
            assert(((byte1 & (1u8 << k1)) != 0u8) <==> (((byte1 >> k1) & 1u8) != 0u8)) by (bit_vector)
                requires k1 < 8u8;
            let byte2 = bf@[(h2 as int) / 8];
            let k2 = ((h2 as int) % 8) as u8;
            assert(((byte2 & (1u8 << k2)) != 0u8) <==> (((byte2 >> k2) & 1u8) != 0u8)) by (bit_vector)
                requires k2 < 8u8;
        }
        if !b1 || !b2 {
            return false;
        }
        i += 1;
    }
    true
}

pub proof fn lemma_trigram_bloom_substring_soundness(
    bf: Seq<u8>,
    s: Seq<u8>,
    needle: Seq<u8>,
    off: int,
)
    requires
        bf.len() >= VERIFIED_BLOOM_BYTES,
        0 <= off,
        off + needle.len() <= s.len(),
        needle =~= s.subrange(off, off + needle.len()),
        spec_bloom_has_all_trigrams(bf, s),
    ensures
        needle.len() < 3 || spec_bloom_has_all_trigrams(bf, needle),
{
    if needle.len() >= 3 {
        assert forall|j: int| 0 <= j <= needle.len() - 3 implies spec_bloom_has_trigram(
            bf,
            #[trigger] needle[j],
            needle[j + 1],
            needle[j + 2],
        ) by {
            assert(needle[j] == s[off + j]);
            assert(needle[j + 1] == s[off + j + 1]);
            assert(needle[j + 2] == s[off + j + 2]);
            assert(0 <= off + j <= s.len() - 3);
        };
    }
}

// =========================================================================
// Lexicographical byte ordering & StringZoneMap (R2.1 / F7)
// =========================================================================

pub open spec fn spec_bytes_cmp_from(a: Seq<u8>, b: Seq<u8>, idx: int) -> Ordering
    decreases a.len() + b.len() - idx,
{
    if idx < 0 {
        Ordering::Equal
    } else if idx >= a.len() && idx >= b.len() {
        Ordering::Equal
    } else if idx >= a.len() {
        Ordering::Less
    } else if idx >= b.len() {
        Ordering::Greater
    } else if a[idx] < b[idx] {
        Ordering::Less
    } else if a[idx] > b[idx] {
        Ordering::Greater
    } else {
        spec_bytes_cmp_from(a, b, idx + 1)
    }
}

pub open spec fn spec_bytes_cmp(a: Seq<u8>, b: Seq<u8>) -> Ordering {
    spec_bytes_cmp_from(a, b, 0)
}

proof fn lemma_bytes_cmp_from_refl(a: Seq<u8>, idx: int)
    requires
        0 <= idx,
    ensures
        spec_bytes_cmp_from(a, a, idx) == Ordering::Equal,
    decreases if idx >= a.len() { 0int } else { a.len() - idx },
{
    if idx < a.len() {
        lemma_bytes_cmp_from_refl(a, idx + 1);
    }
}

proof fn lemma_bytes_cmp_from_eq_iff(a: Seq<u8>, b: Seq<u8>, idx: int)
    requires
        0 <= idx <= a.len() && idx <= b.len(),
        a.subrange(0, idx) =~= b.subrange(0, idx),
    ensures
        spec_bytes_cmp_from(a, b, idx) == Ordering::Equal <==> a =~= b,
    decreases a.len() + b.len() - idx,
{
    if idx >= a.len() && idx >= b.len() {
        assert(a =~= a.subrange(0, idx));
        assert(b =~= b.subrange(0, idx));
    } else if idx < a.len() && idx < b.len() && a[idx] == b[idx] {
        assert(a.subrange(0, idx + 1) =~= b.subrange(0, idx + 1));
        lemma_bytes_cmp_from_eq_iff(a, b, idx + 1);
    } else if idx < a.len() && idx < b.len() {
        assert(a[idx] != b[idx]);
    } else {
        assert(a.len() != b.len());
    }
}

proof fn lemma_bytes_cmp_from_antisym(a: Seq<u8>, b: Seq<u8>, idx: int)
    requires
        0 <= idx,
    ensures
        spec_bytes_cmp_from(a, b, idx) == spec_ord_rev(spec_bytes_cmp_from(b, a, idx)),
    decreases if idx >= a.len() && idx >= b.len() { 0int } else { a.len() + b.len() - idx },
{
    if idx < a.len() && idx < b.len() && a[idx] == b[idx] {
        lemma_bytes_cmp_from_antisym(a, b, idx + 1);
    }
}

proof fn lemma_bytes_cmp_from_trans(a: Seq<u8>, b: Seq<u8>, c: Seq<u8>, idx: int)
    requires
        0 <= idx,
    ensures
        (spec_bytes_cmp_from(a, b, idx) == Ordering::Less
            && spec_bytes_cmp_from(b, c, idx) != Ordering::Greater)
            ==> spec_bytes_cmp_from(a, c, idx) == Ordering::Less,
        (spec_bytes_cmp_from(a, b, idx) != Ordering::Greater
            && spec_bytes_cmp_from(b, c, idx) == Ordering::Less)
            ==> spec_bytes_cmp_from(a, c, idx) == Ordering::Less,
        (spec_bytes_cmp_from(a, b, idx) != Ordering::Greater
            && spec_bytes_cmp_from(b, c, idx) != Ordering::Greater)
            ==> spec_bytes_cmp_from(a, c, idx) != Ordering::Greater,
    decreases if idx >= a.len() && idx >= b.len() && idx >= c.len() { 0int } else {
        a.len() + b.len() + c.len() - idx
    },
{
    if idx < a.len() && idx < b.len() && idx < c.len() && a[idx] == b[idx] && b[idx] == c[idx] {
        lemma_bytes_cmp_from_trans(a, b, c, idx + 1);
    }
}

pub proof fn lemma_bytes_cmp_total_order(a: Seq<u8>, b: Seq<u8>, c: Seq<u8>)
    ensures
        spec_bytes_cmp(a, a) == Ordering::Equal,
        spec_bytes_cmp(a, b) == Ordering::Equal <==> a =~= b,
        spec_bytes_cmp(a, b) == spec_ord_rev(spec_bytes_cmp(b, a)),
        (spec_bytes_cmp(a, b) == Ordering::Less && spec_bytes_cmp(b, c) != Ordering::Greater)
            ==> spec_bytes_cmp(a, c) == Ordering::Less,
        (spec_bytes_cmp(a, b) != Ordering::Greater && spec_bytes_cmp(b, c) == Ordering::Less)
            ==> spec_bytes_cmp(a, c) == Ordering::Less,
        (spec_bytes_cmp(a, b) != Ordering::Greater && spec_bytes_cmp(b, c) != Ordering::Greater)
            ==> spec_bytes_cmp(a, c) != Ordering::Greater,
{
    lemma_bytes_cmp_from_refl(a, 0);
    lemma_bytes_cmp_from_eq_iff(a, b, 0);
    lemma_bytes_cmp_from_antisym(a, b, 0);
    lemma_bytes_cmp_from_trans(a, b, c, 0);
}

#[inline]
pub fn bytes_cmp(a: &[u8], b: &[u8]) -> (ord: Ordering)
    ensures
        ord == spec_bytes_cmp(a@, b@),
{
    let min_len = if a.len() < b.len() { a.len() } else { b.len() };
    let mut i: usize = 0;
    while i < min_len
        invariant
            0 <= i <= min_len,
            min_len <= a@.len() && min_len <= b@.len(),
            min_len == if a@.len() < b@.len() { a@.len() } else { b@.len() },
            spec_bytes_cmp(a@, b@) == spec_bytes_cmp_from(a@, b@, i as int),
        decreases min_len - i,
    {
        if a[i] < b[i] {
            return Ordering::Less;
        }
        if a[i] > b[i] {
            return Ordering::Greater;
        }
        i += 1;
    }
    if a.len() < b.len() {
        Ordering::Less
    } else if a.len() > b.len() {
        Ordering::Greater
    } else {
        Ordering::Equal
    }
}

pub open spec fn spec_col_type_is_fixed_width(ct: ColType) -> bool {
    !(ct is Utf8)
}

#[inline]
pub fn col_type_is_fixed_width(ct: ColType) -> (res: bool)
    ensures
        res == spec_col_type_is_fixed_width(ct),
{
    !matches!(ct, ColType::Utf8)
}

// =========================================================================
// IEEE-754 F64 bit ordering & FixedZoneMap (R2.1 / R2.2 / R2.4)
// =========================================================================

pub const CANONICAL_NAN_BITS: u64 = 0x7FF8_0000_0000_0000u64;

pub open spec fn spec_from_le_i128(s: Seq<u8>) -> i128
    recommends
        s.len() >= 16,
{
    let lo = spec_from_le_u64(s.subrange(0, 8)) as u128;
    let hi = spec_from_le_u64(s.subrange(8, 16)) as u128;
    (lo | (hi << 64u128)) as i128
}

pub open spec fn spec_le_i128(x: i128) -> Seq<u8> {
    let u = x as u128;
    let lo = (u & 0xFFFF_FFFF_FFFF_FFFFu128) as u64;
    let hi = (u >> 64u128) as u64;
    spec_le_u64(lo) + spec_le_u64(hi)
}

pub proof fn lemma_le_i128_roundtrip(x: i128)
    ensures
        spec_le_i128(x).len() == 16,
        spec_from_le_i128(spec_le_i128(x)) == x,
{
    let u = x as u128;
    let lo = (u & 0xFFFF_FFFF_FFFF_FFFFu128) as u64;
    let hi = (u >> 64u128) as u64;
    lemma_le_u64_roundtrip(lo);
    lemma_le_u64_roundtrip(hi);
    let s = spec_le_i128(x);
    assert(s.subrange(0, 8) =~= spec_le_u64(lo));
    assert(s.subrange(8, 16) =~= spec_le_u64(hi));
    assert((((lo as u128) | ((hi as u128) << 64u128)) as i128) == x) by (bit_vector)
        requires
            u == x as u128,
            lo == (u & 0xFFFF_FFFF_FFFF_FFFFu128) as u64,
            hi == (u >> 64u128) as u64;
}

pub proof fn lemma_from_le_i128_roundtrip(s: Seq<u8>)
    requires
        s.len() >= 16,
    ensures
        spec_le_i128(spec_from_le_i128(s)) =~= s.subrange(0, 16),
{
    let s0 = s.subrange(0, 8);
    let s1 = s.subrange(8, 16);
    lemma_from_le_u64_roundtrip(s0);
    lemma_from_le_u64_roundtrip(s1);
    let lo = spec_from_le_u64(s0);
    let hi = spec_from_le_u64(s1);
    let x = ((lo as u128) | ((hi as u128) << 64u128)) as i128;
    assert(
        (((x as u128) & 0xFFFF_FFFF_FFFF_FFFFu128) as u64) == lo
        && (((x as u128) >> 64u128) as u64) == hi
    ) by (bit_vector)
        requires x == (((lo as u128) | ((hi as u128) << 64u128)) as i128);
    assert(spec_le_i128(x) =~= s0 + s1);
    assert(s0 + s1 =~= s.subrange(0, 16));
}

pub open spec fn spec_f64_is_nan(b: u64) -> bool {
    (b & 0x7FFF_FFFF_FFFF_FFFFu64) > 0x7FF0_0000_0000_0000u64
}

#[inline]
pub fn f64_is_nan_bits(b: u64) -> (res: bool)
    ensures
        res == spec_f64_is_nan(b),
{
    (b & 0x7FFF_FFFF_FFFF_FFFFu64) > 0x7FF0_0000_0000_0000u64
}

pub open spec fn spec_f64_is_zero(b: u64) -> bool {
    (b & 0x7FFF_FFFF_FFFF_FFFFu64) == 0u64
}

#[inline]
pub fn f64_is_zero_bits(b: u64) -> (res: bool)
    ensures
        res == spec_f64_is_zero(b),
{
    (b & 0x7FFF_FFFF_FFFF_FFFFu64) == 0u64
}

pub open spec fn spec_f64_total_key(b: u64) -> u64 {
    if (b & 0x8000_0000_0000_0000u64) != 0u64 {
        !b
    } else {
        b | 0x8000_0000_0000_0000u64
    }
}

#[inline]
pub fn f64_total_key(b: u64) -> (res: u64)
    ensures
        res == spec_f64_total_key(b),
{
    if (b & 0x8000_0000_0000_0000u64) != 0u64 {
        !b
    } else {
        b | 0x8000_0000_0000_0000u64
    }
}

pub open spec fn spec_f64_total_cmp_bits(a: u64, b: u64) -> Ordering {
    let ka = spec_f64_total_key(a);
    let kb = spec_f64_total_key(b);
    if ka < kb {
        Ordering::Less
    } else if ka > kb {
        Ordering::Greater
    } else {
        Ordering::Equal
    }
}

/// Exact IEEE-754 `f64::total_cmp` over raw `f64::to_bits()`.
#[inline]
pub fn cmp_f64_total_bits(a: u64, b: u64) -> (ord: Ordering)
    ensures
        ord == spec_f64_total_cmp_bits(a, b),
{
    let ka = f64_total_key(a);
    let kb = f64_total_key(b);
    if ka < kb {
        Ordering::Less
    } else if ka > kb {
        Ordering::Greater
    } else {
        Ordering::Equal
    }
}

pub proof fn lemma_f64_total_key_injective(a: u64, b: u64)
    ensures
        spec_f64_total_key(a) == spec_f64_total_key(b) ==> a == b,
{
    assert(
        (if (a & 0x8000_0000_0000_0000u64) != 0u64 { !a } else { a | 0x8000_0000_0000_0000u64 })
            == (if (b & 0x8000_0000_0000_0000u64) != 0u64 { !b } else { b | 0x8000_0000_0000_0000u64 })
        ==> a == b
    ) by (bit_vector);
}

pub proof fn lemma_f64_total_cmp_laws(a: u64, b: u64, c: u64)
    ensures
        spec_f64_total_cmp_bits(a, a) == Ordering::Equal,
        spec_f64_total_cmp_bits(a, b) == Ordering::Equal <==> a == b,
        spec_f64_total_cmp_bits(a, b) == spec_ord_rev(spec_f64_total_cmp_bits(b, a)),
        (spec_f64_total_cmp_bits(a, b) == Ordering::Less
            && spec_f64_total_cmp_bits(b, c) != Ordering::Greater)
            ==> spec_f64_total_cmp_bits(a, c) == Ordering::Less,
        (spec_f64_total_cmp_bits(a, b) != Ordering::Greater
            && spec_f64_total_cmp_bits(b, c) == Ordering::Less)
            ==> spec_f64_total_cmp_bits(a, c) == Ordering::Less,
        (spec_f64_total_cmp_bits(a, b) != Ordering::Greater
            && spec_f64_total_cmp_bits(b, c) != Ordering::Greater)
            ==> spec_f64_total_cmp_bits(a, c) != Ordering::Greater,
{
    lemma_f64_total_key_injective(a, b);
}

pub open spec fn spec_f64_pg_norm_bits(b: u64) -> u64 {
    if spec_f64_is_zero(b) {
        0u64
    } else {
        b
    }
}

pub open spec fn spec_f64_pg_cmp_bits(a: u64, b: u64) -> Ordering {
    let an = spec_f64_is_nan(a);
    let bn = spec_f64_is_nan(b);
    if an && bn {
        Ordering::Equal
    } else if an {
        Ordering::Greater
    } else if bn {
        Ordering::Less
    } else {
        spec_f64_total_cmp_bits(spec_f64_pg_norm_bits(a), spec_f64_pg_norm_bits(b))
    }
}

/// PostgreSQL `float8` total order over `f64::to_bits()`:
/// all `NaN`s are equal and `> +Infinity`; `-0.0 == +0.0`.
#[inline]
pub fn pg_f64_cmp_bits(a: u64, b: u64) -> (ord: Ordering)
    ensures
        ord == spec_f64_pg_cmp_bits(a, b),
{
    let an = f64_is_nan_bits(a);
    let bn = f64_is_nan_bits(b);
    if an && bn {
        Ordering::Equal
    } else if an {
        Ordering::Greater
    } else if bn {
        Ordering::Less
    } else {
        let na = if f64_is_zero_bits(a) { 0u64 } else { a };
        let nb = if f64_is_zero_bits(b) { 0u64 } else { b };
        cmp_f64_total_bits(na, nb)
    }
}

pub open spec fn spec_f64_pg_eq_bits(a: u64, b: u64) -> bool {
    spec_f64_pg_cmp_bits(a, b) == Ordering::Equal
}

pub open spec fn spec_canonical_pg_f64_bits(b: u64) -> u64 {
    if spec_f64_is_nan(b) {
        CANONICAL_NAN_BITS
    } else if spec_f64_is_zero(b) {
        0u64
    } else {
        b
    }
}

pub proof fn lemma_canonical_pg_f64_bits_iff(a: u64, b: u64)
    ensures
        spec_canonical_pg_f64_bits(a) == spec_canonical_pg_f64_bits(b)
            <==> spec_f64_pg_eq_bits(a, b),
{
    assert(spec_f64_is_nan(CANONICAL_NAN_BITS)) by (bit_vector);
    assert(!spec_f64_is_zero(CANONICAL_NAN_BITS)) by (bit_vector);
    assert(!spec_f64_is_nan(0u64)) by (bit_vector);
    assert(spec_f64_is_zero(0u64)) by (bit_vector);
    lemma_f64_total_cmp_laws(
        spec_f64_pg_norm_bits(a),
        spec_f64_pg_norm_bits(b),
        spec_f64_pg_norm_bits(b),
    );
}

/// Canonicalize `f64::to_bits()` under PostgreSQL `float8` equality:
/// all `NaN`s -> `CANONICAL_NAN_BITS`, `-0.0`/`+0.0` -> `0u64`, others unchanged.
#[inline]
pub fn canonical_pg_f64_bits_u64(b: u64) -> (res: u64)
    ensures
        res == spec_canonical_pg_f64_bits(b),
        spec_f64_pg_eq_bits(res, b),
{
    let res = if f64_is_nan_bits(b) {
        CANONICAL_NAN_BITS
    } else if f64_is_zero_bits(b) {
        0u64
    } else {
        b
    };
    proof {
        assert(spec_f64_is_nan(CANONICAL_NAN_BITS)) by (bit_vector);
        assert(!spec_f64_is_zero(CANONICAL_NAN_BITS)) by (bit_vector);
        assert(!spec_f64_is_nan(0u64)) by (bit_vector);
        assert(spec_f64_is_zero(0u64)) by (bit_vector);
        lemma_canonical_pg_f64_bits_iff(res, b);
    }
    res
}

pub proof fn lemma_f64_pg_cmp_laws(a: u64, b: u64, c: u64)
    ensures
        spec_f64_pg_cmp_bits(a, a) == Ordering::Equal,
        spec_f64_pg_cmp_bits(a, b) == spec_ord_rev(spec_f64_pg_cmp_bits(b, a)),
        (spec_f64_pg_cmp_bits(a, b) == Ordering::Less
            && spec_f64_pg_cmp_bits(b, c) != Ordering::Greater)
            ==> spec_f64_pg_cmp_bits(a, c) == Ordering::Less,
        (spec_f64_pg_cmp_bits(a, b) != Ordering::Greater
            && spec_f64_pg_cmp_bits(b, c) == Ordering::Less)
            ==> spec_f64_pg_cmp_bits(a, c) == Ordering::Less,
        (spec_f64_pg_cmp_bits(a, b) != Ordering::Greater
            && spec_f64_pg_cmp_bits(b, c) != Ordering::Greater)
            ==> spec_f64_pg_cmp_bits(a, c) != Ordering::Greater,
        (!spec_f64_is_nan(a) && !spec_f64_is_nan(b) && spec_f64_total_cmp_bits(a, b) != Ordering::Greater)
            ==> spec_f64_pg_cmp_bits(a, b) != Ordering::Greater,
        (!spec_f64_is_nan(a) && !spec_f64_is_nan(b) && spec_f64_total_cmp_bits(a, b) == Ordering::Less)
            ==> spec_f64_pg_cmp_bits(a, b) != Ordering::Greater,
        (!spec_f64_is_nan(a) && !spec_f64_is_nan(b)
            && !(spec_f64_is_zero(a) && spec_f64_is_zero(b))
            && spec_f64_total_cmp_bits(a, b) == Ordering::Less)
            ==> spec_f64_pg_cmp_bits(a, b) == Ordering::Less,
        (spec_f64_is_nan(a) && spec_f64_is_nan(b)) ==> spec_f64_pg_cmp_bits(a, b) == Ordering::Equal,
        (!spec_f64_is_nan(a) && spec_f64_is_nan(b)) ==> spec_f64_pg_cmp_bits(a, b) == Ordering::Less,
        (spec_f64_is_nan(a) && !spec_f64_is_nan(b)) ==> spec_f64_pg_cmp_bits(a, b) == Ordering::Greater,
{
    lemma_f64_total_cmp_laws(
        spec_f64_pg_norm_bits(a),
        spec_f64_pg_norm_bits(b),
        spec_f64_pg_norm_bits(c),
    );
    if !spec_f64_is_nan(a) && !spec_f64_is_nan(b) {
        let ka = spec_f64_total_key(a);
        let kb = spec_f64_total_key(b);
        let na = spec_f64_pg_norm_bits(a);
        let nb = spec_f64_pg_norm_bits(b);
        let kna = spec_f64_total_key(na);
        let knb = spec_f64_total_key(nb);
        assert(
            (!((a & 0x7FFF_FFFF_FFFF_FFFFu64) > 0x7FF0_0000_0000_0000u64)
                && !((b & 0x7FFF_FFFF_FFFF_FFFFu64) > 0x7FF0_0000_0000_0000u64)
                && ka <= kb)
            ==> kna <= knb
        ) by (bit_vector)
            requires
                ka == (if (a & 0x8000_0000_0000_0000u64) != 0u64 { !a } else { a | 0x8000_0000_0000_0000u64 }),
                kb == (if (b & 0x8000_0000_0000_0000u64) != 0u64 { !b } else { b | 0x8000_0000_0000_0000u64 }),
                na == (if (a & 0x7FFF_FFFF_FFFF_FFFFu64) == 0u64 { 0u64 } else { a }),
                nb == (if (b & 0x7FFF_FFFF_FFFF_FFFFu64) == 0u64 { 0u64 } else { b }),
                kna == (if (na & 0x8000_0000_0000_0000u64) != 0u64 { !na } else { na | 0x8000_0000_0000_0000u64 }),
                knb == (if (nb & 0x8000_0000_0000_0000u64) != 0u64 { !nb } else { nb | 0x8000_0000_0000_0000u64 });
        assert(
            (!((a & 0x7FFF_FFFF_FFFF_FFFFu64) > 0x7FF0_0000_0000_0000u64)
                && !((b & 0x7FFF_FFFF_FFFF_FFFFu64) > 0x7FF0_0000_0000_0000u64)
                && ka < kb)
            ==> kna <= knb
        ) by (bit_vector)
            requires
                ka == (if (a & 0x8000_0000_0000_0000u64) != 0u64 { !a } else { a | 0x8000_0000_0000_0000u64 }),
                kb == (if (b & 0x8000_0000_0000_0000u64) != 0u64 { !b } else { b | 0x8000_0000_0000_0000u64 }),
                na == (if (a & 0x7FFF_FFFF_FFFF_FFFFu64) == 0u64 { 0u64 } else { a }),
                nb == (if (b & 0x7FFF_FFFF_FFFF_FFFFu64) == 0u64 { 0u64 } else { b }),
                kna == (if (na & 0x8000_0000_0000_0000u64) != 0u64 { !na } else { na | 0x8000_0000_0000_0000u64 }),
                knb == (if (nb & 0x8000_0000_0000_0000u64) != 0u64 { !nb } else { nb | 0x8000_0000_0000_0000u64 });
        assert(
            (!((a & 0x7FFF_FFFF_FFFF_FFFFu64) > 0x7FF0_0000_0000_0000u64)
                && !((b & 0x7FFF_FFFF_FFFF_FFFFu64) > 0x7FF0_0000_0000_0000u64)
                && !((a & 0x7FFF_FFFF_FFFF_FFFFu64) == 0u64 && (b & 0x7FFF_FFFF_FFFF_FFFFu64) == 0u64)
                && ka < kb)
            ==> kna < knb
        ) by (bit_vector)
            requires
                ka == (if (a & 0x8000_0000_0000_0000u64) != 0u64 { !a } else { a | 0x8000_0000_0000_0000u64 }),
                kb == (if (b & 0x8000_0000_0000_0000u64) != 0u64 { !b } else { b | 0x8000_0000_0000_0000u64 }),
                na == (if (a & 0x7FFF_FFFF_FFFF_FFFFu64) == 0u64 { 0u64 } else { a }),
                nb == (if (b & 0x7FFF_FFFF_FFFF_FFFFu64) == 0u64 { 0u64 } else { b }),
                kna == (if (na & 0x8000_0000_0000_0000u64) != 0u64 { !na } else { na | 0x8000_0000_0000_0000u64 }),
                knb == (if (nb & 0x8000_0000_0000_0000u64) != 0u64 { !nb } else { nb | 0x8000_0000_0000_0000u64 });
    }
}

pub open spec fn spec_pg_f64_min_bits(a: u64, b: u64) -> u64 {
    if spec_f64_pg_cmp_bits(a, b) == Ordering::Greater {
        b
    } else {
        a
    }
}

pub open spec fn spec_pg_f64_max_bits(a: u64, b: u64) -> u64 {
    if spec_f64_pg_cmp_bits(a, b) == Ordering::Less {
        b
    } else {
        a
    }
}

#[inline]
pub fn pg_f64_min_bits(a: u64, b: u64) -> (res: u64)
    ensures
        res == spec_pg_f64_min_bits(a, b),
        spec_f64_pg_cmp_bits(res, a) != Ordering::Greater,
        spec_f64_pg_cmp_bits(res, b) != Ordering::Greater,
{
    proof {
        lemma_f64_pg_cmp_laws(a, b, a);
    }
    if matches!(pg_f64_cmp_bits(a, b), Ordering::Greater) {
        b
    } else {
        a
    }
}

#[inline]
pub fn pg_f64_max_bits(a: u64, b: u64) -> (res: u64)
    ensures
        res == spec_pg_f64_max_bits(a, b),
        spec_f64_pg_cmp_bits(res, a) != Ordering::Less,
        spec_f64_pg_cmp_bits(res, b) != Ordering::Less,
{
    proof {
        lemma_f64_pg_cmp_laws(a, b, a);
    }
    if matches!(pg_f64_cmp_bits(a, b), Ordering::Less) {
        b
    } else {
        a
    }
}

/// Per-granule zone map for fixed-width columns (36 bytes/granule).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FixedZoneMap {
    pub null_count: u32,
    /// Raw little-endian 8-byte representation (i64 for ints/date/ts/bool, f64::to_bits for f64).
    pub min_raw: [u8; 8],
    pub max_raw: [u8; 8],
    /// Raw little-endian 16-byte sum (`i128` for integer/date/ts/bool; for `F64`, low 8 bytes store
    /// `f64::to_bits()` sum, `sum_raw[8]` stores `has_nan` as `0u8`/`1u8`, and `sum_raw[9]` stores
    /// `f64_overflow` as `0u8`/`1u8`).
    pub sum_raw: [u8; 16],
}

pub open spec fn spec_fixed_zm_to_bytes(zm: FixedZoneMap) -> Seq<u8> {
    spec_le_u32(zm.null_count) + zm.min_raw@ + zm.max_raw@ + zm.sum_raw@
}

pub open spec fn spec_fixed_zm_from_bytes(s: Seq<u8>) -> FixedZoneMap
    recommends
        s.len() >= VERIFIED_FIXED_ZM_BYTES,
{
    FixedZoneMap {
        null_count: spec_from_le_u32(s.subrange(0, 4)),
        min_raw: [s[4], s[5], s[6], s[7], s[8], s[9], s[10], s[11]],
        max_raw: [s[12], s[13], s[14], s[15], s[16], s[17], s[18], s[19]],
        sum_raw: [
            s[20], s[21], s[22], s[23], s[24], s[25], s[26], s[27],
            s[28], s[29], s[30], s[31], s[32], s[33], s[34], s[35],
        ],
    }
}

pub proof fn lemma_fixed_zm_roundtrip(zm: FixedZoneMap)
    ensures
        spec_fixed_zm_to_bytes(zm).len() == VERIFIED_FIXED_ZM_BYTES,
        spec_fixed_zm_from_bytes(spec_fixed_zm_to_bytes(zm)) =~= zm,
{
    lemma_le_u32_roundtrip(zm.null_count);
    let s = spec_fixed_zm_to_bytes(zm);
    let dec = spec_fixed_zm_from_bytes(s);
    assert(s.subrange(0, 4) =~= spec_le_u32(zm.null_count));
    assert(s.subrange(4, 12) =~= zm.min_raw@);
    assert(s.subrange(12, 20) =~= zm.max_raw@);
    assert(s.subrange(20, 36) =~= zm.sum_raw@);
    assert(dec.min_raw@ =~= zm.min_raw@);
    assert(dec.max_raw@ =~= zm.max_raw@);
    assert(dec.sum_raw@ =~= zm.sum_raw@);
    assert(dec.min_raw =~= zm.min_raw);
    assert(dec.max_raw =~= zm.max_raw);
    assert(dec.sum_raw =~= zm.sum_raw);
}

impl FixedZoneMap {
    pub open spec fn spec_min_i64(&self) -> i64 {
        spec_from_le_u64(self.min_raw@) as i64
    }

    pub open spec fn spec_max_i64(&self) -> i64 {
        spec_from_le_u64(self.max_raw@) as i64
    }

    pub open spec fn spec_sum_i128(&self) -> i128 {
        spec_from_le_i128(self.sum_raw@)
    }

    pub open spec fn spec_min_f64_bits(&self) -> u64 {
        spec_from_le_u64(self.min_raw@)
    }

    pub open spec fn spec_max_f64_bits(&self) -> u64 {
        spec_from_le_u64(self.max_raw@)
    }

    pub open spec fn spec_sum_f64_bits(&self) -> u64 {
        spec_from_le_u64(self.sum_raw@.subrange(0, 8))
    }

    pub open spec fn spec_f64_has_nan(&self) -> bool {
        self.sum_raw@[8] != 0u8
            || spec_f64_is_nan(self.spec_min_f64_bits())
            || spec_f64_is_nan(self.spec_max_f64_bits())
    }

    pub open spec fn spec_f64_overflow(&self) -> bool {
        self.sum_raw@[9] != 0u8
    }

    pub fn write_to(&self, buf: &mut Vec<u8>)
        ensures
            final(buf)@ =~= old(buf)@ + spec_fixed_zm_to_bytes(*self),
    {
        push_u32_le(buf, self.null_count);
        let s_min = slice_subrange(&self.min_raw, 0, 8);
        let s_max = slice_subrange(&self.max_raw, 0, 8);
        let s_sum = slice_subrange(&self.sum_raw, 0, 16);
        buf.extend_from_slice(s_min);
        buf.extend_from_slice(s_max);
        buf.extend_from_slice(s_sum);
        proof {
            assert(s_min@ =~= self.min_raw@);
            assert(s_max@ =~= self.max_raw@);
            assert(s_sum@ =~= self.sum_raw@);
        }
    }

    pub fn read_from(slice: &[u8]) -> (res: Self)
        requires
            slice@.len() >= VERIFIED_FIXED_ZM_BYTES,
        ensures
            res == spec_fixed_zm_from_bytes(slice@.subrange(0, VERIFIED_FIXED_ZM_BYTES as int)),
    {
        let null_count = read_u32_le(slice, 0);
        let min_raw: [u8; 8] = [
            slice[4], slice[5], slice[6], slice[7], slice[8], slice[9], slice[10], slice[11],
        ];
        let max_raw: [u8; 8] = [
            slice[12], slice[13], slice[14], slice[15], slice[16], slice[17], slice[18], slice[19],
        ];
        let sum_raw: [u8; 16] = [
            slice[20], slice[21], slice[22], slice[23], slice[24], slice[25], slice[26], slice[27],
            slice[28], slice[29], slice[30], slice[31], slice[32], slice[33], slice[34], slice[35],
        ];
        proof {
            let sub = slice@.subrange(0, VERIFIED_FIXED_ZM_BYTES as int);
            assert(sub.subrange(0, 4) =~= slice@.subrange(0, 4));
        }
        Self {
            null_count,
            min_raw,
            max_raw,
            sum_raw,
        }
    }

    #[inline]
    pub fn min_i64(&self) -> (res: i64)
        ensures
            res == self.spec_min_i64(),
    {
        let s = slice_subrange(&self.min_raw, 0, 8);
        proof {
            assert(s@.subrange(0, 8) =~= self.min_raw@);
        }
        read_u64_le(s, 0) as i64
    }

    #[inline]
    pub fn max_i64(&self) -> (res: i64)
        ensures
            res == self.spec_max_i64(),
    {
        let s = slice_subrange(&self.max_raw, 0, 8);
        proof {
            assert(s@.subrange(0, 8) =~= self.max_raw@);
        }
        read_u64_le(s, 0) as i64
    }

    #[inline]
    pub fn sum_i128(&self) -> (res: i128)
        ensures
            res == self.spec_sum_i128(),
    {
        let s = slice_subrange(&self.sum_raw, 0, 16);
        let lo = read_u64_le(s, 0) as u128;
        let hi = read_u64_le(s, 8) as u128;
        proof {
            assert(s@.subrange(0, 8) =~= self.sum_raw@.subrange(0, 8));
            assert(s@.subrange(8, 16) =~= self.sum_raw@.subrange(8, 16));
        }
        (lo | (hi << 64u128)) as i128
    }

    #[inline]
    pub fn min_f64_bits(&self) -> (res: u64)
        ensures
            res == self.spec_min_f64_bits(),
    {
        let s = slice_subrange(&self.min_raw, 0, 8);
        proof {
            assert(s@.subrange(0, 8) =~= self.min_raw@);
        }
        read_u64_le(s, 0)
    }

    #[inline]
    pub fn max_f64_bits(&self) -> (res: u64)
        ensures
            res == self.spec_max_f64_bits(),
    {
        let s = slice_subrange(&self.max_raw, 0, 8);
        proof {
            assert(s@.subrange(0, 8) =~= self.max_raw@);
        }
        read_u64_le(s, 0)
    }

    #[inline]
    pub fn sum_f64_bits(&self) -> (res: u64)
        ensures
            res == self.spec_sum_f64_bits(),
    {
        let s = slice_subrange(&self.sum_raw, 0, 8);
        proof {
            assert(s@.subrange(0, 8) =~= self.sum_raw@.subrange(0, 8));
        }
        read_u64_le(s, 0)
    }

    #[inline]
    pub fn f64_has_nan(&self) -> (res: bool)
        ensures
            res == self.spec_f64_has_nan(),
    {
        self.sum_raw[8] != 0u8
            || f64_is_nan_bits(self.min_f64_bits())
            || f64_is_nan_bits(self.max_f64_bits())
    }

    #[inline]
    pub fn f64_overflow(&self) -> (res: bool)
        ensures
            res == self.spec_f64_overflow(),
    {
        self.sum_raw[9] != 0u8
    }
}

/// Per-granule sound prefix zone map for UTF-8 string columns (40 bytes/granule).
/// `min_prefix` is a truncated lower bound; `max_prefix` is incremented if truncated
/// (or flagged `max_unbounded` when `max_len == u16::MAX` and all 16 bytes are 0xFF).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StringZoneMap {
    pub null_count: u32,
    pub min_prefix_len: u16,
    pub max_prefix_len: u16, // u16::MAX signals unbounded upper bound
    pub min_prefix: [u8; STRING_ZM_PREFIX_LEN],
    pub max_prefix: [u8; STRING_ZM_PREFIX_LEN],
}

pub const STRING_ZM_HAS_EMPTY_BIT: u16 = 0x8000;
pub const STRING_ZM_LEN_MASK: u16 = 0x7FFF;

pub open spec fn spec_string_zm_lengths_valid(min_prefix_len: u16, max_prefix_len: u16) -> bool {
    (min_prefix_len & 0x7FFFu16) <= 16u16
        && (max_prefix_len <= 16u16 || max_prefix_len == u16::MAX)
}

pub open spec fn spec_string_zm_to_bytes(zm: StringZoneMap) -> Seq<u8> {
    spec_le_u32(zm.null_count)
        + spec_le_u16(zm.min_prefix_len)
        + spec_le_u16(zm.max_prefix_len)
        + zm.min_prefix@
        + zm.max_prefix@
}

pub proof fn lemma_prefix_trunc_le(b: Seq<u8>, n: nat)
    requires
        n <= b.len(),
    ensures
        spec_bytes_cmp(b.subrange(0, n as int), b) != Ordering::Greater,
{
    let p = b.subrange(0, n as int);
    lemma_prefix_trunc_le_from(p, b, 0);
}

proof fn lemma_prefix_trunc_le_from(p: Seq<u8>, b: Seq<u8>, idx: int)
    requires
        0 <= idx <= p.len() <= b.len(),
        forall|k: int| 0 <= k < p.len() ==> p[k] == b[k],
    ensures
        spec_bytes_cmp_from(p, b, idx) != Ordering::Greater,
    decreases p.len() - idx,
{
    if idx < p.len() {
        lemma_prefix_trunc_le_from(p, b, idx + 1);
    }
}

pub proof fn lemma_prefix_carry_gt(b: Seq<u8>, p_inc: Seq<u8>, k: int, x: Seq<u8>)
    requires
        b.len() > STRING_ZM_PREFIX_LEN,
        p_inc.len() == STRING_ZM_PREFIX_LEN,
        0 <= k < STRING_ZM_PREFIX_LEN,
        forall|j: int| 0 <= j < k ==> p_inc[j] == b[j],
        b[k] < 0xFFu8,
        p_inc[k] == (b[k] + 1) as u8,
        spec_bytes_cmp(x, b) != Ordering::Greater,
    ensures
        spec_bytes_cmp(x, p_inc) == Ordering::Less,
{
    lemma_prefix_carry_gt_from(b, p_inc, k, x, 0);
}

proof fn lemma_prefix_carry_gt_from(b: Seq<u8>, p_inc: Seq<u8>, k: int, x: Seq<u8>, idx: int)
    requires
        b.len() > STRING_ZM_PREFIX_LEN,
        p_inc.len() == STRING_ZM_PREFIX_LEN,
        0 <= idx <= k < STRING_ZM_PREFIX_LEN,
        forall|j: int| 0 <= j < k ==> p_inc[j] == b[j],
        b[k] < 0xFFu8,
        p_inc[k] == (b[k] + 1) as u8,
        spec_bytes_cmp_from(x, b, idx) != Ordering::Greater,
    ensures
        spec_bytes_cmp_from(x, p_inc, idx) == Ordering::Less,
    decreases k - idx,
{
    if idx >= x.len() {
        // x ended before idx <= k < p_inc.len(), so x < p_inc
    } else if idx == k {
        assert(x[k] <= b[k]);
        assert(x[k] < p_inc[k]);
    } else if x[idx] < b[idx] {
        assert(x[idx] < p_inc[idx]);
    } else {
        assert(x[idx] == b[idx]);
        assert(x[idx] == p_inc[idx]);
        lemma_prefix_carry_gt_from(b, p_inc, k, x, idx + 1);
    }
}

pub open spec fn spec_count_nulls<T>(rows: Seq<Option<T>>) -> nat
    decreases rows.len(),
{
    if rows.len() == 0 {
        0nat
    } else {
        spec_count_nulls(rows.drop_last()) + (if rows.last() is None { 1nat } else { 0nat })
    }
}

pub open spec fn spec_string_zm_covers(zm: StringZoneMap, rows: Seq<Option<Seq<u8>>>) -> bool {
    &&& zm.well_formed()
    &&& zm.null_count as nat == spec_count_nulls(rows)
    &&& (zm.spec_has_empty() <==> exists|i: int|
        0 <= i < rows.len() && rows[i] == Some(Seq::<u8>::empty()))
    &&& forall|i: int| 0 <= i < rows.len() && (#[trigger] rows[i]) is Some ==> {
        let s = rows[i]->0;
        &&& spec_bytes_cmp(zm.spec_min_bytes(), s) != Ordering::Greater
        &&& (s.len() > 0 ==> (
            zm.spec_min_non_empty_bytes() matches Some(mn)
                && spec_bytes_cmp(mn, s) != Ordering::Greater
        ))
        &&& (zm.spec_max_bytes() matches Some(mx) ==> spec_bytes_cmp(s, mx) != Ordering::Greater)
    }
}

impl StringZoneMap {
    pub open spec fn well_formed(&self) -> bool {
        spec_string_zm_lengths_valid(self.min_prefix_len, self.max_prefix_len)
    }

    pub open spec fn spec_has_empty(&self) -> bool {
        (self.min_prefix_len & STRING_ZM_HAS_EMPTY_BIT) != 0u16
    }

    pub open spec fn spec_min_bytes(&self) -> Seq<u8> {
        if self.spec_has_empty() {
            seq![]
        } else {
            let raw_len = (self.min_prefix_len & STRING_ZM_LEN_MASK) as int;
            let len = if raw_len <= STRING_ZM_PREFIX_LEN as int { raw_len } else { 0int };
            self.min_prefix@.subrange(0, len)
        }
    }

    pub open spec fn spec_min_non_empty_bytes(&self) -> Option<Seq<u8>> {
        let raw_len = (self.min_prefix_len & STRING_ZM_LEN_MASK) as int;
        if raw_len == 0 || raw_len > STRING_ZM_PREFIX_LEN as int {
            None
        } else {
            Some(self.min_prefix@.subrange(0, raw_len))
        }
    }

    pub open spec fn spec_max_bytes(&self) -> Option<Seq<u8>> {
        if self.max_prefix_len > STRING_ZM_PREFIX_LEN as u16 {
            None
        } else {
            Some(self.max_prefix@.subrange(0, self.max_prefix_len as int))
        }
    }

    /// Construct a `StringZoneMap` storing `min_non_empty` (minimum non-empty string)
    /// and a `has_empty` flag in bit 15 of `min_prefix_len` (zero extra bytes!).
    pub fn from_min_max_with_empty(
        null_count: u32,
        has_empty: bool,
        min_non_empty: Option<&[u8]>,
        max_s: Option<&[u8]>,
    ) -> (res: Self)
        ensures
            res.well_formed(),
            res.null_count == null_count,
            res.spec_has_empty() == has_empty,
            match min_non_empty {
                Some(b) => (b@.len() > 0 ==> (
                    res.spec_min_non_empty_bytes() matches Some(mn)
                        && spec_bytes_cmp(mn, b@) != Ordering::Greater
                )) && (!has_empty ==> spec_bytes_cmp(res.spec_min_bytes(), b@) != Ordering::Greater),
                None => res.spec_min_non_empty_bytes() is None,
            },
            match max_s {
                Some(b) => match res.spec_max_bytes() {
                    Some(mx) => spec_bytes_cmp(b@, mx) != Ordering::Greater,
                    None => true,
                },
                None => true,
            },
    {
        let mut min_vec: Vec<u8> = Vec::with_capacity(STRING_ZM_PREFIX_LEN);
        let raw_min_len: u16 = match min_non_empty {
            Some(b) => {
                let n = if b.len() < STRING_ZM_PREFIX_LEN { b.len() } else { STRING_ZM_PREFIX_LEN };
                let mut i: usize = 0;
                while i < n
                    invariant
                        0 <= i <= n <= STRING_ZM_PREFIX_LEN,
                        n <= b@.len(),
                        min_vec@.len() == i,
                        forall|j: int| 0 <= j < i ==> min_vec@[j] == b@[j],
                    decreases n - i,
                {
                    min_vec.push(b[i]);
                    i += 1;
                }
                while min_vec.len() < STRING_ZM_PREFIX_LEN
                    invariant
                        n <= min_vec@.len() <= STRING_ZM_PREFIX_LEN,
                        forall|j: int| 0 <= j < n ==> min_vec@[j] == b@[j],
                    decreases STRING_ZM_PREFIX_LEN - min_vec@.len(),
                {
                    min_vec.push(0);
                }
                n as u16
            }
            None => {
                while min_vec.len() < STRING_ZM_PREFIX_LEN
                    invariant
                        min_vec@.len() <= STRING_ZM_PREFIX_LEN,
                    decreases STRING_ZM_PREFIX_LEN - min_vec@.len(),
                {
                    min_vec.push(0);
                }
                0u16
            }
        };
        let min_prefix: [u8; STRING_ZM_PREFIX_LEN] = [
            min_vec[0], min_vec[1], min_vec[2], min_vec[3],
            min_vec[4], min_vec[5], min_vec[6], min_vec[7],
            min_vec[8], min_vec[9], min_vec[10], min_vec[11],
            min_vec[12], min_vec[13], min_vec[14], min_vec[15],
        ];
        let min_prefix_len: u16 = raw_min_len
            | if has_empty {
                STRING_ZM_HAS_EMPTY_BIT
            } else {
                0u16
            };
        proof {
            assert(raw_min_len <= 16u16);
            assert(
                ((raw_min_len | 0x8000u16) & 0x7FFFu16) == raw_min_len
                && ((raw_min_len | 0u16) & 0x7FFFu16) == raw_min_len
                && ((raw_min_len | 0x8000u16) & 0x8000u16) != 0u16
                && ((raw_min_len | 0u16) & 0x8000u16) == 0u16
            ) by (bit_vector)
                requires raw_min_len <= 16u16;
            assert(min_prefix@.subrange(0, raw_min_len as int) =~= min_vec@.subrange(0, raw_min_len as int));
            match min_non_empty {
                Some(b) => {
                    let n = if b@.len() < STRING_ZM_PREFIX_LEN { b@.len() } else { STRING_ZM_PREFIX_LEN as nat };
                    assert(min_prefix@.subrange(0, raw_min_len as int) =~= b@.subrange(0, n as int));
                    lemma_prefix_trunc_le(b@, n as nat);
                }
                None => {}
            }
        }

        let mut max_vec: Vec<u8> = Vec::with_capacity(STRING_ZM_PREFIX_LEN);
        let ghost mut carry_idx: int = -1;
        let max_prefix_len: u16 = match max_s {
            Some(b) => {
                if b.len() <= STRING_ZM_PREFIX_LEN {
                    let mut i: usize = 0;
                    while i < b.len()
                        invariant
                            0 <= i <= b@.len() <= STRING_ZM_PREFIX_LEN,
                            max_vec@.len() == i,
                            forall|j: int| 0 <= j < i ==> max_vec@[j] == b@[j],
                        decreases b@.len() - i,
                    {
                        max_vec.push(b[i]);
                        i += 1;
                    }
                    while max_vec.len() < STRING_ZM_PREFIX_LEN
                        invariant
                            b@.len() <= max_vec@.len() <= STRING_ZM_PREFIX_LEN,
                            forall|j: int| 0 <= j < b@.len() ==> max_vec@[j] == b@[j],
                        decreases STRING_ZM_PREFIX_LEN - max_vec@.len(),
                    {
                        max_vec.push(0);
                    }
                    b.len() as u16
                } else {
                    let mut i: usize = 0;
                    while i < STRING_ZM_PREFIX_LEN
                        invariant
                            0 <= i <= STRING_ZM_PREFIX_LEN,
                            b@.len() > STRING_ZM_PREFIX_LEN,
                            max_vec@.len() == i,
                            forall|j: int| 0 <= j < i ==> max_vec@[j] == b@[j],
                        decreases STRING_ZM_PREFIX_LEN - i,
                    {
                        max_vec.push(b[i]);
                        i += 1;
                    }
                    let mut carried = false;
                    let mut rev_i: usize = STRING_ZM_PREFIX_LEN;
                    while rev_i > 0
                        invariant_except_break
                            0 <= rev_i <= STRING_ZM_PREFIX_LEN,
                            max_vec@.len() == STRING_ZM_PREFIX_LEN,
                            b@.len() > STRING_ZM_PREFIX_LEN,
                            !carried,
                            forall|j: int| 0 <= j < rev_i ==> max_vec@[j] == b@[j],
                        ensures
                            max_vec@.len() == STRING_ZM_PREFIX_LEN,
                            carried ==> (
                                0 <= carry_idx < STRING_ZM_PREFIX_LEN
                                && (forall|j: int| 0 <= j < carry_idx ==> max_vec@[j] == b@[j])
                                && b@[carry_idx] < 0xFFu8
                                && max_vec@[carry_idx] == (b@[carry_idx] + 1) as u8
                            ),
                        decreases rev_i,
                    {
                        rev_i -= 1;
                        let cur = max_vec[rev_i];
                        if cur < 0xFFu8 {
                            max_vec[rev_i] = cur + 1;
                            carried = true;
                            proof {
                                carry_idx = rev_i as int;
                            }
                            break;
                        }
                        max_vec[rev_i] = 0;
                    }
                    if carried {
                        STRING_ZM_PREFIX_LEN as u16
                    } else {
                        u16::MAX
                    }
                }
            }
            None => {
                while max_vec.len() < STRING_ZM_PREFIX_LEN
                    invariant
                        max_vec@.len() <= STRING_ZM_PREFIX_LEN,
                    decreases STRING_ZM_PREFIX_LEN - max_vec@.len(),
                {
                    max_vec.push(0);
                }
                0u16
            }
        };
        let max_prefix: [u8; STRING_ZM_PREFIX_LEN] = [
            max_vec[0], max_vec[1], max_vec[2], max_vec[3],
            max_vec[4], max_vec[5], max_vec[6], max_vec[7],
            max_vec[8], max_vec[9], max_vec[10], max_vec[11],
            max_vec[12], max_vec[13], max_vec[14], max_vec[15],
        ];
        let res = Self {
            null_count,
            min_prefix_len,
            max_prefix_len,
            min_prefix,
            max_prefix,
        };
        proof {
            match max_s {
                Some(b) => {
                    if b@.len() <= STRING_ZM_PREFIX_LEN {
                        assert(res.max_prefix@.subrange(0, b@.len() as int) =~= b@);
                        lemma_bytes_cmp_from_refl(b@, 0);
                    } else if res.max_prefix_len != u16::MAX {
                        assert(res.max_prefix@ =~= max_vec@);
                        assert(res.max_prefix@.subrange(0, STRING_ZM_PREFIX_LEN as int) =~= res.max_prefix@);
                        lemma_bytes_cmp_from_refl(b@, 0);
                        lemma_prefix_carry_gt(b@, res.max_prefix@, carry_idx, b@);
                    }
                }
                None => {}
            }
        }
        res
    }

    #[inline]
    pub fn has_empty(&self) -> (res: bool)
        ensures
            res == self.spec_has_empty(),
    {
        (self.min_prefix_len & STRING_ZM_HAS_EMPTY_BIT) != 0
    }

    #[inline]
    pub fn min_bytes(&self) -> (res: &[u8])
        ensures
            res@ =~= self.spec_min_bytes(),
    {
        if self.has_empty() {
            slice_subrange(&self.min_prefix, 0, 0)
        } else {
            let raw_len = (self.min_prefix_len & STRING_ZM_LEN_MASK) as usize;
            let len = if raw_len <= STRING_ZM_PREFIX_LEN { raw_len } else { 0 };
            slice_subrange(&self.min_prefix, 0, len)
        }
    }

    /// Lower-bound prefix across all *non-empty* strings in this granule, or `None` if
    /// the granule contains no non-empty strings at all.
    #[inline]
    pub fn min_non_empty_bytes(&self) -> (res: Option<&[u8]>)
        ensures
            match (res, self.spec_min_non_empty_bytes()) {
                (Some(r), Some(sr)) => r@ =~= sr,
                (None, None) => true,
                _ => false,
            },
    {
        let raw_len = (self.min_prefix_len & STRING_ZM_LEN_MASK) as usize;
        if raw_len == 0 || raw_len > STRING_ZM_PREFIX_LEN {
            None
        } else {
            Some(slice_subrange(&self.min_prefix, 0, raw_len))
        }
    }

    #[inline]
    pub fn max_bytes(&self) -> (res: Option<&[u8]>)
        ensures
            match (res, self.spec_max_bytes()) {
                (Some(r), Some(sr)) => r@ =~= sr,
                (None, None) => true,
                _ => false,
            },
    {
        if self.max_prefix_len > STRING_ZM_PREFIX_LEN as u16 {
            None
        } else {
            Some(slice_subrange(&self.max_prefix, 0, self.max_prefix_len as usize))
        }
    }

    pub fn write_to(&self, buf: &mut Vec<u8>)
        ensures
            final(buf)@ =~= old(buf)@ + spec_string_zm_to_bytes(*self),
    {
        push_u32_le(buf, self.null_count);
        push_u16_le(buf, self.min_prefix_len);
        push_u16_le(buf, self.max_prefix_len);
        let s_min = slice_subrange(&self.min_prefix, 0, STRING_ZM_PREFIX_LEN);
        let s_max = slice_subrange(&self.max_prefix, 0, STRING_ZM_PREFIX_LEN);
        buf.extend_from_slice(s_min);
        buf.extend_from_slice(s_max);
        proof {
            assert(s_min@ =~= self.min_prefix@);
            assert(s_max@ =~= self.max_prefix@);
        }
    }

    pub fn read_from(slice: &[u8]) -> (res: Result<Self, String>)
        ensures
            res is Ok <==> (
                slice@.len() >= STRING_ZM_ENTRY_BYTES
                && spec_string_zm_lengths_valid(
                    spec_from_le_u16(slice@.subrange(4, 6)),
                    spec_from_le_u16(slice@.subrange(6, 8)),
                )
            ),
            res matches Ok(zm) ==> (
                zm.well_formed()
                && zm.null_count == spec_from_le_u32(slice@.subrange(0, 4))
                && zm.min_prefix_len == spec_from_le_u16(slice@.subrange(4, 6))
                && zm.max_prefix_len == spec_from_le_u16(slice@.subrange(6, 8))
                && zm.min_prefix@ =~= slice@.subrange(8, 24)
                && zm.max_prefix@ =~= slice@.subrange(24, 40)
            ),
    {
        let (null_count, min_prefix_len, max_prefix_len, min_prefix, max_prefix) =
            decode_string_zm_parts(slice)?;
        Ok(Self {
            null_count,
            min_prefix_len,
            max_prefix_len,
            min_prefix,
            max_prefix,
        })
    }
}

pub proof fn lemma_string_zm_roundtrip(zm: StringZoneMap)
    requires
        zm.well_formed(),
    ensures
        spec_string_zm_to_bytes(zm).len() == STRING_ZM_ENTRY_BYTES,
        spec_string_zm_lengths_valid(
            spec_from_le_u16(spec_string_zm_to_bytes(zm).subrange(4, 6)),
            spec_from_le_u16(spec_string_zm_to_bytes(zm).subrange(6, 8)),
        ),
        spec_from_le_u32(spec_string_zm_to_bytes(zm).subrange(0, 4)) == zm.null_count,
        spec_from_le_u16(spec_string_zm_to_bytes(zm).subrange(4, 6)) == zm.min_prefix_len,
        spec_from_le_u16(spec_string_zm_to_bytes(zm).subrange(6, 8)) == zm.max_prefix_len,
        spec_string_zm_to_bytes(zm).subrange(8, 24) =~= zm.min_prefix@,
        spec_string_zm_to_bytes(zm).subrange(24, 40) =~= zm.max_prefix@,
{
    lemma_le_u32_roundtrip(zm.null_count);
    lemma_le_u16_roundtrip(zm.min_prefix_len);
    lemma_le_u16_roundtrip(zm.max_prefix_len);
    let s = spec_string_zm_to_bytes(zm);
    assert(s.subrange(0, 4) =~= spec_le_u32(zm.null_count));
    assert(s.subrange(4, 6) =~= spec_le_u16(zm.min_prefix_len));
    assert(s.subrange(6, 8) =~= spec_le_u16(zm.max_prefix_len));
    assert(s.subrange(8, 24) =~= zm.min_prefix@);
    assert(s.subrange(24, 40) =~= zm.max_prefix@);
}

#[derive(Debug, Clone)]
pub enum ColumnZoneMaps {
    Fixed(Vec<FixedZoneMap>),
    Utf8(Vec<StringZoneMap>),
}

pub open spec fn spec_fixed_zm_covers_i64(zm: FixedZoneMap, rows: Seq<Option<i64>>) -> bool {
    &&& zm.null_count as nat == spec_count_nulls(rows)
    &&& forall|i: int| 0 <= i < rows.len() && (#[trigger] rows[i]) is Some ==> (
        zm.spec_min_i64() <= rows[i]->0 && rows[i]->0 <= zm.spec_max_i64()
    )
}

pub open spec fn spec_fixed_zm_covers_f64(zm: FixedZoneMap, rows: Seq<Option<u64>>) -> bool {
    &&& zm.null_count as nat == spec_count_nulls(rows)
    &&& (exists|i: int| 0 <= i < rows.len() && (#[trigger] rows[i]) is Some && spec_f64_is_nan(rows[i]->0))
        ==> zm.spec_f64_has_nan()
    &&& ((exists|j: int| 0 <= j < rows.len() && (#[trigger] rows[j]) is Some)
        && (forall|i: int| 0 <= i < rows.len() && (#[trigger] rows[i]) is Some
            ==> spec_f64_is_nan(rows[i]->0)))
        ==> (spec_f64_is_nan(zm.spec_min_f64_bits()) || spec_f64_is_nan(zm.spec_max_f64_bits()))
    &&& forall|i: int| 0 <= i < rows.len() && (#[trigger] rows[i]) is Some && !spec_f64_is_nan(rows[i]->0) ==> (
        !spec_f64_is_nan(zm.spec_min_f64_bits())
            && !spec_f64_is_nan(zm.spec_max_f64_bits())
            && spec_f64_total_cmp_bits(zm.spec_min_f64_bits(), rows[i]->0) != Ordering::Greater
            && spec_f64_total_cmp_bits(rows[i]->0, zm.spec_max_f64_bits()) != Ordering::Greater
    )
}

pub proof fn lemma_count_nulls_has_some<T>(rows: Seq<Option<T>>, i: int)
    requires
        0 <= i < rows.len(),
        rows[i] is Some,
    ensures
        spec_count_nulls(rows) < rows.len(),
    decreases rows.len(),
{
    if i < rows.len() - 1 {
        lemma_count_nulls_has_some(rows.drop_last(), i);
    } else {
        lemma_count_nulls_le_len(rows.drop_last());
    }
}

pub proof fn lemma_count_nulls_le_len<T>(rows: Seq<Option<T>>)
    ensures
        spec_count_nulls(rows) <= rows.len(),
    decreases rows.len(),
{
    if rows.len() > 0 {
        lemma_count_nulls_le_len(rows.drop_last());
    }
}

#[inline]
pub fn fixed_zm_may_match_eq_i64(
    v: &[FixedZoneMap],
    g: usize,
    x: i64,
    granule_rows: usize,
) -> (res: bool)
    ensures
        g >= v@.len() ==> res,
        forall|rows: Seq<Option<i64>>, i: int|
            g < v@.len()
                && rows.len() == granule_rows
                && spec_fixed_zm_covers_i64(v@[g as int], rows)
                && 0 <= i < rows.len()
                && (#[trigger] rows[i]) == Some(x)
                ==> res,
{
    if g >= v.len() {
        return true;
    }
    let zm = v[g];
    if (zm.null_count as usize) >= granule_rows {
        proof {
            assert forall|rows: Seq<Option<i64>>, i: int|
                rows.len() == granule_rows
                    && spec_fixed_zm_covers_i64(zm, rows)
                    && 0 <= i < rows.len()
                    && (#[trigger] rows[i]) == Some(x)
                    implies false by {
                lemma_count_nulls_has_some(rows, i);
            };
        }
        return false;
    }
    x >= zm.min_i64() && x <= zm.max_i64()
}

#[inline]
pub fn fixed_zm_may_match_eq_f64_bits(
    v: &[FixedZoneMap],
    g: usize,
    xb: u64,
    granule_rows: usize,
) -> (res: bool)
    ensures
        g >= v@.len() ==> res,
        forall|rows: Seq<Option<u64>>, i: int|
            g < v@.len()
                && rows.len() == granule_rows
                && spec_fixed_zm_covers_f64(v@[g as int], rows)
                && 0 <= i < rows.len()
                && (#[trigger] rows[i]) is Some
                && (rows[i]->0 == xb || spec_f64_pg_eq_bits(rows[i]->0, xb))
                ==> res,
{
    if g >= v.len() {
        return true;
    }
    let zm = v[g];
    if (zm.null_count as usize) >= granule_rows {
        proof {
            assert forall|rows: Seq<Option<u64>>, i: int|
                rows.len() == granule_rows
                    && spec_fixed_zm_covers_f64(zm, rows)
                    && 0 <= i < rows.len()
                    && (#[trigger] rows[i]) is Some
                    implies false by {
                lemma_count_nulls_has_some(rows, i);
            };
        }
        return false;
    }
    if f64_is_nan_bits(xb) {
        return zm.f64_has_nan();
    }
    let mn = zm.min_f64_bits();
    let mx = zm.max_f64_bits();
    if f64_is_nan_bits(mn) || f64_is_nan_bits(mx) {
        return false;
    }
    let res = !matches!(pg_f64_cmp_bits(xb, mn), Ordering::Less)
        && !matches!(pg_f64_cmp_bits(xb, mx), Ordering::Greater);
    proof {
        assert forall|rows: Seq<Option<u64>>, i: int|
            rows.len() == granule_rows
                && spec_fixed_zm_covers_f64(zm, rows)
                && 0 <= i < rows.len()
                && (#[trigger] rows[i]) is Some
                && (rows[i]->0 == xb || spec_f64_pg_eq_bits(rows[i]->0, xb))
                implies res by {
            let r = rows[i]->0;
            lemma_f64_pg_cmp_laws(mn, r, xb);
            lemma_f64_pg_cmp_laws(r, mx, xb);
            lemma_f64_pg_cmp_laws(xb, mn, mx);
            if r == xb {
                assert(spec_f64_pg_eq_bits(r, xb));
            }
            assert(!spec_f64_is_nan(r));
        };
    }
    res
}

#[inline]
pub fn string_zm_may_match_eq_bytes(
    v: &[StringZoneMap],
    g: usize,
    b: &[u8],
    granule_rows: usize,
) -> (res: bool)
    ensures
        g >= v@.len() ==> res,
        forall|rows: Seq<Option<Seq<u8>>>, i: int|
            g < v@.len()
                && rows.len() == granule_rows
                && spec_string_zm_covers(v@[g as int], rows)
                && 0 <= i < rows.len()
                && (#[trigger] rows[i]) == Some(b@)
                ==> res,
{
    if g >= v.len() {
        return true;
    }
    let zm = v[g];
    if (zm.null_count as usize) >= granule_rows {
        proof {
            assert forall|rows: Seq<Option<Seq<u8>>>, i: int|
                rows.len() == granule_rows
                    && spec_string_zm_covers(zm, rows)
                    && 0 <= i < rows.len()
                    && (#[trigger] rows[i]) == Some(b@)
                    implies false by {
                lemma_count_nulls_has_some(rows, i);
            };
        }
        return false;
    }
    if matches!(bytes_cmp(b, zm.min_bytes()), Ordering::Less) {
        proof {
            assert forall|rows: Seq<Option<Seq<u8>>>, i: int|
                rows.len() == granule_rows
                    && spec_string_zm_covers(zm, rows)
                    && 0 <= i < rows.len()
                    && (#[trigger] rows[i]) == Some(b@)
                    implies false by {
                lemma_bytes_cmp_total_order(b@, zm.spec_min_bytes(), b@);
            };
        }
        return false;
    }
    if let Some(max_b) = zm.max_bytes() {
        if matches!(bytes_cmp(b, max_b), Ordering::Greater) {
            proof {
                assert forall|rows: Seq<Option<Seq<u8>>>, i: int|
                    rows.len() == granule_rows
                        && spec_string_zm_covers(zm, rows)
                        && 0 <= i < rows.len()
                        && (#[trigger] rows[i]) == Some(b@)
                        implies false by {
                    lemma_bytes_cmp_total_order(max_b@, b@, max_b@);
                };
            }
            return false;
        }
    }
    true
}

#[inline]
pub fn fixed_zm_may_match_range_i64(
    v: &[FixedZoneMap],
    g: usize,
    lo: Option<(i64, bool)>,
    hi: Option<(i64, bool)>,
    granule_rows: usize,
) -> (res: bool)
    ensures
        g >= v@.len() ==> res,
        forall|rows: Seq<Option<i64>>, i: int|
            g < v@.len()
                && rows.len() == granule_rows
                && spec_fixed_zm_covers_i64(v@[g as int], rows)
                && 0 <= i < rows.len()
                && (#[trigger] rows[i]) is Some
                && (lo matches Some((lv, l_inc)) ==> (if l_inc { rows[i]->0 >= lv } else { rows[i]->0 > lv }))
                && (hi matches Some((hv, h_inc)) ==> (if h_inc { rows[i]->0 <= hv } else { rows[i]->0 < hv }))
                ==> res,
{
    if g >= v.len() {
        return true;
    }
    let zm = v[g];
    if (zm.null_count as usize) >= granule_rows {
        proof {
            assert forall|rows: Seq<Option<i64>>, i: int|
                rows.len() == granule_rows
                    && spec_fixed_zm_covers_i64(zm, rows)
                    && 0 <= i < rows.len()
                    && (#[trigger] rows[i]) is Some
                    implies false by {
                lemma_count_nulls_has_some(rows, i);
            };
        }
        return false;
    }
    if let Some((lv, inc)) = lo {
        if if inc { zm.max_i64() < lv } else { zm.max_i64() <= lv } {
            return false;
        }
    }
    if let Some((hv, inc)) = hi {
        if if inc { zm.min_i64() > hv } else { zm.min_i64() >= hv } {
            return false;
        }
    }
    true
}

proof fn lemma_no_float_between_zeros(a: u64, m: u64, b: u64)
    requires
        spec_f64_is_zero(a),
        spec_f64_is_zero(b),
        spec_f64_total_cmp_bits(a, m) != Ordering::Greater,
        spec_f64_total_cmp_bits(m, b) != Ordering::Greater,
    ensures
        spec_f64_is_zero(m),
{
    let ka = spec_f64_total_key(a);
    let km = spec_f64_total_key(m);
    let kb = spec_f64_total_key(b);
    assert(
        ((a & 0x7FFF_FFFF_FFFF_FFFFu64) == 0u64
            && (b & 0x7FFF_FFFF_FFFF_FFFFu64) == 0u64
            && ka <= km
            && km <= kb)
        ==> (m & 0x7FFF_FFFF_FFFF_FFFFu64) == 0u64
    ) by (bit_vector)
        requires
            ka == (if (a & 0x8000_0000_0000_0000u64) != 0u64 { !a } else { a | 0x8000_0000_0000_0000u64 }),
            km == (if (m & 0x8000_0000_0000_0000u64) != 0u64 { !m } else { m | 0x8000_0000_0000_0000u64 }),
            kb == (if (b & 0x8000_0000_0000_0000u64) != 0u64 { !b } else { b | 0x8000_0000_0000_0000u64 });
}

#[inline]
pub fn fixed_zm_may_match_range_f64_bits(
    v: &[FixedZoneMap],
    g: usize,
    lo: Option<(u64, bool)>,
    hi: Option<(u64, bool)>,
    granule_rows: usize,
) -> (res: bool)
    ensures
        g >= v@.len() ==> res,
        forall|rows: Seq<Option<u64>>, i: int|
            g < v@.len()
                && rows.len() == granule_rows
                && spec_fixed_zm_covers_f64(v@[g as int], rows)
                && 0 <= i < rows.len()
                && (#[trigger] rows[i]) is Some
                && (lo matches Some((lb, l_inc)) ==> (
                    (if l_inc {
                        spec_f64_pg_cmp_bits(rows[i]->0, lb) != Ordering::Less
                    } else {
                        spec_f64_pg_cmp_bits(rows[i]->0, lb) == Ordering::Greater
                    })
                    || (if l_inc {
                        spec_f64_total_cmp_bits(rows[i]->0, lb) != Ordering::Less
                    } else {
                        spec_f64_total_cmp_bits(rows[i]->0, lb) == Ordering::Greater
                    })
                ))
                && (hi matches Some((hb, h_inc)) ==> (
                    (if h_inc {
                        spec_f64_pg_cmp_bits(rows[i]->0, hb) != Ordering::Greater
                    } else {
                        spec_f64_pg_cmp_bits(rows[i]->0, hb) == Ordering::Less
                    })
                    || (if h_inc {
                        spec_f64_total_cmp_bits(rows[i]->0, hb) != Ordering::Greater
                    } else {
                        spec_f64_total_cmp_bits(rows[i]->0, hb) == Ordering::Less
                    })
                ))
                ==> res,
{
    if g >= v.len() {
        return true;
    }
    let zm = v[g];
    if (zm.null_count as usize) >= granule_rows {
        proof {
            assert forall|rows: Seq<Option<u64>>, i: int|
                rows.len() == granule_rows
                    && spec_fixed_zm_covers_f64(zm, rows)
                    && 0 <= i < rows.len()
                    && (#[trigger] rows[i]) is Some
                    implies false by {
                lemma_count_nulls_has_some(rows, i);
            };
        }
        return false;
    }
    if zm.f64_has_nan() {
        return true;
    }
    let mn = zm.min_f64_bits();
    let mx = zm.max_f64_bits();
    if let Some((lb, inc)) = lo {
        if !f64_is_nan_bits(lb) {
            let prune_lo = if f64_is_zero_bits(lb) && f64_is_zero_bits(mx) {
                !inc && !matches!(cmp_f64_total_bits(mx, lb), Ordering::Greater)
            } else if inc {
                matches!(cmp_f64_total_bits(mx, lb), Ordering::Less)
            } else {
                !matches!(cmp_f64_total_bits(mx, lb), Ordering::Greater)
            };
            if prune_lo {
                proof {
                    assert forall|rows: Seq<Option<u64>>, i: int|
                        rows.len() == granule_rows
                            && spec_fixed_zm_covers_f64(zm, rows)
                            && 0 <= i < rows.len()
                            && (#[trigger] rows[i]) is Some
                            implies !(
                                (if inc {
                                    spec_f64_pg_cmp_bits(rows[i]->0, lb) != Ordering::Less
                                } else {
                                    spec_f64_pg_cmp_bits(rows[i]->0, lb) == Ordering::Greater
                                })
                                || (if inc {
                                    spec_f64_total_cmp_bits(rows[i]->0, lb) != Ordering::Less
                                } else {
                                    spec_f64_total_cmp_bits(rows[i]->0, lb) == Ordering::Greater
                                })
                            ) by {
                        let r = rows[i]->0;
                        assert(!spec_f64_is_nan(r));
                        assert(!spec_f64_is_nan(mx));
                        lemma_f64_total_cmp_laws(r, mx, lb);
                        lemma_f64_total_cmp_laws(r, lb, mx);
                        lemma_f64_pg_cmp_laws(r, mx, lb);
                        lemma_f64_pg_cmp_laws(r, lb, mx);
                        lemma_f64_pg_cmp_laws(lb, r, mx);
                        if spec_f64_is_zero(lb) && spec_f64_is_zero(mx) {
                            assert(!inc && spec_f64_total_cmp_bits(mx, lb) != Ordering::Greater);
                            assert(spec_f64_total_cmp_bits(r, lb) != Ordering::Greater);
                            if spec_f64_is_zero(r) {
                                assert(spec_f64_pg_cmp_bits(r, lb) == Ordering::Equal);
                            } else {
                                assert(spec_f64_total_cmp_bits(r, lb) == Ordering::Less);
                                assert(spec_f64_pg_cmp_bits(r, lb) != Ordering::Greater);
                            }
                        } else {
                            assert(!(spec_f64_is_zero(lb) && spec_f64_is_zero(mx)));
                            if spec_f64_is_zero(r) && spec_f64_is_zero(lb) {
                                lemma_no_float_between_zeros(r, mx, lb);
                                assert(false);
                            }
                        }
                    };
                }
                return false;
            }
        }
    }
    if let Some((hb, inc)) = hi {
        if !f64_is_nan_bits(hb) {
            let prune_hi = if f64_is_zero_bits(hb) && f64_is_zero_bits(mn) {
                !inc && !matches!(cmp_f64_total_bits(mn, hb), Ordering::Less)
            } else if inc {
                matches!(cmp_f64_total_bits(mn, hb), Ordering::Greater)
            } else {
                !matches!(cmp_f64_total_bits(mn, hb), Ordering::Less)
            };
            if prune_hi {
                proof {
                    assert forall|rows: Seq<Option<u64>>, i: int|
                        rows.len() == granule_rows
                            && spec_fixed_zm_covers_f64(zm, rows)
                            && 0 <= i < rows.len()
                            && (#[trigger] rows[i]) is Some
                            implies !(
                                (if inc {
                                    spec_f64_pg_cmp_bits(rows[i]->0, hb) != Ordering::Greater
                                } else {
                                    spec_f64_pg_cmp_bits(rows[i]->0, hb) == Ordering::Less
                                })
                                || (if inc {
                                    spec_f64_total_cmp_bits(rows[i]->0, hb) != Ordering::Greater
                                } else {
                                    spec_f64_total_cmp_bits(rows[i]->0, hb) == Ordering::Less
                                })
                            ) by {
                        let r = rows[i]->0;
                        assert(!spec_f64_is_nan(r));
                        assert(!spec_f64_is_nan(mn));
                        lemma_f64_total_cmp_laws(hb, mn, r);
                        lemma_f64_total_cmp_laws(hb, r, mn);
                        lemma_f64_pg_cmp_laws(hb, mn, r);
                        lemma_f64_pg_cmp_laws(r, hb, mn);
                        lemma_f64_pg_cmp_laws(hb, r, mn);
                        lemma_f64_total_cmp_laws(r, hb, mn);
                        if spec_f64_is_zero(hb) && spec_f64_is_zero(mn) {
                            assert(!inc && spec_f64_total_cmp_bits(mn, hb) != Ordering::Less);
                            assert(spec_f64_total_cmp_bits(r, hb) != Ordering::Less);
                            if spec_f64_is_zero(r) {
                                assert(spec_f64_pg_cmp_bits(r, hb) == Ordering::Equal);
                            } else {
                                assert(spec_f64_total_cmp_bits(r, hb) == Ordering::Greater);
                                assert(spec_f64_pg_cmp_bits(hb, r) == Ordering::Less);
                                assert(spec_f64_pg_cmp_bits(r, hb) != Ordering::Less);
                            }
                        } else {
                            if spec_f64_is_zero(r) && spec_f64_is_zero(hb) {
                                lemma_no_float_between_zeros(hb, mn, r);
                                assert(false);
                            }
                        }
                    };
                }
                return false;
            }
        }
    }
    true
}

#[inline]
pub fn string_zm_may_match_range_bytes(
    v: &[StringZoneMap],
    g: usize,
    lo: Option<(&[u8], bool)>,
    hi: Option<(&[u8], bool)>,
    granule_rows: usize,
) -> (res: bool)
    ensures
        g >= v@.len() ==> res,
        forall|rows: Seq<Option<Seq<u8>>>, i: int|
            g < v@.len()
                && rows.len() == granule_rows
                && spec_string_zm_covers(v@[g as int], rows)
                && 0 <= i < rows.len()
                && (#[trigger] rows[i]) is Some
                && (lo matches Some((lb, l_inc)) ==> (
                    if l_inc {
                        spec_bytes_cmp(rows[i]->0, lb@) != Ordering::Less
                    } else {
                        spec_bytes_cmp(rows[i]->0, lb@) == Ordering::Greater
                    }
                ))
                && (hi matches Some((hb, h_inc)) ==> (
                    if h_inc {
                        spec_bytes_cmp(rows[i]->0, hb@) != Ordering::Greater
                    } else {
                        spec_bytes_cmp(rows[i]->0, hb@) == Ordering::Less
                    }
                ))
                ==> res,
{
    if g >= v.len() {
        return true;
    }
    let zm = v[g];
    if (zm.null_count as usize) >= granule_rows {
        proof {
            assert forall|rows: Seq<Option<Seq<u8>>>, i: int|
                rows.len() == granule_rows
                    && spec_string_zm_covers(zm, rows)
                    && 0 <= i < rows.len()
                    && (#[trigger] rows[i]) is Some
                    implies false by {
                lemma_count_nulls_has_some(rows, i);
            };
        }
        return false;
    }
    if let Some((lb, inc)) = lo {
        if let Some(max_b) = zm.max_bytes() {
            let ord = bytes_cmp(max_b, lb);
            if if inc { matches!(ord, Ordering::Less) } else { !matches!(ord, Ordering::Greater) } {
                proof {
                    assert forall|rows: Seq<Option<Seq<u8>>>, i: int|
                        rows.len() == granule_rows
                            && spec_string_zm_covers(zm, rows)
                            && 0 <= i < rows.len()
                            && (#[trigger] rows[i]) is Some
                            implies !(if inc {
                                spec_bytes_cmp(rows[i]->0, lb@) != Ordering::Less
                            } else {
                                spec_bytes_cmp(rows[i]->0, lb@) == Ordering::Greater
                            }) by {
                        let s = rows[i]->0;
                        lemma_bytes_cmp_total_order(s, max_b@, lb@);
                    };
                }
                return false;
            }
        }
    }
    if let Some((hb, h_inc)) = hi {
        let _ = h_inc;
        // min_bytes is a truncated lower bound; only safe to prune when min_bytes > h.
        if matches!(bytes_cmp(zm.min_bytes(), hb), Ordering::Greater) {
            proof {
                assert forall|rows: Seq<Option<Seq<u8>>>, i: int|
                    rows.len() == granule_rows
                        && spec_string_zm_covers(zm, rows)
                        && 0 <= i < rows.len()
                        && (#[trigger] rows[i]) is Some
                        implies !(if h_inc {
                            spec_bytes_cmp(rows[i]->0, hb@) != Ordering::Greater
                        } else {
                            spec_bytes_cmp(rows[i]->0, hb@) == Ordering::Less
                        }) by {
                    let s = rows[i]->0;
                    lemma_bytes_cmp_total_order(hb@, zm.spec_min_bytes(), s);
                    lemma_bytes_cmp_total_order(s, hb@, hb@);
                };
            }
            return false;
        }
    }
    true
}

impl ColumnZoneMaps {
    pub fn decode(col_type: ColType, bytes: &[u8]) -> (res: Result<Self, String>)
        ensures
            res matches Ok(zm) ==> match zm {
                ColumnZoneMaps::Fixed(v) => v@.len() * (VERIFIED_FIXED_ZM_BYTES as nat) == bytes@.len(),
                ColumnZoneMaps::Utf8(v) => v@.len() * (STRING_ZM_ENTRY_BYTES as nat) == bytes@.len(),
            },
    {
        let bytes_len = bytes.len();
        if col_type_is_fixed_width(col_type) {
            if bytes_len % VERIFIED_FIXED_ZM_BYTES != 0 {
                return Err("corrupt fixed .mm file length".to_string());
            }
            let count = bytes_len / VERIFIED_FIXED_ZM_BYTES;
            let mut entries: Vec<FixedZoneMap> = Vec::with_capacity(count);
            let mut i: usize = 0;
            while i < count
                invariant
                    0 <= i <= count,
                    bytes_len == bytes@.len(),
                    (bytes@.len() % (VERIFIED_FIXED_ZM_BYTES as nat)) == 0,
                    count as nat == bytes@.len() / (VERIFIED_FIXED_ZM_BYTES as nat),
                    entries@.len() == i,
                decreases count - i,
            {
                proof {
                    assert(i * 36 + 36 <= bytes_len) by (nonlinear_arith)
                        requires
                            0 <= i < count,
                            count == bytes_len / 36;
                    assert(VERIFIED_FIXED_ZM_BYTES == 36);
                }
                let start = i * VERIFIED_FIXED_ZM_BYTES;
                let entry = FixedZoneMap::read_from(slice_subrange(bytes, start, start + VERIFIED_FIXED_ZM_BYTES));
                entries.push(entry);
                i += 1;
            }
            proof {
                assert(entries@.len() * (VERIFIED_FIXED_ZM_BYTES as nat) == bytes@.len()) by (nonlinear_arith)
                    requires
                        entries@.len() == bytes@.len() / 36,
                        (bytes@.len() % 36) == 0,
                        VERIFIED_FIXED_ZM_BYTES == 36;
            }
            Ok(Self::Fixed(entries))
        } else {
            if bytes_len % STRING_ZM_ENTRY_BYTES != 0 {
                return Err("corrupt string .mm file length".to_string());
            }
            let count = bytes_len / STRING_ZM_ENTRY_BYTES;
            let mut entries: Vec<StringZoneMap> = Vec::with_capacity(count);
            let mut i: usize = 0;
            while i < count
                invariant
                    0 <= i <= count,
                    bytes_len == bytes@.len(),
                    (bytes@.len() % (STRING_ZM_ENTRY_BYTES as nat)) == 0,
                    count as nat == bytes@.len() / (STRING_ZM_ENTRY_BYTES as nat),
                    entries@.len() == i,
                decreases count - i,
            {
                proof {
                    assert(i * 40 + 40 <= bytes_len) by (nonlinear_arith)
                        requires
                            0 <= i < count,
                            count == bytes_len / 40;
                    assert(STRING_ZM_ENTRY_BYTES == 40);
                }
                let start = i * STRING_ZM_ENTRY_BYTES;
                let entry = StringZoneMap::read_from(slice_subrange(bytes, start, start + STRING_ZM_ENTRY_BYTES))?;
                entries.push(entry);
                i += 1;
            }
            proof {
                assert(entries@.len() * (STRING_ZM_ENTRY_BYTES as nat) == bytes@.len()) by (nonlinear_arith)
                    requires
                        entries@.len() == bytes@.len() / 40,
                        (bytes@.len() % 40) == 0,
                        STRING_ZM_ENTRY_BYTES == 40;
            }
            Ok(Self::Utf8(entries))
        }
    }

    #[inline]
    pub fn len(&self) -> (res: usize)
        ensures
            match self {
                ColumnZoneMaps::Fixed(v) => res == v@.len(),
                ColumnZoneMaps::Utf8(v) => res == v@.len(),
            },
    {
        match self {
            Self::Fixed(v) => v.len(),
            Self::Utf8(v) => v.len(),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

} // verus!

/// PostgreSQL `float8` total ordering: all `NaN`s equal and `> +Infinity`; `-0.0 == +0.0`.
#[inline]
pub fn pg_f64_cmp(a: f64, b: f64) -> Ordering {
    pg_f64_cmp_bits(a.to_bits(), b.to_bits())
}

/// Canonicalize `f64` bits under PostgreSQL `float8` equality (`-0.0 == +0.0`, all `NaN`s equal).
#[inline]
pub fn canonical_pg_f64_bits(v: f64) -> u64 {
    canonical_pg_f64_bits_u64(v.to_bits())
}

/// Scalar value representation used in zone maps, primary-key indexes, and predicate pruning.
#[derive(Debug, Clone, PartialEq)]
pub enum KeyValue {
    Null,
    Bool(bool),
    I16(i16),
    I32(i32),
    I64(i64),
    F64(f64),
    Date32(i32),
    TsMicro(i64),
    Utf8(String),
}

impl KeyValue {
    /// SQL ASC NULLS LAST comparison (matches `pg_lamina` sort order).
    pub fn cmp_asc_nulls_last(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Null, Self::Null) => Ordering::Equal,
            (Self::Null, _) => Ordering::Greater,
            (_, Self::Null) => Ordering::Less,
            (Self::Bool(a), Self::Bool(b)) => a.cmp(b),
            (Self::I16(a), Self::I16(b)) => a.cmp(b),
            (Self::I32(a), Self::I32(b)) => a.cmp(b),
            (Self::I64(a), Self::I64(b)) => a.cmp(b),
            (Self::F64(a), Self::F64(b)) => cmp_f64_total_bits(a.to_bits(), b.to_bits()),
            (Self::Date32(a), Self::Date32(b)) => a.cmp(b),
            (Self::TsMicro(a), Self::TsMicro(b)) => a.cmp(b),
            (Self::Utf8(a), Self::Utf8(b)) => a.as_bytes().cmp(b.as_bytes()),
            _ => Ordering::Equal,
        }
    }

    /// SQL ASC NULLS LAST comparison with PostgreSQL `float8` semantics
    /// (`-0.0 == +0.0`, all `NaN`s equal and `> +Infinity`).
    pub fn cmp_asc_nulls_last_pg(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::F64(a), Self::F64(b)) => pg_f64_cmp(*a, *b),
            _ => self.cmp_asc_nulls_last(other),
        }
    }

    pub fn to_raw_i64(&self) -> Option<i64> {
        match self {
            Self::Bool(v) => Some(if *v { 1 } else { 0 }),
            Self::I16(v) => Some(*v as i64),
            Self::I32(v) => Some(*v as i64),
            Self::I64(v) => Some(*v),
            Self::Date32(v) => Some(*v as i64),
            Self::TsMicro(v) => Some(*v),
            _ => None,
        }
    }
}

impl FixedZoneMap {
    pub fn min_f64(&self) -> f64 {
        f64::from_bits(self.min_f64_bits())
    }

    pub fn max_f64(&self) -> f64 {
        f64::from_bits(self.max_f64_bits())
    }

    pub fn sum_f64(&self) -> f64 {
        f64::from_bits(self.sum_f64_bits())
    }
}

impl ColumnZoneMaps {
    /// Returns `true` if granule `g` may satisfy `col = lit` (conservative: never false-negative).
    pub fn may_match_eq(
        &self,
        col_type: ColType,
        g: usize,
        val: &KeyValue,
        granule_rows: usize,
    ) -> bool {
        match (self, val) {
            (Self::Fixed(v), _) => {
                if col_type == ColType::F64 {
                    let KeyValue::F64(x) = val else { return true };
                    fixed_zm_may_match_eq_f64_bits(v, g, x.to_bits(), granule_rows)
                } else if let Some(x) = val.to_raw_i64() {
                    fixed_zm_may_match_eq_i64(v, g, x, granule_rows)
                } else {
                    true
                }
            }
            (Self::Utf8(v), KeyValue::Utf8(s)) => {
                string_zm_may_match_eq_bytes(v, g, s.as_bytes(), granule_rows)
            }
            _ => true,
        }
    }

    pub fn may_match_range(
        &self,
        col_type: ColType,
        g: usize,
        lo: Option<(&KeyValue, bool)>, // (bound, inclusive)
        hi: Option<(&KeyValue, bool)>,
        granule_rows: usize,
    ) -> bool {
        match self {
            Self::Fixed(v) => {
                if col_type == ColType::F64 {
                    let lo_b = lo.and_then(|(kv, inc)| match kv {
                        KeyValue::F64(x) => Some((x.to_bits(), inc)),
                        _ => None,
                    });
                    let hi_b = hi.and_then(|(kv, inc)| match kv {
                        KeyValue::F64(x) => Some((x.to_bits(), inc)),
                        _ => None,
                    });
                    fixed_zm_may_match_range_f64_bits(v, g, lo_b, hi_b, granule_rows)
                } else {
                    let lo_i = lo.and_then(|(kv, inc)| kv.to_raw_i64().map(|x| (x, inc)));
                    let hi_i = hi.and_then(|(kv, inc)| kv.to_raw_i64().map(|x| (x, inc)));
                    fixed_zm_may_match_range_i64(v, g, lo_i, hi_i, granule_rows)
                }
            }
            Self::Utf8(v) => {
                let lo_b = lo.and_then(|(kv, inc)| match kv {
                    KeyValue::Utf8(s) => Some((s.as_bytes(), inc)),
                    _ => None,
                });
                let hi_b = hi.and_then(|(kv, inc)| match kv {
                    KeyValue::Utf8(s) => Some((s.as_bytes(), inc)),
                    _ => None,
                });
                string_zm_may_match_range_bytes(v, g, lo_b, hi_b, granule_rows)
            }
        }
    }
}

verus! {

pub fn decode_string_zm_parts(
    slice: &[u8],
) -> (res: Result<(u32, u16, u16, [u8; STRING_ZM_PREFIX_LEN], [u8; STRING_ZM_PREFIX_LEN]), String>)
    ensures
        res is Ok <==> (
            slice@.len() >= STRING_ZM_ENTRY_BYTES
            && spec_string_zm_lengths_valid(
                spec_from_le_u16(slice@.subrange(4, 6)),
                spec_from_le_u16(slice@.subrange(6, 8)),
            )
        ),
        res matches Ok((null_count, min_prefix_len, max_prefix_len, min_prefix, max_prefix)) ==> (
            null_count == spec_from_le_u32(slice@.subrange(0, 4))
            && min_prefix_len == spec_from_le_u16(slice@.subrange(4, 6))
            && max_prefix_len == spec_from_le_u16(slice@.subrange(6, 8))
            && spec_string_zm_lengths_valid(min_prefix_len, max_prefix_len)
            && min_prefix@ =~= slice@.subrange(8, 24)
            && max_prefix@ =~= slice@.subrange(24, 40)
        ),
{
    if slice.len() < STRING_ZM_ENTRY_BYTES {
        return Err("truncated StringZoneMap entry".to_string());
    }
    let null_count = read_u32_le(slice, 0);
    let min_prefix_len = read_u16_le(slice, 4);
    let max_prefix_len = read_u16_le(slice, 6);
    if (min_prefix_len & 0x7FFFu16) > 16u16 {
        return Err("corrupt StringZoneMap min_prefix_len".to_string());
    }
    if max_prefix_len > 16u16 && max_prefix_len != u16::MAX {
        return Err("corrupt StringZoneMap max_prefix_len".to_string());
    }
    let min_prefix: [u8; STRING_ZM_PREFIX_LEN] = [
        slice[8], slice[9], slice[10], slice[11], slice[12], slice[13], slice[14], slice[15],
        slice[16], slice[17], slice[18], slice[19], slice[20], slice[21], slice[22], slice[23],
    ];
    let max_prefix: [u8; STRING_ZM_PREFIX_LEN] = [
        slice[24], slice[25], slice[26], slice[27], slice[28], slice[29], slice[30], slice[31],
        slice[32], slice[33], slice[34], slice[35], slice[36], slice[37], slice[38], slice[39],
    ];
    Ok((null_count, min_prefix_len, max_prefix_len, min_prefix, max_prefix))
}

/// Bitwise-exact key value representation used inside Verus proofs for `PrimaryKeyIndex`.
/// `F64Bits(u64)` stores `f64::to_bits()` so bitwise round-trip holds for all `f64` values including `NaN` and `-0.0`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyValueBits {
    Null,
    Bool(bool),
    I16(i16),
    I32(i32),
    I64(i64),
    F64Bits(u64),
    Date32(i32),
    TsMicro(i64),
    Utf8(String),
}

#[derive(Debug, Clone)]
pub struct PrimaryKeyIndexBits {
    pub key_types: Vec<ColType>,
    pub entries: Vec<Vec<KeyValueBits>>,
}

pub open spec fn spec_col_type_tag(kt: ColType) -> u8 {
    match kt {
        ColType::Bool => 1u8,
        ColType::I16 => 2u8,
        ColType::I32 => 3u8,
        ColType::I64 => 4u8,
        ColType::F64 => 5u8,
        ColType::Date32 => 6u8,
        ColType::TsMicro => 7u8,
        ColType::Utf8 => 8u8,
    }
}

pub open spec fn spec_tag_to_col_type(tag: u8) -> Option<ColType> {
    if tag == 1u8 {
        Some(ColType::Bool)
    } else if tag == 2u8 {
        Some(ColType::I16)
    } else if tag == 3u8 {
        Some(ColType::I32)
    } else if tag == 4u8 {
        Some(ColType::I64)
    } else if tag == 5u8 {
        Some(ColType::F64)
    } else if tag == 6u8 {
        Some(ColType::Date32)
    } else if tag == 7u8 {
        Some(ColType::TsMicro)
    } else if tag == 8u8 {
        Some(ColType::Utf8)
    } else {
        None
    }
}

pub open spec fn kv_bits_matches_type(v: KeyValueBits, kt: ColType) -> bool {
    match v {
        KeyValueBits::Null => true,
        KeyValueBits::Bool(_) => kt is Bool,
        KeyValueBits::I16(_) => kt is I16,
        KeyValueBits::I32(_) => kt is I32,
        KeyValueBits::I64(_) => kt is I64,
        KeyValueBits::F64Bits(_) => kt is F64,
        KeyValueBits::Date32(_) => kt is Date32,
        KeyValueBits::TsMicro(_) => kt is TsMicro,
        KeyValueBits::Utf8(s) => (kt is Utf8) && encode_utf8(s@).len() <= u32::MAX as int,
    }
}

pub open spec fn kv_bits_eq(a: KeyValueBits, b: KeyValueBits) -> bool {
    match (a, b) {
        (KeyValueBits::Null, KeyValueBits::Null) => true,
        (KeyValueBits::Bool(x), KeyValueBits::Bool(y)) => x == y,
        (KeyValueBits::I16(x), KeyValueBits::I16(y)) => x == y,
        (KeyValueBits::I32(x), KeyValueBits::I32(y)) => x == y,
        (KeyValueBits::I64(x), KeyValueBits::I64(y)) => x == y,
        (KeyValueBits::F64Bits(x), KeyValueBits::F64Bits(y)) => x == y,
        (KeyValueBits::Date32(x), KeyValueBits::Date32(y)) => x == y,
        (KeyValueBits::TsMicro(x), KeyValueBits::TsMicro(y)) => x == y,
        (KeyValueBits::Utf8(x), KeyValueBits::Utf8(y)) => x@ == y@,
        _ => false,
    }
}

pub open spec fn pk_bits_well_formed(idx: &PrimaryKeyIndexBits) -> bool {
    &&& idx.key_types@.len() <= u32::MAX as int
    &&& idx.entries@.len() <= u32::MAX as int
    &&& (idx.key_types@.len() == 0 ==> idx.entries@.len() == 0)
    &&& forall|i: int|
        0 <= i < idx.entries@.len() ==> (#[trigger] idx.entries@[i])@.len() == idx.key_types@.len()
    &&& forall|i: int, j: int|
        0 <= i < idx.entries@.len() && 0 <= j < idx.key_types@.len() ==> kv_bits_matches_type(
            idx.entries@[i]@[j],
            idx.key_types@[j],
        )
}

pub open spec fn pk_bits_eq(a: &PrimaryKeyIndexBits, b: &PrimaryKeyIndexBits) -> bool {
    &&& a.key_types@ == b.key_types@
    &&& a.entries@.len() == b.entries@.len()
    &&& forall|i: int|
        0 <= i < a.entries@.len() ==> (#[trigger] a.entries@[i])@.len() == b.entries@[i]@.len()
    &&& forall|i: int, j: int|
        0 <= i < a.entries@.len() && 0 <= j < a.key_types@.len() ==> kv_bits_eq(
            a.entries@[i]@[j],
            b.entries@[i]@[j],
        )
}

pub open spec fn spec_encode_kv_bits(v: KeyValueBits) -> Seq<u8> {
    match v {
        KeyValueBits::Null => seq![0u8],
        KeyValueBits::Bool(b) => seq![1u8, if b { 1u8 } else { 0u8 }],
        KeyValueBits::I16(x) => seq![1u8] + spec_le_u16(x as u16),
        KeyValueBits::I32(x) | KeyValueBits::Date32(x) => seq![1u8] + spec_le_u32(x as u32),
        KeyValueBits::I64(x) | KeyValueBits::TsMicro(x) => seq![1u8] + spec_le_u64(x as u64),
        KeyValueBits::F64Bits(x) => seq![1u8] + spec_le_u64(x),
        KeyValueBits::Utf8(s) => {
            seq![1u8] + spec_le_u32(encode_utf8(s@).len() as u32) + encode_utf8(s@)
        }
    }
}

pub open spec fn spec_encode_key_types(kts: Seq<ColType>) -> Seq<u8>
    decreases kts.len(),
{
    if kts.len() == 0 {
        seq![]
    } else {
        spec_encode_key_types(kts.drop_last()) + seq![spec_col_type_tag(kts.last())]
    }
}

pub open spec fn spec_encode_pk_row(row: Seq<KeyValueBits>) -> Seq<u8>
    decreases row.len(),
{
    if row.len() == 0 {
        seq![]
    } else {
        spec_encode_pk_row(row.drop_last()) + spec_encode_kv_bits(row.last())
    }
}

pub open spec fn spec_encode_pk_rows(rows: Seq<Vec<KeyValueBits>>) -> Seq<u8>
    decreases rows.len(),
{
    if rows.len() == 0 {
        seq![]
    } else {
        spec_encode_pk_rows(rows.drop_last()) + spec_encode_pk_row(rows.last()@)
    }
}

pub open spec fn spec_encode_pk_header(kts: Seq<ColType>, num_entries: u32) -> Seq<u8> {
    seq![b'I', b'D', b'X', b'1']
        + spec_le_u32(kts.len() as u32)
        + spec_le_u32(num_entries)
        + spec_encode_key_types(kts)
}

pub open spec fn spec_encode_pk_bits(idx: PrimaryKeyIndexBits) -> Seq<u8> {
    spec_encode_pk_header(idx.key_types@, idx.entries@.len() as u32)
        + spec_encode_pk_rows(idx.entries@)
}

pub open spec fn spec_decode_kv_end(s: Seq<u8>, pos: int, kt: ColType) -> Option<int> {
    if pos < 0 || pos >= s.len() {
        None
    } else {
        let present = s[pos];
        if present == 0u8 {
            Some(pos + 1)
        } else if present != 1u8 {
            None
        } else {
            let p = pos + 1;
            match kt {
                ColType::Bool => {
                    if p >= s.len() || s[p] > 1u8 {
                        None
                    } else {
                        Some(p + 1)
                    }
                }
                ColType::I16 => {
                    if s.len() - p < 2 {
                        None
                    } else {
                        Some(p + 2)
                    }
                }
                ColType::I32 | ColType::Date32 => {
                    if s.len() - p < 4 {
                        None
                    } else {
                        Some(p + 4)
                    }
                }
                ColType::I64 | ColType::TsMicro | ColType::F64 => {
                    if s.len() - p < 8 {
                        None
                    } else {
                        Some(p + 8)
                    }
                }
                ColType::Utf8 => {
                    if s.len() - p < 4 {
                        None
                    } else {
                        let slen = spec_from_le_u32(s.subrange(p, p + 4)) as int;
                        let dp = p + 4;
                        if s.len() - dp < slen {
                            None
                        } else if !valid_utf8(s.subrange(dp, dp + slen)) {
                            None
                        } else {
                            Some(dp + slen)
                        }
                    }
                }
            }
        }
    }
}

pub open spec fn spec_decode_pk_row_end(s: Seq<u8>, pos: int, kts: Seq<ColType>, j: int) -> Option<int>
    decreases kts.len() - j,
{
    if j < 0 || j > kts.len() {
        None
    } else if j == kts.len() {
        Some(pos)
    } else {
        match spec_decode_kv_end(s, pos, kts[j]) {
            None => None,
            Some(next_pos) => spec_decode_pk_row_end(s, next_pos, kts, j + 1),
        }
    }
}

pub open spec fn spec_decode_pk_rows_end(
    s: Seq<u8>,
    pos: int,
    kts: Seq<ColType>,
    rem: nat,
) -> Option<int>
    decreases rem,
{
    if rem == 0 {
        Some(pos)
    } else {
        match spec_decode_pk_row_end(s, pos, kts, 0) {
            None => None,
            Some(next_pos) => spec_decode_pk_rows_end(s, next_pos, kts, (rem - 1) as nat),
        }
    }
}

pub open spec fn spec_decode_key_types(s: Seq<u8>, pos: int, rem: nat) -> Option<Seq<ColType>>
    decreases rem,
{
    if rem == 0 {
        Some(seq![])
    } else if pos < 0 || pos >= s.len() {
        None
    } else {
        match (spec_tag_to_col_type(s[pos]), spec_decode_key_types(s, pos + 1, (rem - 1) as nat)) {
            (Some(kt), Some(rest)) => Some(seq![kt] + rest),
            _ => None,
        }
    }
}

pub open spec fn spec_pk_bits_decodable(s: Seq<u8>) -> bool {
    if s.len() < 12 || s[0] != b'I' || s[1] != b'D' || s[2] != b'X' || s[3] != b'1' {
        false
    } else {
        let num_keys = spec_from_le_u32(s.subrange(4, 8)) as nat;
        let num_entries = spec_from_le_u32(s.subrange(8, 12)) as nat;
        if s.len() - 12 < num_keys {
            false
        } else {
            match spec_decode_key_types(s, 12, num_keys) {
                None => false,
                Some(kts) => {
                    if num_keys == 0 && num_entries > 0 {
                        false
                    } else {
                        let pos0 = 12 + (num_keys as int);
                        match spec_decode_pk_rows_end(s, pos0, kts, num_entries) {
                            None => false,
                            Some(end_pos) => end_pos == s.len(),
                        }
                    }
                }
            }
        }
    }
}

pub fn validate_utf8_to_string(bytes: &[u8]) -> (res: Result<String, String>)
    ensures
        res is Ok <==> valid_utf8(bytes@),
        res matches Ok(s) ==> (
            s@ == vstd::utf8::decode_utf8(bytes@)
            && encode_utf8(s@) =~= bytes@
        ),
{
    if !is_valid_utf8(bytes) {
        return Err("invalid utf8 in primary.idx".to_string());
    }
    let s_ref = unsafe { str::from_utf8_unchecked(bytes) };
    let s = s_ref.to_owned();
    proof {
        vstd::utf8::decode_utf8_encode_utf8(bytes@);
        vstd::utf8::encode_utf8_decode_utf8(s@);
        assert(encode_utf8(s@) =~= bytes@);
    }
    Ok(s)
}

proof fn lemma_kv_bits_encode_injective(a: KeyValueBits, b: KeyValueBits, kt: ColType, tail_a: Seq<u8>, tail_b: Seq<u8>)
    requires
        kv_bits_matches_type(a, kt),
        kv_bits_matches_type(b, kt),
        spec_encode_kv_bits(a) + tail_a =~= spec_encode_kv_bits(b) + tail_b,
    ensures
        kv_bits_eq(a, b),
        spec_encode_kv_bits(a).len() == spec_encode_kv_bits(b).len(),
        tail_a =~= tail_b,
{
    let enc_a = spec_encode_kv_bits(a);
    let enc_b = spec_encode_kv_bits(b);
    let full = enc_a + tail_a;
    assert(full[0] == enc_a[0] && full[0] == enc_b[0]);
    if a is Null {
        assert(b is Null);
    } else {
        assert(!(b is Null));
        match (a, b) {
            (KeyValueBits::Bool(x), KeyValueBits::Bool(y)) => {
                assert(full[1] == enc_a[1] && full[1] == enc_b[1]);
                assert(x == y);
            }
            (KeyValueBits::I16(x), KeyValueBits::I16(y)) => {
                lemma_le_u16_roundtrip(x as u16);
                lemma_le_u16_roundtrip(y as u16);
                assert(full.subrange(1, 3) =~= spec_le_u16(x as u16));
                assert(full.subrange(1, 3) =~= spec_le_u16(y as u16));
                assert((x as u16) == (y as u16));
                assert(x == y) by (bit_vector) requires (x as u16) == (y as u16);
            }
            (KeyValueBits::I32(x), KeyValueBits::I32(y))
            | (KeyValueBits::Date32(x), KeyValueBits::Date32(y)) => {
                lemma_le_u32_roundtrip(x as u32);
                lemma_le_u32_roundtrip(y as u32);
                assert(full.subrange(1, 5) =~= spec_le_u32(x as u32));
                assert(full.subrange(1, 5) =~= spec_le_u32(y as u32));
                assert((x as u32) == (y as u32));
                assert(x == y) by (bit_vector) requires (x as u32) == (y as u32);
            }
            (KeyValueBits::I64(x), KeyValueBits::I64(y))
            | (KeyValueBits::TsMicro(x), KeyValueBits::TsMicro(y)) => {
                lemma_le_u64_roundtrip(x as u64);
                lemma_le_u64_roundtrip(y as u64);
                assert(full.subrange(1, 9) =~= spec_le_u64(x as u64));
                assert(full.subrange(1, 9) =~= spec_le_u64(y as u64));
                assert((x as u64) == (y as u64));
                assert(x == y) by (bit_vector) requires (x as u64) == (y as u64);
            }
            (KeyValueBits::F64Bits(x), KeyValueBits::F64Bits(y)) => {
                lemma_le_u64_roundtrip(x);
                lemma_le_u64_roundtrip(y);
                assert(full.subrange(1, 9) =~= spec_le_u64(x));
                assert(full.subrange(1, 9) =~= spec_le_u64(y));
                assert(x == y);
            }
            (KeyValueBits::Utf8(sa), KeyValueBits::Utf8(sb)) => {
                let ba = encode_utf8(sa@);
                let bb = encode_utf8(sb@);
                lemma_le_u32_roundtrip(ba.len() as u32);
                lemma_le_u32_roundtrip(bb.len() as u32);
                assert(full.subrange(1, 5) =~= spec_le_u32(ba.len() as u32));
                assert(full.subrange(1, 5) =~= spec_le_u32(bb.len() as u32));
                assert(ba.len() == bb.len());
                assert(full.subrange(5, 5 + ba.len() as int) =~= ba);
                assert(full.subrange(5, 5 + bb.len() as int) =~= bb);
                assert(ba =~= bb);
                vstd::utf8::encode_utf8_decode_utf8(sa@);
                vstd::utf8::encode_utf8_decode_utf8(sb@);
                assert(sa@ == sb@);
            }
            _ => {
                assert(false);
            }
        }
    }
    assert(tail_a =~= full.subrange(enc_a.len() as int, full.len() as int));
    assert(tail_b =~= full.subrange(enc_b.len() as int, full.len() as int));
}

proof fn lemma_pk_row_encode_front(row: Seq<KeyValueBits>)
    requires
        row.len() > 0,
    ensures
        spec_encode_pk_row(row) =~= spec_encode_kv_bits(row[0]) + spec_encode_pk_row(row.drop_first()),
    decreases row.len(),
{
    if row.len() == 1 {
        assert(row.drop_last() =~= seq![]);
        assert(row.drop_first() =~= seq![]);
    } else {
        lemma_pk_row_encode_front(row.drop_last());
        assert(row.drop_last().drop_first() =~= row.drop_first().drop_last());
    }
}

proof fn lemma_pk_rows_encode_front(rows: Seq<Vec<KeyValueBits>>)
    requires
        rows.len() > 0,
    ensures
        spec_encode_pk_rows(rows) =~= spec_encode_pk_row(rows[0]@) + spec_encode_pk_rows(rows.drop_first()),
    decreases rows.len(),
{
    if rows.len() == 1 {
        assert(rows.drop_last() =~= seq![]);
        assert(rows.drop_first() =~= seq![]);
    } else {
        lemma_pk_rows_encode_front(rows.drop_last());
        assert(rows.drop_last().drop_first() =~= rows.drop_first().drop_last());
    }
}

proof fn lemma_key_types_encode_front(kts: Seq<ColType>)
    requires
        kts.len() > 0,
    ensures
        spec_encode_key_types(kts) =~= seq![spec_col_type_tag(kts[0])] + spec_encode_key_types(kts.drop_first()),
    decreases kts.len(),
{
    if kts.len() == 1 {
        assert(kts.drop_last() =~= seq![]);
        assert(kts.drop_first() =~= seq![]);
    } else {
        lemma_key_types_encode_front(kts.drop_last());
        assert(kts.drop_last().drop_first() =~= kts.drop_first().drop_last());
    }
}

proof fn lemma_encode_key_types_len(kts: Seq<ColType>)
    ensures
        spec_encode_key_types(kts).len() == kts.len(),
    decreases kts.len(),
{
    if kts.len() > 0 {
        lemma_encode_key_types_len(kts.drop_last());
    }
}

proof fn lemma_pk_row_encode_injective(
    row_a: Seq<KeyValueBits>,
    row_b: Seq<KeyValueBits>,
    kts: Seq<ColType>,
    tail_a: Seq<u8>,
    tail_b: Seq<u8>,
)
    requires
        row_a.len() == kts.len(),
        row_b.len() == kts.len(),
        forall|j: int| 0 <= j < kts.len() ==> kv_bits_matches_type(row_a[j], kts[j]),
        forall|j: int| 0 <= j < kts.len() ==> kv_bits_matches_type(row_b[j], kts[j]),
        spec_encode_pk_row(row_a) + tail_a =~= spec_encode_pk_row(row_b) + tail_b,
    ensures
        forall|j: int| 0 <= j < kts.len() ==> kv_bits_eq(row_a[j], row_b[j]),
        spec_encode_pk_row(row_a).len() == spec_encode_pk_row(row_b).len(),
        tail_a =~= tail_b,
    decreases kts.len(),
{
    if kts.len() == 0 {
        assert(spec_encode_pk_row(row_a) =~= seq![]);
        assert(spec_encode_pk_row(row_b) =~= seq![]);
    } else {
        lemma_pk_row_encode_front(row_a);
        lemma_pk_row_encode_front(row_b);
        let rest_a = row_a.drop_first();
        let rest_b = row_b.drop_first();
        let rest_kts = kts.drop_first();
        let new_tail_a = spec_encode_pk_row(rest_a) + tail_a;
        let new_tail_b = spec_encode_pk_row(rest_b) + tail_b;
        assert(spec_encode_kv_bits(row_a[0]) + new_tail_a =~= spec_encode_pk_row(row_a) + tail_a);
        assert(spec_encode_kv_bits(row_b[0]) + new_tail_b =~= spec_encode_pk_row(row_b) + tail_b);
        lemma_kv_bits_encode_injective(row_a[0], row_b[0], kts[0], new_tail_a, new_tail_b);
        lemma_pk_row_encode_injective(rest_a, rest_b, rest_kts, tail_a, tail_b);
        assert forall|j: int| 0 <= j < kts.len() implies kv_bits_eq(row_a[j], row_b[j]) by {
            if j > 0 {
                assert(row_a[j] == rest_a[j - 1]);
                assert(row_b[j] == rest_b[j - 1]);
            }
        };
    }
}

proof fn lemma_pk_rows_encode_injective(
    rows_a: Seq<Vec<KeyValueBits>>,
    rows_b: Seq<Vec<KeyValueBits>>,
    kts: Seq<ColType>,
    tail_a: Seq<u8>,
    tail_b: Seq<u8>,
)
    requires
        rows_a.len() == rows_b.len(),
        forall|i: int| 0 <= i < rows_a.len() ==> (#[trigger] rows_a[i])@.len() == kts.len(),
        forall|i: int| 0 <= i < rows_b.len() ==> (#[trigger] rows_b[i])@.len() == kts.len(),
        forall|i: int, j: int|
            0 <= i < rows_a.len() && 0 <= j < kts.len() ==> kv_bits_matches_type(rows_a[i]@[j], kts[j]),
        forall|i: int, j: int|
            0 <= i < rows_b.len() && 0 <= j < kts.len() ==> kv_bits_matches_type(rows_b[i]@[j], kts[j]),
        spec_encode_pk_rows(rows_a) + tail_a =~= spec_encode_pk_rows(rows_b) + tail_b,
    ensures
        forall|i: int, j: int|
            0 <= i < rows_a.len() && 0 <= j < kts.len() ==> kv_bits_eq(rows_a[i]@[j], rows_b[i]@[j]),
    decreases rows_a.len(),
{
    if rows_a.len() > 0 {
        lemma_pk_rows_encode_front(rows_a);
        lemma_pk_rows_encode_front(rows_b);
        let rest_a = rows_a.drop_first();
        let rest_b = rows_b.drop_first();
        let new_tail_a = spec_encode_pk_rows(rest_a) + tail_a;
        let new_tail_b = spec_encode_pk_rows(rest_b) + tail_b;
        assert(spec_encode_pk_row(rows_a[0]@) + new_tail_a =~= spec_encode_pk_rows(rows_a) + tail_a);
        assert(spec_encode_pk_row(rows_b[0]@) + new_tail_b =~= spec_encode_pk_rows(rows_b) + tail_b);
        lemma_pk_row_encode_injective(rows_a[0]@, rows_b[0]@, kts, new_tail_a, new_tail_b);
        lemma_pk_rows_encode_injective(rest_a, rest_b, kts, tail_a, tail_b);
        assert forall|i: int, j: int|
            0 <= i < rows_a.len() && 0 <= j < kts.len()
            implies kv_bits_eq(rows_a[i]@[j], rows_b[i]@[j]) by {
            if i > 0 {
                assert(rows_a[i] == rest_a[i - 1]);
                assert(rows_b[i] == rest_b[i - 1]);
            }
        };
    }
}

pub proof fn lemma_pk_bits_encode_injective(a: PrimaryKeyIndexBits, b: PrimaryKeyIndexBits)
    requires
        pk_bits_well_formed(&a),
        pk_bits_well_formed(&b),
        spec_encode_pk_bits(a) =~= spec_encode_pk_bits(b),
    ensures
        pk_bits_eq(&a, &b),
{
    let enc = spec_encode_pk_bits(a);
    let nk_a = a.key_types@.len() as u32;
    let nk_b = b.key_types@.len() as u32;
    let ne_a = a.entries@.len() as u32;
    let ne_b = b.entries@.len() as u32;
    lemma_le_u32_roundtrip(nk_a);
    lemma_le_u32_roundtrip(nk_b);
    lemma_le_u32_roundtrip(ne_a);
    lemma_le_u32_roundtrip(ne_b);
    assert(enc.subrange(4, 8) =~= spec_le_u32(nk_a));
    assert(enc.subrange(4, 8) =~= spec_le_u32(nk_b));
    assert(enc.subrange(8, 12) =~= spec_le_u32(ne_a));
    assert(enc.subrange(8, 12) =~= spec_le_u32(ne_b));
    assert(nk_a == nk_b && ne_a == ne_b);
    let nk = a.key_types@.len();
    lemma_encode_key_types_len(a.key_types@);
    lemma_encode_key_types_len(b.key_types@);
    let kt_a = spec_encode_key_types(a.key_types@);
    let kt_b = spec_encode_key_types(b.key_types@);
    assert(enc.subrange(12, 12 + (nk as int)) =~= kt_a);
    assert(enc.subrange(12, 12 + (nk as int)) =~= kt_b);
    assert(spec_encode_pk_rows(a.entries@) =~= enc.subrange(12 + (nk as int), enc.len() as int));
    assert(spec_encode_pk_rows(b.entries@) =~= enc.subrange(12 + (nk as int), enc.len() as int));
    assert(kt_a + spec_encode_pk_rows(a.entries@) =~= kt_b + spec_encode_pk_rows(b.entries@));
    lemma_key_types_len_and_injective(a.key_types@, b.key_types@, spec_encode_pk_rows(a.entries@), spec_encode_pk_rows(b.entries@));
    lemma_pk_rows_encode_injective(a.entries@, b.entries@, a.key_types@, seq![], seq![]);
}

proof fn lemma_key_types_len_and_injective(
    a: Seq<ColType>,
    b: Seq<ColType>,
    tail_a: Seq<u8>,
    tail_b: Seq<u8>,
)
    requires
        a.len() == b.len(),
        spec_encode_key_types(a) + tail_a =~= spec_encode_key_types(b) + tail_b,
    ensures
        spec_encode_key_types(a).len() == a.len(),
        spec_encode_key_types(b).len() == b.len(),
        a =~= b,
    decreases a.len(),
{
    lemma_encode_key_types_len(a);
    lemma_encode_key_types_len(b);
    if a.len() > 0 {
        lemma_key_types_encode_front(a);
        lemma_key_types_encode_front(b);
        let full = spec_encode_key_types(a) + tail_a;
        assert(full[0] == spec_col_type_tag(a[0]));
        assert(full[0] == spec_col_type_tag(b[0]));
        assert(spec_tag_to_col_type(spec_col_type_tag(a[0])) == Some(a[0]));
        assert(spec_tag_to_col_type(spec_col_type_tag(b[0])) == Some(b[0]));
        assert(a[0] == b[0]);
        assert(spec_encode_key_types(a.drop_first()) + tail_a =~= full.drop_first());
        assert(spec_encode_key_types(b.drop_first()) + tail_b =~= full.drop_first());
        lemma_key_types_len_and_injective(a.drop_first(), b.drop_first(), tail_a, tail_b);
        assert(a =~= seq![a[0]] + a.drop_first());
        assert(b =~= seq![b[0]] + b.drop_first());
    }
}

proof fn lemma_kv_decode_end_on_encode(v: KeyValueBits, kt: ColType, tail: Seq<u8>)
    requires
        kv_bits_matches_type(v, kt),
    ensures
        spec_decode_kv_end(spec_encode_kv_bits(v) + tail, 0, kt)
            == Some(spec_encode_kv_bits(v).len() as int),
{
    let enc = spec_encode_kv_bits(v);
    let s = enc + tail;
    match v {
        KeyValueBits::Null => {
            assert(s[0] == 0u8);
        }
        KeyValueBits::Bool(b) => {
            assert(s[0] == 1u8);
            assert(s[1] == if b { 1u8 } else { 0u8 });
        }
        KeyValueBits::I16(x) => {
            lemma_le_u16_roundtrip(x as u16);
        }
        KeyValueBits::I32(x) | KeyValueBits::Date32(x) => {
            lemma_le_u32_roundtrip(x as u32);
        }
        KeyValueBits::I64(x) | KeyValueBits::TsMicro(x) => {
            lemma_le_u64_roundtrip(x as u64);
        }
        KeyValueBits::F64Bits(x) => {
            lemma_le_u64_roundtrip(x);
        }
        KeyValueBits::Utf8(st) => {
            let b = encode_utf8(st@);
            lemma_le_u32_roundtrip(b.len() as u32);
            vstd::utf8::encode_utf8_valid_utf8(st@);
            assert(s.subrange(1, 5) =~= spec_le_u32(b.len() as u32));
            assert(s.subrange(5, 5 + b.len() as int) =~= b);
        }
    }
}

proof fn lemma_pk_row_decode_end_on_encode(
    s: Seq<u8>,
    pos: int,
    row: Seq<KeyValueBits>,
    kts: Seq<ColType>,
    j: int,
    tail: Seq<u8>,
)
    requires
        0 <= pos,
        0 <= j <= kts.len(),
        row.len() == kts.len() - j,
        forall|k: int| 0 <= k < row.len() ==> kv_bits_matches_type(row[k], kts[j + k]),
        s.len() >= pos + spec_encode_pk_row(row).len() + tail.len(),
        s.subrange(pos, s.len() as int) =~= spec_encode_pk_row(row) + tail,
    ensures
        spec_decode_pk_row_end(s, pos, kts, j)
            == Some(pos + spec_encode_pk_row(row).len() as int),
    decreases row.len(),
{
    if j == kts.len() {
        assert(row =~= seq![]);
        assert(spec_encode_pk_row(row) =~= seq![]);
    } else {
        lemma_pk_row_encode_front(row);
        let first = row[0];
        let rest = row.drop_first();
        let next_tail = spec_encode_pk_row(rest) + tail;
        assert(s.subrange(pos, s.len() as int) =~= spec_encode_kv_bits(first) + next_tail);
        lemma_kv_decode_end_on_encode(first, kts[j], next_tail);
        lemma_decode_kv_end_shift(s, pos, kts[j]);
        let next_pos = pos + spec_encode_kv_bits(first).len() as int;
        assert(s.subrange(next_pos, s.len() as int)
            =~= s.subrange(pos, s.len() as int).subrange(spec_encode_kv_bits(first).len() as int, (s.len() - pos) as int));
        assert(s.subrange(next_pos, s.len() as int) =~= next_tail);
        lemma_pk_row_decode_end_on_encode(s, next_pos, rest, kts, j + 1, tail);
    }
}

proof fn lemma_decode_kv_end_shift(s: Seq<u8>, pos: int, kt: ColType)
    requires
        0 <= pos <= s.len(),
    ensures
        spec_decode_kv_end(s, pos, kt) == match spec_decode_kv_end(s.subrange(pos, s.len() as int), 0, kt) {
            None => None,
            Some(off) => Some(pos + off),
        },
{
    let sub = s.subrange(pos, s.len() as int);
    if pos < s.len() {
        assert(sub[0] == s[pos]);
        if pos + 1 < s.len() {
            assert(sub[1] == s[pos + 1]);
        }
        if s.len() - (pos + 1) >= 2 {
            assert(sub.subrange(1, 3) =~= s.subrange(pos + 1, pos + 3));
        }
        if s.len() - (pos + 1) >= 4 {
            assert(sub.subrange(1, 5) =~= s.subrange(pos + 1, pos + 5));
            let slen = spec_from_le_u32(s.subrange(pos + 1, pos + 5)) as int;
            if s.len() - (pos + 5) >= slen {
                assert(sub.subrange(5, 5 + slen) =~= s.subrange(pos + 5, pos + 5 + slen));
            }
        }
        if s.len() - (pos + 1) >= 8 {
            assert(sub.subrange(1, 9) =~= s.subrange(pos + 1, pos + 9));
        }
    }
}

proof fn lemma_pk_rows_decode_end_on_encode(
    s: Seq<u8>,
    pos: int,
    rows: Seq<Vec<KeyValueBits>>,
    kts: Seq<ColType>,
)
    requires
        0 <= pos,
        forall|i: int| 0 <= i < rows.len() ==> (#[trigger] rows[i])@.len() == kts.len(),
        forall|i: int, j: int|
            0 <= i < rows.len() && 0 <= j < kts.len() ==> kv_bits_matches_type(rows[i]@[j], kts[j]),
        s.len() == pos + spec_encode_pk_rows(rows).len(),
        s.subrange(pos, s.len() as int) =~= spec_encode_pk_rows(rows),
    ensures
        spec_decode_pk_rows_end(s, pos, kts, rows.len()) == Some(s.len() as int),
    decreases rows.len(),
{
    if rows.len() > 0 {
        lemma_pk_rows_encode_front(rows);
        let first = rows[0]@;
        let rest = rows.drop_first();
        let tail = spec_encode_pk_rows(rest);
        assert(s.subrange(pos, s.len() as int) =~= spec_encode_pk_row(first) + tail);
        lemma_pk_row_decode_end_on_encode(s, pos, first, kts, 0, tail);
        let next_pos = pos + spec_encode_pk_row(first).len() as int;
        assert(s.subrange(next_pos, s.len() as int)
            =~= s.subrange(pos, s.len() as int).subrange(spec_encode_pk_row(first).len() as int, (s.len() - pos) as int));
        assert(s.subrange(next_pos, s.len() as int) =~= tail);
        lemma_pk_rows_decode_end_on_encode(s, next_pos, rest, kts);
    }
}

proof fn lemma_decode_key_types_on_encode(s: Seq<u8>, pos: int, kts: Seq<ColType>, tail: Seq<u8>)
    requires
        0 <= pos,
        s.len() >= pos + kts.len() + tail.len(),
        s.subrange(pos, s.len() as int) =~= spec_encode_key_types(kts) + tail,
    ensures
        spec_encode_key_types(kts).len() == kts.len(),
        spec_decode_key_types(s, pos, kts.len()) == Some(kts),
    decreases kts.len(),
{
    if kts.len() == 0 {
        assert(spec_encode_key_types(kts) =~= seq![]);
    } else {
        lemma_key_types_encode_front(kts);
        lemma_encode_key_types_len(kts.drop_first());
        let rest = kts.drop_first();
        let sub = s.subrange(pos, s.len() as int);
        assert(sub[0] == spec_col_type_tag(kts[0]));
        assert(s[pos] == spec_col_type_tag(kts[0]));
        assert(spec_tag_to_col_type(spec_col_type_tag(kts[0])) == Some(kts[0]));
        assert(s.subrange(pos + 1, s.len() as int) =~= sub.subrange(1, sub.len() as int));
        assert(s.subrange(pos + 1, s.len() as int) =~= spec_encode_key_types(rest) + tail);
        lemma_decode_key_types_on_encode(s, pos + 1, rest, tail);
        assert(seq![kts[0]] + rest =~= kts);
    }
}

pub proof fn lemma_pk_bits_encode_is_decodable(idx: PrimaryKeyIndexBits)
    requires
        pk_bits_well_formed(&idx),
    ensures
        spec_pk_bits_decodable(spec_encode_pk_bits(idx)),
{
    let s = spec_encode_pk_bits(idx);
    let nk = idx.key_types@.len() as u32;
    let ne = idx.entries@.len() as u32;
    lemma_le_u32_roundtrip(nk);
    lemma_le_u32_roundtrip(ne);
    assert(s.subrange(4, 8) =~= spec_le_u32(nk));
    assert(s.subrange(8, 12) =~= spec_le_u32(ne));
    let tail = spec_encode_pk_rows(idx.entries@);
    lemma_encode_key_types_len(idx.key_types@);
    assert(s.subrange(12, s.len() as int) =~= spec_encode_key_types(idx.key_types@) + tail);
    lemma_decode_key_types_on_encode(s, 12, idx.key_types@, tail);
    let pos0 = 12 + (idx.key_types@.len() as int);
    assert(s.subrange(pos0, s.len() as int)
        =~= s.subrange(12, s.len() as int).subrange(idx.key_types@.len() as int, (s.len() - 12) as int));
    assert(s.subrange(pos0, s.len() as int) =~= tail);
    lemma_pk_rows_decode_end_on_encode(s, pos0, idx.entries@, idx.key_types@);
}

proof fn lemma_pk_decodable_key_types_none(s: Seq<u8>, num_keys: nat)
    requires
        s.len() >= 12,
        num_keys == spec_from_le_u32(s.subrange(4, 8)) as nat,
        spec_decode_key_types(s, 12, num_keys) is None,
    ensures
        !spec_pk_bits_decodable(s),
{
}

proof fn lemma_pk_decodable_rows_none(
    s: Seq<u8>,
    num_keys: nat,
    num_entries: nat,
    kts: Seq<ColType>,
)
    requires
        s.len() >= 12,
        num_keys == spec_from_le_u32(s.subrange(4, 8)) as nat,
        num_entries == spec_from_le_u32(s.subrange(8, 12)) as nat,
        spec_decode_key_types(s, 12, num_keys) == Some(kts),
        spec_decode_pk_rows_end(s, 12 + (num_keys as int), kts, num_entries) is None,
    ensures
        !spec_pk_bits_decodable(s),
{
}

impl PrimaryKeyIndexBits {
    #[verifier::rlimit(30)]
    pub fn try_encode(&self) -> (res: Result<Vec<u8>, String>)
        ensures
            res matches Ok(buf) ==> (
                pk_bits_well_formed(self)
                && buf@ =~= spec_encode_pk_bits(*self)
            ),
    {
        let num_keys = match u32::try_from(self.key_types.len()) {
            Ok(v) => v,
            Err(_) => return Err("primary.idx key_types overflows u32".to_string()),
        };
        let num_entries = match u32::try_from(self.entries.len()) {
            Ok(v) => v,
            Err(_) => return Err("primary.idx entries overflows u32".to_string()),
        };
        if self.key_types.is_empty() && !self.entries.is_empty() {
            return Err("non-empty primary.idx with 0 key columns".to_string());
        }
        let mut buf: Vec<u8> = Vec::new();
        buf.push(b'I');
        buf.push(b'D');
        buf.push(b'X');
        buf.push(b'1');
        push_u32_le(&mut buf, num_keys);
        push_u32_le(&mut buf, num_entries);

        let mut k: usize = 0;
        let ghost mut enc_kts: Seq<ColType> = seq![];
        while k < self.key_types.len()
            invariant
                0 <= k <= self.key_types@.len(),
                enc_kts =~= self.key_types@.subrange(0, k as int),
                buf@ =~= seq![b'I', b'D', b'X', b'1'] + spec_le_u32(num_keys)
                    + spec_le_u32(num_entries) + spec_encode_key_types(enc_kts),
            decreases self.key_types@.len() - k,
        {
            let kt = self.key_types[k];
            let tag: u8 = match kt {
                ColType::Bool => 1,
                ColType::I16 => 2,
                ColType::I32 => 3,
                ColType::I64 => 4,
                ColType::F64 => 5,
                ColType::Date32 => 6,
                ColType::TsMicro => 7,
                ColType::Utf8 => 8,
            };
            buf.push(tag);
            proof {
                let next_kts = self.key_types@.subrange(0, (k + 1) as int);
                assert(next_kts.drop_last() =~= enc_kts);
                assert(next_kts.last() == kt);
                enc_kts = next_kts;
            }
            k += 1;
        }
        proof {
            assert(enc_kts =~= self.key_types@);
            assert(buf@ =~= spec_encode_pk_header(self.key_types@, num_entries));
        }

        let mut r: usize = 0;
        while r < self.entries.len()
            invariant
                0 <= r <= self.entries@.len(),
                num_keys as int == self.key_types@.len(),
                num_entries as int == self.entries@.len(),
                !(self.key_types@.len() == 0 && self.entries@.len() > 0),
                forall|i: int|
                    0 <= i < r ==> (#[trigger] self.entries@[i])@.len() == self.key_types@.len(),
                forall|i: int, j: int|
                    0 <= i < r && 0 <= j < self.key_types@.len() ==> kv_bits_matches_type(
                        self.entries@[i]@[j],
                        self.key_types@[j],
                    ),
                buf@ =~= spec_encode_pk_header(self.key_types@, num_entries)
                    + spec_encode_pk_rows(self.entries@.subrange(0, r as int)),
            decreases self.entries@.len() - r,
        {
            let row = &self.entries[r];
            if row.len() != self.key_types.len() {
                return Err("primary.idx row width mismatch".to_string());
            }
            let ghost prev_buf = buf@;
            let mut c: usize = 0;
            while c < row.len()
                invariant
                    0 <= c <= row@.len() == self.key_types@.len(),
                    forall|j: int|
                        0 <= j < c ==> kv_bits_matches_type(row@[j], self.key_types@[j]),
                    buf@ =~= prev_buf + spec_encode_pk_row(row@.subrange(0, c as int)),
                decreases row@.len() - c,
            {
                let kt = self.key_types[c];
                let val = &row[c];
                let ghost row_pref = row@.subrange(0, c as int);
                let ghost next_row_pref = row@.subrange(0, (c + 1) as int);
                match (val, kt) {
                    (KeyValueBits::Null, _) => {
                        buf.push(0u8);
                    }
                    (KeyValueBits::Bool(v), ColType::Bool) => {
                        buf.push(1u8);
                        buf.push(if *v { 1u8 } else { 0u8 });
                    }
                    (KeyValueBits::I16(v), ColType::I16) => {
                        buf.push(1u8);
                        push_u16_le(&mut buf, *v as u16);
                    }
                    (KeyValueBits::I32(v), ColType::I32)
                    | (KeyValueBits::Date32(v), ColType::Date32) => {
                        buf.push(1u8);
                        push_u32_le(&mut buf, *v as u32);
                    }
                    (KeyValueBits::I64(v), ColType::I64)
                    | (KeyValueBits::TsMicro(v), ColType::TsMicro) => {
                        buf.push(1u8);
                        push_u64_le(&mut buf, *v as u64);
                    }
                    (KeyValueBits::F64Bits(v), ColType::F64) => {
                        buf.push(1u8);
                        push_u64_le(&mut buf, *v);
                    }
                    (KeyValueBits::Utf8(s), ColType::Utf8) => {
                        let s_bytes = s.as_str().as_bytes();
                        let slen = match u32::try_from(s_bytes.len()) {
                            Ok(v) => v,
                            Err(_) => return Err("primary.idx utf8 string exceeds u32::MAX".to_string()),
                        };
                        buf.push(1u8);
                        push_u32_le(&mut buf, slen);
                        buf.extend_from_slice(s_bytes);
                    }
                    _ => return Err("primary.idx value type mismatch".to_string()),
                }
                proof {
                    assert(next_row_pref.drop_last() =~= row_pref);
                    assert(next_row_pref.last() == row@[c as int]);
                    assert(buf@ =~= prev_buf + spec_encode_pk_row(next_row_pref));
                }
                c += 1;
            }
            proof {
                assert(row@.subrange(0, row@.len() as int) =~= row@);
                let next_rows = self.entries@.subrange(0, (r + 1) as int);
                assert(next_rows.drop_last() =~= self.entries@.subrange(0, r as int));
                assert(next_rows.last() == self.entries@[r as int]);
                assert(buf@ =~= spec_encode_pk_header(self.key_types@, num_entries)
                    + spec_encode_pk_rows(next_rows));
            }
            r += 1;
        }
        proof {
            assert(self.entries@.subrange(0, self.entries@.len() as int) =~= self.entries@);
        }
        Ok(buf)
    }

    #[verifier::rlimit(30)]
    pub fn decode(bytes: &[u8]) -> (res: Result<Self, String>)
        ensures
            res is Ok <==> spec_pk_bits_decodable(bytes@),
            res matches Ok(d) ==> (
                pk_bits_well_formed(&d)
                && spec_encode_pk_bits(d) =~= bytes@
            ),
    {
        if bytes.len() < 12 || bytes[0] != b'I' || bytes[1] != b'D' || bytes[2] != b'X'
            || bytes[3] != b'1'
        {
            return Err("invalid primary.idx header".to_string());
        }
        let num_keys_u32 = read_u32_le(bytes, 4);
        let num_entries_u32 = read_u32_le(bytes, 8);
        let num_keys = num_keys_u32 as usize;
        let num_entries = num_entries_u32 as usize;
        proof {
            assert(num_keys as nat == spec_from_le_u32(bytes@.subrange(4, 8)) as nat);
            assert(num_entries as nat == spec_from_le_u32(bytes@.subrange(8, 12)) as nat);
        }
        let mut pos: usize = 12;
        if bytes.len() - pos < num_keys {
            return Err("truncated primary.idx key types".to_string());
        }
        let mut key_types: Vec<ColType> = Vec::with_capacity(num_keys);
        let mut ki: usize = 0;
        while ki < num_keys
            invariant
                0 <= ki <= num_keys,
                12 + num_keys <= bytes@.len(),
                num_keys as nat == spec_from_le_u32(bytes@.subrange(4, 8)) as nat,
                num_entries as nat == spec_from_le_u32(bytes@.subrange(8, 12)) as nat,
                pos == 12 + ki,
                key_types@.len() == ki,
                spec_encode_key_types(key_types@) =~= bytes@.subrange(12, pos as int),
                spec_decode_key_types(bytes@, 12, num_keys as nat) == match spec_decode_key_types(bytes@, pos as int, (num_keys - ki) as nat) {
                    None => None,
                    Some(rest) => Some(key_types@ + rest),
                },
            decreases num_keys - ki,
        {
            let tag = bytes[pos];
            let kt = match tag {
                1 => ColType::Bool,
                2 => ColType::I16,
                3 => ColType::I32,
                4 => ColType::I64,
                5 => ColType::F64,
                6 => ColType::Date32,
                7 => ColType::TsMicro,
                8 => ColType::Utf8,
                _ => {
                    proof {
                        assert(ki < num_keys);
                        assert(spec_tag_to_col_type(tag) is None);
                        reveal_with_fuel(spec_decode_key_types, 2);
                        assert(spec_decode_key_types(bytes@, pos as int, (num_keys - ki) as nat) is None);
                        assert(spec_decode_key_types(bytes@, 12, num_keys as nat) is None);
                        lemma_pk_decodable_key_types_none(bytes@, num_keys as nat);
                    }
                    return Err("unknown primary.idx key type tag".to_string());
                }
            };
            let ghost prev_kts = key_types@;
            key_types.push(kt);
            proof {
                assert(key_types@.drop_last() =~= prev_kts);
                assert(key_types@.last() == kt);
                assert(bytes@.subrange(12, (pos + 1) as int)
                    =~= bytes@.subrange(12, pos as int) + seq![tag]);
                // Relate spec_decode_key_types step
                assert(spec_tag_to_col_type(tag) == Some(kt));
                lemma_decode_key_types_step_assoc(bytes@, 12, pos as int, (num_keys - ki) as nat, prev_kts, kt);
            }
            pos += 1;
            ki += 1;
        }
        proof {
            assert(spec_decode_key_types(bytes@, pos as int, 0nat) == Some(Seq::<ColType>::empty()));
            assert(key_types@ + Seq::<ColType>::empty() =~= key_types@);
            assert(spec_decode_key_types(bytes@, 12, num_keys as nat) == Some(key_types@));
            lemma_from_le_u32_roundtrip(bytes@.subrange(4, 8));
            lemma_from_le_u32_roundtrip(bytes@.subrange(8, 12));
            assert(bytes@.subrange(0, pos as int)
                =~= spec_encode_pk_header(key_types@, num_entries_u32)) by {
                assert(bytes@.subrange(0, 4) =~= seq![b'I', b'D', b'X', b'1']);
                assert(bytes@.subrange(4, 8) =~= spec_le_u32(num_keys_u32));
                assert(bytes@.subrange(8, 12) =~= spec_le_u32(num_entries_u32));
                assert(bytes@.subrange(12, pos as int) =~= spec_encode_key_types(key_types@));
            };
        }

        if num_keys == 0 && num_entries > 0 {
            return Err("non-empty primary.idx with 0 key columns".to_string());
        }
        proof {
            lemma_pk_rows_end_min_bytes(bytes@, pos as int, key_types@, num_entries as nat);
            assert(spec_decode_pk_rows_end(bytes@, pos as int, key_types@, num_entries as nat) matches Some(end) ==> (
                pos + (num_entries as int) * (num_keys as int) <= end <= bytes@.len()
                && (num_entries as int) * (num_keys as int) <= bytes@.len() - pos <= usize::MAX
            ));
        }
        let min_payload = match num_entries.checked_mul(num_keys) {
            Some(v) => v,
            None => return Err("primary.idx entry count overflow".to_string()),
        };
        if bytes.len() - pos < min_payload {
            return Err("truncated primary.idx entries".to_string());
        }

        let ghost pos0 = pos;
        let mut entries: Vec<Vec<KeyValueBits>> = Vec::with_capacity(num_entries);
        let mut ri: usize = 0;
        while ri < num_entries
            invariant
                0 <= ri <= num_entries,
                num_keys == key_types@.len(),
                num_keys as nat == spec_from_le_u32(bytes@.subrange(4, 8)) as nat,
                num_entries as nat == spec_from_le_u32(bytes@.subrange(8, 12)) as nat,
                pos0 == 12 + num_keys,
                pos0 <= pos <= bytes@.len(),
                entries@.len() == ri,
                !(num_keys == 0 && num_entries > 0),
                spec_decode_key_types(bytes@, 12, num_keys as nat) == Some(key_types@),
                forall|i: int| 0 <= i < ri ==> (#[trigger] entries@[i])@.len() == num_keys,
                forall|i: int, j: int|
                    0 <= i < ri && 0 <= j < num_keys ==> kv_bits_matches_type(entries@[i]@[j], key_types@[j]),
                bytes@.subrange(0, pos as int)
                    =~= spec_encode_pk_header(key_types@, num_entries_u32) + spec_encode_pk_rows(entries@),
                spec_decode_pk_rows_end(bytes@, pos0 as int, key_types@, num_entries as nat)
                    == spec_decode_pk_rows_end(bytes@, pos as int, key_types@, (num_entries - ri) as nat),
            decreases num_entries - ri,
        {
            let ghost row_start_pos = pos;
            let mut row: Vec<KeyValueBits> = Vec::with_capacity(num_keys);
            let mut ci: usize = 0;
            while ci < num_keys
                invariant
                    0 <= ri < num_entries,
                    0 <= ci <= num_keys,
                    num_keys == key_types@.len(),
                    num_keys as nat == spec_from_le_u32(bytes@.subrange(4, 8)) as nat,
                    num_entries as nat == spec_from_le_u32(bytes@.subrange(8, 12)) as nat,
                    pos0 == 12 + num_keys,
                    pos0 <= row_start_pos <= pos <= bytes@.len(),
                    row@.len() == ci,
                    spec_decode_key_types(bytes@, 12, num_keys as nat) == Some(key_types@),
                    forall|j: int| 0 <= j < ci ==> kv_bits_matches_type(row@[j], key_types@[j]),
                    bytes@.subrange(row_start_pos as int, pos as int) =~= spec_encode_pk_row(row@),
                    spec_decode_pk_row_end(bytes@, row_start_pos as int, key_types@, 0)
                        == spec_decode_pk_row_end(bytes@, pos as int, key_types@, ci as int),
                    spec_decode_pk_rows_end(bytes@, pos0 as int, key_types@, num_entries as nat)
                        == spec_decode_pk_rows_end(bytes@, row_start_pos as int, key_types@, (num_entries - ri) as nat),
                decreases num_keys - ci,
            {
                if pos >= bytes.len() {
                    proof {
                        lemma_pk_row_end_none_propagates(bytes@, row_start_pos as int, pos as int, key_types@, ci as int);
                        lemma_pk_rows_end_none_propagates(bytes@, pos0 as int, row_start_pos as int, key_types@, num_entries as nat, (num_entries - ri) as nat);
                                        lemma_pk_decodable_rows_none(bytes@, num_keys as nat, num_entries as nat, key_types@);
                    }
                    return Err("truncated primary.idx entry".to_string());
                }
                let present = bytes[pos];
                let val_pos = pos + 1;
                let kt = key_types[ci];
                let ghost prev_row = row@;
                let ghost prev_pos = pos;
                let val: KeyValueBits;
                if present == 0 {
                    pos = val_pos;
                    val = KeyValueBits::Null;
                } else if present != 1 {
                    proof {
                        assert(spec_decode_kv_end(bytes@, prev_pos as int, kt) is None);
                        lemma_pk_row_end_none_propagates(bytes@, row_start_pos as int, prev_pos as int, key_types@, ci as int);
                        lemma_pk_rows_end_none_propagates(bytes@, pos0 as int, row_start_pos as int, key_types@, num_entries as nat, (num_entries - ri) as nat);
                                        lemma_pk_decodable_rows_none(bytes@, num_keys as nat, num_entries as nat, key_types@);
                    }
                    return Err("invalid primary.idx present flag".to_string());
                } else {
                    match kt {
                        ColType::Bool => {
                            if val_pos >= bytes.len() {
                                proof {
                                    lemma_pk_row_end_none_propagates(bytes@, row_start_pos as int, prev_pos as int, key_types@, ci as int);
                                    lemma_pk_rows_end_none_propagates(bytes@, pos0 as int, row_start_pos as int, key_types@, num_entries as nat, (num_entries - ri) as nat);
                                        lemma_pk_decodable_rows_none(bytes@, num_keys as nat, num_entries as nat, key_types@);
                                }
                                return Err("truncated primary.idx bool".to_string());
                            }
                            let bv = bytes[val_pos];
                            if bv > 1 {
                                proof {
                                    lemma_pk_row_end_none_propagates(bytes@, row_start_pos as int, prev_pos as int, key_types@, ci as int);
                                    lemma_pk_rows_end_none_propagates(bytes@, pos0 as int, row_start_pos as int, key_types@, num_entries as nat, (num_entries - ri) as nat);
                                        lemma_pk_decodable_rows_none(bytes@, num_keys as nat, num_entries as nat, key_types@);
                                }
                                return Err("invalid primary.idx bool byte".to_string());
                            }
                            pos = val_pos + 1;
                            val = KeyValueBits::Bool(bv != 0);
                        }
                        ColType::I16 => {
                            if bytes.len() - val_pos < 2 {
                                proof {
                                    lemma_pk_row_end_none_propagates(bytes@, row_start_pos as int, prev_pos as int, key_types@, ci as int);
                                    lemma_pk_rows_end_none_propagates(bytes@, pos0 as int, row_start_pos as int, key_types@, num_entries as nat, (num_entries - ri) as nat);
                                        lemma_pk_decodable_rows_none(bytes@, num_keys as nat, num_entries as nat, key_types@);
                                }
                                return Err("truncated primary.idx i16".to_string());
                            }
                            let raw = read_u16_le(bytes, val_pos);
                            pos = val_pos + 2;
                            let v_i16 = raw as i16;
                            val = KeyValueBits::I16(v_i16);
                            proof {
                                lemma_from_le_u16_roundtrip(bytes@.subrange(val_pos as int, (val_pos + 2) as int));
                                assert((v_i16 as u16) == raw) by (bit_vector) requires v_i16 == raw as i16;
                            }
                        }
                        ColType::I32 => {
                            if bytes.len() - val_pos < 4 {
                                proof {
                                    lemma_pk_row_end_none_propagates(bytes@, row_start_pos as int, prev_pos as int, key_types@, ci as int);
                                    lemma_pk_rows_end_none_propagates(bytes@, pos0 as int, row_start_pos as int, key_types@, num_entries as nat, (num_entries - ri) as nat);
                                        lemma_pk_decodable_rows_none(bytes@, num_keys as nat, num_entries as nat, key_types@);
                                }
                                return Err("truncated primary.idx i32".to_string());
                            }
                            let raw = read_u32_le(bytes, val_pos);
                            pos = val_pos + 4;
                            let v_i32 = raw as i32;
                            val = KeyValueBits::I32(v_i32);
                            proof {
                                lemma_from_le_u32_roundtrip(bytes@.subrange(val_pos as int, (val_pos + 4) as int));
                                assert((v_i32 as u32) == raw) by (bit_vector) requires v_i32 == raw as i32;
                            }
                        }
                        ColType::Date32 => {
                            if bytes.len() - val_pos < 4 {
                                proof {
                                    lemma_pk_row_end_none_propagates(bytes@, row_start_pos as int, prev_pos as int, key_types@, ci as int);
                                    lemma_pk_rows_end_none_propagates(bytes@, pos0 as int, row_start_pos as int, key_types@, num_entries as nat, (num_entries - ri) as nat);
                                        lemma_pk_decodable_rows_none(bytes@, num_keys as nat, num_entries as nat, key_types@);
                                }
                                return Err("truncated primary.idx date32".to_string());
                            }
                            let raw = read_u32_le(bytes, val_pos);
                            pos = val_pos + 4;
                            let v_i32 = raw as i32;
                            val = KeyValueBits::Date32(v_i32);
                            proof {
                                lemma_from_le_u32_roundtrip(bytes@.subrange(val_pos as int, (val_pos + 4) as int));
                                assert((v_i32 as u32) == raw) by (bit_vector) requires v_i32 == raw as i32;
                            }
                        }
                        ColType::I64 => {
                            if bytes.len() - val_pos < 8 {
                                proof {
                                    lemma_pk_row_end_none_propagates(bytes@, row_start_pos as int, prev_pos as int, key_types@, ci as int);
                                    lemma_pk_rows_end_none_propagates(bytes@, pos0 as int, row_start_pos as int, key_types@, num_entries as nat, (num_entries - ri) as nat);
                                        lemma_pk_decodable_rows_none(bytes@, num_keys as nat, num_entries as nat, key_types@);
                                }
                                return Err("truncated primary.idx i64".to_string());
                            }
                            let raw = read_u64_le(bytes, val_pos);
                            pos = val_pos + 8;
                            let v_i64 = raw as i64;
                            val = KeyValueBits::I64(v_i64);
                            proof {
                                lemma_from_le_u64_roundtrip(bytes@.subrange(val_pos as int, (val_pos + 8) as int));
                                assert((v_i64 as u64) == raw) by (bit_vector) requires v_i64 == raw as i64;
                            }
                        }
                        ColType::TsMicro => {
                            if bytes.len() - val_pos < 8 {
                                proof {
                                    lemma_pk_row_end_none_propagates(bytes@, row_start_pos as int, prev_pos as int, key_types@, ci as int);
                                    lemma_pk_rows_end_none_propagates(bytes@, pos0 as int, row_start_pos as int, key_types@, num_entries as nat, (num_entries - ri) as nat);
                                        lemma_pk_decodable_rows_none(bytes@, num_keys as nat, num_entries as nat, key_types@);
                                }
                                return Err("truncated primary.idx ts_micro".to_string());
                            }
                            let raw = read_u64_le(bytes, val_pos);
                            pos = val_pos + 8;
                            let v_i64 = raw as i64;
                            val = KeyValueBits::TsMicro(v_i64);
                            proof {
                                lemma_from_le_u64_roundtrip(bytes@.subrange(val_pos as int, (val_pos + 8) as int));
                                assert((v_i64 as u64) == raw) by (bit_vector) requires v_i64 == raw as i64;
                            }
                        }
                        ColType::F64 => {
                            if bytes.len() - val_pos < 8 {
                                proof {
                                    lemma_pk_row_end_none_propagates(bytes@, row_start_pos as int, prev_pos as int, key_types@, ci as int);
                                    lemma_pk_rows_end_none_propagates(bytes@, pos0 as int, row_start_pos as int, key_types@, num_entries as nat, (num_entries - ri) as nat);
                                        lemma_pk_decodable_rows_none(bytes@, num_keys as nat, num_entries as nat, key_types@);
                                }
                                return Err("truncated primary.idx f64".to_string());
                            }
                            let raw = read_u64_le(bytes, val_pos);
                            pos = val_pos + 8;
                            val = KeyValueBits::F64Bits(raw);
                            proof {
                                lemma_from_le_u64_roundtrip(bytes@.subrange(val_pos as int, (val_pos + 8) as int));
                            }
                        }
                        ColType::Utf8 => {
                            if bytes.len() - val_pos < 4 {
                                proof {
                                    lemma_pk_row_end_none_propagates(bytes@, row_start_pos as int, prev_pos as int, key_types@, ci as int);
                                    lemma_pk_rows_end_none_propagates(bytes@, pos0 as int, row_start_pos as int, key_types@, num_entries as nat, (num_entries - ri) as nat);
                                        lemma_pk_decodable_rows_none(bytes@, num_keys as nat, num_entries as nat, key_types@);
                                }
                                return Err("truncated primary.idx utf8 len".to_string());
                            }
                            let slen_u32 = read_u32_le(bytes, val_pos);
                            let slen = slen_u32 as usize;
                            let dp = val_pos + 4;
                            if bytes.len() - dp < slen {
                                proof {
                                    lemma_pk_row_end_none_propagates(bytes@, row_start_pos as int, prev_pos as int, key_types@, ci as int);
                                    lemma_pk_rows_end_none_propagates(bytes@, pos0 as int, row_start_pos as int, key_types@, num_entries as nat, (num_entries - ri) as nat);
                                        lemma_pk_decodable_rows_none(bytes@, num_keys as nat, num_entries as nat, key_types@);
                                }
                                return Err("truncated primary.idx utf8 bytes".to_string());
                            }
                            let s = match validate_utf8_to_string(slice_subrange(bytes, dp, dp + slen)) {
                                Ok(v) => v,
                                Err(e) => {
                                    proof {
                                        lemma_pk_row_end_none_propagates(bytes@, row_start_pos as int, prev_pos as int, key_types@, ci as int);
                                        lemma_pk_rows_end_none_propagates(bytes@, pos0 as int, row_start_pos as int, key_types@, num_entries as nat, (num_entries - ri) as nat);
                                        lemma_pk_decodable_rows_none(bytes@, num_keys as nat, num_entries as nat, key_types@);
                                    }
                                    return Err(e);
                                }
                            };
                            pos = dp + slen;
                            val = KeyValueBits::Utf8(s);
                            proof {
                                lemma_from_le_u32_roundtrip(bytes@.subrange(val_pos as int, (val_pos + 4) as int));
                            }
                        }
                    }
                }
                row.push(val);
                proof {
                    assert(row@.drop_last() =~= prev_row);
                    assert(row@.last() == val);
                    assert(bytes@.subrange(prev_pos as int, pos as int) =~= spec_encode_kv_bits(val));
                    assert(bytes@.subrange(row_start_pos as int, pos as int)
                        =~= bytes@.subrange(row_start_pos as int, prev_pos as int)
                        + bytes@.subrange(prev_pos as int, pos as int));
                    assert(spec_decode_kv_end(bytes@, prev_pos as int, kt) == Some(pos as int));
                    lemma_pk_row_end_step(bytes@, row_start_pos as int, prev_pos as int, pos as int, key_types@, ci as int);
                }
                ci += 1;
            }
            let ghost prev_entries = entries@;
            entries.push(row);
            proof {
                assert(entries@.drop_last() =~= prev_entries);
                assert(entries@.last() == row);
                assert(bytes@.subrange(0, pos as int)
                    =~= bytes@.subrange(0, row_start_pos as int)
                    + bytes@.subrange(row_start_pos as int, pos as int));
                assert(spec_decode_pk_row_end(bytes@, row_start_pos as int, key_types@, 0) == Some(pos as int));
                lemma_pk_rows_end_step(bytes@, pos0 as int, row_start_pos as int, pos as int, key_types@, num_entries as nat, (num_entries - ri) as nat);
            }
            ri += 1;
        }
        if pos != bytes.len() {
            return Err("trailing bytes in primary.idx".to_string());
        }
        proof {
            assert(bytes@.subrange(0, bytes@.len() as int) =~= bytes@);
        }
        Ok(Self { key_types, entries })
    }
}

proof fn lemma_decode_key_types_step_assoc(
    s: Seq<u8>,
    start: int,
    pos: int,
    rem: nat,
    acc: Seq<ColType>,
    kt: ColType,
)
    requires
        0 <= start <= pos < s.len(),
        rem >= 1,
        spec_tag_to_col_type(s[pos]) == Some(kt),
        spec_decode_key_types(s, start, (acc.len() + rem) as nat) == match spec_decode_key_types(s, pos, rem) {
            None => None,
            Some(rest) => Some(acc + rest),
        },
    ensures
        spec_decode_key_types(s, start, (acc.len() + rem) as nat) == match spec_decode_key_types(s, pos + 1, (rem - 1) as nat) {
            None => None,
            Some(rest) => Some((acc + seq![kt]) + rest),
        },
{
    match spec_decode_key_types(s, pos + 1, (rem - 1) as nat) {
        None => {}
        Some(rest) => {
            assert(acc + (seq![kt] + rest) =~= (acc + seq![kt]) + rest);
        }
    }
}

proof fn lemma_pk_row_end_step(
    s: Seq<u8>,
    row_start: int,
    pos: int,
    next_pos: int,
    kts: Seq<ColType>,
    ci: int,
)
    requires
        0 <= ci < kts.len(),
        spec_decode_kv_end(s, pos, kts[ci]) == Some(next_pos),
        spec_decode_pk_row_end(s, row_start, kts, 0) == spec_decode_pk_row_end(s, pos, kts, ci),
    ensures
        spec_decode_pk_row_end(s, row_start, kts, 0)
            == spec_decode_pk_row_end(s, next_pos, kts, ci + 1),
{
}

proof fn lemma_pk_row_end_none_propagates(
    s: Seq<u8>,
    row_start: int,
    pos: int,
    kts: Seq<ColType>,
    ci: int,
)
    requires
        0 <= ci < kts.len(),
        spec_decode_kv_end(s, pos, kts[ci]) is None,
        spec_decode_pk_row_end(s, row_start, kts, 0) == spec_decode_pk_row_end(s, pos, kts, ci),
    ensures
        spec_decode_pk_row_end(s, row_start, kts, 0) is None,
{
}

proof fn lemma_pk_rows_end_step(
    s: Seq<u8>,
    pos0: int,
    row_start: int,
    next_pos: int,
    kts: Seq<ColType>,
    total_rem: nat,
    cur_rem: nat,
)
    requires
        cur_rem >= 1,
        spec_decode_pk_row_end(s, row_start, kts, 0) == Some(next_pos),
        spec_decode_pk_rows_end(s, pos0, kts, total_rem)
            == spec_decode_pk_rows_end(s, row_start, kts, cur_rem),
    ensures
        spec_decode_pk_rows_end(s, pos0, kts, total_rem)
            == spec_decode_pk_rows_end(s, next_pos, kts, (cur_rem - 1) as nat),
{
}

proof fn lemma_pk_row_end_min_bytes(s: Seq<u8>, pos: int, kts: Seq<ColType>, j: int)
    requires
        0 <= pos <= s.len(),
        0 <= j <= kts.len(),
    ensures
        spec_decode_pk_row_end(s, pos, kts, j) matches Some(end) ==> (
            pos + (kts.len() - j) <= end <= s.len()
        ),
    decreases kts.len() - j,
{
    if j < kts.len() {
        match spec_decode_kv_end(s, pos, kts[j]) {
            None => {}
            Some(next_pos) => {
                assert(pos + 1 <= next_pos <= s.len());
                lemma_pk_row_end_min_bytes(s, next_pos, kts, j + 1);
            }
        }
    }
}

proof fn lemma_pk_rows_end_min_bytes(s: Seq<u8>, pos: int, kts: Seq<ColType>, rem: nat)
    requires
        0 <= pos <= s.len(),
    ensures
        spec_decode_pk_rows_end(s, pos, kts, rem) matches Some(end) ==> (
            pos + (rem as int) * (kts.len() as int) <= end <= s.len()
        ),
    decreases rem,
{
    if rem > 0 {
        match spec_decode_pk_row_end(s, pos, kts, 0) {
            None => {}
            Some(next_pos) => {
                lemma_pk_row_end_min_bytes(s, pos, kts, 0);
                lemma_pk_rows_end_min_bytes(s, next_pos, kts, (rem - 1) as nat);
                assert(pos + (rem as int) * (kts.len() as int)
                    == pos + (kts.len() as int) + ((rem - 1) as int) * (kts.len() as int))
                    by (nonlinear_arith);
            }
        }
    }
}

proof fn lemma_pk_rows_end_none_propagates(
    s: Seq<u8>,
    pos0: int,
    row_start: int,
    kts: Seq<ColType>,
    total_rem: nat,
    cur_rem: nat,
)
    requires
        cur_rem >= 1,
        spec_decode_pk_row_end(s, row_start, kts, 0) is None,
        spec_decode_pk_rows_end(s, pos0, kts, total_rem)
            == spec_decode_pk_rows_end(s, row_start, kts, cur_rem),
    ensures
        spec_decode_pk_rows_end(s, pos0, kts, total_rem) is None,
{
}

// =========================================================================
// Zone-map KeyValueBits pruning wrappers (R2.1 / F7)
// =========================================================================

pub open spec fn spec_kv_bits_to_raw_i64(v: KeyValueBits) -> Option<i64> {
    match v {
        KeyValueBits::Bool(b) => Some(if b { 1i64 } else { 0i64 }),
        KeyValueBits::I16(x) => Some(x as i64),
        KeyValueBits::I32(x) => Some(x as i64),
        KeyValueBits::I64(x) => Some(x),
        KeyValueBits::Date32(x) => Some(x as i64),
        KeyValueBits::TsMicro(x) => Some(x),
        _ => None,
    }
}

#[inline]
pub fn kv_bits_to_raw_i64(v: &KeyValueBits) -> (res: Option<i64>)
    ensures
        res == spec_kv_bits_to_raw_i64(*v),
{
    match v {
        KeyValueBits::Bool(b) => Some(if *b { 1i64 } else { 0i64 }),
        KeyValueBits::I16(x) => Some(*x as i64),
        KeyValueBits::I32(x) => Some(*x as i64),
        KeyValueBits::I64(x) => Some(*x),
        KeyValueBits::Date32(x) => Some(*x as i64),
        KeyValueBits::TsMicro(x) => Some(*x),
        _ => None,
    }
}

impl ColumnZoneMaps {
    pub fn may_match_eq_bits(
        &self,
        col_type: ColType,
        g: usize,
        val: &KeyValueBits,
        granule_rows: usize,
    ) -> (res: bool)
        ensures
            match self {
                ColumnZoneMaps::Fixed(v) => g >= v@.len() ==> res,
                ColumnZoneMaps::Utf8(v) => g >= v@.len() ==> res,
            },
            match (self, col_type, *val) {
                (ColumnZoneMaps::Fixed(_), ColType::F64, KeyValueBits::F64Bits(xb)) => (
                    forall|rows: Seq<Option<u64>>, i: int|
                        g < self->Fixed_0@.len()
                            && rows.len() == granule_rows
                            && spec_fixed_zm_covers_f64(self->Fixed_0@[g as int], rows)
                            && 0 <= i < rows.len()
                            && (#[trigger] rows[i]) is Some
                            && (rows[i]->0 == xb || spec_f64_pg_eq_bits(rows[i]->0, xb))
                            ==> res
                ),
                (ColumnZoneMaps::Fixed(_), _, _) => match spec_kv_bits_to_raw_i64(*val) {
                    Some(xi) => (
                        forall|rows: Seq<Option<i64>>, i: int|
                            g < self->Fixed_0@.len()
                                && rows.len() == granule_rows
                                && spec_fixed_zm_covers_i64(self->Fixed_0@[g as int], rows)
                                && 0 <= i < rows.len()
                                && (#[trigger] rows[i]) == Some(xi)
                                ==> res
                    ),
                    None => true,
                },
                (ColumnZoneMaps::Utf8(_), _, KeyValueBits::Utf8(s)) => (
                    forall|rows: Seq<Option<Seq<u8>>>, i: int|
                        g < self->Utf8_0@.len()
                            && rows.len() == granule_rows
                            && spec_string_zm_covers(self->Utf8_0@[g as int], rows)
                            && 0 <= i < rows.len()
                            && (#[trigger] rows[i]) == Some(encode_utf8(s@))
                            ==> res
                ),
                _ => true,
            },
    {
        match (self, val) {
            (Self::Fixed(v), _) => {
                if matches!(col_type, ColType::F64) {
                    let KeyValueBits::F64Bits(x) = val else { return true; };
                    fixed_zm_may_match_eq_f64_bits(v.as_slice(), g, *x, granule_rows)
                } else if let Some(x) = kv_bits_to_raw_i64(val) {
                    fixed_zm_may_match_eq_i64(v.as_slice(), g, x, granule_rows)
                } else {
                    true
                }
            }
            (Self::Utf8(v), KeyValueBits::Utf8(s)) => {
                string_zm_may_match_eq_bytes(v.as_slice(), g, s.as_str().as_bytes(), granule_rows)
            }
            _ => true,
        }
    }

    pub fn may_match_range_bits(
        &self,
        col_type: ColType,
        g: usize,
        lo: Option<(&KeyValueBits, bool)>,
        hi: Option<(&KeyValueBits, bool)>,
        granule_rows: usize,
    ) -> (res: bool)
        ensures
            match self {
                ColumnZoneMaps::Fixed(v) => g >= v@.len() ==> res,
                ColumnZoneMaps::Utf8(v) => g >= v@.len() ==> res,
            },
            (self is Fixed && col_type is F64) ==> (
                forall|rows: Seq<Option<u64>>, i: int|
                    g < self->Fixed_0@.len()
                        && rows.len() == granule_rows
                        && spec_fixed_zm_covers_f64(self->Fixed_0@[g as int], rows)
                        && 0 <= i < rows.len()
                        && (#[trigger] rows[i]) is Some
                        && match lo {
                            Some((kv_l, l_inc)) => match *kv_l {
                                KeyValueBits::F64Bits(lb) => (
                                    (if l_inc {
                                        spec_f64_pg_cmp_bits(rows[i]->0, lb) != Ordering::Less
                                    } else {
                                        spec_f64_pg_cmp_bits(rows[i]->0, lb) == Ordering::Greater
                                    })
                                    || (if l_inc {
                                        spec_f64_total_cmp_bits(rows[i]->0, lb) != Ordering::Less
                                    } else {
                                        spec_f64_total_cmp_bits(rows[i]->0, lb) == Ordering::Greater
                                    })
                                ),
                                _ => true,
                            },
                            None => true,
                        }
                        && match hi {
                            Some((kv_h, h_inc)) => match *kv_h {
                                KeyValueBits::F64Bits(hb) => (
                                    (if h_inc {
                                        spec_f64_pg_cmp_bits(rows[i]->0, hb) != Ordering::Greater
                                    } else {
                                        spec_f64_pg_cmp_bits(rows[i]->0, hb) == Ordering::Less
                                    })
                                    || (if h_inc {
                                        spec_f64_total_cmp_bits(rows[i]->0, hb) != Ordering::Greater
                                    } else {
                                        spec_f64_total_cmp_bits(rows[i]->0, hb) == Ordering::Less
                                    })
                                ),
                                _ => true,
                            },
                            None => true,
                        }
                        ==> res
            ),
            (self is Fixed && !(col_type is F64)) ==> (
                forall|rows: Seq<Option<i64>>, i: int|
                    g < self->Fixed_0@.len()
                        && rows.len() == granule_rows
                        && spec_fixed_zm_covers_i64(self->Fixed_0@[g as int], rows)
                        && 0 <= i < rows.len()
                        && (#[trigger] rows[i]) is Some
                        && match lo {
                            Some((kv_l, l_inc)) => match spec_kv_bits_to_raw_i64(*kv_l) {
                                Some(lv) => if l_inc { rows[i]->0 >= lv } else { rows[i]->0 > lv },
                                None => true,
                            },
                            None => true,
                        }
                        && match hi {
                            Some((kv_h, h_inc)) => match spec_kv_bits_to_raw_i64(*kv_h) {
                                Some(hv) => if h_inc { rows[i]->0 <= hv } else { rows[i]->0 < hv },
                                None => true,
                            },
                            None => true,
                        }
                        ==> res
            ),
            (self is Utf8) ==> (
                forall|rows: Seq<Option<Seq<u8>>>, i: int|
                    g < self->Utf8_0@.len()
                        && rows.len() == granule_rows
                        && spec_string_zm_covers(self->Utf8_0@[g as int], rows)
                        && 0 <= i < rows.len()
                        && (#[trigger] rows[i]) is Some
                        && match lo {
                            Some((kv_l, l_inc)) => match kv_l {
                                KeyValueBits::Utf8(sl) => if l_inc {
                                    spec_bytes_cmp(rows[i]->0, encode_utf8(sl@)) != Ordering::Less
                                } else {
                                    spec_bytes_cmp(rows[i]->0, encode_utf8(sl@)) == Ordering::Greater
                                },
                                _ => true,
                            },
                            None => true,
                        }
                        && match hi {
                            Some((kv_h, h_inc)) => match kv_h {
                                KeyValueBits::Utf8(sh) => if h_inc {
                                    spec_bytes_cmp(rows[i]->0, encode_utf8(sh@)) != Ordering::Greater
                                } else {
                                    spec_bytes_cmp(rows[i]->0, encode_utf8(sh@)) == Ordering::Less
                                },
                                _ => true,
                            },
                            None => true,
                        }
                        ==> res
            ),
    {
        match self {
            Self::Fixed(v) => {
                if matches!(col_type, ColType::F64) {
                    let lo_b = match lo {
                        Some((KeyValueBits::F64Bits(x), inc)) => Some((*x, inc)),
                        _ => None,
                    };
                    let hi_b = match hi {
                        Some((KeyValueBits::F64Bits(x), inc)) => Some((*x, inc)),
                        _ => None,
                    };
                    fixed_zm_may_match_range_f64_bits(v.as_slice(), g, lo_b, hi_b, granule_rows)
                } else {
                    let lo_i = match lo {
                        Some((kv, inc)) => match kv_bits_to_raw_i64(kv) {
                            Some(x) => Some((x, inc)),
                            None => None,
                        },
                        None => None,
                    };
                    let hi_i = match hi {
                        Some((kv, inc)) => match kv_bits_to_raw_i64(kv) {
                            Some(x) => Some((x, inc)),
                            None => None,
                        },
                        None => None,
                    };
                    fixed_zm_may_match_range_i64(v.as_slice(), g, lo_i, hi_i, granule_rows)
                }
            }
            Self::Utf8(v) => {
                let lo_b = match lo {
                    Some((KeyValueBits::Utf8(s), inc)) => Some((s.as_str().as_bytes(), inc)),
                    _ => None,
                };
                let hi_b = match hi {
                    Some((KeyValueBits::Utf8(s), inc)) => Some((s.as_str().as_bytes(), inc)),
                    _ => None,
                };
                string_zm_may_match_range_bytes(v.as_slice(), g, lo_b, hi_b, granule_rows)
            }
        }
    }
}

// =========================================================================
// Sparse PrimaryKeyIndex total order & range_for_prefix soundness (R2.2 / F8)
// =========================================================================

pub open spec fn spec_ord_i64(a: i64, b: i64) -> Ordering {
    if a < b {
        Ordering::Less
    } else if a > b {
        Ordering::Greater
    } else {
        Ordering::Equal
    }
}

pub open spec fn spec_ord_bool(a: bool, b: bool) -> Ordering {
    if !a && b {
        Ordering::Less
    } else if a && !b {
        Ordering::Greater
    } else {
        Ordering::Equal
    }
}

pub open spec fn spec_kv_bits_cmp_asc_nulls_last(a: KeyValueBits, b: KeyValueBits) -> Ordering {
    match (a, b) {
        (KeyValueBits::Null, KeyValueBits::Null) => Ordering::Equal,
        (KeyValueBits::Null, _) => Ordering::Greater,
        (_, KeyValueBits::Null) => Ordering::Less,
        (KeyValueBits::Bool(x), KeyValueBits::Bool(y)) => spec_ord_bool(x, y),
        (KeyValueBits::I16(x), KeyValueBits::I16(y)) => spec_ord_i64(x as i64, y as i64),
        (KeyValueBits::I32(x), KeyValueBits::I32(y)) => spec_ord_i64(x as i64, y as i64),
        (KeyValueBits::I64(x), KeyValueBits::I64(y)) => spec_ord_i64(x, y),
        (KeyValueBits::F64Bits(x), KeyValueBits::F64Bits(y)) => spec_f64_total_cmp_bits(x, y),
        (KeyValueBits::Date32(x), KeyValueBits::Date32(y)) => spec_ord_i64(x as i64, y as i64),
        (KeyValueBits::TsMicro(x), KeyValueBits::TsMicro(y)) => spec_ord_i64(x, y),
        (KeyValueBits::Utf8(x), KeyValueBits::Utf8(y)) => {
            spec_bytes_cmp(encode_utf8(x@), encode_utf8(y@))
        }
        _ => Ordering::Equal,
    }
}

#[inline]
pub fn kv_bits_cmp_asc_nulls_last(a: &KeyValueBits, b: &KeyValueBits) -> (ord: Ordering)
    ensures
        ord == spec_kv_bits_cmp_asc_nulls_last(*a, *b),
{
    match (a, b) {
        (KeyValueBits::Null, KeyValueBits::Null) => Ordering::Equal,
        (KeyValueBits::Null, _) => Ordering::Greater,
        (_, KeyValueBits::Null) => Ordering::Less,
        (KeyValueBits::Bool(x), KeyValueBits::Bool(y)) => {
            if !*x && *y {
                Ordering::Less
            } else if *x && !*y {
                Ordering::Greater
            } else {
                Ordering::Equal
            }
        }
        (KeyValueBits::I16(x), KeyValueBits::I16(y)) => {
            if *x < *y { Ordering::Less } else if *x > *y { Ordering::Greater } else { Ordering::Equal }
        }
        (KeyValueBits::I32(x), KeyValueBits::I32(y)) => {
            if *x < *y { Ordering::Less } else if *x > *y { Ordering::Greater } else { Ordering::Equal }
        }
        (KeyValueBits::I64(x), KeyValueBits::I64(y)) => {
            if *x < *y { Ordering::Less } else if *x > *y { Ordering::Greater } else { Ordering::Equal }
        }
        (KeyValueBits::F64Bits(x), KeyValueBits::F64Bits(y)) => cmp_f64_total_bits(*x, *y),
        (KeyValueBits::Date32(x), KeyValueBits::Date32(y)) => {
            if *x < *y { Ordering::Less } else if *x > *y { Ordering::Greater } else { Ordering::Equal }
        }
        (KeyValueBits::TsMicro(x), KeyValueBits::TsMicro(y)) => {
            if *x < *y { Ordering::Less } else if *x > *y { Ordering::Greater } else { Ordering::Equal }
        }
        (KeyValueBits::Utf8(x), KeyValueBits::Utf8(y)) => {
            bytes_cmp(x.as_str().as_bytes(), y.as_str().as_bytes())
        }
        _ => Ordering::Equal,
    }
}

pub proof fn lemma_kv_cmp_total_order(
    a: KeyValueBits,
    b: KeyValueBits,
    c: KeyValueBits,
    kt: ColType,
)
    requires
        kv_bits_matches_type(a, kt),
        kv_bits_matches_type(b, kt),
        kv_bits_matches_type(c, kt),
    ensures
        spec_kv_bits_cmp_asc_nulls_last(a, a) == Ordering::Equal,
        spec_kv_bits_cmp_asc_nulls_last(a, b) == Ordering::Equal <==> kv_bits_eq(a, b),
        spec_kv_bits_cmp_asc_nulls_last(a, b) == spec_ord_rev(spec_kv_bits_cmp_asc_nulls_last(b, a)),
        (spec_kv_bits_cmp_asc_nulls_last(a, b) == Ordering::Less
            && spec_kv_bits_cmp_asc_nulls_last(b, c) != Ordering::Greater)
            ==> spec_kv_bits_cmp_asc_nulls_last(a, c) == Ordering::Less,
        (spec_kv_bits_cmp_asc_nulls_last(a, b) != Ordering::Greater
            && spec_kv_bits_cmp_asc_nulls_last(b, c) == Ordering::Less)
            ==> spec_kv_bits_cmp_asc_nulls_last(a, c) == Ordering::Less,
        (spec_kv_bits_cmp_asc_nulls_last(a, b) != Ordering::Greater
            && spec_kv_bits_cmp_asc_nulls_last(b, c) != Ordering::Greater)
            ==> spec_kv_bits_cmp_asc_nulls_last(a, c) != Ordering::Greater,
{
    if let KeyValueBits::F64Bits(x) = a {
        lemma_f64_total_cmp_laws(x, x, x);
    }
    if let KeyValueBits::Utf8(x) = a {
        lemma_bytes_cmp_total_order(encode_utf8(x@), encode_utf8(x@), encode_utf8(x@));
        vstd::utf8::encode_utf8_decode_utf8(x@);
    }
    match (a, b, c) {
        (KeyValueBits::F64Bits(x), KeyValueBits::F64Bits(y), KeyValueBits::F64Bits(z)) => {
            lemma_f64_total_cmp_laws(x, y, z);
        }
        (KeyValueBits::Utf8(x), KeyValueBits::Utf8(y), KeyValueBits::Utf8(z)) => {
            let ex = encode_utf8(x@);
            let ey = encode_utf8(y@);
            let ez = encode_utf8(z@);
            lemma_bytes_cmp_total_order(ex, ey, ez);
            vstd::utf8::encode_utf8_decode_utf8(x@);
            vstd::utf8::encode_utf8_decode_utf8(y@);
        }
        _ => {
            if let (KeyValueBits::F64Bits(x), KeyValueBits::F64Bits(y)) = (a, b) {
                lemma_f64_total_cmp_laws(x, y, x);
            }
            if let (KeyValueBits::F64Bits(y), KeyValueBits::F64Bits(z)) = (b, c) {
                lemma_f64_total_cmp_laws(y, z, y);
            }
            if let (KeyValueBits::F64Bits(x), KeyValueBits::F64Bits(z)) = (a, c) {
                lemma_f64_total_cmp_laws(x, z, x);
            }
            if let (KeyValueBits::Utf8(x), KeyValueBits::Utf8(y)) = (a, b) {
                lemma_bytes_cmp_total_order(encode_utf8(x@), encode_utf8(y@), encode_utf8(x@));
                vstd::utf8::encode_utf8_decode_utf8(x@);
                vstd::utf8::encode_utf8_decode_utf8(y@);
            }
            if let (KeyValueBits::Utf8(y), KeyValueBits::Utf8(z)) = (b, c) {
                lemma_bytes_cmp_total_order(encode_utf8(y@), encode_utf8(z@), encode_utf8(y@));
                vstd::utf8::encode_utf8_decode_utf8(y@);
                vstd::utf8::encode_utf8_decode_utf8(z@);
            }
            if let (KeyValueBits::Utf8(x), KeyValueBits::Utf8(z)) = (a, c) {
                lemma_bytes_cmp_total_order(encode_utf8(x@), encode_utf8(z@), encode_utf8(x@));
                vstd::utf8::encode_utf8_decode_utf8(x@);
                vstd::utf8::encode_utf8_decode_utf8(z@);
            }
        }
    }
}

pub open spec fn spec_pk_row_cmp_from(
    r1: Seq<KeyValueBits>,
    r2: Seq<KeyValueBits>,
    idx: int,
    limit: int,
) -> Ordering
    decreases if limit <= idx { 0int } else { limit - idx },
{
    if idx < 0 || idx >= limit || idx >= r1.len() || idx >= r2.len() {
        Ordering::Equal
    } else {
        let ord = spec_kv_bits_cmp_asc_nulls_last(r1[idx], r2[idx]);
        if ord != Ordering::Equal {
            ord
        } else {
            spec_pk_row_cmp_from(r1, r2, idx + 1, limit)
        }
    }
}

pub open spec fn spec_pk_row_cmp(r1: Seq<KeyValueBits>, r2: Seq<KeyValueBits>) -> Ordering {
    let lim = if r1.len() < r2.len() { r1.len() as int } else { r2.len() as int };
    spec_pk_row_cmp_from(r1, r2, 0, lim)
}

pub open spec fn spec_pk_prefix_cmp(row: Seq<KeyValueBits>, prefix: Seq<KeyValueBits>) -> Ordering {
    let lim = if row.len() < prefix.len() { row.len() as int } else { prefix.len() as int };
    spec_pk_row_cmp_from(row, prefix, 0, lim)
}

pub open spec fn spec_pk_row_typed(row: Seq<KeyValueBits>, kts: Seq<ColType>) -> bool {
    row.len() == kts.len()
        && forall|j: int| 0 <= j < kts.len() ==> kv_bits_matches_type(row[j], kts[j])
}

pub open spec fn spec_pk_prefix_typed(prefix: Seq<KeyValueBits>, kts: Seq<ColType>) -> bool {
    1 <= prefix.len() <= kts.len()
        && forall|j: int| 0 <= j < prefix.len() ==> kv_bits_matches_type(prefix[j], kts[j])
}

proof fn lemma_pk_row_cmp_from_laws(
    r1: Seq<KeyValueBits>,
    r2: Seq<KeyValueBits>,
    r3: Seq<KeyValueBits>,
    kts: Seq<ColType>,
    idx: int,
    lim: int,
)
    requires
        0 <= idx <= lim <= kts.len(),
        r1.len() >= lim && r2.len() >= lim && r3.len() >= lim,
        forall|j: int| idx <= j < lim ==> (
            kv_bits_matches_type(r1[j], kts[j])
                && kv_bits_matches_type(r2[j], kts[j])
                && kv_bits_matches_type(r3[j], kts[j])
        ),
    ensures
        spec_pk_row_cmp_from(r1, r1, idx, lim) == Ordering::Equal,
        spec_pk_row_cmp_from(r1, r2, idx, lim)
            == spec_ord_rev(spec_pk_row_cmp_from(r2, r1, idx, lim)),
        (spec_pk_row_cmp_from(r1, r2, idx, lim) == Ordering::Less
            && spec_pk_row_cmp_from(r2, r3, idx, lim) != Ordering::Greater)
            ==> spec_pk_row_cmp_from(r1, r3, idx, lim) == Ordering::Less,
        (spec_pk_row_cmp_from(r1, r2, idx, lim) != Ordering::Greater
            && spec_pk_row_cmp_from(r2, r3, idx, lim) == Ordering::Less)
            ==> spec_pk_row_cmp_from(r1, r3, idx, lim) == Ordering::Less,
        (spec_pk_row_cmp_from(r1, r2, idx, lim) != Ordering::Greater
            && spec_pk_row_cmp_from(r2, r3, idx, lim) != Ordering::Greater)
            ==> spec_pk_row_cmp_from(r1, r3, idx, lim) != Ordering::Greater,
    decreases lim - idx,
{
    if idx < lim {
        lemma_kv_cmp_total_order(r1[idx], r2[idx], r3[idx], kts[idx]);
        lemma_pk_row_cmp_from_laws(r1, r2, r3, kts, idx + 1, lim);
    }
}

pub proof fn lemma_pk_row_cmp_total_order(
    r1: Seq<KeyValueBits>,
    r2: Seq<KeyValueBits>,
    r3: Seq<KeyValueBits>,
    kts: Seq<ColType>,
)
    requires
        spec_pk_row_typed(r1, kts),
        spec_pk_row_typed(r2, kts),
        spec_pk_row_typed(r3, kts),
    ensures
        spec_pk_row_cmp(r1, r1) == Ordering::Equal,
        spec_pk_row_cmp(r1, r2) == spec_ord_rev(spec_pk_row_cmp(r2, r1)),
        (spec_pk_row_cmp(r1, r2) == Ordering::Less && spec_pk_row_cmp(r2, r3) != Ordering::Greater)
            ==> spec_pk_row_cmp(r1, r3) == Ordering::Less,
        (spec_pk_row_cmp(r1, r2) != Ordering::Greater && spec_pk_row_cmp(r2, r3) == Ordering::Less)
            ==> spec_pk_row_cmp(r1, r3) == Ordering::Less,
        (spec_pk_row_cmp(r1, r2) != Ordering::Greater
            && spec_pk_row_cmp(r2, r3) != Ordering::Greater)
            ==> spec_pk_row_cmp(r1, r3) != Ordering::Greater,
{
    lemma_pk_row_cmp_from_laws(r1, r2, r3, kts, 0, kts.len() as int);
}

proof fn lemma_pk_prefix_monotone_from(
    r1: Seq<KeyValueBits>,
    r2: Seq<KeyValueBits>,
    prefix: Seq<KeyValueBits>,
    kts: Seq<ColType>,
    idx: int,
)
    requires
        0 <= idx <= prefix.len() <= kts.len(),
        r1.len() == kts.len(),
        r2.len() == kts.len(),
        forall|j: int| idx <= j < kts.len() ==> (
            kv_bits_matches_type(r1[j], kts[j]) && kv_bits_matches_type(r2[j], kts[j])
        ),
        forall|j: int| idx <= j < prefix.len() ==> kv_bits_matches_type(prefix[j], kts[j]),
        spec_pk_row_cmp_from(r1, r2, idx, kts.len() as int) != Ordering::Greater,
    ensures
        spec_pk_row_cmp_from(r1, prefix, idx, prefix.len() as int) == Ordering::Greater
            ==> spec_pk_row_cmp_from(r2, prefix, idx, prefix.len() as int) == Ordering::Greater,
        spec_pk_row_cmp_from(r1, prefix, idx, prefix.len() as int) == Ordering::Equal
            ==> spec_pk_row_cmp_from(r2, prefix, idx, prefix.len() as int) != Ordering::Less,
    decreases prefix.len() - idx,
{
    if idx < prefix.len() {
        lemma_kv_cmp_total_order(r1[idx], r2[idx], prefix[idx], kts[idx]);
        let ord12 = spec_kv_bits_cmp_asc_nulls_last(r1[idx], r2[idx]);
        if ord12 == Ordering::Equal {
            lemma_pk_prefix_monotone_from(r1, r2, prefix, kts, idx + 1);
        }
    }
}

pub proof fn lemma_pk_prefix_monotone(
    r1: Seq<KeyValueBits>,
    r2: Seq<KeyValueBits>,
    prefix: Seq<KeyValueBits>,
    kts: Seq<ColType>,
)
    requires
        spec_pk_row_typed(r1, kts),
        spec_pk_row_typed(r2, kts),
        spec_pk_prefix_typed(prefix, kts),
        spec_pk_row_cmp(r1, r2) != Ordering::Greater,
    ensures
        spec_pk_prefix_cmp(r1, prefix) == Ordering::Greater
            ==> spec_pk_prefix_cmp(r2, prefix) == Ordering::Greater,
        spec_pk_prefix_cmp(r1, prefix) == Ordering::Equal
            ==> spec_pk_prefix_cmp(r2, prefix) != Ordering::Less,
{
    lemma_pk_prefix_monotone_from(r1, r2, prefix, kts, 0);
}

#[inline]
pub fn pk_bits_prefix_cmp(row: &[KeyValueBits], prefix: &[KeyValueBits]) -> (ord: Ordering)
    ensures
        ord == spec_pk_prefix_cmp(row@, prefix@),
{
    let lim = if row.len() < prefix.len() { row.len() } else { prefix.len() };
    let mut i: usize = 0;
    while i < lim
        invariant
            0 <= i <= lim,
            lim == if row@.len() < prefix@.len() { row@.len() } else { prefix@.len() },
            spec_pk_prefix_cmp(row@, prefix@) == spec_pk_row_cmp_from(row@, prefix@, i as int, lim as int),
        decreases lim - i,
    {
        let ord = kv_bits_cmp_asc_nulls_last(&row[i], &prefix[i]);
        if !matches!(ord, Ordering::Equal) {
            return ord;
        }
        i += 1;
    }
    Ordering::Equal
}

pub open spec fn spec_pk_entries_sorted(idx: &PrimaryKeyIndexBits) -> bool {
    forall|i: int, j: int|
        0 <= i <= j < idx.entries@.len() ==> spec_pk_row_cmp(idx.entries@[i]@, idx.entries@[j]@) != Ordering::Greater
}

impl PrimaryKeyIndexBits {
    /// Binary search for the range of granules `[lo, hi)` that could contain rows matching `prefix`.
    pub fn range_for_prefix(&self, prefix: &[KeyValueBits]) -> (res: (usize, usize))
        ensures
            res.0 <= res.1 <= self.entries@.len(),
            (self.entries@.len() == 0 || prefix@.len() == 0 || prefix@.len() > self.key_types@.len())
                ==> (res.0 == 0 && res.1 == self.entries@.len()),
            (pk_bits_well_formed(self)
                && spec_pk_prefix_typed(prefix@, self.key_types@)
                && spec_pk_entries_sorted(self)
                && self.entries@.len() > 0) ==> (
                (res.0 > 0 ==> (res.0 as int + 1 <= self.entries@.len()))
                && (forall|g: int| 0 <= g < (if res.0 > 0 { res.0 as int + 1 } else { 0int })
                    ==> spec_pk_prefix_cmp(self.entries@[g]@, prefix@) == Ordering::Less)
                && (forall|g: int| res.1 <= g < self.entries@.len()
                    ==> spec_pk_prefix_cmp(self.entries@[g]@, prefix@) == Ordering::Greater)
            ),
    {
        let n = self.entries.len();
        if n == 0 || prefix.is_empty() || prefix.len() > self.key_types.len() {
            return (0, n);
        }

        // First index where `cmp_prefix(row) != Less`.
        let mut l1: usize = 0;
        let mut r1: usize = n;
        while l1 < r1
            invariant
                0 <= l1 <= r1 <= n,
                n == self.entries@.len(),
                1 <= prefix@.len() <= self.key_types@.len(),
                (pk_bits_well_formed(self)
                    && spec_pk_prefix_typed(prefix@, self.key_types@)
                    && spec_pk_entries_sorted(self)) ==> (
                    (forall|g: int| 0 <= g < l1
                        ==> spec_pk_prefix_cmp(self.entries@[g]@, prefix@) == Ordering::Less)
                    && (forall|g: int| r1 <= g < n
                        ==> spec_pk_prefix_cmp(self.entries@[g]@, prefix@) != Ordering::Less)
                ),
            decreases r1 - l1,
        {
            let mid = l1 + (r1 - l1) / 2;
            let ord = pk_bits_prefix_cmp(self.entries[mid].as_slice(), prefix);
            if matches!(ord, Ordering::Less) {
                proof {
                    if pk_bits_well_formed(self)
                        && spec_pk_prefix_typed(prefix@, self.key_types@)
                        && spec_pk_entries_sorted(self)
                    {
                        assert forall|g: int| 0 <= g <= mid
                            implies spec_pk_prefix_cmp(self.entries@[g]@, prefix@) == Ordering::Less by {
                            if g < l1 {
                                assert(spec_pk_prefix_cmp(self.entries@[g]@, prefix@) == Ordering::Less);
                            } else {
                                lemma_pk_prefix_monotone(
                                    self.entries@[g]@,
                                    self.entries@[mid as int]@,
                                    prefix@,
                                    self.key_types@,
                                );
                            }
                        };
                    }
                }
                l1 = mid + 1;
            } else {
                proof {
                    if pk_bits_well_formed(self)
                        && spec_pk_prefix_typed(prefix@, self.key_types@)
                        && spec_pk_entries_sorted(self)
                    {
                        assert forall|g: int| mid <= g < n
                            implies spec_pk_prefix_cmp(self.entries@[g]@, prefix@) != Ordering::Less by {
                            if g >= r1 {
                                assert(spec_pk_prefix_cmp(self.entries@[g]@, prefix@) != Ordering::Less);
                            } else {
                                lemma_pk_prefix_monotone(
                                    self.entries@[mid as int]@,
                                    self.entries@[g]@,
                                    prefix@,
                                    self.key_types@,
                                );
                            }
                        };
                    }
                }
                r1 = mid;
            }
        }
        let first = l1;
        let lo = first.saturating_sub(1);

        // First index where `cmp_prefix(row) == Greater`.
        let mut l2: usize = 0;
        let mut r2: usize = n;
        while l2 < r2
            invariant
                0 <= l2 <= r2 <= n,
                n == self.entries@.len(),
                1 <= prefix@.len() <= self.key_types@.len(),
                (pk_bits_well_formed(self)
                    && spec_pk_prefix_typed(prefix@, self.key_types@)
                    && spec_pk_entries_sorted(self)) ==> (
                    (forall|g: int| 0 <= g < l2
                        ==> spec_pk_prefix_cmp(self.entries@[g]@, prefix@) != Ordering::Greater)
                    && (forall|g: int| r2 <= g < n
                        ==> spec_pk_prefix_cmp(self.entries@[g]@, prefix@) == Ordering::Greater)
                ),
            decreases r2 - l2,
        {
            let mid = l2 + (r2 - l2) / 2;
            let ord = pk_bits_prefix_cmp(self.entries[mid].as_slice(), prefix);
            if !matches!(ord, Ordering::Greater) {
                proof {
                    if pk_bits_well_formed(self)
                        && spec_pk_prefix_typed(prefix@, self.key_types@)
                        && spec_pk_entries_sorted(self)
                    {
                        assert forall|g: int| 0 <= g <= mid
                            implies spec_pk_prefix_cmp(self.entries@[g]@, prefix@) != Ordering::Greater by {
                            if g < l2 {
                                assert(spec_pk_prefix_cmp(self.entries@[g]@, prefix@) != Ordering::Greater);
                            } else {
                                lemma_pk_prefix_monotone(
                                    self.entries@[g]@,
                                    self.entries@[mid as int]@,
                                    prefix@,
                                    self.key_types@,
                                );
                            }
                        };
                    }
                }
                l2 = mid + 1;
            } else {
                proof {
                    if pk_bits_well_formed(self)
                        && spec_pk_prefix_typed(prefix@, self.key_types@)
                        && spec_pk_entries_sorted(self)
                    {
                        assert forall|g: int| mid <= g < n
                            implies spec_pk_prefix_cmp(self.entries@[g]@, prefix@) == Ordering::Greater by {
                            if g >= r2 {
                                assert(spec_pk_prefix_cmp(self.entries@[g]@, prefix@) == Ordering::Greater);
                            } else {
                                lemma_pk_prefix_monotone(
                                    self.entries@[mid as int]@,
                                    self.entries@[g]@,
                                    prefix@,
                                    self.key_types@,
                                );
                            }
                        };
                    }
                }
                r2 = mid;
            }
        }
        let hi = l2;

        proof {
            if pk_bits_well_formed(self)
                && spec_pk_prefix_typed(prefix@, self.key_types@)
                && spec_pk_entries_sorted(self)
            {
                // Prove lo <= hi: if first > 0 and hi < lo = first - 1, then entries[hi] < prefix and == Greater, contradiction.
                if first > 0 && hi < lo {
                    assert(0 <= (hi as int) < (first as int));
                    assert(spec_pk_prefix_cmp(self.entries@[hi as int]@, prefix@) == Ordering::Less);
                    assert(spec_pk_prefix_cmp(self.entries@[hi as int]@, prefix@) == Ordering::Greater);
                    assert(false);
                }
            } else {
                // In the untyped fallback, hi could hypothetically be < lo if entries aren't sorted!
            }
        }
        if lo > hi {
            (hi, hi)
        } else {
            (lo, hi)
        }
    }
}

pub proof fn lemma_range_for_prefix_zero_false_negatives(
    idx: &PrimaryKeyIndexBits,
    prefix: Seq<KeyValueBits>,
    lo: usize,
    hi: usize,
    g: int,
    row: Seq<KeyValueBits>,
)
    requires
        pk_bits_well_formed(idx),
        spec_pk_prefix_typed(prefix, idx.key_types@),
        spec_pk_entries_sorted(idx),
        0 <= g < idx.entries@.len(),
        lo <= hi <= idx.entries@.len(),
        lo > 0 ==> (lo as int + 1 <= idx.entries@.len()),
        forall|k: int| 0 <= k < (if lo > 0 { lo as int + 1 } else { 0int })
            ==> spec_pk_prefix_cmp(idx.entries@[k]@, prefix) == Ordering::Less,
        forall|k: int| hi <= k < idx.entries@.len()
            ==> spec_pk_prefix_cmp(idx.entries@[k]@, prefix) == Ordering::Greater,
        spec_pk_row_typed(row, idx.key_types@),
        spec_pk_row_cmp(idx.entries@[g]@, row) != Ordering::Greater,
        g + 1 < idx.entries@.len() ==> spec_pk_row_cmp(row, idx.entries@[g + 1]@) != Ordering::Greater,
        spec_pk_prefix_cmp(row, prefix) == Ordering::Equal,
    ensures
        lo <= g < hi,
{
    if g < lo {
        assert(lo > 0);
        assert(g + 1 <= lo as int);
        assert(g + 1 < lo as int + 1 <= idx.entries@.len());
        lemma_pk_prefix_monotone(row, idx.entries@[g + 1]@, prefix, idx.key_types@);
        assert(spec_pk_prefix_cmp(idx.entries@[g + 1]@, prefix) == Ordering::Less);
        assert(false);
    }
    if g >= hi {
        lemma_pk_prefix_monotone(idx.entries@[g]@, row, prefix, idx.key_types@);
        assert(false);
    }
}

} // verus!

/// Sparse primary-key index (`primary.idx`): stores the first row's sort-key tuple
/// for each granule `0..granule_count`.
#[derive(Debug, Clone)]
pub struct PrimaryKeyIndex {
    pub key_types: Vec<ColType>,
    /// `entries[granule][key_pos]`
    pub entries: Vec<Vec<KeyValue>>,
}

impl PrimaryKeyIndex {
    pub fn encode(&self) -> Vec<u8> {
        let bits = PrimaryKeyIndexBits {
            key_types: self.key_types.clone(),
            entries: self
                .entries
                .iter()
                .map(|row| {
                    row.iter()
                        .map(|v| match v {
                            KeyValue::Null => KeyValueBits::Null,
                            KeyValue::Bool(x) => KeyValueBits::Bool(*x),
                            KeyValue::I16(x) => KeyValueBits::I16(*x),
                            KeyValue::I32(x) => KeyValueBits::I32(*x),
                            KeyValue::I64(x) => KeyValueBits::I64(*x),
                            KeyValue::F64(x) => KeyValueBits::F64Bits(x.to_bits()),
                            KeyValue::Date32(x) => KeyValueBits::Date32(*x),
                            KeyValue::TsMicro(x) => KeyValueBits::TsMicro(*x),
                            KeyValue::Utf8(s) => KeyValueBits::Utf8(s.clone()),
                        })
                        .collect()
                })
                .collect(),
        };
        bits.try_encode()
            .expect("PrimaryKeyIndex::encode called with ill-formed index")
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let bits = PrimaryKeyIndexBits::decode(bytes)?;
        let entries = bits
            .entries
            .into_iter()
            .map(|row| {
                row.into_iter()
                    .map(|v| match v {
                        KeyValueBits::Null => KeyValue::Null,
                        KeyValueBits::Bool(x) => KeyValue::Bool(x),
                        KeyValueBits::I16(x) => KeyValue::I16(x),
                        KeyValueBits::I32(x) => KeyValue::I32(x),
                        KeyValueBits::I64(x) => KeyValue::I64(x),
                        KeyValueBits::F64Bits(b) => KeyValue::F64(f64::from_bits(b)),
                        KeyValueBits::Date32(x) => KeyValue::Date32(x),
                        KeyValueBits::TsMicro(x) => KeyValue::TsMicro(x),
                        KeyValueBits::Utf8(s) => KeyValue::Utf8(s),
                    })
                    .collect()
            })
            .collect();
        Ok(Self {
            key_types: bits.key_types,
            entries,
        })
    }

    /// Binary search for the range of granules `[lo, hi)` that could contain rows matching
    /// an equality prefix `prefix` (e.g. `[CounterID=62]` or `[CounterID=62, EventDate=2013-07-15]`).
    pub fn range_for_prefix(&self, prefix: &[KeyValue]) -> (usize, usize) {
        let n = self.entries.len();
        if n == 0 || prefix.is_empty() || prefix.len() > self.key_types.len() {
            return (0, n);
        }
        let cmp_prefix = |row: &[KeyValue]| -> Ordering {
            let lim = row.len().min(prefix.len());
            let mut i = 0;
            while i < lim {
                let ord = row[i].cmp_asc_nulls_last(&prefix[i]);
                if ord != Ordering::Equal {
                    return ord;
                }
                i += 1;
            }
            Ordering::Equal
        };
        let mut l1 = 0usize;
        let mut r1 = n;
        while l1 < r1 {
            let mid = l1 + (r1 - l1) / 2;
            if cmp_prefix(&self.entries[mid]) == Ordering::Less {
                l1 = mid + 1;
            } else {
                r1 = mid;
            }
        }
        let lo = l1.saturating_sub(1);

        let mut l2 = 0usize;
        let mut r2 = n;
        while l2 < r2 {
            let mid = l2 + (r2 - l2) / 2;
            if cmp_prefix(&self.entries[mid]) != Ordering::Greater {
                l2 = mid + 1;
            } else {
                r2 = mid;
            }
        }
        let hi = l2;
        if lo > hi {
            (hi, hi)
        } else {
            (lo, hi)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trigram_bloom_roundtrip_and_bounds() {
        let mut bf = [0u8; crate::format::BLOOM_BYTES_PER_GRANULE];
        trigram_bloom_insert(&mut bf, b"hello_world_trigram");
        assert!(trigram_bloom_may_contain(&bf, b"world"));
        assert!(trigram_bloom_may_contain(&bf, b"ab")); // < 3 bytes always true
        let (h1, h2) = trigram_bloom_bits(0xFF, 0xAA, 0x55);
        assert!(h1 < 65536 && h2 < 65536);
        assert!((h1 >> 3) < crate::format::BLOOM_BYTES_PER_GRANULE);
        assert!((h2 >> 3) < crate::format::BLOOM_BYTES_PER_GRANULE);
    }

    #[test]
    fn string_zone_map_empty_and_carry() {
        let zm = StringZoneMap::from_min_max_with_empty(
            0,
            true,
            Some(b"apple_long_prefix_12345"),
            Some(b"banana_long_prefix_12345"),
        );
        assert!(zm.has_empty());
        assert_eq!(zm.min_bytes(), b"");
        assert_eq!(
            zm.min_non_empty_bytes(),
            Some(b"apple_long_prefi".as_slice())
        );
        assert!(zm.max_bytes().unwrap() >= b"banana_long_prefix_12345".as_slice());

        let zm_all_ff =
            StringZoneMap::from_min_max_with_empty(0, false, Some(b"a"), Some(&[0xFFu8; 20]));
        assert!(zm_all_ff.max_bytes().is_none());
    }

    #[test]
    fn primary_key_index_encode_decode_and_range() {
        let idx = PrimaryKeyIndex {
            key_types: vec![ColType::I32, ColType::Utf8],
            entries: vec![
                vec![KeyValue::I32(10), KeyValue::Utf8("a".into())],
                vec![KeyValue::I32(20), KeyValue::Utf8("b".into())],
                vec![KeyValue::I32(30), KeyValue::Null],
            ],
        };
        let encoded = idx.encode();
        let decoded = PrimaryKeyIndex::decode(&encoded).unwrap();
        assert_eq!(decoded.key_types, idx.key_types);
        assert_eq!(decoded.entries, idx.entries);
        assert_eq!(decoded.range_for_prefix(&[KeyValue::I32(20)]), (0, 2));
        assert_eq!(decoded.range_for_prefix(&[KeyValue::I32(25)]), (1, 2));
    }

    #[test]
    fn canonical_pg_f64_bits_and_pg_cmp() {
        let neg_zero = -0.0_f64;
        let pos_zero = 0.0_f64;
        let neg_nan = f64::from_bits(0xFFF8_0000_0000_0001u64);
        let pos_nan = f64::from_bits(0x7FF8_0000_0000_0042u64);
        let sig_nan = f64::from_bits(0x7FF0_0000_0000_0001u64);

        assert_eq!(canonical_pg_f64_bits(neg_zero), 0u64);
        assert_eq!(canonical_pg_f64_bits(pos_zero), 0u64);
        assert_eq!(canonical_pg_f64_bits(neg_nan), CANONICAL_NAN_BITS);
        assert_eq!(canonical_pg_f64_bits(pos_nan), CANONICAL_NAN_BITS);
        assert_eq!(canonical_pg_f64_bits(sig_nan), CANONICAL_NAN_BITS);
        assert_eq!(
            canonical_pg_f64_bits(f64::INFINITY),
            f64::INFINITY.to_bits()
        );
        assert_eq!(
            canonical_pg_f64_bits(f64::NEG_INFINITY),
            f64::NEG_INFINITY.to_bits()
        );
        assert_eq!(canonical_pg_f64_bits(-42.5), (-42.5_f64).to_bits());

        assert_eq!(
            KeyValue::F64(neg_zero).cmp_asc_nulls_last_pg(&KeyValue::F64(pos_zero)),
            Ordering::Equal
        );
        assert_eq!(
            KeyValue::F64(neg_nan).cmp_asc_nulls_last_pg(&KeyValue::F64(pos_nan)),
            Ordering::Equal
        );
        assert_eq!(
            KeyValue::F64(neg_nan).cmp_asc_nulls_last_pg(&KeyValue::F64(f64::INFINITY)),
            Ordering::Greater
        );
        assert_eq!(
            KeyValue::F64(f64::NEG_INFINITY).cmp_asc_nulls_last_pg(&KeyValue::F64(neg_zero)),
            Ordering::Less
        );
        assert_eq!(
            KeyValue::F64(neg_nan).cmp_asc_nulls_last_pg(&KeyValue::Null),
            Ordering::Less
        );
        assert_eq!(
            KeyValue::Null.cmp_asc_nulls_last_pg(&KeyValue::F64(pos_nan)),
            Ordering::Greater
        );
    }
}
