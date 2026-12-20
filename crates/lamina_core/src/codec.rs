//! Pure-Rust storage codecs, UTF-8 offset decoders, null bitmaps, and raw granule views.

use std::sync::Arc;

use vstd::prelude::*;
use vstd::slice::slice_subrange;
#[cfg(verus_keep_ghost)]
use vstd::utf8::{
    is_char_boundary, is_char_boundary_iff_not_is_continuation_byte,
    is_char_boundary_start_end_of_seq, is_continuation_byte, is_leading_byte_width_1,
    is_leading_byte_width_2, is_leading_byte_width_3, is_leading_byte_width_4,
    lemma_valid_utf8_subrange, length_of_first_scalar, partial_valid_partial_invalid_utf8,
    partial_valid_utf8, partial_valid_utf8_extend, pop_first_scalar, utf8_byte_ranges_bitwise,
    valid_first_scalar, valid_utf8, valid_utf8_split,
};

#[cfg(verus_keep_ghost)]
use crate::format::spec_from_le_u32;
use crate::format::{read_u32_le, ColEncoding, ColType};

verus! {

pub open spec fn spec_bit_is_set(bytes: Seq<u8>, idx: int) -> bool {
    ((bytes[idx / 8] >> ((idx % 8) as u8)) & 1u8) != 0u8
}

#[inline]
pub fn bit_is_set(bitmap: &[u8], idx: usize) -> (res: bool)
    requires
        (idx >> 3) < bitmap@.len(),
    ensures
        res == spec_bit_is_set(bitmap@, idx as int),
{
    let byte_idx = idx >> 3;
    let bit_idx = (idx & 7) as u8;
    proof {
        assert((idx >> 3usize) == idx / 8usize && (idx & 7usize) == idx % 8usize) by (bit_vector);
        assert(((idx as u64) & 7u64) < 8u64) by (bit_vector);
    }
    ((bitmap[byte_idx] >> bit_idx) & 1u8) != 0u8
}

pub open spec fn spec_div_ceil_8(n: nat) -> nat {
    (n + 7) / 8
}

#[inline]
fn div_ceil_8(n: usize) -> (res: usize)
    ensures
        res as nat == spec_div_ceil_8(n as nat),
        res <= n,
{
    let q = n >> 3;
    let r = n & 7;
    proof {
        assert((n >> 3usize) == n / 8usize && (n & 7usize) == n % 8usize) by (bit_vector);
    }
    if r == 0 {
        q
    } else {
        q + 1
    }
}

proof fn lemma_set_bit_byte(orig: u8, bit_pos: u8, k: u8)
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

proof fn lemma_clear_bit_byte(orig: u8, bit_pos: u8, k: u8)
    requires
        bit_pos < 8u8,
        k < 8u8,
    ensures
        k == bit_pos ==> (((orig & !(1u8 << bit_pos)) >> k) & 1u8) == 0u8,
        k != bit_pos ==> (((orig & !(1u8 << bit_pos)) >> k) & 1u8) == ((orig >> k) & 1u8),
{
    assert(
        (bit_pos < 8u8 && k < 8u8 && k == bit_pos) ==> (((orig & !(1u8 << bit_pos)) >> k) & 1u8) == 0u8
    ) by (bit_vector);
    assert(
        (bit_pos < 8u8 && k < 8u8 && k != bit_pos) ==> (((orig & !(1u8 << bit_pos)) >> k) & 1u8) == ((orig >> k) & 1u8)
    ) by (bit_vector);
}

proof fn lemma_zero_byte_bits(k: u8)
    requires
        k < 8u8,
    ensures
        ((0u8 >> k) & 1u8) == 0u8,
{
    assert((k < 8u8) ==> ((0u8 >> k) & 1u8) == 0u8) by (bit_vector);
}

/// Write a bitmap from a `bits: &[bool]` slice (LSB-first, bit 1 = valid/non-null).
pub fn pack_bitmap(bits: &[bool], out: &mut Vec<u8>)
    requires
        old(out)@.len() + spec_div_ceil_8(bits@.len()) <= usize::MAX,
    ensures
        final(out)@.len() == old(out)@.len() + spec_div_ceil_8(bits@.len()),
        final(out)@.subrange(0, old(out)@.len() as int) =~= old(out)@,
        forall|k: int|
            0 <= k < bits@.len() ==> spec_bit_is_set(
                final(out)@.subrange(old(out)@.len() as int, final(out)@.len() as int),
                k,
            ) == bits@[k],
        forall|k: int|
            bits@.len() <= k < (spec_div_ceil_8(bits@.len()) * 8) ==> !spec_bit_is_set(
                final(out)@.subrange(old(out)@.len() as int, final(out)@.len() as int),
                k,
            ),
{
    let byte_len = div_ceil_8(bits.len());
    let start = out.len();
    out.resize(start + byte_len, 0);
    proof {
        assert forall|k: int| 0 <= k < (byte_len * 8) implies !spec_bit_is_set(
            out@.subrange(start as int, out@.len() as int),
            k,
        ) by {
            let bm = out@.subrange(start as int, out@.len() as int);
            assert(0 <= k / 8 < byte_len) by (nonlinear_arith)
                requires 0 <= k < (byte_len * 8);
            assert(bm[k / 8] == 0u8);
            lemma_zero_byte_bits((k % 8) as u8);
        };
    }
    let mut i: usize = 0;
    while i < bits.len()
        invariant
            0 <= i <= bits@.len(),
            byte_len as nat == spec_div_ceil_8(bits@.len()),
            start == old(out)@.len(),
            start + byte_len <= usize::MAX,
            out@.len() == start + byte_len,
            out@.subrange(0, start as int) =~= old(out)@,
            forall|k: int|
                0 <= k < i ==> #[trigger] spec_bit_is_set(
                    out@.subrange(start as int, out@.len() as int),
                    k,
                ) == bits@[k],
            forall|k: int|
                i <= k < (byte_len * 8) ==> !#[trigger] spec_bit_is_set(
                    out@.subrange(start as int, out@.len() as int),
                    k,
                ),
        decreases bits@.len() - i,
    {
        if bits[i] {
            let byte_off = i >> 3;
            let bit_pos = (i & 7) as u8;
            proof {
                assert((i >> 3usize) == i / 8usize && (i & 7usize) == i % 8usize) by (bit_vector);
                assert(((i as u64) & 7u64) < 8u64) by (bit_vector);
                assert(byte_off < byte_len) by (nonlinear_arith)
                    requires
                        i < bits@.len(),
                        byte_off == i / 8,
                        byte_len == (bits@.len() + 7) / 8;
            }
            let idx = start + byte_off;
            let cur = out[idx];
            let updated = cur | (1u8 << bit_pos);
            let ghost prev_out = out@;
            out[idx] = updated;
            proof {
                let bm = out@.subrange(start as int, out@.len() as int);
                let prev_bm = prev_out.subrange(start as int, prev_out.len() as int);
                assert(bm.len() == byte_len && prev_bm.len() == byte_len);
                assert(bm[byte_off as int] == updated);
                assert(prev_bm[byte_off as int] == cur);
                assert forall|k: int| 0 <= k <= i implies #[trigger] spec_bit_is_set(bm, k) == (
                    if k < i {
                        bits@[k]
                    } else {
                        true
                    }
                ) by {
                    assert(0 <= k / 8 < byte_len) by (nonlinear_arith)
                        requires 0 <= k <= i, i < bits@.len(), byte_len == (bits@.len() + 7) / 8;
                    if k < i {
                        assert(spec_bit_is_set(prev_bm, k) == bits@[k]);
                    }
                    if k / 8 == byte_off as int {
                        lemma_set_bit_byte(cur, bit_pos, (k % 8) as u8);
                        if k == i {
                            assert((k % 8) as u8 == bit_pos);
                        } else {
                            assert(k % 8 != bit_pos as int);
                        }
                    } else {
                        assert(bm[k / 8] == prev_bm[k / 8]);
                    }
                };
                assert forall|k: int| (i + 1) <= k < (byte_len * 8) implies !#[trigger] spec_bit_is_set(bm, k) by {
                    assert(0 <= k / 8 < byte_len) by (nonlinear_arith)
                        requires 0 <= k < (byte_len * 8);
                    assert(!spec_bit_is_set(prev_bm, k));
                    if k / 8 == byte_off as int {
                        assert(k > i && k / 8 == i / 8 && bit_pos as int == i % 8);
                        assert(k % 8 != bit_pos as int) by (nonlinear_arith)
                            requires k > i, k / 8 == i / 8, bit_pos as int == i % 8;
                        lemma_set_bit_byte(cur, bit_pos, (k % 8) as u8);
                    } else {
                        assert(bm[k / 8] == prev_bm[k / 8]);
                    }
                };
            }
        } else {
            proof {
                let bm = out@.subrange(start as int, out@.len() as int);
                if i < byte_len * 8 {
                    assert(!spec_bit_is_set(bm, i as int));
                }
            }
        }
        i += 1;
    }
}

pub open spec fn spec_encode_varint_u32(len: u32) -> Seq<u8>
    decreases len,
{
    if len < 0x80u32 {
        seq![len as u8]
    } else {
        seq![((len & 0x7Fu32) as u8) | 0x80u8] + spec_encode_varint_u32((len / 128u32) as u32)
    }
}

pub open spec fn spec_decode_varint_u32_step(s: Seq<u8>, idx: int, acc: u32, shift: u32) -> Option<(u32, nat)>
    decreases 5int - idx,
{
    if idx < 0 || idx >= s.len() || idx >= 5 || shift > 28 {
        None
    } else {
        let b = s[idx];
        if shift == 28 && b >= 0x10u8 {
            None
        } else if idx > 0 && b == 0u8 {
            None
        } else {
            let next_acc = acc | (((b & 0x7Fu8) as u32) << shift);
            if b < 0x80u8 {
                Some((next_acc, (idx + 1) as nat))
            } else {
                spec_decode_varint_u32_step(s, idx + 1, next_acc, (shift + 7) as u32)
            }
        }
    }
}

pub open spec fn spec_decode_varint_u32(s: Seq<u8>) -> Option<(u32, nat)> {
    spec_decode_varint_u32_step(s, 0, 0u32, 0u32)
}

pub proof fn lemma_varint_roundtrip(x: u32, tail: Seq<u8>)
    ensures
        1 <= spec_encode_varint_u32(x).len() <= 5,
        spec_decode_varint_u32(spec_encode_varint_u32(x) + tail)
            == Some((x, spec_encode_varint_u32(x).len())),
{
    reveal_with_fuel(spec_encode_varint_u32, 6);
    reveal_with_fuel(spec_decode_varint_u32_step, 6);
    let enc = spec_encode_varint_u32(x);
    let s = enc + tail;
    if x < 0x80u32 {
        assert(enc =~= seq![x as u8]);
        assert(s[0] == x as u8 && s.len() >= 1);
        assert(((0u32 | (((x as u8 & 0x7Fu8) as u32) << 0u32)) == x)) by (bit_vector)
            requires x < 0x80u32;
    } else {
        let b0 = ((x & 0x7Fu32) as u8) | 0x80u8;
        let x1 = x >> 7u32;
        assert(x1 == x / 128u32) by (bit_vector) requires x1 == (x >> 7u32);
        assert(x1 >= 1u32 && x1 < (1u32 << 25u32)) by (bit_vector)
            requires x >= 0x80u32, x1 == (x >> 7u32);
        assert(b0 >= 0x80u8) by (bit_vector)
            requires b0 == (((x & 0x7Fu32) as u8) | 0x80u8);
        if x1 < 0x80u32 {
            assert(enc =~= seq![b0, x1 as u8]);
            assert(s[0] == b0 && s[1] == x1 as u8 && s.len() >= 2);
            assert(0u8 < (x1 as u8) && (x1 as u8) < 0x80u8);
            assert((((0u32 | (((b0 & 0x7Fu8) as u32) << 0u32))
                | ((((x1 as u8) & 0x7Fu8) as u32) << 7u32)) == x)) by (bit_vector)
                requires
                    x >= 0x80u32,
                    x1 == (x >> 7u32),
                    x1 < 0x80u32,
                    b0 == (((x & 0x7Fu32) as u8) | 0x80u8);
        } else {
            let b1 = ((x1 & 0x7Fu32) as u8) | 0x80u8;
            let x2 = x1 >> 7u32;
            assert(x2 == x1 / 128u32) by (bit_vector) requires x2 == (x1 >> 7u32);
            assert(x2 >= 1u32 && x2 < (1u32 << 18u32)) by (bit_vector)
                requires x1 >= 0x80u32 && x1 < (1u32 << 25u32), x2 == (x1 >> 7u32);
            assert(b1 >= 0x80u8) by (bit_vector)
                requires b1 == (((x1 & 0x7Fu32) as u8) | 0x80u8);
            if x2 < 0x80u32 {
                assert(enc =~= seq![b0, b1, x2 as u8]);
                assert(s[0] == b0 && s[1] == b1 && s[2] == x2 as u8 && s.len() >= 3);
                assert(0u8 < (x2 as u8) && (x2 as u8) < 0x80u8);
                assert(((((0u32 | (((b0 & 0x7Fu8) as u32) << 0u32))
                    | (((b1 & 0x7Fu8) as u32) << 7u32))
                    | ((((x2 as u8) & 0x7Fu8) as u32) << 14u32)) == x)) by (bit_vector)
                    requires
                        x >= 0x80u32,
                        x1 == (x >> 7u32),
                        x1 >= 0x80u32,
                        x2 == (x1 >> 7u32),
                        x2 < 0x80u32,
                        b0 == (((x & 0x7Fu32) as u8) | 0x80u8),
                        b1 == (((x1 & 0x7Fu32) as u8) | 0x80u8);
            } else {
                let b2 = ((x2 & 0x7Fu32) as u8) | 0x80u8;
                let x3 = x2 >> 7u32;
                assert(x3 == x2 / 128u32) by (bit_vector) requires x3 == (x2 >> 7u32);
                assert(x3 >= 1u32 && x3 < (1u32 << 11u32)) by (bit_vector)
                    requires x2 >= 0x80u32 && x2 < (1u32 << 18u32), x3 == (x2 >> 7u32);
                assert(b2 >= 0x80u8) by (bit_vector)
                    requires b2 == (((x2 & 0x7Fu32) as u8) | 0x80u8);
                if x3 < 0x80u32 {
                    assert(enc =~= seq![b0, b1, b2, x3 as u8]);
                    assert(s[0] == b0 && s[1] == b1 && s[2] == b2 && s[3] == x3 as u8 && s.len() >= 4);
                    assert(0u8 < (x3 as u8) && (x3 as u8) < 0x80u8);
                    assert((((((0u32 | (((b0 & 0x7Fu8) as u32) << 0u32))
                        | (((b1 & 0x7Fu8) as u32) << 7u32))
                        | (((b2 & 0x7Fu8) as u32) << 14u32))
                        | ((((x3 as u8) & 0x7Fu8) as u32) << 21u32)) == x)) by (bit_vector)
                        requires
                            x >= 0x80u32,
                            x1 == (x >> 7u32),
                            x1 >= 0x80u32,
                            x2 == (x1 >> 7u32),
                            x2 >= 0x80u32,
                            x3 == (x2 >> 7u32),
                            x3 < 0x80u32,
                            b0 == (((x & 0x7Fu32) as u8) | 0x80u8),
                            b1 == (((x1 & 0x7Fu32) as u8) | 0x80u8),
                            b2 == (((x2 & 0x7Fu32) as u8) | 0x80u8);
                } else {
                    let b3 = ((x3 & 0x7Fu32) as u8) | 0x80u8;
                    let x4 = x3 >> 7u32;
                    assert(x4 == x3 / 128u32) by (bit_vector) requires x4 == (x3 >> 7u32);
                    assert(1u32 <= x4 && x4 < 0x10u32) by (bit_vector)
                        requires x3 >= 0x80u32 && x3 < (1u32 << 11u32), x4 == (x3 >> 7u32);
                    assert(b3 >= 0x80u8) by (bit_vector)
                        requires b3 == (((x3 & 0x7Fu32) as u8) | 0x80u8);
                    assert(enc =~= seq![b0, b1, b2, b3, x4 as u8]);
                    assert(s[0] == b0 && s[1] == b1 && s[2] == b2 && s[3] == b3 && s[4] == x4 as u8 && s.len() >= 5);
                    assert(0u8 < (x4 as u8) && (x4 as u8) < 0x10u8);
                    assert(((((((0u32 | (((b0 & 0x7Fu8) as u32) << 0u32))
                        | (((b1 & 0x7Fu8) as u32) << 7u32))
                        | (((b2 & 0x7Fu8) as u32) << 14u32))
                        | (((b3 & 0x7Fu8) as u32) << 21u32))
                        | ((((x4 as u8) & 0x7Fu8) as u32) << 28u32)) == x)) by (bit_vector)
                        requires
                            x >= 0x80u32,
                            x1 == (x >> 7u32),
                            x1 >= 0x80u32,
                            x2 == (x1 >> 7u32),
                            x2 >= 0x80u32,
                            x3 == (x2 >> 7u32),
                            x3 >= 0x80u32,
                            x4 == (x3 >> 7u32),
                            x4 < 0x10u32,
                            b0 == (((x & 0x7Fu32) as u8) | 0x80u8),
                            b1 == (((x1 & 0x7Fu32) as u8) | 0x80u8),
                            b2 == (((x2 & 0x7Fu32) as u8) | 0x80u8),
                            b3 == (((x3 & 0x7Fu32) as u8) | 0x80u8);
                }
            }
        }
    }
}

/// Encode a `u32` length as unsigned LEB128 varint.
#[inline]
pub fn encode_varint_u32(len: u32, out: &mut Vec<u8>)
    ensures
        final(out)@ =~= old(out)@ + spec_encode_varint_u32(len),
{
    let ghost orig_len = len;
    let ghost orig_out = out@;
    let mut len = len;
    while len >= 0x80u32
        invariant
            orig_out + spec_encode_varint_u32(orig_len) =~= out@ + spec_encode_varint_u32(len),
        decreases len,
    {
        proof {
            assert(((len & 0x7Fu32) | 0x80u32) < 256u32) by (bit_vector);
            assert((len >> 7u32) == (len / 128u32) && (len >> 7u32) < len) by (bit_vector)
                requires len >= 0x80u32;
        }
        let b = ((len & 0x7Fu32) as u8) | 0x80u8;
        out.push(b);
        len = len >> 7u32;
    }
    out.push(len as u8);
}

proof fn lemma_decode_varint_step_canon(s: Seq<u8>, used: nat, v: u32)
    requires
        1 <= used <= 5,
        used <= s.len(),
        forall|k: int| 0 <= k < used - 1 ==> s[k] >= 0x80u8,
        s[used - 1] < 0x80u8,
        used == 1 ==> v == s[0] as u32,
        used == 2 ==> (
            s[1] != 0u8
            && v == (((s[0] & 0x7Fu8) as u32) | ((s[1] as u32) << 7u32))
        ),
        used == 3 ==> (
            s[2] != 0u8
            && v == ((((s[0] & 0x7Fu8) as u32) | (((s[1] & 0x7Fu8) as u32) << 7u32))
                | ((s[2] as u32) << 14u32))
        ),
        used == 4 ==> (
            s[3] != 0u8
            && v == (((((s[0] & 0x7Fu8) as u32) | (((s[1] & 0x7Fu8) as u32) << 7u32))
                | (((s[2] & 0x7Fu8) as u32) << 14u32))
                | ((s[3] as u32) << 21u32))
        ),
        used == 5 ==> (
            0u8 < s[4] && s[4] < 0x10u8
            && v == ((((((s[0] & 0x7Fu8) as u32) | (((s[1] & 0x7Fu8) as u32) << 7u32))
                | (((s[2] & 0x7Fu8) as u32) << 14u32))
                | (((s[3] & 0x7Fu8) as u32) << 21u32))
                | ((s[4] as u32) << 28u32))
        ),
    ensures
        s.subrange(0, used as int) =~= spec_encode_varint_u32(v),
        spec_decode_varint_u32(s) == Some((v, used)),
{
    reveal_with_fuel(spec_encode_varint_u32, 6);
    reveal_with_fuel(spec_decode_varint_u32_step, 6);
    if used == 1 {
        let s0 = s[0];
        assert(v < 0x80u32 && s0 == (v as u8));
        assert(spec_encode_varint_u32(v) =~= seq![s0]);
        assert(((0u32 | (((s0 & 0x7Fu8) as u32) << 0u32)) == v)) by (bit_vector)
            requires s0 < 0x80u8, v == s0 as u32;
    } else if used == 2 {
        let s0 = s[0];
        let s1 = s[1];
        assert(v >= 0x80u32 && (v >> 7u32) == s1 as u32 && (v / 128u32) == (v >> 7u32)
            && ((((v & 0x7Fu32) as u8) | 0x80u8) == s0)) by (bit_vector)
            requires
                s0 >= 0x80u8,
                s1 != 0u8,
                s1 < 0x80u8,
                v == (((s0 & 0x7Fu8) as u32) | ((s1 as u32) << 7u32));
        assert(spec_encode_varint_u32(v) =~= seq![s0, s1]);
        assert(((0u32 | (((s0 & 0x7Fu8) as u32) << 0u32)) | (((s1 & 0x7Fu8) as u32) << 7u32)) == v)
            by (bit_vector)
            requires
                s1 < 0x80u8,
                v == (((s0 & 0x7Fu8) as u32) | ((s1 as u32) << 7u32));
    } else if used == 3 {
        let s0 = s[0];
        let s1 = s[1];
        let s2 = s[2];
        let v1 = v >> 7u32;
        assert(v >= 0x80u32 && v1 >= 0x80u32 && (v1 >> 7u32) == s2 as u32
            && (v / 128u32) == v1 && (v1 / 128u32) == (v1 >> 7u32)
            && ((((v & 0x7Fu32) as u8) | 0x80u8) == s0)
            && ((((v1 & 0x7Fu32) as u8) | 0x80u8) == s1)) by (bit_vector)
            requires
                s0 >= 0x80u8,
                s1 >= 0x80u8,
                s2 != 0u8,
                s2 < 0x80u8,
                v == ((((s0 & 0x7Fu8) as u32) | (((s1 & 0x7Fu8) as u32) << 7u32))
                    | ((s2 as u32) << 14u32)),
                v1 == (v >> 7u32);
        assert(spec_encode_varint_u32(v) =~= seq![s0, s1, s2]);
        assert(((((0u32 | (((s0 & 0x7Fu8) as u32) << 0u32)) | (((s1 & 0x7Fu8) as u32) << 7u32))
            | (((s2 & 0x7Fu8) as u32) << 14u32)) == v)) by (bit_vector)
            requires
                s2 < 0x80u8,
                v == ((((s0 & 0x7Fu8) as u32) | (((s1 & 0x7Fu8) as u32) << 7u32))
                    | ((s2 as u32) << 14u32));
    } else if used == 4 {
        let s0 = s[0];
        let s1 = s[1];
        let s2 = s[2];
        let s3 = s[3];
        let v1 = v >> 7u32;
        let v2 = v1 >> 7u32;
        assert(v >= 0x80u32 && v1 >= 0x80u32 && v2 >= 0x80u32 && (v2 >> 7u32) == s3 as u32
            && (v / 128u32) == v1 && (v1 / 128u32) == v2 && (v2 / 128u32) == (v2 >> 7u32)
            && ((((v & 0x7Fu32) as u8) | 0x80u8) == s0)
            && ((((v1 & 0x7Fu32) as u8) | 0x80u8) == s1)
            && ((((v2 & 0x7Fu32) as u8) | 0x80u8) == s2)) by (bit_vector)
            requires
                s0 >= 0x80u8,
                s1 >= 0x80u8,
                s2 >= 0x80u8,
                s3 != 0u8,
                s3 < 0x80u8,
                v == (((((s0 & 0x7Fu8) as u32) | (((s1 & 0x7Fu8) as u32) << 7u32))
                    | (((s2 & 0x7Fu8) as u32) << 14u32))
                    | ((s3 as u32) << 21u32)),
                v1 == (v >> 7u32),
                v2 == (v1 >> 7u32);
        assert(spec_encode_varint_u32(v) =~= seq![s0, s1, s2, s3]);
        assert((((((0u32 | (((s0 & 0x7Fu8) as u32) << 0u32)) | (((s1 & 0x7Fu8) as u32) << 7u32))
            | (((s2 & 0x7Fu8) as u32) << 14u32))
            | (((s3 & 0x7Fu8) as u32) << 21u32)) == v)) by (bit_vector)
            requires
                s3 < 0x80u8,
                v == (((((s0 & 0x7Fu8) as u32) | (((s1 & 0x7Fu8) as u32) << 7u32))
                    | (((s2 & 0x7Fu8) as u32) << 14u32))
                    | ((s3 as u32) << 21u32));
    } else {
        let s0 = s[0];
        let s1 = s[1];
        let s2 = s[2];
        let s3 = s[3];
        let s4 = s[4];
        let v1 = v >> 7u32;
        let v2 = v1 >> 7u32;
        let v3 = v2 >> 7u32;
        assert(v >= 0x80u32 && v1 >= 0x80u32 && v2 >= 0x80u32 && v3 >= 0x80u32
            && (v3 >> 7u32) == s4 as u32
            && (v / 128u32) == v1 && (v1 / 128u32) == v2 && (v2 / 128u32) == v3
            && (v3 / 128u32) == (v3 >> 7u32)
            && ((((v & 0x7Fu32) as u8) | 0x80u8) == s0)
            && ((((v1 & 0x7Fu32) as u8) | 0x80u8) == s1)
            && ((((v2 & 0x7Fu32) as u8) | 0x80u8) == s2)
            && ((((v3 & 0x7Fu32) as u8) | 0x80u8) == s3)) by (bit_vector)
            requires
                s0 >= 0x80u8,
                s1 >= 0x80u8,
                s2 >= 0x80u8,
                s3 >= 0x80u8,
                0u8 < s4 && s4 < 0x10u8,
                v == ((((((s0 & 0x7Fu8) as u32) | (((s1 & 0x7Fu8) as u32) << 7u32))
                    | (((s2 & 0x7Fu8) as u32) << 14u32))
                    | (((s3 & 0x7Fu8) as u32) << 21u32))
                    | ((s4 as u32) << 28u32)),
                v1 == (v >> 7u32),
                v2 == (v1 >> 7u32),
                v3 == (v2 >> 7u32);
        assert(spec_encode_varint_u32(v) =~= seq![s0, s1, s2, s3, s4]);
        assert(((((((0u32 | (((s0 & 0x7Fu8) as u32) << 0u32)) | (((s1 & 0x7Fu8) as u32) << 7u32))
            | (((s2 & 0x7Fu8) as u32) << 14u32))
            | (((s3 & 0x7Fu8) as u32) << 21u32))
            | (((s4 & 0x7Fu8) as u32) << 28u32)) == v)) by (bit_vector)
            requires
                s4 < 0x10u8,
                v == ((((((s0 & 0x7Fu8) as u32) | (((s1 & 0x7Fu8) as u32) << 7u32))
                    | (((s2 & 0x7Fu8) as u32) << 14u32))
                    | (((s3 & 0x7Fu8) as u32) << 21u32))
                    | ((s4 as u32) << 28u32));
    }
}

/// Decode a canonical unsigned LEB128 varint from `slice`, returning `(value, bytes_consumed)`.
/// Rejects truncated inputs, `u32` overflow (5th byte >= 0x10), and non-canonical trailing `0x00`.
#[inline]
pub fn decode_varint_u32(slice: &[u8]) -> (res: Result<(u32, usize), &'static str>)
    ensures
        res matches Ok((v, used)) ==> (
            1 <= used <= 5
            && used <= slice@.len()
            && slice@.subrange(0, used as int) =~= spec_encode_varint_u32(v)
            && spec_decode_varint_u32(slice@) == Some((v, used as nat))
            && (v == 0u32 <==> (slice@[0] == 0u8 && used == 1))
        ),
        res is Err ==> spec_decode_varint_u32(slice@) is None,
{
    if slice.is_empty() {
        return Err("truncated utf8 varint length");
    }
    let b0 = slice[0];
    if b0 < 0x80 {
        let v = b0 as u32;
        proof {
            lemma_decode_varint_step_canon(slice@, 1, v);
            assert((0u32 | (((b0 & 0x7Fu8) as u32) << 0u32)) == v) by (bit_vector)
                requires b0 < 0x80u8, v == b0 as u32;
        }
        return Ok((v, 1));
    }
    let mut v = (b0 & 0x7F) as u32;
    let mut shift: u32 = 7;
    let mut pos: usize = 1;
    proof {
        assert((0u32 | (((b0 & 0x7Fu8) as u32) << 0u32)) == v) by (bit_vector)
            requires v == (b0 & 0x7Fu8) as u32;
    }
    loop
        invariant
            1 <= pos <= 4,
            shift == (pos * 7) as u32,
            forall|k: int| 0 <= k < pos ==> slice@[k] >= 0x80u8,
            spec_decode_varint_u32(slice@) == spec_decode_varint_u32_step(slice@, pos as int, v, shift),
            pos == 1 ==> v == ((slice@[0] & 0x7Fu8) as u32),
            pos == 2 ==> v == (((slice@[0] & 0x7Fu8) as u32) | (((slice@[1] & 0x7Fu8) as u32) << 7u32)),
            pos == 3 ==> v == ((((slice@[0] & 0x7Fu8) as u32) | (((slice@[1] & 0x7Fu8) as u32) << 7u32))
                | (((slice@[2] & 0x7Fu8) as u32) << 14u32)),
            pos == 4 ==> v == (((((slice@[0] & 0x7Fu8) as u32) | (((slice@[1] & 0x7Fu8) as u32) << 7u32))
                | (((slice@[2] & 0x7Fu8) as u32) << 14u32))
                | (((slice@[3] & 0x7Fu8) as u32) << 21u32)),
        decreases 5 - pos,
    {
        if pos >= slice.len() {
            return Err("truncated utf8 varint length");
        }
        let bx = slice[pos];
        if shift >= 28 && bx >= 0x10 {
            return Err("utf8 varint length overflows u32");
        }
        if bx == 0 {
            return Err("non-canonical utf8 varint length");
        }
        let next_v = v | (((bx & 0x7F) as u32) << shift);
        let next_pos = pos + 1;
        if bx < 0x80 {
            proof {
                assert((bx & 0x7Fu8) == bx) by (bit_vector)
                    requires bx < 0x80u8;
                lemma_decode_varint_step_canon(slice@, next_pos as nat, next_v);
                assert(spec_encode_varint_u32(0u32).len() == 1);
                assert(next_v != 0u32);
            }
            return Ok((next_v, next_pos));
        }
        v = next_v;
        pos = next_pos;
        shift = shift + 7;
    }
}

/// Decode `rows` LEB128 varint lengths from `payload`, rebasing each offset by `base` and
/// appending to `offsets`. Returns the offset within `payload` where UTF-8 data bytes begin.
pub fn decode_utf8_varint_offsets_i32_into(
    payload: &[u8],
    rows: usize,
    base: i32,
    offsets: &mut Vec<i32>,
) -> (res: Result<usize, String>)
    ensures
        res matches Ok(data_start) ==> (
            0 <= base
            && data_start <= payload@.len()
            && final(offsets)@.len() == old(offsets)@.len() + rows
            && final(offsets)@.subrange(0, old(offsets)@.len() as int) =~= old(offsets)@
            && (rows == 0 ==> data_start == 0)
            && (forall|k: int|
                old(offsets)@.len() <= k < final(offsets)@.len() ==> #[trigger] final(offsets)@[k] >= base)
            && (forall|a: int, b: int|
                old(offsets)@.len() <= a <= b < final(offsets)@.len() ==> (
                    #[trigger] final(offsets)@[a] <= #[trigger] final(offsets)@[b]
                ))
            && (final(offsets)@.len() > old(offsets)@.len() ==> (
                final(offsets)@[final(offsets)@.len() - 1] >= base
                && (final(offsets)@[final(offsets)@.len() - 1] - base) as int <= payload@.len() - data_start
            ))
            && (rows > 0 && old(offsets)@.len() > 0 && old(offsets)@[old(offsets)@.len() - 1] == base
                ==> final(offsets)@[old(offsets)@.len() as int - 1] <= final(offsets)@[old(offsets)@.len() as int])
        ),
{
    if base < 0 {
        return Err("negative base offset".to_string());
    }
    if rows >= usize::MAX || rows > payload.len() {
        return Err("truncated utf8 varint lengths".to_string());
    }
    let ghost orig_len = offsets@.len();
    let mut pos: usize = 0;
    let mut acc: i32 = base;
    let mut r: usize = 0;
    while r < rows
        invariant
            0 <= r <= rows <= payload@.len(),
            pos <= payload@.len(),
            0 <= base <= acc <= i32::MAX,
            offsets@.len() == orig_len + r,
            offsets@.subrange(0, orig_len as int) =~= old(offsets)@,
            r == 0 ==> (acc == base && pos == 0),
            r > 0 ==> offsets@[offsets@.len() - 1] == acc,
            forall|k: int| orig_len <= k < offsets@.len() ==> #[trigger] offsets@[k] >= base,
            forall|a: int, b: int|
                orig_len <= a <= b < offsets@.len() ==> #[trigger] offsets@[a] <= #[trigger] offsets@[b],
            r > 0 && orig_len > 0 && old(offsets)@[orig_len - 1] == base ==>
                offsets@[orig_len - 1] <= offsets@[orig_len as int],
        decreases rows - r,
    {
        if pos >= payload.len() {
            return Err("truncated utf8 varint lengths".to_string());
        }
        let (len, used) = match decode_varint_u32(slice_subrange(payload, pos, payload.len())) {
            Ok(v) => v,
            Err(msg) => return Err(msg.to_string()),
        };
        pos = pos + used;
        let len_i32 = match i32::try_from(len) {
            Ok(v) => v,
            Err(_) => return Err("utf8 string length exceeds i32::MAX".to_string()),
        };
        acc = match acc.checked_add(len_i32) {
            Some(v) => v,
            None => return Err("utf8 offset overflow".to_string()),
        };
        offsets.push(acc);
        proof {
            if r > 0 {
                assert forall|a: int, b: int| orig_len <= a <= b < offsets@.len()
                    implies #[trigger] offsets@[a] <= #[trigger] offsets@[b] by {
                    if b == orig_len + r && a < orig_len + r {
                        assert(offsets@[a] <= offsets@[orig_len + r - 1]);
                    }
                };
            }
        }
        r += 1;
    }
    let total_bytes = (acc - base) as usize;
    if total_bytes > payload.len() - pos {
        return Err("utf8 varint payload truncated".to_string());
    }
    Ok(pos)
}

/// Decode `rows + 1` legacy little-endian `u32` offsets from `payload`, rebasing each
/// (after `offset[0] == 0`) by `base` and appending to `offsets`.
/// Returns the offset within `payload` where UTF-8 data bytes begin.
pub fn decode_utf8_legacy_offsets_i32_into(
    payload: &[u8],
    rows: usize,
    base: i32,
    offsets: &mut Vec<i32>,
) -> (res: Result<usize, String>)
    ensures
        res matches Ok(data_start) ==> (
            0 <= base
            && data_start <= payload@.len()
            && final(offsets)@.len() == old(offsets)@.len() + rows
            && final(offsets)@.subrange(0, old(offsets)@.len() as int) =~= old(offsets)@
            && (forall|k: int|
                old(offsets)@.len() <= k < final(offsets)@.len() ==> #[trigger] final(offsets)@[k] >= base)
            && (forall|a: int, b: int|
                old(offsets)@.len() <= a <= b < final(offsets)@.len() ==> (
                    #[trigger] final(offsets)@[a] <= #[trigger] final(offsets)@[b]
                ))
            && (final(offsets)@.len() > old(offsets)@.len() ==> (
                final(offsets)@[final(offsets)@.len() - 1] >= base
                && (final(offsets)@[final(offsets)@.len() - 1] - base) as int <= payload@.len() - data_start
            ))
            && (rows > 0 && old(offsets)@.len() > 0 && old(offsets)@[old(offsets)@.len() - 1] == base
                ==> final(offsets)@[old(offsets)@.len() as int - 1] <= final(offsets)@[old(offsets)@.len() as int])
        ),
{
    if base < 0 {
        return Err("negative base offset".to_string());
    }
    if rows > (usize::MAX / 4) - 1 {
        return Err("utf8 legacy offset table length overflow".to_string());
    }
    let off_bytes_len = (rows + 1) * 4;
    if payload.len() < off_bytes_len {
        return Err("truncated utf8 legacy offsets".to_string());
    }
    let first = read_u32_le(payload, 0);
    if first != 0 {
        return Err("non-zero initial utf8 legacy offset".to_string());
    }
    let ghost orig_len = offsets@.len();
    let mut prev_rel: i32 = 0;
    let mut i: usize = 0;
    while i < rows
        invariant
            0 <= i <= rows,
            off_bytes_len == (rows + 1) * 4,
            off_bytes_len <= payload@.len(),
            0 <= base,
            0 <= prev_rel,
            offsets@.len() == orig_len + i,
            offsets@.subrange(0, orig_len as int) =~= old(offsets)@,
            i > 0 ==> offsets@[offsets@.len() - 1] == base + prev_rel,
            forall|k: int| orig_len <= k < offsets@.len() ==> #[trigger] offsets@[k] >= base,
            forall|a: int, b: int|
                orig_len <= a <= b < offsets@.len() ==> #[trigger] offsets@[a] <= #[trigger] offsets@[b],
            i > 0 && orig_len > 0 && old(offsets)@[orig_len - 1] == base ==>
                offsets@[orig_len - 1] <= offsets@[orig_len as int],
        decreases rows - i,
    {
        let off = 4 + i * 4;
        let rel_u32 = read_u32_le(payload, off);
        let rel = match i32::try_from(rel_u32) {
            Ok(v) => v,
            Err(_) => return Err("utf8 legacy offset exceeds i32::MAX".to_string()),
        };
        if rel < prev_rel {
            return Err("non-monotonic utf8 legacy offsets".to_string());
        }
        let abs_off = match base.checked_add(rel) {
            Some(v) => v,
            None => return Err("utf8 legacy offset overflow".to_string()),
        };
        offsets.push(abs_off);
        proof {
            if i > 0 {
                assert forall|a: int, b: int| orig_len <= a <= b < offsets@.len()
                    implies #[trigger] offsets@[a] <= #[trigger] offsets@[b] by {
                    if b == orig_len + i && a < orig_len + i {
                        assert(offsets@[a] <= offsets@[orig_len + i - 1]);
                    }
                };
            }
        }
        prev_rel = rel;
        i += 1;
    }
    if (prev_rel as usize) > payload.len() - off_bytes_len {
        return Err("utf8 legacy payload truncated".to_string());
    }
    Ok(off_bytes_len)
}

/// Standalone varint offset decoder returning `(offsets, data_start)` where `offsets.len() == rows + 1`.
pub fn decode_utf8_varint_offsets(
    payload: &[u8],
    rows: usize,
) -> (res: Result<(Vec<i32>, usize), String>)
    ensures
        res matches Ok((offsets, data_start)) ==> (
            offsets@.len() == rows + 1
            && offsets@[0] == 0i32
            && data_start <= payload@.len()
            && offsets@[rows as int] >= 0i32
            && (offsets@[rows as int] as int) <= payload@.len() - data_start
            && (forall|i: int| 0 <= i < rows ==> 0i32 <= #[trigger] offsets@[i] && offsets@[i] <= offsets@[i + 1])
        ),
{
    if rows >= usize::MAX || rows > payload.len() {
        return Err("truncated utf8 varint lengths".to_string());
    }
    let mut offsets = Vec::with_capacity(rows + 1);
    offsets.push(0);
    let data_start = decode_utf8_varint_offsets_i32_into(payload, rows, 0, &mut offsets)?;
    proof {
        assert(offsets@.subrange(0, 1)[0] == 0i32);
        assert(offsets@[0] == offsets@.subrange(0, 1)[0]);
        assert forall|i: int| 0 <= i < rows implies 0i32 <= #[trigger] offsets@[i] && offsets@[i] <= offsets@[i + 1] by {
            let _ = offsets@[i + 1];
        };
    }
    Ok((offsets, data_start))
}

/// Standalone legacy `u32` offset decoder returning `(offsets, data_start)` where `offsets.len() == rows + 1`.
pub fn decode_utf8_legacy_offsets(
    payload: &[u8],
    rows: usize,
) -> (res: Result<(Vec<i32>, usize), String>)
    ensures
        res matches Ok((offsets, data_start)) ==> (
            offsets@.len() == rows + 1
            && offsets@[0] == 0i32
            && data_start <= payload@.len()
            && offsets@[rows as int] >= 0i32
            && (offsets@[rows as int] as int) <= payload@.len() - data_start
            && (forall|i: int| 0 <= i < rows ==> 0i32 <= #[trigger] offsets@[i] && offsets@[i] <= offsets@[i + 1])
        ),
{
    if rows > (usize::MAX / 4) - 1 {
        return Err("utf8 legacy offset table length overflow".to_string());
    }
    let off_bytes_len = (rows + 1) * 4;
    if payload.len() < off_bytes_len {
        return Err("truncated utf8 legacy offsets".to_string());
    }
    let mut offsets = Vec::with_capacity(rows + 1);
    offsets.push(0);
    let data_start = decode_utf8_legacy_offsets_i32_into(payload, rows, 0, &mut offsets)?;
    proof {
        assert(offsets@.subrange(0, 1)[0] == 0i32);
        assert(offsets@[0] == offsets@.subrange(0, 1)[0]);
        assert forall|i: int| 0 <= i < rows implies 0i32 <= #[trigger] offsets@[i] && offsets@[i] <= offsets@[i + 1] by {
            let _ = offsets@[i + 1];
        };
    }
    Ok((offsets, data_start))
}

pub open spec fn spec_decode_varint_u32_prefix(payload: Seq<u8>, k: nat) -> Option<(Seq<u32>, u32, nat)>
    decreases k,
{
    if k == 0 {
        Some((seq![], 0u32, 0nat))
    } else {
        match spec_decode_varint_u32_prefix(payload, (k - 1) as nat) {
            None => None,
            Some((lens, acc, pos)) => {
                if pos >= payload.len() {
                    None
                } else {
                    match spec_decode_varint_u32(payload.subrange(pos as int, payload.len() as int)) {
                        None => None,
                        Some((len, used)) => {
                            if (acc as int) + (len as int) > u32::MAX as int {
                                None
                            } else {
                                Some((lens.push(len), (acc + len) as u32, pos + used))
                            }
                        }
                    }
                }
            }
        }
    }
}

pub open spec fn spec_nonempty_indices_prefix(lens: Seq<u32>) -> Seq<u16>
    decreases lens.len(),
{
    if lens.len() == 0 {
        seq![]
    } else {
        let rest = spec_nonempty_indices_prefix(lens.drop_last());
        if lens.last() != 0u32 {
            rest.push((lens.len() - 1) as u16)
        } else {
            rest
        }
    }
}

pub open spec fn spec_nonempty_indices_from_offsets(offsets: Seq<u32>, rows: nat) -> Seq<u16>
    decreases rows,
{
    if rows == 0 {
        seq![]
    } else {
        let r = (rows - 1) as nat;
        let rest = spec_nonempty_indices_from_offsets(offsets, r);
        if offsets[r as int] < offsets[r as int + 1] {
            rest.push(r as u16)
        } else {
            rest
        }
    }
}

/// Decode `rows` LEB128 varint lengths into reusable `offsets: &mut Vec<u32>`.
/// Returns the byte offset within `payload` where UTF-8 data bytes begin.
pub fn decode_utf8_varint_offsets_u32_into(
    payload: &[u8],
    rows: usize,
    offsets: &mut Vec<u32>,
) -> (res: Result<usize, String>)
    ensures
        res matches Ok(data_start) ==> (
            final(offsets)@.len() == rows + 1
            && final(offsets)@[0] == 0u32
            && data_start <= payload@.len()
            && (final(offsets)@[rows as int] as int) <= payload@.len() - data_start
            && (forall|i: int| 0 <= i < rows ==> #[trigger] final(offsets)@[i] <= final(offsets)@[i + 1])
            && (spec_decode_varint_u32_prefix(payload@, rows as nat) matches Some((lens, total, ds)) && (
                lens.len() == rows
                && data_start as nat == ds
                && final(offsets)@[rows as int] == total
                && (forall|i: int| 0 <= i < rows ==> #[trigger] (final(offsets)@[i + 1] - final(offsets)@[i]) == lens[i] as int)
            ))
        ),
        res is Err ==> (
            rows >= usize::MAX
            || rows > payload@.len()
            || match spec_decode_varint_u32_prefix(payload@, rows as nat) {
                None => true,
                Some((_, total, ds)) => (total as int) > payload@.len() - ds,
            }
        ),
{
    if rows >= usize::MAX || rows > payload.len() {
        return Err("truncated utf8 varint lengths".to_string());
    }
    offsets.clear();
    offsets.reserve(rows + 1);
    let mut pos: usize = 0;
    let mut acc: u32 = 0;
    offsets.push(0);
    let ghost mut lens: Seq<u32> = seq![];
    let mut r: usize = 0;
    while r < rows
        invariant
            0 <= r <= rows <= payload@.len(),
            pos <= payload@.len(),
            offsets@.len() == r + 1,
            offsets@[0] == 0u32,
            offsets@[r as int] == acc,
            lens.len() == r,
            spec_decode_varint_u32_prefix(payload@, r as nat) == Some((lens, acc, pos as nat)),
            forall|i: int| 0 <= i < r ==> #[trigger] offsets@[i] <= offsets@[i + 1],
            forall|i: int| 0 <= i < r ==> #[trigger] (offsets@[i + 1] - offsets@[i]) == lens[i] as int,
        decreases rows - r,
    {
        if pos >= payload.len() {
            proof {
                assert(spec_decode_varint_u32_prefix(payload@, (r + 1) as nat) is None);
                lemma_varint_prefix_none_monotonic(payload@, (r + 1) as nat, rows as nat);
            }
            return Err("truncated utf8 varint lengths".to_string());
        }
        let (len, used) = match decode_varint_u32(slice_subrange(payload, pos, payload.len())) {
            Ok(v) => v,
            Err(msg) => {
                proof {
                    assert(spec_decode_varint_u32_prefix(payload@, (r + 1) as nat) is None);
                    lemma_varint_prefix_none_monotonic(payload@, (r + 1) as nat, rows as nat);
                }
                return Err(msg.to_string());
            }
        };
        pos = pos + used;
        acc = match acc.checked_add(len) {
            Some(v) => v,
            None => {
                proof {
                    assert(spec_decode_varint_u32_prefix(payload@, (r + 1) as nat) is None);
                    lemma_varint_prefix_none_monotonic(payload@, (r + 1) as nat, rows as nat);
                }
                return Err("utf8 u32 offset overflow".to_string());
            }
        };
        offsets.push(acc);
        proof {
            lens = lens.push(len);
        }
        r += 1;
    }
    if (acc as usize) > payload.len() - pos {
        return Err("utf8 varint payload truncated".to_string());
    }
    Ok(pos)
}

proof fn lemma_varint_prefix_none_monotonic(payload: Seq<u8>, k: nat, rows: nat)
    requires
        k <= rows,
        spec_decode_varint_u32_prefix(payload, k) is None,
    ensures
        spec_decode_varint_u32_prefix(payload, rows) is None,
    decreases rows - k,
{
    if k < rows {
        lemma_varint_prefix_none_monotonic(payload, k, (rows - 1) as nat);
    }
}

/// Decode `rows + 1` legacy little-endian `u32` offsets into reusable `offsets: &mut Vec<u32>`.
/// Returns the byte offset within `payload` where UTF-8 data bytes begin.
pub fn decode_utf8_legacy_offsets_u32_into(
    payload: &[u8],
    rows: usize,
    offsets: &mut Vec<u32>,
) -> (res: Result<usize, String>)
    ensures
        res matches Ok(data_start) ==> (
            final(offsets)@.len() == rows + 1
            && final(offsets)@[0] == 0u32
            && data_start <= payload@.len()
            && (final(offsets)@[rows as int] as int) <= payload@.len() - data_start
            && (forall|i: int| 0 <= i < rows ==> #[trigger] final(offsets)@[i] <= final(offsets)@[i + 1])
        ),
{
    if rows > (usize::MAX / 4) - 1 {
        return Err("utf8 legacy offset table length overflow".to_string());
    }
    let off_len = (rows + 1) * 4;
    if payload.len() < off_len {
        return Err("truncated utf8 legacy offsets".to_string());
    }
    let first = read_u32_le(payload, 0);
    if first != 0 {
        return Err("non-zero initial utf8 legacy offset".to_string());
    }
    offsets.clear();
    offsets.reserve(rows + 1);
    offsets.push(0);
    let mut prev: u32 = 0;
    let mut i: usize = 1;
    while i <= rows
        invariant
            1 <= i <= rows + 1,
            off_len == (rows + 1) * 4,
            off_len <= payload@.len(),
            offsets@.len() == i,
            offsets@[0] == 0u32,
            offsets@[i - 1] == prev,
            forall|k: int| 0 <= k < i - 1 ==> #[trigger] offsets@[k] <= offsets@[k + 1],
        decreases (rows + 1) - i,
    {
        let off = i * 4;
        let v = read_u32_le(payload, off);
        if v < prev {
            return Err("non-monotonic utf8 legacy offsets".to_string());
        }
        offsets.push(v);
        prev = v;
        i += 1;
    }
    if (prev as usize) > payload.len() - off_len {
        return Err("utf8 legacy payload truncated".to_string());
    }
    Ok(off_len)
}

/// Validate Arrow `OffsetBuffer` / `StringArray` invariants on `offsets` and `data_len`.
pub fn validate_utf8_offsets_i32(
    offsets: &[i32],
    rows: usize,
    data_len: usize,
) -> (res: Result<(), String>)
    ensures
        res is Ok <==> (
            offsets@.len() == rows + 1
            && offsets@[0] == 0i32
            && (forall|i: int| 0 <= i < rows ==> 0i32 <= #[trigger] offsets@[i] && offsets@[i] <= offsets@[i + 1])
            && (offsets@[rows as int] as int) <= data_len
        ),
{
    if offsets.is_empty() || offsets.len() - 1 != rows {
        return Err("invalid utf8 offset vector length".to_string());
    }
    if offsets[0] != 0 {
        return Err("non-zero initial utf8 offset".to_string());
    }
    let mut i: usize = 0;
    while i < rows
        invariant
            0 <= i <= rows,
            offsets@.len() == rows + 1,
            offsets@[0] == 0i32,
            forall|k: int| 0 <= k < i ==> 0i32 <= #[trigger] offsets@[k] && offsets@[k] <= offsets@[k + 1],
            offsets@[i as int] >= 0i32,
        decreases rows - i,
    {
        if offsets[i + 1] < offsets[i] {
            return Err("non-monotonic utf8 offsets".to_string());
        }
        i += 1;
    }
    if (offsets[rows] as usize) > data_len {
        return Err("utf8 end offset exceeds data length".to_string());
    }
    Ok(())
}

/// Pure-Rust UTF-8 validator with ASCII fast-path, proven equivalent to `vstd::utf8::valid_utf8`.
pub fn is_valid_utf8(bytes: &[u8]) -> (ok: bool)
    ensures
        ok <==> valid_utf8(bytes@),
{
    let n = bytes.len();
    let mut i: usize = 0;
    while i < n
        invariant
            0 <= i <= n == bytes@.len(),
            partial_valid_utf8(bytes@, i as int),
        decreases n - i,
    {
        let ghost i_entry = i;
        while i < n && bytes[i] < 0x80u8
            invariant
                i_entry <= i <= n == bytes@.len(),
                partial_valid_utf8(bytes@, i as int),
            decreases n - i,
        {
            proof {
                let b0 = bytes@[i as int];
                let tail = bytes@.subrange(i as int, n as int);
                assert(tail[0] == b0);
                assert(is_leading_byte_width_1(b0));
                assert(valid_first_scalar(tail));
                partial_valid_utf8_extend(bytes@, i as int);
            }
            i += 1;
        }
        if i < n {
            let b0 = bytes[i];
            let ghost tail = bytes@.subrange(i as int, n as int);
            if b0 <= 0xDFu8 {
                if b0 < 0xC2u8 || n - i < 2 {
                    proof {
                        assert(!valid_first_scalar(tail)) by {
                            if b0 < 0xC0u8 {
                                assert(!is_leading_byte_width_1(b0) && !is_leading_byte_width_2(b0)
                                    && !is_leading_byte_width_3(b0) && !is_leading_byte_width_4(b0));
                            } else if n - i < 2 {
                                assert(tail.len() < 2);
                            } else {
                                let b1 = bytes@[i + 1];
                                if 0x80u8 <= b1 && b1 <= 0xBFu8 {
                                    assert((((((b0 & 0x1Fu8) as u32) << 6u32)
                                        | ((b1 & 0x3Fu8) as u32)) < 0x80u32)) by (bit_vector)
                                        requires 0xC0u8 <= b0 && b0 < 0xC2u8 && 0x80u8 <= b1 && b1 <= 0xBFu8;
                                } else {
                                    assert(!is_continuation_byte(b1));
                                }
                            }
                        };
                        assert(!valid_utf8(tail)) by {
                            reveal_with_fuel(valid_utf8, 2);
                        };
                        partial_valid_partial_invalid_utf8(bytes@, i as int);
                    }
                    return false;
                }
                let b1 = bytes[i + 1];
                if b1 < 0x80u8 || b1 > 0xBFu8 {
                    proof {
                        assert(!valid_first_scalar(tail));
                        assert(!valid_utf8(tail)) by { reveal_with_fuel(valid_utf8, 2); };
                        partial_valid_partial_invalid_utf8(bytes@, i as int);
                    }
                    return false;
                }
                proof {
                    assert(is_leading_byte_width_2(b0));
                    assert(is_continuation_byte(b1));
                    assert(tail[0] == b0 && tail[1] == b1);
                    let cp = (((b0 & 0x1Fu8) as u32) << 6u32) | ((b1 & 0x3Fu8) as u32);
                    assert(0x80u32 <= cp && cp <= 0x7FFu32) by (bit_vector)
                        requires
                            0xC2u8 <= b0 && b0 <= 0xDFu8,
                            0x80u8 <= b1 && b1 <= 0xBFu8,
                            cp == ((((b0 & 0x1Fu8) as u32) << 6u32) | ((b1 & 0x3Fu8) as u32));
                    assert(valid_first_scalar(tail));
                    partial_valid_utf8_extend(bytes@, i as int);
                }
                i += 2;
            } else if b0 <= 0xEFu8 {
                if n - i < 3 {
                    proof {
                        assert(!valid_first_scalar(tail));
                        assert(!valid_utf8(tail)) by { reveal_with_fuel(valid_utf8, 2); };
                        partial_valid_partial_invalid_utf8(bytes@, i as int);
                    }
                    return false;
                }
                let b1 = bytes[i + 1];
                let b2 = bytes[i + 2];
                if b1 < 0x80u8 || b1 > 0xBFu8 || b2 < 0x80u8 || b2 > 0xBFu8 {
                    proof {
                        assert(!valid_first_scalar(tail));
                        assert(!valid_utf8(tail)) by { reveal_with_fuel(valid_utf8, 2); };
                        partial_valid_partial_invalid_utf8(bytes@, i as int);
                    }
                    return false;
                }
                let cp = (((b0 & 0x0Fu8) as u32) << 12u32)
                    | (((b1 & 0x3Fu8) as u32) << 6u32)
                    | ((b2 & 0x3Fu8) as u32);
                if cp < 0x800u32 || (0xD800u32 <= cp && cp <= 0xDFFFu32) {
                    proof {
                        assert(is_leading_byte_width_3(b0));
                        assert(tail[0] == b0 && tail[1] == b1 && tail[2] == b2);
                        assert(!valid_first_scalar(tail));
                        assert(!valid_utf8(tail)) by { reveal_with_fuel(valid_utf8, 2); };
                        partial_valid_partial_invalid_utf8(bytes@, i as int);
                    }
                    return false;
                }
                proof {
                    assert(is_leading_byte_width_3(b0));
                    assert(is_continuation_byte(b1) && is_continuation_byte(b2));
                    assert(tail[0] == b0 && tail[1] == b1 && tail[2] == b2);
                    assert(valid_first_scalar(tail));
                    partial_valid_utf8_extend(bytes@, i as int);
                }
                i += 3;
            } else if b0 <= 0xF7u8 {
                if n - i < 4 {
                    proof {
                        assert(!valid_first_scalar(tail));
                        assert(!valid_utf8(tail)) by { reveal_with_fuel(valid_utf8, 2); };
                        partial_valid_partial_invalid_utf8(bytes@, i as int);
                    }
                    return false;
                }
                let b1 = bytes[i + 1];
                let b2 = bytes[i + 2];
                let b3 = bytes[i + 3];
                if b1 < 0x80u8 || b1 > 0xBFu8 || b2 < 0x80u8 || b2 > 0xBFu8 || b3 < 0x80u8
                    || b3 > 0xBFu8
                {
                    proof {
                        assert(!valid_first_scalar(tail));
                        assert(!valid_utf8(tail)) by { reveal_with_fuel(valid_utf8, 2); };
                        partial_valid_partial_invalid_utf8(bytes@, i as int);
                    }
                    return false;
                }
                let cp = (((b0 & 0x07u8) as u32) << 18u32)
                    | (((b1 & 0x3Fu8) as u32) << 12u32)
                    | (((b2 & 0x3Fu8) as u32) << 6u32)
                    | ((b3 & 0x3Fu8) as u32);
                if cp < 0x10000u32 || cp > 0x10FFFFu32 {
                    proof {
                        assert(is_leading_byte_width_4(b0));
                        assert(tail[0] == b0 && tail[1] == b1 && tail[2] == b2 && tail[3] == b3);
                        assert(!valid_first_scalar(tail));
                        assert(!valid_utf8(tail)) by { reveal_with_fuel(valid_utf8, 2); };
                        partial_valid_partial_invalid_utf8(bytes@, i as int);
                    }
                    return false;
                }
                proof {
                    assert(is_leading_byte_width_4(b0));
                    assert(is_continuation_byte(b1) && is_continuation_byte(b2)
                        && is_continuation_byte(b3));
                    assert(tail[0] == b0 && tail[1] == b1 && tail[2] == b2 && tail[3] == b3);
                    assert(valid_first_scalar(tail));
                    partial_valid_utf8_extend(bytes@, i as int);
                }
                i += 4;
            } else {
                proof {
                    assert(!is_leading_byte_width_1(b0) && !is_leading_byte_width_2(b0)
                        && !is_leading_byte_width_3(b0) && !is_leading_byte_width_4(b0));
                    assert(!valid_first_scalar(tail));
                    assert(!valid_utf8(tail)) by { reveal_with_fuel(valid_utf8, 2); };
                    partial_valid_partial_invalid_utf8(bytes@, i as int);
                }
                return false;
            }
        }
    }
    proof {
        assert(partial_valid_utf8(bytes@, n as int));
        assert(bytes@[..n as int] =~= bytes@);
    }
    true
}

/// Validate that `data` is valid UTF-8 and every offset `offsets[k] - base` (`k in start_idx..offsets.len()`)
/// lies within `0..=data.len()` and lands on a UTF-8 char boundary.
pub fn validate_utf8_segments_i32(
    offsets: &[i32],
    start_idx: usize,
    base: i32,
    data: &[u8],
) -> (res: Result<(), String>)
    ensures
        res is Ok ==> (
            base >= 0
            && start_idx < offsets@.len()
            && valid_utf8(data@)
            && forall|k: int|
                start_idx <= k < offsets@.len() ==> (
                    0 <= (offsets@[k] - base) <= data@.len()
                    && is_char_boundary(data@, (offsets@[k] - base) as int)
                )
        ),
{
    if base < 0 || start_idx >= offsets.len() {
        return Err("invalid utf8 segment base or start index".to_string());
    }
    if !is_valid_utf8(data) {
        return Err("invalid utf8 data payload".to_string());
    }
    let mut k: usize = start_idx;
    while k < offsets.len()
        invariant
            start_idx <= k <= offsets@.len(),
            base >= 0,
            valid_utf8(data@),
            forall|j: int|
                start_idx <= j < k ==> (
                    0 <= (offsets@[j] - base) <= data@.len()
                    && is_char_boundary(data@, (offsets@[j] - base) as int)
                ),
        decreases offsets@.len() - k,
    {
        let off = offsets[k];
        if off < base {
            return Err("utf8 offset below base".to_string());
        }
        let rel = (off - base) as usize;
        if rel > data.len() {
            return Err("utf8 offset exceeds granule data".to_string());
        }
        if rel < data.len() && (data[rel] & 0xC0u8) == 0x80u8 {
            return Err("utf8 offset splits multi-byte character".to_string());
        }
        proof {
            if rel == 0 || rel == data@.len() {
                is_char_boundary_start_end_of_seq(data@);
            } else {
                let b = data@[rel as int];
                utf8_byte_ranges_bitwise(b);
                assert(!is_continuation_byte(b));
                is_char_boundary_iff_not_is_continuation_byte(data@, rel as int);
            }
        }
        k += 1;
    }
    Ok(())
}

/// Decompressed dictionary for `DictU16`-encoded string columns (`col_<n>.dict`).
#[derive(Debug)]
pub struct StringDictionary {
    offsets: Vec<u32>,
    bytes: Vec<u8>,
    empty_code: Option<u16>,
}

impl StringDictionary {
    pub closed spec fn well_formed(&self) -> bool {
        &&& 1 <= self.offsets@.len() <= 65_537
        &&& self.offsets@[0] == 0u32
        &&& forall|a: int, b: int|
            0 <= a <= b < self.offsets@.len() ==> #[trigger] self.offsets@[a] <= #[trigger] self.offsets@[b]
        &&& (self.offsets@[self.offsets@.len() - 1] as int) <= self.bytes@.len()
        &&& forall|i: int|
            0 <= i < self.offsets@.len() - 1 ==> valid_utf8(
                #[trigger] self.bytes@.subrange(
                    self.offsets@[i] as int,
                    self.offsets@[i + 1] as int,
                ),
            )
    }

    pub closed spec fn spec_len(&self) -> usize {
        (self.offsets@.len() - 1) as usize
    }

    pub fn from_decompressed(decompressed: &[u8]) -> (res: Result<Self, String>)
        ensures
            res matches Ok(d) ==> d.well_formed(),
    {
        if decompressed.len() < 4 {
            return Err("corrupt dict header".to_string());
        }
        let count_u32 = read_u32_le(decompressed, 0);
        let count = count_u32 as usize;
        if count > 65_536 {
            return Err("dict entry count exceeds u16 range".to_string());
        }
        let off_end = 4 + (count + 1) * 4;
        if decompressed.len() < off_end {
            return Err("corrupt dict offsets".to_string());
        }
        let mut offsets: Vec<u32> = Vec::with_capacity(count + 1);
        let mut prev: u32 = 0;
        let mut i: usize = 0;
        while i <= count
            invariant
                0 <= i <= count + 1,
                count <= 65_536,
                off_end == 4 + (count + 1) * 4,
                off_end <= decompressed@.len(),
                offsets@.len() == i,
                i == 0 ==> prev == 0u32,
                i > 0 ==> offsets@[0] == 0u32 && offsets@[i - 1] == prev,
                forall|a: int, b: int|
                    0 <= a <= b < i ==> #[trigger] offsets@[a] <= #[trigger] offsets@[b],
            decreases (count + 1) - i,
        {
            let v = read_u32_le(decompressed, 4 + i * 4);
            if i == 0 && v != 0 {
                return Err("corrupt dict initial offset".to_string());
            }
            if v < prev {
                return Err("non-monotonic dict offsets".to_string());
            }
            offsets.push(v);
            proof {
                if i > 0 {
                    assert forall|a: int, b: int| 0 <= a <= b < i + 1 implies #[trigger] offsets@[a] <= #[trigger] offsets@[b] by {
                        if b == i as int && a < i as int {
                            assert(offsets@[a] <= offsets@[i - 1]);
                        }
                    };
                }
            }
            prev = v;
            i += 1;
        }
        let payload_slice = slice_subrange(decompressed, off_end, decompressed.len());
        let mut bytes: Vec<u8> = Vec::with_capacity(payload_slice.len());
        bytes.extend_from_slice(payload_slice);
        if (prev as usize) > bytes.len() {
            return Err("dict offsets exceed payload length".to_string());
        }
        let mut j: usize = 0;
        let mut empty_code: Option<u16> = None;
        while j < count
            invariant
                0 <= j <= count <= 65_536,
                offsets@.len() == count + 1,
                offsets@[0] == 0u32,
                offsets@[count as int] == prev,
                (prev as usize) <= bytes@.len(),
                forall|a: int, b: int|
                    0 <= a <= b <= count ==> #[trigger] offsets@[a] <= #[trigger] offsets@[b],
                forall|k: int|
                    0 <= k < j ==> valid_utf8(
                        #[trigger] bytes@.subrange(offsets@[k] as int, offsets@[k + 1] as int),
                    ),
            decreases count - j,
        {
            let s = offsets[j] as usize;
            let e = offsets[j + 1] as usize;
            proof {
                let _ = offsets@[j as int];
                let _ = offsets@[j + 1];
                let _ = offsets@[count as int];
                assert(s <= e <= prev as usize <= bytes@.len());
            }
            let entry_slice = slice_subrange(bytes.as_slice(), s, e);
            if !is_valid_utf8(entry_slice) {
                return Err("invalid utf8 in dict entry".to_string());
            }
            if s == e && empty_code.is_none() {
                empty_code = Some(j as u16);
            }
            j += 1;
        }
        Ok(Self {
            offsets,
            bytes,
            empty_code,
        })
    }

    #[inline]
    pub fn empty_code(&self) -> Option<u16> {
        self.empty_code
    }

    #[inline]
    pub fn len(&self) -> (res: usize)
        requires
            self.well_formed(),
        ensures
            res == self.spec_len(),
            res <= 65_536,
    {
        self.offsets.len() - 1
    }

    #[inline]
    pub fn is_empty(&self) -> bool
        requires
            self.well_formed(),
    {
        self.len() == 0
    }

    #[inline]
    pub fn try_get_bytes(&self, code: u16) -> (res: Result<&[u8], String>)
        requires
            self.well_formed(),
        ensures
            res matches Ok(s) ==> ((code as usize) < self.spec_len() && valid_utf8(s@)),
            (code as usize) >= self.spec_len() ==> res is Err,
    {
        let idx = code as usize;
        if idx >= self.len() {
            return Err("dict code out of bounds".to_string());
        }
        let start = self.offsets[idx] as usize;
        let end = self.offsets[idx + 1] as usize;
        proof {
            let _ = self.offsets@[idx as int];
            let _ = self.offsets@[idx + 1];
            let _ = self.offsets@[self.offsets@.len() - 1];
            assert(start <= end <= (self.offsets@[self.offsets@.len() - 1] as int) <= self.bytes@.len());
        }
        Ok(slice_subrange(self.bytes.as_slice(), start, end))
    }

    #[inline]
    pub fn get_bytes(&self, code: u16) -> &[u8]
        requires
            self.well_formed(),
            (code as usize) < self.spec_len(),
    {
        let idx = code as usize;
        let start = self.offsets[idx] as usize;
        let end = self.offsets[idx + 1] as usize;
        proof {
            let _ = self.offsets@[idx as int];
            let _ = self.offsets@[idx + 1];
            let _ = self.offsets@[self.offsets@.len() - 1];
            assert(start <= end <= (self.offsets@[self.offsets@.len() - 1] as int) <= self.bytes@.len());
        }
        slice_subrange(self.bytes.as_slice(), start, end)
    }
}

/// Pure-Rust null bitmap accumulator across multiple read granules.
pub struct NullBitmapBuilder {
    total_rows: usize,
    bits: Option<Vec<u8>>,
}

impl NullBitmapBuilder {
    pub closed spec fn well_formed(&self) -> bool {
        self.bits matches Some(b) ==> b@.len() == spec_div_ceil_8(self.total_rows as nat)
    }

    pub closed spec fn spec_total_rows(&self) -> usize {
        self.total_rows
    }

    pub fn new(total_rows: usize) -> (res: Self)
        ensures
            res.well_formed(),
            res.spec_total_rows() == total_rows,
    {
        Self {
            total_rows,
            bits: None,
        }
    }

    #[inline]
    pub fn is_valid(&self, row: usize) -> bool
        requires
            self.well_formed(),
    {
        if row >= self.total_rows {
            return false;
        }
        match &self.bits {
            None => true,
            Some(b) => {
                proof {
                    assert((row >> 3usize) == row / 8usize) by (bit_vector);
                    assert(row / 8 < (self.total_rows + 7) / 8) by (nonlinear_arith)
                        requires row < self.total_rows;
                }
                bit_is_set(b.as_slice(), row)
            }
        }
    }

    #[inline]
    pub fn total_rows(&self) -> (res: usize)
        ensures
            res == self.spec_total_rows(),
    {
        self.total_rows
    }

    pub fn into_bits(self) -> Option<Vec<u8>> {
        self.bits
    }

    pub fn copy_null_bits(
        &mut self,
        src: &[u8],
        row_cursor: usize,
        rows: usize,
    ) -> (res: Result<(), String>)
        requires
            old(self).well_formed(),
        ensures
            final(self).well_formed(),
            final(self).spec_total_rows() == old(self).spec_total_rows(),
    {
        let end = match row_cursor.checked_add(rows) {
            Some(v) => v,
            None => return Err("null bitmap row cursor overflow".to_string()),
        };
        if end > self.total_rows {
            return Err("null bitmap row cursor exceeds total_rows".to_string());
        }
        if self.bits.is_none() {
            let mut v: Vec<u8> = Vec::new();
            v.resize(div_ceil_8(self.total_rows), 0xFFu8);
            self.bits = Some(v);
        }
        let mut buf = self.bits.take().unwrap();
        let res = copy_bits(src, buf.as_mut_slice(), row_cursor, rows);
        self.bits = Some(buf);
        res
    }
}

pub fn copy_bits(
    src: &[u8],
    dst: &mut [u8],
    dst_bit_offset: usize,
    count: usize,
) -> (res: Result<(), String>)
    ensures
        final(dst)@.len() == old(dst)@.len(),
        res is Ok ==> (
            src@.len() >= spec_div_ceil_8(count as nat)
            && dst_bit_offset + count <= usize::MAX
            && old(dst)@.len() >= spec_div_ceil_8((dst_bit_offset + count) as nat)
        ),
{
    let src_need = div_ceil_8(count);
    if src.len() < src_need {
        return Err("truncated source bitmap in copy_bits".to_string());
    }
    let end_bit = match dst_bit_offset.checked_add(count) {
        Some(v) => v,
        None => return Err("destination bit offset overflow in copy_bits".to_string()),
    };
    let dst_need = div_ceil_8(end_bit);
    if dst.len() < dst_need {
        return Err("destination bitmap too small in copy_bits".to_string());
    }
    if count == 0 {
        return Ok(());
    }
    if dst_bit_offset % 8 == 0 {
        let byte_off = dst_bit_offset / 8;
        let full_bytes = count / 8;
        let rem = count % 8;
        proof {
            assert(byte_off * 8 == dst_bit_offset);
            assert(byte_off + full_bytes <= dst@.len()) by (nonlinear_arith)
                requires
                    dst_bit_offset == byte_off * 8,
                    end_bit == dst_bit_offset + count,
                    full_bytes == count / 8,
                    dst_need == (end_bit + 7) / 8,
                    dst@.len() >= dst_need;
            assert(full_bytes <= src@.len()) by (nonlinear_arith)
                requires
                    full_bytes == count / 8,
                    src_need == (count + 7) / 8,
                    src@.len() >= src_need;
        }
        let mut i: usize = 0;
        while i < full_bytes
            invariant
                0 <= i <= full_bytes,
                dst@.len() == old(dst)@.len(),
                byte_off + full_bytes <= dst@.len() <= usize::MAX,
                full_bytes <= src@.len(),
            decreases full_bytes - i,
        {
            dst[byte_off + i] = src[i];
            i += 1;
        }
        if rem > 0 {
            proof {
                assert(byte_off + full_bytes < dst@.len()) by (nonlinear_arith)
                    requires
                        dst_bit_offset == byte_off * 8,
                        end_bit == dst_bit_offset + count,
                        full_bytes == count / 8,
                        rem == count % 8,
                        rem > 0,
                        dst_need == (end_bit + 7) / 8,
                        dst@.len() >= dst_need;
                assert(full_bytes < src@.len()) by (nonlinear_arith)
                    requires
                        full_bytes == count / 8,
                        rem == count % 8,
                        rem > 0,
                        src_need == (count + 7) / 8,
                        src@.len() >= src_need;
                assert((1u8 << (rem as u8)) >= 1u8) by (bit_vector)
                    requires 0 < rem && rem < 8;
            }
            let mask = (1u8 << (rem as u8)) - 1u8;
            let cur_dst = dst[byte_off + full_bytes];
            let src_b = src[full_bytes];
            dst[byte_off + full_bytes] = (cur_dst & !mask) | (src_b & mask);
        }
    } else {
        let mut i: usize = 0;
        while i < count
            invariant
                0 <= i <= count,
                dst@.len() == old(dst)@.len(),
                src@.len() >= src_need,
                src_need == (count + 7) / 8,
                end_bit == dst_bit_offset + count,
                dst@.len() >= dst_need,
                dst_need == (end_bit + 7) / 8,
            decreases count - i,
        {
            let si = i >> 3;
            let sbit = (i & 7) as u8;
            let d = dst_bit_offset + i;
            let di = d >> 3;
            let dbit = (d & 7) as u8;
            proof {
                assert((i >> 3usize) == i / 8usize && (i & 7usize) == i % 8usize) by (bit_vector);
                assert((d >> 3usize) == d / 8usize && (d & 7usize) == d % 8usize) by (bit_vector);
                assert(((i as u64) & 7u64) < 8u64 && ((d as u64) & 7u64) < 8u64) by (bit_vector);
                assert(si < src@.len()) by (nonlinear_arith)
                    requires
                        i < count,
                        si == i / 8,
                        src_need == (count + 7) / 8,
                        src@.len() >= src_need;
                assert(di < dst@.len()) by (nonlinear_arith)
                    requires
                        i < count,
                        d == dst_bit_offset + i,
                        end_bit == dst_bit_offset + count,
                        di == d / 8,
                        dst_need == (end_bit + 7) / 8,
                        dst@.len() >= dst_need;
            }
            let bit = (src[si] >> sbit) & 1u8;
            let cur = dst[di];
            if bit != 0 {
                dst[di] = cur | (1u8 << dbit);
            } else {
                dst[di] = cur & !(1u8 << dbit);
            }
            i += 1;
        }
    }
    Ok(())
}

pub fn parse_nulls<'a>(
    granule_slice: &'a [u8],
    rows: usize,
    builder: &mut NullBitmapBuilder,
    row_cursor: usize,
) -> (res: Result<&'a [u8], String>)
    requires
        old(builder).well_formed(),
    ensures
        final(builder).well_formed(),
        final(builder).spec_total_rows() == old(builder).spec_total_rows(),
        res matches Ok(rem) ==> (
            granule_slice@.len() >= 1
            && rem@.len() <= granule_slice@.len() - 1
        ),
{
    if granule_slice.is_empty() {
        return Err("empty granule slice".to_string());
    }
    let end = match row_cursor.checked_add(rows) {
        Some(v) => v,
        None => return Err("null bitmap row cursor overflow".to_string()),
    };
    if end > builder.total_rows() {
        return Err("null bitmap row cursor exceeds total_rows".to_string());
    }
    let has_nulls = (granule_slice[0] & 1u8) != 0u8;
    if !has_nulls {
        Ok(slice_subrange(granule_slice, 1, granule_slice.len()))
    } else {
        let bm_len = div_ceil_8(rows);
        if granule_slice.len() - 1 < bm_len {
            return Err("truncated granule null bitmap".to_string());
        }
        let src_bm = slice_subrange(granule_slice, 1, 1 + bm_len);
        builder.copy_null_bits(src_bm, row_cursor, rows)?;
        Ok(slice_subrange(granule_slice, 1 + bm_len, granule_slice.len()))
    }
}

// =========================================================================
// R4.2a: Fast-Path scan_nonempty_varint Equivalence & Totality
// =========================================================================

/// Fast-path scan for `Utf8Plain` non-empty rows (`col <> ''`) without decoding
/// `utf8_offsets`: returns `true` if the granule is null-free + varint-encoded
/// and all non-empty row indices have been pushed into `out`.
pub fn scan_nonempty_varint(slice: &[u8], rows: usize, out: &mut Vec<u16>) -> (ok: bool)
    ensures
        !ok ==> final(out)@ =~= old(out)@,
        ok ==> (
            slice@.len() >= 1
            && rows <= 65_536
            && old(out)@.len() <= usize::MAX - rows
            && (slice@[0] & 1u8) == 0u8
            && (slice@[0] & 2u8) != 0u8
            && rows <= slice@.len() - 1
            && (spec_decode_varint_u32_prefix(slice@.subrange(1, slice@.len() as int), rows as nat) matches Some((lens, total, ds)) && (
                lens.len() == rows
                && (total as int) <= (slice@.len() - 1) - ds
                && (forall|r: int| 0 <= r < rows ==> #[trigger] lens[r] <= i32::MAX as u32)
                && final(out)@ =~= old(out)@ + spec_nonempty_indices_prefix(lens)
            ))
        ),
{
    if slice.is_empty() || rows > 65_536 {
        return false;
    }
    if out.len() > usize::MAX - rows {
        return false;
    }
    let flags = slice[0];
    if (flags & 1u8) != 0u8 || (flags & 2u8) == 0u8 {
        return false;
    }
    let payload = slice_subrange(slice, 1, slice.len());
    if rows > payload.len() {
        return false;
    }
    let start_len = out.len();
    let mut pos: usize = 0;
    let mut total_bytes: u32 = 0;
    let ghost mut lens: Seq<u32> = seq![];
    let mut r: usize = 0;
    while r < rows
        invariant
            0 <= r <= rows <= 65_536,
            rows <= payload@.len(),
            pos <= payload@.len(),
            start_len == old(out)@.len(),
            start_len <= usize::MAX - rows,
            out@.len() <= start_len + r,
            out@.subrange(0, start_len as int) =~= old(out)@,
            lens.len() == r,
            spec_decode_varint_u32_prefix(payload@, r as nat) == Some((lens, total_bytes, pos as nat)),
            forall|k: int| 0 <= k < r ==> #[trigger] lens[k] <= i32::MAX as u32,
            out@ =~= old(out)@ + spec_nonempty_indices_prefix(lens),
        decreases rows - r,
    {
        if pos >= payload.len() {
            out.truncate(start_len);
            return false;
        }
        let b0 = payload[pos];
        let (len, used) = if b0 < 0x80u8 {
            let v = b0 as u32;
            proof {
                let sub = payload@.subrange(pos as int, payload@.len() as int);
                assert(sub[0] == b0);
                lemma_decode_varint_step_canon(sub, 1, v);
            }
            (v, 1usize)
        } else {
            match decode_varint_u32(slice_subrange(payload, pos, payload.len())) {
                Ok(vu) => vu,
                Err(_) => {
                    out.truncate(start_len);
                    return false;
                }
            }
        };
        pos = pos + used;
        if len > i32::MAX as u32 {
            out.truncate(start_len);
            return false;
        }
        total_bytes = match total_bytes.checked_add(len) {
            Some(v) => v,
            None => {
                out.truncate(start_len);
                return false;
            }
        };
        let ghost prev_lens = lens;
        let ghost next_lens = lens.push(len);
        if len != 0u32 {
            out.push(r as u16);
        }
        proof {
            assert(next_lens.drop_last() =~= prev_lens);
            assert(next_lens.last() == len);
            assert(out@ =~= old(out)@ + spec_nonempty_indices_prefix(next_lens));
            lens = next_lens;
        }
        r += 1;
    }
    if (total_bytes as usize) > payload.len() - pos {
        out.truncate(start_len);
        return false;
    }
    true
}

pub proof fn lemma_nonempty_indices_prefix_eq_offsets(
    lens: Seq<u32>,
    offsets: Seq<u32>,
    rows: nat,
)
    requires
        lens.len() == rows,
        offsets.len() >= rows + 1,
        forall|i: int| 0 <= i < rows ==> #[trigger] (offsets[i + 1] - offsets[i]) == lens[i] as int,
    ensures
        spec_nonempty_indices_prefix(lens) == spec_nonempty_indices_from_offsets(offsets, rows),
    decreases rows,
{
    if rows > 0 {
        let r = (rows - 1) as nat;
        let prev_lens = lens.drop_last();
        lemma_nonempty_indices_prefix_eq_offsets(prev_lens, offsets, r);
        assert(lens.last() == lens[r as int]);
        assert(offsets[r as int + 1] - offsets[r as int] == lens[r as int] as int);
        assert((offsets[r as int] < offsets[r as int + 1]) <==> (lens[r as int] != 0u32));
    }
}

/// Connects `scan_nonempty_varint` directly to full LEB128 offset decoding
/// (`decode_utf8_varint_offsets_u32_into`): whenever `scan_nonempty_varint(slice, rows, out)`
/// returns `true`, full LEB128 offset decoding of `slice[1..]` succeeds with the exact same
/// non-empty row indices `{ r | 0 <= r < rows && offsets[r] < offsets[r + 1] }`.
pub proof fn lemma_scan_nonempty_varint_matches_full_decode(
    slice: Seq<u8>,
    rows: nat,
    old_out: Seq<u16>,
    final_out: Seq<u16>,
    offsets: Seq<u32>,
    data_start: nat,
)
    requires
        slice.len() >= 1,
        rows <= 65_536,
        rows <= slice.len() - 1,
        spec_decode_varint_u32_prefix(slice.subrange(1, slice.len() as int), rows) matches Some((lens, total, ds)) && (
            lens.len() == rows
            && (total as int) <= (slice.len() - 1) - ds
            && final_out =~= old_out + spec_nonempty_indices_prefix(lens)
        ),
        offsets.len() == rows + 1,
        offsets[0] == 0u32,
        data_start as int <= slice.len() - 1,
        (offsets[rows as int] as int) <= (slice.len() - 1) - data_start,
        forall|i: int| 0 <= i < rows ==> #[trigger] (offsets[i + 1] - offsets[i])
            == (spec_decode_varint_u32_prefix(slice.subrange(1, slice.len() as int), rows)->0).0[i] as int,
    ensures
        final_out =~= old_out + spec_nonempty_indices_from_offsets(offsets, rows),
{
    let payload = slice.subrange(1, slice.len() as int);
    let lens = (spec_decode_varint_u32_prefix(payload, rows)->0).0;
    lemma_nonempty_indices_prefix_eq_offsets(lens, offsets, rows);
}

// =========================================================================
// R4.2d: ASCII-Delimiter & UrlHost UTF-8 Boundary Preservation
// =========================================================================

proof fn lemma_ascii_boundary_is_char_boundary(bytes: Seq<u8>, idx: int)
    requires
        valid_utf8(bytes),
        0 <= idx <= bytes.len(),
        idx == 0
            || idx == bytes.len()
            || (idx < bytes.len() && bytes[idx] < 0x80u8)
            || (idx > 0 && bytes[idx - 1] < 0x80u8),
    ensures
        is_char_boundary(bytes, idx),
{
    if idx == 0 || idx == bytes.len() {
        is_char_boundary_start_end_of_seq(bytes);
    } else if bytes[idx] < 0x80u8 {
        utf8_byte_ranges_bitwise(bytes[idx]);
        assert(!is_continuation_byte(bytes[idx]));
        is_char_boundary_iff_not_is_continuation_byte(bytes, idx);
    } else {
        let prev = idx - 1;
        utf8_byte_ranges_bitwise(bytes[prev]);
        assert(!is_continuation_byte(bytes[prev]));
        is_char_boundary_iff_not_is_continuation_byte(bytes, prev);
        valid_utf8_split(bytes, prev);
        let tail = bytes[prev..];
        assert(tail =~= bytes.subrange(prev, bytes.len() as int));
        assert(valid_utf8(tail));
        assert(tail.len() >= 2);
        assert(tail[0] == bytes[prev] && tail[1] == bytes[idx]);
        assert(is_leading_byte_width_1(tail[0]));
        assert(length_of_first_scalar(tail) == 1);
        let after = pop_first_scalar(tail);
        assert(valid_utf8(after));
        assert(after.len() >= 1);
        assert(after[0] == bytes[idx]);
        assert(valid_first_scalar(after)) by {
            reveal_with_fuel(valid_utf8, 2);
        };
        utf8_byte_ranges_bitwise(after[0]);
        assert(!is_continuation_byte(bytes[idx]));
        is_char_boundary_iff_not_is_continuation_byte(bytes, idx);
    }
}

pub proof fn lemma_valid_utf8_subrange_ascii_bounds(bytes: Seq<u8>, start: int, end: int)
    requires
        valid_utf8(bytes),
        0 <= start <= end <= bytes.len(),
        start == 0
            || start == bytes.len()
            || (start < bytes.len() && bytes[start] < 0x80u8)
            || (start > 0 && bytes[start - 1] < 0x80u8),
        end == 0
            || end == bytes.len()
            || (end < bytes.len() && bytes[end] < 0x80u8)
            || (end > 0 && bytes[end - 1] < 0x80u8),
    ensures
        valid_utf8(bytes.subrange(start, end)),
{
    lemma_ascii_boundary_is_char_boundary(bytes, start);
    lemma_ascii_boundary_is_char_boundary(bytes, end);
    lemma_valid_utf8_subrange(bytes, start, end);
}

#[inline]
pub fn is_ascii_bytes(bytes: &[u8]) -> (ok: bool)
    ensures
        ok <==> (forall|k: int| 0 <= k < bytes@.len() ==> bytes@[k] < 0x80u8),
{
    let mut i: usize = 0;
    let n = bytes.len();
    while i < n
        invariant
            0 <= i <= n == bytes@.len(),
            forall|k: int| 0 <= k < i ==> bytes@[k] < 0x80u8,
        decreases n - i,
    {
        if bytes[i] >= 0x80u8 {
            return false;
        }
        i += 1;
    }
    true
}

#[inline]
pub fn strip_ascii_prefix<'a, 'b>(bytes: &'a [u8], prefix: &'b [u8]) -> (res: Option<&'a [u8]>)
    ensures
        res matches Some(rest) ==> (
            bytes@.len() >= prefix@.len()
            && bytes@.subrange(0, prefix@.len() as int) =~= prefix@
            && rest@ =~= bytes@.subrange(prefix@.len() as int, bytes@.len() as int)
            && (forall|k: int| 0 <= k < prefix@.len() ==> prefix@[k] < 0x80u8)
            && (valid_utf8(bytes@) ==> valid_utf8(rest@))
        ),
        res is None ==> (
            bytes@.len() < prefix@.len()
            || (exists|k: int| 0 <= k < prefix@.len() && (prefix@[k] >= 0x80u8 || bytes@[k] != prefix@[k]))
        ),
{
    let plen = prefix.len();
    if bytes.len() < plen {
        return None;
    }
    let mut i: usize = 0;
    while i < plen
        invariant
            0 <= i <= plen == prefix@.len(),
            plen <= bytes@.len(),
            forall|k: int| 0 <= k < i ==> prefix@[k] < 0x80u8 && bytes@[k] == prefix@[k],
        decreases plen - i,
    {
        if prefix[i] >= 0x80u8 || bytes[i] != prefix[i] {
            return None;
        }
        i += 1;
    }
    let rest = slice_subrange(bytes, plen, bytes.len());
    proof {
        assert(bytes@.subrange(0, plen as int) =~= prefix@);
        if valid_utf8(bytes@) {
            lemma_valid_utf8_subrange_ascii_bounds(bytes@, plen as int, bytes@.len() as int);
        }
    }
    Some(rest)
}

#[inline]
pub fn slice_before_ascii_byte<'a>(bytes: &'a [u8], idx: usize) -> (res: Option<&'a [u8]>)
    ensures
        res matches Some(pref) ==> (
            idx < bytes@.len()
            && bytes@[idx as int] < 0x80u8
            && pref@ =~= bytes@.subrange(0, idx as int)
            && (valid_utf8(bytes@) ==> valid_utf8(pref@))
        ),
        (idx < bytes@.len() && bytes@[idx as int] < 0x80u8) ==> res is Some,
{
    if idx >= bytes.len() || bytes[idx] >= 0x80u8 {
        return None;
    }
    let pref = slice_subrange(bytes, 0, idx);
    proof {
        if valid_utf8(bytes@) {
            lemma_valid_utf8_subrange_ascii_bounds(bytes@, 0, idx as int);
        }
    }
    Some(pref)
}

#[inline]
pub fn split_at_ascii_byte<'a>(bytes: &'a [u8], delim: u8) -> (res: Option<(&'a [u8], &'a [u8])>)
    ensures
        res matches Some((before, after)) ==> (
            delim < 0x80u8
            && before@ + seq![delim] + after@ =~= bytes@
            && (forall|k: int| 0 <= k < before@.len() ==> before@[k] != delim)
            && (valid_utf8(bytes@) ==> (valid_utf8(before@) && valid_utf8(after@)))
        ),
        res is None ==> (
            delim >= 0x80u8
            || (forall|k: int| 0 <= k < bytes@.len() ==> bytes@[k] != delim)
        ),
{
    if delim >= 0x80u8 {
        return None;
    }
    let n = bytes.len();
    let mut i: usize = 0;
    while i < n
        invariant
            0 <= i <= n == bytes@.len(),
            delim < 0x80u8,
            forall|k: int| 0 <= k < i ==> bytes@[k] != delim,
        decreases n - i,
    {
        if bytes[i] == delim {
            let before = slice_subrange(bytes, 0, i);
            let after = slice_subrange(bytes, i + 1, n);
            proof {
                assert(before@ + seq![delim] + after@ =~= bytes@);
                if valid_utf8(bytes@) {
                    lemma_valid_utf8_subrange_ascii_bounds(bytes@, 0, i as int);
                    lemma_valid_utf8_subrange_ascii_bounds(bytes@, (i + 1) as int, n as int);
                }
            }
            return Some((before, after));
        }
        i += 1;
    }
    None
}

/// Verified ASCII prefix-and-delimiter capture extractor.
///
/// Evaluates a sequence of `(literal, optional)` ASCII prefix steps followed by a
/// non-empty field terminated by ASCII byte `delim`:
/// - Returns `Some(field)` when all required prefixes match and `delim` appears at
///   index > 0 in the remaining slice.
/// - Returns `Some(input)` when no match is possible and no optional prefix was
///   consumed (proving backtracking cannot succeed).
/// - Returns `None` when an optional prefix was consumed before a mismatch (so the
///   caller should fall back to the full regex engine for backtracking), or when
///   any prefix literal or `delim` is non-ASCII.
///
/// Formally verified: if `input` is valid UTF-8, any `Some(out)` is valid UTF-8.
#[inline]
pub fn extract_delimited_field_bytes<'a>(
    input: &'a [u8],
    prefixes: &[(&[u8], bool)],
    delim: u8,
) -> (res: Option<&'a [u8]>)
    ensures
        res matches Some(out) ==> (valid_utf8(input@) ==> valid_utf8(out@)),
{
    if delim >= 0x80u8 {
        return None;
    }
    let mut rest: &'a [u8] = input;
    let mut consumed_optional = false;
    let mut i: usize = 0;
    let n = prefixes.len();
    while i < n
        invariant
            0 <= i <= n == prefixes@.len(),
            valid_utf8(input@) ==> valid_utf8(rest@),
        decreases n - i,
    {
        let (lit, optional) = prefixes[i];
        if !is_ascii_bytes(lit) {
            return None;
        }
        match strip_ascii_prefix(rest, lit) {
            Some(next) => {
                rest = next;
                if optional {
                    consumed_optional = true;
                }
            }
            None => {
                if !optional {
                    if !consumed_optional {
                        return Some(input);
                    } else {
                        return None;
                    }
                }
            }
        }
        i += 1;
    }
    match split_at_ascii_byte(rest, delim) {
        Some((field, _)) => {
            if field.len() > 0 {
                Some(field)
            } else if !consumed_optional {
                Some(input)
            } else {
                None
            }
        }
        None => {
            if !consumed_optional {
                Some(input)
            } else {
                None
            }
        }
    }
}

} // verus!

impl NullBitmapBuilder {
    pub fn ensure_allocated(&mut self, valid_prefix_rows: usize) -> &mut [u8] {
        if self.bits.is_none() {
            let v = vec![0xFFu8; self.total_rows.div_ceil(8)];
            let _ = valid_prefix_rows;
            self.bits = Some(v);
        }
        self.bits.as_mut().unwrap()
    }
}

/// Decoded single-granule column view (8,192 rows max, L1/L2 cache resident).
pub enum RawGranule<'a> {
    Bool {
        rows: usize,
        valid: Option<&'a [u8]>,
        bits: &'a [u8],
    },
    I16 {
        rows: usize,
        valid: Option<&'a [u8]>,
        bytes: &'a [u8],
    },
    I32 {
        rows: usize,
        valid: Option<&'a [u8]>,
        bytes: &'a [u8],
    },
    I64 {
        rows: usize,
        valid: Option<&'a [u8]>,
        bytes: &'a [u8],
    },
    F64 {
        rows: usize,
        valid: Option<&'a [u8]>,
        bytes: &'a [u8],
    },
    Date32 {
        rows: usize,
        valid: Option<&'a [u8]>,
        bytes: &'a [u8],
    },
    TsMicro {
        rows: usize,
        valid: Option<&'a [u8]>,
        bytes: &'a [u8],
    },
    Utf8Plain {
        rows: usize,
        valid: Option<&'a [u8]>,
        offsets: &'a [u32],
        data: &'a [u8],
    },
    Utf8Dict {
        rows: usize,
        valid: Option<&'a [u8]>,
        codes_bytes: &'a [u8],
        dict: Arc<StringDictionary>,
    },
}

impl<'a> RawGranule<'a> {
    pub fn decode_with_offsets(
        col_type: ColType,
        encoding: ColEncoding,
        dict: Option<Arc<StringDictionary>>,
        rows: usize,
        slice: &'a [u8],
        utf8_offsets: &'a [u32],
        utf8_data_rel: usize,
    ) -> Result<Self, String> {
        if slice.is_empty() {
            return Err("empty raw granule".into());
        }
        let (valid, payload) = if (slice[0] & 1) == 0 {
            (None, &slice[1..])
        } else {
            let bm_len = rows.div_ceil(8);
            if slice.len() - 1 < bm_len {
                return Err("truncated raw granule null bitmap".into());
            }
            (Some(&slice[1..1 + bm_len]), &slice[1 + bm_len..])
        };

        Ok(match col_type {
            ColType::Bool => {
                if payload.len() < rows.div_ceil(8) {
                    return Err("truncated raw bool granule".into());
                }
                Self::Bool {
                    rows,
                    valid,
                    bits: payload,
                }
            }
            ColType::I16 => {
                let need = rows
                    .checked_mul(2)
                    .ok_or_else(|| "raw i16 granule size overflow".to_string())?;
                if payload.len() < need {
                    return Err("truncated raw i16 granule".into());
                }
                Self::I16 {
                    rows,
                    valid,
                    bytes: &payload[..need],
                }
            }
            ColType::I32 => {
                let need = rows
                    .checked_mul(4)
                    .ok_or_else(|| "raw i32 granule size overflow".to_string())?;
                if payload.len() < need {
                    return Err("truncated raw i32 granule".into());
                }
                Self::I32 {
                    rows,
                    valid,
                    bytes: &payload[..need],
                }
            }
            ColType::Date32 => {
                let need = rows
                    .checked_mul(4)
                    .ok_or_else(|| "raw date32 granule size overflow".to_string())?;
                if payload.len() < need {
                    return Err("truncated raw date32 granule".into());
                }
                Self::Date32 {
                    rows,
                    valid,
                    bytes: &payload[..need],
                }
            }
            ColType::I64 => {
                let need = rows
                    .checked_mul(8)
                    .ok_or_else(|| "raw i64 granule size overflow".to_string())?;
                if payload.len() < need {
                    return Err("truncated raw i64 granule".into());
                }
                Self::I64 {
                    rows,
                    valid,
                    bytes: &payload[..need],
                }
            }
            ColType::TsMicro => {
                let need = rows
                    .checked_mul(8)
                    .ok_or_else(|| "raw ts_micro granule size overflow".to_string())?;
                if payload.len() < need {
                    return Err("truncated raw ts_micro granule".into());
                }
                Self::TsMicro {
                    rows,
                    valid,
                    bytes: &payload[..need],
                }
            }
            ColType::F64 => {
                let need = rows
                    .checked_mul(8)
                    .ok_or_else(|| "raw f64 granule size overflow".to_string())?;
                if payload.len() < need {
                    return Err("truncated raw f64 granule".into());
                }
                Self::F64 {
                    rows,
                    valid,
                    bytes: &payload[..need],
                }
            }
            ColType::Utf8 => {
                if encoding == ColEncoding::DictU16 {
                    let need = rows
                        .checked_mul(2)
                        .ok_or_else(|| "raw dict granule size overflow".to_string())?;
                    if payload.len() < need {
                        return Err("truncated raw dict granule".into());
                    }
                    let dict = dict.ok_or("missing dictionary for DictU16 column")?;
                    let codes_bytes = &payload[..need];
                    for r in 0..rows {
                        if valid.map_or(true, |bm| bit_is_set(bm, r)) {
                            let o = r * 2;
                            let code = u16::from_le_bytes([codes_bytes[o], codes_bytes[o + 1]]);
                            if (code as usize) >= dict.len() {
                                return Err("corrupt dict code in raw granule".into());
                            }
                        }
                    }
                    Self::Utf8Dict {
                        rows,
                        valid,
                        codes_bytes,
                        dict,
                    }
                } else {
                    if utf8_data_rel > slice.len() {
                        return Err("truncated raw utf8 plain granule".into());
                    }
                    let expected_len = rows
                        .checked_add(1)
                        .ok_or_else(|| "utf8 offset row count overflow".to_string())?;
                    if utf8_offsets.len() != expected_len || utf8_offsets[0] != 0 {
                        return Err("invalid utf8 offsets for raw granule".into());
                    }
                    for w in utf8_offsets.windows(2) {
                        if w[1] < w[0] {
                            return Err("non-monotonic utf8 offsets for raw granule".into());
                        }
                    }
                    let data_len = utf8_offsets[rows] as usize;
                    if data_len > slice.len() - utf8_data_rel {
                        return Err("truncated raw utf8 plain data".into());
                    }
                    Self::Utf8Plain {
                        rows,
                        valid,
                        offsets: utf8_offsets,
                        data: &slice[utf8_data_rel..utf8_data_rel + data_len],
                    }
                }
            }
        })
    }

    #[inline]
    pub fn is_valid(&self, row: usize) -> bool {
        let valid = match self {
            Self::Bool { valid, .. }
            | Self::I16 { valid, .. }
            | Self::I32 { valid, .. }
            | Self::I64 { valid, .. }
            | Self::F64 { valid, .. }
            | Self::Date32 { valid, .. }
            | Self::TsMicro { valid, .. }
            | Self::Utf8Plain { valid, .. }
            | Self::Utf8Dict { valid, .. } => valid,
        };
        match valid {
            None => true,
            Some(bm) => bit_is_set(bm, row),
        }
    }

    #[inline]
    pub fn get_i64(&self, row: usize) -> Option<i64> {
        if !self.is_valid(row) {
            return None;
        }
        match self {
            Self::Bool { bits, .. } => Some(i64::from(bit_is_set(bits, row))),
            Self::I16 { bytes, .. } => {
                let o = row * 2;
                Some(i16::from_le_bytes([bytes[o], bytes[o + 1]]) as i64)
            }
            Self::I32 { bytes, .. } | Self::Date32 { bytes, .. } => {
                let o = row * 4;
                Some(i32::from_le_bytes(bytes[o..o + 4].try_into().unwrap()) as i64)
            }
            Self::I64 { bytes, .. } | Self::TsMicro { bytes, .. } => {
                let o = row * 8;
                Some(i64::from_le_bytes(bytes[o..o + 8].try_into().unwrap()))
            }
            _ => None,
        }
    }

    #[inline]
    pub fn get_f64(&self, row: usize) -> Option<f64> {
        if !self.is_valid(row) {
            return None;
        }
        match self {
            Self::F64 { bytes, .. } => {
                let o = row * 8;
                Some(f64::from_le_bytes(bytes[o..o + 8].try_into().unwrap()))
            }
            _ => self.get_i64(row).map(|v| v as f64),
        }
    }

    #[inline]
    pub fn get_str_bytes(&self, row: usize) -> Option<&[u8]> {
        if !self.is_valid(row) {
            return None;
        }
        match self {
            Self::Utf8Plain { offsets, data, .. } => {
                let s = offsets[row] as usize;
                let e = offsets[row + 1] as usize;
                Some(&data[s..e])
            }
            Self::Utf8Dict {
                codes_bytes, dict, ..
            } => {
                let o = row * 2;
                let code = u16::from_le_bytes([codes_bytes[o], codes_bytes[o + 1]]);
                dict.try_get_bytes(code).ok()
            }
            _ => None,
        }
    }
}

/// Decoded zero-copy view of a string length subcolumn granule (`col_<n>.lbin`).
pub struct RawLenGranule<'a> {
    pub all_ascii: bool,
    is_u32: bool,
    valid: Option<&'a [u8]>,
    payload: &'a [u8],
}

impl<'a> RawLenGranule<'a> {
    pub fn decode(rows: usize, slice: &'a [u8]) -> Result<Self, String> {
        if slice.is_empty() {
            return Err("empty len subcolumn granule".into());
        }
        let flags = slice[0];
        let has_nulls = (flags & 1) != 0;
        let all_ascii = (flags & 2) != 0;
        let is_u32 = (flags & 4) != 0;
        let mut pos = 1usize;
        let valid = if has_nulls {
            let bm_len = rows.div_ceil(8);
            if slice.len() - pos < bm_len {
                return Err("truncated len subcolumn bitmap".into());
            }
            let bm = &slice[pos..pos + bm_len];
            pos += bm_len;
            Some(bm)
        } else {
            None
        };
        let elem_bytes = if is_u32 { 4 } else { 2 };
        let need = rows
            .checked_mul(elem_bytes)
            .ok_or_else(|| "len subcolumn size overflow".to_string())?;
        if slice.len() - pos < need {
            return Err("truncated len subcolumn payload".into());
        }
        Ok(Self {
            all_ascii,
            is_u32,
            valid,
            payload: &slice[pos..pos + need],
        })
    }

    #[inline]
    pub fn get_char_len(&self, row: usize) -> Option<u32> {
        if let Some(bm) = self.valid {
            if !bit_is_set(bm, row) {
                return None;
            }
        }
        if self.is_u32 {
            let o = row * 4;
            Some(u32::from_le_bytes(
                self.payload[o..o + 4].try_into().unwrap(),
            ))
        } else {
            let o = row * 2;
            Some(u16::from_le_bytes([self.payload[o], self.payload[o + 1]]) as u32)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bitmap_pack_and_bit_is_set() {
        let bits = vec![true, false, true, true, false, false, false, true, true];
        let mut packed = Vec::new();
        pack_bitmap(&bits, &mut packed);
        for (i, &expected) in bits.iter().enumerate() {
            assert_eq!(bit_is_set(&packed, i), expected);
        }
    }

    #[test]
    fn utf8_varint_and_legacy_decode_roundtrip() {
        let strs = ["", "abc", "hello world", "", "verus"];
        let mut payload = Vec::new();
        for s in &strs {
            encode_varint_u32(s.len() as u32, &mut payload);
        }
        for s in &strs {
            payload.extend_from_slice(s.as_bytes());
        }
        let (offsets, data_start) = decode_utf8_varint_offsets(&payload, strs.len()).unwrap();
        assert_eq!(offsets.len(), strs.len() + 1);
        assert_eq!(offsets[0], 0);
        validate_utf8_offsets_i32(&offsets, strs.len(), payload.len() - data_start).unwrap();
        for (i, s) in strs.iter().enumerate() {
            let got =
                &payload[data_start + offsets[i] as usize..data_start + offsets[i + 1] as usize];
            assert_eq!(got, s.as_bytes());
        }

        // scan_nonempty_varint
        let mut raw_granule = vec![2u8]; // null-free, varint
        raw_granule.extend_from_slice(&payload);
        let mut nonempty = Vec::new();
        assert!(scan_nonempty_varint(
            &raw_granule,
            strs.len(),
            &mut nonempty
        ));
        assert_eq!(nonempty, vec![1u16, 2, 4]);

        // Legacy offsets
        let mut legacy = Vec::new();
        let mut acc = 0u32;
        legacy.extend_from_slice(&acc.to_le_bytes());
        for s in &strs {
            acc += s.len() as u32;
            legacy.extend_from_slice(&acc.to_le_bytes());
        }
        for s in &strs {
            legacy.extend_from_slice(s.as_bytes());
        }
        let (leg_off, leg_start) = decode_utf8_legacy_offsets(&legacy, strs.len()).unwrap();
        assert_eq!(leg_off, offsets);
        assert_eq!(&legacy[leg_start..], &payload[data_start..]);
    }
}
