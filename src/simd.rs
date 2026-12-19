//! Small runtime-dispatched kernels with a portable scalar fallback.
//!
//! On x86_64 the AVX-512 / AVX2 variants are chosen at run time
//! (`is_x86_feature_detected!` caches its answer); every other architecture (aarch64
//! included) runs the scalar code, which the compiler auto-vectorizes where it can.
//! Every public function is safe and returns the same result on every path.

/// Most targets [`find_matching_i64_small`] compares against with broadcast registers.
pub(crate) const SMALL_TARGETS: usize = 16;

/// Append the index of every `vals[i]` equal to one of `targets` to `out_rows`
/// (ascending). Meant for granule-sized inputs: `vals.len()` must fit in `u16` indices.
///
/// With at most [`SMALL_TARGETS`] targets each value is compared against broadcast
/// registers (8 values per step on AVX-512, 4 on AVX2), with no hashing. More targets
/// fall back to a scalar scan, so callers should use a hash set in that case.
pub(crate) fn find_matching_i64_small(vals: &[i64], targets: &[i64], out_rows: &mut Vec<u16>) {
    debug_assert!(vals.len() <= u16::MAX as usize + 1);
    if targets.is_empty() || vals.is_empty() {
        return;
    }
    #[cfg(target_arch = "x86_64")]
    if targets.len() <= SMALL_TARGETS {
        if std::arch::is_x86_feature_detected!("avx512f") {
            // SAFETY: the CPU supports AVX-512F (checked just above).
            unsafe { x86::find_matching_avx512(vals, targets, out_rows) };
            return;
        }
        if std::arch::is_x86_feature_detected!("avx2") {
            // SAFETY: the CPU supports AVX2 (checked just above).
            unsafe { x86::find_matching_avx2(vals, targets, out_rows) };
            return;
        }
    }
    find_matching_scalar(vals, targets, 0, out_rows);
}

/// Scalar tail / fallback of [`find_matching_i64_small`], starting at index `from`.
#[inline]
fn find_matching_scalar(vals: &[i64], targets: &[i64], from: usize, out_rows: &mut Vec<u16>) {
    for (i, v) in vals.iter().enumerate().skip(from) {
        if targets.contains(v) {
            out_rows.push(i as u16);
        }
    }
}

/// `extract(minute FROM ts)` of microsecond timestamps into `out` (cleared first).
///
/// When every value is non-negative (the common case) it divides as `u64`, which compiles
/// to multiply-shifts; otherwise it uses the exact floor semantics of `div_euclid` /
/// `rem_euclid` so pre-1970 timestamps get the right minute.
pub(crate) fn extract_minutes_fast(ts_micro: &[i64], out: &mut Vec<i32>) {
    out.clear();
    out.reserve(ts_micro.len());
    let min = ts_micro.iter().copied().fold(0i64, i64::min);
    if min >= 0 {
        out.extend(
            ts_micro
                .iter()
                .map(|&v| ((v as u64 / 60_000_000) % 60) as i32),
        );
    } else {
        out.extend(
            ts_micro
                .iter()
                .map(|&v| v.div_euclid(60_000_000).rem_euclid(60) as i32),
        );
    }
}

/// Number of little-endian `u32` `codes` whose bit is set in `bitset` (bit `c` = word
/// `c / 64`, bit `c % 64`). Codes past the end of `bitset` count as unset.
pub(crate) fn count_bitset_le_u32(codes: &[[u8; 4]], bitset: &[u64]) -> u64 {
    count_bits(codes, u32::from_le_bytes, bitset)
}

/// [`count_bitset_le_u32`] over little-endian `u16` codes.
pub(crate) fn count_bitset_le_u16(codes: &[[u8; 2]], bitset: &[u64]) -> u64 {
    count_bits(codes, |b| u16::from_le_bytes(b) as u32, bitset)
}

/// Branch-free bit test, unrolled 4x into independent accumulators to hide load latency.
#[inline(always)]
fn count_bits<T: Copy>(codes: &[T], code: impl Fn(T) -> u32, bitset: &[u64]) -> u64 {
    #[inline(always)]
    fn bit(bitset: &[u64], c: u32) -> u64 {
        let w = bitset.get((c >> 6) as usize).copied().unwrap_or(0);
        (w >> (c & 63)) & 1
    }
    let mut acc = [0u64; 4];
    let (quads, rest) = codes.as_chunks::<4>();
    for q in quads {
        for (a, &x) in acc.iter_mut().zip(q) {
            *a += bit(bitset, code(x));
        }
    }
    for &x in rest {
        acc[0] += bit(bitset, code(x));
    }
    acc.iter().sum()
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use std::arch::x86_64::*;

    use super::find_matching_scalar;

    /// # Safety
    /// The CPU must support AVX-512F, and `1 <= targets.len() <= SMALL_TARGETS`.
    #[target_feature(enable = "avx512f")]
    pub(super) unsafe fn find_matching_avx512(vals: &[i64], targets: &[i64], out: &mut Vec<u16>) {
        let mut bt = [_mm512_setzero_si512(); super::SMALL_TARGETS];
        for (slot, &t) in bt.iter_mut().zip(targets) {
            *slot = _mm512_set1_epi64(t);
        }
        let bt = &bt[..targets.len()];
        let chunks = vals.len() / 8;
        for ch in 0..chunks {
            let base = ch * 8;
            // SAFETY: `base + 8 <= vals.len()`; unaligned load.
            let v = unsafe { _mm512_loadu_si512(vals.as_ptr().add(base).cast()) };
            let mut m: __mmask8 = 0;
            for &t in bt {
                m |= _mm512_cmpeq_epi64_mask(v, t);
            }
            let mut bits = m as u32;
            while bits != 0 {
                out.push((base + bits.trailing_zeros() as usize) as u16);
                bits &= bits - 1;
            }
        }
        find_matching_scalar(vals, targets, chunks * 8, out);
    }

    /// # Safety
    /// The CPU must support AVX2, and `1 <= targets.len() <= SMALL_TARGETS`.
    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn find_matching_avx2(vals: &[i64], targets: &[i64], out: &mut Vec<u16>) {
        let mut bt = [_mm256_setzero_si256(); super::SMALL_TARGETS];
        for (slot, &t) in bt.iter_mut().zip(targets) {
            *slot = _mm256_set1_epi64x(t);
        }
        let bt = &bt[..targets.len()];
        let chunks = vals.len() / 4;
        for ch in 0..chunks {
            let base = ch * 4;
            // SAFETY: `base + 4 <= vals.len()`; unaligned load.
            let v = unsafe { _mm256_loadu_si256(vals.as_ptr().add(base).cast()) };
            let mut m = _mm256_setzero_si256();
            for &t in bt {
                m = _mm256_or_si256(m, _mm256_cmpeq_epi64(v, t));
            }
            let mut bits = _mm256_movemask_pd(_mm256_castsi256_pd(m)) as u32;
            while bits != 0 {
                out.push((base + bits.trailing_zeros() as usize) as u16);
                bits &= bits - 1;
            }
        }
        find_matching_scalar(vals, targets, chunks * 4, out);
    }

    #[cfg(test)]
    pub(super) fn variants() -> Vec<(&'static str, fn(&[i64], &[i64], &mut Vec<u16>))> {
        let mut v: Vec<(&'static str, fn(&[i64], &[i64], &mut Vec<u16>))> = Vec::new();
        if std::arch::is_x86_feature_detected!("avx512f") {
            // SAFETY: feature checked.
            v.push(("avx512", |a, b, o| unsafe { find_matching_avx512(a, b, o) }));
        }
        if std::arch::is_x86_feature_detected!("avx2") {
            // SAFETY: feature checked.
            v.push(("avx2", |a, b, o| unsafe { find_matching_avx2(a, b, o) }));
        }
        v
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn brute(vals: &[i64], targets: &[i64]) -> Vec<u16> {
        (0..vals.len())
            .filter(|&i| targets.contains(&vals[i]))
            .map(|i| i as u16)
            .collect()
    }

    /// Every available implementation (dispatcher, scalar, and each SIMD variant the
    /// CPU supports).
    #[allow(clippy::type_complexity)]
    fn impls() -> Vec<(&'static str, fn(&[i64], &[i64], &mut Vec<u16>))> {
        #[allow(unused_mut)]
        let mut v: Vec<(&'static str, fn(&[i64], &[i64], &mut Vec<u16>))> = vec![
            ("dispatch", find_matching_i64_small),
            ("scalar", |a, b, o| find_matching_scalar(a, b, 0, o)),
        ];
        #[cfg(target_arch = "x86_64")]
        v.extend(x86::variants());
        v
    }

    #[test]
    fn find_matching_matches_scalar_for_all_target_counts_and_lengths() {
        let edge = [
            0i64,
            -1,
            1,
            i64::MIN,
            i64::MAX,
            i64::MIN + 1,
            i64::MAX - 1,
            42,
        ];
        let mut state = 0x1234_5678_9abc_def0u64;
        let mut rnd = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for len in [0usize, 1, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 33, 100, 8192] {
            let vals: Vec<i64> = (0..len)
                .map(|_| {
                    let r = rnd();
                    if r % 3 == 0 {
                        edge[(r >> 8) as usize % edge.len()]
                    } else {
                        (r % 20) as i64 - 10
                    }
                })
                .collect();
            for nt in 0..=SMALL_TARGETS + 2 {
                let targets: Vec<i64> = (0..nt)
                    .map(|i| {
                        if i % 2 == 0 {
                            edge[i % edge.len()]
                        } else {
                            i as i64 - 5
                        }
                    })
                    .collect();
                let want = brute(&vals, &targets);
                for (name, f) in impls() {
                    if name != "dispatch" && name != "scalar" && (nt == 0 || nt > SMALL_TARGETS) {
                        continue;
                    }
                    let mut got = vec![7u16]; // appends, never clears
                    f(&vals, &targets, &mut got);
                    assert_eq!(got[0], 7);
                    assert_eq!(&got[1..], &want[..], "{name} len={len} targets={nt}");
                }
            }
        }
    }

    #[test]
    fn find_matching_unaligned_subslices() {
        let vals: Vec<i64> = (0..70).map(|i| i % 5).collect();
        for off in 0..8 {
            let s = &vals[off..];
            for (name, f) in impls() {
                let mut got = Vec::new();
                f(s, &[3, 1], &mut got);
                assert_eq!(got, brute(s, &[3, 1]), "{name} off={off}");
            }
        }
    }

    #[test]
    fn extract_minutes_matches_euclid_including_pre_1970() {
        let exact = |v: i64| v.div_euclid(60_000_000).rem_euclid(60) as i32;
        let pos: Vec<i64> = (0..1000)
            .map(|i| i * 61_234_567 + 1_370_000_000_000_000)
            .chain([0, 59_999_999, 60_000_000, i64::MAX])
            .collect();
        let neg: Vec<i64> = pos
            .iter()
            .map(|&v| -(v / 3))
            .chain([-1, -60_000_000, -60_000_001, i64::MIN, i64::MIN + 1])
            .collect();
        let mut out = vec![99];
        for input in [&pos[..], &neg[..], &[][..]] {
            extract_minutes_fast(input, &mut out);
            let want: Vec<i32> = input.iter().map(|&v| exact(v)).collect();
            assert_eq!(out, want);
        }
        assert_eq!(
            {
                extract_minutes_fast(&[-1], &mut out);
                out[0]
            },
            59
        );
    }

    #[test]
    fn count_bitset_matches_brute_force() {
        let bitset: Vec<u64> = (0..4u64)
            .map(|i| 0xA5A5_5A5A_F0F0_0F0F_u64.rotate_left(i as u32 * 7))
            .collect();
        let is_set = |c: u32| {
            bitset
                .get(c as usize / 64)
                .is_some_and(|w| (w >> (c % 64)) & 1 == 1)
        };
        for len in [0usize, 1, 2, 3, 4, 5, 7, 8, 9, 1000] {
            // Includes codes past the end of the bitset (count as unset).
            let codes: Vec<u32> = (0..len as u32).map(|i| (i * 37) % 300).collect();
            let want = codes.iter().filter(|&&c| is_set(c)).count() as u64;
            let le32: Vec<[u8; 4]> = codes.iter().map(|c| c.to_le_bytes()).collect();
            assert_eq!(count_bitset_le_u32(&le32, &bitset), want);
            let le16: Vec<[u8; 2]> = codes.iter().map(|&c| (c as u16).to_le_bytes()).collect();
            assert_eq!(count_bitset_le_u16(&le16, &bitset), want);
        }
        assert_eq!(
            count_bitset_le_u32(&[u32::MAX.to_le_bytes(), [0; 4]], &[]),
            0
        );
    }
}
