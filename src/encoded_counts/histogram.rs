//! Experimental Parquet dictionary-index histogram. Not a page reader or a
//! production execution path. Caller supplies exactly the non-null value count
//! after interpreting levels, and the hybrid stream without its bit-width byte.
//! Unsupported or malformed input must fall back to the ordinary reader.

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Unsupported,
    Malformed,
}

fn take<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8], Error> {
    if n > input.len() {
        return Err(Error::Malformed);
    }
    let (value, rest) = input.split_at(n);
    *input = rest;
    Ok(value)
}

fn header(input: &mut &[u8]) -> Result<u32, Error> {
    let mut result = 0u32;
    for shift in (0..35).step_by(7) {
        let byte = take(input, 1)?[0];
        if shift == 28 && byte > 15 {
            return Err(Error::Malformed);
        }
        result |= u32::from(byte & 127) << shift;
        if byte & 128 == 0 {
            return Ok(result);
        }
    }
    Err(Error::Malformed)
}

/// Bounded to 512 KiB of counters. RLE runs update one counter regardless of
/// their length; packed values still require per-index decoding. No row-sized
/// temporary buffer is allocated. Strict rejection is intentional in this probe.
pub fn histogram(
    mut input: &[u8],
    width: u8,
    values: usize,
    dictionary_len: usize,
) -> Result<Vec<u64>, Error> {
    // An all-null dictionary page has no dictionary entries or value indices.
    if dictionary_len == 0 && values == 0 && width == 0 && input.is_empty() {
        return Ok(vec![]);
    }
    if width > 16 || dictionary_len == 0 || dictionary_len > 65_536 {
        return Err(Error::Unsupported);
    }
    let mut counts = vec![0u64; dictionary_len];
    let mut left = values;
    while left > 0 {
        let indicator = header(&mut input)?;
        let run = (indicator >> 1) as usize;
        if run == 0 {
            return Err(Error::Malformed);
        }
        if indicator & 1 == 0 {
            if run > left {
                return Err(Error::Malformed);
            }
            let bytes = take(&mut input, usize::from(width).div_ceil(8))?;
            let index = bytes
                .iter()
                .enumerate()
                .fold(0usize, |v, (i, b)| v | (usize::from(*b) << (i * 8)));
            if index >= (1usize << width) {
                return Err(Error::Malformed);
            }
            *counts.get_mut(index).ok_or(Error::Malformed)? += run as u64;
            left -= run;
        } else {
            let n = run.checked_mul(8).ok_or(Error::Malformed)?;
            // The final packed group can contain up to seven padding values.
            if n > left && n - left > 7 {
                return Err(Error::Malformed);
            }
            let bytes = take(
                &mut input,
                run.checked_mul(width.into()).ok_or(Error::Malformed)?,
            )?;
            let used = n.min(left);
            if width == 0 {
                counts[0] += used as u64;
            } else {
                let mut remaining = used;
                for group in bytes.chunks_exact(usize::from(width)) {
                    let mut block = [0u8; 16];
                    block[..group.len()].copy_from_slice(group);
                    let mut word = u128::from_le_bytes(block);
                    let mask = (1u128 << width) - 1;
                    for _ in 0..remaining.min(8) {
                        let index = (word & mask) as usize;
                        *counts.get_mut(index).ok_or(Error::Malformed)? += 1;
                        word >>= width;
                    }
                    remaining = remaining.saturating_sub(8);
                }
            }
            left -= used;
        }
    }
    if !input.is_empty() {
        return Err(Error::Malformed);
    }
    Ok(counts)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn varint(mut value: u32, output: &mut Vec<u8>) {
        while value >= 128 {
            output.push((value as u8 & 127) | 128);
            value >>= 7;
        }
        output.push(value as u8);
    }

    fn packed(values: &[usize], width: u8, output: &mut Vec<u8>) {
        let groups = values.len().div_ceil(8);
        varint((groups as u32 * 2) | 1, output);
        let mut bytes = vec![0; groups * usize::from(width)];
        // Deliberately simple bit-at-a-time encoder, independent of decoding.
        for (i, value) in values.iter().enumerate() {
            for bit in 0..usize::from(width) {
                let offset = i * usize::from(width) + bit;
                bytes[offset / 8] |= (((value >> bit) & 1) as u8) << (offset % 8);
            }
        }
        output.extend(bytes);
    }

    #[test]
    fn packed_widths_slices_and_padding_match_value_oracle() {
        for width in 0..=16 {
            let domain = 1usize << width;
            for n in [1, 7, 8, 9, 63, 128, 1023] {
                let values: Vec<_> = (0..n).map(|i| (i * 7919 + i * i) % domain).collect();
                let mut expected = vec![0; domain];
                for &v in &values {
                    expected[v] += 1;
                }
                let mut bytes = vec![123];
                packed(&values, width, &mut bytes);
                assert_eq!(histogram(&bytes[1..], width, n, domain), Ok(expected));
            }
        }
    }

    #[test]
    fn mixed_runs_count_without_expanding_repeated_values() {
        let mut bytes = vec![];
        varint(20_000_000 * 2, &mut bytes);
        bytes.push(3);
        packed(&[1, 2, 3, 0, 1, 2, 3, 0], 2, &mut bytes);
        varint(13 * 2, &mut bytes);
        bytes.push(1);
        assert_eq!(
            histogram(&bytes, 2, 20_000_021, 4),
            Ok(vec![2, 15, 2, 20_000_002])
        );
    }

    #[test]
    fn malformed_and_unsupported_streams_are_rejected() {
        assert_eq!(histogram(&[], 0, 0, 0), Ok(vec![]));
        assert!(histogram(&[0], 0, 0, 0).is_err());
        assert!(histogram(&[], 0, 1, 0).is_err());
        for bytes in [
            vec![],
            vec![0],
            vec![128],
            vec![255; 6],
            vec![4, 0],
            vec![2, 7],
            vec![3],
        ] {
            assert!(histogram(&bytes, 2, 1, 4).is_err(), "{bytes:?}");
        }
        assert_eq!(histogram(&[2, 3], 2, 1, 3), Err(Error::Malformed));
        assert_eq!(histogram(&[2, 0, 0], 2, 1, 4), Err(Error::Malformed));
        assert_eq!(histogram(&[], 17, 0, 4), Err(Error::Unsupported));
        assert_eq!(histogram(&[], 0, 0, 65_537), Err(Error::Unsupported));
        let mut valid = vec![];
        packed(&[3; 19], 2, &mut valid);
        for end in 0..valid.len() {
            assert!(histogram(&valid[..end], 2, 19, 4).is_err());
        }
    }
}
