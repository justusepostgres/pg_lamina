//! Bounded primitive count decoding from an already-owned Parquet page stream.
//! No filesystem, catalog, SQL, or PostgreSQL calls. The caller reserves memory
//! before fetching/decompressing bytes and retains that reservation with output.
#[path = "histogram.rs"]
mod histogram;
use datafusion::parquet::{
    basic::Encoding,
    column::page::{Page, PageReader},
};
use std::collections::BTreeMap;
pub type Error = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;
pub type Counts = BTreeMap<i32, u64>;
pub const MAX_GROUPS: usize = 65_536;
pub struct Decoded {
    pub counts: Counts,
    pub nulls: u64,
    pub rows: u64,
}
pub(super) fn add(counts: &mut Counts, key: i32, increment: u64, limit: usize) -> Result<()> {
    if let Some(value) = counts.get_mut(&key) {
        *value = value.checked_add(increment).ok_or("count overflow")?;
    } else {
        if counts.len() >= limit {
            return Err("encoded group limit exceeded".into());
        }
        counts.insert(key, increment);
    }
    Ok(())
}
fn hist(data: &[u8], width: u8, n: usize, domain: usize) -> Result<Vec<u64>> {
    histogram::histogram(data, width, n, domain).map_err(|e| format!("hybrid: {e:?}").into())
}
fn levels<'a>(data: &'a [u8], definition: i16, n: usize) -> Result<(usize, &'a [u8])> {
    if definition == 0 {
        return Ok((n, data));
    }
    if data.len() < 4 {
        return Err("short level length".into());
    }
    let len = u32::from_le_bytes(data[..4].try_into()?) as usize;
    let level = data.get(4..4 + len).ok_or("short levels")?;
    Ok((hist(level, 1, n, 2)?[1] as usize, &data[4 + len..]))
}
pub fn decode(
    pages: &mut dyn PageReader,
    max_definition: i16,
    expected_rows: u64,
    max_groups: usize,
) -> Result<Decoded> {
    if max_groups == 0 || max_groups > MAX_GROUPS {
        return Err("unsupported decoding limits".into());
    }
    let mut counts = Counts::new();
    let (rows, nulls) = decode_into(pages, max_definition, expected_rows, |value, count| {
        add(&mut counts, value, count, max_groups)
    })?;
    Ok(Decoded {
        counts,
        rows,
        nulls,
    })
}

// Share format validation between histogram and direct aggregate consumers.
pub(super) fn decode_into(
    pages: &mut dyn PageReader,
    max_definition: i16,
    expected_rows: u64,
    mut emit: impl FnMut(i32, u64) -> Result<()>,
) -> Result<(u64, u64)> {
    if !(0..=1).contains(&max_definition) {
        return Err("unsupported decoding limits".into());
    }
    let mut rows = 0u64;
    let mut nulls = 0u64;
    let mut dictionary = vec![];
    let mut dictionary_seen = false;
    while let Some(page) = pages.get_next_page()? {
        if let Page::DictionaryPage {
            ref buf,
            num_values,
            encoding,
            ..
        } = page
        {
            if dictionary_seen
                || encoding != Encoding::PLAIN
                || buf.len() != num_values as usize * 4
                || num_values > 65_536
            {
                return Err("unsupported dictionary".into());
            }
            dictionary_seen = true;
            dictionary = buf
                .chunks_exact(4)
                .map(|b| i32::from_le_bytes(b.try_into().unwrap()))
                .collect();
            continue;
        }
        let (n, nonnull, data, encoding) = match &page {
            Page::DataPage {
                buf,
                num_values,
                encoding,
                def_level_encoding,
                ..
            } => {
                if max_definition != 0 && *def_level_encoding != Encoding::RLE {
                    return Err("unsupported levels".into());
                }
                let (nonnull, data) = levels(buf, max_definition, *num_values as usize)?;
                (*num_values as usize, nonnull, data, *encoding)
            }
            Page::DataPageV2 {
                buf,
                num_values,
                num_nulls,
                num_rows,
                def_levels_byte_len,
                rep_levels_byte_len,
                encoding,
                ..
            } => {
                if num_rows != num_values || *rep_levels_byte_len != 0 || num_nulls > num_values {
                    return Err("unsupported v2 levels".into());
                }
                let n = *num_values as usize;
                let nonnull = (num_values - num_nulls) as usize;
                let split = *def_levels_byte_len as usize;
                let level = buf.get(..split).ok_or("short v2 levels")?;
                if max_definition == 1 {
                    if hist(level, 1, n, 2)?[1] as usize != nonnull {
                        return Err("v2 null count mismatch".into());
                    }
                } else if split != 0 || nonnull != n {
                    return Err("unexpected v2 nulls".into());
                }
                (n, nonnull, &buf[split..], *encoding)
            }
            _ => unreachable!(),
        };
        rows = rows.checked_add(n as u64).ok_or("row count overflow")?;
        if rows > expected_rows {
            return Err("page rows exceed column metadata".into());
        }
        nulls = nulls
            .checked_add((n - nonnull) as u64)
            .ok_or("null count overflow")?;
        match encoding {
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY => {
                if !dictionary_seen {
                    return Err("dictionary data without dictionary".into());
                }
                let (&width, bytes) = data.split_first().ok_or("missing dictionary width")?;
                for (value, count) in
                    dictionary
                        .iter()
                        .zip(hist(bytes, width, nonnull, dictionary.len())?)
                {
                    if count > 0 {
                        emit(*value, count)?;
                    }
                }
            }
            Encoding::PLAIN => {
                if data.len() != nonnull * 4 {
                    return Err("plain length mismatch".into());
                }
                for bytes in data.chunks_exact(4) {
                    emit(i32::from_le_bytes(bytes.try_into()?), 1)?;
                }
            }
            _ => return Err("unsupported value encoding".into()),
        }
    }
    if rows != expected_rows {
        return Err("column row count mismatch".into());
    }
    Ok((rows, nulls))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn group_limit_and_overflow_reject_before_mutation() {
        let mut counts = Counts::new();
        add(&mut counts, 7, u64::MAX, 1).unwrap();
        assert!(add(&mut counts, 8, 1, 1).is_err());
        assert!(add(&mut counts, 7, 1, 1).is_err());
        assert_eq!(counts.len(), 1);
        assert_eq!(counts[&7], u64::MAX);
    }
}
