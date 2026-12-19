//! Duplicate index for near-unique integer columns (`col_<n>.dups`, magic `LDP1`).
//!
//! Written for wide (`I32` / `I64`-family) columns that stayed out of an integer dictionary
//! because almost every value is distinct (e.g. random 64-bit ids). It lists every value
//! that occurs more than once, with its row count and the exact granules holding it, so
//! `COUNT(DISTINCT)`, `GROUP BY ... HAVING COUNT(*) > 1` or top-K-by-count queries on such
//! columns can answer from a few hundred bytes instead of hashing every row. A file with
//! zero entries proves the column (in this part) is fully unique.
//!
//! ```text
//! magic "LDP1" | max_freq u32 | num_dup_values u32 | raw_len u32 | comp_len u32
//! | Zstd-3(num_dup_values x (value i64 | count u32 | num_granules u32
//! |                          | num_granules x granule u32))      (values strictly ascending)
//! ```

use ahash::AHashMap;

use crate::format_v2::{code_stats::ingest_threads, GRANULE_ROWS};

const MAGIC: &[u8; 4] = b"LDP1";
const FIXED: usize = 4 + 4 * 4;
/// Columns with more repeated values than this get no `.dups` file.
pub(crate) const MAX_DUP_VALUES: usize = 65_536;
const ENTRY_FIXED: usize = 8 + 4 + 4;
/// Sanity cap on the decompressed payload.
const MAX_RAW: usize = 256 << 20;
const ZSTD_LEVEL: i32 = 3;

/// One repeated value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DupEntry {
    pub(crate) value: i64,
    pub(crate) count: u32,
    /// Ascending granules holding the value.
    pub(crate) granules: Vec<u32>,
}

/// A loaded `.dups` file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DupIndex {
    /// Largest row count of any value (1 for a fully unique non-empty column, 0 when the
    /// column has no non-NULL rows).
    pub(crate) max_freq: u32,
    /// Repeated values, ascending.
    pub(crate) entries: Vec<DupEntry>,
}

impl DupIndex {
    /// `true` when no non-NULL value repeats.
    #[cfg(test)]
    pub(crate) fn is_unique(&self) -> bool {
        self.entries.is_empty()
    }

    /// The entry of `value`, if it repeats.
    #[cfg(test)]
    pub(crate) fn find(&self, value: i64) -> Option<&DupEntry> {
        self.entries
            .binary_search_by_key(&value, |e| e.value)
            .ok()
            .map(|i| &self.entries[i])
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, String> {
        const BAD: &str = "corrupt .dups file";
        if bytes.len() < FIXED || &bytes[..4] != MAGIC {
            return Err(BAD.into());
        }
        let rd = |b: &[u8], at: usize| u32::from_le_bytes(b[at..at + 4].try_into().unwrap());
        let max_freq = rd(bytes, 4);
        let n = rd(bytes, 8) as usize;
        let raw_len = rd(bytes, 12) as usize;
        let comp_len = rd(bytes, 16) as usize;
        if n > MAX_DUP_VALUES
            || raw_len > MAX_RAW
            || raw_len < n * ENTRY_FIXED
            || FIXED.checked_add(comp_len) != Some(bytes.len())
            || (n > 0 && max_freq < 2)
        {
            return Err(BAD.into());
        }
        let raw = zstd::bulk::decompress(&bytes[FIXED..], raw_len)
            .map_err(|e| format!("zstd decompress .dups: {e}"))?;
        if raw.len() != raw_len {
            return Err(BAD.into());
        }
        let mut entries = Vec::with_capacity(n);
        let mut pos = 0usize;
        for _ in 0..n {
            let fixed = raw.get(pos..pos + ENTRY_FIXED).ok_or(BAD)?;
            let value = i64::from_le_bytes(fixed[0..8].try_into().unwrap());
            let count = rd(fixed, 8);
            let ng = rd(fixed, 12) as usize;
            pos += ENTRY_FIXED;
            let end = ng
                .checked_mul(4)
                .and_then(|b| b.checked_add(pos))
                .ok_or(BAD)?;
            let gb = raw.get(pos..end).ok_or(BAD)?;
            pos = end;
            let granules: Vec<u32> = gb
                .as_chunks::<4>()
                .0
                .iter()
                .map(|c| u32::from_le_bytes(*c))
                .collect();
            if count < 2
                || count > max_freq
                || ng == 0
                || ng > count as usize
                || granules.windows(2).any(|w| w[0] >= w[1])
                || entries.last().is_some_and(|p: &DupEntry| p.value >= value)
            {
                return Err(BAD.into());
            }
            entries.push(DupEntry {
                value,
                count,
                granules,
            });
        }
        if pos != raw.len() {
            return Err(BAD.into());
        }
        Ok(Self { max_freq, entries })
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>, String> {
        let mut raw = Vec::new();
        for e in &self.entries {
            raw.extend_from_slice(&e.value.to_le_bytes());
            raw.extend_from_slice(&e.count.to_le_bytes());
            raw.extend_from_slice(&(e.granules.len() as u32).to_le_bytes());
            for g in &e.granules {
                raw.extend_from_slice(&g.to_le_bytes());
            }
        }
        let raw_len = u32::try_from(raw.len()).map_err(|_| ".dups exceeds 4 GiB")?;
        let comp = zstd::bulk::compress(&raw, ZSTD_LEVEL)
            .map_err(|e| format!("zstd compress failed: {e}"))?;
        let mut out = Vec::with_capacity(FIXED + comp.len());
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&self.max_freq.to_le_bytes());
        out.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
        out.extend_from_slice(&raw_len.to_le_bytes());
        out.extend_from_slice(&(comp.len() as u32).to_le_bytes());
        out.extend_from_slice(&comp);
        Ok(out)
    }
}

/// Build the duplicate index of `values` (NULL rows, `valid[r] == false`, are skipped).
/// `None` when more than [`MAX_DUP_VALUES`] distinct values repeat.
///
/// Sorts a copy of the non-NULL values in parallel (`O(n)` extra memory, transient), finds
/// repeated runs with an early bail, then maps the few repeated values back to granules in
/// one parallel pass over the rows.
pub(crate) fn build_dup_index(
    rows: usize,
    get: impl Fn(usize) -> i64 + Sync,
    valid: Option<&[bool]>,
) -> Result<Option<DupIndex>, String> {
    use rayon::prelude::*;
    let mut sorted: Vec<i64> = (0..rows)
        .filter(|&r| valid.is_none_or(|v| v[r]))
        .map(&get)
        .collect();
    sorted.par_sort_unstable();
    let mut dups: Vec<(i64, u32)> = Vec::new();
    let mut max_freq = u32::from(!sorted.is_empty());
    let mut i = 0usize;
    while i < sorted.len() {
        let v = sorted[i];
        let mut j = i + 1;
        while j < sorted.len() && sorted[j] == v {
            j += 1;
        }
        if j - i >= 2 {
            if dups.len() == MAX_DUP_VALUES {
                return Ok(None);
            }
            let c = u32::try_from(j - i).map_err(|_| "duplicate count exceeds u32")?;
            max_freq = max_freq.max(c);
            dups.push((v, c));
        }
        i = j;
    }
    drop(sorted);
    if dups.is_empty() {
        return Ok(Some(DupIndex {
            max_freq,
            entries: Vec::new(),
        }));
    }
    let slot: AHashMap<i64, u32> = dups
        .iter()
        .enumerate()
        .map(|(i, &(v, _))| (v, i as u32))
        .collect();
    let num_granules = rows.div_ceil(GRANULE_ROWS);
    let mut lists: Vec<Vec<u32>> = vec![Vec::new(); dups.len()];
    let threads = ingest_threads();
    let per = num_granules.div_ceil(threads).max(1);
    // Each worker owns a contiguous granule range and appends (slot, granule) pairs in
    // granule order; chunks are merged in order below so every list ascends.
    let chunks: Vec<Vec<(u32, u32)>> = (0..num_granules.div_ceil(per))
        .into_par_iter()
        .map(|t| {
            let mut pairs = Vec::new();
            for g in t * per..((t + 1) * per).min(num_granules) {
                let start = g * GRANULE_ROWS;
                let end = (start + GRANULE_ROWS).min(rows);
                for r in start..end {
                    if valid.is_some_and(|v| !v[r]) {
                        continue;
                    }
                    if let Some(&s) = slot.get(&get(r)) {
                        if pairs.last() != Some(&(s, g as u32)) {
                            pairs.push((s, g as u32));
                        }
                    }
                }
            }
            pairs
        })
        .collect();
    for pairs in chunks {
        for (s, g) in pairs {
            let l = &mut lists[s as usize];
            if l.last() != Some(&g) {
                l.push(g);
            }
        }
    }
    let entries = dups
        .into_iter()
        .zip(lists)
        .map(|((value, count), l)| DupEntry {
            value,
            count,
            granules: l,
        })
        .collect();
    Ok(Some(DupIndex { max_freq, entries }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unique_column_writes_empty_index() {
        let vals: Vec<i64> = (0..50_000).map(|i| i * 2654435761 % 1_000_003).collect();
        let d = build_dup_index(vals.len(), |r| vals[r], None)
            .unwrap()
            .unwrap();
        assert!(d.is_unique());
        assert_eq!(d.max_freq, 1);
        let img = d.encode().unwrap();
        assert!(img.len() < 64);
        assert_eq!(DupIndex::decode(&img).unwrap(), d);
        let empty = build_dup_index(0, |_| 0, None).unwrap().unwrap();
        assert_eq!(empty.max_freq, 0);
    }

    #[test]
    fn few_duplicates_across_granules_and_nulls() {
        let g = GRANULE_ROWS;
        let mut vals: Vec<i64> = (0..(g * 5) as i64).map(|i| i * 3 + 1_000_000).collect();
        vals[10] = i64::MIN; // MIN in granules 0 and 4
        vals[g * 4 + 7] = i64::MIN;
        vals[g * 2] = 42; // 42 three times: granule 2 twice, granule 3 once (one NULL)
        vals[g * 2 + 1] = 42;
        vals[g * 3 + 5] = 42;
        vals[g + 3] = 42; // NULL row: must not count
        let valid: Vec<bool> = (0..vals.len()).map(|r| r != g + 3).collect();
        let d = build_dup_index(vals.len(), |r| vals[r], Some(&valid))
            .unwrap()
            .unwrap();
        assert_eq!(d.max_freq, 3);
        assert_eq!(
            d.entries,
            vec![
                DupEntry {
                    value: i64::MIN,
                    count: 2,
                    granules: vec![0, 4]
                },
                DupEntry {
                    value: 42,
                    count: 3,
                    granules: vec![2, 3]
                },
            ]
        );
        assert_eq!(d.find(42).unwrap().count, 3);
        assert!(d.find(43).is_none());
        let img = d.encode().unwrap();
        assert_eq!(DupIndex::decode(&img).unwrap(), d);
    }

    #[test]
    fn bails_on_too_many_duplicates() {
        let vals: Vec<i64> = (0..(MAX_DUP_VALUES as i64 + 1) * 2)
            .map(|i| i / 2)
            .collect();
        assert!(build_dup_index(vals.len(), |r| vals[r], None)
            .unwrap()
            .is_none());
        let ok: Vec<i64> = (0..MAX_DUP_VALUES as i64 * 2).map(|i| i / 2).collect();
        assert_eq!(
            build_dup_index(ok.len(), |r| ok[r], None)
                .unwrap()
                .unwrap()
                .entries
                .len(),
            MAX_DUP_VALUES
        );
    }

    #[test]
    fn corrupt_files_are_rejected() {
        let d = DupIndex {
            max_freq: 2,
            entries: vec![DupEntry {
                value: 5,
                count: 2,
                granules: vec![1],
            }],
        };
        let good = d.encode().unwrap();
        assert!(DupIndex::decode(&good[..good.len() - 1]).is_err());
        let mut bad = good.clone();
        bad[0] = b'X';
        assert!(DupIndex::decode(&bad).is_err());
        let mut bad = good.clone();
        bad[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(DupIndex::decode(&bad).is_err());
        let mut bad = good.clone();
        bad[12..16].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(DupIndex::decode(&bad).is_err());
        // Inconsistent payload: count above max_freq.
        let wrong = DupIndex {
            max_freq: 2,
            entries: vec![DupEntry {
                value: 5,
                count: 3,
                granules: vec![1],
            }],
        };
        assert!(DupIndex::decode(&wrong.encode().unwrap()).is_err());
        // Granules not ascending.
        let wrong = DupIndex {
            max_freq: 3,
            entries: vec![DupEntry {
                value: 5,
                count: 3,
                granules: vec![2, 1],
            }],
        };
        assert!(DupIndex::decode(&wrong.encode().unwrap()).is_err());
    }
}
