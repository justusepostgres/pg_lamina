//! Per-code statistics shared by `LDK4` string dictionaries and `IDK1` integer
//! dictionaries.
//!
//! For every dictionary code the writer records:
//! - `count`: non-NULL rows of the part holding the code (`LDK3` already had these),
//! - `[first_granule, last_granule]`: the granule span the code occurs in.
//!
//! Both are stored per 4,096-entry dictionary block, varint-encoded and Zstd-3 compressed,
//! and loaded on demand through the global [`block_cache`]. The dictionary header also keeps
//! each block's `max_count` and the part-wide `top_codes` (the [`TOP_CODES_MAX`] most
//! frequent codes), so top-K queries can skip almost every block without any I/O.
//!
//! Granule-span block layout (`n` entries): `n x (varint(first_granule + 1), varint(span))`
//! where `first_granule + 1 == 0` marks a code with no rows (`span` is then 0). Decoded
//! blocks are cached as `n x (first u32 | last u32)` LE, with absent codes as
//! `(u32::MAX, 0)`.

use std::{fs::File, os::unix::fs::FileExt, sync::Arc};

use crate::format::{
    block_cache::{self, BlockKey},
    get_varint, put_varint,
    raw::FileStamp,
    GRANULE_ROWS,
};

/// Top codes kept in a dictionary header. One more than 64 so that at least 64 non-empty
/// codes survive when the empty string is among them.
pub(crate) const TOP_CODES_MAX: usize = 65;
pub(crate) const STATS_ZSTD_LEVEL: i32 = 3;
/// Below this many rows statistics are computed on the calling thread.
const PAR_MIN_ROWS: usize = 1 << 20;
const ABSENT_FIRST: u32 = u32::MAX;

/// Worker count for intra-column parallel ingest work.
pub(crate) fn ingest_threads() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .clamp(1, 16)
}

#[inline]
fn granule_of(row: usize) -> u32 {
    (row / GRANULE_ROWS) as u32
}

/// Writer-side per-code statistics of one part column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CodeStats {
    /// Non-NULL rows per code.
    pub(crate) counts: Vec<u32>,
    /// First granule holding the code (`u32::MAX` when `counts[c] == 0`).
    pub(crate) first_granule: Vec<u32>,
    /// Last granule holding the code (0 when absent).
    pub(crate) last_granule: Vec<u32>,
}

impl CodeStats {
    fn empty(ndv: usize) -> Self {
        Self {
            counts: vec![0; ndv],
            first_granule: vec![ABSENT_FIRST; ndv],
            last_granule: vec![0; ndv],
        }
    }

    #[inline]
    fn visit(&mut self, c: usize, g: u32) {
        self.counts[c] += 1;
        if self.first_granule[c] == ABSENT_FIRST {
            self.first_granule[c] = g;
        }
        self.last_granule[c] = g;
    }
}

/// Per-code row counts and granule spans of `row_codes` (NULL rows, `valid[r] == false`,
/// are skipped). Large inputs split the code space across threads: every thread scans all
/// rows in order but only updates its own code range, so no merge (and no per-thread
/// `ndv`-sized arrays) is needed.
pub(crate) fn compute_code_stats(
    row_codes: &[u32],
    valid: Option<&[bool]>,
    ndv: usize,
) -> CodeStats {
    let threads = ingest_threads();
    if row_codes.len() < PAR_MIN_ROWS || threads == 1 || ndv < threads {
        let mut s = CodeStats::empty(ndv);
        for (r, &c) in row_codes.iter().enumerate() {
            if valid.is_none_or(|v| v[r]) {
                s.visit(c as usize, granule_of(r));
            }
        }
        return s;
    }
    let mut s = CodeStats::empty(ndv);
    let per = ndv.div_ceil(threads);
    std::thread::scope(|scope| {
        let counts = s.counts.chunks_mut(per);
        let firsts = s.first_granule.chunks_mut(per);
        let lasts = s.last_granule.chunks_mut(per);
        for (t, ((cnt, first), last)) in counts.zip(firsts).zip(lasts).enumerate() {
            let lo = (t * per) as u32;
            let hi = lo + cnt.len() as u32;
            scope.spawn(move || {
                for (r, &c) in row_codes.iter().enumerate() {
                    if c < lo || c >= hi || valid.is_some_and(|v| !v[r]) {
                        continue;
                    }
                    let i = (c - lo) as usize;
                    let g = granule_of(r);
                    cnt[i] += 1;
                    if first[i] == ABSENT_FIRST {
                        first[i] = g;
                    }
                    last[i] = g;
                }
            });
        }
    });
    s
}

/// The up to [`TOP_CODES_MAX`] most frequent codes as `(code, count)`, sorted by count
/// descending then code ascending. Codes with no rows are never included.
pub(crate) fn top_codes(counts: &[u32]) -> Vec<(u32, u32)> {
    use std::{cmp::Reverse, collections::BinaryHeap};
    // Min-heap on (count, Reverse(code)): the root is the weakest kept entry.
    let mut heap: BinaryHeap<Reverse<(u32, Reverse<u32>)>> =
        BinaryHeap::with_capacity(TOP_CODES_MAX + 1);
    for (code, &cnt) in counts.iter().enumerate() {
        if cnt == 0 {
            continue;
        }
        let key = (cnt, Reverse(code as u32));
        if heap.len() < TOP_CODES_MAX {
            heap.push(Reverse(key));
        } else if heap.peek().is_some_and(|Reverse(min)| key > *min) {
            heap.pop();
            heap.push(Reverse(key));
        }
    }
    let mut out: Vec<(u32, u32)> = heap
        .into_iter()
        .map(|Reverse((cnt, Reverse(code)))| (code, cnt))
        .collect();
    out.sort_unstable_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    out
}

/// One dictionary block's encoded statistics (counts + granule spans).
pub(crate) struct EncodedStatsBlock {
    pub(crate) max_count: u32,
    pub(crate) row_count: u64,
    pub(crate) counts: Vec<u8>,
    pub(crate) granules: Vec<u8>,
}

fn zstd3(raw: &[u8]) -> Result<Vec<u8>, String> {
    zstd::bulk::compress(raw, STATS_ZSTD_LEVEL).map_err(|e| format!("zstd compress failed: {e}"))
}

/// Encode the counts and granule spans of codes `range` (one dictionary block).
pub(crate) fn encode_stats_block(
    stats: &CodeStats,
    range: std::ops::Range<usize>,
) -> Result<EncodedStatsBlock, String> {
    encode_stats_block_with_opts(stats, range, true)
}

pub(crate) fn encode_stats_block_with_opts(
    stats: &CodeStats,
    range: std::ops::Range<usize>,
    store_counts: bool,
) -> Result<EncodedStatsBlock, String> {
    let mut cnt = if store_counts {
        Vec::with_capacity(range.len() * 2)
    } else {
        Vec::new()
    };
    let mut gr = Vec::with_capacity(range.len() * 3);
    let (mut max_count, mut row_count) = (0u32, 0u64);
    for c in range {
        if store_counts {
            let n = stats.counts[c];
            put_varint(&mut cnt, n as u64);
            max_count = max_count.max(n);
            row_count += n as u64;
        }
        let first = stats.first_granule[c];
        if first == ABSENT_FIRST {
            put_varint(&mut gr, 0);
            put_varint(&mut gr, 0);
        } else {
            put_varint(&mut gr, first as u64 + 1);
            put_varint(&mut gr, (stats.last_granule[c] - first) as u64);
        }
    }
    Ok(EncodedStatsBlock {
        max_count,
        row_count,
        counts: if store_counts {
            zstd3(&cnt)?
        } else {
            Vec::new()
        },
        granules: zstd3(&gr)?,
    })
}

/// Decode `n` varint counts into LE `u32`s, checking they sum to `expected_sum`.
pub(crate) fn decode_counts(raw: &[u8], n: usize, expected_sum: u64) -> Result<Vec<u8>, String> {
    const BAD: &str = "corrupt dictionary counts block";
    let mut out = Vec::with_capacity(n * 4);
    let mut pos = 0usize;
    let mut sum = 0u64;
    for _ in 0..n {
        let c = u32::try_from(get_varint(raw, &mut pos).ok_or(BAD)?).map_err(|_| BAD)?;
        sum += c as u64;
        out.extend_from_slice(&c.to_le_bytes());
    }
    if pos != raw.len() || sum != expected_sum {
        return Err(BAD.into());
    }
    Ok(out)
}

/// Decode `n` granule spans into `n x (first u32 | last u32)` LE, validating every span
/// lies within `num_granules`.
pub(crate) fn decode_granule_spans(
    raw: &[u8],
    n: usize,
    num_granules: u32,
) -> Result<Vec<u8>, String> {
    const BAD: &str = "corrupt dictionary granule-span block";
    let mut out = Vec::with_capacity(n * 8);
    let mut pos = 0usize;
    for _ in 0..n {
        let first1 = get_varint(raw, &mut pos).ok_or(BAD)?;
        let span = get_varint(raw, &mut pos).ok_or(BAD)?;
        let (first, last) = if first1 == 0 {
            if span != 0 {
                return Err(BAD.into());
            }
            (ABSENT_FIRST, 0u32)
        } else {
            let first = first1 - 1;
            let last = first.checked_add(span).ok_or(BAD)?;
            if last >= num_granules as u64 {
                return Err(BAD.into());
            }
            (first as u32, last as u32)
        };
        out.extend_from_slice(&first.to_le_bytes());
        out.extend_from_slice(&last.to_le_bytes());
    }
    if pos != raw.len() {
        return Err(BAD.into());
    }
    Ok(out)
}

/// Where one block's statistics live in the dictionary file.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StatsBlockRef {
    pub(crate) entry_count: u32,
    pub(crate) row_count: u64,
    pub(crate) counts_offset: u64,
    pub(crate) counts_len: u32,
    pub(crate) granules_offset: u64,
    pub(crate) granules_len: u32,
}

/// Read, decompress and decode one stats sub-block, sharing the result through the global
/// block cache (keyed by the file stamp and the sub-block's file offset).
fn load_cached(
    file: &File,
    stamp: FileStamp,
    offset: u64,
    comp_len: u32,
    max_raw: usize,
    decoded_len: usize,
    decode: impl FnOnce(&[u8]) -> Result<Vec<u8>, String>,
) -> Result<Arc<Vec<u8>>, String> {
    let key = BlockKey::new(stamp, offset);
    let cache = block_cache::global();
    if let Some(hit) = cache.and_then(|c| c.get(&key, decoded_len)) {
        return Ok(hit);
    }
    let mut comp = vec![0u8; comp_len as usize];
    file.read_exact_at(&mut comp, offset)
        .map_err(|e| format!("pread dictionary stats at {offset}: {e}"))?;
    let raw = zstd::bulk::decompress(&comp, max_raw)
        .map_err(|e| format!("zstd decompress dictionary stats: {e}"))?;
    let out = Arc::new(decode(&raw)?);
    if out.len() != decoded_len {
        return Err("corrupt dictionary stats block".into());
    }
    Ok(match cache {
        Some(c) => c.insert(key, out),
        None => out,
    })
}

/// Per-code counts of one block as `entry_count` LE `u32`s.
pub(crate) fn load_counts_block(
    file: &File,
    stamp: FileStamp,
    b: &StatsBlockRef,
) -> Result<Arc<Vec<u8>>, String> {
    let n = b.entry_count as usize;
    // Each count is a `u32` varint (at most 5 bytes): bound the decompressed size.
    load_cached(
        file,
        stamp,
        b.counts_offset,
        b.counts_len,
        n.saturating_mul(5),
        n * 4,
        |raw| decode_counts(raw, n, b.row_count),
    )
}

/// Granule spans of one block as `entry_count x (first u32 | last u32)` LE.
pub(crate) fn load_granules_block(
    file: &File,
    stamp: FileStamp,
    b: &StatsBlockRef,
    num_granules: u32,
) -> Result<Arc<Vec<u8>>, String> {
    let n = b.entry_count as usize;
    load_cached(
        file,
        stamp,
        b.granules_offset,
        b.granules_len,
        n.saturating_mul(10),
        n * 8,
        |raw| decode_granule_spans(raw, n, num_granules),
    )
}

/// Decoded granule spans of one dictionary block.
#[derive(Clone)]
pub(crate) struct GranuleSpans(pub(crate) Arc<Vec<u8>>);

impl GranuleSpans {
    /// `(first_granule, last_granule)` of local entry `i`, `None` for a code with no rows.
    #[inline]
    pub(crate) fn get(&self, i: usize) -> Option<(u32, u32)> {
        let b = self.0.get(i * 8..i * 8 + 8)?;
        let first = u32::from_le_bytes(b[0..4].try_into().unwrap());
        let last = u32::from_le_bytes(b[4..8].try_into().unwrap());
        (first != ABSENT_FIRST).then_some((first, last))
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.0.len() / 8
    }
}

/// Read access to the per-code statistics of a dictionary (string `LDK4` or integer
/// `IDK1`). Dictionaries written before `LDK4` report no statistics.
pub(crate) trait CodeStatsView {
    /// Number of codes.
    fn stats_num_codes(&self) -> usize;
    /// Codes per dictionary block.
    fn stats_block_size(&self) -> usize;
    /// Granules of the part, when per-code granule spans are present.
    fn stats_num_granules(&self) -> Option<u32>;
    /// The most frequent codes (see [`top_codes`]); empty without statistics.
    fn top_codes(&self) -> &[(u32, u32)];
    /// Largest per-code row count of block `block_idx`, when known.
    fn block_max_count(&self, block_idx: usize) -> Option<u32>;
    /// Granule spans of block `block_idx`, `None` without statistics.
    fn block_granule_spans(&self, block_idx: usize) -> Result<Option<GranuleSpans>, String>;

    /// `[first_granule, last_granule]` of `code`: `Ok(None)` when the code holds no rows
    /// (or the dictionary has no granule spans); errors on an out-of-range code.
    #[cfg(test)]
    fn code_granule_range(&self, code: u32) -> Result<Option<(u32, u32)>, String> {
        if code as usize >= self.stats_num_codes() {
            return Err(format!("dictionary code {code} out of range"));
        }
        let bs = self.stats_block_size();
        let Some(spans) = self.block_granule_spans(code as usize / bs)? else {
            return Ok(None);
        };
        Ok(spans.get(code as usize % bs))
    }
}

/// Granules that may hold any of `codes` from each code's `[first_granule, last_granule]`
/// span (never a false negative). `Ok(None)` when the dictionary has no granule spans.
pub(crate) fn codes_to_granule_mask(
    view: &dyn CodeStatsView,
    codes: &[u32],
    num_granules: usize,
) -> Result<Option<Vec<bool>>, String> {
    if view.stats_num_granules().is_none() {
        return Ok(None);
    }
    let mut mask = vec![false; num_granules];
    let bs = view.stats_block_size().max(1);
    let mut cur: Option<(usize, GranuleSpans)> = None;
    for &code in codes {
        if code as usize >= view.stats_num_codes() {
            return Err(format!("dictionary code {code} out of range"));
        }
        let b = code as usize / bs;
        if cur.as_ref().is_none_or(|(i, _)| *i != b) {
            let Some(spans) = view.block_granule_spans(b)? else {
                return Ok(None);
            };
            cur = Some((b, spans));
        }
        if let Some((first, last)) = cur.as_ref().unwrap().1.get(code as usize % bs) {
            let lo = (first as usize).min(num_granules);
            let hi = (last as usize + 1).min(num_granules);
            mask[lo..hi].iter_mut().for_each(|m| *m = true);
        }
    }
    Ok(Some(mask))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Codes for `rows` rows where code `c` occurs at rows `r` with `f(r) == c`.
    fn codes_of(rows: usize, f: impl Fn(usize) -> u32) -> Vec<u32> {
        (0..rows).map(f).collect()
    }

    #[test]
    fn stats_parallel_matches_sequential() {
        let rows = PAR_MIN_ROWS + 12_345;
        let codes = codes_of(rows, |r| ((r * 7919) % 1000) as u32);
        let valid: Vec<bool> = (0..rows).map(|r| r % 13 != 0).collect();
        for v in [None, Some(valid.as_slice())] {
            let par = compute_code_stats(&codes, v, 1001);
            let mut seq = CodeStats::empty(1001);
            for (r, &c) in codes.iter().enumerate() {
                if v.is_none_or(|v| v[r]) {
                    seq.visit(c as usize, granule_of(r));
                }
            }
            assert_eq!(par, seq);
            assert_eq!(par.counts[1000], 0);
            assert_eq!(par.first_granule[1000], ABSENT_FIRST);
        }
    }

    #[test]
    fn top_codes_order_and_ties() {
        let counts = [5u32, 9, 0, 9, 1, 5];
        assert_eq!(
            top_codes(&counts),
            vec![(1, 9), (3, 9), (0, 5), (5, 5), (4, 1)]
        );
        let many: Vec<u32> = (0..1000).map(|i| (i % 100) as u32).collect();
        let t = top_codes(&many);
        assert_eq!(t.len(), TOP_CODES_MAX);
        assert_eq!(t[0], (99, 99));
        assert!(t
            .windows(2)
            .all(|w| w[0].1 > w[1].1 || (w[0].1 == w[1].1 && w[0].0 < w[1].0)));
        assert!(top_codes(&[0, 0]).is_empty());
    }

    #[test]
    fn stats_block_roundtrip_and_corruption() {
        let stats = CodeStats {
            counts: vec![3, 0, 7],
            first_granule: vec![2, ABSENT_FIRST, 0],
            last_granule: vec![5, 0, 0],
        };
        let b = encode_stats_block(&stats, 0..3).unwrap();
        assert_eq!((b.max_count, b.row_count), (7, 10));
        let raw = zstd::bulk::decompress(&b.granules, 100).unwrap();
        let dec = GranuleSpans(Arc::new(decode_granule_spans(&raw, 3, 6).unwrap()));
        assert_eq!(dec.len(), 3);
        assert_eq!(dec.get(0), Some((2, 5)));
        assert_eq!(dec.get(1), None);
        assert_eq!(dec.get(2), Some((0, 0)));
        // A span past the part's granule count is rejected.
        assert!(decode_granule_spans(&raw, 3, 5).is_err());
        assert!(decode_granule_spans(&raw, 2, 6).is_err());
        assert!(decode_granule_spans(&[0, 1], 1, 6).is_err());
        let raw = zstd::bulk::decompress(&b.counts, 100).unwrap();
        assert!(decode_counts(&raw, 3, 10).is_ok());
        assert!(decode_counts(&raw, 3, 11).is_err());
    }
}
