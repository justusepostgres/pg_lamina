//! Per-code statistics shared by `LDK4` string dictionaries and `IDK1` integer
//! dictionaries, plus the heavy-code exact granule postings file (`col_<n>.hgrn`).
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
//!
//! `.hgrn` layout. Codes spanning more than `HEAVY_MIN_SPAN` granules get their exact
//! granule list when they are heavy (`count >= HEAVY_MIN_COUNT`), or when they are sparse
//! (at least 2 rows, `count * 16 < span`, so the span is mostly granules without the code).
//! Sparse codes are capped by available RAM (a code count and a total row count, both
//! fixed before the rows are scanned), keeping those whose lists remove the most span
//! granules, and dropped altogether when they would push the payload past
//! `HGRN_SPARSE_MAX_RAW`:
//!
//! ```text
//! magic "LHG1" | num_granules u32 | num_codes u32 | payload_raw_len u32 | payload_comp_len u32
//! | table: num_codes x (code u32 | offset u32 | len u32)    (codes strictly ascending)
//! | Zstd-3(payload): per code, `len` bytes of delta varints of ascending granule ids
//! ```

use std::{fs::File, os::unix::fs::FileExt, sync::Arc};

use crate::format_v2::{
    block_cache::{self, effective_ram_bytes, BlockKey},
    get_varint, put_varint,
    raw::FileStamp,
    GRANULE_ROWS,
};

/// Top codes kept in a dictionary header. One more than 64 so that at least 64 non-empty
/// codes survive when the empty string is among them.
pub(crate) const TOP_CODES_MAX: usize = 65;
/// `.hgrn`: minimum rows for a code to get an exact granule list.
pub(crate) const HEAVY_MIN_COUNT: u32 = 256;
/// `.hgrn`: minimum `last_granule - first_granule` (exclusive) for an exact granule list.
pub(crate) const HEAVY_MIN_SPAN: u32 = 32;
pub(crate) const STATS_ZSTD_LEVEL: i32 = 3;
const HGRN_MAGIC: &[u8; 4] = b"LHG1";
const HGRN_FIXED: usize = 4 + 4 * 4;
const HGRN_ENTRY: usize = 12;
/// Upper bound on a decompressed `.hgrn` payload (sanity cap for corrupt headers).
const HGRN_MAX_RAW: usize = 256 << 20;
/// Largest payload that may include sparse wide-span codes; past it only heavy codes are
/// written. Small so the resident file stays small on any host serving the part.
const HGRN_SPARSE_MAX_RAW: usize = 12 << 20;
const _: () = assert!(HGRN_SPARSE_MAX_RAW <= HGRN_MAX_RAW);
/// A sparse code's span must exceed this many times its row count.
const SPARSE_SPAN_FACTOR: u32 = 16;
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
    let mut cnt = Vec::with_capacity(range.len() * 2);
    let mut gr = Vec::with_capacity(range.len() * 3);
    let (mut max_count, mut row_count) = (0u32, 0u64);
    for c in range {
        let n = stats.counts[c];
        put_varint(&mut cnt, n as u64);
        max_count = max_count.max(n);
        row_count += n as u64;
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
        counts: zstd3(&cnt)?,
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

/// Granules that may hold any of `codes`: exact postings from `heavy` where present,
/// otherwise each code's `[first_granule, last_granule]` span (never a false negative).
/// `Ok(None)` when the dictionary has no granule spans (callers scan every granule).
pub(crate) fn codes_to_granule_mask(
    view: &dyn CodeStatsView,
    heavy: Option<&HeavyGranules>,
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
        if let Some(h) = heavy {
            if h.for_each_granule(code, |g| {
                if let Some(m) = mask.get_mut(g as usize) {
                    *m = true;
                }
            })? {
                continue;
            }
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

/// Sparse wide-span code budget from the RAM available to this process (cgroup limits
/// included): `(most codes, most rows over all chosen codes)`. A code's postings are at
/// most its row count, so the second bounds the `(slot, granule)` pairs of the scan.
fn sparse_budget(ram: Option<u64>) -> SparseBudget {
    const GIB: u64 = 1 << 30;
    let (code_cap, posting_budget) = match ram {
        Some(r) if r <= 4 * GIB => (32_000, 2_000_000),
        Some(_) => (250_000, 8_000_000),
        None => (64_000, 4_000_000),
    };
    SparseBudget {
        code_cap,
        posting_budget,
    }
}

/// Limits on the sparse wide-span codes of one `.hgrn` file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SparseBudget {
    /// Most sparse codes.
    code_cap: usize,
    /// Most rows (an upper bound on postings) summed over the sparse codes.
    posting_budget: usize,
}

/// Encode the `.hgrn` exact granule postings for every heavy wide-span code and the
/// sparse wide-span codes that fit, or `None` when no code qualifies.
pub(crate) fn encode_heavy_granules(
    row_codes: &[u32],
    valid: Option<&[bool]>,
    stats: &CodeStats,
) -> Result<Option<Vec<u8>>, String> {
    encode_heavy_granules_with(
        row_codes,
        valid,
        stats,
        sparse_budget(effective_ram_bytes()),
        HGRN_SPARSE_MAX_RAW,
    )
}

/// Granule-range worker of [`encode_heavy_granules_with`]: `(slot, granule)` pairs of
/// granules `range` in granule order. `last_seen` uses `T` (`u16` when every granule id
/// fits below `T`'s `absent` marker, halving the per-thread scratch).
fn heavy_pairs<T: Copy + PartialEq>(
    row_codes: &[u32],
    valid: Option<&[bool]>,
    slot: &[u32],
    range: std::ops::Range<usize>,
    n_heavy: usize,
    absent: T,
    id: impl Fn(usize) -> T,
) -> Vec<(u32, u32)> {
    let mut last_seen = vec![absent; n_heavy];
    let mut pairs = Vec::new();
    for g in range {
        let gid = id(g);
        let start = g * GRANULE_ROWS;
        let end = (start + GRANULE_ROWS).min(row_codes.len());
        for r in start..end {
            if valid.is_some_and(|v| !v[r]) {
                continue;
            }
            let h = slot[row_codes[r] as usize];
            if h != u32::MAX && last_seen[h as usize] != gid {
                last_seen[h as usize] = gid;
                pairs.push((h, g as u32));
            }
        }
    }
    pairs
}

/// [`encode_heavy_granules`] with an explicit sparse-code budget and sparse payload cap.
fn encode_heavy_granules_with(
    row_codes: &[u32],
    valid: Option<&[bool]>,
    stats: &CodeStats,
    budget: SparseBudget,
    sparse_max_raw: usize,
) -> Result<Option<Vec<u8>>, String> {
    let span = |c: usize| stats.last_granule[c].saturating_sub(stats.first_granule[c]);
    let wide = |c: usize| span(c) > HEAVY_MIN_SPAN && stats.first_granule[c] != ABSENT_FIRST;
    let is_heavy = |c: usize| stats.counts[c] >= HEAVY_MIN_COUNT && wide(c);
    let mut sparse: Vec<u32> = (0..stats.counts.len() as u32)
        .filter(|&c| {
            let c = c as usize;
            let n = stats.counts[c];
            (2..HEAVY_MIN_COUNT).contains(&n)
                && wide(c)
                && n.saturating_mul(SPARSE_SPAN_FACTOR) < span(c)
        })
        .collect();
    // Keep the codes whose lists remove the most span granules, within both budgets, so
    // the scan below produces at most `posting_budget` sparse postings.
    let gain = |c: u32| span(c as usize) - stats.counts[c as usize];
    let by_gain = |a: &u32, b: &u32| gain(*b).cmp(&gain(*a)).then(a.cmp(b));
    if sparse.len() > budget.code_cap {
        sparse.select_nth_unstable_by(budget.code_cap, by_gain);
        sparse.truncate(budget.code_cap);
    }
    sparse.sort_unstable_by(by_gain);
    let mut postings = 0usize;
    let taken = sparse
        .iter()
        .take_while(|&&c| {
            let next = postings.saturating_add(stats.counts[c as usize] as usize);
            let fits = next <= budget.posting_budget;
            if fits {
                postings = next;
            }
            fits
        })
        .count();
    sparse.truncate(taken);
    let mut heavy: Vec<u32> = (0..stats.counts.len() as u32)
        .filter(|&c| is_heavy(c as usize))
        .collect();
    heavy.extend_from_slice(&sparse);
    drop(sparse);
    heavy.sort_unstable();
    if heavy.is_empty() {
        return Ok(None);
    }
    let num_granules = row_codes.len().div_ceil(GRANULE_ROWS);
    let mut slot = vec![u32::MAX; stats.counts.len()];
    for (i, &c) in heavy.iter().enumerate() {
        slot[c as usize] = i as u32;
    }
    // Granule-range chunks in parallel; each emits (heavy slot, granule) pairs in granule
    // order, so concatenating chunks keeps every code's postings ascending.
    let threads = if row_codes.len() < PAR_MIN_ROWS {
        1
    } else {
        ingest_threads()
    };
    let per = num_granules.div_ceil(threads).max(1);
    let slot = &slot;
    let n_heavy = heavy.len();
    let narrow_ids = num_granules < u16::MAX as usize;
    let chunk_pairs: Vec<Vec<(u32, u32)>> = std::thread::scope(|s| {
        let handles: Vec<_> = (0..num_granules.div_ceil(per))
            .map(|t| {
                s.spawn(move || {
                    let range = t * per..((t + 1) * per).min(num_granules);
                    if narrow_ids {
                        heavy_pairs(row_codes, valid, slot, range, n_heavy, u16::MAX, |g| {
                            g as u16
                        })
                    } else {
                        heavy_pairs(row_codes, valid, slot, range, n_heavy, u32::MAX, |g| {
                            g as u32
                        })
                    }
                })
            })
            .collect();
        let results: Vec<_> = handles.into_iter().map(|h| h.join()).collect();
        results
            .into_iter()
            .map(|r| r.map_err(|_| "hgrn worker panicked".to_string()))
            .collect::<Result<Vec<_>, String>>()
    })?;
    let mut lists: Vec<Vec<u32>> = vec![Vec::new(); heavy.len()];
    for pairs in &chunk_pairs {
        for &(h, g) in pairs {
            lists[h as usize].push(g);
        }
    }
    drop(chunk_pairs);
    let entries: Vec<(u32, &[u32])> = heavy
        .iter()
        .copied()
        .zip(lists.iter().map(Vec::as_slice))
        .collect();
    if let Some(img) = encode_hgrn(num_granules, &entries, sparse_max_raw)? {
        return Ok(Some(img));
    }
    // Too large with sparse codes: heavy codes alone, under the reader's cap.
    let heavy_only: Vec<(u32, &[u32])> = entries
        .into_iter()
        .filter(|&(c, _)| is_heavy(c as usize))
        .collect();
    if heavy_only.is_empty() {
        return Ok(None);
    }
    encode_hgrn(num_granules, &heavy_only, HGRN_MAX_RAW)
}

/// The `.hgrn` image of `entries` (ascending codes with their ascending granules), `None`
/// when the payload would exceed `max_raw`.
fn encode_hgrn(
    num_granules: usize,
    entries: &[(u32, &[u32])],
    max_raw: usize,
) -> Result<Option<Vec<u8>>, String> {
    let mut payload = Vec::new();
    let mut table = Vec::with_capacity(entries.len() * HGRN_ENTRY);
    let u32_of = |v: usize| u32::try_from(v).map_err(|_| ".hgrn exceeds 4 GiB".to_string());
    for &(code, list) in entries {
        let start = payload.len();
        let mut prev = 0u32;
        for (i, &g) in list.iter().enumerate() {
            put_varint(&mut payload, if i == 0 { g } else { g - prev } as u64);
            prev = g;
        }
        // Skip `.hgrn` if postings would exceed the cap (falls back to spans).
        if payload.len() > max_raw.min(HGRN_MAX_RAW) {
            return Ok(None);
        }
        table.extend_from_slice(&code.to_le_bytes());
        table.extend_from_slice(&u32_of(start)?.to_le_bytes());
        table.extend_from_slice(&u32_of(payload.len() - start)?.to_le_bytes());
    }
    let comp = zstd3(&payload)?;
    let mut out = Vec::with_capacity(HGRN_FIXED + table.len() + comp.len());
    out.extend_from_slice(HGRN_MAGIC);
    for v in [
        u32_of(num_granules)?,
        u32_of(entries.len())?,
        u32_of(payload.len())?,
        u32_of(comp.len())?,
    ] {
        out.extend_from_slice(&v.to_le_bytes());
    }
    out.extend_from_slice(&table);
    out.extend_from_slice(&comp);
    Ok(Some(out))
}

/// A loaded `.hgrn` file (small: fully resident, postings decoded on demand).
#[derive(Debug)]
pub(crate) struct HeavyGranules {
    num_granules: u32,
    /// `(code, offset, len)` into `payload`, codes strictly ascending.
    table: Vec<(u32, u32, u32)>,
    payload: Vec<u8>,
}

/// Decompress a zstd frame that should hold exactly `raw_len` bytes. Memory grows with the
/// bytes actually produced (reserving at most 64x the compressed size up front), so a tiny
/// corrupt frame cannot make the header's `raw_len` allocate; output past `raw_len` is cut
/// off (the caller's length check then rejects it).
fn decompress_bounded(comp: &[u8], raw_len: usize) -> Result<Vec<u8>, String> {
    use std::io::Read;
    let reserve = (comp.len() as u64)
        .saturating_mul(64)
        .saturating_add(65_536)
        .min(raw_len as u64) as usize;
    let mut out = Vec::with_capacity(reserve);
    zstd::stream::read::Decoder::new(comp)
        .map_err(|e| format!("zstd decompress .hgrn: {e}"))?
        .take(raw_len as u64 + 1)
        .read_to_end(&mut out)
        .map_err(|e| format!("zstd decompress .hgrn: {e}"))?;
    Ok(out)
}

impl HeavyGranules {
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, String> {
        const BAD: &str = "corrupt .hgrn file";
        if bytes.len() < HGRN_FIXED || &bytes[..4] != HGRN_MAGIC {
            return Err(BAD.into());
        }
        let rd = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap());
        let num_granules = rd(4);
        let num_codes = rd(8) as usize;
        let raw_len = rd(12) as usize;
        let comp_len = rd(16) as usize;
        let table_len = num_codes.checked_mul(HGRN_ENTRY).ok_or(BAD)?;
        let total = HGRN_FIXED
            .checked_add(table_len)
            .and_then(|n| n.checked_add(comp_len))
            .ok_or(BAD)?;
        // Every posting is at most 5 varint bytes and a list holds at most `num_granules`.
        let max_raw = num_codes
            .checked_mul(num_granules as usize)
            .and_then(|n| n.checked_mul(5))
            .unwrap_or(usize::MAX)
            .min(HGRN_MAX_RAW);
        if total != bytes.len() || raw_len > max_raw {
            return Err(BAD.into());
        }
        let mut table = Vec::with_capacity(num_codes);
        let mut prev_code: Option<u32> = None;
        let mut expect_off = 0usize;
        for i in 0..num_codes {
            let at = HGRN_FIXED + i * HGRN_ENTRY;
            let (code, off, len) = (rd(at), rd(at + 4), rd(at + 8));
            if prev_code.is_some_and(|p| p >= code)
                || off as usize != expect_off
                || len == 0
                || (len as usize) > raw_len - expect_off
            {
                return Err(BAD.into());
            }
            expect_off += len as usize;
            prev_code = Some(code);
            table.push((code, off, len));
        }
        if expect_off != raw_len {
            return Err(BAD.into());
        }
        let payload = decompress_bounded(&bytes[HGRN_FIXED + table_len..], raw_len)?;
        if payload.len() != raw_len {
            return Err(BAD.into());
        }
        Ok(Self {
            num_granules,
            table,
            payload,
        })
    }

    #[cfg(test)]
    pub(crate) fn num_codes(&self) -> usize {
        self.table.len()
    }

    /// `true` when `code` has exact postings.
    #[cfg(test)]
    pub(crate) fn contains(&self, code: u32) -> bool {
        self.table.binary_search_by_key(&code, |e| e.0).is_ok()
    }

    /// Call `f(granule)` for every granule holding `code`, ascending. Returns `Ok(false)`
    /// (without calling `f`) when `code` has no exact postings.
    pub(crate) fn for_each_granule(
        &self,
        code: u32,
        mut f: impl FnMut(u32),
    ) -> Result<bool, String> {
        const BAD: &str = "corrupt .hgrn postings";
        let Ok(i) = self.table.binary_search_by_key(&code, |e| e.0) else {
            return Ok(false);
        };
        let (_, off, len) = self.table[i];
        let list = &self.payload[off as usize..(off + len) as usize];
        let mut pos = 0usize;
        let mut g = 0u64;
        let mut first = true;
        while pos < list.len() {
            let d = get_varint(list, &mut pos).ok_or(BAD)?;
            if !first && d == 0 {
                return Err(BAD.into());
            }
            g = g.checked_add(d).ok_or(BAD)?;
            if g >= self.num_granules as u64 {
                return Err(BAD.into());
            }
            first = false;
            f(g as u32);
        }
        Ok(true)
    }

    /// Exact ascending granule list of `code`, when present.
    #[cfg(test)]
    pub(crate) fn granules(&self, code: u32) -> Result<Option<Vec<u32>>, String> {
        let mut out = Vec::new();
        Ok(self.for_each_granule(code, |g| out.push(g))?.then_some(out))
    }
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

    #[test]
    fn heavy_granules_exact_postings() {
        let g = GRANULE_ROWS;
        let rows = g * 100;
        // Code 0: rows in granules 0, 50 and 99 (heavy, wide). Code 1: everywhere else.
        // Code 2: 300 rows in granule 3 only (heavy but narrow).
        let codes = codes_of(rows, |r| {
            let gi = r / g;
            let off = r % g;
            if (gi == 0 || gi == 50 || gi == 99) && off < 100 {
                0
            } else if gi == 3 && off >= 1000 && off < 1300 {
                2
            } else {
                1
            }
        });
        let stats = compute_code_stats(&codes, None, 3);
        let img = encode_heavy_granules(&codes, None, &stats)
            .unwrap()
            .unwrap();
        let h = HeavyGranules::decode(&img).unwrap();
        assert_eq!(h.num_codes(), 2);
        assert_eq!(h.granules(0).unwrap(), Some(vec![0, 50, 99]));
        assert_eq!(h.granules(1).unwrap().unwrap().len(), 100);
        assert!(!h.contains(2));
        assert_eq!(h.granules(2).unwrap(), None);
        // Corruption: truncated, bad magic, non-ascending table, huge raw length.
        assert!(HeavyGranules::decode(&img[..img.len() - 1]).is_err());
        let mut bad = img.clone();
        bad[0] = b'X';
        assert!(HeavyGranules::decode(&bad).is_err());
        let mut bad = img.clone();
        bad[HGRN_FIXED..HGRN_FIXED + 4].copy_from_slice(&5u32.to_le_bytes());
        assert!(HeavyGranules::decode(&bad).is_err());
        let mut bad = img.clone();
        bad[12..16].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(HeavyGranules::decode(&bad).is_err());
        let mut bad = img.clone();
        bad[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(HeavyGranules::decode(&bad).is_err());
        // A tiny frame whose header claims ~200 MiB: rejected without reserving it.
        let comp = zstd::bulk::compress(&[1u8; 10], 3).unwrap();
        let raw_len = 200u32 << 20;
        let mut huge = Vec::new();
        huge.extend_from_slice(HGRN_MAGIC);
        for v in [u32::MAX, 1, raw_len, comp.len() as u32, 0, 0, raw_len] {
            huge.extend_from_slice(&v.to_le_bytes());
        }
        huge.extend_from_slice(&comp);
        assert!(HeavyGranules::decode(&huge).is_err());
        let out = super::decompress_bounded(&comp, raw_len as usize).unwrap();
        assert_eq!(out.len(), 10);
        assert!(out.capacity() < 1 << 20, "reserved {}", out.capacity());
        // Past the 256 MiB cap: rejected from the header alone.
        huge[12..16].copy_from_slice(&((256u32 << 20) + 1).to_le_bytes());
        assert!(HeavyGranules::decode(&huge).is_err());
        // Highly compressible payloads (far past 64x) still decode exactly, and output
        // longer than `raw_len` is cut off for the length check.
        let ones = vec![1u8; 4 << 20];
        let comp = zstd::bulk::compress(&ones, 3).unwrap();
        assert!(comp.len() * 64 < ones.len());
        assert_eq!(super::decompress_bounded(&comp, ones.len()).unwrap(), ones);
        assert_eq!(super::decompress_bounded(&comp, 100).unwrap().len(), 101);
        // No heavy codes: no file.
        let few = codes_of(1000, |r| (r % 3) as u32);
        let s = compute_code_stats(&few, None, 3);
        assert!(encode_heavy_granules(&few, None, &s).unwrap().is_none());
    }

    /// 102 granules: code 0 fills every row except two rows of each sparse code `c >= 1`,
    /// placed in granules `c` and `c + 100 / c` (span `100 / c`).
    fn sparse_codes(n_sparse: u32) -> (Vec<u32>, CodeStats) {
        let g = GRANULE_ROWS;
        let mut codes = vec![0u32; g * 102];
        for c in 1..=n_sparse {
            let (a, b) = (c as usize, c as usize + 100 / c as usize);
            codes[a * g + c as usize] = c;
            codes[b * g + c as usize] = c;
        }
        let stats = compute_code_stats(&codes, None, n_sparse as usize + 1);
        (codes, stats)
    }

    #[test]
    fn sparse_wide_codes_get_exact_postings() {
        let (codes, stats) = sparse_codes(3);
        // Code 1: count 2, span 100; code 2: span 50; code 3: span 33, just past both
        // thresholds (`HEAVY_MIN_SPAN` and `2 * SPARSE_SPAN_FACTOR`, both 32).
        assert_eq!((stats.counts[1], span_of(&stats, 1)), (2, 100));
        let h = HeavyGranules::decode(
            &encode_heavy_granules(&codes, None, &stats)
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(h.granules(0).unwrap().unwrap().len(), 102);
        assert_eq!(h.granules(1).unwrap(), Some(vec![1, 101]));
        assert_eq!(h.granules(2).unwrap(), Some(vec![2, 52]));
        assert_eq!(h.granules(3).unwrap(), Some(vec![3, 36]));
        // Intermediate granules of the span are pruned.
        let mask = |code: u32| {
            let mut m = vec![false; 102];
            h.for_each_granule(code, |g| m[g as usize] = true).unwrap();
            m
        };
        let m1 = mask(1);
        assert_eq!(m1.iter().filter(|&&b| b).count(), 2);
        assert!(m1[1] && m1[101] && !m1[50]);
        let m3 = mask(3);
        assert!(m3[3] && m3[36] && (4..36).all(|g| !m3[g]));
    }

    fn span_of(stats: &CodeStats, c: usize) -> u32 {
        stats.last_granule[c] - stats.first_granule[c]
    }

    #[test]
    fn sparse_codes_respect_cap_and_payload_fallback() {
        let (codes, stats) = sparse_codes(3);
        // Cap 1: only the code removing the most span granules (code 1) is kept.
        let h = HeavyGranules::decode(
            &encode_heavy_granules_with(&codes, None, &stats, cap(1), HGRN_SPARSE_MAX_RAW)
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert!(h.contains(0) && h.contains(1));
        assert!(!h.contains(2) && !h.contains(3));
        // Cap 0: heavy codes only.
        let h = HeavyGranules::decode(
            &encode_heavy_granules_with(&codes, None, &stats, cap(0), HGRN_SPARSE_MAX_RAW)
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(h.num_codes(), 1);
        // A sparse payload cap smaller than the combined postings: heavy codes only.
        let h = HeavyGranules::decode(
            &encode_heavy_granules_with(&codes, None, &stats, cap(10), 103)
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(h.num_codes(), 1);
        assert!(h.contains(0));
        // Without heavy codes (code 0 rows NULL) the fallback writes nothing.
        let valid: Vec<bool> = codes.iter().map(|&c| c != 0).collect();
        let s = compute_code_stats(&codes, Some(&valid), 4);
        assert_eq!(s.counts[0], 0);
        let img =
            encode_heavy_granules_with(&codes, Some(&valid), &s, cap(10), HGRN_SPARSE_MAX_RAW)
                .unwrap()
                .unwrap();
        assert_eq!(HeavyGranules::decode(&img).unwrap().num_codes(), 3);
        assert!(
            encode_heavy_granules_with(&codes, Some(&valid), &s, cap(10), 1)
                .unwrap()
                .is_none()
        );
    }

    /// A code cap with no row budget.
    fn cap(code_cap: usize) -> SparseBudget {
        SparseBudget {
            code_cap,
            posting_budget: usize::MAX,
        }
    }

    #[test]
    fn sparse_budget_from_ram() {
        const GIB: u64 = 1 << 30;
        let b = |code_cap, posting_budget| SparseBudget {
            code_cap,
            posting_budget,
        };
        assert_eq!(sparse_budget(Some(2 * GIB)), b(32_000, 2_000_000));
        // Exactly 4 GiB is a small host.
        assert_eq!(sparse_budget(Some(4 * GIB)), b(32_000, 2_000_000));
        assert_eq!(sparse_budget(Some(4 * GIB + 1)), b(250_000, 8_000_000));
        assert_eq!(sparse_budget(Some(16 * GIB)), b(250_000, 8_000_000));
        assert_eq!(sparse_budget(None), b(64_000, 4_000_000));
    }

    /// 102 granules: code 0 fills every row except four rows of each sparse code `c` in
    /// `1..=n_sparse`, in granules `c`, `c + 33`, `c + 66` and `c + 80` (equal counts and
    /// equal gains).
    fn uniform_sparse_codes(n_sparse: u32) -> (Vec<u32>, CodeStats) {
        let g = GRANULE_ROWS;
        let mut codes = vec![0u32; g * 102];
        for c in 1..=n_sparse {
            for off in [0, 33, 66, 80] {
                codes[(c as usize + off) * g + c as usize] = c;
            }
        }
        let stats = compute_code_stats(&codes, None, n_sparse as usize + 1);
        (codes, stats)
    }

    /// The row budget stops the sparse selection before the scan: equal gains tie-break by
    /// code, and codes past the budget get no postings.
    #[test]
    fn sparse_posting_budget_bounds_selection() {
        let (codes, stats) = uniform_sparse_codes(20);
        assert_eq!((stats.counts[7], span_of(&stats, 7)), (4, 80));
        let sparse_of = |budget: SparseBudget| {
            let img = encode_heavy_granules_with(&codes, None, &stats, budget, HGRN_SPARSE_MAX_RAW)
                .unwrap()
                .unwrap();
            let h = HeavyGranules::decode(&img).unwrap();
            assert!(h.contains(0));
            (1..=20u32).filter(|&c| h.contains(c)).collect::<Vec<_>>()
        };
        let budget = |code_cap, posting_budget| SparseBudget {
            code_cap,
            posting_budget,
        };
        assert_eq!(sparse_of(budget(100, 20)), (1..=5).collect::<Vec<_>>());
        assert_eq!(sparse_of(budget(100, 23)), (1..=5).collect::<Vec<_>>());
        assert_eq!(sparse_of(budget(3, 1_000)), vec![1, 2, 3]);
        assert_eq!(sparse_of(budget(100, 3)), Vec::<u32>::new());
        assert_eq!(sparse_of(budget(100, 1_000)).len(), 20);
        // Higher gains come first whatever the code order.
        let (codes, stats) = sparse_codes(3);
        let img = encode_heavy_granules_with(&codes, None, &stats, budget(100, 4), usize::MAX)
            .unwrap()
            .unwrap();
        let h = HeavyGranules::decode(&img).unwrap();
        assert!(h.contains(1) && h.contains(2) && !h.contains(3));
    }

    /// Sparse postings past 12 MiB fall back to heavy codes only.
    #[test]
    fn sparse_payload_cap_is_12_mib() {
        assert_eq!(HGRN_SPARSE_MAX_RAW, 12 << 20);
        // One-byte delta varints: payload bytes equal postings.
        let over: Vec<u32> = (0..(12u32 << 20) + 1).collect();
        assert!(encode_hgrn(over.len(), &[(1, &over)], HGRN_SPARSE_MAX_RAW)
            .unwrap()
            .is_none());
        let at = &over[..12 << 20];
        assert!(encode_hgrn(at.len(), &[(1, at)], HGRN_SPARSE_MAX_RAW)
            .unwrap()
            .is_some());
    }
}
