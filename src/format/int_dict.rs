//! Sorted integer dictionaries (`col_<n>.idict`, magic `IDK1`) for `IntDictU16` /
//! `IntDictU32` columns.
//!
//! Distinct non-NULL values of an integer-family column (`I16`, `I32`, `I64`, `Date32`,
//! `TsMicro`, all widened to `i64`) are stored ascending, so code order equals value order.
//! The column's `.bin` holds one `u16` / `u32` code per row in the same granule layout as
//! string dictionary codes (`flags | optional null bitmap | LE codes`), and its `.mm` keeps
//! exact zone maps of the real values, so every zone-map path works unchanged.
//!
//! ```text
//! magic "IDK1" | flags u8 (0) | total_count u32 | block_size u32 | num_blocks u32
//! | num_granules u32 | top_n u32
//! | top codes: top_n x (code u32 | count u32)          (count desc, code asc; top_n <= 65)
//! | index: num_blocks x (vals_offset u64 | vals_len u32 | first_value i64 | max_count u32
//! |                      | row_count u64 | counts_offset u64 | counts_len u32
//! |                      | granules_offset u64 | granules_len u32)
//! | value blocks: Zstd-3((entry_count - 1) x varint(v[i] - v[i - 1]))
//! | counts blocks | granule-span blocks                 (see `code_stats`)
//! ```
//!
//! Value blocks are decoded into `entry_count` LE `i64`s and shared through the global
//! [`block_cache`]. Nothing is pinned for the dictionary's lifetime: row-wise expansion
//! holds the blocks it touched in a caller-owned [`HeldBlocks`] for the length of one scan,
//! so hot lookups stay an index computation and a load.

use std::{
    fs::File,
    os::unix::fs::FileExt,
    path::Path,
    sync::{Arc, Mutex},
};

use crate::format::{
    block_cache::{self, BlockKey},
    code_stats::{
        self, CodeStats, CodeStatsView, GranuleSpans, StatsBlockRef, STATS_ZSTD_LEVEL,
        TOP_CODES_MAX,
    },
    dict::{self, BlockCounts, DICT_BLOCK_ENTRIES},
    get_varint, put_varint,
    raw::{bit_is_set, open_cached_bin_file, FileStamp},
};

const MAGIC: &[u8; 4] = b"IDK1";
/// Flag bit 0 set when per-code row counts and top-code summaries are omitted.
const FLAG_NO_COUNTS: u8 = 1;
const FIXED_HEADER: usize = 4 + 1 + 4 * 5;
const INDEX_ENTRY: usize = 8 + 4 + 8 + 4 + 8 + 8 + 4 + 8 + 4;
const LOAD_LOCK_STRIPES: usize = 32;
/// Value blocks one scan has loaded, by block index (see
/// [`IntDictionary::expand_granule`]). Dropped with the scan's cursor.
pub(crate) type HeldBlocks = Vec<Option<Arc<Vec<u8>>>>;

#[derive(Debug, Clone, Copy)]
struct IndexEntry {
    vals_offset: u64,
    vals_len: u32,
    first_value: i64,
    max_count: u32,
    stats: StatsBlockRef,
}

/// An opened `IDK1` dictionary: the header is resident, value / stats blocks load on
/// demand.
pub(crate) struct IntDictionary {
    file: Arc<File>,
    stamp: FileStamp,
    count: usize,
    block_size: usize,
    num_granules: u32,
    has_counts: bool,
    top_codes: Vec<(u32, u32)>,
    blocks: Vec<IndexEntry>,
    load_locks: Box<[Mutex<()>]>,
}

impl std::fmt::Debug for IntDictionary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IntDictionary")
            .field("count", &self.count)
            .field("blocks", &self.blocks.len())
            .finish()
    }
}

#[inline]
fn rd_u32(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

#[inline]
fn rd_u64(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

/// Decode one value block (`n` entries starting at `first`) into LE `i64`s, checking the
/// values ascend strictly.
fn decode_value_block(raw: &[u8], n: usize, first: i64) -> Result<Vec<u8>, String> {
    const BAD: &str = "corrupt integer dictionary block";
    let mut out = Vec::with_capacity(n * 8);
    let mut pos = 0usize;
    let mut v = first;
    for i in 0..n {
        if i > 0 {
            let d = get_varint(raw, &mut pos).ok_or(BAD)?;
            if d == 0 {
                return Err(BAD.into());
            }
            v = (v as i128 + d as i128).try_into().map_err(|_| BAD)?;
        }
        out.extend_from_slice(&v.to_le_bytes());
    }
    if pos != raw.len() {
        return Err(BAD.into());
    }
    Ok(out)
}

impl IntDictionary {
    /// Open and validate the header of `col_<n>.idict`.
    pub(crate) fn load(path: &Path) -> Result<Self, String> {
        let file = open_cached_bin_file(path.to_path_buf())?;
        let meta = file
            .metadata()
            .map_err(|e| format!("stat {}: {e}", path.display()))?;
        Self::load_from(file, FileStamp::from_meta(&meta), meta.len())
            .map_err(|e| format!("{e} in {}", path.display()))
    }

    fn load_from(file: Arc<File>, stamp: FileStamp, file_len: u64) -> Result<Self, String> {
        const CORRUPT: &str = "corrupt integer dictionary header";
        if file_len < FIXED_HEADER as u64 {
            return Err(CORRUPT.into());
        }
        let mut head = [0u8; FIXED_HEADER];
        file.read_exact_at(&mut head, 0)
            .map_err(|e| format!("read integer dictionary header: {e}"))?;
        if &head[..4] != MAGIC || head[4] & !FLAG_NO_COUNTS != 0 {
            return Err(CORRUPT.into());
        }
        let has_counts = head[4] & FLAG_NO_COUNTS == 0;
        let count = rd_u32(&head, 5) as usize;
        let block_size = rd_u32(&head, 9) as usize;
        let num_blocks = rd_u32(&head, 13) as usize;
        let num_granules = rd_u32(&head, 17);
        let top_n = rd_u32(&head, 21) as usize;
        if !dict::valid_block_geometry(count, block_size, num_blocks)
            || top_n > TOP_CODES_MAX
            || (!has_counts && top_n != 0)
        {
            return Err(CORRUPT.into());
        }
        // Bound every allocation by the file size before reading.
        let index_at = FIXED_HEADER + top_n * 8;
        let index_len = num_blocks.checked_mul(INDEX_ENTRY).ok_or(CORRUPT)?;
        if (index_at as u64).saturating_add(index_len as u64) > file_len {
            return Err(CORRUPT.into());
        }
        let mut buf = vec![0u8; top_n * 8 + index_len];
        file.read_exact_at(&mut buf, FIXED_HEADER as u64)
            .map_err(|e| format!("read integer dictionary index: {e}"))?;
        let top_codes: Vec<(u32, u32)> = buf[..top_n * 8]
            .as_chunks::<8>()
            .0
            .iter()
            .map(|c| (rd_u32(c, 0), rd_u32(c, 4)))
            .collect();
        if top_codes.iter().any(|&(c, _)| c as usize >= count) {
            return Err(CORRUPT.into());
        }
        let in_file =
            |off: u64, len: u32| off.checked_add(len as u64).is_some_and(|e| e <= file_len);
        let mut blocks: Vec<IndexEntry> = Vec::with_capacity(num_blocks);
        for (b, e) in buf[top_n * 8..]
            .as_chunks::<INDEX_ENTRY>()
            .0
            .iter()
            .enumerate()
        {
            let entry_count = if b + 1 < num_blocks {
                block_size
            } else {
                count - b * block_size
            } as u32;
            let entry = IndexEntry {
                vals_offset: rd_u64(e, 0),
                vals_len: rd_u32(e, 8),
                first_value: rd_u64(e, 12) as i64,
                max_count: rd_u32(e, 20),
                stats: StatsBlockRef {
                    entry_count,
                    row_count: rd_u64(e, 24),
                    counts_offset: rd_u64(e, 32),
                    counts_len: rd_u32(e, 40),
                    granules_offset: rd_u64(e, 44),
                    granules_len: rd_u32(e, 52),
                },
            };
            if !in_file(entry.vals_offset, entry.vals_len)
                || (has_counts && !in_file(entry.stats.counts_offset, entry.stats.counts_len))
                || (!has_counts
                    && (entry.stats.counts_len != 0
                        || entry.max_count != 0
                        || entry.stats.row_count != 0))
                || !in_file(entry.stats.granules_offset, entry.stats.granules_len)
                || entry.max_count as u64 > entry.stats.row_count
                || blocks
                    .last()
                    .is_some_and(|p| p.first_value >= entry.first_value)
            {
                return Err(CORRUPT.into());
            }
            blocks.push(entry);
        }
        Ok(Self {
            file,
            stamp,
            count,
            block_size,
            num_granules,
            has_counts,
            top_codes,
            load_locks: (0..LOAD_LOCK_STRIPES).map(|_| Mutex::new(())).collect(),
            blocks,
        })
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.count
    }

    #[inline]
    pub(crate) fn num_blocks(&self) -> usize {
        self.blocks.len()
    }

    /// Codes held by block `idx`.
    #[inline]
    pub(crate) fn block_codes(&self, idx: usize) -> std::ops::Range<u32> {
        let start = idx * self.block_size;
        start as u32..(start + self.block_size).min(self.count) as u32
    }

    /// Smallest value of block `idx`, from the resident index.
    #[inline]
    pub(crate) fn block_first_value(&self, idx: usize) -> i64 {
        self.blocks[idx].first_value
    }

    /// Non-NULL rows of the part.
    pub(crate) fn total_code_rows(&self) -> u64 {
        self.blocks.iter().map(|e| e.stats.row_count).sum()
    }

    /// Block `idx`'s values as `entry_count` LE `i64`s, shared through the block cache.
    pub(crate) fn load_block(&self, idx: usize) -> Result<Arc<Vec<u8>>, String> {
        let e = self
            .blocks
            .get(idx)
            .ok_or("integer dictionary block out of range")?;
        let key = BlockKey::new(self.stamp, e.vals_offset);
        let want = e.stats.entry_count as usize * 8;
        let cache = block_cache::global();
        if let Some(hit) = cache.and_then(|c| c.get(&key, want)) {
            return Ok(hit);
        }
        let _guard = self.load_locks[idx % LOAD_LOCK_STRIPES]
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(hit) = cache.and_then(|c| c.get(&key, want)) {
            return Ok(hit);
        }
        let n = e.stats.entry_count as usize;
        let mut comp = vec![0u8; e.vals_len as usize];
        self.file
            .read_exact_at(&mut comp, e.vals_offset)
            .map_err(|err| format!("pread integer dictionary at {}: {err}", e.vals_offset))?;
        // Each delta is a `u64` varint (at most 10 bytes).
        let raw = zstd::bulk::decompress(&comp, n.saturating_sub(1).saturating_mul(10))
            .map_err(|err| format!("zstd decompress integer dictionary: {err}"))?;
        let out = Arc::new(decode_value_block(&raw, n, e.first_value)?);
        if let Some(next) = self.blocks.get(idx + 1) {
            let last = i64::from_le_bytes(out[out.len() - 8..].try_into().unwrap());
            if last >= next.first_value {
                return Err("integer dictionary blocks overlap".into());
            }
        }
        Ok(match cache {
            Some(c) => c.insert(key, out),
            None => out,
        })
    }

    /// Value of `code`.
    #[inline]
    #[cfg(test)]
    pub(crate) fn value(&self, code: u32) -> Result<i64, String> {
        self.value_unpinned(code)
    }

    /// `Ok(Ok(code))` when `v` is present, else `Ok(Err(insertion_point))` (the first code
    /// whose value is greater than `v`). Reads at most one block, through the block cache.
    pub(crate) fn search(&self, v: i64) -> Result<Result<u32, u32>, String> {
        self.search_unpinned(v)
    }

    /// Block holding `code`.
    #[inline]
    pub(crate) fn block_of(&self, code: u32) -> usize {
        code as usize / self.block_size
    }

    /// Value of `code`, reading its block through the block cache.
    pub(crate) fn value_unpinned(&self, code: u32) -> Result<i64, String> {
        if code as usize >= self.count {
            return Err(format!("integer dictionary code {code} out of range"));
        }
        let b = self.load_block(self.block_of(code))?;
        let at = (code as usize % self.block_size) * 8;
        let bytes = b
            .get(at..at + 8)
            .ok_or("integer dictionary block shorter than its codes")?;
        Ok(i64::from_le_bytes(bytes.try_into().unwrap()))
    }

    /// [`Self::search`]: the block is read through the block cache.
    pub(crate) fn search_unpinned(&self, v: i64) -> Result<Result<u32, u32>, String> {
        let idx = self.blocks.partition_point(|e| e.first_value <= v);
        let Some(idx) = idx.checked_sub(1) else {
            return Ok(Err(0));
        };
        let b = self.load_block(idx)?;
        let first = self.block_codes(idx).start;
        let vals = b.as_chunks::<8>().0;
        Ok(
            match vals.binary_search_by(|c| i64::from_le_bytes(*c).cmp(&v)) {
                Ok(i) => Ok(first + i as u32),
                Err(i) => Err(first + i as u32),
            },
        )
    }

    /// First code whose value is `>= v` (`strict == false`) or `> v` (`strict`).
    pub(crate) fn lower_bound(&self, v: i64, strict: bool) -> Result<u32, String> {
        Ok(match self.search(v)? {
            Ok(c) if strict => c + 1,
            Ok(c) | Err(c) => c,
        })
    }

    /// `true` when this dictionary stores per-code row counts and top-code summaries.
    #[inline]
    pub(crate) fn has_code_counts(&self) -> bool {
        self.has_counts
    }

    /// Per-code row counts of block `idx`.
    pub(crate) fn block_counts(&self, idx: usize) -> Result<BlockCounts, String> {
        if !self.has_counts {
            return Err("integer dictionary has no code counts".into());
        }
        let e = self
            .blocks
            .get(idx)
            .ok_or("integer dictionary block out of range")?;
        code_stats::load_counts_block(&self.file, self.stamp, &e.stats).map(BlockCounts)
    }

    /// Expand one granule's codes (`flags | optional bitmap | LE codes` of `width` bytes)
    /// into the plain fixed-width layout `flags | optional bitmap | native LE values`.
    /// NULL rows decode to 0. Blocks are loaded once into `held`, which the caller keeps
    /// for the scan (and must only use with this dictionary).
    pub(crate) fn expand_granule(
        &self,
        slice: &[u8],
        rows: usize,
        width: usize,
        native: usize,
        out: &mut Vec<u8>,
        held: &mut HeldBlocks,
    ) -> Result<(), String> {
        let (valid, codes) = decode_int_dict_codes(slice, rows, width)?;
        out.clear();
        out.push(slice[0] & 1);
        if let Some(bm) = valid {
            out.extend_from_slice(bm);
        }
        let at = out.len();
        out.resize(at + rows * native, 0);
        let dst = &mut out[at..];
        if held.len() != self.blocks.len() {
            held.clear();
            held.resize(self.blocks.len(), None);
        }
        let mut cur_block = usize::MAX;
        for r in 0..rows {
            if valid.is_some_and(|bm| !bit_is_set(bm, r)) {
                continue;
            }
            let code = if width == 2 {
                u16::from_le_bytes([codes[r * 2], codes[r * 2 + 1]]) as usize
            } else {
                u32::from_le_bytes(codes[r * 4..r * 4 + 4].try_into().unwrap()) as usize
            };
            if code >= self.count {
                return Err(format!("integer dictionary code {code} out of range"));
            }
            let b = code / self.block_size;
            if b != cur_block {
                if held[b].is_none() {
                    held[b] = Some(self.load_block(b)?);
                }
                cur_block = b;
            }
            let cur = held[cur_block].as_deref().map_or(&[][..], Vec::as_slice);
            let at = (code % self.block_size) * 8;
            let v = cur
                .get(at..at + native)
                .ok_or("integer dictionary block shorter than its codes")?;
            dst[r * native..(r + 1) * native].copy_from_slice(v);
        }
        Ok(())
    }
}

impl CodeStatsView for IntDictionary {
    fn stats_num_codes(&self) -> usize {
        self.count
    }

    fn stats_block_size(&self) -> usize {
        self.block_size
    }

    fn stats_num_granules(&self) -> Option<u32> {
        Some(self.num_granules)
    }

    fn top_codes(&self) -> &[(u32, u32)] {
        &self.top_codes
    }

    fn block_max_count(&self, block_idx: usize) -> Option<u32> {
        if !self.has_counts {
            return None;
        }
        self.blocks.get(block_idx).map(|e| e.max_count)
    }

    fn block_granule_spans(&self, block_idx: usize) -> Result<Option<GranuleSpans>, String> {
        let e = self
            .blocks
            .get(block_idx)
            .ok_or("integer dictionary block out of range")?;
        code_stats::load_granules_block(&self.file, self.stamp, &e.stats, self.num_granules)
            .map(|a| Some(GranuleSpans(a)))
    }
}

/// Split one `IntDictU16` / `IntDictU32` granule (`flags | optional null bitmap | LE
/// codes`) into its validity bitmap and its `rows * width` code bytes.
pub(crate) fn decode_int_dict_codes(
    slice: &[u8],
    rows: usize,
    width: usize,
) -> Result<(Option<&[u8]>, &[u8]), String> {
    const TRUNCATED: &str = "truncated integer dictionary granule";
    let flags = *slice.first().ok_or(TRUNCATED)?;
    let (valid, payload) = if flags & 1 != 0 {
        let bm = rows.div_ceil(8);
        (
            Some(slice.get(1..1 + bm).ok_or(TRUNCATED)?),
            &slice[1 + bm..],
        )
    } else {
        (None, &slice[1..])
    };
    let codes = payload
        .get(..rows.checked_mul(width).ok_or(TRUNCATED)?)
        .ok_or(TRUNCATED)?;
    Ok((valid, codes))
}

/// Encode ascending distinct `vals` with their per-code statistics as an `IDK1` image.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn encode_int_dict(
    vals: &[i64],
    stats: &CodeStats,
    num_granules: u32,
) -> Result<Vec<u8>, String> {
    encode_int_dict_with_counts(vals, stats, num_granules, true)
}

/// Same as [`encode_int_dict`], controlling whether per-code counts and top codes are
/// written into `IDK1`.
pub(crate) fn encode_int_dict_with_counts(
    vals: &[i64],
    stats: &CodeStats,
    num_granules: u32,
    store_counts: bool,
) -> Result<Vec<u8>, String> {
    use rayon::prelude::*;
    if stats.counts.len() != vals.len() {
        return Err("integer dictionary counts length mismatch".into());
    }
    if vals.windows(2).any(|w| w[0] >= w[1]) {
        return Err("integer dictionary values must ascend strictly".into());
    }
    let count = u32::try_from(vals.len()).map_err(|_| "integer dictionary too large")?;
    let blocks: Vec<(Vec<u8>, code_stats::EncodedStatsBlock)> = vals
        .par_chunks(DICT_BLOCK_ENTRIES)
        .enumerate()
        .map(|(bi, chunk)| -> Result<_, String> {
            let mut raw = Vec::with_capacity(chunk.len() * 2);
            for w in chunk.windows(2) {
                put_varint(&mut raw, w[1].wrapping_sub(w[0]) as u64);
            }
            let comp = zstd::bulk::compress(&raw, STATS_ZSTD_LEVEL)
                .map_err(|e| format!("zstd compress failed: {e}"))?;
            let first = bi * DICT_BLOCK_ENTRIES;
            Ok((
                comp,
                code_stats::encode_stats_block_with_opts(
                    stats,
                    first..first + chunk.len(),
                    store_counts,
                )?,
            ))
        })
        .collect::<Result<_, _>>()?;
    let top = if store_counts {
        code_stats::top_codes(&stats.counts)
    } else {
        Vec::new()
    };
    let header_len = FIXED_HEADER + top.len() * 8 + blocks.len() * INDEX_ENTRY;
    let mut out = Vec::with_capacity(header_len);
    out.extend_from_slice(MAGIC);
    out.push(if store_counts { 0 } else { FLAG_NO_COUNTS });
    for v in [
        count,
        DICT_BLOCK_ENTRIES as u32,
        blocks.len() as u32,
        num_granules,
        top.len() as u32,
    ] {
        out.extend_from_slice(&v.to_le_bytes());
    }
    for &(c, n) in &top {
        out.extend_from_slice(&c.to_le_bytes());
        out.extend_from_slice(&n.to_le_bytes());
    }
    let vals_total: u64 = blocks.iter().map(|b| b.0.len() as u64).sum();
    let counts_total: u64 = blocks.iter().map(|b| b.1.counts.len() as u64).sum();
    let mut vals_off = header_len as u64;
    let mut counts_off = vals_off + vals_total;
    let mut gran_off = counts_off + counts_total;
    let len32 = |n: usize| u32::try_from(n).map_err(|_| "integer dictionary block too large");
    for ((comp, st), chunk) in blocks.iter().zip(vals.chunks(DICT_BLOCK_ENTRIES)) {
        out.extend_from_slice(&vals_off.to_le_bytes());
        out.extend_from_slice(&len32(comp.len())?.to_le_bytes());
        out.extend_from_slice(&chunk[0].to_le_bytes());
        out.extend_from_slice(&st.max_count.to_le_bytes());
        out.extend_from_slice(&st.row_count.to_le_bytes());
        out.extend_from_slice(&(if store_counts { counts_off } else { 0u64 }).to_le_bytes());
        out.extend_from_slice(&len32(st.counts.len())?.to_le_bytes());
        out.extend_from_slice(&gran_off.to_le_bytes());
        out.extend_from_slice(&len32(st.granules.len())?.to_le_bytes());
        vals_off += comp.len() as u64;
        counts_off += st.counts.len() as u64;
        gran_off += st.granules.len() as u64;
    }
    debug_assert_eq!(out.len(), header_len);
    for (comp, _) in &blocks {
        out.extend_from_slice(comp);
    }
    for (_, st) in &blocks {
        out.extend_from_slice(&st.counts);
    }
    for (_, st) in &blocks {
        out.extend_from_slice(&st.granules);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::{code_stats::compute_code_stats, GRANULE_ROWS};

    fn write_tmp(name: &str, bytes: &[u8]) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "lamina_idict_{name}_{}_{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("col_0.idict");
        std::fs::write(&p, bytes).unwrap();
        p
    }

    fn sample_vals() -> Vec<i64> {
        let mut v: Vec<i64> = (0..9_000i64)
            .map(|i| i * i * 7919 - 1_000_000_000)
            .collect();
        v.extend([i64::MIN, i64::MAX, 0, -1, 1, i64::MIN + 1, i64::MAX - 1]);
        v.sort_unstable();
        v.dedup();
        v
    }

    #[test]
    fn roundtrip_full_range_search_and_stats() {
        let vals = sample_vals();
        let n = vals.len();
        // Row codes over 5 granules; code c occurs (c % 5 + 1) times.
        let mut codes = Vec::new();
        for c in 0..n as u32 {
            for _ in 0..(c % 5 + 1) {
                codes.push(c);
            }
        }
        let stats = compute_code_stats(&codes, None, n);
        let ng = codes.len().div_ceil(GRANULE_ROWS) as u32;
        let img = encode_int_dict(&vals, &stats, ng).unwrap();
        let d = IntDictionary::load(&write_tmp("rt", &img)).unwrap();
        assert_eq!(d.len(), n);
        assert_eq!(d.num_blocks(), n.div_ceil(DICT_BLOCK_ENTRIES));
        for (c, &v) in vals.iter().enumerate() {
            assert_eq!(d.value(c as u32).unwrap(), v);
            assert_eq!(d.search(v).unwrap(), Ok(c as u32));
        }
        assert!(d.value(n as u32).is_err());
        assert_eq!(d.search(vals[100] + 1).unwrap(), Err(101));
        assert_eq!(d.lower_bound(vals[100], true).unwrap(), 101);
        assert_eq!(d.lower_bound(vals[100], false).unwrap(), 100);
        assert_eq!(d.total_code_rows(), codes.len() as u64);
        // Stats: counts, block max counts, top codes and granule spans.
        let mut total = 0u64;
        for b in 0..d.num_blocks() {
            let r = d.block_codes(b);
            let bc = d.block_counts(b).unwrap();
            let want: Vec<u32> = (r.start..r.end).map(|c| c % 5 + 1).collect();
            assert_eq!(bc.iter().collect::<Vec<_>>(), want);
            assert_eq!(d.block_max_count(b), want.iter().copied().max());
            assert_eq!(d.block_first_value(b), vals[r.start as usize]);
            total += want.iter().map(|&x| x as u64).sum::<u64>();
        }
        assert_eq!(total, codes.len() as u64);
        let top = d.top_codes();
        assert_eq!(top.len(), TOP_CODES_MAX);
        assert_eq!(top[0], (4, 5));
        for c in [0u32, 4096, n as u32 - 1] {
            let rows: Vec<usize> = (0..codes.len()).filter(|&r| codes[r] == c).collect();
            let want = (
                (rows[0] / GRANULE_ROWS) as u32,
                (*rows.last().unwrap() / GRANULE_ROWS) as u32,
            );
            assert_eq!(d.code_granule_range(c).unwrap(), Some(want));
        }
        assert!(d.code_granule_range(n as u32).is_err());
    }

    #[test]
    fn expand_granule_with_nulls_and_widths() {
        let vals = vec![-5i64, 7, 1 << 40];
        let stats = compute_code_stats(&[0, 1, 2, 2], None, 3);
        let d = IntDictionary::load(&write_tmp(
            "exp",
            &encode_int_dict(&vals, &stats, 1).unwrap(),
        ))
        .unwrap();
        // flags=1, bitmap 0b1011 (row 2 NULL), u16 codes.
        let mut g = vec![1u8, 0b1011];
        for c in [2u16, 0, 1, 1] {
            g.extend_from_slice(&c.to_le_bytes());
        }
        let mut out = Vec::new();
        let mut held = Vec::new();
        d.expand_granule(&g, 4, 2, 8, &mut out, &mut held).unwrap();
        assert_eq!(&out[..2], &[1, 0b1011]);
        let got: Vec<i64> = out[2..]
            .as_chunks::<8>()
            .0
            .iter()
            .map(|c| i64::from_le_bytes(*c))
            .collect();
        assert_eq!(got, vec![1 << 40, -5, 0, 7]);
        // Narrow native width truncates (I32 values fit).
        let mut g = vec![0u8];
        for c in [1u32, 0] {
            g.extend_from_slice(&c.to_le_bytes());
        }
        d.expand_granule(&g, 2, 4, 4, &mut out, &mut held).unwrap();
        assert_eq!(&out[1..], &[7, 0, 0, 0, 0xFB, 0xFF, 0xFF, 0xFF]);
        // Out-of-range code and truncated payload error cleanly.
        let bad = [0u8, 9, 0];
        assert!(d
            .expand_granule(&bad, 1, 2, 8, &mut out, &mut held)
            .is_err());
        assert!(d
            .expand_granule(&[0u8, 1], 1, 2, 8, &mut out, &mut held)
            .is_err());
        assert!(decode_int_dict_codes(&[], 1, 2).is_err());
    }

    #[test]
    fn corrupt_headers_are_rejected() {
        let vals = sample_vals();
        let codes: Vec<u32> = (0..vals.len() as u32).collect();
        let stats = compute_code_stats(&codes, None, vals.len());
        let good = encode_int_dict(&vals, &stats, 2).unwrap();
        assert!(encode_int_dict(&[2, 1], &compute_code_stats(&[0, 1], None, 2), 1).is_err());
        let put = |img: &mut Vec<u8>, at: usize, v: u32| {
            img[at..at + 4].copy_from_slice(&v.to_le_bytes());
        };
        for (name, at, v) in [
            ("magic", 0usize, 0u32),
            ("count", 5, u32::MAX),
            ("blocks", 13, u32::MAX),
            ("topn", 21, 1000),
            ("bsize", 9, 0),
        ] {
            let mut img = good.clone();
            put(&mut img, at, v);
            assert!(
                IntDictionary::load(&write_tmp(name, &img)).is_err(),
                "{name}"
            );
        }
        // A huge block size consistent with `count` (one block): only the size cap
        // rejects it.
        let small = encode_int_dict(
            &[-5, 7, 1 << 40],
            &compute_code_stats(&[0, 1, 2], None, 3),
            1,
        )
        .unwrap();
        assert!(IntDictionary::load(&write_tmp("bs_ok", &small)).is_ok());
        for bs in [1u32 << 30, dict::MAX_DICT_BLOCK_SIZE as u32 + 64] {
            let mut img = small.clone();
            put(&mut img, 9, bs);
            assert!(IntDictionary::load(&write_tmp("bs_huge", &img)).is_err());
        }
        // Truncated file and an offset past EOF.
        assert!(IntDictionary::load(&write_tmp("trunc", &good[..good.len() - 1])).is_err());
        let mut img = good.clone();
        let idx = FIXED_HEADER + TOP_CODES_MAX * 8;
        img[idx..idx + 8].copy_from_slice(&u64::MAX.to_le_bytes());
        assert!(IntDictionary::load(&write_tmp("off", &img)).is_err());
        // Zero delta (non-ascending) inside a block is rejected at block load.
        assert!(decode_value_block(&[0], 2, 5).is_err());
        assert!(decode_value_block(&[1, 1], 2, 5).is_err());
        assert!(decode_value_block(&[1], 2, i64::MAX).is_err());
    }

    #[test]
    fn idk1_without_counts_roundtrips_values_and_granules() {
        let vals: Vec<i64> = (0..(DICT_BLOCK_ENTRIES + 17) as i64)
            .map(|i| i * 3 - 500)
            .collect();
        let row_codes: Vec<u32> = (0..vals.len() as u32).collect();
        let stats = compute_code_stats(&row_codes, None, vals.len());
        let img = encode_int_dict_with_counts(&vals, &stats, 2, false).unwrap();
        let d = IntDictionary::load(&write_tmp("idk1_nocounts", &img)).unwrap();
        assert!(!d.has_code_counts());
        assert!(d.top_codes().is_empty());
        assert!(d.block_max_count(0).is_none());
        assert!(d.block_counts(0).is_err());
        assert_eq!(d.len(), vals.len());
        assert_eq!(d.value_unpinned(0).unwrap(), vals[0]);
        assert_eq!(
            d.value_unpinned(DICT_BLOCK_ENTRIES as u32 + 5).unwrap(),
            vals[DICT_BLOCK_ENTRIES + 5]
        );
        assert!(d.block_granule_spans(0).unwrap().is_some());
    }
}
