//! Sparse non-empty bitmask of a mostly empty string column (`col_<n>.nemp`, magic `NMP1`).
//!
//! Written for a `Utf8` column when at least half of its rows are NULL or `''`. Bit `r` of
//! granule `g` is set iff row `r` is non-NULL and non-empty, so `col <> ''` (NULL rows never
//! satisfy it) is answered exactly from the bitmask without reading `col_<n>.bin`, and so is
//! `col = ''` when the column has no NULLs. Per-granule counts live in the header, so a
//! granule without any non-empty row is pruned without touching a block.
//!
//! ```text
//! magic "NMP1" | num_granules u32 | block_granules u32 | num_blocks u32
//! | granule_counts: num_granules x u16           (non-empty rows of each granule)
//! | block_index: num_blocks x (offset u32 | comp_len u32 | raw_len u32)
//! | blocks: Zstd-3 frames
//! ```
//!
//! Block `b` covers granules `b * block_granules ..` (at most `block_granules` of them). Its
//! raw bytes are, for each covered granule with a non-zero count, `ceil(rows / 8)` bytes of
//! LSB-first row bits (`byte[r >> 3] & (1 << (r & 7))`). Granules with a zero count store
//! nothing, and a block with no such granule has `comp_len = raw_len = 0`. `offset` is
//! relative to the start of the `blocks` section.
//!
//! Opening reads only the header. Blocks are decompressed on demand and kept in the global
//! [`block_cache`] (keyed by the backing file's stamp and the block's absolute offset), so
//! nothing beyond the header stays resident outside the cache budget.

use std::{
    fs::File,
    os::unix::fs::FileExt,
    path::Path,
    sync::{Arc, Mutex},
};

use crate::format_v2::{
    block_cache::{self, BlockCache, BlockKey},
    raw::FileStamp,
    GRANULE_ROWS,
};

const MAGIC: &[u8; 4] = b"NMP1";
const HEADER: usize = 16;
const INDEX_ENTRY: usize = 12;
/// Granules per compressed block (64 KiB of raw bits at most for full granules).
const BLOCK_GRANULES: usize = 64;
/// Largest `block_granules` accepted by the reader.
const MAX_BLOCK_GRANULES: usize = 4096;
const ZSTD_LEVEL: i32 = 3;
/// Largest decompressed block.
pub(crate) const NEMP_MAX_BLOCK_RAW: usize = 16 << 20;
/// Largest `.nemp` file.
pub(crate) const NEMP_MAX_FILE_BYTES: usize = 128 << 20;

/// Rows of granule `g` in a part of `row_count` rows.
#[inline]
fn rows_of(row_count: usize, granule_rows: usize, g: usize) -> usize {
    row_count
        .saturating_sub(g.saturating_mul(granule_rows))
        .min(granule_rows)
}

/// Accumulates per-granule non-empty bits while a string column is written. Each block is
/// compressed as soon as its granules are pushed, so only one block of raw bits is held.
pub(crate) struct NonEmptyBuilder {
    total_rows: usize,
    granule_rows: usize,
    non_empty: usize,
    counts: Vec<u16>,
    /// Packed bits of the current block's granules with a non-zero count, in order.
    block_bits: Vec<u8>,
    /// Compressed blocks so far.
    blocks: Vec<u8>,
    /// Block index entries so far.
    index: Vec<u8>,
    /// Header bytes of the finished file (from the expected granule count).
    header_len: usize,
    /// Set once more than half the rows are non-empty: no file will be written.
    dense: bool,
    /// Set once a block or the file exceeds its size cap: no file will be written.
    oversize: bool,
}

impl NonEmptyBuilder {
    pub(crate) fn new(total_rows: usize) -> Self {
        Self::with_granule_rows(total_rows, GRANULE_ROWS)
    }

    fn with_granule_rows(total_rows: usize, granule_rows: usize) -> Self {
        debug_assert!(granule_rows > 0 && granule_rows <= u16::MAX as usize);
        let num_granules = total_rows.div_ceil(granule_rows.max(1));
        let num_blocks = num_granules.div_ceil(BLOCK_GRANULES);
        Self {
            total_rows,
            granule_rows,
            non_empty: 0,
            counts: Vec::with_capacity(num_granules),
            block_bits: Vec::new(),
            blocks: Vec::new(),
            index: Vec::new(),
            header_len: HEADER + 2 * num_granules + INDEX_ENTRY * num_blocks,
            dense: false,
            oversize: false,
        }
    }

    /// Record the next granule of `rows` rows; `non_empty(i)` tells whether row `i` is
    /// non-NULL and non-empty.
    pub(crate) fn push_granule(&mut self, rows: usize, mut non_empty: impl FnMut(usize) -> bool) {
        if self.dense {
            return;
        }
        let start = self.block_bits.len();
        self.block_bits.resize(start + rows.div_ceil(8), 0);
        let mut count = 0usize;
        for i in 0..rows {
            if non_empty(i) {
                self.block_bits[start + (i >> 3)] |= 1 << (i & 7);
                count += 1;
            }
        }
        if count == 0 || self.oversize {
            self.block_bits.truncate(start);
        }
        self.counts.push(count.min(u16::MAX as usize) as u16);
        self.non_empty += count;
        if self.non_empty.saturating_mul(2) > self.total_rows {
            self.dense = true;
            self.counts = Vec::new();
            self.block_bits = Vec::new();
            self.blocks = Vec::new();
            self.index = Vec::new();
            return;
        }
        if self.counts.len().is_multiple_of(BLOCK_GRANULES) {
            self.flush_block();
        }
    }

    /// Compress the current block's bits and append its index entry.
    fn flush_block(&mut self) {
        if self.oversize {
            return;
        }
        let raw_len = self.block_bits.len();
        if raw_len > NEMP_MAX_BLOCK_RAW {
            return self.give_up();
        }
        let offset = self.blocks.len();
        if raw_len > 0 {
            match zstd::bulk::compress(&self.block_bits, ZSTD_LEVEL) {
                Ok(comp) => self.blocks.extend_from_slice(&comp),
                Err(_) => return self.give_up(),
            }
        }
        self.block_bits.clear();
        if self.header_len + self.blocks.len() > NEMP_MAX_FILE_BYTES {
            return self.give_up();
        }
        for v in [offset, self.blocks.len() - offset, raw_len] {
            self.index.extend_from_slice(&(v as u32).to_le_bytes());
        }
    }

    /// Past a size cap (or a compression failure): drop everything, write no file.
    fn give_up(&mut self) {
        self.oversize = true;
        self.block_bits = Vec::new();
        self.blocks = Vec::new();
        self.index = Vec::new();
    }

    /// The encoded file, or `None` when the column is not sparse enough, has no rows or no
    /// non-empty rows, or would exceed the size caps.
    pub(crate) fn finish(mut self) -> Result<Option<Vec<u8>>, String> {
        if self.dense || self.total_rows == 0 || self.non_empty == 0 {
            return Ok(None);
        }
        let num_granules = self.counts.len();
        if num_granules != self.total_rows.div_ceil(self.granule_rows) {
            return Err(format!(
                ".nemp builder saw {num_granules} granules for {} rows",
                self.total_rows
            ));
        }
        if !num_granules.is_multiple_of(BLOCK_GRANULES) {
            self.flush_block();
        }
        if self.oversize {
            return Ok(None);
        }
        let num_blocks = num_granules.div_ceil(BLOCK_GRANULES);
        debug_assert_eq!(self.index.len(), INDEX_ENTRY * num_blocks);
        let mut out = Vec::with_capacity(self.header_len + self.blocks.len());
        out.extend_from_slice(MAGIC);
        for v in [num_granules, BLOCK_GRANULES, num_blocks] {
            out.extend_from_slice(&(v as u32).to_le_bytes());
        }
        for c in &self.counts {
            out.extend_from_slice(&c.to_le_bytes());
        }
        out.extend_from_slice(&self.index);
        out.extend_from_slice(&self.blocks);
        Ok(Some(out))
    }
}

/// Where a `.nemp` image lives: a byte range of a file (a `part.bundle` member or a
/// standalone file), optionally already resident in memory.
pub(crate) struct NempSource {
    pub(crate) file: Arc<File>,
    /// The whole backing file, when it is held in memory.
    pub(crate) resident: Option<Arc<Vec<u8>>>,
    pub(crate) stamp: FileStamp,
    /// Absolute offset of the image in the backing file.
    pub(crate) offset: u64,
    pub(crate) len: u64,
}

impl NempSource {
    /// Open a standalone `.nemp` file, `None` when it does not exist.
    pub(crate) fn open_file(path: &Path) -> Result<Option<Self>, String> {
        let file = match File::open(path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(format!("open {}: {e}", path.display())),
        };
        let meta = file
            .metadata()
            .map_err(|e| format!("stat {}: {e}", path.display()))?;
        Ok(Some(Self {
            file: Arc::new(file),
            resident: None,
            stamp: FileStamp::from_meta(&meta),
            offset: 0,
            len: meta.len(),
        }))
    }

    /// `len` bytes at `rel` within the image.
    fn read(&self, rel: u64, len: usize) -> Result<Vec<u8>, String> {
        let end = rel
            .checked_add(len as u64)
            .filter(|&e| e <= self.len)
            .ok_or("corrupt .nemp: read out of bounds")?;
        let abs = self.offset + rel;
        match &self.resident {
            Some(all) => all
                .get(abs as usize..(self.offset + end) as usize)
                .map(<[u8]>::to_vec)
                .ok_or_else(|| "corrupt .nemp: read out of bounds".to_string()),
            None => {
                let mut buf = vec![0u8; len];
                self.file
                    .read_exact_at(&mut buf, abs)
                    .map_err(|e| format!("read .nemp at {abs}: {e}"))?;
                Ok(buf)
            }
        }
    }
}

/// A granule's bits: the decompressed block holding them and the byte range `[lo, hi)`.
pub(crate) type GranuleBits = (Arc<Vec<u8>>, usize, usize);

#[derive(Clone, Copy)]
struct BlockEntry {
    offset: u32,
    comp_len: u32,
    raw_len: u32,
}

/// An opened `.nemp`: header resident, blocks fetched lazily.
pub(crate) struct NonEmptyIndex {
    src: NempSource,
    row_count: usize,
    granule_rows: usize,
    block_granules: usize,
    counts: Vec<u16>,
    blocks: Vec<BlockEntry>,
    /// Offset of the `blocks` section within the image.
    blocks_start: u64,
    /// The last block decompressed, reused by the next granules of the block when no
    /// global block cache is installed.
    last_block: Mutex<Option<(usize, Arc<Vec<u8>>)>>,
    /// [`Self::collect_rows`] calls (tests check that sparse paths ran).
    #[cfg(test)]
    collects: std::sync::atomic::AtomicUsize,
    /// Blocks decompressed.
    #[cfg(test)]
    decompressions: std::sync::atomic::AtomicUsize,
}

impl std::fmt::Debug for NonEmptyIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NonEmptyIndex")
            .field("granules", &self.counts.len())
            .field("blocks", &self.blocks.len())
            .finish()
    }
}

impl NonEmptyIndex {
    /// Read and validate the header of the image in `src` for a part of `row_count` rows.
    pub(crate) fn open(
        src: NempSource,
        row_count: usize,
        granule_rows: usize,
    ) -> Result<Self, String> {
        const BAD: &str = "corrupt .nemp file";
        if src.len > NEMP_MAX_FILE_BYTES as u64
            || src.len < HEADER as u64
            || granule_rows == 0
            || granule_rows > u16::MAX as usize
        {
            return Err(BAD.into());
        }
        let fixed = src.read(0, HEADER)?;
        if &fixed[..4] != MAGIC {
            return Err(BAD.into());
        }
        let rd = |b: &[u8], at: usize| u32::from_le_bytes(b[at..at + 4].try_into().unwrap());
        let num_granules = rd(&fixed, 4) as usize;
        let block_granules = rd(&fixed, 8) as usize;
        let num_blocks = rd(&fixed, 12) as usize;
        if num_granules != row_count.div_ceil(granule_rows)
            || num_granules == 0
            || !(1..=MAX_BLOCK_GRANULES).contains(&block_granules)
            || num_blocks != num_granules.div_ceil(block_granules)
        {
            return Err(BAD.into());
        }
        let blocks_start = HEADER + 2 * num_granules + INDEX_ENTRY * num_blocks;
        if blocks_start as u64 > src.len {
            return Err(BAD.into());
        }
        let rest = src.read(HEADER as u64, blocks_start - HEADER)?;
        let (count_bytes, index_bytes) = rest.split_at(2 * num_granules);
        let counts: Vec<u16> = count_bytes
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| u16::from_le_bytes(*c))
            .collect();
        if counts
            .iter()
            .enumerate()
            .any(|(g, &c)| c as usize > rows_of(row_count, granule_rows, g))
        {
            return Err(BAD.into());
        }
        let section = src.len - blocks_start as u64;
        let mut blocks = Vec::with_capacity(num_blocks);
        // Blocks are contiguous and in order, as the writer lays them out (an empty block
        // sits at the end of the previous one).
        let mut prev_end = 0u64;
        for (b, e) in index_bytes.as_chunks::<INDEX_ENTRY>().0.iter().enumerate() {
            let entry = BlockEntry {
                offset: rd(e, 0),
                comp_len: rd(e, 4),
                raw_len: rd(e, 8),
            };
            let g0 = b * block_granules;
            let g1 = (g0 + block_granules).min(num_granules);
            let want: usize = (g0..g1)
                .filter(|&g| counts[g] > 0)
                .map(|g| rows_of(row_count, granule_rows, g).div_ceil(8))
                .sum();
            if entry.raw_len as usize != want
                || want > NEMP_MAX_BLOCK_RAW
                || (want == 0) != (entry.comp_len == 0)
                || entry.offset as u64 != prev_end
                || entry.offset as u64 + entry.comp_len as u64 > section
            {
                return Err(BAD.into());
            }
            prev_end += entry.comp_len as u64;
            blocks.push(entry);
        }
        Ok(Self {
            src,
            row_count,
            granule_rows,
            block_granules,
            counts,
            blocks,
            blocks_start: blocks_start as u64,
            last_block: Mutex::new(None),
            #[cfg(test)]
            collects: Default::default(),
            #[cfg(test)]
            decompressions: Default::default(),
        })
    }

    #[cfg(test)]
    pub(crate) fn collect_calls(&self) -> usize {
        self.collects.load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn num_granules(&self) -> usize {
        self.counts.len()
    }

    /// Non-NULL, non-empty rows of granule `g` (0 past the end).
    #[inline]
    pub(crate) fn granule_count(&self, g: usize) -> u16 {
        self.counts.get(g).copied().unwrap_or(0)
    }

    fn granule_rows_of(&self, g: usize) -> usize {
        rows_of(self.row_count, self.granule_rows, g)
    }

    /// Decompressed block `b`, validated against the header counts.
    fn block(&self, b: usize) -> Result<Arc<Vec<u8>>, String> {
        self.block_in(b, block_cache::global())
    }

    /// [`Self::block`] through `cache`, or through the one-block `last_block` without it.
    fn block_in(&self, b: usize, cache: Option<&BlockCache>) -> Result<Arc<Vec<u8>>, String> {
        let e = self.blocks[b];
        let rel = self.blocks_start + e.offset as u64;
        let key = BlockKey::new(self.src.stamp, self.src.offset + rel);
        if let Some(c) = cache {
            if let Some(hit) = c.get(&key, e.raw_len as usize) {
                return Ok(hit);
            }
            return Ok(c.insert(key, self.decode_block(b)?));
        }
        {
            let last = self.last_block.lock().unwrap_or_else(|e| e.into_inner());
            if let Some((lb, data)) = last.as_ref() {
                if *lb == b {
                    return Ok(data.clone());
                }
            }
        }
        let data = self.decode_block(b)?;
        *self.last_block.lock().unwrap_or_else(|e| e.into_inner()) = Some((b, data.clone()));
        Ok(data)
    }

    /// Read, decompress and validate block `b`.
    fn decode_block(&self, b: usize) -> Result<Arc<Vec<u8>>, String> {
        const BAD: &str = "corrupt .nemp block";
        #[cfg(test)]
        self.decompressions
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let e = self.blocks[b];
        let rel = self.blocks_start + e.offset as u64;
        let comp = self.src.read(rel, e.comp_len as usize)?;
        let raw = zstd::bulk::decompress(&comp, e.raw_len as usize)
            .map_err(|err| format!("zstd decompress .nemp block: {err}"))?;
        if raw.len() != e.raw_len as usize {
            return Err(BAD.into());
        }
        // Every stored granule's popcount must equal its header count, with no bit set past
        // its last row.
        let g0 = b * self.block_granules;
        let g1 = (g0 + self.block_granules).min(self.counts.len());
        let mut pos = 0usize;
        for g in g0..g1 {
            if self.counts[g] == 0 {
                continue;
            }
            let rows = self.granule_rows_of(g);
            let bytes = &raw[pos..pos + rows.div_ceil(8)];
            let ones: u32 = bytes.iter().map(|x| x.count_ones()).sum();
            let tail_ok = rows.is_multiple_of(8) || bytes[bytes.len() - 1] >> (rows % 8) == 0;
            if ones != self.counts[g] as u32 || !tail_ok {
                return Err(BAD.into());
            }
            pos += bytes.len();
        }
        Ok(Arc::new(raw))
    }

    /// Bits of granule `g`: the block holding them and the byte range `[lo, hi)` within it,
    /// `None` when the granule has no non-empty row.
    pub(crate) fn granule_bits(&self, g: usize) -> Result<Option<GranuleBits>, String> {
        if self.granule_count(g) == 0 {
            return Ok(None);
        }
        let b = g / self.block_granules;
        let g0 = b * self.block_granules;
        let lo: usize = (g0..g)
            .filter(|&x| self.counts[x] > 0)
            .map(|x| self.granule_rows_of(x).div_ceil(8))
            .sum();
        let hi = lo + self.granule_rows_of(g).div_ceil(8);
        let block = self.block(b)?;
        Ok(Some((block, lo, hi)))
    }

    /// Call `f` with every set bit below `g_rows`, ascending.
    #[inline]
    pub(crate) fn for_each_set_bit(bits: &[u8], g_rows: usize, mut f: impl FnMut(u16)) {
        let (words, tail) = bits.as_chunks::<8>();
        let mut emit = |base: usize, mut x: u64| -> bool {
            while x != 0 {
                let r = base + x.trailing_zeros() as usize;
                if r >= g_rows {
                    return false;
                }
                f(r as u16);
                x &= x - 1;
            }
            true
        };
        for (w, chunk) in words.iter().enumerate() {
            if !emit(w * 64, u64::from_le_bytes(*chunk)) {
                return;
            }
        }
        if !tail.is_empty() {
            let mut last = [0u8; 8];
            last[..tail.len()].copy_from_slice(tail);
            emit(words.len() * 64, u64::from_le_bytes(last));
        }
    }

    fn check_rows(&self, g: usize, g_rows: usize) -> Result<(), String> {
        if g >= self.counts.len() || g_rows != self.granule_rows_of(g) {
            return Err(format!(".nemp granule {g} with {g_rows} rows out of range"));
        }
        Ok(())
    }

    /// Replace `out` with the non-empty rows of granule `g` (`g_rows` rows), ascending.
    pub(crate) fn collect_rows(
        &self,
        g: usize,
        g_rows: usize,
        out: &mut Vec<u16>,
    ) -> Result<(), String> {
        self.check_rows(g, g_rows)?;
        #[cfg(test)]
        self.collects
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        out.clear();
        if let Some((block, lo, hi)) = self.granule_bits(g)? {
            out.reserve(self.granule_count(g) as usize);
            Self::for_each_set_bit(&block[lo..hi], g_rows, |r| out.push(r));
        }
        Ok(())
    }

    /// Replace `out` with the rows of the ascending `rows` that are non-empty.
    pub(crate) fn filter_rows(
        &self,
        g: usize,
        g_rows: usize,
        rows: &[u16],
        out: &mut Vec<u16>,
    ) -> Result<(), String> {
        self.check_rows(g, g_rows)?;
        out.clear();
        let count = self.granule_count(g) as usize;
        if count == g_rows {
            out.extend_from_slice(rows);
            return Ok(());
        }
        if let Some((block, lo, hi)) = self.granule_bits(g)? {
            let bits = &block[lo..hi];
            out.extend(rows.iter().copied().filter(|&r| {
                bits.get(r as usize >> 3)
                    .is_some_and(|b| b & (1 << (r & 7)) != 0)
            }));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_tmp(name: &str, bytes: &[u8]) -> std::path::PathBuf {
        let p = std::env::temp_dir().join(format!(
            "lamina_nemp_{name}_{}_{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::write(&p, bytes).unwrap();
        p
    }

    fn open_bytes(
        name: &str,
        bytes: &[u8],
        rows: usize,
        gr: usize,
    ) -> Result<NonEmptyIndex, String> {
        let p = write_tmp(name, bytes);
        let src = NempSource::open_file(&p)?.unwrap();
        let r = NonEmptyIndex::open(src, rows, gr);
        let _ = std::fs::remove_file(&p);
        r
    }

    fn build(rows: usize, gr: usize, ne: &dyn Fn(usize) -> bool) -> Option<Vec<u8>> {
        let mut b = NonEmptyBuilder::with_granule_rows(rows, gr);
        for start in (0..rows).step_by(gr) {
            let n = (rows - start).min(gr);
            b.push_granule(n, |i| ne(start + i));
        }
        b.finish().unwrap()
    }

    #[test]
    fn roundtrip_matches_brute_force() {
        let gr = 1000;
        let rows = 150 * gr + 333; // 151 granules, 3 blocks, partial last granule
                                   // Sparse rows, with whole empty granules and one full granule.
        let ne = |r: usize| {
            let g = r / gr;
            if g % 7 == 3 {
                false
            } else if g == 10 {
                true
            } else {
                r.is_multiple_of(13) || r % 101 == 5
            }
        };
        let img = build(rows, gr, &ne).expect("sparse column gets .nemp");
        let idx = open_bytes("rt", &img, rows, gr).unwrap();
        assert_eq!(idx.num_granules(), 151);
        let mut out = Vec::new();
        let mut filt = Vec::new();
        for g in 0..idx.num_granules() {
            let g_rows = (rows - g * gr).min(gr);
            let want: Vec<u16> = (0..g_rows)
                .filter(|&i| ne(g * gr + i))
                .map(|i| i as u16)
                .collect();
            assert_eq!(idx.granule_count(g) as usize, want.len(), "g{g}");
            idx.collect_rows(g, g_rows, &mut out).unwrap();
            assert_eq!(out, want, "g{g}");
            assert_eq!(idx.granule_bits(g).unwrap().is_none(), want.is_empty());
            let probe: Vec<u16> = (0..g_rows as u16).step_by(3).collect();
            idx.filter_rows(g, g_rows, &probe, &mut filt).unwrap();
            let want_f: Vec<u16> = probe
                .iter()
                .copied()
                .filter(|&r| ne(g * gr + r as usize))
                .collect();
            assert_eq!(filt, want_f, "g{g}");
        }
        assert!(idx.collect_rows(0, 7, &mut out).is_err());
        assert!(idx.collect_rows(999, gr, &mut out).is_err());
    }

    #[test]
    fn dense_or_empty_columns_get_no_file() {
        assert!(build(5000, 1000, &|r| r % 2 == 0).is_some()); // exactly half
        assert!(build(5000, 1000, &|r| r % 3 != 0).is_none()); // mostly non-empty
        assert!(build(5000, 1000, &|_| false).is_none()); // no non-empty row
        assert!(build(0, 1000, &|_| true).is_none());
    }

    #[test]
    fn set_bit_iteration_respects_row_bound() {
        let bits = [0xFFu8; 11];
        let mut seen = Vec::new();
        NonEmptyIndex::for_each_set_bit(&bits, 83, |r| seen.push(r));
        assert_eq!(seen, (0..83).collect::<Vec<u16>>());
        seen.clear();
        NonEmptyIndex::for_each_set_bit(&[0, 0, 0, 0, 0, 0, 0, 0x80, 1], 72, |r| seen.push(r));
        assert_eq!(seen, vec![63, 64]);
    }

    #[test]
    fn corrupt_images_are_rejected() {
        let gr = 1000;
        let rows = 130 * gr;
        let img = build(rows, gr, &|r| r % 50 == 0 && (r / gr) % 3 == 0).unwrap();
        assert!(open_bytes("ok", &img, rows, gr).is_ok());
        // Wrong row count, truncated, bad magic.
        assert!(open_bytes("rc", &img, rows + gr, gr).is_err());
        assert!(open_bytes("tr", &img[..img.len() - 1], rows, gr).is_err());
        assert!(open_bytes("hd", &img[..HEADER + 4], rows, gr).is_err());
        let mut bad = img.clone();
        bad[0] = b'X';
        assert!(open_bytes("mg", &bad, rows, gr).is_err());
        // block_granules 0, num_blocks mismatch.
        let mut bad = img.clone();
        bad[8..12].copy_from_slice(&0u32.to_le_bytes());
        assert!(open_bytes("bg", &bad, rows, gr).is_err());
        let mut bad = img.clone();
        bad[12..16].copy_from_slice(&9u32.to_le_bytes());
        assert!(open_bytes("nb", &bad, rows, gr).is_err());
        // A count above the granule's rows.
        let mut bad = img.clone();
        bad[HEADER..HEADER + 2].copy_from_slice(&(gr as u16 + 1).to_le_bytes());
        assert!(open_bytes("ct", &bad, rows, gr).is_err());
        // A block entry pointing past the file, or a raw_len that disagrees with counts.
        let idx0 = HEADER + 2 * 130;
        let mut bad = img.clone();
        bad[idx0..idx0 + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(open_bytes("of", &bad, rows, gr).is_err());
        let mut bad = img.clone();
        let raw = u32::from_le_bytes(bad[idx0 + 8..idx0 + 12].try_into().unwrap());
        bad[idx0 + 8..idx0 + 12].copy_from_slice(&(raw + 1).to_le_bytes());
        assert!(open_bytes("rl", &bad, rows, gr).is_err());
        // A header count that disagrees with the stored bits fails when the block loads.
        let mut bad = img.clone();
        let c = u16::from_le_bytes(bad[HEADER..HEADER + 2].try_into().unwrap());
        bad[HEADER..HEADER + 2].copy_from_slice(&(c - 1).to_le_bytes());
        let idx = open_bytes("pc", &bad, rows, gr).unwrap();
        let mut out = Vec::new();
        assert!(idx.collect_rows(0, gr, &mut out).is_err());
        // Granule rows past `u16` counts.
        assert!(open_bytes("gr", &img, rows, u16::MAX as usize + 1).is_err());
        assert!(open_bytes("g0", &img, rows, 0).is_err());
    }

    /// Block index entry `b` of `img` (`num_granules` granules): `(offset, comp_len)`.
    fn entry_at(img: &[u8], num_granules: usize, b: usize) -> (usize, u32) {
        let at = HEADER + 2 * num_granules + INDEX_ENTRY * b;
        let rd = |i: usize| u32::from_le_bytes(img[i..i + 4].try_into().unwrap());
        (at, rd(at + 4))
    }

    #[test]
    fn overlapping_or_gapped_blocks_are_rejected() {
        let gr = 1000;
        let rows = 130 * gr; // 3 blocks
        let img = build(rows, gr, &|r| r % 50 == 0).unwrap();
        assert!(open_bytes("ok", &img, rows, gr).is_ok());
        let (at1, _) = entry_at(&img, 130, 1);
        let (at2, len1) = entry_at(&img, 130, 2);
        assert!(len1 > 0);
        // Block 2 overlapping block 1, block 1 starting at 0 (on block 0), a gap.
        for (at, v) in [(at2, -1i64), (at1, i64::MIN), (at2, 1)] {
            let mut bad = img.clone();
            let off = u32::from_le_bytes(bad[at..at + 4].try_into().unwrap()) as i64;
            let new = if v == i64::MIN { 0 } else { off + v };
            bad[at..at + 4].copy_from_slice(&(new as u32).to_le_bytes());
            assert!(open_bytes("ov", &bad, rows, gr).is_err(), "{at} {v}");
        }
        // An empty block must sit at the end of the previous one.
        let img = build(rows, gr, &|r| r % 50 == 0 && r / gr >= 64 && r / gr < 128).unwrap();
        let idx = open_bytes("em", &img, rows, gr).unwrap();
        assert_eq!(idx.blocks[0].comp_len, 0);
        assert_eq!(idx.blocks[0].offset, 0);
        assert_eq!(idx.blocks[2].comp_len, 0);
        let (at0, _) = entry_at(&img, 130, 0);
        let mut bad = img.clone();
        bad[at0..at0 + 4].copy_from_slice(&1u32.to_le_bytes());
        assert!(open_bytes("em0", &bad, rows, gr).is_err());
    }

    /// Without a global block cache, granules of one block decompress it once.
    #[test]
    fn uncached_reads_reuse_the_last_block() {
        use std::sync::atomic::Ordering::Relaxed;
        let gr = 1000;
        let rows = 130 * gr;
        let img = build(rows, gr, &|r| r % 50 == 0).unwrap();
        let idx = open_bytes("lb", &img, rows, gr).unwrap();
        for g in 0..130 {
            let data = idx.block_in(g / BLOCK_GRANULES, None).unwrap();
            assert_eq!(data.len(), idx.blocks[g / BLOCK_GRANULES].raw_len as usize);
        }
        assert_eq!(idx.decompressions.load(Relaxed), 3);
        // Going back to an earlier block decompresses it again (one entry only).
        idx.block_in(0, None).unwrap();
        idx.block_in(0, None).unwrap();
        assert_eq!(idx.decompressions.load(Relaxed), 4);
    }

    /// Streamed block compression writes the same bytes as compressing each block whole.
    #[test]
    fn streamed_builder_matches_layout() {
        let gr = 1000;
        let rows = 200 * gr + 17;
        let ne = |r: usize| r.is_multiple_of(37) && (r / gr) % 5 != 1;
        let img = build(rows, gr, &ne).unwrap();
        let num_granules = rows.div_ceil(gr);
        let num_blocks = num_granules.div_ceil(BLOCK_GRANULES);
        let mut want = Vec::new();
        want.extend_from_slice(MAGIC);
        for v in [num_granules, BLOCK_GRANULES, num_blocks] {
            want.extend_from_slice(&(v as u32).to_le_bytes());
        }
        let mut index = Vec::new();
        let mut blocks = Vec::new();
        let mut counts = Vec::new();
        for b in 0..num_blocks {
            let mut raw = Vec::new();
            for g in b * BLOCK_GRANULES..((b + 1) * BLOCK_GRANULES).min(num_granules) {
                let n = rows_of(rows, gr, g);
                let mut bits = vec![0u8; n.div_ceil(8)];
                let mut c = 0u16;
                for i in 0..n {
                    if ne(g * gr + i) {
                        bits[i >> 3] |= 1 << (i & 7);
                        c += 1;
                    }
                }
                counts.push(c);
                if c > 0 {
                    raw.extend_from_slice(&bits);
                }
            }
            let offset = blocks.len();
            if !raw.is_empty() {
                blocks.extend_from_slice(&zstd::bulk::compress(&raw, ZSTD_LEVEL).unwrap());
            }
            for v in [offset, blocks.len() - offset, raw.len()] {
                index.extend_from_slice(&(v as u32).to_le_bytes());
            }
        }
        for c in counts {
            want.extend_from_slice(&c.to_le_bytes());
        }
        want.extend_from_slice(&index);
        want.extend_from_slice(&blocks);
        assert_eq!(img, want);
    }
}
