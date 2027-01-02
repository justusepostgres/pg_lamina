//! String dictionaries (`col_<n>.dict`) for `DictU16` / `DictU32` string columns.
//!
//! New dictionaries are written as blocked `LDK3` (above [`DICT_BLOCK_ENTRIES`] entries)
//! or monolithic (small ones); blocked `LDK2` is a legacy layout kept read-compatible.
//! The supported on-disk layouts:
//!
//! - **Legacy monolithic** (every part written before Wave 2b, and new dictionaries of at
//!   most [`DICT_BLOCK_ENTRIES`] entries): `uncompressed_len u32 | Zstd-1(count u32 |
//!   (count + 1) u32 offsets | bytes)`. Loaded and validated once, kept resident.
//! - **Blocked `LDK2`** (legacy; dictionaries above [`DICT_BLOCK_ENTRIES`] entries written
//!   before `LDK3`): a small uncompressed header with a per-block index (file offset,
//!   sizes, full first key), then independently Zstd-1 compressed blocks of
//!   `DICT_BLOCK_ENTRIES` sorted entries each:
//!
//!   ```text
//!   magic "LDK2" | flags u8 (bit 0 = sorted) | empty_code u32 (u32::MAX = none)
//!   | total_count u32 | block_size u32 | num_blocks u32 | index_len u32
//!   | index: num_blocks x (file_offset u64 | compressed_len u32 | uncompressed_len u32
//!   |                      | entry_count u32 | first_key_len u32 | first_key bytes)
//!   | blocks: Zstd-1((entry_count + 1) u32 offsets | bytes)
//!   ```
//!
//!   Only the header is resident. Blocks are read on demand with `pread` and shared through
//!   the global [`block_cache`] (keyed by the `.dict` file's stamp and the block's file
//!   offset), so a selective query touches only the few blocks it needs and a full scan
//!   decompresses independent blocks in parallel.
//!
//! - **Blocked `LDK3`** (every new dictionary above [`DICT_BLOCK_ENTRIES`] entries): the
//!   `LDK2` header shape with a wider index entry, front-coded Zstd-3 string blocks, and
//!   per-code row counts:
//!
//!   ```text
//!   magic "LDK3" | flags u8 (bit 0 = sorted, bit 1 = has counts) | empty_code u32
//!   | total_count u32 | block_size u32 | num_blocks u32 | index_len u32
//!   | index: num_blocks x (file_offset u64 | compressed_len u32 | uncompressed_len u32
//!   |                      | entry_count u32 | first_key_len u32 | encoded_len u32
//!   |                      | block_row_count u64 | block_byte_len_sum u64
//!   |                      | counts_offset u64 | counts_compressed_len u32 | first_key bytes)
//!   | blocks: Zstd-3(entry_count x (lcp varint | suffix_len varint | suffix bytes))
//!   | counts: Zstd-3(entry_count x varint(rows with this code))
//!   ```
//!
//!   Entry `i` shares its first `lcp` bytes with entry `i - 1` (entry 0 has `lcp = 0`).
//!   A loaded block is decoded into the same `(entry_count + 1) u32 offsets | bytes`
//!   buffer as `LDK2` (`uncompressed_len` bytes) before it enters the block cache, so all
//!   consumers are layout-agnostic and hot hits pay no decode. Counts blocks are cached as
//!   `entry_count` LE `u32`s under their own file offset. `block_row_count` is the number of
//!   non-NULL rows of the part holding a code of the block and `block_byte_len_sum` the sum
//!   of their byte lengths: both answer whole-block aggregates without any I/O.
//!
//! - **Blocked `LDK4`** (every new dictionary above [`DICT_BLOCK_ENTRIES`] entries): `LDK3`
//!   plus per-code granule spans and frequency summaries (see [`code_stats`]):
//!
//!   ```text
//!   LDK3 fixed header (magic "LDK4") | num_granules u32 | top_n u32
//!   | top codes: top_n x (code u32 | count u32)   (count desc, code asc; top_n <= 65)
//!   | index: num_blocks x (LDK3 fixed entry | block_max_count u32 | granules_offset u64
//!   |                      | granules_compressed_len u32 | first_key bytes)
//!   | string blocks | counts blocks | granule-span blocks
//!   ```
//!
//! Legacy files start with a `u32` length followed by the Zstd frame magic (`28 b5 2f fd`),
//! so `LDK2` / `LDK3` (followed by a small flags byte) is unambiguous.
//!
//! Access patterns:
//! - Bulk paths (full-dictionary scans, top-K materialization, merges) use
//!   [`StringDictionary::load_block`] / [`DictBlockCursor`]: cache-backed, nothing pinned.
//! - Row-wise point access ([`StringDictionary::get_bytes`], [`StringDictionary::binary_search`])
//!   pins the touched block in the dictionary for the life of the part reader, so returned
//!   slices can borrow from `&self`. Pinned bytes never exceed the legacy fully-resident
//!   footprint, and only blocks actually touched are pinned.
//! - Concurrent first loads of the same block are serialized by a striped lock, so N
//!   threads never decompress the same block N times (no thundering herd).

use std::{
    fs::File,
    os::unix::fs::FileExt,
    path::Path,
    sync::{Arc, Mutex, OnceLock},
};

use memchr::memmem;

use crate::format::{
    block_cache::{self, BlockKey},
    code_stats::{
        self, CodeStats, CodeStatsView, GranuleSpans, StatsBlockRef, STATS_ZSTD_LEVEL,
        TOP_CODES_MAX,
    },
    decompress_block, get_varint, put_varint,
    raw::{decompress_into, open_cached_bin_file, FileStamp},
    CompressionCodec,
};

/// Entries per `LDK2` dictionary block (and per virtual block of a legacy dictionary).
pub(crate) const DICT_BLOCK_ENTRIES: usize = 4096;
/// Largest `block_size` a blocked dictionary header (`LDK2/3/4`, `IDK1`) may declare. The
/// writer uses [`DICT_BLOCK_ENTRIES`]; the cap keeps a corrupt header from making one block
/// decompress into gigabytes.
pub(crate) const MAX_DICT_BLOCK_SIZE: usize = 65_536;
/// Upper bound on one dictionary block's (or monolithic dictionary's) uncompressed /
/// front-coded byte length, enforced symmetrically by writer and reader.
pub(crate) const MAX_DICT_BLOCK_BYTES: usize = 256 << 20;

/// Whether a blocked dictionary header's block geometry is sane: a non-zero multiple of 64
/// entries per block, at most [`MAX_DICT_BLOCK_SIZE`], and `num_blocks` covering `count`.
pub(crate) fn valid_block_geometry(count: usize, block_size: usize, num_blocks: usize) -> bool {
    block_size != 0
        && block_size <= MAX_DICT_BLOCK_SIZE
        && block_size.is_multiple_of(64)
        && num_blocks == count.div_ceil(block_size)
}
const BLOCKED_MAGIC: &[u8; 4] = b"LDK2";
const BLOCKED_MAGIC_V3: &[u8; 4] = b"LDK3";
const BLOCKED_MAGIC_V4: &[u8; 4] = b"LDK4";
const BLOCKED_FIXED_HEADER: usize = 4 + 1 + 4 * 5;
/// `LDK4`: `num_granules u32 | top_n u32` after the `LDK3` fixed header.
const LDK4_EXTRA_HEADER: usize = 8;
const FLAG_SORTED: u8 = 1;
/// `LDK3` only: per-code row counts are present.
const FLAG_HAS_COUNTS: u8 = 2;
/// Fixed bytes of one index entry (before the first key).
const LDK2_INDEX_FIXED: usize = 24;
const LDK3_INDEX_FIXED: usize = 24 + 4 + 8 + 8 + 8 + 4;
const LDK4_INDEX_FIXED: usize = LDK3_INDEX_FIXED + 4 + 8 + 4;
/// Zstd level for `LDK3` / `LDK4` string and stats blocks (written once, read many times).
const LDK3_ZSTD_LEVEL: i32 = STATS_ZSTD_LEVEL;
const NO_EMPTY_CODE: u32 = u32::MAX;
/// Striped first-load locks per blocked dictionary.
const LOAD_LOCK_STRIPES: usize = 32;

/// One block's entry in the `LDK2` header index.
#[derive(Debug)]
struct BlockIndexEntry {
    file_offset: u64,
    compressed_len: u32,
    uncompressed_len: u32,
    entry_count: u32,
    first_code: u32,
    first_key: Box<[u8]>,
    /// `LDK3`: front-coded (pre-Zstd) length of the block; 0 for `LDK2`.
    encoded_len: u32,
    /// `LDK3` with counts: rows of the part holding a code of this block.
    row_count: u64,
    /// `LDK3` with counts: sum of those rows' byte lengths.
    byte_len_sum: u64,
    /// `LDK3` with counts: file offset / compressed length of the counts block.
    counts_offset: u64,
    counts_len: u32,
    /// `LDK4`: largest per-code row count of the block.
    max_count: u32,
    /// `LDK4`: file offset / compressed length of the granule-span block.
    granules_offset: u64,
    granules_len: u32,
}

impl BlockIndexEntry {
    fn stats_ref(&self) -> StatsBlockRef {
        StatsBlockRef {
            entry_count: self.entry_count,
            row_count: self.row_count,
            counts_offset: self.counts_offset,
            counts_len: self.counts_len,
            granules_offset: self.granules_offset,
            granules_len: self.granules_len,
        }
    }
}

struct BlockedStorage {
    file: Arc<File>,
    stamp: FileStamp,
    /// `true` for front-coded `LDK3` string blocks.
    front_coded: bool,
    has_counts: bool,
    /// `LDK4`: granules of the part (per-code granule spans are present).
    num_granules: Option<u32>,
    /// `LDK4`: most frequent codes (empty for older layouts).
    top_codes: Vec<(u32, u32)>,
    blocks: Vec<BlockIndexEntry>,
    block_size: usize,
    pinned: Box<[OnceLock<Arc<Vec<u8>>>]>,
    load_locks: Box<[Mutex<()>]>,
}

enum Storage {
    /// Legacy layout: `count u32 | (count + 1) u32 offsets | bytes`, fully resident.
    Monolithic {
        buf: Vec<u8>,
        data_start: usize,
    },
    Blocked(BlockedStorage),
}

/// A part column's string dictionary. Dictionaries written since Wave 2 are sorted in byte
/// order (code order == value order); legacy `DictU16` dictionaries may be in first-seen
/// order. For monolithic files `is_sorted()` is verified at load time; for `LDK2` files the
/// writer's flag is trusted and the block index is checked to be ascending.
pub(crate) struct StringDictionary {
    count: usize,
    empty_code: Option<u32>,
    sorted: bool,
    storage: Storage,
}

impl std::fmt::Debug for StringDictionary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StringDictionary")
            .field("count", &self.count)
            .field("blocked", &matches!(self.storage, Storage::Blocked(_)))
            .field("sorted", &self.sorted)
            .finish()
    }
}

#[inline]
fn read_u32(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

/// Validate a block payload `(n + 1) u32 offsets | bytes` (offsets start at 0, ascend and
/// end at the data length).
fn validate_block_payload(buf: &[u8], n: usize) -> Result<(), String> {
    let data_at = (n + 1) * 4;
    if buf.len() < data_at {
        return Err("corrupt dictionary block offsets".into());
    }
    let data_len = buf.len() - data_at;
    let mut prev = 0usize;
    for i in 0..=n {
        let o = read_u32(buf, i * 4) as usize;
        if (i == 0 && o != 0) || o < prev || o > data_len {
            return Err("corrupt dictionary block offsets".into());
        }
        prev = o;
    }
    if prev != data_len {
        return Err("corrupt dictionary block length".into());
    }
    Ok(())
}

/// Bytes of a block: a shared (cached or pinned-elsewhere) buffer, or a borrow of resident
/// dictionary memory.
enum BlockBuf<'a> {
    Shared(Arc<Vec<u8>>),
    Borrowed(&'a [u8]),
}

/// A view of `len` consecutive dictionary entries starting at code `first_code`.
///
/// Entry `i` is `data[offset(i)..offset(i + 1)]`, and all entries of the block are stored
/// contiguously in `data[offset(0)..offset(len)]` (which enables whole-block SIMD scans).
pub(crate) struct DictBlock<'a> {
    buf: BlockBuf<'a>,
    first_code: u32,
    len: usize,
    offsets_at: usize,
    data_at: usize,
}

impl<'a> DictBlock<'a> {
    #[inline]
    fn bytes(&self) -> &[u8] {
        match &self.buf {
            BlockBuf::Shared(a) => a,
            BlockBuf::Borrowed(b) => b,
        }
    }

    /// First code held by this block.
    #[inline]
    pub(crate) fn first_code(&self) -> u32 {
        self.first_code
    }

    /// Number of entries in this block.
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// Byte offset of entry `i` (`0..=len`) within [`Self::data`].
    #[inline]
    pub(crate) fn offset(&self, i: usize) -> usize {
        read_u32(self.bytes(), self.offsets_at + i * 4) as usize
    }

    /// The data region entries index into.
    #[inline]
    pub(crate) fn data(&self) -> &[u8] {
        &self.bytes()[self.data_at..]
    }

    /// Entry `i` (local index, `< len`).
    #[inline]
    pub(crate) fn entry(&self, i: usize) -> &[u8] {
        let b = self.bytes();
        let o = self.offsets_at + i * 4;
        let s = read_u32(b, o) as usize;
        let e = read_u32(b, o + 4) as usize;
        &b[self.data_at + s..self.data_at + e]
    }

    /// Binary search a sorted block: `Ok(local)` on a hit, else `Err(insertion_point)`.
    pub(crate) fn search(&self, needle: &[u8]) -> Result<usize, usize> {
        let (mut lo, mut hi) = (0usize, self.len);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.entry(mid).cmp(needle) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Ok(mid),
            }
        }
        Err(lo)
    }

    /// Call `hit(local_index)` once (in ascending order) for every entry containing the
    /// needle of `finder`, scanning the block's contiguous bytes in a single SIMD `memmem`
    /// pass and mapping hit positions to entries via binary search on the offsets. An empty
    /// needle matches every entry.
    pub(crate) fn for_each_containing(
        &self,
        finder: &memmem::Finder<'_>,
        mut hit: impl FnMut(usize),
    ) {
        let n = self.len;
        let needle_len = finder.needle().len();
        if needle_len == 0 {
            (0..n).for_each(hit);
            return;
        }
        let data = self.data();
        let end = self.offset(n);
        let mut pos = self.offset(0);
        let mut first = 0usize; // first entry that can still match
        while first < n && pos < end {
            let Some(rel) = finder.find(&data[pos..end]) else {
                break;
            };
            let at = pos + rel;
            // Last entry `i >= first` with offset(i) <= at (entries may be empty).
            let (mut lo, mut hi) = (first, n);
            while lo + 1 < hi {
                let mid = (lo + hi) / 2;
                if self.offset(mid) <= at {
                    lo = mid;
                } else {
                    hi = mid;
                }
            }
            let entry_end = self.offset(lo + 1);
            if at + needle_len <= entry_end {
                hit(lo);
            }
            // Either way, resume at the next entry: a hit is counted once, and a match that
            // straddles a boundary means the remainder of entry `lo` cannot match.
            first = lo + 1;
            pos = entry_end;
        }
    }
}

/// Per-code row counts of one `LDK3` dictionary block (`entry_count` LE `u32`s).
#[derive(Clone)]
pub(crate) struct BlockCounts(pub(crate) Arc<Vec<u8>>);

impl BlockCounts {
    /// Rows holding local entry `i` of the block.
    #[inline]
    pub(crate) fn get(&self, i: usize) -> u32 {
        read_u32(&self.0, i * 4)
    }

    pub(crate) fn len(&self) -> usize {
        self.0.len() / 4
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = u32> + '_ {
        self.0
            .as_chunks::<4>()
            .0
            .iter()
            .map(|c| u32::from_le_bytes(*c))
    }
}

/// Decode an `LDK3` front-coded block (`n` entries) into the standard
/// `(n + 1) u32 offsets | bytes` payload of exactly `total_len` bytes.
fn decode_front_coded(
    enc: &[u8],
    n: usize,
    total_len: usize,
    out: &mut Vec<u8>,
) -> Result<(), String> {
    const BAD: &str = "corrupt front-coded dictionary block";
    let data_at = (n + 1) * 4;
    if total_len < data_at {
        return Err(BAD.into());
    }
    out.clear();
    out.reserve(total_len);
    out.resize(data_at, 0);
    let mut pos = 0usize;
    let mut prev_start = data_at;
    for i in 0..n {
        let lcp = get_varint(enc, &mut pos).ok_or(BAD)? as usize;
        let suffix = get_varint(enc, &mut pos).ok_or(BAD)? as usize;
        let start = out.len();
        let grown = out
            .len()
            .checked_add(lcp)
            .and_then(|n| n.checked_add(suffix))
            .ok_or(BAD)?;
        if lcp > start - prev_start || grown > total_len {
            return Err(BAD.into());
        }
        let suffix_end = pos.checked_add(suffix).ok_or(BAD)?;
        out.extend_from_within(prev_start..prev_start + lcp);
        out.extend_from_slice(enc.get(pos..suffix_end).ok_or(BAD)?);
        pos = suffix_end;
        let rel = (start - data_at) as u32;
        out[i * 4..i * 4 + 4].copy_from_slice(&rel.to_le_bytes());
        prev_start = start;
    }
    if pos != enc.len() || out.len() != total_len {
        return Err(BAD.into());
    }
    let end = (out.len() - data_at) as u32;
    out[n * 4..n * 4 + 4].copy_from_slice(&end.to_le_bytes());
    Ok(())
}

impl StringDictionary {
    /// Open `col_<n>.dict` in any layout.
    pub(crate) fn load(path: &Path) -> Result<Self, String> {
        let file = open_cached_bin_file(path.to_path_buf())?;
        let meta = file
            .metadata()
            .map_err(|e| format!("stat {}: {e}", path.display()))?;
        let file_len = meta.len();
        let mut head = [0u8; BLOCKED_FIXED_HEADER];
        let head_len = (file_len as usize).min(BLOCKED_FIXED_HEADER);
        file.read_exact_at(&mut head[..head_len], 0)
            .map_err(|e| format!("read {}: {e}", path.display()))?;
        let is_v2 = &head[..4] == BLOCKED_MAGIC && head[4] & !FLAG_SORTED == 0;
        let is_v3 = (&head[..4] == BLOCKED_MAGIC_V3 || &head[..4] == BLOCKED_MAGIC_V4)
            && head[4] & !(FLAG_SORTED | FLAG_HAS_COUNTS) == 0;
        let is_blocked = head_len == BLOCKED_FIXED_HEADER && (is_v2 || is_v3);
        let res = if is_blocked {
            Self::load_blocked(file, FileStamp::from_meta(&meta), file_len, &head)
        } else {
            let mut raw = vec![0u8; file_len as usize];
            file.read_exact_at(&mut raw, 0)
                .map_err(|e| format!("read {}: {e}", path.display()))?;
            Self::load_monolithic(&raw)
        };
        res.map_err(|e| format!("{e} in {}", path.display()))
    }

    fn load_monolithic(raw: &[u8]) -> Result<Self, String> {
        if raw.len() < 4 {
            return Err("truncated dict".into());
        }
        let uncompressed_len = read_u32(raw, 0) as usize;
        if uncompressed_len > MAX_DICT_BLOCK_BYTES {
            return Err("corrupt dictionary header".into());
        }
        let buf = decompress_block(CompressionCodec::Zstd, &raw[4..], uncompressed_len)?;
        Self::from_raw(buf)
    }

    fn load_blocked(
        file: Arc<File>,
        stamp: FileStamp,
        file_len: u64,
        head: &[u8; BLOCKED_FIXED_HEADER],
    ) -> Result<Self, String> {
        const CORRUPT: &str = "corrupt blocked dictionary header";
        let v4 = &head[..4] == BLOCKED_MAGIC_V4;
        let v3 = v4 || &head[..4] == BLOCKED_MAGIC_V3;
        let has_counts = v3 && head[4] & FLAG_HAS_COUNTS != 0;
        let entry_fixed = if v4 {
            LDK4_INDEX_FIXED
        } else if v3 {
            LDK3_INDEX_FIXED
        } else {
            LDK2_INDEX_FIXED
        };
        let sorted = head[4] & FLAG_SORTED != 0;
        let empty_raw = read_u32(head, 5);
        let count = read_u32(head, 9) as usize;
        let block_size = read_u32(head, 13) as usize;
        let num_blocks = read_u32(head, 17) as usize;
        let index_len = read_u32(head, 21) as usize;
        // `LDK4`: granule count and the top-codes table precede the index.
        let (num_granules, top_codes, index_at) = if v4 {
            let mut extra = [0u8; LDK4_EXTRA_HEADER];
            file.read_exact_at(&mut extra, BLOCKED_FIXED_HEADER as u64)
                .map_err(|e| format!("read dictionary header: {e}"))?;
            let num_granules = read_u32(&extra, 0);
            let top_n = read_u32(&extra, 4) as usize;
            if top_n > TOP_CODES_MAX || (!has_counts && top_n != 0) {
                return Err(CORRUPT.into());
            }
            let mut raw = vec![0u8; top_n * 8];
            let at = (BLOCKED_FIXED_HEADER + LDK4_EXTRA_HEADER) as u64;
            if at + raw.len() as u64 > file_len {
                return Err(CORRUPT.into());
            }
            file.read_exact_at(&mut raw, at)
                .map_err(|e| format!("read dictionary top codes: {e}"))?;
            let top: Vec<(u32, u32)> = raw
                .as_chunks::<8>()
                .0
                .iter()
                .map(|c| (read_u32(c, 0), read_u32(c, 4)))
                .collect();
            if top.iter().any(|&(c, _)| c as usize >= count) {
                return Err(CORRUPT.into());
            }
            (Some(num_granules), top, at as usize + raw.len())
        } else {
            (None, Vec::new(), BLOCKED_FIXED_HEADER)
        };
        if !valid_block_geometry(count, block_size, num_blocks)
            || (index_at as u64).saturating_add(index_len as u64) > file_len
        {
            return Err(CORRUPT.into());
        }
        let mut index = vec![0u8; index_len];
        file.read_exact_at(&mut index, index_at as u64)
            .map_err(|e| format!("read dictionary index: {e}"))?;

        // Every index entry is at least `entry_fixed` bytes: bound the allocation by the
        // index actually read, never by an untrusted header count.
        if !num_blocks
            .checked_mul(entry_fixed)
            .is_some_and(|n| n <= index_len)
        {
            return Err(CORRUPT.into());
        }
        let in_file =
            |off: u64, len: u32| off.checked_add(len as u64).is_some_and(|e| e <= file_len);
        let mut blocks = Vec::with_capacity(num_blocks);
        let mut pos = 0usize;
        let mut first_code = 0u32;
        for b in 0..num_blocks {
            let fixed = index.get(pos..pos + entry_fixed).ok_or(CORRUPT)?;
            let file_offset = u64::from_le_bytes(fixed[0..8].try_into().unwrap());
            let compressed_len = read_u32(fixed, 8);
            let uncompressed_len = read_u32(fixed, 12);
            let entry_count = read_u32(fixed, 16);
            let key_len = read_u32(fixed, 20) as usize;
            let read_u64 = |at: usize| u64::from_le_bytes(fixed[at..at + 8].try_into().unwrap());
            let (encoded_len, row_count, byte_len_sum, counts_offset, counts_len) = if v3 {
                (
                    read_u32(fixed, 24),
                    read_u64(28),
                    read_u64(36),
                    read_u64(44),
                    read_u32(fixed, 52),
                )
            } else {
                (0, 0, 0, 0, 0)
            };
            let (max_count, granules_offset, granules_len) = if v4 {
                (read_u32(fixed, 56), read_u64(60), read_u32(fixed, 68))
            } else {
                (0, 0, 0)
            };
            pos += entry_fixed;
            let first_key: Box<[u8]> = index.get(pos..pos + key_len).ok_or(CORRUPT)?.into();
            pos += key_len;
            let expected = if b + 1 < num_blocks {
                block_size
            } else {
                count - b * block_size
            };
            if entry_count as usize != expected
                || !in_file(file_offset, compressed_len)
                || (uncompressed_len as usize) < (expected + 1) * 4
                || (uncompressed_len as usize) > MAX_DICT_BLOCK_BYTES
                || (v3 && (encoded_len as usize) > MAX_DICT_BLOCK_BYTES)
                || (has_counts && !in_file(counts_offset, counts_len))
                || (!has_counts && (counts_len != 0 || max_count != 0 || row_count != 0))
                || (v4 && !in_file(granules_offset, granules_len))
                || (v4 && max_count as u64 > row_count)
            {
                return Err(CORRUPT.into());
            }
            if sorted
                && blocks
                    .last()
                    .is_some_and(|p: &BlockIndexEntry| *p.first_key >= *first_key)
            {
                return Err("LDK2/LDK3 dictionary block index is not ascending".into());
            }
            blocks.push(BlockIndexEntry {
                file_offset,
                compressed_len,
                uncompressed_len,
                entry_count,
                first_code,
                first_key,
                encoded_len,
                row_count,
                byte_len_sum,
                counts_offset,
                counts_len,
                max_count,
                granules_offset,
                granules_len,
            });
            first_code += entry_count;
        }
        if pos != index_len {
            return Err(CORRUPT.into());
        }
        let empty_code = (empty_raw != NO_EMPTY_CODE).then_some(empty_raw);
        if empty_code.is_some_and(|c| c as usize >= count) {
            return Err(CORRUPT.into());
        }
        Ok(Self {
            count,
            empty_code,
            sorted,
            storage: Storage::Blocked(BlockedStorage {
                file,
                stamp,
                front_coded: v3,
                has_counts,
                num_granules,
                top_codes,
                blocks,
                block_size,
                pinned: (0..num_blocks).map(|_| OnceLock::new()).collect(),
                load_locks: (0..LOAD_LOCK_STRIPES).map(|_| Mutex::new(())).collect(),
            }),
        })
    }

    /// Parse and validate a decompressed legacy dictionary payload.
    pub(crate) fn from_raw(buf: Vec<u8>) -> Result<Self, String> {
        if buf.len() < 4 {
            return Err("corrupt dict header".into());
        }
        let count = read_u32(&buf, 0) as usize;
        let data_start = count
            .checked_add(1)
            .and_then(|n| n.checked_mul(4))
            .and_then(|n| n.checked_add(4))
            .filter(|&n| n <= buf.len())
            .ok_or("corrupt dict offsets")?;
        let data_len = buf.len() - data_start;
        let off = |i: usize| read_u32(&buf, 4 + i * 4) as usize;
        if off(0) != 0 {
            return Err("corrupt dict offsets".into());
        }
        let mut empty_code = None;
        let mut sorted = true;
        for i in 0..count {
            let (s, e) = (off(i), off(i + 1));
            if s > e || e > data_len {
                return Err("corrupt dict offsets".into());
            }
            if s == e && empty_code.is_none() {
                empty_code = Some(i as u32);
            }
            if sorted && i > 0 {
                let prev = &buf[data_start + off(i - 1)..data_start + s];
                if prev >= &buf[data_start + s..data_start + e] {
                    sorted = false;
                }
            }
        }
        Ok(Self {
            count,
            empty_code,
            sorted,
            storage: Storage::Monolithic { buf, data_start },
        })
    }

    /// Code of the empty string, if the dictionary holds one (code 0 when sorted).
    #[inline]
    pub(crate) fn empty_code(&self) -> Option<u32> {
        self.empty_code
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.count
    }

    /// `true` when entries are strictly ascending in byte order (code order == value order).
    #[inline]
    pub(crate) fn is_sorted(&self) -> bool {
        self.sorted
    }

    /// `true` for `LDK2` block-compressed dictionaries.
    #[cfg(test)]
    pub(crate) fn is_blocked(&self) -> bool {
        matches!(self.storage, Storage::Blocked(_))
    }

    /// `true` when the dictionary stores per-code row counts (`LDK3`). Legacy monolithic
    /// and `LDK2` dictionaries return `false` and callers fall back to scanning rows.
    #[inline]
    pub(crate) fn has_code_counts(&self) -> bool {
        matches!(&self.storage, Storage::Blocked(b) if b.has_counts)
    }

    /// `(block_row_count, block_byte_len_sum)` of block `idx` from the resident index:
    /// the non-NULL rows holding a code of the block and the sum of their byte lengths.
    /// `None` without code counts.
    #[inline]
    pub(crate) fn block_summary(&self, block_idx: usize) -> Option<(u64, u64)> {
        match &self.storage {
            Storage::Blocked(b) if b.has_counts => b
                .blocks
                .get(block_idx)
                .map(|e| (e.row_count, e.byte_len_sum)),
            _ => None,
        }
    }

    /// Non-NULL rows of the part (sum of every block's row count), when counts exist.
    pub(crate) fn total_code_rows(&self) -> Option<u64> {
        match &self.storage {
            Storage::Blocked(b) if b.has_counts => Some(b.blocks.iter().map(|e| e.row_count).sum()),
            _ => None,
        }
    }

    /// Per-code row counts of block `idx` as `entry_count` little-endian `u32`s (see
    /// [`BlockCounts`]), read on demand and shared through the global block cache.
    pub(crate) fn load_block_counts(&self, block_idx: usize) -> Result<Arc<Vec<u8>>, String> {
        let Storage::Blocked(b) = &self.storage else {
            return Err("dictionary has no code counts".into());
        };
        if !b.has_counts {
            return Err("dictionary has no code counts".into());
        }
        let e = b
            .blocks
            .get(block_idx)
            .ok_or("dictionary block out of range")?;
        let cache = block_cache::global();
        let key = BlockKey::new(b.stamp, e.counts_offset);
        if let Some(hit) = cache.and_then(|c| c.get(&key, e.entry_count as usize * 4)) {
            return Ok(hit);
        }
        let _guard = b.load_locks[block_idx % LOAD_LOCK_STRIPES]
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        code_stats::load_counts_block(&b.file, b.stamp, &e.stats_ref())
    }

    /// Typed view of [`Self::load_block_counts`].
    pub(crate) fn block_counts(&self, block_idx: usize) -> Result<BlockCounts, String> {
        Ok(BlockCounts(self.load_block_counts(block_idx)?))
    }

    #[inline]
    fn block_size(&self) -> usize {
        match &self.storage {
            Storage::Monolithic { .. } => DICT_BLOCK_ENTRIES,
            Storage::Blocked(b) => b.block_size,
        }
    }

    /// Number of blocks (legacy dictionaries are split into virtual blocks of
    /// [`DICT_BLOCK_ENTRIES`] entries).
    #[inline]
    pub(crate) fn num_blocks(&self) -> usize {
        self.count.div_ceil(self.block_size())
    }

    /// The block holding `code`.
    #[inline]
    pub(crate) fn block_of(&self, code: u32) -> usize {
        code as usize / self.block_size()
    }

    /// Codes held by block `idx`.
    #[inline]
    pub(crate) fn block_codes(&self, idx: usize) -> std::ops::Range<u32> {
        let bs = self.block_size();
        let start = idx * bs;
        start as u32..(start + bs).min(self.count) as u32
    }

    /// First (smallest, when sorted) key of block `idx`, from the resident index.
    pub(crate) fn block_first_key(&self, idx: usize) -> &[u8] {
        match &self.storage {
            Storage::Blocked(b) => &b.blocks[idx].first_key,
            Storage::Monolithic { buf, data_start } => {
                let i = idx * DICT_BLOCK_ENTRIES;
                let s = read_u32(buf, 4 + i * 4) as usize;
                let e = read_u32(buf, 8 + i * 4) as usize;
                &buf[data_start + s..data_start + e]
            }
        }
    }

    fn monolithic_block<'a>(&self, buf: &'a [u8], data_start: usize, idx: usize) -> DictBlock<'a> {
        let codes = self.block_codes(idx);
        DictBlock {
            buf: BlockBuf::Borrowed(buf),
            first_code: codes.start,
            len: codes.len(),
            offsets_at: 4 + codes.start as usize * 4,
            data_at: data_start,
        }
    }

    fn blocked_view<'a>(entry: &BlockIndexEntry, buf: BlockBuf<'a>) -> DictBlock<'a> {
        let n = entry.entry_count as usize;
        DictBlock {
            buf,
            first_code: entry.first_code,
            len: n,
            offsets_at: 0,
            data_at: (n + 1) * 4,
        }
    }

    /// Read + decompress + validate block `idx` of a blocked dictionary, sharing the result
    /// through the global block cache. Concurrent first loads of one block decode it once.
    fn fetch_block(b: &BlockedStorage, idx: usize) -> Result<Arc<Vec<u8>>, String> {
        if let Some(p) = b.pinned[idx].get() {
            return Ok(p.clone());
        }
        if let Some(hit) = Self::cached_block(b, idx) {
            return Ok(hit);
        }
        let _guard = b.load_locks[idx % LOAD_LOCK_STRIPES]
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        Self::fetch_block_locked(b, idx)
    }

    fn cached_block(b: &BlockedStorage, idx: usize) -> Option<Arc<Vec<u8>>> {
        let e = &b.blocks[idx];
        block_cache::global()?.get(
            &BlockKey::new(b.stamp, e.file_offset),
            e.uncompressed_len as usize,
        )
    }

    /// [`Self::fetch_block`] body; the caller holds block `idx`'s load lock.
    fn fetch_block_locked(b: &BlockedStorage, idx: usize) -> Result<Arc<Vec<u8>>, String> {
        if let Some(p) = b.pinned[idx].get() {
            return Ok(p.clone());
        }
        if let Some(hit) = Self::cached_block(b, idx) {
            return Ok(hit);
        }
        let e = &b.blocks[idx];
        let len = e.uncompressed_len as usize;
        let mut comp = vec![0u8; e.compressed_len as usize];
        b.file
            .read_exact_at(&mut comp, e.file_offset)
            .map_err(|err| format!("pread dictionary block at {}: {err}", e.file_offset))?;
        let mut out = Vec::with_capacity(len);
        if b.front_coded {
            let mut enc = Vec::with_capacity(e.encoded_len as usize);
            decompress_into(
                CompressionCodec::Zstd,
                &comp,
                e.encoded_len as usize,
                &mut enc,
            )?;
            decode_front_coded(&enc, e.entry_count as usize, len, &mut out)?;
        } else {
            decompress_into(CompressionCodec::Zstd, &comp, len, &mut out)?;
        }
        validate_block_payload(&out, e.entry_count as usize)?;
        let out = Arc::new(out);
        Ok(match block_cache::global() {
            Some(c) => c.insert(BlockKey::new(b.stamp, e.file_offset), out),
            None => out,
        })
    }

    /// Block `idx` for bulk access: served from the global block cache (blocked layout) or
    /// borrowed from resident memory (legacy layout). Nothing is pinned.
    pub(crate) fn load_block(&self, idx: usize) -> Result<DictBlock<'_>, String> {
        match &self.storage {
            Storage::Monolithic { buf, data_start } => {
                Ok(self.monolithic_block(buf, *data_start, idx))
            }
            Storage::Blocked(b) => Ok(Self::blocked_view(
                &b.blocks[idx],
                BlockBuf::Shared(Self::fetch_block(b, idx)?),
            )),
        }
    }

    /// Block `idx`, pinned for the dictionary's lifetime (see module docs).
    fn pinned_block(&self, idx: usize) -> Result<DictBlock<'_>, String> {
        match &self.storage {
            Storage::Monolithic { buf, data_start } => {
                Ok(self.monolithic_block(buf, *data_start, idx))
            }
            Storage::Blocked(b) => {
                let slot = &b.pinned[idx];
                let data = match slot.get() {
                    Some(d) => d,
                    None => {
                        let _guard = b.load_locks[idx % LOAD_LOCK_STRIPES]
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        let loaded = Self::fetch_block_locked(b, idx)?;
                        slot.get_or_init(|| loaded)
                    }
                };
                Ok(Self::blocked_view(
                    &b.blocks[idx],
                    BlockBuf::Borrowed(data.as_slice()),
                ))
            }
        }
    }

    /// Bytes of `code`, pinning its block on first touch.
    #[inline]
    pub(crate) fn try_get_bytes(&self, code: u32) -> Result<&[u8], String> {
        if code as usize >= self.count {
            return Err(format!(
                "dictionary code {code} out of range ({} entries)",
                self.count
            ));
        }
        match &self.storage {
            Storage::Monolithic { buf, data_start } => {
                let o = 4 + code as usize * 4;
                let s = read_u32(buf, o) as usize;
                let e = read_u32(buf, o + 4) as usize;
                Ok(&buf[data_start + s..data_start + e])
            }
            Storage::Blocked(_) => {
                let idx = self.block_of(code);
                let first = self.block_codes(idx).start;
                let block = self.pinned_block(idx)?;
                // `block` borrows pinned memory owned by `self`.
                let (s, e) = {
                    let i = (code - first) as usize;
                    (block.offset(i), block.offset(i + 1))
                };
                match block.buf {
                    BlockBuf::Borrowed(b) => Ok(&b[block.data_at + s..block.data_at + e]),
                    BlockBuf::Shared(_) => unreachable!("pinned blocks are borrowed"),
                }
            }
        }
    }

    /// Bytes of `code` for row-wise consumers.
    ///
    /// # Panics
    /// If a block of a blocked dictionary cannot be read or fails validation (the immutable
    /// part file became unreadable or corrupt). Paths that can propagate errors use
    /// [`Self::try_get_bytes`] / [`DictBlockCursor`].
    #[inline]
    pub(crate) fn get_bytes(&self, code: u32) -> &[u8] {
        match self.try_get_bytes(code) {
            Ok(b) => b,
            Err(e) => panic!("string dictionary read failed: {e}"),
        }
    }

    /// Binary search a sorted dictionary: `Ok(Ok(code))` if `needle` is present, otherwise
    /// `Ok(Err(insertion_point))` (the first code whose value is greater than `needle`).
    /// Blocked dictionaries locate the single candidate block from the resident index and
    /// read only that block. Only meaningful when [`Self::is_sorted`].
    pub(crate) fn try_binary_search(&self, needle: &[u8]) -> Result<Result<u32, u32>, String> {
        debug_assert!(self.sorted, "binary_search on unsorted dictionary");
        let Some(idx) = self.block_for_key(needle) else {
            return Ok(Err(0));
        };
        let block = self.pinned_block(idx)?;
        let first = block.first_code();
        Ok(match block.search(needle) {
            Ok(i) => Ok(first + i as u32),
            Err(i) => Err(first + i as u32),
        })
    }

    /// The only block that can hold `needle` in a sorted dictionary (the last block whose
    /// first key is `<= needle`), found from the resident index; `None` when `needle`
    /// sorts before every entry.
    pub(crate) fn block_for_key(&self, needle: &[u8]) -> Option<usize> {
        let (mut lo, mut hi) = (0usize, self.num_blocks());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.block_first_key(mid) <= needle {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo.checked_sub(1)
    }

    /// Infallible [`Self::try_binary_search`] (panics like [`Self::get_bytes`]).
    #[cfg(test)]
    pub(crate) fn binary_search(&self, needle: &[u8]) -> Result<u32, u32> {
        match self.try_binary_search(needle) {
            Ok(r) => r,
            Err(e) => panic!("string dictionary read failed: {e}"),
        }
    }

    /// First code whose value is `>= needle` (`strict == false`) or `> needle` (`strict`).
    #[cfg(test)]
    pub(crate) fn lower_bound(&self, needle: &[u8], strict: bool) -> u32 {
        match self.binary_search(needle) {
            Ok(c) if strict => c + 1,
            Ok(c) => c,
            Err(c) => c,
        }
    }

    /// Fallible [`Self::lower_bound`].
    pub(crate) fn try_lower_bound(&self, needle: &[u8], strict: bool) -> Result<u32, String> {
        Ok(match self.try_binary_search(needle)? {
            Ok(c) if strict => c + 1,
            Ok(c) => c,
            Err(c) => c,
        })
    }
}

impl CodeStatsView for StringDictionary {
    fn stats_num_codes(&self) -> usize {
        self.count
    }

    fn stats_block_size(&self) -> usize {
        self.block_size()
    }

    fn stats_num_granules(&self) -> Option<u32> {
        match &self.storage {
            Storage::Blocked(b) => b.num_granules,
            Storage::Monolithic { .. } => None,
        }
    }

    fn top_codes(&self) -> &[(u32, u32)] {
        match &self.storage {
            Storage::Blocked(b) => &b.top_codes,
            Storage::Monolithic { .. } => &[],
        }
    }

    fn block_max_count(&self, block_idx: usize) -> Option<u32> {
        match &self.storage {
            Storage::Blocked(b) if b.num_granules.is_some() && b.has_counts => {
                b.blocks.get(block_idx).map(|e| e.max_count)
            }
            _ => None,
        }
    }

    fn block_granule_spans(&self, block_idx: usize) -> Result<Option<GranuleSpans>, String> {
        let Storage::Blocked(b) = &self.storage else {
            return Ok(None);
        };
        let Some(num_granules) = b.num_granules else {
            return Ok(None);
        };
        let e = b
            .blocks
            .get(block_idx)
            .ok_or("dictionary block out of range")?;
        code_stats::load_granules_block(&b.file, b.stamp, &e.stats_ref(), num_granules)
            .map(|a| Some(GranuleSpans(a)))
    }
}

/// Sequential reader over one dictionary that keeps the most recently used block, so
/// ascending code access loads each block once and pins nothing.
pub(crate) struct DictBlockCursor<'d> {
    dict: &'d StringDictionary,
    cur: Option<(usize, DictBlock<'d>)>,
}

impl<'d> DictBlockCursor<'d> {
    pub(crate) fn new(dict: &'d StringDictionary) -> Self {
        Self { dict, cur: None }
    }

    /// Make block `idx` current and return it.
    pub(crate) fn block(&mut self, idx: usize) -> Result<&DictBlock<'d>, String> {
        if self.cur.as_ref().map(|(i, _)| *i) != Some(idx) {
            self.cur = None;
            self.cur = Some((idx, self.dict.load_block(idx)?));
        }
        Ok(&self.cur.as_ref().unwrap().1)
    }

    /// Code of `needle` in a sorted dictionary, reading at most one block (none when the
    /// current block already covers it).
    pub(crate) fn find(&mut self, needle: &[u8]) -> Result<Option<u32>, String> {
        let Some(idx) = self.dict.block_for_key(needle) else {
            return Ok(None);
        };
        let block = self.block(idx)?;
        Ok(block
            .search(needle)
            .ok()
            .map(|i| block.first_code() + i as u32))
    }

    /// Bytes of `code`.
    pub(crate) fn get(&mut self, code: u32) -> Result<&[u8], String> {
        if code as usize >= self.dict.len() {
            return Err(format!("dictionary code {code} out of range"));
        }
        let idx = self.dict.block_of(code);
        let block = self.block(idx)?;
        Ok(block.entry((code - block.first_code()) as usize))
    }
}

/// Encode a sorted dictionary as an `LDK2` file image (see module docs). New parts write
/// `LDK3`; this stays for backward-compatibility tests.
#[cfg(test)]
pub(crate) fn encode_blocked_dict(vals: &[&str], sorted: bool) -> Result<Vec<u8>, String> {
    let count = u32::try_from(vals.len()).map_err(|_| "dictionary too large".to_string())?;
    let chunks: Vec<&[&str]> = vals.chunks(DICT_BLOCK_ENTRIES).collect();
    let mut payloads = Vec::with_capacity(chunks.len());
    for chunk in &chunks {
        let bytes: usize = chunk.iter().map(|s| s.len()).sum();
        let mut raw = Vec::with_capacity((chunk.len() + 1) * 4 + bytes);
        let mut off = 0u32;
        raw.extend_from_slice(&off.to_le_bytes());
        for s in chunk.iter() {
            off = off
                .checked_add(s.len() as u32)
                .ok_or("dictionary block exceeds 4 GiB")?;
            raw.extend_from_slice(&off.to_le_bytes());
        }
        for s in chunk.iter() {
            raw.extend_from_slice(s.as_bytes());
        }
        let raw_len = u32::try_from(raw.len()).map_err(|_| "dictionary block exceeds 4 GiB")?;
        let comp = crate::format::compress_block(CompressionCodec::Zstd, &raw)?;
        payloads.push((raw_len, comp));
    }
    let index_len: usize = chunks.iter().map(|c| 24 + c[0].len()).sum();
    let header_len = BLOCKED_FIXED_HEADER + index_len;
    let total = header_len + payloads.iter().map(|(_, c)| c.len()).sum::<usize>();

    let empty_code = if sorted {
        vals.first().filter(|s| s.is_empty()).map(|_| 0u32)
    } else {
        vals.iter().position(|s| s.is_empty()).map(|p| p as u32)
    };
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(BLOCKED_MAGIC);
    out.push(if sorted { FLAG_SORTED } else { 0 });
    out.extend_from_slice(&empty_code.unwrap_or(NO_EMPTY_CODE).to_le_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    out.extend_from_slice(&(DICT_BLOCK_ENTRIES as u32).to_le_bytes());
    out.extend_from_slice(&(chunks.len() as u32).to_le_bytes());
    out.extend_from_slice(
        &u32::try_from(index_len)
            .map_err(|_| "dictionary index exceeds 4 GiB")?
            .to_le_bytes(),
    );
    let mut file_offset = header_len as u64;
    for (chunk, (raw_len, comp)) in chunks.iter().zip(&payloads) {
        let key = chunk[0].as_bytes();
        out.extend_from_slice(&file_offset.to_le_bytes());
        out.extend_from_slice(&(comp.len() as u32).to_le_bytes());
        out.extend_from_slice(&raw_len.to_le_bytes());
        out.extend_from_slice(&(chunk.len() as u32).to_le_bytes());
        out.extend_from_slice(&(key.len() as u32).to_le_bytes());
        out.extend_from_slice(key);
        file_offset += comp.len() as u64;
    }
    debug_assert_eq!(out.len(), header_len);
    for (_, comp) in &payloads {
        out.extend_from_slice(comp);
    }
    Ok(out)
}

/// Length of the common prefix of `a` and `b`.
#[inline]
fn common_prefix(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

/// Encode a sorted dictionary and its per-code row counts (`counts[code]` = non-NULL rows
/// with that code) as a legacy `LDK3` file image (see module docs). New parts write `LDK4`;
/// this stays for backward-compatibility tests.
#[cfg(test)]
pub(crate) fn encode_ldk3_dict(vals: &[&str], counts: &[u32]) -> Result<Vec<u8>, String> {
    if counts.len() != vals.len() {
        return Err("dictionary counts length mismatch".into());
    }
    let stats = CodeStats {
        counts: counts.to_vec(),
        first_granule: vec![0; counts.len()],
        last_granule: vec![0; counts.len()],
    };
    encode_blocked_with_stats(vals, &stats, None, true)
}

/// Encode a sorted dictionary with its per-code statistics as an `LDK4` file image (see
/// module docs). `num_granules` is the part's granule count.
pub(crate) fn encode_ldk4_dict(
    vals: &[&str],
    stats: &CodeStats,
    num_granules: u32,
) -> Result<Vec<u8>, String> {
    encode_blocked_with_stats(vals, stats, Some(num_granules), true)
}

/// Shared `LDK3` (`num_granules == None`) / `LDK4` encoder. Blocks are front-coded and
/// compressed in parallel. When `store_counts` is `false`, per-code counts, top codes,
/// and block count/length summaries are omitted (granule spans are still written).
fn encode_blocked_with_stats(
    vals: &[&str],
    stats: &CodeStats,
    num_granules: Option<u32>,
    store_counts: bool,
) -> Result<Vec<u8>, String> {
    use rayon::prelude::*;
    if stats.counts.len() != vals.len()
        || stats.first_granule.len() != vals.len()
        || stats.last_granule.len() != vals.len()
    {
        return Err("dictionary counts length mismatch".into());
    }
    let v4 = num_granules.is_some();
    let count = u32::try_from(vals.len()).map_err(|_| "dictionary too large".to_string())?;
    let zstd3 = |raw: &[u8]| {
        zstd::bulk::compress(raw, LDK3_ZSTD_LEVEL).map_err(|e| format!("zstd compress failed: {e}"))
    };
    struct Encoded {
        comp: Vec<u8>,
        encoded_len: u32,
        raw_len: u32,
        bytes: u64,
        stats: code_stats::EncodedStatsBlock,
    }
    let blocks: Vec<Encoded> = vals
        .par_chunks(DICT_BLOCK_ENTRIES)
        .enumerate()
        .map(|(bi, chunk)| -> Result<Encoded, String> {
            let first = bi * DICT_BLOCK_ENTRIES;
            let mut enc = Vec::new();
            let mut prev: &[u8] = &[];
            let mut payload = 0usize;
            let mut bytes = 0u64;
            for (i, s) in chunk.iter().enumerate() {
                let s = s.as_bytes();
                let lcp = common_prefix(prev, s);
                put_varint(&mut enc, lcp as u64);
                put_varint(&mut enc, (s.len() - lcp) as u64);
                enc.extend_from_slice(&s[lcp..]);
                payload += s.len();
                prev = s;
                if store_counts {
                    bytes += stats.counts[first + i] as u64 * s.len() as u64;
                }
            }
            let raw_len = u32::try_from((chunk.len() + 1) * 4 + payload)
                .map_err(|_| "dictionary block exceeds 4 GiB")?;
            Ok(Encoded {
                comp: zstd3(&enc)?,
                encoded_len: u32::try_from(enc.len())
                    .map_err(|_| "dictionary block exceeds 4 GiB")?,
                raw_len,
                bytes,
                stats: code_stats::encode_stats_block_with_opts(
                    stats,
                    first..first + chunk.len(),
                    store_counts,
                )?,
            })
        })
        .collect::<Result<_, _>>()?;
    let entry_fixed = if v4 {
        LDK4_INDEX_FIXED
    } else {
        LDK3_INDEX_FIXED
    };
    let index_len: usize = vals
        .chunks(DICT_BLOCK_ENTRIES)
        .map(|c| entry_fixed + c[0].len())
        .sum();
    let top = if v4 && store_counts {
        code_stats::top_codes(&stats.counts)
    } else {
        Vec::new()
    };
    let prefix_len = BLOCKED_FIXED_HEADER
        + if v4 {
            LDK4_EXTRA_HEADER + top.len() * 8
        } else {
            0
        };
    let header_len = prefix_len + index_len;
    let granules_total: usize = if v4 {
        blocks.iter().map(|b| b.stats.granules.len()).sum()
    } else {
        0
    };
    let total = header_len
        + granules_total
        + blocks
            .iter()
            .map(|b| b.comp.len() + b.stats.counts.len())
            .sum::<usize>();
    let empty_code = vals.first().filter(|s| s.is_empty()).map(|_| 0u32);
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(if v4 {
        BLOCKED_MAGIC_V4
    } else {
        BLOCKED_MAGIC_V3
    });
    out.push(if store_counts {
        FLAG_SORTED | FLAG_HAS_COUNTS
    } else {
        FLAG_SORTED
    });
    out.extend_from_slice(&empty_code.unwrap_or(NO_EMPTY_CODE).to_le_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    out.extend_from_slice(&(DICT_BLOCK_ENTRIES as u32).to_le_bytes());
    out.extend_from_slice(&(blocks.len() as u32).to_le_bytes());
    out.extend_from_slice(
        &u32::try_from(index_len)
            .map_err(|_| "dictionary index exceeds 4 GiB")?
            .to_le_bytes(),
    );
    if let Some(ng) = num_granules {
        out.extend_from_slice(&ng.to_le_bytes());
        out.extend_from_slice(&(top.len() as u32).to_le_bytes());
        for &(c, n) in &top {
            out.extend_from_slice(&c.to_le_bytes());
            out.extend_from_slice(&n.to_le_bytes());
        }
    }
    debug_assert_eq!(out.len(), prefix_len);
    let strings_len: u64 = blocks.iter().map(|b| b.comp.len() as u64).sum();
    let counts_len: u64 = blocks.iter().map(|b| b.stats.counts.len() as u64).sum();
    let mut file_offset = header_len as u64;
    let mut counts_offset = header_len as u64 + strings_len;
    let mut granules_offset = counts_offset + counts_len;
    for (chunk, b) in vals.chunks(DICT_BLOCK_ENTRIES).zip(&blocks) {
        let key = chunk[0].as_bytes();
        out.extend_from_slice(&file_offset.to_le_bytes());
        out.extend_from_slice(&(b.comp.len() as u32).to_le_bytes());
        out.extend_from_slice(&b.raw_len.to_le_bytes());
        out.extend_from_slice(&(chunk.len() as u32).to_le_bytes());
        out.extend_from_slice(&(key.len() as u32).to_le_bytes());
        out.extend_from_slice(&b.encoded_len.to_le_bytes());
        out.extend_from_slice(&b.stats.row_count.to_le_bytes());
        out.extend_from_slice(&b.bytes.to_le_bytes());
        out.extend_from_slice(&(if store_counts { counts_offset } else { 0u64 }).to_le_bytes());
        out.extend_from_slice(&(b.stats.counts.len() as u32).to_le_bytes());
        if v4 {
            out.extend_from_slice(&b.stats.max_count.to_le_bytes());
            out.extend_from_slice(&granules_offset.to_le_bytes());
            out.extend_from_slice(&(b.stats.granules.len() as u32).to_le_bytes());
            granules_offset += b.stats.granules.len() as u64;
        }
        out.extend_from_slice(key);
        file_offset += b.comp.len() as u64;
        counts_offset += b.stats.counts.len() as u64;
    }
    debug_assert_eq!(out.len(), header_len);
    for b in &blocks {
        out.extend_from_slice(&b.comp);
    }
    for b in &blocks {
        out.extend_from_slice(&b.stats.counts);
    }
    if v4 {
        for b in &blocks {
            out.extend_from_slice(&b.stats.granules);
        }
    }
    Ok(out)
}

/// Encode a dictionary in the legacy monolithic layout (see module docs).
pub(crate) fn encode_monolithic_dict(vals: &[&str]) -> Result<Vec<u8>, String> {
    let payload_bytes: usize = vals.iter().map(|s| s.len()).sum();
    let mut raw = Vec::with_capacity(4 + (vals.len() + 1) * 4 + payload_bytes);
    raw.extend_from_slice(&(vals.len() as u32).to_le_bytes());
    let mut off = 0u32;
    raw.extend_from_slice(&off.to_le_bytes());
    for s in vals {
        off = off
            .checked_add(s.len() as u32)
            .ok_or("dictionary byte length overflow")?;
        raw.extend_from_slice(&off.to_le_bytes());
    }
    for s in vals {
        raw.extend_from_slice(s.as_bytes());
    }
    let raw_len = u32::try_from(raw.len()).map_err(|_| "dictionary exceeds 4 GiB")?;
    let comp = crate::format::compress_block(CompressionCodec::Zstd, &raw)?;
    let mut out = Vec::with_capacity(4 + comp.len());
    out.extend_from_slice(&raw_len.to_le_bytes());
    out.extend_from_slice(&comp);
    Ok(out)
}

/// Encode `vals` (sorted when `sorted`) as `LDK2` / monolithic by size (pre-`LDK3`
/// layouts, kept for backward-compatibility tests).
#[cfg(test)]
pub(crate) fn encode_dict_file(vals: &[&str], sorted: bool) -> Result<Vec<u8>, String> {
    if vals.len() > DICT_BLOCK_ENTRIES {
        encode_blocked_dict(vals, sorted)
    } else {
        encode_monolithic_dict(vals)
    }
}

/// Encode sorted `vals` with per-code statistics in the layout the writer picks for its
/// size: `LDK4` above [`DICT_BLOCK_ENTRIES`] entries, else monolithic (statistics dropped).
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn encode_sorted_dict_file(
    vals: &[&str],
    stats: &CodeStats,
    num_granules: u32,
) -> Result<Vec<u8>, String> {
    encode_sorted_dict_file_with_counts(vals, stats, num_granules, true)
}

/// Same as [`encode_sorted_dict_file`], controlling whether per-code counts and top codes
/// are written into `LDK4`.
pub(crate) fn encode_sorted_dict_file_with_counts(
    vals: &[&str],
    stats: &CodeStats,
    num_granules: u32,
    store_counts: bool,
) -> Result<Vec<u8>, String> {
    if vals.len() > DICT_BLOCK_ENTRIES {
        encode_blocked_with_stats(vals, stats, Some(num_granules), store_counts)
    } else {
        encode_monolithic_dict(vals)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_tmp(name: &str, bytes: &[u8]) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "lamina_dict_{name}_{}_{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("col_0.dict");
        std::fs::write(&p, bytes).unwrap();
        p
    }

    fn sorted_vals(n: usize) -> Vec<String> {
        // Includes "" (code 0), multi-byte UTF-8 and varying lengths.
        let mut v: Vec<String> = (0..n)
            .map(|i| match i % 3 {
                0 => format!("http://host{}.example/{i}", i % 97),
                1 => format!("straße/{i:07}"),
                _ => format!("k{i:08}"),
            })
            .collect();
        v.push(String::new());
        v.sort();
        v.dedup();
        v
    }

    #[test]
    fn blocked_roundtrip_search_and_empty_code() {
        let owned = sorted_vals(10_000);
        let vals: Vec<&str> = owned.iter().map(String::as_str).collect();
        assert!(vals.len() > 2 * DICT_BLOCK_ENTRIES);
        let p = write_tmp("roundtrip", &encode_dict_file(&vals, true).unwrap());
        let d = StringDictionary::load(&p).unwrap();
        assert!(d.is_blocked() && d.is_sorted());
        assert_eq!(d.len(), vals.len());
        assert_eq!(d.empty_code(), Some(0));
        assert_eq!(d.num_blocks(), vals.len().div_ceil(DICT_BLOCK_ENTRIES));
        for (code, s) in vals.iter().enumerate() {
            assert_eq!(d.get_bytes(code as u32), s.as_bytes());
            assert_eq!(d.binary_search(s.as_bytes()), Ok(code as u32));
        }
        // Misses: before everything (impossible, "" is first), between, after everything.
        assert_eq!(d.binary_search(b"\xff\xff"), Err(vals.len() as u32));
        let probe = format!("{}~", vals[5000]);
        let want = vals.partition_point(|v| v.as_bytes() <= probe.as_bytes()) as u32;
        assert_eq!(d.binary_search(probe.as_bytes()), Err(want));
        // Block-boundary keys resolve exactly.
        for b in 0..d.num_blocks() {
            let first = d.block_codes(b).start;
            assert_eq!(d.block_first_key(b), vals[first as usize].as_bytes());
            assert_eq!(d.lower_bound(d.block_first_key(b), true), first + 1);
        }
        // Cursor access in any order.
        let mut cur = DictBlockCursor::new(&d);
        for code in [9_000u32, 3, 4096, 4095, 8191, 8192] {
            assert_eq!(cur.get(code).unwrap(), vals[code as usize].as_bytes());
        }
        assert!(cur.get(vals.len() as u32).is_err());
    }

    #[test]
    fn small_dicts_stay_monolithic_and_legacy_unsorted_loads() {
        let vals = ["b", "", "a"];
        let p = write_tmp("legacy", &encode_dict_file(&vals, false).unwrap());
        let d = StringDictionary::load(&p).unwrap();
        assert!(!d.is_blocked());
        assert!(!d.is_sorted());
        assert_eq!(d.empty_code(), Some(1));
        assert_eq!(d.get_bytes(2), b"a");
        assert_eq!(d.num_blocks(), 1);
        let blk = d.load_block(0).unwrap();
        assert_eq!((blk.len(), blk.entry(0)), (3, &b"b"[..]));
    }

    #[test]
    fn whole_block_memmem_matches_per_entry_scan() {
        let owned = sorted_vals(9_000);
        let vals: Vec<&str> = owned.iter().map(String::as_str).collect();
        for blocked in [true, false] {
            let bytes = if blocked {
                encode_blocked_dict(&vals, true).unwrap()
            } else {
                encode_monolithic_dict(&vals).unwrap()
            };
            let p = write_tmp(&format!("memmem{blocked}"), &bytes);
            let d = StringDictionary::load(&p).unwrap();
            assert_eq!(d.is_blocked(), blocked);
            for needle in ["host1", "ß", "/00", "k0000", "zzz", "", "e/"] {
                let finder = memmem::Finder::new(needle.as_bytes());
                let mut got = Vec::new();
                for b in 0..d.num_blocks() {
                    let blk = d.load_block(b).unwrap();
                    blk.for_each_containing(&finder, |i| got.push(blk.first_code() + i as u32));
                }
                let want: Vec<u32> = (0..vals.len() as u32)
                    .filter(|&c| vals[c as usize].contains(needle))
                    .collect();
                assert_eq!(got, want, "needle {needle:?} blocked={blocked}");
            }
        }
    }

    #[test]
    fn memmem_ignores_matches_across_entry_boundaries() {
        let vals: Vec<String> = (0..DICT_BLOCK_ENTRIES + 10)
            .map(|i| format!("a{i:06}b"))
            .collect();
        let refs: Vec<&str> = vals.iter().map(String::as_str).collect();
        let p = write_tmp("boundary", &encode_blocked_dict(&refs, true).unwrap());
        let d = StringDictionary::load(&p).unwrap();
        // "ba" only occurs across entry boundaries.
        let finder = memmem::Finder::new(b"ba");
        for b in 0..d.num_blocks() {
            d.load_block(b)
                .unwrap()
                .for_each_containing(&finder, |_| panic!("false match"));
        }
    }

    #[test]
    fn block_cache_serves_and_shares_blocks() {
        let owned = sorted_vals(12_000);
        let vals: Vec<&str> = owned.iter().map(String::as_str).collect();
        let p = write_tmp("cache", &encode_blocked_dict(&vals, true).unwrap());
        let d = StringDictionary::load(&p).unwrap();
        let Storage::Blocked(b) = &d.storage else {
            unreachable!()
        };
        let cache = block_cache::BlockCache::new(64 << 20);
        let e = &b.blocks[1];
        let key = BlockKey::new(b.stamp, e.file_offset);
        let fetched = StringDictionary::fetch_block(b, 1).unwrap();
        let shared = cache.insert(key, fetched.clone());
        assert!(Arc::ptr_eq(&shared, &fetched));
        let hit = cache.get(&key, e.uncompressed_len as usize).unwrap();
        assert!(Arc::ptr_eq(&hit, &fetched));
        // Pinning is per touched block only.
        let _ = d.get_bytes(5);
        assert!(b.pinned[0].get().is_some());
        assert!(b.pinned[1].get().is_none() && b.pinned[2].get().is_none());
    }

    #[test]
    fn concurrent_first_access_loads_each_block_once() {
        let owned = sorted_vals(20_000);
        let vals: Vec<&str> = owned.iter().map(String::as_str).collect();
        let p = write_tmp("herd", &encode_blocked_dict(&vals, true).unwrap());
        let d = StringDictionary::load(&p).unwrap();
        std::thread::scope(|s| {
            for t in 0..8 {
                let (d, vals) = (&d, &vals);
                s.spawn(move || {
                    for i in 0..vals.len() {
                        let code = ((i * 7919 + t) % vals.len()) as u32;
                        assert_eq!(d.get_bytes(code), vals[code as usize].as_bytes());
                    }
                });
            }
        });
        let Storage::Blocked(b) = &d.storage else {
            unreachable!()
        };
        // Every pinned block is a single shared allocation.
        assert!(b.pinned.iter().all(|p| p.get().is_some()));
    }

    fn ldk3_vals() -> Vec<String> {
        // "", multi-byte UTF-8, long shared prefixes (> 255 bytes) and varying lengths.
        let long = "x".repeat(300);
        let mut v = sorted_vals(9_500);
        for i in 0..700 {
            v.push(format!("{long}/{i:05}"));
            v.push(format!("{long}{long}ü{i}"));
        }
        v.push("日本語/テスト".into());
        v.sort();
        v.dedup();
        v
    }

    #[test]
    fn ldk3_roundtrip_counts_and_summaries() {
        let owned = ldk3_vals();
        let vals: Vec<&str> = owned.iter().map(String::as_str).collect();
        let counts: Vec<u32> = (0..vals.len())
            .map(|i| 1 + (i % 7 == 0) as u32 * (i as u32 % 300))
            .collect();
        let image = encode_ldk3_dict(&vals, &counts).unwrap();
        let p = write_tmp("ldk3", &image);
        let d = StringDictionary::load(&p).unwrap();
        assert!(d.is_blocked() && d.is_sorted() && d.has_code_counts());
        assert_eq!((d.len(), d.empty_code()), (vals.len(), Some(0)));
        for (code, s) in vals.iter().enumerate() {
            assert_eq!(d.get_bytes(code as u32), s.as_bytes());
            assert_eq!(d.binary_search(s.as_bytes()), Ok(code as u32));
        }
        let mut total = 0u64;
        for b in 0..d.num_blocks() {
            let codes = d.block_codes(b);
            let bc = d.block_counts(b).unwrap();
            assert_eq!(bc.len(), codes.len());
            let want: Vec<u32> = counts[codes.start as usize..codes.end as usize].to_vec();
            assert_eq!(bc.iter().collect::<Vec<_>>(), want);
            assert_eq!(bc.get(3), want[3]);
            let rows: u64 = want.iter().map(|&c| c as u64).sum();
            let bytes: u64 = codes
                .clone()
                .map(|c| counts[c as usize] as u64 * vals[c as usize].len() as u64)
                .sum();
            assert_eq!(d.block_summary(b), Some((rows, bytes)));
            total += rows;
            // Whole-block SIMD scans see the same contiguous bytes as LDK2.
            let blk = d.load_block(b).unwrap();
            let finder = memmem::Finder::new(b"/0");
            let mut got = Vec::new();
            blk.for_each_containing(&finder, |i| got.push(codes.start + i as u32));
            let want: Vec<u32> = codes.filter(|&c| vals[c as usize].contains("/0")).collect();
            assert_eq!(got, want);
        }
        assert_eq!(d.total_code_rows(), Some(total));
        assert!(d.block_summary(d.num_blocks()).is_none());
        // Front coding shrinks the file vs LDK2.
        let ldk2 = encode_blocked_dict(&vals, true).unwrap();
        assert!(
            image.len() < ldk2.len(),
            "{} vs {}",
            image.len(),
            ldk2.len()
        );
    }

    #[test]
    fn ldk3_single_entry_and_empty_dicts() {
        for vals in [vec!["only"], vec![""], vec![]] {
            let counts = vec![5u32; vals.len()];
            let p = write_tmp(
                &format!("ldk3_small{}", vals.len()),
                &encode_ldk3_dict(&vals, &counts).unwrap(),
            );
            let d = StringDictionary::load(&p).unwrap();
            assert_eq!(d.len(), vals.len());
            for (c, v) in vals.iter().enumerate() {
                assert_eq!(d.get_bytes(c as u32), v.as_bytes());
                assert_eq!(d.block_counts(0).unwrap().get(c), 5);
            }
            assert_eq!(d.total_code_rows(), Some(5 * vals.len() as u64));
        }
        assert!(encode_ldk3_dict(&["a"], &[]).is_err());
    }

    #[test]
    fn legacy_layouts_have_no_code_counts() {
        let owned = sorted_vals(9_000);
        let vals: Vec<&str> = owned.iter().map(String::as_str).collect();
        for (name, image) in [
            ("v2", encode_blocked_dict(&vals, true).unwrap()),
            ("mono", encode_monolithic_dict(&vals).unwrap()),
        ] {
            let d = StringDictionary::load(&write_tmp(name, &image)).unwrap();
            assert!(!d.has_code_counts());
            assert!(d.block_summary(0).is_none() && d.total_code_rows().is_none());
            assert!(d.load_block_counts(0).is_err());
            assert_eq!(d.get_bytes(77), vals[77].as_bytes());
        }
        // Small sorted dicts stay monolithic.
        let small = ["a", "b"];
        let d = StringDictionary::load(&write_tmp(
            "small3",
            &encode_sorted_dict_file(
                &small,
                &CodeStats {
                    counts: vec![1, 2],
                    first_granule: vec![0, 0],
                    last_granule: vec![0, 0],
                },
                1,
            )
            .unwrap(),
        ))
        .unwrap();
        assert!(!d.is_blocked() && !d.has_code_counts());
    }

    #[test]
    fn corrupt_ldk3_blocks_are_rejected() {
        let owned = sorted_vals(9_000);
        let vals: Vec<&str> = owned.iter().map(String::as_str).collect();
        let counts = vec![1u32; vals.len()];
        let good = encode_ldk3_dict(&vals, &counts).unwrap();
        // Bad lcp: decoding must fail cleanly, not panic.
        let mut enc = Vec::new();
        put_varint(&mut enc, 5);
        put_varint(&mut enc, 1);
        enc.push(b'a');
        assert!(decode_front_coded(&enc, 1, 4 * 2 + 6, &mut Vec::new()).is_err());
        assert!(code_stats::decode_counts(&[1, 1], 2, 3).is_err());
        assert!(code_stats::decode_counts(&[1, 1, 1], 2, 2).is_err());
        let p = write_tmp("ldk3trunc", &good[..good.len() - 3]);
        assert!(StringDictionary::load(&p).is_err());
    }

    #[test]
    fn corrupt_headers_and_codes_are_rejected_without_panic() {
        let owned = sorted_vals(9_000);
        let vals: Vec<&str> = owned.iter().map(String::as_str).collect();
        let counts = vec![1u32; vals.len()];
        let good = encode_ldk3_dict(&vals, &counts).unwrap();
        let put = |img: &mut Vec<u8>, at: usize, v: u32| {
            img[at..at + 4].copy_from_slice(&v.to_le_bytes());
        };
        // Huge `count` with a consistent `num_blocks`: rejected before allocating
        // `num_blocks` index entries (the index is far too short to hold them).
        let mut img = good.clone();
        put(&mut img, 9, u32::MAX);
        put(&mut img, 13, 64);
        put(&mut img, 17, u32::MAX.div_ceil(64));
        let p = write_tmp("hugecount", &img);
        assert!(StringDictionary::load(&p).is_err());
        // First block's `file_offset` = u64::MAX: offset + len must not overflow.
        let mut img = good.clone();
        img[BLOCKED_FIXED_HEADER..BLOCKED_FIXED_HEADER + 8]
            .copy_from_slice(&u64::MAX.to_le_bytes());
        let p = write_tmp("hugeoffset", &img);
        assert!(StringDictionary::load(&p).is_err());
        // Front-coded suffix length near usize::MAX must not overflow.
        let mut enc = Vec::new();
        put_varint(&mut enc, 0);
        put_varint(&mut enc, u64::MAX);
        assert!(decode_front_coded(&enc, 1, 4 * 2 + 6, &mut Vec::new()).is_err());
        // Out-of-range codes return an error instead of panicking.
        let d = StringDictionary::load(&write_tmp("oob", &good)).unwrap();
        assert!(d.try_get_bytes(vals.len() as u32).is_err());
        assert!(d.try_get_bytes(u32::MAX).is_err());
        let mono = encode_monolithic_dict(&["a", "b"]).unwrap();
        let d = StringDictionary::load(&write_tmp("oobmono", &mono)).unwrap();
        assert!(d.try_get_bytes(2).is_err());
    }

    #[test]
    fn huge_block_size_is_rejected() {
        // Consistent with `count`, so only the size cap rejects it.
        assert!(valid_block_geometry(100, 4096, 1));
        assert!(valid_block_geometry(100, MAX_DICT_BLOCK_SIZE, 1));
        assert!(!valid_block_geometry(100, MAX_DICT_BLOCK_SIZE + 64, 1));
        assert!(!valid_block_geometry(100, 1 << 30, 1));
        assert!(!valid_block_geometry(100, 0, 0));
        assert!(!valid_block_geometry(100, 100, 1));
        // An `LDK4` image whose header declares a huge block loads as an error.
        let (owned, stats, ng) = ldk4_fixture(9_500);
        let vals: Vec<&str> = owned.iter().map(String::as_str).collect();
        let good = encode_ldk4_dict(&vals, &stats, ng).unwrap();
        assert!(StringDictionary::load(&write_tmp("ldk4ok", &good)).is_ok());
        for (bs, nb) in [(1u32 << 30, 1u32), (MAX_DICT_BLOCK_SIZE as u32 + 64, 1)] {
            let mut img = good.clone();
            img[13..17].copy_from_slice(&bs.to_le_bytes());
            img[17..21].copy_from_slice(&nb.to_le_bytes());
            assert!(StringDictionary::load(&write_tmp("ldk4bs", &img)).is_err());
        }
    }

    #[test]
    fn corrupt_blocked_headers_are_rejected() {
        let owned = sorted_vals(9_000);
        let vals: Vec<&str> = owned.iter().map(String::as_str).collect();
        let good = encode_blocked_dict(&vals, true).unwrap();
        // Truncated file: block extends past EOF.
        let p = write_tmp("trunc", &good[..good.len() - 10]);
        assert!(StringDictionary::load(&p).is_err());
        // Wrong block count.
        let mut bad = good.clone();
        bad[17] ^= 1;
        let p = write_tmp("nblocks", &bad);
        assert!(StringDictionary::load(&p).is_err());
    }

    fn ldk4_fixture(n: usize) -> (Vec<String>, CodeStats, u32) {
        let owned = sorted_vals(n);
        let k = owned.len();
        let counts: Vec<u32> = (0..k).map(|i| 1 + (i as u32 * 31) % 500).collect();
        let first: Vec<u32> = (0..k).map(|i| (i % 40) as u32).collect();
        let last: Vec<u32> = (0..k).map(|i| (i % 40 + i % 3) as u32).collect();
        (
            owned,
            CodeStats {
                counts,
                first_granule: first,
                last_granule: last,
            },
            45,
        )
    }

    #[test]
    fn ldk4_roundtrip_stats_and_legacy_ldk3_has_none() {
        let (owned, stats, ng) = ldk4_fixture(9_500);
        let vals: Vec<&str> = owned.iter().map(String::as_str).collect();
        let image = encode_ldk4_dict(&vals, &stats, ng).unwrap();
        let d = StringDictionary::load(&write_tmp("ldk4", &image)).unwrap();
        assert!(d.is_blocked() && d.is_sorted() && d.has_code_counts());
        for (code, s) in vals.iter().enumerate() {
            assert_eq!(d.get_bytes(code as u32), s.as_bytes());
        }
        assert_eq!(d.stats_num_granules(), Some(ng));
        assert_eq!(
            d.top_codes(),
            code_stats::top_codes(&stats.counts).as_slice()
        );
        assert_eq!(d.top_codes().len(), TOP_CODES_MAX);
        for b in 0..d.num_blocks() {
            let r = d.block_codes(b);
            let want = stats.counts[r.start as usize..r.end as usize]
                .iter()
                .copied()
                .max();
            assert_eq!(d.block_max_count(b), want);
            let bc: Vec<u32> = d.block_counts(b).unwrap().iter().collect();
            assert_eq!(bc, &stats.counts[r.start as usize..r.end as usize]);
        }
        for c in [0u32, 1, 4095, 4096, vals.len() as u32 - 1] {
            let i = c as usize;
            assert_eq!(
                d.code_granule_range(c).unwrap(),
                Some((stats.first_granule[i], stats.last_granule[i]))
            );
        }
        assert!(d.code_granule_range(vals.len() as u32).is_err());
        let mask = code_stats::codes_to_granule_mask(&d, &[2, 5], ng as usize)
            .unwrap()
            .unwrap();
        // Code 2 spans granules 2..=4, code 5 spans 5..=7.
        let want: Vec<bool> = (0..ng).map(|g| (2..=7).contains(&g)).collect();
        assert_eq!(mask, want);
        // LDK3 (legacy) and monolithic dictionaries expose no granule statistics.
        let counts = stats.counts.clone();
        let v3 = StringDictionary::load(&write_tmp(
            "ldk3nostats",
            &encode_ldk3_dict(&vals, &counts).unwrap(),
        ))
        .unwrap();
        assert!(v3.has_code_counts());
        assert!(v3.stats_num_granules().is_none() && v3.top_codes().is_empty());
        assert!(v3.block_max_count(0).is_none());
        assert_eq!(v3.code_granule_range(3).unwrap(), None);
        assert!(code_stats::codes_to_granule_mask(&v3, &[1], 4)
            .unwrap()
            .is_none());
        // LDK4 is smaller than LDK2 and only slightly larger than LDK3.
        assert!(image.len() < encode_blocked_dict(&vals, true).unwrap().len());
    }

    #[test]
    fn corrupt_ldk4_headers_are_rejected() {
        let (owned, stats, ng) = ldk4_fixture(9_000);
        let vals: Vec<&str> = owned.iter().map(String::as_str).collect();
        let good = encode_ldk4_dict(&vals, &stats, ng).unwrap();
        assert!(StringDictionary::load(&write_tmp("ldk4ok", &good)).is_ok());
        let put = |img: &mut Vec<u8>, at: usize, v: u32| {
            img[at..at + 4].copy_from_slice(&v.to_le_bytes());
        };
        let top_at = BLOCKED_FIXED_HEADER + LDK4_EXTRA_HEADER;
        let index_at = top_at + TOP_CODES_MAX * 8;
        let cases: Vec<(&str, Box<dyn Fn(&mut Vec<u8>)>)> = vec![
            // top_n beyond the cap.
            (
                "topn",
                Box::new(move |img| put(img, BLOCKED_FIXED_HEADER + 4, 66)),
            ),
            // A top code out of range.
            ("topcode", Box::new(move |img| put(img, top_at, u32::MAX))),
            // block_max_count above the block's row count.
            (
                "maxcount",
                Box::new(move |img| put(img, index_at + 56, u32::MAX)),
            ),
            // Granule-span block past EOF.
            (
                "granoff",
                Box::new(move |img| {
                    img[index_at + 60..index_at + 68].copy_from_slice(&u64::MAX.to_le_bytes())
                }),
            ),
            // LDK4 without the counts flag.
            ("flags", Box::new(|img| img[4] = FLAG_SORTED)),
        ];
        for (name, corrupt) in cases {
            let mut img = good.clone();
            corrupt(&mut img);
            assert!(
                StringDictionary::load(&write_tmp(name, &img)).is_err(),
                "{name}"
            );
        }
        // A span beyond num_granules is caught when the block loads.
        let mut img = good.clone();
        put(&mut img, BLOCKED_FIXED_HEADER, 1);
        let d = StringDictionary::load(&write_tmp("ngran", &img)).unwrap();
        assert!(d.block_granule_spans(0).is_err());
    }

    #[test]
    fn ldk4_without_counts_roundtrips_values_and_granules() {
        let owned = sorted_vals(DICT_BLOCK_ENTRIES + 123);
        let vals: Vec<&str> = owned.iter().map(String::as_str).collect();
        let row_codes: Vec<u32> = (0..vals.len() as u32).collect();
        let stats = code_stats::compute_code_stats(&row_codes, None, vals.len());
        let img = encode_sorted_dict_file_with_counts(&vals, &stats, 2, false).unwrap();
        let d = StringDictionary::load(&write_tmp("ldk4_nocounts", &img)).unwrap();
        assert!(d.is_sorted());
        assert!(!d.has_code_counts());
        assert!(d.top_codes().is_empty());
        assert!(d.block_max_count(0).is_none());
        assert!(d.block_summary(0).is_none());
        assert!(d.total_code_rows().is_none());
        assert!(d.load_block_counts(0).is_err());
        assert_eq!(d.len(), vals.len());
        assert_eq!(d.get_bytes(0), vals[0].as_bytes());
        assert_eq!(
            d.get_bytes(DICT_BLOCK_ENTRIES as u32 + 5),
            vals[DICT_BLOCK_ENTRIES + 5].as_bytes()
        );
        assert!(d.block_granule_spans(0).unwrap().is_some());
    }
}
