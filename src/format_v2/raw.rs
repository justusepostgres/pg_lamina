//! Zero-Arrow-overhead raw granule decoding and SIMD substring matching for Format v2.
//!
//! Decodes compressed granules directly into caller-owned reusable scratch buffers
//! (`RawColumnGranule`), avoiding Arrow `RecordBatch` allocation and UTF-8 revalidation.

use std::{
    cell::RefCell,
    collections::HashMap,
    fs::{self, File, Metadata},
    os::unix::fs::{FileExt, MetadataExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock},
};

use memchr::memmem;

use crate::format_v2::{
    block_cache::{self, BlockKey, CacheLookup},
    int_dict::IntDictionary,
    reader::{PartReader, StringDictionary},
    writer::FOR_FLAG_DELTA_VARINT,
    ColEncoding, ColType, CompressionCodec, MarkEntry,
};

thread_local! {
    /// Persistent per-worker-thread `ZSTD_DCtx` (allocated once per persistent rayon thread
    /// for the lifetime of the bgworker — zero `ZSTD_DCtx` mallocs/frees across parts or queries!).
    static TLS_ZSTD_DEC: RefCell<Option<zstd::bulk::Decompressor<'static>>> = const { RefCell::new(None) };
}

const MAX_OPEN_BIN_FILES: usize = 256;

/// Decompress one block into `out`, reusing its capacity. On return `out.len()` is exactly
/// `uncomp_len`.
pub(crate) fn decompress_into(
    codec: CompressionCodec,
    comp: &[u8],
    uncomp_len: usize,
    out: &mut Vec<u8>,
) -> Result<(), String> {
    match codec {
        CompressionCodec::Zstd => {
            out.clear();
            out.reserve(uncomp_len);
            TLS_ZSTD_DEC.with(|cell| -> Result<(), String> {
                let mut opt = cell.borrow_mut();
                let dec = match opt.as_mut() {
                    Some(d) => d,
                    None => {
                        let d = zstd::bulk::Decompressor::new()
                            .map_err(|e| format!("create zstd decompressor: {e}"))?;
                        opt.insert(d)
                    }
                };
                dec.decompress_to_buffer(comp, out)
                    .map_err(|e| format!("zstd decompress failed: {e}"))?;
                Ok(())
            })?;
        }
        CompressionCodec::Lz4 => {
            // No `clear()`: the decoder overwrites every byte it reports, so a reused buffer
            // only zero-fills its growth (fresh pages), not the whole block.
            out.resize(uncomp_len, 0);
            let n = lz4_flex::block::decompress_into(comp, out)
                .map_err(|e| format!("lz4 decompress failed: {e}"))?;
            out.truncate(n);
        }
    }
    if out.len() != uncomp_len {
        return Err(format!(
            "decompressed block is {} bytes, expected {uncomp_len}",
            out.len()
        ));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct FileStamp {
    dev: u64,
    ino: u64,
    size: u64,
    mtime: i64,
    mtime_nsec: i64,
}

impl FileStamp {
    pub(crate) fn from_meta(meta: &Metadata) -> Self {
        Self {
            dev: meta.dev(),
            ino: meta.ino(),
            size: meta.size(),
            mtime: meta.mtime(),
            mtime_nsec: meta.mtime_nsec(),
        }
    }

    #[inline]
    pub(crate) fn dev(&self) -> u64 {
        self.dev
    }

    #[inline]
    pub(crate) fn ino(&self) -> u64 {
        self.ino
    }

    #[cfg(test)]
    pub(crate) fn for_test(dev: u64, ino: u64, size: u64, mtime: i64, mtime_nsec: i64) -> Self {
        Self {
            dev,
            ino,
            size,
            mtime,
            mtime_nsec,
        }
    }
}

struct CachedBinFile {
    file: Arc<File>,
    stamp: FileStamp,
}

static BIN_FILE_CACHE: OnceLock<Mutex<HashMap<PathBuf, CachedBinFile>>> = OnceLock::new();

fn bin_file_cache() -> &'static Mutex<HashMap<PathBuf, CachedBinFile>> {
    BIN_FILE_CACHE.get_or_init(|| Mutex::new(HashMap::with_capacity(MAX_OPEN_BIN_FILES)))
}

pub(crate) fn open_cached_bin_file(path: PathBuf) -> Result<Arc<File>, String> {
    let cache = bin_file_cache();

    for attempt in 0..2 {
        let disk_meta = match fs::metadata(&path) {
            Ok(m) => m,
            Err(e) => {
                let mut g = cache.lock().unwrap();
                g.remove(&path);
                return Err(format!("open {}: {e}", path.display()));
            }
        };
        let disk_stamp = FileStamp::from_meta(&disk_meta);

        {
            let mut g = cache.lock().unwrap();
            if let Some(entry) = g.get(&path) {
                if entry.stamp == disk_stamp {
                    return Ok(entry.file.clone());
                }
                g.remove(&path);
            }
        }

        let opened =
            Arc::new(File::open(&path).map_err(|e| format!("open {}: {e}", path.display()))?);
        let opened_meta = opened
            .metadata()
            .map_err(|e| format!("stat {}: {e}", path.display()))?;
        let opened_stamp = FileStamp::from_meta(&opened_meta);

        // If `path` was replaced between `stat` and `open`, retry once so we don't
        // cache or serve an already-superseded inode.
        if attempt == 0 && opened_stamp != disk_stamp {
            if let Ok(fresh_meta) = fs::metadata(&path) {
                if FileStamp::from_meta(&fresh_meta) != opened_stamp {
                    continue;
                }
            }
        }

        let mut g = cache.lock().unwrap();
        if let Some(existing) = g.get(&path) {
            if existing.stamp == opened_stamp {
                return Ok(existing.file.clone());
            }
            drop(g);
            if let Ok(fresh_meta) = fs::metadata(&path) {
                let fresh_stamp = FileStamp::from_meta(&fresh_meta);
                let mut g = cache.lock().unwrap();
                if let Some(cur) = g.get(&path) {
                    if cur.stamp == fresh_stamp {
                        return Ok(cur.file.clone());
                    }
                }
                if opened_stamp == fresh_stamp {
                    if g.len() >= MAX_OPEN_BIN_FILES && !g.contains_key(&path) {
                        g.retain(|_, v| v.file.metadata().is_ok_and(|m| m.nlink() > 0));
                        if g.len() >= MAX_OPEN_BIN_FILES {
                            g.clear();
                        }
                    }
                    g.insert(
                        path,
                        CachedBinFile {
                            file: opened.clone(),
                            stamp: opened_stamp,
                        },
                    );
                    return Ok(opened);
                }
                continue;
            }
            return Ok(opened);
        }

        if g.len() >= MAX_OPEN_BIN_FILES && !g.contains_key(&path) {
            g.retain(|_, v| v.file.metadata().is_ok_and(|m| m.nlink() > 0));
            if g.len() >= MAX_OPEN_BIN_FILES {
                g.clear();
            }
        }
        g.insert(
            path,
            CachedBinFile {
                file: opened.clone(),
                stamp: opened_stamp,
            },
        );
        return Ok(opened);
    }

    Ok(Arc::new(
        File::open(&path).map_err(|e| format!("open {}: {e}", path.display()))?,
    ))
}

/// Immediately evict cached `.bin`/`.lbin` file descriptors whose path equals or starts
/// with any directory prefix in `prefixes`, and also prune any unlinked (`nlink() == 0`) entries.
pub(crate) fn evict_cached_bin_files_for_prefixes(prefixes: &[PathBuf]) {
    if prefixes.is_empty() {
        return;
    }
    let Some(cache) = BIN_FILE_CACHE.get() else {
        return;
    };
    let mut g = cache.lock().unwrap();
    g.retain(|path, entry| {
        let matches_prefix = prefixes
            .iter()
            .any(|p| path == p || path.starts_with(p as &Path));
        !matches_prefix && entry.file.metadata().is_ok_and(|m| m.nlink() > 0)
    });
}

/// Prune any cached `.bin`/`.lbin` file descriptors whose underlying file has been unlinked
/// (`nlink() == 0`).
pub(crate) fn prune_unlinked_bin_files() {
    let Some(cache) = BIN_FILE_CACHE.get() else {
        return;
    };
    let mut g = cache.lock().unwrap();
    g.retain(|_, entry| entry.file.metadata().is_ok_and(|m| m.nlink() > 0));
}

pub(crate) fn bin_cache_len() -> usize {
    BIN_FILE_CACHE.get().map_or(0, |c| c.lock().unwrap().len())
}

#[cfg(test)]
pub(crate) fn is_bin_file_cached(path: &Path) -> bool {
    BIN_FILE_CACHE
        .get()
        .is_some_and(|c| c.lock().unwrap().contains_key(path))
}

/// Clear all cached `.bin`/`.lbin` file descriptors from the current process's cache
/// (used at the end of in-process fallback queries so idle backends hold zero `.bin` FDs).
pub(crate) fn clear_bin_file_cache() {
    if let Some(cache) = BIN_FILE_CACHE.get() {
        cache.lock().unwrap().clear();
    }
}

/// Per-thread cursor over one column's compressed block stream.
///
/// The active decompressed block is either `cached` (an `Arc` shared with the global
/// [`block_cache`]: a hit, or a block just admitted) or, when `cached` is `None`, the
/// private `scratch` buffer, which keeps its capacity across blocks and parts. First-time
/// reads (cache bypass), disabled caching and oversized blocks all decode into `scratch`
/// with no allocation once it has grown to the largest block size. Uses a thread-local `ZSTD_DCtx` and the
/// part's cached `Arc<File>` (lock-free `pread`).
pub(crate) struct RawBlockCursor {
    file: Arc<File>,
    stamp: FileStamp,
    codec: CompressionCodec,
    cached_off: Option<u64>,
    cached_utf8_key: Option<(u64, usize)>,
    cached: Option<Arc<Vec<u8>>>,
    scratch: Vec<u8>,
    comp: Vec<u8>,
    utf8_offsets: Vec<u32>,
    utf8_data_rel: usize,
    /// `Some(col_type)` for `FrameOfRef` columns: each loaded granule is expanded to plain
    /// layout, so every consumer sees plain fixed-width granules. The expanded granule is
    /// either shared through the block cache (`for_cached`, so hot scans skip both the raw
    /// block and the unpack) or held privately in `decoded`.
    for_type: Option<ColType>,
    /// `Some` for `IntDictU16` / `IntDictU32` columns opened with [`Self::open`]: each loaded
    /// granule's codes are expanded to plain native values (cached like `FrameOfRef`).
    int_dict: Option<IntDictExpand>,
    decoded: Vec<u8>,
    for_cached: Option<Arc<Vec<u8>>>,
    /// `(block_offset, offset_in_block)` of the granule currently expanded.
    decoded_key: Option<(u64, u32)>,
}

/// What [`RawBlockCursor`] needs to expand integer-dictionary granules.
struct IntDictExpand {
    dict: Arc<IntDictionary>,
    width: usize,
    native: usize,
    row_count: usize,
    granule_rows: usize,
    /// Dictionary blocks this cursor has loaded.
    held: crate::format_v2::int_dict::HeldBlocks,
}

impl IntDictExpand {
    fn rows_of(&self, g: usize) -> usize {
        self.row_count
            .saturating_sub(g * self.granule_rows)
            .min(self.granule_rows)
    }
}

/// Block-cache key tag for expanded frame-of-reference granules (`tag | granule index`).
/// Real block offsets are file offsets, far below 2^63, so tagged keys never collide.
const FOR_GRANULE_KEY_TAG: u64 = 1 << 63;
/// Upper bound of an expanded granule: flags + null bitmap + 8-byte values.
const FOR_EXPANDED_MAX_BYTES: usize =
    1 + crate::format_v2::GRANULE_ROWS.div_ceil(8) + crate::format_v2::GRANULE_ROWS * 8;

impl RawBlockCursor {
    fn with_file(file: Arc<File>, stamp: FileStamp, codec: CompressionCodec) -> Self {
        Self {
            file,
            stamp,
            codec,
            cached_off: None,
            cached_utf8_key: None,
            cached: None,
            scratch: Vec::new(),
            comp: Vec::new(),
            utf8_offsets: Vec::new(),
            utf8_data_rel: 0,
            for_type: None,
            int_dict: None,
            decoded: Vec::new(),
            for_cached: None,
            decoded_key: None,
        }
    }

    pub(crate) fn open(part: &PartReader, col_idx: usize) -> Result<Self, String> {
        let (file, stamp) = part.bin_file(col_idx)?;
        let cm = &part.meta().columns[col_idx];
        let mut cur = Self::with_file(file, stamp, cm.codec);
        if cm.encoding == ColEncoding::FrameOfRef {
            cur.for_type = Some(cm.col_type);
        }
        if let Some(width) = cm.encoding.int_dict_width() {
            let dict = part
                .int_dict(col_idx)?
                .ok_or_else(|| format!("missing .idict for col_{col_idx}"))?
                .clone();
            cur.int_dict = Some(IntDictExpand {
                dict,
                width,
                native: cm
                    .col_type
                    .native_int_width()
                    .ok_or("integer dictionary on a non-integer column")?,
                row_count: part.meta().row_count as usize,
                granule_rows: part.meta().granule_rows as usize,
                held: Vec::new(),
            });
        }
        Ok(cur)
    }

    /// Like [`Self::open`], but `IntDictU16` / `IntDictU32` granules stay compact codes
    /// (`flags | optional null bitmap | LE codes`, see
    /// [`crate::format_v2::int_dict::decode_int_dict_codes`]).
    pub(crate) fn open_codes(part: &PartReader, col_idx: usize) -> Result<Self, String> {
        let (file, stamp) = part.bin_file(col_idx)?;
        Ok(Self::with_file(
            file,
            stamp,
            part.meta().columns[col_idx].codec,
        ))
    }

    #[inline]
    fn expands(&self) -> bool {
        self.for_type.is_some() || self.int_dict.is_some()
    }

    pub(crate) fn open_len(part: &PartReader, col_idx: usize) -> Result<Self, String> {
        let (file, stamp) = part.lbin_file(col_idx)?;
        Ok(Self::with_file(file, stamp, CompressionCodec::Zstd))
    }

    pub(crate) fn load_granule(
        &mut self,
        marks: &[MarkEntry],
        g: usize,
    ) -> Result<(usize, usize), String> {
        let m = *marks.get(g).ok_or("granule index out of range")?;
        if !self.expands() {
            self.ensure_block(&m)?;
            let start = m.offset_in_block as usize;
            let end = start
                .checked_add(m.granule_len as usize)
                .filter(|&e| e <= self.block().len())
                .ok_or("granule mark out of block bounds")?;
            return Ok((start, end));
        }
        let key = (m.block_offset, m.offset_in_block);
        if self.decoded_key != Some(key) {
            self.decoded_key = None;
            self.for_cached = None;
            self.expand_granule(&m, g)?;
            self.decoded_key = Some(key);
        }
        Ok((0, self.block().len()))
    }

    fn ensure_block(&mut self, m: &MarkEntry) -> Result<(), String> {
        if self.cached_off != Some(m.block_offset) {
            // Invalidate first: a failed load may leave the private buffer cleared.
            self.cached_off = None;
            self.cached_utf8_key = None;
            self.load_block(m)?;
            self.cached_off = Some(m.block_offset);
        }
        Ok(())
    }

    /// Expand frame-of-reference / integer-dictionary granule `g` into plain layout: a
    /// block-cache hit shares the already-expanded bytes; a ghost hit expands into a fresh
    /// buffer and admits it; otherwise the granule is expanded into the private `decoded`
    /// buffer.
    fn expand_granule(&mut self, m: &MarkEntry, g: usize) -> Result<(), String> {
        let ckey = BlockKey::new(self.stamp, FOR_GRANULE_KEY_TAG | g as u64);
        let (cache, lookup) = match block_cache::global() {
            Some(c) => (
                Some(c),
                c.get_or_admit_derived(ckey, FOR_EXPANDED_MAX_BYTES),
            ),
            None => (None, CacheLookup::MissBypass),
        };
        if let CacheLookup::Hit(hit) = lookup {
            self.for_cached = Some(hit);
            return Ok(());
        }
        self.ensure_block(m)?;
        let start = m.offset_in_block as usize;
        let end = start + m.granule_len as usize;
        let raw: &[u8] = match &self.cached {
            Some(b) => b,
            None => &self.scratch,
        };
        let slice = raw
            .get(start..end)
            .ok_or("encoded granule out of block bounds")?;
        let mut decode = |out: &mut Vec<u8>| match (&mut self.int_dict, self.for_type) {
            (Some(e), _) => {
                let rows = e.rows_of(g);
                e.dict
                    .expand_granule(slice, rows, e.width, e.native, out, &mut e.held)
            }
            (None, Some(ct)) => decode_for_granule(ct, slice, out),
            (None, None) => Err("granule has no expansion".into()),
        };
        match (cache, lookup) {
            (Some(c), CacheLookup::MissAdmit) => {
                let mut fresh = Vec::new();
                decode(&mut fresh)?;
                self.for_cached = Some(c.insert(ckey, Arc::new(fresh)));
            }
            _ => decode(&mut self.decoded)?,
        }
        Ok(())
    }

    /// Make the block at `m.block_offset` the active block. A cache hit shares the cached
    /// buffer; a ghost hit (second recent read) decodes into a fresh buffer and admits it;
    /// anything else decodes into the reusable `scratch` buffer.
    fn load_block(&mut self, m: &MarkEntry) -> Result<(), String> {
        let uncomp_len = m.uncompressed_len as usize;
        let key = BlockKey::new(self.stamp, m.block_offset);
        let (cache, lookup) = match block_cache::global() {
            Some(c) => (Some(c), c.get_or_admit(key, uncomp_len)),
            None => (None, CacheLookup::MissBypass),
        };
        // Drop the previous shared block first so a failed load never leaves it active.
        self.cached = None;
        if let CacheLookup::Hit(hit) = lookup {
            self.cached = Some(hit);
            return Ok(());
        }

        self.comp.resize(m.compressed_len as usize, 0);
        self.file
            .read_exact_at(&mut self.comp, m.block_offset)
            .map_err(|e| format!("pread at {}: {e}", m.block_offset))?;
        match (cache, lookup) {
            (Some(c), CacheLookup::MissAdmit) => {
                let mut fresh = Vec::with_capacity(uncomp_len);
                decompress_into(self.codec, &self.comp, uncomp_len, &mut fresh)?;
                self.cached = Some(c.insert(key, Arc::new(fresh)));
            }
            _ => decompress_into(self.codec, &self.comp, uncomp_len, &mut self.scratch)?,
        }
        Ok(())
    }

    /// The active decompressed block (for `FrameOfRef` / integer-dictionary columns: the
    /// expanded granule).
    #[inline]
    fn block(&self) -> &[u8] {
        if self.expands() {
            return match &self.for_cached {
                Some(b) => b,
                None => &self.decoded,
            };
        }
        match &self.cached {
            Some(b) => b,
            None => &self.scratch,
        }
    }

    #[inline]
    pub(crate) fn slice(&self, start: usize, end: usize) -> &[u8] {
        &self.block()[start..end]
    }

    /// Fast-path scan for `Utf8Plain` non-empty rows (`col <> ''`) without decoding
    /// `utf8_offsets`: returns `Some(true)` if the granule is null-free + varint-encoded
    /// and all non-empty row indices have been pushed into `out`.
    pub(crate) fn scan_nonempty_varint(
        &self,
        start: usize,
        end: usize,
        rows: usize,
        out: &mut Vec<u16>,
    ) -> bool {
        let slice = &self.block()[start..end];
        lamina_core::codec::scan_nonempty_varint(slice, rows, out)
    }

    /// Populate `self.utf8_offsets` for a `Utf8Plain` granule at `raw[start..end]`,
    /// decoding either varint string lengths (`flags & 2 != 0`) or legacy `u32` offsets.
    pub(crate) fn prepare_utf8_offsets(
        &mut self,
        start: usize,
        end: usize,
        rows: usize,
    ) -> Result<(), String> {
        let cache_key = self.cached_off.map(|o| (o, start));
        if cache_key.is_some()
            && self.cached_utf8_key == cache_key
            && self.utf8_offsets.len() == rows + 1
        {
            return Ok(());
        }
        // Field-level borrow (not `self.block()`): `self.utf8_offsets` is written below.
        let block: &[u8] = match &self.cached {
            Some(b) => b,
            None => &self.scratch,
        };
        let slice = &block[start..end];
        if slice.is_empty() {
            return Err("empty utf8 plain granule".into());
        }
        let flags = slice[0];
        let has_nulls = (flags & 1) != 0;
        let is_varint = (flags & 2) != 0;
        let payload_off = if has_nulls { 1 + rows.div_ceil(8) } else { 1 };
        if slice.len() < payload_off {
            return Err("truncated utf8 plain granule".into());
        }
        let payload = &slice[payload_off..];
        if is_varint {
            let consumed = lamina_core::codec::decode_utf8_varint_offsets_u32_into(
                payload,
                rows,
                &mut self.utf8_offsets,
            )?;
            self.utf8_data_rel = payload_off + consumed;
        } else {
            let consumed = lamina_core::codec::decode_utf8_legacy_offsets_u32_into(
                payload,
                rows,
                &mut self.utf8_offsets,
            )?;
            self.utf8_data_rel = payload_off + consumed;
        }
        self.cached_utf8_key = cache_key;
        Ok(())
    }

    #[inline]
    pub(crate) fn utf8_offsets(&self) -> &[u32] {
        &self.utf8_offsets
    }

    #[inline]
    pub(crate) fn utf8_data_rel(&self) -> usize {
        self.utf8_data_rel
    }

    pub(crate) fn read_granule_bytes(
        &mut self,
        marks: &[MarkEntry],
        g: usize,
    ) -> Result<&[u8], String> {
        let (start, end) = self.load_granule(marks, g)?;
        Ok(&self.block()[start..end])
    }
}

/// Decode varint string lengths from `payload` into prefix-sum offsets `offsets[1..]`
/// (`offsets[0]` is set to 0). Returns the number of payload bytes consumed.
///
/// Fast path: most short strings are < 128 bytes, so 8 consecutive single-byte varints
/// are detected with one `u64` mask test and accumulated without per-byte branching.
fn decode_varint_lengths(payload: &[u8], offsets: &mut [u32]) -> Result<usize, String> {
    const HIGH_BITS: u64 = 0x8080_8080_8080_8080;
    const TRUNCATED: &str = "truncated utf8 varint lengths";
    let Some((first, _)) = offsets.split_first_mut() else {
        return Ok(0);
    };
    *first = 0;
    let rows = offsets.len() - 1;
    let mut pos = 0usize;
    let mut acc = 0u32;
    let mut r = 0usize;
    while r < rows {
        if r + 8 <= rows {
            if let Some(word) = payload.get(pos..pos + 8) {
                let word: [u8; 8] = word.try_into().unwrap();
                if u64::from_le_bytes(word) & HIGH_BITS == 0 {
                    for (dst, &len) in offsets[r + 1..r + 9].iter_mut().zip(&word) {
                        acc += len as u32;
                        *dst = acc;
                    }
                    pos += 8;
                    r += 8;
                    continue;
                }
            }
        }
        let b0 = *payload.get(pos).ok_or(TRUNCATED)?;
        pos += 1;
        let len = if b0 < 0x80 {
            b0 as u32
        } else {
            let mut v = (b0 & 0x7F) as u32;
            let mut shift = 7u32;
            loop {
                let bx = *payload.get(pos).ok_or(TRUNCATED)?;
                pos += 1;
                v |= ((bx & 0x7F) as u32) << shift;
                if bx < 0x80 {
                    break;
                }
                shift += 7;
                if shift >= 32 {
                    return Err("overlong utf8 varint length".into());
                }
            }
            v
        };
        acc += len;
        r += 1;
        offsets[r] = acc;
    }
    Ok(pos)
}

/// Expand one `FrameOfRef` granule into the plain fixed-width layout
/// `[flags, optional null bitmap, native LE values]` (reusing `out`'s capacity).
///
/// Encoded layout: `flags u8 (bit 0 = has_nulls, bit 1 = delta varint) | rows u32 |
/// width u8 (0/1/2/4/8) | scale u64 | base i64 | optional null bitmap | payload`, where
/// `value = base + offset * scale` (wrapping, so the full `i64` range round-trips). The
/// payload is `rows * width` little-endian offset bytes, or with bit 1
/// ([`FOR_FLAG_DELTA_VARINT`]) `rows` ZigZag varints of adjacent offset differences
/// (mod 2^64, starting from 0; null rows repeat the previous offset). Null slots decode to
/// `base`. A width-0 granule is constant and carries no payload.
pub(crate) fn decode_for_granule(
    col_type: ColType,
    slice: &[u8],
    out: &mut Vec<u8>,
) -> Result<(), String> {
    const TRUNCATED: &str = "truncated frame-of-reference granule";
    let native = match col_type {
        ColType::I16 => 2,
        ColType::I32 | ColType::Date32 => 4,
        ColType::I64 | ColType::TsMicro => 8,
        other => return Err(format!("frame-of-reference unsupported for {other:?}")),
    };
    let header = slice
        .get(..1 + crate::format_v2::writer::FOR_HEADER_BYTES)
        .ok_or(TRUNCATED)?;
    let flags = header[0];
    let rows = u32::from_le_bytes(header[1..5].try_into().unwrap()) as usize;
    let width = header[5] as usize;
    let scale = u64::from_le_bytes(header[6..14].try_into().unwrap());
    let base = i64::from_le_bytes(header[14..22].try_into().unwrap());
    if !matches!(width, 0 | 1 | 2 | 4 | 8) {
        return Err(format!("invalid frame-of-reference width {width}"));
    }
    if rows > crate::format_v2::GRANULE_ROWS {
        return Err(format!("frame-of-reference granule has {rows} rows"));
    }
    let mut pos = header.len();
    let bitmap = if flags & 1 != 0 {
        let bm_end = pos.checked_add(rows.div_ceil(8)).ok_or(TRUNCATED)?;
        let bm = slice.get(pos..bm_end).ok_or(TRUNCATED)?;
        pos += bm.len();
        Some(bm)
    } else {
        None
    };
    let delta_varint = flags & FOR_FLAG_DELTA_VARINT != 0 && width > 0;
    let deltas = if delta_varint {
        // Each row is at least one varint byte.
        let d = slice.get(pos..).ok_or(TRUNCATED)?;
        if rows > d.len() {
            return Err(TRUNCATED.into());
        }
        d
    } else {
        let end = rows
            .checked_mul(width)
            .and_then(|n| n.checked_add(pos))
            .ok_or(TRUNCATED)?;
        slice.get(pos..end).ok_or(TRUNCATED)?
    };

    out.clear();
    out.push(flags & 1);
    if let Some(bm) = bitmap {
        out.extend_from_slice(bm);
    }
    let values_at = out.len();
    let values_len = rows.checked_mul(native).ok_or(TRUNCATED)?;
    out.resize(values_at + values_len, 0);
    let dst = &mut out[values_at..];
    // Little-endian truncation of the i64 equals the narrower native type's bytes.
    let put = |dst: &mut [u8], v: i64| dst.copy_from_slice(&v.to_le_bytes()[..native]);
    let value = |d: u64| base.wrapping_add(d.wrapping_mul(scale) as i64);
    if delta_varint {
        let mut at = 0usize;
        let mut prev = 0u64;
        for (r, chunk) in dst.chunks_exact_mut(native).enumerate() {
            let z = crate::format_v2::get_varint(deltas, &mut at).ok_or(TRUNCATED)?;
            prev = prev.wrapping_add(((z >> 1) as i64 ^ -((z & 1) as i64)) as u64);
            let is_null = bitmap.is_some_and(|bm| !bit_is_set(bm, r));
            put(chunk, if is_null { base } else { value(prev) });
        }
        return Ok(());
    }
    match width {
        0 => {
            let pattern = base.to_le_bytes();
            for chunk in dst.chunks_exact_mut(native) {
                chunk.copy_from_slice(&pattern[..native]);
            }
        }
        1 => {
            for (chunk, &d) in dst.chunks_exact_mut(native).zip(deltas) {
                put(chunk, value(d as u64));
            }
        }
        2 => {
            for (chunk, d) in dst.chunks_exact_mut(native).zip(deltas.as_chunks::<2>().0) {
                put(chunk, value(u16::from_le_bytes(*d) as u64));
            }
        }
        4 => {
            for (chunk, d) in dst.chunks_exact_mut(native).zip(deltas.as_chunks::<4>().0) {
                put(chunk, value(u32::from_le_bytes(*d) as u64));
            }
        }
        _ => {
            for (chunk, d) in dst.chunks_exact_mut(native).zip(deltas.as_chunks::<8>().0) {
                put(chunk, value(u64::from_le_bytes(*d)));
            }
        }
    }
    Ok(())
}

/// Decoded single-granule column view (8,192 rows max, L1/L2 cache resident).
pub(crate) enum RawGranule<'a> {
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
    /// `DictU16` string column: `u16` LE codes.
    Utf8Dict {
        rows: usize,
        valid: Option<&'a [u8]>,
        codes_bytes: &'a [u8],
        dict: Arc<StringDictionary>,
    },
    /// `DictU32` string column: `u32` LE codes.
    Utf8Dict32 {
        rows: usize,
        valid: Option<&'a [u8]>,
        codes_bytes: &'a [u8],
        dict: Arc<StringDictionary>,
    },
}

/// [`RawGranule::filter_dict_codes`] over one code width. The common full-granule,
/// NULL-free case writes every row index and advances the output only on a match, so the
/// loop has no data-dependent branch.
#[inline(always)]
pub(crate) fn filter_codes<const W: usize>(
    codes: &[[u8; W]],
    decode: impl Fn([u8; W]) -> u32,
    valid: Option<&[u8]>,
    in_sel: Option<&[u16]>,
    out_rows: &mut Vec<u16>,
    mut keep: impl FnMut(u32) -> bool,
) {
    match (in_sel, valid) {
        (None, None) => {
            let start = out_rows.len();
            out_rows.resize(start + codes.len(), 0);
            let out = &mut out_rows[start..];
            // Matches so far: `n <= r`, so `out[n]` is in bounds.
            let mut n = 0;
            for (r, &c) in codes.iter().enumerate() {
                out[n] = r as u16;
                n += usize::from(keep(decode(c)));
            }
            out_rows.truncate(start + n);
        }
        _ => {
            let mut visit = |r: usize| {
                if valid.is_some_and(|bm| !bit_is_set(bm, r)) {
                    return;
                }
                if keep(decode(codes[r])) {
                    out_rows.push(r as u16);
                }
            };
            match in_sel {
                Some(sel) => sel.iter().for_each(|&r| visit(r as usize)),
                None => (0..codes.len()).for_each(visit),
            }
        }
    }
}

#[inline]
pub(crate) fn bit_is_set(bitmap: &[u8], idx: usize) -> bool {
    (bitmap[idx >> 3] >> (idx & 7)) & 1 != 0
}

impl<'a> RawGranule<'a> {
    pub(crate) fn decode_with_offsets(
        col_type: ColType,
        encoding: ColEncoding,
        dict: Option<Arc<StringDictionary>>,
        rows: usize,
        slice: &'a [u8],
        utf8_offsets: &'a [u32],
        utf8_data_rel: usize,
    ) -> Result<Self, String> {
        const TRUNCATED: &str = "truncated raw granule payload";
        if slice.is_empty() {
            return Err("empty raw granule".into());
        }
        let (valid, payload) = if (slice[0] & 1) == 0 {
            (None, &slice[1..])
        } else {
            let bm_len = rows.div_ceil(8);
            if slice.len() < 1 + bm_len {
                return Err("truncated raw granule null bitmap".into());
            }
            (Some(&slice[1..1 + bm_len]), &slice[1 + bm_len..])
        };

        Ok(match col_type {
            ColType::Bool => Self::Bool {
                rows,
                valid,
                bits: payload,
            },
            ColType::I16 => Self::I16 {
                rows,
                valid,
                bytes: &payload[..rows * 2],
            },
            ColType::I32 => Self::I32 {
                rows,
                valid,
                bytes: &payload[..rows * 4],
            },
            ColType::Date32 => Self::Date32 {
                rows,
                valid,
                bytes: &payload[..rows * 4],
            },
            ColType::I64 => Self::I64 {
                rows,
                valid,
                bytes: &payload[..rows * 8],
            },
            ColType::TsMicro => Self::TsMicro {
                rows,
                valid,
                bytes: &payload[..rows * 8],
            },
            ColType::F64 => Self::F64 {
                rows,
                valid,
                bytes: &payload[..rows * 8],
            },
            ColType::Utf8 => match encoding {
                ColEncoding::DictU16 => Self::Utf8Dict {
                    rows,
                    valid,
                    codes_bytes: payload.get(..rows * 2).ok_or(TRUNCATED)?,
                    dict: dict.ok_or("missing dictionary for DictU16 column")?,
                },
                ColEncoding::DictU32 => Self::Utf8Dict32 {
                    rows,
                    valid,
                    codes_bytes: payload.get(..rows * 4).ok_or(TRUNCATED)?,
                    dict: dict.ok_or("missing dictionary for DictU32 column")?,
                },
                _ => Self::Utf8Plain {
                    rows,
                    valid,
                    offsets: utf8_offsets,
                    data: &slice[utf8_data_rel..],
                },
            },
        })
    }

    #[inline]
    pub(crate) fn is_valid(&self, row: usize) -> bool {
        let valid = match self {
            Self::Bool { valid, .. }
            | Self::I16 { valid, .. }
            | Self::I32 { valid, .. }
            | Self::I64 { valid, .. }
            | Self::F64 { valid, .. }
            | Self::Date32 { valid, .. }
            | Self::TsMicro { valid, .. }
            | Self::Utf8Plain { valid, .. }
            | Self::Utf8Dict { valid, .. }
            | Self::Utf8Dict32 { valid, .. } => valid,
        };
        match valid {
            None => true,
            Some(bm) => bit_is_set(bm, row),
        }
    }

    #[inline]
    pub(crate) fn get_i64(&self, row: usize) -> Option<i64> {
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
    pub(crate) fn get_f64(&self, row: usize) -> Option<f64> {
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
    pub(crate) fn get_str_bytes(&self, row: usize) -> Option<&[u8]> {
        if !self.is_valid(row) {
            return None;
        }
        match self {
            Self::Utf8Plain { offsets, data, .. } => {
                let s = offsets[row] as usize;
                let e = offsets[row + 1] as usize;
                Some(&data[s..e])
            }
            Self::Utf8Dict { dict, .. } | Self::Utf8Dict32 { dict, .. } => {
                let code = self.dict_code(row)?;
                // The empty string never needs a dictionary read (or a block pin).
                if dict.empty_code() == Some(code) {
                    return Some(b"");
                }
                Some(dict.get_bytes(code))
            }
            _ => None,
        }
    }

    /// The dictionary of a `Utf8Dict` / `Utf8Dict32` granule.
    #[inline]
    pub(crate) fn dict(&self) -> Option<&Arc<StringDictionary>> {
        match self {
            Self::Utf8Dict { dict, .. } | Self::Utf8Dict32 { dict, .. } => Some(dict),
            _ => None,
        }
    }

    /// Raw dictionary code of `row` (ignores validity; null rows hold code 0).
    #[inline]
    pub(crate) fn dict_code(&self, row: usize) -> Option<u32> {
        match self {
            Self::Utf8Dict { codes_bytes, .. } => {
                let o = row * 2;
                Some(u16::from_le_bytes([codes_bytes[o], codes_bytes[o + 1]]) as u32)
            }
            Self::Utf8Dict32 { codes_bytes, .. } => {
                let o = row * 4;
                Some(u32::from_le_bytes(
                    codes_bytes[o..o + 4].try_into().unwrap(),
                ))
            }
            _ => None,
        }
    }

    /// For dictionary granules, append every valid row (restricted to `in_sel`) whose code
    /// satisfies `keep` to `out_rows` and return `true`; return `false` for other granules.
    /// `keep` sees each row's code, so a predicate evaluated once per dictionary entry (or
    /// reduced to a code range on a sorted dictionary) costs O(1) per row.
    pub(crate) fn filter_dict_codes(
        &self,
        in_sel: Option<&[u16]>,
        out_rows: &mut Vec<u16>,
        keep: impl FnMut(u32) -> bool,
    ) -> bool {
        match self {
            Self::Utf8Dict {
                valid, codes_bytes, ..
            } => filter_codes(
                codes_bytes.as_chunks::<2>().0,
                |b| u16::from_le_bytes(b) as u32,
                *valid,
                in_sel,
                out_rows,
                keep,
            ),
            Self::Utf8Dict32 {
                valid, codes_bytes, ..
            } => filter_codes(
                codes_bytes.as_chunks::<4>().0,
                u32::from_le_bytes,
                *valid,
                in_sel,
                out_rows,
                keep,
            ),
            _ => return false,
        }
        true
    }

    /// SIMD substring search (`LIKE '%needle%'` / `NOT LIKE '%needle%'`) over the ENTIRE
    /// granule's contiguous byte buffer in a single `memchr::memmem::Finder` pass!
    /// Appends matching row indices (for `negated == false`) or non-matching valid row indices
    /// (for `negated == true`) into `out_rows`.
    pub(crate) fn filter_substring_simd(
        &self,
        finder: &memmem::Finder<'_>,
        needle_len: usize,
        negated: bool,
        in_sel: Option<&[u16]>,
        out_rows: &mut Vec<u16>,
    ) {
        match self {
            Self::Utf8Plain {
                rows,
                valid,
                offsets,
                data,
            } => {
                if needle_len == 0 {
                    if !negated {
                        match in_sel {
                            Some(sel) => {
                                for &r in sel {
                                    if valid.map_or(true, |bm| bit_is_set(bm, r as usize)) {
                                        out_rows.push(r);
                                    }
                                }
                            }
                            None => {
                                for r in 0..*rows {
                                    if valid.map_or(true, |bm| bit_is_set(bm, r)) {
                                        out_rows.push(r as u16);
                                    }
                                }
                            }
                        }
                    }
                    return;
                }

                // If `in_sel` is small (< 25% of rows), check only selected rows directly.
                if let Some(sel) = in_sel {
                    if sel.len() * 4 < *rows {
                        for &r in sel {
                            let ru = r as usize;
                            if valid.is_some_and(|bm| !bit_is_set(bm, ru)) {
                                continue;
                            }
                            let s = offsets[ru] as usize;
                            let e = offsets[ru + 1] as usize;
                            let matched = finder.find(&data[s..e]).is_some();
                            if matched != negated {
                                out_rows.push(r);
                            }
                        }
                        return;
                    }
                }

                // Whole-granule SIMD scan over contiguous `data` buffer!
                // Map each match byte offset back to its row index via monotonic cursor/binary search.
                let mut matched_bits = if negated {
                    vec![0u8; rows.div_ceil(8)]
                } else {
                    Vec::new()
                };
                let mut last_matched_row: usize = usize::MAX;
                let mut cur_row: usize = 0;
                let mut pos: usize = 0;

                while let Some(rel) = finder.find(&data[pos..]) {
                    let hit = pos + rel;
                    // Binary-search row containing byte offset `hit` in `offsets[cur_row..=*rows]`.
                    let mut lo = cur_row;
                    let mut hi = *rows;
                    while lo + 1 < hi {
                        let mid = (lo + hi) >> 1;
                        let off = offsets[mid] as usize;
                        if off <= hit {
                            lo = mid;
                        } else {
                            hi = mid;
                        }
                    }
                    let row = lo;
                    let row_end = offsets[row + 1] as usize;

                    // Verify match does not cross row boundary (`hit + needle_len <= row_end`).
                    if hit + needle_len <= row_end {
                        if row != last_matched_row {
                            last_matched_row = row;
                            if negated {
                                matched_bits[row >> 3] |= 1u8 << (row & 7);
                            } else if valid.map_or(true, |bm| bit_is_set(bm, row)) {
                                out_rows.push(row as u16);
                            }
                        }
                        // Jump directly to start of next row!
                        pos = row_end;
                        cur_row = row + 1;
                    } else {
                        // Cross-boundary false hit: advance to start of next row.
                        pos = row_end;
                        cur_row = row + 1;
                    }
                    if pos >= data.len() || cur_row >= *rows {
                        break;
                    }
                }

                if negated {
                    match in_sel {
                        Some(sel) => {
                            for &r in sel {
                                let ru = r as usize;
                                if valid.map_or(true, |bm| bit_is_set(bm, ru))
                                    && !bit_is_set(&matched_bits, ru)
                                {
                                    out_rows.push(r);
                                }
                            }
                        }
                        None => {
                            for r in 0..*rows {
                                if valid.map_or(true, |bm| bit_is_set(bm, r))
                                    && !bit_is_set(&matched_bits, r)
                                {
                                    out_rows.push(r as u16);
                                }
                            }
                        }
                    }
                } else if let Some(sel) = in_sel {
                    // Intersect sorted `out_rows` with sorted `sel` in-place.
                    let mut si = 0usize;
                    let mut write_i = 0usize;
                    for read_i in 0..out_rows.len() {
                        let r = out_rows[read_i];
                        while si < sel.len() && sel[si] < r {
                            si += 1;
                        }
                        if si < sel.len() && sel[si] == r {
                            out_rows[write_i] = r;
                            write_i += 1;
                        }
                    }
                    out_rows.truncate(write_i);
                }
            }
            Self::Utf8Dict { dict, .. } | Self::Utf8Dict32 { dict, .. } => {
                // Fallback when no per-query dictionary mask was precomputed: one whole-block
                // SIMD scan per dictionary block of this granule's dictionary.
                let mut mask: DictMask = vec![0u64; dict.len().div_ceil(64)];
                for b in 0..dict.num_blocks() {
                    let blk = dict
                        .load_block(b)
                        .unwrap_or_else(|e| panic!("string dictionary read failed: {e}"));
                    let base = blk.first_code() as usize;
                    blk.for_each_containing(finder, |i| {
                        mask[(base + i) >> 6] |= 1u64 << ((base + i) & 63);
                    });
                }
                self.filter_dict_codes(in_sel, out_rows, |c| bit_is_set_u64(&mask, c) != negated);
            }
            _ => {}
        }
    }
}

/// Bitset over dictionary codes: bit `code` is set when entry `code` matches.
pub(crate) type DictMask = Vec<u64>;

#[inline]
pub(crate) fn bit_is_set_u64(mask: &[u64], idx: u32) -> bool {
    let i = idx as usize;
    (mask[i >> 6] >> (i & 63)) & 1 != 0
}

/// Decoded zero-copy view of a string length subcolumn granule (`col_<n>.lbin`).
///
/// Granule layout: `flags | optional null bitmap | lengths`. Flags: bit 0 = has nulls,
/// bit 1 = all ASCII (char length == byte length), bit 2 = `u32` lengths (else `u16`),
/// bit 3 = byte lengths present. Lengths are one array of char lengths, followed by an
/// array of byte lengths when bit 3 is set and bit 1 is not. Legacy granules (no bit 3)
/// only carry char lengths, so byte lengths are known only when they are all ASCII.
pub(crate) struct RawLenGranule<'a> {
    pub(crate) all_ascii: bool,
    is_u32: bool,
    has_byte_lens: bool,
    rows: usize,
    valid: Option<&'a [u8]>,
    payload: &'a [u8],
}

impl<'a> RawLenGranule<'a> {
    pub(crate) fn decode(rows: usize, slice: &'a [u8]) -> Result<Self, String> {
        if slice.is_empty() {
            return Err("empty len subcolumn granule".into());
        }
        let flags = slice[0];
        let has_nulls = (flags & 1) != 0;
        let all_ascii = (flags & 2) != 0;
        let is_u32 = (flags & 4) != 0;
        let has_byte_lens = (flags & crate::format_v2::writer::LBIN_HAS_BYTE_LENS) != 0;
        let mut pos = 1usize;
        let valid = if has_nulls {
            let bm_len = rows.div_ceil(8);
            if slice.len() < pos + bm_len {
                return Err("truncated len subcolumn bitmap".into());
            }
            let bm = &slice[pos..pos + bm_len];
            pos += bm_len;
            Some(bm)
        } else {
            None
        };
        let elem_bytes = if is_u32 { 4 } else { 2 };
        let arrays = if has_byte_lens && !all_ascii { 2 } else { 1 };
        let need = rows * elem_bytes * arrays;
        if slice.len() < pos + need {
            return Err("truncated len subcolumn payload".into());
        }
        Ok(Self {
            all_ascii,
            is_u32,
            has_byte_lens,
            rows,
            valid,
            payload: &slice[pos..pos + need],
        })
    }

    /// `true` when [`Self::get_byte_len`] is available for this granule.
    #[inline]
    pub(crate) fn has_byte_lens(&self) -> bool {
        self.all_ascii || self.has_byte_lens
    }

    #[inline]
    fn len_at(&self, array: usize, row: usize) -> Option<u32> {
        if let Some(bm) = self.valid {
            if !bit_is_set(bm, row) {
                return None;
            }
        }
        let idx = array * self.rows + row;
        if self.is_u32 {
            let o = idx * 4;
            Some(u32::from_le_bytes(
                self.payload[o..o + 4].try_into().unwrap(),
            ))
        } else {
            let o = idx * 2;
            Some(u16::from_le_bytes([self.payload[o], self.payload[o + 1]]) as u32)
        }
    }

    /// Character length (`length`) of `row`, `None` for NULL.
    #[inline]
    pub(crate) fn get_char_len(&self, row: usize) -> Option<u32> {
        self.len_at(0, row)
    }

    /// Byte length (`octet_length`) of `row`, `None` for NULL or when the granule has no
    /// byte lengths (see [`Self::has_byte_lens`]).
    #[inline]
    pub(crate) fn get_byte_len(&self, row: usize) -> Option<u32> {
        if self.all_ascii {
            self.len_at(0, row)
        } else if self.has_byte_lens {
            self.len_at(1, row)
        } else {
            None
        }
    }

    /// Char length when `char_len`, else byte length.
    #[inline]
    pub(crate) fn get_len(&self, row: usize, char_len: bool) -> Option<u32> {
        if char_len {
            self.get_char_len(row)
        } else {
            self.get_byte_len(row)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::sync::atomic::{AtomicU64, Ordering};

    use arrow::datatypes::{DataType, Field, Schema};

    use crate::{
        exec_v2::try_execute_native,
        format_v2::{
            writer::{finalize_part_dir, write_i32_column},
            ColType, ColumnMeta,
        },
        provider_v2::V2TableDesc,
    };

    static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

    struct TestRoot {
        root: PathBuf,
    }

    impl TestRoot {
        fn new(label: &str) -> Self {
            let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
            let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join(".local")
                .join(format!("unit_raw_{label}_{}_{}", std::process::id(), seq));
            let _ = fs::remove_dir_all(&root);
            fs::create_dir_all(&root).unwrap();
            Self { root }
        }
    }

    impl Drop for TestRoot {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    fn write_bytes(path: &PathBuf, bytes: &[u8]) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        let mut f = File::create(path).unwrap();
        f.write_all(bytes).unwrap();
        f.sync_all().unwrap();
    }

    fn read_exact_bytes(file: &File, len: usize) -> Vec<u8> {
        let mut buf = vec![0u8; len];
        file.read_exact_at(&mut buf, 0).unwrap();
        buf
    }

    fn write_and_query_i32_part(part_dir: &PathBuf, values: &[i32]) -> Vec<i32> {
        fs::create_dir_all(part_dir).unwrap();
        let written = write_i32_column(part_dir, 0, values, None, CompressionCodec::Zstd).unwrap();
        let col_meta = ColumnMeta {
            name: "id".to_string(),
            col_type: ColType::I32,
            pg_oid: ColType::I32.default_pg_oid(),
            nullable: false,
            encoding: written.encoding,
            codec: written.codec,
            has_nulls: written.has_nulls,
            data_bytes: written.data_bytes,
        };
        finalize_part_dir(part_dir, values.len() as u64, vec![], vec![col_meta], None).unwrap();

        let part = Arc::new(PartReader::open(part_dir).unwrap());
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let desc = V2TableDesc {
            table_id: 1,
            name: "t".to_string(),
            schema,
            sort_keys: vec![],
            row_count: values.len() as u64,
            parts: vec![part],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };
        let rows = try_execute_native(
            "SELECT id FROM t",
            &desc,
            2,
            crate::dialect::SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        rows.iter()
            .map(|v| v["id"].as_i64().unwrap() as i32)
            .collect()
    }

    #[test]
    fn open_cached_bin_file_reopens_after_replace_different_size() {
        let tr = TestRoot::new("diff_size");
        let path = tr.root.join("1/0/col_0.bin");

        let p1 = b"old_payload1";
        write_bytes(&path, p1);
        let f1 = open_cached_bin_file(path.clone()).unwrap();
        assert_eq!(read_exact_bytes(&f1, p1.len()), p1);

        fs::remove_file(&path).unwrap();
        let p2 = b"new_much_longer_payload_2";
        write_bytes(&path, p2);
        let f2 = open_cached_bin_file(path.clone()).unwrap();
        assert_eq!(read_exact_bytes(&f2, p2.len()), p2);
        assert!(!Arc::ptr_eq(&f1, &f2));
    }

    #[test]
    fn open_cached_bin_file_reopens_after_replace_identical_size() {
        let tr = TestRoot::new("same_size");
        let path = tr.root.join("1/0/col_0.bin");

        let p1 = b"AAA_OLD_1234";
        write_bytes(&path, p1);
        let f1 = open_cached_bin_file(path.clone()).unwrap();
        assert_eq!(read_exact_bytes(&f1, p1.len()), p1);

        fs::remove_file(&path).unwrap();
        let p2 = b"BBB_NEW_5678";
        assert_eq!(p1.len(), p2.len());
        write_bytes(&path, p2);
        let f2 = open_cached_bin_file(path.clone()).unwrap();
        assert_eq!(read_exact_bytes(&f2, p2.len()), p2);
        assert!(!Arc::ptr_eq(&f1, &f2));
    }

    #[test]
    fn open_cached_bin_file_reopens_after_stash_and_savepoint_restore() {
        let tr = TestRoot::new("stash_restore");
        let tdir = tr.root.join("1");
        let stash = tr.root.join("_tmp_stash_1");
        let path = tdir.join("0/col_0.bin");

        let v1 = b"orig_v1_data";
        write_bytes(&path, v1);
        let f1 = open_cached_bin_file(path.clone()).unwrap();
        assert_eq!(read_exact_bytes(&f1, v1.len()), v1);

        fs::rename(&tdir, &stash).unwrap();
        let v2 = b"savepoint_v2";
        write_bytes(&path, v2);
        let f2 = open_cached_bin_file(path.clone()).unwrap();
        assert_eq!(read_exact_bytes(&f2, v2.len()), v2);
        assert!(!Arc::ptr_eq(&f1, &f2));

        fs::remove_dir_all(&tdir).unwrap();
        fs::rename(&stash, &tdir).unwrap();
        let f3 = open_cached_bin_file(path).unwrap();
        assert_eq!(read_exact_bytes(&f3, v1.len()), v1);
    }

    #[test]
    fn open_cached_bin_file_evicts_deleted_path_and_supports_concurrent_openers() {
        let tr = TestRoot::new("evict_concurrent");
        let path = tr.root.join("1/0/col_0.bin");

        let p1 = b"initial_concurrent_bytes";
        write_bytes(&path, p1);
        let _ = open_cached_bin_file(path.clone()).unwrap();
        fs::remove_file(&path).unwrap();
        assert!(open_cached_bin_file(path.clone()).is_err());

        write_bytes(&path, p1);
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let p = path.clone();
                std::thread::spawn(move || {
                    let f = open_cached_bin_file(p).unwrap();
                    read_exact_bytes(&f, p1.len())
                })
            })
            .collect();
        for h in handles {
            assert_eq!(h.join().unwrap(), p1);
        }

        fs::remove_file(&path).unwrap();
        let p2 = b"replaced_concurrent_payload_99";
        write_bytes(&path, p2);
        let handles2: Vec<_> = (0..8)
            .map(|_| {
                let p = path.clone();
                std::thread::spawn(move || {
                    let f = open_cached_bin_file(p).unwrap();
                    read_exact_bytes(&f, p2.len())
                })
            })
            .collect();
        for h in handles2 {
            assert_eq!(h.join().unwrap(), p2);
        }
    }

    #[test]
    fn raw_cursor_reads_fresh_part_after_same_path_replacement() {
        let tr = TestRoot::new("raw_cursor_part");
        let part_dir = tr.root.join("1/0");

        let got1 = write_and_query_i32_part(&part_dir, &[777, 888, 999]);
        assert_eq!(got1, vec![777, 888, 999]);

        fs::remove_dir_all(&part_dir).unwrap();
        let got2 = write_and_query_i32_part(&part_dir, &[111, 222, 333]);
        assert_eq!(got2, vec![111, 222, 333]);

        fs::remove_dir_all(&part_dir).unwrap();
        let got3 = write_and_query_i32_part(&part_dir, &[777, 888, 999, 1000, 1001]);
        assert_eq!(got3, vec![777, 888, 999, 1000, 1001]);
    }

    #[test]
    fn evict_and_prune_drop_unlinked_and_matching_prefix_bin_fds() {
        let tr = TestRoot::new("evict_prefix");
        let p_t1 = tr.root.join("10/0/col_0.bin");
        let p_t1_p1 = tr.root.join("10/1/col_0.bin");
        let p_t100 = tr.root.join("100/0/col_0.bin");
        let p_t2 = tr.root.join("20/0/col_0.bin");

        write_bytes(&p_t1, b"table10_p0");
        write_bytes(&p_t1_p1, b"table10_p1");
        write_bytes(&p_t100, b"table100_p0");
        write_bytes(&p_t2, b"table20_p0");

        let w_t1 = Arc::downgrade(&open_cached_bin_file(p_t1.clone()).unwrap());
        let w_t1_p1 = Arc::downgrade(&open_cached_bin_file(p_t1_p1.clone()).unwrap());
        let w_t100 = Arc::downgrade(&open_cached_bin_file(p_t100.clone()).unwrap());
        let w_t2 = Arc::downgrade(&open_cached_bin_file(p_t2.clone()).unwrap());

        assert!(w_t1.upgrade().is_some());
        assert!(w_t1_p1.upgrade().is_some());
        assert!(w_t100.upgrade().is_some());
        assert!(w_t2.upgrade().is_some());

        // Prefix eviction for table 10 must drop 10/* without touching 100/* or 20/*.
        evict_cached_bin_files_for_prefixes(&[tr.root.join("10")]);
        assert!(
            w_t1.upgrade().is_none(),
            "table 10 part 0 FD must be dropped"
        );
        assert!(
            w_t1_p1.upgrade().is_none(),
            "table 10 part 1 FD must be dropped"
        );
        assert!(
            w_t100.upgrade().is_some(),
            "table 100 must NOT match table 10 prefix"
        );
        assert!(w_t2.upgrade().is_some(), "table 20 must remain cached");

        // Deleting table 20 on disk and running prune_unlinked_bin_files drops its nlink()==0 FD.
        fs::remove_dir_all(tr.root.join("20")).unwrap();
        prune_unlinked_bin_files();
        assert!(
            w_t2.upgrade().is_none(),
            "unlinked table 20 FD must be pruned"
        );
        assert!(
            w_t100.upgrade().is_some(),
            "live table 100 FD must stay cached"
        );
    }

    fn decode_varint_lengths_naive(lens: &[u32]) -> (Vec<u8>, Vec<u32>) {
        let mut payload = Vec::new();
        let mut offsets = vec![0u32];
        for &len in lens {
            let mut v = len;
            while v >= 0x80 {
                payload.push((v as u8 & 0x7F) | 0x80);
                v >>= 7;
            }
            payload.push(v as u8);
            offsets.push(offsets.last().unwrap() + len);
        }
        (payload, offsets)
    }

    #[test]
    fn decode_varint_lengths_matches_naive_across_fast_and_slow_paths() {
        let mut seed = 0x1234_5678_9abc_def0u64;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for case in 0..200 {
            let rows = (next() % 70) as usize;
            let lens: Vec<u32> = (0..rows)
                .map(|_| match (next() % 10, case % 3) {
                    (0, _) => (next() % 100_000) as u32,
                    (1, 0) => 0x80 + (next() % 300) as u32,
                    _ => (next() % 128) as u32,
                })
                .collect();
            let (mut payload, want) = decode_varint_lengths_naive(&lens);
            let consumed_want = payload.len();
            payload.extend_from_slice(b"trailing string bytes");
            let mut got = vec![u32::MAX; rows + 1];
            let consumed = decode_varint_lengths(&payload, &mut got).unwrap();
            assert_eq!(got, want);
            assert_eq!(consumed, consumed_want);
        }
    }

    fn for_header(flags: u8, rows: u32, width: u8) -> Vec<u8> {
        let mut g = vec![flags];
        g.extend_from_slice(&rows.to_le_bytes());
        g.push(width);
        g.extend_from_slice(&1u64.to_le_bytes());
        g.extend_from_slice(&0i64.to_le_bytes());
        g
    }

    #[test]
    fn decode_for_granule_rejects_oversized_headers() {
        let mut out = Vec::new();
        // `rows` beyond one granule (would size `out` from an untrusted header).
        let mut g = for_header(0, u32::MAX, 8);
        g.extend_from_slice(&[0; 64]);
        assert!(decode_for_granule(ColType::I64, &g, &mut out).is_err());
        let g = for_header(1, (crate::format_v2::GRANULE_ROWS + 1) as u32, 0);
        assert!(decode_for_granule(ColType::I64, &g, &mut out).is_err());
        // Delta-varint payload shorter than one byte per row.
        let mut g = for_header(FOR_FLAG_DELTA_VARINT, 100, 8);
        g.extend_from_slice(&[0; 10]);
        assert!(decode_for_granule(ColType::I64, &g, &mut out).is_err());
        // A well-formed constant granule still decodes.
        let g = for_header(0, 4, 0);
        decode_for_granule(ColType::I64, &g, &mut out).unwrap();
        assert_eq!(out.len(), 1 + 4 * 8);
    }

    #[test]
    fn decode_varint_lengths_rejects_overlong_varint() {
        // Six continuation bytes: the shift would pass 32 bits.
        let payload = [0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01];
        let mut got = vec![0u32; 2];
        assert!(decode_varint_lengths(&payload, &mut got).is_err());
        // Five bytes (max for u32) is fine.
        let payload = [0xFF, 0xFF, 0xFF, 0xFF, 0x0F];
        assert!(decode_varint_lengths(&payload, &mut got).is_ok());
    }

    #[test]
    fn decode_varint_lengths_rejects_truncated_payload() {
        let (payload, _) = decode_varint_lengths_naive(&[1, 2, 300, 4]);
        let mut got = vec![0u32; 5];
        assert!(decode_varint_lengths(&payload[..payload.len() - 2], &mut got).is_err());
        assert!(decode_varint_lengths(&[], &mut got).is_err());
        assert_eq!(decode_varint_lengths(&[], &mut []).unwrap(), 0);
    }

    #[test]
    fn block_cache_serves_hits_and_never_stale_blocks_after_replacement() {
        block_cache::init_global(64 * 1024 * 1024);
        let cache = block_cache::global().expect("global block cache");
        let tr = TestRoot::new("block_cache_e2e");
        let part_dir = tr.root.join("1/0");
        let first: Vec<i32> = (0..9_000).collect();

        assert_eq!(write_and_query_i32_part(&part_dir, &first), first);
        let part = PartReader::open(&part_dir).unwrap();
        let marks = part.marks(0).unwrap().to_vec();
        // The query above was the first (bypassed) read; the next read admits the block.
        let inserts_before = cache.stats().inserts;
        let mut cursor = RawBlockCursor::open(&part, 0).unwrap();
        let (s, e) = cursor.load_granule(&marks, 0).unwrap();
        assert_eq!(&cursor.slice(s, e)[1..5], &0i32.to_le_bytes());
        assert!(cache.stats().inserts > inserts_before);
        let hits_before = cache.stats().hits;
        let mut cursor = RawBlockCursor::open(&part, 0).unwrap();
        let (s, e) = cursor.load_granule(&marks, 0).unwrap();
        assert_eq!(&cursor.slice(s, e)[1..5], &0i32.to_le_bytes());
        assert!(cache.stats().hits > hits_before);

        // Same path, same size, different bytes: must never be served from the cache.
        fs::remove_dir_all(&part_dir).unwrap();
        let second: Vec<i32> = first.iter().map(|v| v + 1_000_000).collect();
        assert_eq!(write_and_query_i32_part(&part_dir, &second), second);
        assert_eq!(write_and_query_i32_part(&part_dir, &second), second);
    }

    #[test]
    fn frame_of_ref_hot_hits_share_expanded_granules() {
        block_cache::init_global(64 * 1024 * 1024);
        let cache = block_cache::global().expect("global block cache");
        let tr = TestRoot::new("for_expanded_cache");
        let part_dir = tr.root.join("1/0");
        // Two granules: varying deltas, then a short constant granule (stays under the
        // 10,000-row native output limit of the helper's `SELECT`).
        let values: Vec<i32> = (0..9_500)
            .map(|i| if i >= 8_192 { 7 } else { 1_000 + i * 3 })
            .collect();
        assert_eq!(write_and_query_i32_part(&part_dir, &values), values);
        let part = PartReader::open(&part_dir).unwrap();
        assert_eq!(part.meta().columns[0].encoding, ColEncoding::FrameOfRef);
        let marks = part.marks(0).unwrap().to_vec();
        let check = |cursor: &mut RawBlockCursor, g: usize| {
            let (s, e) = cursor.load_granule(&marks, g).unwrap();
            let plain = cursor.slice(s, e);
            let rows = part.meta().granule_row_count(g);
            assert_eq!(plain[0], 0, "no nulls");
            let got: Vec<i32> = plain[1..1 + rows * 4]
                .chunks_exact(4)
                .map(|c| i32::from_le_bytes(c.try_into().unwrap()))
                .collect();
            assert_eq!(got, values[g * 8_192..g * 8_192 + rows]);
        };
        // Second sighting admits the expanded granules...
        let mut cursor = RawBlockCursor::open(&part, 0).unwrap();
        for g in 0..marks.len() {
            check(&mut cursor, g);
        }
        // ...and later scans hit them without touching (or decompressing) the raw block.
        let hits_before = cache.stats().hits;
        let mut cursor = RawBlockCursor::open(&part, 0).unwrap();
        for g in 0..marks.len() {
            check(&mut cursor, g);
            assert!(cursor.for_cached.is_some(), "granule {g} served expanded");
        }
        assert!(
            cursor.cached_off.is_none(),
            "raw block never loaded on hot hits"
        );
        assert!(cache.stats().hits >= hits_before + marks.len() as u64);
    }
}
