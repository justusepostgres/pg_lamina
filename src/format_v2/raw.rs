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
    col_bin_name, col_lbin_name,
    reader::{PartReader, StringDictionary},
    ColEncoding, ColType, CompressionCodec, MarkEntry,
};

thread_local! {
    /// Persistent per-worker-thread `ZSTD_DCtx` (allocated once per persistent rayon thread
    /// for the lifetime of the bgworker — zero `ZSTD_DCtx` mallocs/frees across parts or queries!).
    static TLS_ZSTD_DEC: RefCell<Option<zstd::bulk::Decompressor<'static>>> = const { RefCell::new(None) };
}

const MAX_OPEN_BIN_FILES: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
}

struct CachedBinFile {
    file: Arc<File>,
    stamp: FileStamp,
}

static BIN_FILE_CACHE: OnceLock<Mutex<HashMap<PathBuf, CachedBinFile>>> = OnceLock::new();

fn bin_file_cache() -> &'static Mutex<HashMap<PathBuf, CachedBinFile>> {
    BIN_FILE_CACHE.get_or_init(|| Mutex::new(HashMap::with_capacity(MAX_OPEN_BIN_FILES)))
}

fn open_cached_bin_file(path: PathBuf) -> Result<Arc<File>, String> {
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

/// Clear all cached `.bin`/`.lbin` file descriptors from the current process's cache
/// (used at the end of in-process fallback queries so idle backends hold zero `.bin` FDs).
pub(crate) fn clear_bin_file_cache() {
    if let Some(cache) = BIN_FILE_CACHE.get() {
        cache.lock().unwrap().clear();
    }
}

/// Reusable per-thread decompression scratch buffers for a single column scan.
/// Uses thread-local `ZSTD_DCtx` and shares a bounded 256-FD `Arc<File>` cache
/// (lock-free `pread`) so `open()`/`close()` and `ZSTD_DCtx` mallocs are eliminated!
pub(crate) struct RawBlockCursor {
    file: Arc<File>,
    codec: CompressionCodec,
    cached_off: Option<u64>,
    cached_utf8_key: Option<(u64, usize)>,
    raw: Vec<u8>,
    comp: Vec<u8>,
    utf8_offsets: Vec<u32>,
    utf8_data_rel: usize,
}

impl RawBlockCursor {
    pub(crate) fn open(part: &PartReader, col_idx: usize) -> Result<Self, String> {
        let path = part.dir().join(col_bin_name(col_idx));
        let file = open_cached_bin_file(path)?;
        let codec = part.meta().columns[col_idx].codec;
        Ok(Self {
            file,
            codec,
            cached_off: None,
            cached_utf8_key: None,
            raw: Vec::new(),
            comp: Vec::new(),
            utf8_offsets: Vec::new(),
            utf8_data_rel: 0,
        })
    }

    pub(crate) fn open_len(part: &PartReader, col_idx: usize) -> Result<Self, String> {
        let path = part.dir().join(col_lbin_name(col_idx));
        let file = open_cached_bin_file(path)?;
        Ok(Self {
            file,
            codec: CompressionCodec::Zstd,
            cached_off: None,
            cached_utf8_key: None,
            raw: Vec::new(),
            comp: Vec::new(),
            utf8_offsets: Vec::new(),
            utf8_data_rel: 0,
        })
    }

    pub(crate) fn load_granule(
        &mut self,
        marks: &[MarkEntry],
        g: usize,
    ) -> Result<(usize, usize), String> {
        let m = marks[g];
        if self.cached_off != Some(m.block_offset) {
            self.comp.resize(m.compressed_len as usize, 0);
            self.file
                .read_exact_at(&mut self.comp, m.block_offset)
                .map_err(|e| format!("pread at {}: {e}", m.block_offset))?;
            let uncomp_len = m.uncompressed_len as usize;
            match self.codec {
                CompressionCodec::Zstd => {
                    self.raw.clear();
                    self.raw.reserve(uncomp_len);
                    let comp = &self.comp;
                    let raw = &mut self.raw;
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
                        dec.decompress_to_buffer(comp, raw)
                            .map_err(|e| format!("zstd decompress failed: {e}"))?;
                        Ok(())
                    })?;
                }
                CompressionCodec::Lz4 => {
                    self.raw.resize(uncomp_len, 0);
                    lz4_flex::block::decompress_into(&self.comp, &mut self.raw)
                        .map_err(|e| format!("lz4 decompress failed: {e}"))?;
                }
            }
            self.cached_off = Some(m.block_offset);
            self.cached_utf8_key = None;
        }
        let start = m.offset_in_block as usize;
        let end = start + m.granule_len as usize;
        Ok((start, end))
    }

    #[inline]
    pub(crate) fn slice(&self, start: usize, end: usize) -> &[u8] {
        &self.raw[start..end]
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
        let slice = &self.raw[start..end];
        if slice.is_empty() {
            return false;
        }
        let flags = slice[0];
        if (flags & 1) != 0 || (flags & 2) == 0 {
            return false;
        }
        let payload = &slice[1..];
        let mut pos = 0usize;
        for r in 0..rows {
            let b0 = payload[pos];
            pos += 1;
            if b0 != 0 {
                out.push(r as u16);
                if b0 >= 0x80 {
                    while payload[pos] >= 0x80 {
                        pos += 1;
                    }
                    pos += 1;
                }
            }
        }
        true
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
        let slice = &self.raw[start..end];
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
        self.utf8_offsets.clear();
        self.utf8_offsets.reserve(rows + 1);
        if is_varint {
            let mut pos = 0usize;
            let mut acc = 0u32;
            self.utf8_offsets.push(0);
            for _ in 0..rows {
                let b0 = payload[pos];
                pos += 1;
                let len = if b0 < 0x80 {
                    b0 as u32
                } else {
                    let mut v = (b0 & 0x7F) as u32;
                    let mut shift = 7u32;
                    loop {
                        let bx = payload[pos];
                        pos += 1;
                        v |= ((bx & 0x7F) as u32) << shift;
                        if bx < 0x80 {
                            break;
                        }
                        shift += 7;
                    }
                    v
                };
                acc += len;
                self.utf8_offsets.push(acc);
            }
            self.utf8_data_rel = payload_off + pos;
        } else {
            let off_len = (rows + 1) * 4;
            for chunk in payload[..off_len].chunks_exact(4) {
                self.utf8_offsets
                    .push(u32::from_le_bytes(chunk.try_into().unwrap()));
            }
            self.utf8_data_rel = payload_off + off_len;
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
        Ok(&self.raw[start..end])
    }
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
    Utf8Dict {
        rows: usize,
        valid: Option<&'a [u8]>,
        codes_bytes: &'a [u8],
        dict: Arc<StringDictionary>,
    },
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
            ColType::Utf8 => {
                if encoding == ColEncoding::DictU16 {
                    Self::Utf8Dict {
                        rows,
                        valid,
                        codes_bytes: &payload[..rows * 2],
                        dict: dict.ok_or("missing dictionary for DictU16 column")?,
                    }
                } else {
                    Self::Utf8Plain {
                        rows,
                        valid,
                        offsets: utf8_offsets,
                        data: &slice[utf8_data_rel..],
                    }
                }
            }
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
            | Self::Utf8Dict { valid, .. } => valid,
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
            Self::Utf8Dict {
                codes_bytes, dict, ..
            } => {
                let o = row * 2;
                let code = u16::from_le_bytes([codes_bytes[o], codes_bytes[o + 1]]);
                Some(dict.get_bytes(code))
            }
            _ => None,
        }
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
            Self::Utf8Dict {
                rows,
                valid,
                codes_bytes,
                dict,
            } => {
                // Evaluate predicate ONCE per dictionary entry, then O(1) lookup per row!
                let dict_len = dict.len();
                let mut dict_ok = vec![false; dict_len];
                for code in 0..dict_len {
                    let m = finder.find(dict.get_bytes(code as u16)).is_some();
                    dict_ok[code] = m != negated;
                }
                match in_sel {
                    Some(sel) => {
                        for &r in sel {
                            let ru = r as usize;
                            if valid.is_some_and(|bm| !bit_is_set(bm, ru)) {
                                continue;
                            }
                            let o = ru * 2;
                            let code =
                                u16::from_le_bytes([codes_bytes[o], codes_bytes[o + 1]]) as usize;
                            if dict_ok[code] {
                                out_rows.push(r);
                            }
                        }
                    }
                    None => {
                        for r in 0..*rows {
                            if valid.is_some_and(|bm| !bit_is_set(bm, r)) {
                                continue;
                            }
                            let o = r * 2;
                            let code =
                                u16::from_le_bytes([codes_bytes[o], codes_bytes[o + 1]]) as usize;
                            if dict_ok[code] {
                                out_rows.push(r as u16);
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }
}

/// Decoded zero-copy view of a string length subcolumn granule (`col_<n>.lbin`).
pub(crate) struct RawLenGranule<'a> {
    pub(crate) all_ascii: bool,
    is_u32: bool,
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
        let need = rows * elem_bytes;
        if slice.len() < pos + need {
            return Err("truncated len subcolumn payload".into());
        }
        Ok(Self {
            all_ascii,
            is_u32,
            valid,
            payload: &slice[pos..pos + need],
        })
    }

    #[inline]
    pub(crate) fn get_char_len(&self, row: usize) -> Option<u32> {
        if let Some(bm) = self.valid {
            if !bit_is_set(bm, row) {
                return None;
            }
        }
        if self.is_u32 {
            let o = row * 4;
            Some(u32::from_le_bytes(
                self.payload[o..o + 4].try_into().unwrap(),
            ))
        } else {
            let o = row * 2;
            Some(u16::from_le_bytes([self.payload[o], self.payload[o + 1]]) as u32)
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
        };
        let rows = try_execute_native("SELECT id FROM t", &desc, 2)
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
}
