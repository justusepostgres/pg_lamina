//! Zero-Arrow-overhead raw granule decoding and SIMD substring matching for Format v2.
//!
//! Decodes compressed granules directly into caller-owned reusable scratch buffers
//! (`RawColumnGranule`), avoiding Arrow `RecordBatch` allocation and UTF-8 revalidation.

use std::{
    cell::RefCell,
    collections::HashMap,
    fs::File,
    os::unix::fs::FileExt,
    path::PathBuf,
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

fn open_cached_bin_file(path: PathBuf) -> Result<Arc<File>, String> {
    static CACHE: OnceLock<Mutex<HashMap<PathBuf, Arc<File>>>> = OnceLock::new();
    let cache = CACHE.get_or_init(|| Mutex::new(HashMap::with_capacity(MAX_OPEN_BIN_FILES)));
    {
        let g = cache.lock().unwrap();
        if let Some(f) = g.get(&path) {
            return Ok(f.clone());
        }
    }
    let opened = Arc::new(File::open(&path).map_err(|e| format!("open {}: {e}", path.display()))?);
    let mut g = cache.lock().unwrap();
    if g.len() >= MAX_OPEN_BIN_FILES {
        g.clear();
    }
    g.insert(path, opened.clone());
    Ok(opened)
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
