//! Streaming per-column and per-part writer for Format v2 (`8,192`-row granules).
//!
//! Each column can be written completely independently (enabling 16-thread column-parallel
//! ingest in `ingest_v2`), producing `col_<n>.bin`, `col_<n>.mrk`, `col_<n>.mm`, and
//! optional `col_<n>.dict`, all `fsync`ed before atomic part commit.

use std::{
    fs::{self, File},
    io::{BufWriter, Write},
    path::Path,
};

use ahash::AHashMap;

use crate::format_v2::{
    col_bf_name, col_bin_name, col_dict_name, col_lbin_name, col_lmrk_name, col_mm_name,
    col_mrk_name, compress_block,
    index::{
        pg_f64_max, pg_f64_min, trim_bpchar_bytes, FixedZoneMap, PrimaryKeyIndex, StringZoneMap,
    },
    ColEncoding, ColumnMeta, CompressionCodec, MarkEntry, PartMeta, BLOOM_BYTES_PER_GRANULE,
    FORMAT_VERSION, GRANULE_ROWS, TARGET_BLOCK_BYTES,
};

pub(crate) fn fsync_file(file: &File) -> Result<(), String> {
    file.sync_all()
        .map_err(|e| format!("fsync file failed: {e}"))
}

pub(crate) fn fsync_dir(dir: &Path) -> Result<(), String> {
    let d = File::open(dir).map_err(|e| format!("open dir {} for fsync: {e}", dir.display()))?;
    d.sync_all()
        .map_err(|e| format!("fsync dir {} failed: {e}", dir.display()))
}

/// Output summary produced when finishing a single column's files.
#[derive(Debug, Clone)]
pub(crate) struct WrittenColumn {
    pub(crate) encoding: ColEncoding,
    pub(crate) codec: CompressionCodec,
    pub(crate) has_nulls: bool,
    pub(crate) data_bytes: u64,
    pub(crate) granule_count: u32,
}

/// Low-level block-packing writer for `col_<n>.bin` + `col_<n>.mrk`.
struct BlockPacker {
    codec: CompressionCodec,
    target_block_bytes: usize,
    bin_file: BufWriter<File>,
    bin_offset: u64,
    mrk_buf: Vec<u8>,
    pending_raw: Vec<u8>,
    /// `(offset_in_block, granule_len)` for granules currently buffered in `pending_raw`.
    pending_granules: Vec<(u32, u32)>,
    zstd_comp: Option<zstd::bulk::Compressor<'static>>,
}

impl BlockPacker {
    fn create(dir: &Path, col_idx: usize, codec: CompressionCodec) -> Result<Self, String> {
        Self::create_with_opts(dir, col_idx, codec, 1, TARGET_BLOCK_BYTES)
    }

    fn create_with_opts(
        dir: &Path,
        col_idx: usize,
        codec: CompressionCodec,
        zstd_level: i32,
        target_block_bytes: usize,
    ) -> Result<Self, String> {
        let bin_path = dir.join(col_bin_name(col_idx));
        Self::create_path(&bin_path, codec, zstd_level, target_block_bytes)
    }

    fn create_path(
        bin_path: &Path,
        codec: CompressionCodec,
        zstd_level: i32,
        target_block_bytes: usize,
    ) -> Result<Self, String> {
        let file =
            File::create(bin_path).map_err(|e| format!("create {}: {e}", bin_path.display()))?;
        let zstd_comp = if codec == CompressionCodec::Zstd {
            Some(
                zstd::bulk::Compressor::new(zstd_level)
                    .map_err(|e| format!("create zstd compressor: {e}"))?,
            )
        } else {
            None
        };
        Ok(Self {
            codec,
            target_block_bytes,
            bin_file: BufWriter::with_capacity(256 * 1024, file),
            bin_offset: 0,
            mrk_buf: Vec::new(),
            pending_raw: Vec::with_capacity(target_block_bytes * 2),
            pending_granules: Vec::with_capacity(16),
            zstd_comp,
        })
    }

    fn push_granule(&mut self, payload: &[u8]) -> Result<(), String> {
        if !self.pending_raw.is_empty()
            && self.pending_raw.len() + payload.len() > self.target_block_bytes * 2
        {
            self.flush_block()?;
        }
        let off = self.pending_raw.len() as u32;
        let len = payload.len() as u32;
        self.pending_raw.extend_from_slice(payload);
        self.pending_granules.push((off, len));
        if self.pending_raw.len() >= self.target_block_bytes {
            self.flush_block()?;
        }
        Ok(())
    }

    fn flush_block(&mut self) -> Result<(), String> {
        if self.pending_granules.is_empty() {
            return Ok(());
        }
        let uncompressed_len = self.pending_raw.len() as u32;
        let compressed = match self.codec {
            CompressionCodec::Zstd => self
                .zstd_comp
                .as_mut()
                .unwrap()
                .compress(&self.pending_raw)
                .map_err(|e| format!("zstd compress failed: {e}"))?,
            CompressionCodec::Lz4 => lz4_flex::block::compress(&self.pending_raw),
        };
        let compressed_len = compressed.len() as u32;
        let block_offset = self.bin_offset;
        self.bin_file
            .write_all(&compressed)
            .map_err(|e| format!("write .bin block: {e}"))?;
        self.bin_offset += compressed.len() as u64;

        for &(offset_in_block, granule_len) in &self.pending_granules {
            MarkEntry {
                block_offset,
                compressed_len,
                uncompressed_len,
                offset_in_block,
                granule_len,
            }
            .write_to(&mut self.mrk_buf);
        }
        self.pending_raw.clear();
        self.pending_granules.clear();
        Ok(())
    }

    fn finish(self, dir: &Path, col_idx: usize) -> Result<u64, String> {
        let mrk_path = dir.join(col_mrk_name(col_idx));
        self.finish_path(&mrk_path)
    }

    fn finish_path(mut self, mrk_path: &Path) -> Result<u64, String> {
        self.flush_block()?;
        let bin_file = self
            .bin_file
            .into_inner()
            .map_err(|e| format!("flush .bin writer: {e}"))?;
        fsync_file(&bin_file)?;

        let mut mrk_file =
            File::create(mrk_path).map_err(|e| format!("create {}: {e}", mrk_path.display()))?;
        mrk_file
            .write_all(&self.mrk_buf)
            .map_err(|e| format!("write {}: {e}", mrk_path.display()))?;
        fsync_file(&mrk_file)?;

        Ok(self.bin_offset + self.mrk_buf.len() as u64)
    }
}

/// Write a bitmap from a `valid: &[bool]` slice (LSB-first, bit 1 = valid/non-null).
fn pack_bitmap(bits: &[bool], out: &mut Vec<u8>) {
    let byte_len = bits.len().div_ceil(8);
    let start = out.len();
    out.resize(start + byte_len, 0);
    for (i, &b) in bits.iter().enumerate() {
        if b {
            out[start + (i >> 3)] |= 1u8 << (i & 7);
        }
    }
}

/// Write a complete fixed-width integer/date/ts/bool column from slices of `(value, is_valid)`.
pub(crate) fn write_bool_column(
    dir: &Path,
    col_idx: usize,
    values: &[bool],
    valid: Option<&[bool]>,
    codec: CompressionCodec,
) -> Result<WrittenColumn, String> {
    let mut packer = BlockPacker::create(dir, col_idx, codec)?;
    let mut mm_buf = Vec::new();
    let mut granule_buf = Vec::with_capacity(GRANULE_ROWS / 4 + 16);
    let mut any_nulls = false;
    let mut granule_count = 0u32;

    for chunk_start in (0..values.len()).step_by(GRANULE_ROWS) {
        let chunk_end = (chunk_start + GRANULE_ROWS).min(values.len());
        let vals = &values[chunk_start..chunk_end];
        let valids = valid.map(|v| &v[chunk_start..chunk_end]);

        granule_buf.clear();
        let mut null_count = 0u32;
        let mut min_v = 1i64;
        let mut max_v = 0i64;
        let mut sum_v = 0i128;
        let mut has_non_null = false;

        if let Some(vs) = valids {
            let chunk_has_nulls = vs.iter().any(|&b| !b);
            if chunk_has_nulls {
                any_nulls = true;
                granule_buf.push(1);
                pack_bitmap(vs, &mut granule_buf);
            } else {
                granule_buf.push(0);
            }
            for (&v, &ok) in vals.iter().zip(vs.iter()) {
                if !ok {
                    null_count += 1;
                } else {
                    let x = i64::from(v);
                    sum_v += x as i128;
                    if !has_non_null {
                        min_v = x;
                        max_v = x;
                        has_non_null = true;
                    } else {
                        min_v = min_v.min(x);
                        max_v = max_v.max(x);
                    }
                }
            }
        } else {
            granule_buf.push(0);
            for &v in vals {
                let x = i64::from(v);
                sum_v += x as i128;
                if !has_non_null {
                    min_v = x;
                    max_v = x;
                    has_non_null = true;
                } else {
                    min_v = min_v.min(x);
                    max_v = max_v.max(x);
                }
            }
        }
        pack_bitmap(vals, &mut granule_buf);
        packer.push_granule(&granule_buf)?;

        FixedZoneMap {
            null_count,
            min_raw: if has_non_null { min_v } else { 0 }.to_le_bytes(),
            max_raw: if has_non_null { max_v } else { 0 }.to_le_bytes(),
            sum_raw: sum_v.to_le_bytes(),
        }
        .write_to(&mut mm_buf);
        granule_count += 1;
    }

    let data_bytes = finish_with_mm(dir, col_idx, packer, &mm_buf)?;
    Ok(WrittenColumn {
        encoding: ColEncoding::Plain,
        codec,
        has_nulls: any_nulls,
        data_bytes,
        granule_count,
    })
}

pub(crate) fn write_i16_column(
    dir: &Path,
    col_idx: usize,
    values: &[i16],
    valid: Option<&[bool]>,
    codec: CompressionCodec,
) -> Result<WrittenColumn, String> {
    write_int_column_impl(
        dir,
        col_idx,
        values,
        valid,
        codec,
        |v| *v as i64,
        |v, buf| buf.extend_from_slice(&v.to_le_bytes()),
    )
}

pub(crate) fn write_i32_column(
    dir: &Path,
    col_idx: usize,
    values: &[i32],
    valid: Option<&[bool]>,
    codec: CompressionCodec,
) -> Result<WrittenColumn, String> {
    write_int_column_impl(
        dir,
        col_idx,
        values,
        valid,
        codec,
        |v| *v as i64,
        |v, buf| buf.extend_from_slice(&v.to_le_bytes()),
    )
}

pub(crate) fn write_i64_column(
    dir: &Path,
    col_idx: usize,
    values: &[i64],
    valid: Option<&[bool]>,
    codec: CompressionCodec,
) -> Result<WrittenColumn, String> {
    write_int_column_impl(
        dir,
        col_idx,
        values,
        valid,
        codec,
        |v| *v,
        |v, buf| buf.extend_from_slice(&v.to_le_bytes()),
    )
}

fn write_int_column_impl<T: Copy>(
    dir: &Path,
    col_idx: usize,
    values: &[T],
    valid: Option<&[bool]>,
    codec: CompressionCodec,
    to_i64: impl Fn(&T) -> i64,
    write_le: impl Fn(&T, &mut Vec<u8>),
) -> Result<WrittenColumn, String> {
    // Auto-select LZ4 for high-entropy integer columns (e.g. random 64-bit hashes like UserID /
    // WatchID / ClientIP) where LZ4 is within 15% of Zstd-1 size while decoding 4-5x faster!
    let effective_codec = if codec == CompressionCodec::Zstd && values.len() >= 1024 {
        let sample_n = values.len().min(GRANULE_ROWS);
        let mut sample_buf = Vec::with_capacity(sample_n * std::mem::size_of::<T>());
        for v in &values[..sample_n] {
            write_le(v, &mut sample_buf);
        }
        let lz4_len = lz4_flex::block::compress(&sample_buf).len();
        let zstd_len = zstd::bulk::compress(&sample_buf, 1)
            .map(|v| v.len())
            .unwrap_or(sample_buf.len());
        if lz4_len * 100 <= zstd_len * 115 {
            CompressionCodec::Lz4
        } else {
            CompressionCodec::Zstd
        }
    } else {
        codec
    };
    let mut packer =
        BlockPacker::create_with_opts(dir, col_idx, effective_codec, 1, TARGET_BLOCK_BYTES)?;
    let mut mm_buf = Vec::new();
    let mut granule_buf = Vec::with_capacity(GRANULE_ROWS * std::mem::size_of::<T>() + 1025);
    let mut any_nulls = false;
    let mut granule_count = 0u32;

    for chunk_start in (0..values.len()).step_by(GRANULE_ROWS) {
        let chunk_end = (chunk_start + GRANULE_ROWS).min(values.len());
        let vals = &values[chunk_start..chunk_end];
        let valids = valid.map(|v| &v[chunk_start..chunk_end]);

        granule_buf.clear();
        let mut null_count = 0u32;
        let mut min_v = i64::MAX;
        let mut max_v = i64::MIN;
        let mut sum_v = 0i128;
        let mut has_non_null = false;

        if let Some(vs) = valids {
            let chunk_has_nulls = vs.iter().any(|&b| !b);
            if chunk_has_nulls {
                any_nulls = true;
                granule_buf.push(1);
                pack_bitmap(vs, &mut granule_buf);
            } else {
                granule_buf.push(0);
            }
            for (v, &ok) in vals.iter().zip(vs.iter()) {
                if !ok {
                    null_count += 1;
                } else {
                    let x = to_i64(v);
                    sum_v += x as i128;
                    if !has_non_null {
                        min_v = x;
                        max_v = x;
                        has_non_null = true;
                    } else {
                        min_v = min_v.min(x);
                        max_v = max_v.max(x);
                    }
                }
                write_le(v, &mut granule_buf);
            }
        } else {
            granule_buf.push(0);
            for v in vals {
                let x = to_i64(v);
                sum_v += x as i128;
                if !has_non_null {
                    min_v = x;
                    max_v = x;
                    has_non_null = true;
                } else {
                    min_v = min_v.min(x);
                    max_v = max_v.max(x);
                }
                write_le(v, &mut granule_buf);
            }
        }

        packer.push_granule(&granule_buf)?;
        FixedZoneMap {
            null_count,
            min_raw: if has_non_null { min_v } else { 0 }.to_le_bytes(),
            max_raw: if has_non_null { max_v } else { 0 }.to_le_bytes(),
            sum_raw: sum_v.to_le_bytes(),
        }
        .write_to(&mut mm_buf);
        granule_count += 1;
    }

    let data_bytes = finish_with_mm(dir, col_idx, packer, &mm_buf)?;
    Ok(WrittenColumn {
        encoding: ColEncoding::Plain,
        codec: effective_codec,
        has_nulls: any_nulls,
        data_bytes,
        granule_count,
    })
}

pub(crate) fn write_f64_column(
    dir: &Path,
    col_idx: usize,
    values: &[f64],
    valid: Option<&[bool]>,
    codec: CompressionCodec,
) -> Result<WrittenColumn, String> {
    let mut packer = BlockPacker::create(dir, col_idx, codec)?;
    let mut mm_buf = Vec::new();
    let mut granule_buf = Vec::with_capacity(GRANULE_ROWS * 8 + 1025);
    let mut any_nulls = false;
    let mut granule_count = 0u32;

    for chunk_start in (0..values.len()).step_by(GRANULE_ROWS) {
        let chunk_end = (chunk_start + GRANULE_ROWS).min(values.len());
        let vals = &values[chunk_start..chunk_end];
        let valids = valid.map(|v| &v[chunk_start..chunk_end]);

        granule_buf.clear();
        let mut null_count = 0u32;
        let mut min_v = f64::INFINITY;
        let mut max_v = f64::NEG_INFINITY;
        let mut sum_v = 0.0f64;
        let mut has_non_null = false;

        if let Some(vs) = valids {
            let chunk_has_nulls = vs.iter().any(|&b| !b);
            if chunk_has_nulls {
                any_nulls = true;
                granule_buf.push(1);
                pack_bitmap(vs, &mut granule_buf);
            } else {
                granule_buf.push(0);
            }
            for (&v, &ok) in vals.iter().zip(vs.iter()) {
                if !ok {
                    null_count += 1;
                } else {
                    sum_v += v;
                    if !has_non_null {
                        min_v = v;
                        max_v = v;
                        has_non_null = true;
                    } else {
                        min_v = pg_f64_min(min_v, v);
                        max_v = pg_f64_max(max_v, v);
                    }
                }
                granule_buf.extend_from_slice(&v.to_le_bytes());
            }
        } else {
            granule_buf.push(0);
            for &v in vals {
                sum_v += v;
                if !has_non_null {
                    min_v = v;
                    max_v = v;
                    has_non_null = true;
                } else {
                    min_v = pg_f64_min(min_v, v);
                    max_v = pg_f64_max(max_v, v);
                }
                granule_buf.extend_from_slice(&v.to_le_bytes());
            }
        }

        packer.push_granule(&granule_buf)?;
        let mut sum_raw = [0u8; 16];
        sum_raw[0..8].copy_from_slice(&sum_v.to_le_bytes());
        FixedZoneMap {
            null_count,
            min_raw: if has_non_null { min_v } else { 0.0 }.to_le_bytes(),
            max_raw: if has_non_null { max_v } else { 0.0 }.to_le_bytes(),
            sum_raw,
        }
        .write_to(&mut mm_buf);
        granule_count += 1;
    }

    let data_bytes = finish_with_mm(dir, col_idx, packer, &mm_buf)?;
    Ok(WrittenColumn {
        encoding: ColEncoding::Plain,
        codec,
        has_nulls: any_nulls,
        data_bytes,
        granule_count,
    })
}

/// Write a UTF-8 string column given a random-access getter `get(row) -> Option<&str>`.
/// Automatically selects `DictU16` when unique non-null strings <= 65,535 and dictionary
/// encoding saves space (or `Plain` otherwise).
pub(crate) fn write_utf8_column<'a>(
    dir: &Path,
    col_idx: usize,
    row_count: usize,
    get: impl Fn(usize) -> Option<&'a str>,
    codec: CompressionCodec,
) -> Result<WrittenColumn, String> {
    write_utf8_column_typed(dir, col_idx, row_count, get, codec, false)
}

/// Write a UTF-8 string column with optional `bpchar` (`char(N)`) zone-map trimming.
/// Stored `.bin`/`.dict`/`.bf` bytes preserve trailing padding verbatim while `.mm`
/// zone maps store trimmed bounds so blank-insensitive predicates never false-prune.
pub(crate) fn write_utf8_column_typed<'a>(
    dir: &Path,
    col_idx: usize,
    row_count: usize,
    get: impl Fn(usize) -> Option<&'a str>,
    codec: CompressionCodec,
    is_bpchar: bool,
) -> Result<WrittenColumn, String> {
    // Quick dictionary eligibility check on up to all rows (bails out as soon as NDV > 65,535).
    const MAX_DICT: usize = 65_535;
    let mut dict_map: AHashMap<&'a str, u16> = AHashMap::new();
    let mut dict_vals: Vec<&'a str> = Vec::new();
    let mut total_str_bytes: usize = 0;
    let mut dict_bytes: usize = 0;
    let mut use_dict = row_count > 0;

    if use_dict {
        for r in 0..row_count {
            if let Some(s) = get(r) {
                total_str_bytes += s.len();
                if !dict_map.contains_key(s) {
                    if dict_vals.len() >= MAX_DICT {
                        use_dict = false;
                        break;
                    }
                    let code = dict_vals.len() as u16;
                    dict_map.insert(s, code);
                    dict_vals.push(s);
                    dict_bytes += s.len() + 4;
                }
            }
        }
        // Only use dictionary if it is materially smaller than plain encoding (or very low NDV).
        if use_dict && (dict_bytes + row_count * 2 >= total_str_bytes + row_count * 4) {
            use_dict = false;
        }
    }

    // Sample average string length on up to 16,384 evenly spaced rows:
    // - Wide plain string columns (avg_len >= 16 bytes, e.g. URL/Referer/Title) emit a
    //   compact `col_<n>.lbin` + `.lmrk` length subcolumn (like ClickHouse String.size0) so
    //   `AVG(length(col))` / `col <> ''` queries avoid reading the heavy string payload.
    // - All UTF-8 columns use LZ4 + varint string lengths (4-5x faster decode than Zstd while
    //   varint lengths eliminate 4B/row u32 offset bloat!).
    let emit_len_subcol = if !use_dict && row_count > 0 {
        let step = (row_count / 16_384).max(1);
        let mut sampled = 0usize;
        let mut sample_bytes = 0usize;
        let mut r = 0usize;
        while r < row_count {
            sampled += 1;
            if let Some(s) = get(r) {
                sample_bytes += s.len();
            }
            r += step;
        }
        sample_bytes >= sampled * 16
    } else {
        false
    };

    let effective_codec = if use_dict || !emit_len_subcol {
        CompressionCodec::Lz4
    } else {
        codec
    };
    let mut packer =
        BlockPacker::create_with_opts(dir, col_idx, effective_codec, 1, TARGET_BLOCK_BYTES)?;
    let mut len_packer = if emit_len_subcol {
        let lbin_path = dir.join(col_lbin_name(col_idx));
        Some(BlockPacker::create_path(
            &lbin_path,
            CompressionCodec::Zstd,
            1,
            TARGET_BLOCK_BYTES,
        )?)
    } else {
        None
    };
    let mut mm_buf = Vec::new();
    let mut granule_buf = Vec::with_capacity(64 * 1024);
    let mut len_granule_buf = Vec::with_capacity(GRANULE_ROWS * 2 + 16);
    let mut valid_buf = Vec::with_capacity(GRANULE_ROWS);
    let mut any_nulls = false;
    let mut granule_count = 0u32;

    if use_dict {
        for chunk_start in (0..row_count).step_by(GRANULE_ROWS) {
            let chunk_end = (chunk_start + GRANULE_ROWS).min(row_count);
            granule_buf.clear();
            valid_buf.clear();
            let mut null_count = 0u32;
            let mut has_empty = false;
            let mut min_ne: Option<&[u8]> = None;
            let mut max_s: Option<&[u8]> = None;

            for r in chunk_start..chunk_end {
                match get(r) {
                    Some(s) => {
                        valid_buf.push(true);
                        let b = s.as_bytes();
                        let zm_b = if is_bpchar { trim_bpchar_bytes(b) } else { b };
                        if zm_b.is_empty() {
                            has_empty = true;
                        } else {
                            min_ne = Some(match min_ne {
                                Some(cur) if cur <= zm_b => cur,
                                _ => zm_b,
                            });
                        }
                        max_s = Some(match max_s {
                            Some(cur) if cur >= zm_b => cur,
                            _ => zm_b,
                        });
                    }
                    None => {
                        valid_buf.push(false);
                        null_count += 1;
                    }
                }
            }

            if null_count > 0 {
                any_nulls = true;
                granule_buf.push(1);
                pack_bitmap(&valid_buf, &mut granule_buf);
            } else {
                granule_buf.push(0);
            }
            for r in chunk_start..chunk_end {
                let code = match get(r) {
                    Some(s) => dict_map[s],
                    None => 0u16,
                };
                granule_buf.extend_from_slice(&code.to_le_bytes());
            }

            packer.push_granule(&granule_buf)?;
            StringZoneMap::from_min_max_with_empty(null_count, has_empty, min_ne, max_s)
                .write_to(&mut mm_buf);
            granule_count += 1;
        }

        // Write col_<n>.dict (Zstd-1 compressed).
        let mut dict_raw = Vec::with_capacity(4 + (dict_vals.len() + 1) * 4 + dict_bytes);
        dict_raw.extend_from_slice(&(dict_vals.len() as u32).to_le_bytes());
        let mut off = 0u32;
        dict_raw.extend_from_slice(&off.to_le_bytes());
        for s in &dict_vals {
            off = off
                .checked_add(s.len() as u32)
                .ok_or_else(|| "dictionary byte length overflow".to_string())?;
            dict_raw.extend_from_slice(&off.to_le_bytes());
        }
        for s in &dict_vals {
            dict_raw.extend_from_slice(s.as_bytes());
        }
        let dict_compressed = compress_block(CompressionCodec::Zstd, &dict_raw)?;
        let dict_path = dir.join(col_dict_name(col_idx));
        let mut dict_file =
            File::create(&dict_path).map_err(|e| format!("create {}: {e}", dict_path.display()))?;
        dict_file
            .write_all(&(dict_raw.len() as u32).to_le_bytes())
            .map_err(|e| format!("write dict len: {e}"))?;
        dict_file
            .write_all(&dict_compressed)
            .map_err(|e| format!("write dict payload: {e}"))?;
        fsync_file(&dict_file)?;

        let data_bytes =
            finish_with_mm(dir, col_idx, packer, &mm_buf)? + 4 + dict_compressed.len() as u64;
        return Ok(WrittenColumn {
            encoding: ColEncoding::DictU16,
            codec: CompressionCodec::Lz4,
            has_nulls: any_nulls,
            data_bytes,
            granule_count,
        });
    }

    // Plain UTF-8 encoding: [null_flag, optional bitmap, varint_lens, bytes]
    let mut offsets_buf: Vec<u32> = Vec::with_capacity(GRANULE_ROWS + 1);
    let mut bytes_buf: Vec<u8> = Vec::with_capacity(64 * 1024);
    let mut bf_buf: Vec<u8> = if emit_len_subcol {
        Vec::with_capacity(row_count.div_ceil(GRANULE_ROWS) * BLOOM_BYTES_PER_GRANULE)
    } else {
        Vec::new()
    };

    for chunk_start in (0..row_count).step_by(GRANULE_ROWS) {
        let chunk_end = (chunk_start + GRANULE_ROWS).min(row_count);
        granule_buf.clear();
        valid_buf.clear();
        offsets_buf.clear();
        bytes_buf.clear();

        let mut null_count = 0u32;
        let mut has_empty = false;
        let mut min_ne: Option<&[u8]> = None;
        let mut max_s: Option<&[u8]> = None;
        let mut max_str_len = 0usize;
        let mut bf_granule = [0u8; BLOOM_BYTES_PER_GRANULE];
        offsets_buf.push(0);

        for r in chunk_start..chunk_end {
            match get(r) {
                Some(s) => {
                    valid_buf.push(true);
                    let b = s.as_bytes();
                    let zm_b = if is_bpchar { trim_bpchar_bytes(b) } else { b };
                    if !b.is_empty() {
                        if b.len() > max_str_len {
                            max_str_len = b.len();
                        }
                        if emit_len_subcol {
                            crate::format_v2::index::trigram_bloom_insert(&mut bf_granule, b);
                        }
                    }
                    if zm_b.is_empty() {
                        has_empty = true;
                    } else {
                        min_ne = Some(match min_ne {
                            Some(cur) if cur <= zm_b => cur,
                            _ => zm_b,
                        });
                    }
                    max_s = Some(match max_s {
                        Some(cur) if cur >= zm_b => cur,
                        _ => zm_b,
                    });
                    bytes_buf.extend_from_slice(b);
                    offsets_buf.push(bytes_buf.len() as u32);
                }
                None => {
                    valid_buf.push(false);
                    null_count += 1;
                    offsets_buf.push(bytes_buf.len() as u32);
                }
            }
        }
        if emit_len_subcol {
            bf_buf.extend_from_slice(&bf_granule);
        }

        // Flags byte: bit 0 = has_nulls, bit 1 = varint string lengths (1B for < 128B strings).
        if null_count > 0 {
            any_nulls = true;
            granule_buf.push(1 | 2);
            pack_bitmap(&valid_buf, &mut granule_buf);
        } else {
            granule_buf.push(2);
        }
        let n_rows = chunk_end - chunk_start;
        for i in 0..n_rows {
            let mut len = offsets_buf[i + 1] - offsets_buf[i];
            while len >= 0x80 {
                granule_buf.push((len as u8) | 0x80);
                len >>= 7;
            }
            granule_buf.push(len as u8);
        }
        granule_buf.extend_from_slice(&bytes_buf);

        packer.push_granule(&granule_buf)?;
        if let Some(lp) = len_packer.as_mut() {
            len_granule_buf.clear();
            let all_ascii = bytes_buf.is_ascii();
            let is_u32 = max_str_len > u16::MAX as usize;
            let flags: u8 =
                u8::from(null_count > 0) | (u8::from(all_ascii) << 1) | (u8::from(is_u32) << 2);
            len_granule_buf.push(flags);
            if null_count > 0 {
                pack_bitmap(&valid_buf, &mut len_granule_buf);
            }
            let n_rows = chunk_end - chunk_start;
            if is_u32 {
                for i in 0..n_rows {
                    let s = offsets_buf[i] as usize;
                    let e = offsets_buf[i + 1] as usize;
                    let clen = if all_ascii {
                        (e - s) as u32
                    } else {
                        bytes_buf[s..e]
                            .iter()
                            .filter(|&&x| (x & 0xC0) != 0x80)
                            .count() as u32
                    };
                    len_granule_buf.extend_from_slice(&clen.to_le_bytes());
                }
            } else {
                for i in 0..n_rows {
                    let s = offsets_buf[i] as usize;
                    let e = offsets_buf[i + 1] as usize;
                    let clen = if all_ascii {
                        (e - s) as u16
                    } else {
                        bytes_buf[s..e]
                            .iter()
                            .filter(|&&x| (x & 0xC0) != 0x80)
                            .count() as u16
                    };
                    len_granule_buf.extend_from_slice(&clen.to_le_bytes());
                }
            }
            lp.push_granule(&len_granule_buf)?;
        }
        StringZoneMap::from_min_max_with_empty(null_count, has_empty, min_ne, max_s)
            .write_to(&mut mm_buf);
        granule_count += 1;
    }

    let mut data_bytes = finish_with_mm(dir, col_idx, packer, &mm_buf)?;
    if let Some(lp) = len_packer {
        let lmrk_path = dir.join(col_lmrk_name(col_idx));
        data_bytes += lp.finish_path(&lmrk_path)?;
    }
    if !bf_buf.is_empty() {
        let bf_compressed = compress_block(CompressionCodec::Zstd, &bf_buf)?;
        let bf_path = dir.join(col_bf_name(col_idx));
        let mut bf_file =
            File::create(&bf_path).map_err(|e| format!("create {}: {e}", bf_path.display()))?;
        bf_file
            .write_all(&(bf_buf.len() as u32).to_le_bytes())
            .map_err(|e| format!("write bf len: {e}"))?;
        bf_file
            .write_all(&bf_compressed)
            .map_err(|e| format!("write bf payload: {e}"))?;
        fsync_file(&bf_file)?;
        data_bytes += 4 + bf_compressed.len() as u64;
    }
    Ok(WrittenColumn {
        encoding: ColEncoding::Plain,
        codec: effective_codec,
        has_nulls: any_nulls,
        data_bytes,
        granule_count,
    })
}

fn finish_with_mm(
    dir: &Path,
    col_idx: usize,
    packer: BlockPacker,
    mm_buf: &[u8],
) -> Result<u64, String> {
    let bin_mrk_bytes = packer.finish(dir, col_idx)?;
    let mm_path = dir.join(col_mm_name(col_idx));
    let mut mm_file =
        File::create(&mm_path).map_err(|e| format!("create {}: {e}", mm_path.display()))?;
    mm_file
        .write_all(mm_buf)
        .map_err(|e| format!("write {}: {e}", mm_path.display()))?;
    fsync_file(&mm_file)?;
    Ok(bin_mrk_bytes + mm_buf.len() as u64)
}

/// Write `primary.idx`, `part.meta`, and `fsync` the part directory.
pub(crate) fn finalize_part_dir(
    dir: &Path,
    row_count: u64,
    sort_keys: Vec<usize>,
    columns: Vec<ColumnMeta>,
    primary_index: Option<&PrimaryKeyIndex>,
) -> Result<u64, String> {
    let granule_count = if row_count == 0 {
        0
    } else {
        (row_count as usize).div_ceil(GRANULE_ROWS) as u32
    };
    let meta = PartMeta {
        version: FORMAT_VERSION,
        row_count,
        granule_rows: GRANULE_ROWS as u32,
        granule_count,
        sort_keys,
        columns,
    };

    let mut total_bytes: u64 = meta.columns.iter().map(|c| c.data_bytes).sum();

    if let Some(idx) = primary_index {
        let idx_bytes = idx.encode();
        let idx_path = dir.join("primary.idx");
        let mut f =
            File::create(&idx_path).map_err(|e| format!("create {}: {e}", idx_path.display()))?;
        f.write_all(&idx_bytes)
            .map_err(|e| format!("write {}: {e}", idx_path.display()))?;
        fsync_file(&f)?;
        total_bytes += idx_bytes.len() as u64;
    }

    let meta_bytes = meta.encode()?;
    let meta_path = dir.join("part.meta");
    let mut f =
        File::create(&meta_path).map_err(|e| format!("create {}: {e}", meta_path.display()))?;
    f.write_all(&meta_bytes)
        .map_err(|e| format!("write {}: {e}", meta_path.display()))?;
    fsync_file(&f)?;
    total_bytes += meta_bytes.len() as u64;

    fsync_dir(dir)?;
    Ok(total_bytes)
}

#[inline]
fn is_transient_rmdir_race(err: &std::io::Error) -> bool {
    matches!(
        err.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::InvalidInput
    )
}

/// Atomically publish a staged part directory `tmp_dir` to `final_dir` and fsync the parent.
pub(crate) fn publish_part_dir(tmp_dir: &Path, final_dir: &Path) -> Result<(), String> {
    for attempt in 0..4 {
        if let Some(parent) = final_dir.parent() {
            match fs::create_dir_all(parent) {
                Ok(()) => {}
                Err(e) if attempt < 3 && is_transient_rmdir_race(&e) => continue,
                Err(e) => return Err(format!("create parent dir {}: {e}", parent.display())),
            }
        }
        match fs::rename(tmp_dir, final_dir) {
            Ok(()) => break,
            Err(e) if attempt < 3 && is_transient_rmdir_race(&e) && tmp_dir.exists() => continue,
            Err(e) => {
                return Err(format!(
                    "rename part dir {} -> {}: {e}",
                    tmp_dir.display(),
                    final_dir.display()
                ));
            }
        }
    }
    if let Some(parent) = final_dir.parent() {
        fsync_dir(parent)?;
    }
    Ok(())
}
