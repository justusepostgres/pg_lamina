//! Streaming per-column and per-part writer for Format v2 (`8,192`-row granules).
//!
//! Each column can be written completely independently (enabling 16-thread column-parallel
//! ingest in `ingest_v2`), producing `col_<n>.bin`, `col_<n>.mrk`, `col_<n>.mm`, and
//! optional `col_<n>.dict` / `.tidx` / `.idict` / `.hgrn` / `.dups` / `.nemp` / `.lbin` / `.lmrk` /
//! `.lmm`, all `fsync`ed before atomic part commit. `finalize_part_dir` then packs the small
//! metadata files into `part.bundle`.
//!
//! Work inside one column is parallel too (a single large part has few columns in flight
//! at a time): dictionaries are built from per-thread hash maps merged by one parallel
//! sort, per-code statistics split the code space across threads, and compressed blocks
//! are produced in parallel batches.

use std::{
    cell::RefCell,
    fs::{self, File},
    hash::Hash,
    io::{BufWriter, Write},
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering as AtomOrd},
        Condvar, Mutex,
    },
};

use ahash::{AHashMap, AHashSet};

use crate::format_v2::{
    code_stats::{self, compute_code_stats, ingest_threads, CodeStats},
    col_bf_name, col_bin_name, col_dict_name, col_dups_name, col_hgrn_name, col_idict_name,
    col_lbin_name, col_lmm_name, col_lmrk_name, col_mm_name, col_mrk_name, col_nemp_name,
    col_tidx_name, compress_block,
    index::{pg_f64_max, pg_f64_min, FixedZoneMap, LenZoneMap, PrimaryKeyIndex, StringZoneMap},
    non_empty::NonEmptyBuilder,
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

/// Uncompressed blocks buffered before one parallel compression round.
const PAR_BATCH_BLOCKS: usize = 32;

thread_local! {
    /// Reused Zstd compression context per thread (level, context).
    static TLS_ZSTD_COMP: RefCell<Option<(i32, zstd::bulk::Compressor<'static>)>> =
        const { RefCell::new(None) };
}

/// Compress one block with `codec`, reusing this thread's Zstd context.
fn compress_with(codec: CompressionCodec, level: i32, raw: &[u8]) -> Result<Vec<u8>, String> {
    match codec {
        CompressionCodec::Lz4 => Ok(lz4_flex::block::compress(raw)),
        CompressionCodec::Zstd => TLS_ZSTD_COMP.with(|cell| {
            let mut slot = cell.borrow_mut();
            if slot.as_ref().is_none_or(|(l, _)| *l != level) {
                let c = zstd::bulk::Compressor::new(level)
                    .map_err(|e| format!("create zstd compressor: {e}"))?;
                *slot = Some((level, c));
            }
            slot.as_mut()
                .unwrap()
                .1
                .compress(raw)
                .map_err(|e| format!("zstd compress failed: {e}"))
        }),
    }
}

/// One uncompressed block waiting for compression.
struct PendingBlock {
    raw: Vec<u8>,
    /// `(offset_in_block, granule_len)` of its granules.
    granules: Vec<(u32, u32)>,
}

/// Low-level block-packing writer for `col_<n>.bin` + `col_<n>.mrk`. Full blocks are
/// buffered and compressed [`PAR_BATCH_BLOCKS`] at a time in parallel, then written in
/// order.
struct BlockPacker {
    codec: CompressionCodec,
    zstd_level: i32,
    target_block_bytes: usize,
    bin_file: BufWriter<File>,
    bin_offset: u64,
    mrk_buf: Vec<u8>,
    pending_raw: Vec<u8>,
    /// `(offset_in_block, granule_len)` for granules currently buffered in `pending_raw`.
    pending_granules: Vec<(u32, u32)>,
    batch: Vec<PendingBlock>,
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
        Ok(Self {
            codec,
            zstd_level,
            target_block_bytes,
            bin_file: BufWriter::with_capacity(256 * 1024, file),
            bin_offset: 0,
            mrk_buf: Vec::new(),
            pending_raw: Vec::with_capacity(target_block_bytes * 2),
            pending_granules: Vec::with_capacity(16),
            batch: Vec::new(),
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

    /// Close the current block and queue it for compression.
    fn flush_block(&mut self) -> Result<(), String> {
        if self.pending_granules.is_empty() {
            return Ok(());
        }
        let cap = self.target_block_bytes * 2;
        self.batch.push(PendingBlock {
            raw: std::mem::replace(&mut self.pending_raw, Vec::with_capacity(cap)),
            granules: std::mem::take(&mut self.pending_granules),
        });
        if self.batch.len() >= PAR_BATCH_BLOCKS {
            self.drain_batch()?;
        }
        Ok(())
    }

    /// Compress every queued block (in parallel when there are several) and append them to
    /// the `.bin` file in order, recording their marks.
    fn drain_batch(&mut self) -> Result<(), String> {
        use rayon::prelude::*;
        if self.batch.is_empty() {
            return Ok(());
        }
        let (codec, level) = (self.codec, self.zstd_level);
        let compressed: Vec<Vec<u8>> = if self.batch.len() == 1 {
            vec![compress_with(codec, level, &self.batch[0].raw)?]
        } else {
            self.batch
                .par_iter()
                .map(|b| compress_with(codec, level, &b.raw))
                .collect::<Result<_, _>>()?
        };
        for (block, comp) in self.batch.drain(..).zip(compressed) {
            let uncompressed_len = block.raw.len() as u32;
            let compressed_len = comp.len() as u32;
            let block_offset = self.bin_offset;
            self.bin_file
                .write_all(&comp)
                .map_err(|e| format!("write .bin block: {e}"))?;
            self.bin_offset += comp.len() as u64;
            for (offset_in_block, granule_len) in block.granules {
                MarkEntry {
                    block_offset,
                    compressed_len,
                    uncompressed_len,
                    offset_in_block,
                    granule_len,
                }
                .write_to(&mut self.mrk_buf);
            }
        }
        Ok(())
    }

    fn finish(self, dir: &Path, col_idx: usize) -> Result<u64, String> {
        let mrk_path = dir.join(col_mrk_name(col_idx));
        self.finish_path(&mrk_path)
    }

    fn finish_path(mut self, mrk_path: &Path) -> Result<u64, String> {
        self.flush_block()?;
        self.drain_batch()?;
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
        false,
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
        false,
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
    write_wide_i64_column(dir, col_idx, values, valid, codec, false)
}

/// [`write_i64_column`] for `TsMicro` timestamps: near-monotonic timestamps keep
/// delta-varint frame of reference over an integer dictionary when that is smaller.
pub(crate) fn write_ts_micro_column(
    dir: &Path,
    col_idx: usize,
    values: &[i64],
    valid: Option<&[bool]>,
    codec: CompressionCodec,
) -> Result<WrittenColumn, String> {
    write_wide_i64_column(dir, col_idx, values, valid, codec, true)
}

fn write_wide_i64_column(
    dir: &Path,
    col_idx: usize,
    values: &[i64],
    valid: Option<&[bool]>,
    codec: CompressionCodec,
    is_timestamp: bool,
) -> Result<WrittenColumn, String> {
    write_int_column_impl(
        dir,
        col_idx,
        values,
        valid,
        codec,
        is_timestamp,
        |v| *v,
        |v, buf| buf.extend_from_slice(&v.to_le_bytes()),
    )
}

/// Per-granule frame-of-reference plan: `value = base + delta * scale`, `delta` in `width` bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ForPlan {
    base: i64,
    scale: u64,
    width: u8,
    /// Store ZigZag varints of adjacent scaled deltas instead of fixed `width` bytes
    /// ([`FOR_FLAG_DELTA_VARINT`]).
    delta_varint: bool,
}

/// Granule flag (bit 1 of the flags byte): the payload is `rows` ZigZag varints of
/// adjacent scaled-offset deltas instead of `rows * width` fixed-width offsets.
pub(crate) const FOR_FLAG_DELTA_VARINT: u8 = 1 << 1;

#[inline]
fn zigzag(d: i64) -> u64 {
    ((d << 1) ^ (d >> 63)) as u64
}

/// Scaled offset of row `i` (`(v - base) / scale` as wrapping `u64`), or `prev` for a null
/// row so the delta stream does not jump.
#[inline]
fn scaled_offset(plan: &ForPlan, v: i64, is_null: bool, prev: u64) -> u64 {
    if is_null {
        prev
    } else {
        (v.wrapping_sub(plan.base) as u64) / plan.scale
    }
}

/// Bytes of the delta-varint payload for one granule. Deltas are taken mod 2^64 and
/// reinterpreted as `i64`, so every offset sequence round-trips exactly.
fn delta_varint_bytes(plan: &ForPlan, vals: &[i64], valid: Option<&[bool]>) -> usize {
    let mut prev = 0u64;
    let mut total = 0usize;
    for (i, &v) in vals.iter().enumerate() {
        let s = scaled_offset(plan, v, valid.is_some_and(|vs| !vs[i]), prev);
        total += crate::format_v2::varint_len(zigzag(s.wrapping_sub(prev) as i64));
        prev = s;
    }
    total
}

/// Delta-varint must shrink the fixed-width payload to at most this percentage: varint
/// bytes compress worse under Zstd than fixed-width offsets, so only a large raw win
/// (sorted timestamps, near-monotonic counters) survives compression. Measured on
/// ClickBench parts: 65% captures the full timestamp win (-50%) without regressing any
/// other column; 35% loses most of it.
const DELTA_VARINT_MAX_PERCENT: usize = 65;

/// Switch `plan` to delta-varint when that is a clear win (see
/// [`DELTA_VARINT_MAX_PERCENT`]). Returns the payload bytes of the chosen layout.
fn choose_delta_varint(plan: &mut ForPlan, vals: &[i64], valid: Option<&[bool]>) -> usize {
    let fixed = vals.len() * plan.width as usize;
    if plan.width == 0 || fixed == 0 {
        return fixed;
    }
    let dv = delta_varint_bytes(plan, vals, valid);
    plan.delta_varint = dv * 100 <= fixed * DELTA_VARINT_MAX_PERCENT;
    if plan.delta_varint {
        dv
    } else {
        fixed
    }
}

/// Binary GCD on `u64` (`gcd(0, x) == x`).
fn gcd_u64(mut a: u64, mut b: u64) -> u64 {
    if a == 0 {
        return b;
    }
    if b == 0 {
        return a;
    }
    let shift = (a | b).trailing_zeros();
    a >>= a.trailing_zeros();
    loop {
        b >>= b.trailing_zeros();
        if a > b {
            std::mem::swap(&mut a, &mut b);
        }
        b -= a;
        if b == 0 {
            return a << shift;
        }
    }
}

/// Smallest byte width in `{0, 1, 2, 4, 8}` that holds `max_delta`.
fn for_width(max_delta: u64) -> u8 {
    match max_delta {
        0 => 0,
        1..=0xFF => 1,
        0x100..=0xFFFF => 2,
        0x1_0000..=0xFFFF_FFFF => 4,
        _ => 8,
    }
}

/// Plan the frame of reference for one granule's non-null values (`min..=max`).
/// `scale` is the GCD of all `v - min`, so timestamps stored as whole seconds in
/// microseconds (`* 1_000_000`) shrink to small dense deltas. Overflow-safe for the full
/// `i64` range: differences are taken as wrapping `u64`.
fn plan_for_granule(vals: &[i64], valid: Option<&[bool]>, min_v: i64, max_v: i64) -> ForPlan {
    let span = max_v.wrapping_sub(min_v) as u64;
    if span == 0 {
        return ForPlan {
            base: min_v,
            scale: 1,
            width: 0,
            delta_varint: false,
        };
    }
    let mut g = 0u64;
    for (i, &v) in vals.iter().enumerate() {
        if valid.is_some_and(|vs| !vs[i]) {
            continue;
        }
        let d = v.wrapping_sub(min_v) as u64;
        if g == 0 || !d.is_multiple_of(g) {
            g = gcd_u64(g, d);
            if g == 1 {
                break;
            }
        }
    }
    let scale = g.max(1);
    ForPlan {
        base: min_v,
        scale,
        width: for_width(span / scale),
        delta_varint: false,
    }
}

/// Frame-of-reference header bytes after the flags byte: `rows u32 | width u8 | scale u64 |
/// base i64`.
pub(crate) const FOR_HEADER_BYTES: usize = 4 + 1 + 8 + 8;

/// Append one frame-of-reference granule (layout documented on
/// [`crate::format_v2::raw::decode_for_granule`]).
fn encode_for_granule(
    plan: ForPlan,
    vals: &[i64],
    valid: Option<&[bool]>,
    has_nulls: bool,
    out: &mut Vec<u8>,
) {
    let delta_varint = plan.delta_varint && plan.width > 0;
    out.push(
        u8::from(has_nulls)
            | if delta_varint {
                FOR_FLAG_DELTA_VARINT
            } else {
                0
            },
    );
    out.extend_from_slice(&(vals.len() as u32).to_le_bytes());
    out.push(plan.width);
    out.extend_from_slice(&plan.scale.to_le_bytes());
    out.extend_from_slice(&plan.base.to_le_bytes());
    if has_nulls {
        pack_bitmap(valid.expect("null bitmap for granule with nulls"), out);
    }
    let width = plan.width as usize;
    if width == 0 {
        return;
    }
    if delta_varint {
        let mut prev = 0u64;
        for (i, &v) in vals.iter().enumerate() {
            let s = scaled_offset(&plan, v, valid.is_some_and(|vs| !vs[i]), prev);
            crate::format_v2::put_varint(out, zigzag(s.wrapping_sub(prev) as i64));
            prev = s;
        }
        return;
    }
    for (i, &v) in vals.iter().enumerate() {
        // Null slots hold `base` (delta 0) so they never widen the frame.
        let delta = if valid.is_some_and(|vs| !vs[i]) {
            0
        } else {
            (v.wrapping_sub(plan.base) as u64) / plan.scale
        };
        out.extend_from_slice(&delta.to_le_bytes()[..width]);
    }
}

/// Integer columns shorter than this never get an integer dictionary.
const INT_DICT_MIN_ROWS: usize = 1024;

/// Pick `IntDictU16` / `IntDictU32` for a column of `rows` values with `ndv` distinct
/// non-NULL values, or `None` to keep plain / frame-of-reference.
///
/// Only 4- and 8-byte columns qualify: 2-byte columns stay on frame of reference, which
/// with Zstd-1 is smaller than `u16` codes and loads faster. The dictionary must be
/// repetitive (`ndv * DICT_MIN_REPEAT <= rows`) or smaller than the plain payload; dense
/// sorted codes plus per-code counts and granule spans then make grouping, distinct counts
/// and top-K far cheaper, even when the values are locally sorted (most granules
/// delta-coded). Delta-varint frame of reference still wins when most granules use it, it
/// is smaller than the dictionary's raw codes, and the column is a timestamp
/// (`is_timestamp`, near-monotonic data where a dictionary only adds bytes) or not
/// repetitive.
fn choose_int_dict(
    ndv: usize,
    rows: usize,
    native_width: usize,
    is_timestamp: bool,
    delta_majority: bool,
    for_est_bytes: usize,
) -> Option<ColEncoding> {
    if ndv == 0 || native_width < 4 {
        return None;
    }
    let (encoding, width) = if ndv <= u16::MAX as usize {
        (ColEncoding::IntDictU16, 2)
    } else {
        (ColEncoding::IntDictU32, 4)
    };
    let dict_raw = rows * width + ndv * 8;
    let repetitive = ndv * DICT_MIN_REPEAT <= rows;
    if !repetitive && dict_raw >= rows * native_width {
        return None;
    }
    if delta_majority && (is_timestamp || !repetitive) && for_est_bytes < dict_raw {
        return None;
    }
    Some(encoding)
}

#[allow(clippy::too_many_arguments)]
fn write_int_column_impl<T: Copy + Sync>(
    dir: &Path,
    col_idx: usize,
    values: &[T],
    valid: Option<&[bool]>,
    codec: CompressionCodec,
    is_timestamp: bool,
    to_i64: impl Fn(&T) -> i64 + Sync,
    write_le: impl Fn(&T, &mut Vec<u8>),
) -> Result<WrittenColumn, String> {
    let native_width = std::mem::size_of::<T>();

    // Pass 1: zone maps + per-granule frame-of-reference plans (no payload is written yet).
    let mut mm_buf = Vec::new();
    let mut plans: Vec<ForPlan> = Vec::with_capacity(values.len().div_ceil(GRANULE_ROWS));
    let mut granule_i64: Vec<i64> = Vec::with_capacity(GRANULE_ROWS);
    let mut any_nulls = false;
    let mut for_bytes = 0usize;
    // The chosen (fixed or delta-varint) FoR payload bytes and the number of delta-varint
    // granules: inputs of the integer-dictionary choice.
    let mut for_est_bytes = 0usize;
    let mut delta_granules = 0usize;
    for chunk_start in (0..values.len()).step_by(GRANULE_ROWS) {
        let chunk_end = (chunk_start + GRANULE_ROWS).min(values.len());
        let valids = valid.map(|v| &v[chunk_start..chunk_end]);
        granule_i64.clear();
        granule_i64.extend(values[chunk_start..chunk_end].iter().map(&to_i64));

        let mut null_count = 0u32;
        let mut min_v = i64::MAX;
        let mut max_v = i64::MIN;
        let mut sum_v = 0i128;
        for (i, &x) in granule_i64.iter().enumerate() {
            if valids.is_some_and(|vs| !vs[i]) {
                null_count += 1;
                continue;
            }
            sum_v += x as i128;
            min_v = min_v.min(x);
            max_v = max_v.max(x);
        }
        let has_non_null = (null_count as usize) < granule_i64.len();
        if null_count > 0 {
            any_nulls = true;
        }
        let plan = if has_non_null {
            let mut plan = plan_for_granule(&granule_i64, valids, min_v, max_v);
            for_est_bytes += choose_delta_varint(&mut plan, &granule_i64, valids);
            delta_granules += usize::from(plan.delta_varint);
            plan
        } else {
            ForPlan {
                base: 0,
                scale: 1,
                width: 0,
                delta_varint: false,
            }
        };
        let bitmap_bytes = if null_count > 0 {
            granule_i64.len().div_ceil(8)
        } else {
            0
        };
        // Plain-vs-FoR stays decided on fixed-width size (delta-varint only refines FoR).
        for_bytes += 1 + FOR_HEADER_BYTES + bitmap_bytes + granule_i64.len() * plan.width as usize;
        plans.push(plan);
        FixedZoneMap {
            null_count,
            min_raw: if has_non_null { min_v } else { 0 }.to_le_bytes(),
            max_raw: if has_non_null { max_v } else { 0 }.to_le_bytes(),
            sum_raw: sum_v.to_le_bytes(),
        }
        .write_to(&mut mm_buf);
    }

    // Sorted integer dictionary (see `choose_int_dict`); 2-byte columns skip the
    // (full-column) hash pass.
    let mut near_unique = false;
    if values.len() >= INT_DICT_MIN_ROWS && native_width >= 4 {
        let max_entries = max_dict_entries(values.len(), host_ram_bytes());
        let get = |r: usize| valid.is_none_or(|v| v[r]).then(|| to_i64(&values[r]));
        match build_sorted_codes(values.len(), &get, max_entries, false) {
            Some(sc) => {
                let delta_majority = delta_granules * 2 > plans.len();
                if let Some(encoding) = choose_int_dict(
                    sc.vals.len(),
                    values.len(),
                    native_width,
                    is_timestamp,
                    delta_majority,
                    for_est_bytes,
                ) {
                    return write_int_dict_column(dir, col_idx, sc, encoding, &mm_buf, any_nulls);
                }
            }
            None => near_unique = true,
        }
    }

    // Frame of reference only when it saves >= 10% of the raw payload; random 64-bit hashes
    // (UserID, WatchID) stay plain and keep their zero-cost decode.
    let plain_bytes = std::mem::size_of_val(values) + plans.len();
    let use_for = !values.is_empty() && for_bytes * 10 <= plain_bytes * 9;

    let effective_codec = if use_for {
        // FoR deltas are byte-aligned and low-entropy: Zstd-1 shrinks them far below LZ4.
        CompressionCodec::Zstd
    } else if codec == CompressionCodec::Zstd && values.len() >= 1024 {
        // Auto-select LZ4 for high-entropy integer columns (e.g. random 64-bit hashes like
        // UserID / WatchID / ClientIP) where LZ4 is within 5% of Zstd-1 size while decoding
        // 4-5x faster; compressible columns (URLHash, RefererHash) take the smaller Zstd-1.
        let sample_n = values.len().min(GRANULE_ROWS);
        let mut sample_buf = Vec::with_capacity(sample_n * native_width);
        for v in &values[..sample_n] {
            write_le(v, &mut sample_buf);
        }
        let lz4_len = lz4_flex::block::compress(&sample_buf).len();
        let zstd_len = zstd::bulk::compress(&sample_buf, 1)
            .map(|v| v.len())
            .unwrap_or(sample_buf.len());
        if lz4_len * 100 <= zstd_len * 105 {
            CompressionCodec::Lz4
        } else {
            CompressionCodec::Zstd
        }
    } else {
        codec
    };

    // Pass 2: payload.
    let mut packer =
        BlockPacker::create_with_opts(dir, col_idx, effective_codec, 1, TARGET_BLOCK_BYTES)?;
    let mut granule_buf = Vec::with_capacity(GRANULE_ROWS * native_width + 1025);
    for (g, chunk_start) in (0..values.len()).step_by(GRANULE_ROWS).enumerate() {
        let chunk_end = (chunk_start + GRANULE_ROWS).min(values.len());
        let vals = &values[chunk_start..chunk_end];
        let valids = valid.map(|v| &v[chunk_start..chunk_end]);
        let has_nulls = valids.is_some_and(|vs| vs.iter().any(|&b| !b));
        granule_buf.clear();
        if use_for {
            granule_i64.clear();
            granule_i64.extend(vals.iter().map(&to_i64));
            encode_for_granule(plans[g], &granule_i64, valids, has_nulls, &mut granule_buf);
        } else {
            granule_buf.push(u8::from(has_nulls));
            if has_nulls {
                pack_bitmap(valids.unwrap(), &mut granule_buf);
            }
            for v in vals {
                write_le(v, &mut granule_buf);
            }
        }
        packer.push_granule(&granule_buf)?;
    }

    let mut data_bytes = finish_with_mm(dir, col_idx, packer, &mm_buf)?;
    // Near-unique wide columns: record the few repeated values (`.dups`).
    if near_unique && native_width >= 4 {
        if let Some(d) = crate::format_v2::dup_index::build_dup_index(
            values.len(),
            |r| to_i64(&values[r]),
            valid,
        )? {
            data_bytes += write_synced(&dir.join(col_dups_name(col_idx)), &d.encode()?)?;
        }
    }
    Ok(WrittenColumn {
        encoding: if use_for {
            ColEncoding::FrameOfRef
        } else {
            ColEncoding::Plain
        },
        codec: effective_codec,
        has_nulls: any_nulls,
        data_bytes,
        granule_count: plans.len() as u32,
    })
}

/// Write an `IntDictU16` / `IntDictU32` column: per-row codes in `.bin`, the exact zone
/// maps `mm_buf` of the real values, the sorted `.idict` and (when any code qualifies)
/// `.hgrn`.
fn write_int_dict_column(
    dir: &Path,
    col_idx: usize,
    sc: SortedCodes<i64>,
    encoding: ColEncoding,
    mm_buf: &[u8],
    any_nulls: bool,
) -> Result<WrittenColumn, String> {
    let width = encoding
        .int_dict_width()
        .ok_or("not an integer dictionary encoding")?;
    // Zstd-1 for both code widths: sorted / clustered codes compress far below LZ4, and
    // the block cache makes repeat reads free.
    let codec = CompressionCodec::Zstd;
    let rows = sc.row_codes.len();
    let valid = sc.valid.as_deref();
    let mut packer = BlockPacker::create_with_opts(dir, col_idx, codec, 1, TARGET_BLOCK_BYTES)?;
    let mut granule_buf = Vec::with_capacity(GRANULE_ROWS * width + 1025);
    let mut granule_count = 0u32;
    for chunk_start in (0..rows).step_by(GRANULE_ROWS) {
        let chunk_end = (chunk_start + GRANULE_ROWS).min(rows);
        let valids = valid.map(|v| &v[chunk_start..chunk_end]);
        let has_nulls = valids.is_some_and(|vs| vs.iter().any(|&b| !b));
        granule_buf.clear();
        granule_buf.push(u8::from(has_nulls));
        if has_nulls {
            pack_bitmap(valids.unwrap(), &mut granule_buf);
        }
        let codes = &sc.row_codes[chunk_start..chunk_end];
        if width == 2 {
            codes
                .iter()
                .for_each(|&c| granule_buf.extend_from_slice(&(c as u16).to_le_bytes()));
        } else {
            codes
                .iter()
                .for_each(|&c| granule_buf.extend_from_slice(&c.to_le_bytes()));
        }
        packer.push_granule(&granule_buf)?;
        granule_count += 1;
    }
    let mut data_bytes = finish_with_mm(dir, col_idx, packer, mm_buf)?;
    let stats = compute_code_stats(&sc.row_codes, valid, sc.vals.len());
    let image = crate::format_v2::int_dict::encode_int_dict(&sc.vals, &stats, granule_count)?;
    data_bytes += write_synced(&dir.join(col_idict_name(col_idx)), &image)?;
    drop(image);
    if let Some(h) = code_stats::encode_heavy_granules(&sc.row_codes, valid, &stats)? {
        data_bytes += write_synced(&dir.join(col_hgrn_name(col_idx)), &h)?;
    }
    Ok(WrittenColumn {
        encoding,
        codec,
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

/// `.lbin` granule flag: bit 3 marks granules that carry byte lengths (`octet_length`).
/// When `all_ascii` (bit 1) is set the single length array serves both char and byte
/// lengths; otherwise the char-length array is followed by a byte-length array.
pub(crate) const LBIN_HAS_BYTE_LENS: u8 = 1 << 3;

/// Writer for the `col_<n>.lbin` + `.lmrk` per-row length subcolumn (like ClickHouse
/// `String.size0`): lets `AVG(length(col))`, `AVG(octet_length(col))` and `col <> ''`
/// skip the heavy string payload (and, for dictionary columns, the dictionary). Also writes
/// one [`LenZoneMap`] per granule (`col_<n>.lmm`), which answers those aggregates for whole
/// granules without reading `.lbin` at all.
struct LenSubcolWriter {
    packer: BlockPacker,
    buf: Vec<u8>,
    lmm_buf: Vec<u8>,
}

impl LenSubcolWriter {
    fn create(dir: &Path, col_idx: usize) -> Result<Self, String> {
        let lbin_path = dir.join(col_lbin_name(col_idx));
        Ok(Self {
            packer: BlockPacker::create_path(
                &lbin_path,
                CompressionCodec::Zstd,
                1,
                TARGET_BLOCK_BYTES,
            )?,
            buf: Vec::with_capacity(GRANULE_ROWS * 4 + 16),
            lmm_buf: Vec::new(),
        })
    }

    /// `char_lens` is ignored when `all_ascii` (char length == byte length). NULL rows carry
    /// length 0.
    fn push_granule(
        &mut self,
        valid: Option<&[bool]>,
        byte_lens: &[u32],
        char_lens: &[u32],
        all_ascii: bool,
    ) -> Result<(), String> {
        let mut zm = LenZoneMap::default();
        for (i, &bl) in byte_lens.iter().enumerate() {
            if valid.is_some_and(|v| !v[i]) {
                zm.null_count += 1;
                continue;
            }
            zm.sum_byte_len += bl as u64;
            zm.sum_char_len += if all_ascii { bl } else { char_lens[i] } as u64;
            zm.non_empty_count += u32::from(bl > 0);
        }
        zm.write_to(&mut self.lmm_buf);
        let is_u32 = byte_lens.iter().any(|&l| l > u16::MAX as u32);
        self.buf.clear();
        self.buf.push(
            u8::from(valid.is_some())
                | (u8::from(all_ascii) << 1)
                | (u8::from(is_u32) << 2)
                | LBIN_HAS_BYTE_LENS,
        );
        if let Some(vs) = valid {
            pack_bitmap(vs, &mut self.buf);
        }
        let arrays: &[&[u32]] = if all_ascii {
            &[byte_lens]
        } else {
            &[char_lens, byte_lens]
        };
        for lens in arrays {
            for &l in *lens {
                if is_u32 {
                    self.buf.extend_from_slice(&l.to_le_bytes());
                } else {
                    self.buf.extend_from_slice(&(l as u16).to_le_bytes());
                }
            }
        }
        self.packer.push_granule(&self.buf)
    }

    fn finish(self, dir: &Path, col_idx: usize) -> Result<u64, String> {
        let bytes = self.packer.finish_path(&dir.join(col_lmrk_name(col_idx)))?;
        Ok(bytes + write_synced(&dir.join(col_lmm_name(col_idx)), &self.lmm_buf)?)
    }
}

#[inline]
fn utf8_char_count(b: &[u8]) -> u32 {
    b.iter().filter(|&&x| (x & 0xC0) != 0x80).count() as u32
}

/// Max dictionary entries per part on hosts with < 8 GiB RAM (ingest builds one hash map
/// per concurrently written part; queries keep touched dictionary blocks resident).
const SMALL_HOST_MAX_DICT: usize = 250_000;
const SMALL_HOST_RAM_BYTES: u64 = 8 << 30;
/// Per-part dictionary cap on 8..16 GiB hosts.
const MID_HOST_MAX_DICT: usize = 4_000_000;
/// Hosts with at least this much RAM ingest single large parts and allow large dictionaries.
pub(crate) const LARGE_HOST_RAM_BYTES: u64 = 16 << 30;
/// Absolute per-part dictionary cap on >= 16 GiB hosts.
const LARGE_HOST_MAX_DICT: usize = 32_000_000;
/// After this many rows, bail out of dictionary building if >= 90% of rows were unique.
const DICT_EARLY_BAIL_ROWS: usize = 256 * 1024;
/// `DictU32` is also chosen when values repeat at least this often on average: repeated
/// codes compress far better than repeated strings even when raw sizes are close.
const DICT_MIN_REPEAT: usize = 4;
/// Inputs below this many rows build their dictionary on one thread.
const PAR_DICT_MIN_ROWS: usize = 1 << 20;
/// Concurrent parallel builds of large dictionaries (each already uses every core; this
/// bounds the transient hash-map memory when several columns are written at once). Small
/// integer dictionaries (see [`small_int_dict_sample`]) take no slot.
const PAR_DICT_SLOTS: usize = 2;
/// Evenly spaced rows sampled to recognize a small integer dictionary.
const SLOT_SAMPLE_ROWS: usize = 65_536;
/// A sample with at most this many distinct values marks a small dictionary.
const SLOT_SMALL_SAMPLE_NDV: usize = 16_384;

fn host_ram_bytes() -> Option<u64> {
    static RAM: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
    *RAM.get_or_init(crate::format_v2::block_cache::effective_ram_bytes)
}

/// Per-part dictionary entry cap: never below the `DictU16` limit, at most 45% of rows,
/// and at most 250K / 4M / 32M entries on < 8 / 8..16 / >= 16 GiB hosts.
fn max_dict_entries(row_count: usize, host_ram: Option<u64>) -> usize {
    let cap = match host_ram {
        Some(ram) if ram >= LARGE_HOST_RAM_BYTES => (row_count * 45 / 100).min(LARGE_HOST_MAX_DICT),
        Some(ram) if ram >= SMALL_HOST_RAM_BYTES => (row_count * 45 / 100).min(MID_HOST_MAX_DICT),
        _ => SMALL_HOST_MAX_DICT,
    };
    cap.max(u16::MAX as usize)
}

/// Counting semaphore guarding [`PAR_DICT_SLOTS`].
struct BuildSlots {
    free: Mutex<usize>,
    cvar: Condvar,
}

struct BuildSlotGuard(&'static BuildSlots);

impl Drop for BuildSlotGuard {
    fn drop(&mut self) {
        *self.0.free.lock().unwrap_or_else(|e| e.into_inner()) += 1;
        self.0.cvar.notify_one();
    }
}

fn acquire_build_slot() -> BuildSlotGuard {
    static SLOTS: BuildSlots = BuildSlots {
        free: Mutex::new(PAR_DICT_SLOTS),
        cvar: Condvar::new(),
    };
    let mut free = SLOTS.free.lock().unwrap_or_else(|e| e.into_inner());
    while *free == 0 {
        free = SLOTS.cvar.wait(free).unwrap_or_else(|e| e.into_inner());
    }
    *free -= 1;
    BuildSlotGuard(&SLOTS)
}

/// `true` when [`SLOT_SAMPLE_ROWS`] evenly spaced rows hold at most
/// [`SLOT_SMALL_SAMPLE_NDV`] distinct values: the dictionary is small (its per-thread hash
/// maps stay tiny), so its parallel build need not wait for a [`PAR_DICT_SLOTS`] slot.
fn small_int_dict_sample<K: Copy + Eq + Hash>(
    row_count: usize,
    get: &impl Fn(usize) -> Option<K>,
) -> bool {
    let step = (row_count / SLOT_SAMPLE_ROWS).max(1);
    let mut seen: AHashSet<K> = AHashSet::new();
    for r in (0..row_count).step_by(step) {
        if let Some(k) = get(r) {
            seen.insert(k);
            if seen.len() > SLOT_SMALL_SAMPLE_NDV {
                return false;
            }
        }
    }
    true
}

/// Sorted distinct values of a column plus per-row codes into them.
struct SortedCodes<K> {
    /// Distinct non-NULL values, ascending (`code` = index).
    vals: Vec<K>,
    /// Per-row codes (0 for NULL rows).
    row_codes: Vec<u32>,
    /// Per-row validity, `None` when the column has no NULLs.
    valid: Option<Vec<bool>>,
}

/// Sentinel code of NULL rows while building.
const NULL_CODE: u32 = u32::MAX;

/// Build the sorted dictionary of `get(0..row_count)` (`None` = NULL), or `None` when the
/// column is unique-ish (>= 90% distinct in the first [`DICT_EARLY_BAIL_ROWS`] rows) or has
/// more than `max_entries` distinct values.
///
/// Large inputs split rows across threads: each builds a local hash map and writes local
/// codes in place; the local distinct sets are merged by one parallel sort, and row codes
/// are remapped to the global sorted codes in parallel. Code order equals value order.
/// A parallel build takes a [`PAR_DICT_SLOTS`] slot when `always_slot` (string
/// dictionaries) or when a sample shows the dictionary is not small.
fn build_sorted_codes<K>(
    row_count: usize,
    get: &(impl Fn(usize) -> Option<K> + Sync),
    max_entries: usize,
    always_slot: bool,
) -> Option<SortedCodes<K>>
where
    K: Copy + Eq + Hash + Ord + Send + Sync,
{
    use rayon::prelude::*;
    if row_count == 0 {
        return None;
    }
    if row_count >= DICT_EARLY_BAIL_ROWS {
        let mut seen: AHashSet<K> = AHashSet::with_capacity(DICT_EARLY_BAIL_ROWS);
        (0..DICT_EARLY_BAIL_ROWS).filter_map(get).for_each(|k| {
            seen.insert(k);
        });
        if seen.len() * 10 > DICT_EARLY_BAIL_ROWS * 9 || seen.len() > max_entries {
            return None;
        }
    }
    let threads = if row_count < PAR_DICT_MIN_ROWS {
        1
    } else {
        ingest_threads()
    };
    let _slot = (threads > 1 && (always_slot || !small_int_dict_sample(row_count, get)))
        .then(acquire_build_slot);
    let per = row_count.div_ceil(threads);
    let mut row_codes = vec![0u32; row_count];
    let abort = AtomicBool::new(false);

    // Phase 1: per-chunk local dictionaries (local codes written in place, NULL_CODE for
    // NULL rows).
    let locals: Vec<Option<(Vec<K>, bool)>> = std::thread::scope(|s| {
        let handles: Vec<_> = row_codes
            .chunks_mut(per)
            .enumerate()
            .map(|(t, out)| {
                let abort = &abort;
                s.spawn(move || {
                    let base = t * per;
                    let mut map: AHashMap<K, u32> = AHashMap::new();
                    let mut vals: Vec<K> = Vec::new();
                    let mut has_null = false;
                    for (i, slot) in out.iter_mut().enumerate() {
                        if i % 65_536 == 0 && abort.load(AtomOrd::Relaxed) {
                            return None;
                        }
                        *slot = match get(base + i) {
                            Some(k) => *map.entry(k).or_insert_with(|| {
                                vals.push(k);
                                vals.len() as u32 - 1
                            }),
                            None => {
                                has_null = true;
                                NULL_CODE
                            }
                        };
                        if vals.len() > max_entries {
                            abort.store(true, AtomOrd::Relaxed);
                            return None;
                        }
                    }
                    Some((vals, has_null))
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().expect("dictionary worker panicked"))
            .collect()
    });
    if locals.iter().any(Option::is_none) {
        return None;
    }
    let locals: Vec<(Vec<K>, bool)> = locals.into_iter().flatten().collect();
    let has_null = locals.iter().any(|(_, n)| *n);

    // Phase 2: merge local distinct sets with one parallel sort.
    let mut all: Vec<(K, u32, u32)> = Vec::with_capacity(locals.iter().map(|l| l.0.len()).sum());
    let mut remaps: Vec<Vec<u32>> = Vec::with_capacity(locals.len());
    for (t, (vals, _)) in locals.into_iter().enumerate() {
        remaps.push(vec![0u32; vals.len()]);
        all.extend(
            vals.into_iter()
                .enumerate()
                .map(|(l, k)| (k, t as u32, l as u32)),
        );
    }
    all.par_sort_unstable_by(|a, b| a.0.cmp(&b.0));
    let mut vals: Vec<K> = Vec::new();
    for (k, t, l) in all {
        if vals.last() != Some(&k) {
            if vals.len() == max_entries {
                return None;
            }
            vals.push(k);
        }
        remaps[t as usize][l as usize] = vals.len() as u32 - 1;
    }

    // Phase 3: validity (only when NULLs exist) and global codes.
    let valid = has_null.then(|| row_codes.par_iter().map(|&c| c != NULL_CODE).collect());
    row_codes
        .par_chunks_mut(per)
        .zip(remaps.par_iter())
        .for_each(|(out, remap)| {
            for c in out {
                *c = if *c == NULL_CODE {
                    0
                } else {
                    remap[*c as usize]
                };
            }
        });
    Some(SortedCodes {
        vals,
        row_codes,
        valid,
    })
}

/// A sorted string dictionary for one part's column plus per-row codes into it.
struct BuiltDict<'a> {
    /// Distinct non-null values in ascending byte order (`code` = index).
    vals: Vec<&'a str>,
    /// Per-row sorted codes (0 for null rows).
    row_codes: Vec<u32>,
    /// Per-row validity, `None` when the column has no nulls.
    valid: Option<Vec<bool>>,
    /// Per-code row counts and granule spans.
    stats: CodeStats,
    encoding: ColEncoding,
}

/// Build a sorted dictionary when it beats plain encoding, or `None` (early-bails on
/// unique-ish columns and once `max_entries` distinct values are seen).
fn build_dictionary<'a>(
    row_count: usize,
    get: &(impl Fn(usize) -> Option<&'a str> + Sync),
    max_entries: usize,
) -> Option<BuiltDict<'a>> {
    let SortedCodes {
        vals,
        row_codes,
        valid,
    } = build_sorted_codes(row_count, get, max_entries, true)?;
    let stats = compute_code_stats(&row_codes, valid.as_deref(), vals.len());
    let ndv = vals.len();
    // Payload + 4-byte offset per entry, and the plain payload of all non-NULL rows.
    let dict_bytes: usize = vals.iter().map(|s| s.len() + 4).sum();
    let total_str_bytes: usize = vals
        .iter()
        .zip(&stats.counts)
        .map(|(s, &c)| s.len() * c as usize)
        .sum();
    // Ensure every dictionary block (and monolithic payload) fits `MAX_DICT_BLOCK_BYTES`,
    // matching the reader's cap in `dict.rs` (worst-case front-coding adds <= 10 B/entry).
    let fits_block_cap = if ndv <= crate::format_v2::dict::DICT_BLOCK_ENTRIES {
        4usize
            .saturating_add((ndv + 1).saturating_mul(4))
            .saturating_add(dict_bytes)
            <= crate::format_v2::dict::MAX_DICT_BLOCK_BYTES
    } else {
        vals.chunks(crate::format_v2::dict::DICT_BLOCK_ENTRIES)
            .all(|chunk| {
                let bytes: usize = chunk.iter().map(|s| s.len()).sum();
                let uncomp = (chunk.len() + 1).saturating_mul(4).saturating_add(bytes);
                let enc_bound = chunk.len().saturating_mul(10).saturating_add(bytes);
                uncomp <= crate::format_v2::dict::MAX_DICT_BLOCK_BYTES
                    && enc_bound <= crate::format_v2::dict::MAX_DICT_BLOCK_BYTES
            })
    };
    if !fits_block_cap {
        return None;
    }
    let encoding = if ndv <= u16::MAX as usize {
        // Unchanged DictU16 rule (plain cost modelled with legacy 4-byte offsets).
        if dict_bytes + row_count * 2 >= total_str_bytes + row_count * 4 {
            return None;
        }
        ColEncoding::DictU16
    } else {
        let smaller = dict_bytes + row_count * 4 < total_str_bytes + row_count;
        let repetitive = ndv * DICT_MIN_REPEAT <= row_count;
        // `.dict` stores u32 offsets and a u32 uncompressed length.
        let fits_u32 = 8 + dict_bytes <= u32::MAX as usize;
        if !(smaller || repetitive) || !fits_u32 {
            return None;
        }
        ColEncoding::DictU32
    };
    Some(BuiltDict {
        vals,
        row_codes,
        valid,
        stats,
        encoding,
    })
}

/// Sample the average string length on up to 16,384 evenly spaced rows. Wide columns
/// (avg >= 16 bytes, e.g. URLs / titles) get a `.lbin` length subcolumn.
fn is_wide_string_column<'a>(row_count: usize, get: &impl Fn(usize) -> Option<&'a str>) -> bool {
    if row_count == 0 {
        return false;
    }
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
}

/// Write a UTF-8 string column given a random-access getter `get(row) -> Option<&str>`.
///
/// Picks a sorted dictionary (`DictU16` up to 65,535 values, `DictU32` up to a RAM-aware
/// per-part cap) when it beats plain encoding, otherwise `Plain` (varint lengths + bytes,
/// plus a trigram Bloom filter for wide columns). Wide columns of either kind also get a
/// `.lbin` length subcolumn.
pub(crate) fn write_utf8_column<'a>(
    dir: &Path,
    col_idx: usize,
    row_count: usize,
    get: impl Fn(usize) -> Option<&'a str> + Sync,
    codec: CompressionCodec,
) -> Result<WrittenColumn, String> {
    let wide = is_wide_string_column(row_count, &get);
    match build_dictionary(
        row_count,
        &get,
        max_dict_entries(row_count, host_ram_bytes()),
    ) {
        Some(built) => write_dict_utf8_column(dir, col_idx, row_count, built, wide),
        None => write_plain_utf8_column(dir, col_idx, row_count, &get, codec, wide),
    }
}

/// Create `path` with `bytes`, fsync it, and return the byte count.
fn write_synced(path: &Path, bytes: &[u8]) -> Result<u64, String> {
    let mut f = File::create(path).map_err(|e| format!("create {}: {e}", path.display()))?;
    f.write_all(bytes)
        .map_err(|e| format!("write {}: {e}", path.display()))?;
    fsync_file(&f)?;
    Ok(bytes.len() as u64)
}

fn write_dict_utf8_column(
    dir: &Path,
    col_idx: usize,
    row_count: usize,
    built: BuiltDict<'_>,
    wide: bool,
) -> Result<WrittenColumn, String> {
    let BuiltDict {
        vals,
        row_codes,
        valid,
        stats,
        encoding,
    } = built;
    let code_width = if encoding == ColEncoding::DictU16 {
        2
    } else {
        4
    };
    // DictU16 codes are tiny and hot: LZ4. DictU32 codes are 4 bytes of mostly-zero high
    // bits: Zstd-1 removes them (the block cache makes repeat decodes free).
    let codec = if encoding == ColEncoding::DictU16 {
        CompressionCodec::Lz4
    } else {
        CompressionCodec::Zstd
    };
    // Sorted: an empty string, if present, is code 0.
    let empty_code = vals.first().filter(|s| s.is_empty()).map(|_| 0u32);
    let mut len_writer = if wide {
        Some(LenSubcolWriter::create(dir, col_idx)?)
    } else {
        None
    };
    // Per-entry char lengths (`None` for ASCII entries), computed once per distinct value.
    let entry_char_len: Vec<Option<u32>> = if wide {
        vals.iter()
            .map(|s| (!s.is_ascii()).then(|| utf8_char_count(s.as_bytes())))
            .collect()
    } else {
        Vec::new()
    };

    let mut packer = BlockPacker::create_with_opts(dir, col_idx, codec, 1, TARGET_BLOCK_BYTES)?;
    let mut mm_buf = Vec::new();
    let mut granule_buf = Vec::with_capacity(GRANULE_ROWS * code_width + 1025);
    let mut valid_buf: Vec<bool> = Vec::with_capacity(GRANULE_ROWS);
    let mut byte_lens: Vec<u32> = Vec::with_capacity(GRANULE_ROWS);
    let mut char_lens: Vec<u32> = Vec::with_capacity(GRANULE_ROWS);
    let mut any_nulls = false;
    let mut granule_count = 0u32;
    let mut nemp = NonEmptyBuilder::new(row_count);

    for chunk_start in (0..row_count).step_by(GRANULE_ROWS) {
        let chunk_end = (chunk_start + GRANULE_ROWS).min(row_count);
        let codes = &row_codes[chunk_start..chunk_end];
        valid_buf.clear();
        match valid.as_deref() {
            Some(v) => valid_buf.extend_from_slice(&v[chunk_start..chunk_end]),
            None => valid_buf.resize(codes.len(), true),
        }
        let null_count = valid_buf.iter().filter(|&&v| !v).count() as u32;

        let mut has_empty = false;
        let mut min_ne: Option<u32> = None;
        let mut max_code: Option<u32> = None;
        for (&c, &ok) in codes.iter().zip(&valid_buf) {
            if !ok {
                continue;
            }
            if Some(c) == empty_code {
                has_empty = true;
            } else {
                min_ne = Some(min_ne.map_or(c, |m| m.min(c)));
            }
            max_code = Some(max_code.map_or(c, |m| m.max(c)));
        }

        granule_buf.clear();
        granule_buf.push(u8::from(null_count > 0));
        if null_count > 0 {
            any_nulls = true;
            pack_bitmap(&valid_buf, &mut granule_buf);
        }
        if code_width == 2 {
            for &c in codes {
                granule_buf.extend_from_slice(&(c as u16).to_le_bytes());
            }
        } else {
            for &c in codes {
                granule_buf.extend_from_slice(&c.to_le_bytes());
            }
        }
        packer.push_granule(&granule_buf)?;
        nemp.push_granule(codes.len(), |i| {
            valid_buf[i] && Some(codes[i]) != empty_code
        });

        if let Some(lw) = len_writer.as_mut() {
            byte_lens.clear();
            char_lens.clear();
            let mut all_ascii = true;
            for (&c, &ok) in codes.iter().zip(&valid_buf) {
                let (bl, cl) = if ok {
                    let bl = vals[c as usize].len() as u32;
                    match entry_char_len[c as usize] {
                        None => (bl, bl),
                        Some(cl) => {
                            all_ascii = false;
                            (bl, cl)
                        }
                    }
                } else {
                    (0, 0)
                };
                byte_lens.push(bl);
                char_lens.push(cl);
            }
            let valid = (null_count > 0).then_some(valid_buf.as_slice());
            lw.push_granule(valid, &byte_lens, &char_lens, all_ascii)?;
        }

        StringZoneMap::from_min_max_with_empty(
            null_count,
            has_empty,
            min_ne.map(|c| vals[c as usize].as_bytes()),
            max_code.map(|c| vals[c as usize].as_bytes()),
        )
        .write_to(&mut mm_buf);
        granule_count += 1;
    }

    // col_<n>.dict: `LDK4` (front-coded blocks + per-code counts and granule spans) above
    // 4,096 entries, else the legacy monolithic layout (see `format_v2::dict`).
    let blocked = vals.len() > crate::format_v2::dict::DICT_BLOCK_ENTRIES;
    let dict_image = crate::format_v2::dict::encode_sorted_dict_file(&vals, &stats, granule_count)?;
    let mut data_bytes = write_synced(&dir.join(col_dict_name(col_idx)), &dict_image)?;
    drop(dict_image);
    if blocked {
        // col_<n>.hgrn: exact granules of heavy wide-span codes.
        if let Some(h) = code_stats::encode_heavy_granules(&row_codes, valid.as_deref(), &stats)? {
            data_bytes += write_synced(&dir.join(col_hgrn_name(col_idx)), &h)?;
        }
        // col_<n>.tidx: token index for `LIKE '%needle%'` alongside every blocked dictionary.
        if let Some(tidx) = crate::format_v2::token_index::try_encode_token_index(&vals)? {
            data_bytes += write_synced(&dir.join(col_tidx_name(col_idx)), &tidx)?;
        }
    }
    drop(stats);
    if let Some(img) = nemp.finish()? {
        data_bytes += write_synced(&dir.join(col_nemp_name(col_idx)), &img)?;
    }

    data_bytes += finish_with_mm(dir, col_idx, packer, &mm_buf)?;
    if let Some(lw) = len_writer {
        data_bytes += lw.finish(dir, col_idx)?;
    }
    Ok(WrittenColumn {
        encoding,
        codec,
        has_nulls: any_nulls,
        data_bytes,
        granule_count,
    })
}

fn write_plain_utf8_column<'a>(
    dir: &Path,
    col_idx: usize,
    row_count: usize,
    get: &impl Fn(usize) -> Option<&'a str>,
    codec: CompressionCodec,
    wide: bool,
) -> Result<WrittenColumn, String> {
    // Narrow plain columns use LZ4 (4-5x faster decode); wide ones keep the requested codec.
    let effective_codec = if wide { codec } else { CompressionCodec::Lz4 };
    let mut packer =
        BlockPacker::create_with_opts(dir, col_idx, effective_codec, 1, TARGET_BLOCK_BYTES)?;
    let mut len_writer = if wide {
        Some(LenSubcolWriter::create(dir, col_idx)?)
    } else {
        None
    };
    let mut mm_buf = Vec::new();
    let mut granule_buf = Vec::with_capacity(64 * 1024);
    let mut valid_buf = Vec::with_capacity(GRANULE_ROWS);
    let mut byte_lens: Vec<u32> = Vec::with_capacity(GRANULE_ROWS);
    let mut char_lens: Vec<u32> = Vec::with_capacity(GRANULE_ROWS);
    let mut bytes_buf: Vec<u8> = Vec::with_capacity(64 * 1024);
    let mut bf_buf: Vec<u8> = if wide {
        Vec::with_capacity(row_count.div_ceil(GRANULE_ROWS) * BLOOM_BYTES_PER_GRANULE)
    } else {
        Vec::new()
    };
    let mut any_nulls = false;
    let mut granule_count = 0u32;
    let mut nemp = NonEmptyBuilder::new(row_count);

    // Plain UTF-8 granule: [flags, optional bitmap, varint lengths, bytes].
    for chunk_start in (0..row_count).step_by(GRANULE_ROWS) {
        let chunk_end = (chunk_start + GRANULE_ROWS).min(row_count);
        granule_buf.clear();
        valid_buf.clear();
        byte_lens.clear();
        bytes_buf.clear();

        let mut null_count = 0u32;
        let mut has_empty = false;
        let mut min_ne: Option<&[u8]> = None;
        let mut max_s: Option<&[u8]> = None;
        let mut bf_granule = [0u8; BLOOM_BYTES_PER_GRANULE];

        for r in chunk_start..chunk_end {
            match get(r) {
                Some(s) => {
                    valid_buf.push(true);
                    let b = s.as_bytes();
                    if b.is_empty() {
                        has_empty = true;
                    } else {
                        if wide {
                            crate::format_v2::index::trigram_bloom_insert(&mut bf_granule, b);
                        }
                        min_ne = Some(match min_ne {
                            Some(cur) if cur <= b => cur,
                            _ => b,
                        });
                    }
                    max_s = Some(match max_s {
                        Some(cur) if cur >= b => cur,
                        _ => b,
                    });
                    bytes_buf.extend_from_slice(b);
                    byte_lens.push(b.len() as u32);
                }
                None => {
                    valid_buf.push(false);
                    null_count += 1;
                    byte_lens.push(0);
                }
            }
        }
        if wide {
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
        for &l in &byte_lens {
            let mut len = l;
            while len >= 0x80 {
                granule_buf.push((len as u8) | 0x80);
                len >>= 7;
            }
            granule_buf.push(len as u8);
        }
        granule_buf.extend_from_slice(&bytes_buf);
        packer.push_granule(&granule_buf)?;
        // NULL rows have length 0, so a non-zero length means non-NULL and non-empty.
        nemp.push_granule(byte_lens.len(), |i| byte_lens[i] > 0);

        if let Some(lw) = len_writer.as_mut() {
            let all_ascii = bytes_buf.is_ascii();
            char_lens.clear();
            if !all_ascii {
                let mut pos = 0usize;
                for &l in &byte_lens {
                    let end = pos + l as usize;
                    char_lens.push(utf8_char_count(&bytes_buf[pos..end]));
                    pos = end;
                }
            }
            let valid = (null_count > 0).then_some(valid_buf.as_slice());
            lw.push_granule(valid, &byte_lens, &char_lens, all_ascii)?;
        }
        StringZoneMap::from_min_max_with_empty(null_count, has_empty, min_ne, max_s)
            .write_to(&mut mm_buf);
        granule_count += 1;
    }

    let mut data_bytes = finish_with_mm(dir, col_idx, packer, &mm_buf)?;
    if let Some(lw) = len_writer {
        data_bytes += lw.finish(dir, col_idx)?;
    }
    if let Some(img) = nemp.finish()? {
        data_bytes += write_synced(&dir.join(col_nemp_name(col_idx)), &img)?;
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

/// Write `primary.idx`, pack the metadata files into `part.bundle`, write `part.meta`, and
/// `fsync` the part directory.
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

    // Pack the small metadata files into `part.bundle` before the commit marker.
    total_bytes += crate::format_v2::bundle::bundle_part_dir(dir, meta.columns.len())?;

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

/// Atomically publish a staged part directory `tmp_dir` to `final_dir` and fsync the parent.
pub(crate) fn publish_part_dir(tmp_dir: &Path, final_dir: &Path) -> Result<(), String> {
    if let Some(parent) = final_dir.parent() {
        fs::create_dir_all(parent)
            .map_err(|e| format!("create parent dir {}: {e}", parent.display()))?;
    }
    fs::rename(tmp_dir, final_dir).map_err(|e| {
        format!(
            "rename part dir {} -> {}: {e}",
            tmp_dir.display(),
            final_dir.display()
        )
    })?;
    if let Some(parent) = final_dir.parent() {
        fsync_dir(parent)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gcd_and_width() {
        assert_eq!(gcd_u64(0, 0), 0);
        assert_eq!(gcd_u64(0, 12), 12);
        assert_eq!(gcd_u64(3_000_000, 5_000_000), 1_000_000);
        assert_eq!(gcd_u64(u64::MAX, 1 << 63), 1);
        assert_eq!(gcd_u64(1 << 40, 1 << 20), 1 << 20);
        assert_eq!(for_width(0), 0);
        assert_eq!(for_width(255), 1);
        assert_eq!(for_width(256), 2);
        assert_eq!(for_width(65_536), 4);
        assert_eq!(for_width(u32::MAX as u64 + 1), 8);
        assert_eq!(for_width(u64::MAX), 8);
    }

    #[test]
    fn for_plan_scale_span_and_nulls() {
        let us: Vec<i64> = (0..100).map(|i| (1_000 + i * 3) * 1_000_000).collect();
        let p = plan_for_granule(&us, None, us[0], us[99]);
        assert_eq!(
            p,
            ForPlan {
                base: us[0],
                scale: 3_000_000,
                width: 1,
                delta_varint: false,
            }
        );
        // Null slots never contribute to the stride.
        let vals = [10i64, 7, 20, 30];
        let valid = [true, false, true, true];
        let p = plan_for_granule(&vals, Some(&valid), 10, 30);
        assert_eq!((p.scale, p.width), (10, 1));
        let p = plan_for_granule(&[i64::MIN, i64::MAX], None, i64::MIN, i64::MAX);
        assert_eq!((p.scale, p.width), (u64::MAX, 1));
        let p = plan_for_granule(&[5, 5, 5], None, 5, 5);
        assert_eq!((p.base, p.width), (5, 0));
    }

    /// Encode one granule with `plan` (delta-varint forced on or off) and decode it back.
    fn for_roundtrip(vals: &[i64], valid: Option<&[bool]>, delta: bool) -> (Vec<i64>, usize) {
        let nn: Vec<i64> = vals
            .iter()
            .enumerate()
            .filter(|(i, _)| valid.is_none_or(|v| v[*i]))
            .map(|(_, &v)| v)
            .collect();
        let (min_v, max_v) = (*nn.iter().min().unwrap(), *nn.iter().max().unwrap());
        let mut plan = plan_for_granule(vals, valid, min_v, max_v);
        plan.delta_varint = delta;
        let has_nulls = valid.is_some_and(|v| v.iter().any(|&b| !b));
        let mut buf = Vec::new();
        encode_for_granule(plan, vals, valid, has_nulls, &mut buf);
        let mut out = Vec::new();
        crate::format_v2::raw::decode_for_granule(crate::format_v2::ColType::I64, &buf, &mut out)
            .unwrap();
        assert_eq!(
            out[0],
            u8::from(has_nulls),
            "decoded flags keep only has_nulls"
        );
        let at = 1 + if has_nulls { vals.len().div_ceil(8) } else { 0 };
        let got: Vec<i64> = out[at..]
            .as_chunks::<8>()
            .0
            .iter()
            .map(|c| i64::from_le_bytes(*c))
            .collect();
        (got, buf.len())
    }

    #[test]
    fn for_delta_varint_roundtrips_every_shape() {
        let mut rng = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        let monotonic: Vec<i64> = (0..8192)
            .map(|i| 1_600_000_000_000_000 + i * 1_000_000)
            .collect();
        let jittery: Vec<i64> = (0..8192)
            .map(|i| 1_600_000_000 + i * 3 + (next() % 7) as i64 - 3)
            .collect();
        let extremes: Vec<i64> = (0..512)
            .map(|i| match i % 4 {
                0 => i64::MIN,
                1 => i64::MAX,
                2 => 0,
                _ => next() as i64,
            })
            .collect();
        let random: Vec<i64> = (0..4096).map(|_| next() as i64).collect();
        let negative: Vec<i64> = (0..1000).map(|i| -5_000_000 + i * 37).collect();
        let constant = vec![42i64; 300];
        for vals in [
            &monotonic, &jittery, &extremes, &random, &negative, &constant,
        ] {
            for delta in [false, true] {
                assert_eq!(&for_roundtrip(vals, None, delta).0, vals);
            }
            // With nulls: null slots decode to `base` (the granule minimum).
            let valid: Vec<bool> = (0..vals.len()).map(|i| i % 5 != 1).collect();
            let base = *vals
                .iter()
                .zip(&valid)
                .filter(|(_, &ok)| ok)
                .map(|(v, _)| v)
                .min()
                .unwrap();
            for delta in [false, true] {
                let (got, _) = for_roundtrip(vals, Some(&valid), delta);
                for (i, (&g, &v)) in got.iter().zip(vals.iter()).enumerate() {
                    assert_eq!(g, if valid[i] { v } else { base }, "row {i} delta={delta}");
                }
            }
        }
        // Scaled timestamps with small jitter: delta-varint is far smaller than fixed width.
        let ts: Vec<i64> = (0..8192)
            .map(|i| (1_373_000_000 + i * 2 + (i % 3)) * 1_000_000)
            .collect();
        let (got_fixed, fixed_len) = for_roundtrip(&ts, None, false);
        let (got_delta, delta_len) = for_roundtrip(&ts, None, true);
        assert_eq!((got_fixed, got_delta), (ts.clone(), ts.clone()));
        assert!(
            delta_len * 100 < fixed_len * 60,
            "{delta_len} vs {fixed_len}"
        );
        let mut plan = plan_for_granule(&ts, None, ts[0], ts[8191]);
        choose_delta_varint(&mut plan, &ts, None);
        assert!(plan.delta_varint);
        // Random values stay fixed-width.
        let mut plan = plan_for_granule(&random, None, i64::MIN, i64::MAX);
        choose_delta_varint(&mut plan, &random, None);
        assert!(!plan.delta_varint);
    }

    #[test]
    fn for_delta_varint_rejects_truncated_payload() {
        let vals: Vec<i64> = (0..100).map(|i| i * 1000).collect();
        let mut plan = plan_for_granule(&vals, None, 0, 99_000);
        plan.delta_varint = true;
        let mut buf = Vec::new();
        encode_for_granule(plan, &vals, None, false, &mut buf);
        let mut out = Vec::new();
        for cut in [1, 2, 50] {
            assert!(crate::format_v2::raw::decode_for_granule(
                crate::format_v2::ColType::I64,
                &buf[..buf.len() - cut],
                &mut out
            )
            .is_err());
        }
    }

    #[test]
    fn dict_caps_follow_host_ram() {
        let rows = 8_388_608;
        assert_eq!(max_dict_entries(rows, Some(4 << 30)), SMALL_HOST_MAX_DICT);
        assert_eq!(max_dict_entries(rows, None), SMALL_HOST_MAX_DICT);
        assert_eq!(max_dict_entries(rows, Some(32 << 30)), rows * 45 / 100);
        assert_eq!(
            max_dict_entries(100_000_000, Some(32 << 30)),
            LARGE_HOST_MAX_DICT
        );
        // Never below the DictU16 limit, so small parts keep their dictionaries.
        assert_eq!(max_dict_entries(1_000, Some(32 << 30)), u16::MAX as usize);
        // 8..16 GiB hosts: 45% of rows up to 4M; >= 16 GiB: up to 32M.
        assert_eq!(
            max_dict_entries(100_000_000, Some(12 << 30)),
            MID_HOST_MAX_DICT
        );
        assert_eq!(max_dict_entries(rows, Some(12 << 30)), rows * 45 / 100);
        assert_eq!(max_dict_entries(40_000_000, Some(16 << 30)), 18_000_000);
        assert_eq!(
            max_dict_entries(1 << 30, Some(384 << 30)),
            LARGE_HOST_MAX_DICT
        );
    }

    #[test]
    fn int_dict_choice_rules() {
        let rows = 1_000_000;
        // 2-byte columns always stay on frame of reference.
        assert_eq!(choose_int_dict(3000, rows, 2, false, false, rows * 2), None);
        assert_eq!(
            choose_int_dict(70_000, rows, 2, false, false, rows * 2),
            None
        );
        // Wide types: repetitive -> dictionary, even when FoR is tiny (sorted keys).
        assert_eq!(
            choose_int_dict(6_500, rows, 4, false, true, 10),
            Some(ColEncoding::IntDictU16)
        );
        assert_eq!(
            choose_int_dict(200_000, rows, 8, false, false, rows * 8),
            Some(ColEncoding::IntDictU32)
        );
        // Locally sorted repetitive ids (delta-coded granules) still get the dictionary.
        assert_eq!(
            choose_int_dict(200_000, rows, 8, false, true, rows),
            Some(ColEncoding::IntDictU32)
        );
        assert_eq!(
            choose_int_dict(200_000, rows, 4, false, true, rows),
            Some(ColEncoding::IntDictU32)
        );
        // Timestamps keep delta-varint FoR when it is smaller.
        assert_eq!(choose_int_dict(200_000, rows, 8, true, true, rows), None);
        assert_eq!(choose_int_dict(6_500, rows, 8, true, true, 10), None);
        assert_eq!(
            choose_int_dict(200_000, rows, 8, true, true, rows * 6),
            Some(ColEncoding::IntDictU32)
        );
        assert_eq!(
            choose_int_dict(200_000, rows, 8, true, false, rows),
            Some(ColEncoding::IntDictU32)
        );
        // Non-repetitive near-monotonic data keeps FoR too.
        assert_eq!(choose_int_dict(300_000, rows, 8, false, true, rows), None);
        // Neither repetitive nor smaller than plain.
        assert_eq!(choose_int_dict(400_000, rows, 4, false, false, 0), None);
        // 40% distinct I64: smaller than plain.
        assert_eq!(
            choose_int_dict(400_000, rows, 8, false, false, rows * 8),
            Some(ColEncoding::IntDictU32)
        );
        assert_eq!(choose_int_dict(0, rows, 8, false, false, 0), None);
    }

    #[test]
    fn small_dictionary_sample_detection() {
        let rows = 1 << 21;
        assert!(small_int_dict_sample(rows, &|r: usize| Some(
            (r % 9_000) as i64
        )));
        assert!(small_int_dict_sample(rows, &|r: usize| (r % 3 == 0).then_some(1i64)));
        assert!(!small_int_dict_sample(rows, &|r: usize| Some(r as i64)));
        assert!(small_int_dict_sample(0, &|r: usize| Some(r as i64)));
    }

    #[test]
    fn parallel_dictionary_build_matches_sequential() {
        let rows = PAR_DICT_MIN_ROWS + 4321;
        let get = |r: usize| (r % 31 != 7).then(|| ((r * 2_654_435_761) % 50_021) as i64 - 25_000);
        let par = build_sorted_codes(rows, &get, usize::MAX, false).unwrap();
        // Sequential reference.
        let mut vals: Vec<i64> = (0..rows).filter_map(get).collect();
        vals.sort_unstable();
        vals.dedup();
        assert_eq!(par.vals, vals);
        let valid = par.valid.as_ref().unwrap();
        for r in (0..rows).step_by(997) {
            match get(r) {
                Some(v) => {
                    assert!(valid[r]);
                    assert_eq!(vals[par.row_codes[r] as usize], v);
                }
                None => assert!(!valid[r] && par.row_codes[r] == 0),
            }
        }
        // Over the cap (detected in a worker or at merge) and unique-ish early bail.
        assert!(build_sorted_codes(rows, &get, 40_000, false).is_none());
        assert!(build_sorted_codes(rows, &|r| Some(r as i64), usize::MAX, true).is_none());
        // No NULLs: no validity vector.
        let dense =
            build_sorted_codes(rows, &|r| Some((r % 1000) as i64), usize::MAX, false).unwrap();
        assert!(dense.valid.is_none() && dense.vals.len() == 1000);
    }

    #[test]
    fn parallel_block_packer_roundtrips_many_blocks() {
        let dir = std::env::temp_dir().join(format!("lamina_packer_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        // ~9 MB of incompressible-ish f64s: more than PAR_BATCH_BLOCKS blocks.
        let n = 1_150_000;
        let vals: Vec<f64> = (0..n)
            .map(|i| ((i * 7919) % 1_000_003) as f64 * 1.5)
            .collect();
        let w = write_f64_column(&dir, 0, &vals, None, CompressionCodec::Zstd).unwrap();
        let meta = ColumnMeta {
            name: "x".into(),
            col_type: crate::format_v2::ColType::F64,
            pg_oid: 701,
            nullable: true,
            encoding: w.encoding,
            codec: w.codec,
            has_nulls: false,
            data_bytes: w.data_bytes,
        };
        finalize_part_dir(&dir, n as u64, vec![], vec![meta], None).unwrap();
        let part = crate::format_v2::reader::PartReader::open(&dir).unwrap();
        let marks = part.marks(0).unwrap();
        let blocks: std::collections::BTreeSet<u64> =
            marks.iter().map(|m| m.block_offset).collect();
        assert!(blocks.len() > PAR_BATCH_BLOCKS, "{} blocks", blocks.len());
        let granules: Vec<usize> = (0..part.meta().granule_count as usize).collect();
        let arr = part.read_column_granules(0, &granules, n).unwrap();
        let a = arr
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .unwrap();
        assert!(a.values().iter().zip(&vals).all(|(x, y)| x == y));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn dictionary_builder_bails_and_sorts() {
        // Unique-ish: bails at the early checkpoint.
        let uniq: Vec<String> = (0..DICT_EARLY_BAIL_ROWS + 10)
            .map(|i| format!("{i}"))
            .collect();
        assert!(build_dictionary(uniq.len(), &|r| Some(uniq[r].as_str()), usize::MAX).is_none());
        // Over the entry cap.
        let vals: Vec<String> = (0..1000).map(|i| format!("v{}", i % 200)).collect();
        assert!(build_dictionary(vals.len(), &|r| Some(vals[r].as_str()), 100).is_none());
        // Sorted codes, nulls map to code 0 with a validity mask.
        let rows = [Some("b"), None, Some("a"), Some("b"), Some("c"), Some("a")];
        let rows: Vec<Option<&str>> = rows.iter().cycle().take(600).copied().collect();
        let d = build_dictionary(rows.len(), &|r| rows[r], usize::MAX).unwrap();
        assert_eq!(d.encoding, ColEncoding::DictU16);
        assert_eq!(d.vals, vec!["a", "b", "c"]);
        assert_eq!(&d.row_codes[..6], &[1, 0, 0, 1, 2, 0]);
        assert_eq!(
            &d.valid.as_deref().unwrap()[..6],
            &[true, false, true, true, true, true]
        );
    }
}
