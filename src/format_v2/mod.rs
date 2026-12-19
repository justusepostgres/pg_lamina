//! Native granular columnar format (`format_version = 2`).
//!
//! Each immutable part is a directory containing:
//! - `part.meta`: magic `LMN2` + schema, sort keys, row count, granule count, column encodings.
//! - `primary.idx`: sparse primary-key index (first row of every 8,192-row granule).
//! - `col_<n>.bin`: compressed block stream (64 KiB+ uncompressed blocks, LZ4 or Zstd-1).
//! - `col_<n>.mrk`: per-granule `(block_offset, compressed_len, uncompressed_len, in_block_offset, granule_len)`.
//! - `col_<n>.mm`: per-granule `(null_count, min, max)` zone maps.
//! - `col_<n>.dict`: optional lexicographically sorted dictionary for `DictU16` / `DictU32`
//!   string columns: block-compressed `LDK3` (front-coded, with per-code counts) above
//!   4,096 entries, else one Zstd frame. Older `LDK2` and unsorted monolithic dictionaries
//!   remain read-compatible. See [`dict`].
//! - `col_<n>.lbin` + `col_<n>.lmrk`: optional per-row string length subcolumn (char + byte lengths).
//! - `col_<n>.tidx`: optional ASCII-alpha token inverted index over an `LDK3` dictionary
//!   (exact `LIKE '%needle%'` code sets without scanning the dictionary). See [`token_index`].
//! - `col_<n>.idict`: sorted integer dictionary (`IDK1`) for `IntDictU16` / `IntDictU32`
//!   integer-family columns. See [`int_dict`].
//! - `col_<n>.hgrn`: exact granule postings of heavy wide-span dictionary codes. See
//!   [`code_stats`].
//! - `col_<n>.dups`: repeated values of a near-unique integer column (`LDP1`). See
//!   [`dup_index`].
//! - `col_<n>.lmm`: per-granule length zone maps of a `.lbin` length subcolumn.
//! - `col_<n>.nemp`: sparse non-empty row bitmask of a mostly empty string column. See
//!   [`non_empty`].
//! - `part.bundle`: the small metadata files above (`primary.idx`, `.mrk`, `.mm`, `.lmrk`,
//!   `.lmm`, `.dups`, `.hgrn`, `.nemp`) packed into one file. See [`bundle`].

pub(crate) mod block_cache;
pub(crate) mod bundle;
pub(crate) mod code_stats;
pub(crate) mod dict;
pub(crate) mod dup_index;
#[cfg(test)]
mod encoding_tests;
pub(crate) mod index;
pub(crate) mod int_dict;
pub(crate) mod non_empty;
pub(crate) mod raw;
pub(crate) mod reader;
pub(crate) mod token_index;
pub(crate) mod writer;

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use serde::{Deserialize, Serialize};

pub(crate) const FORMAT_MAGIC: &[u8; 4] = b"LMN2";
pub(crate) const FORMAT_VERSION: u32 = 1;
pub(crate) const GRANULE_ROWS: usize = 8_192;
pub(crate) const TARGET_BLOCK_BYTES: usize = 256 * 1024;
pub(crate) const MARK_ENTRY_BYTES: usize = 24;
pub(crate) const FIXED_ZM_ENTRY_BYTES: usize = 36;
pub(crate) const STRING_ZM_PREFIX_LEN: usize = 16;
pub(crate) const STRING_ZM_ENTRY_BYTES: usize = 4 + 2 + 2 + STRING_ZM_PREFIX_LEN * 2; // 40 bytes
pub(crate) const BLOOM_BYTES_PER_GRANULE: usize = 8192; // 65,536 bits (8 KiB) per 8,192-row granule

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum ColType {
    Bool,
    I16,
    I32,
    I64,
    F64,
    Date32,
    TsMicro,
    Utf8,
}

impl ColType {
    pub(crate) fn from_arrow(dt: &DataType) -> Result<Self, String> {
        match dt {
            DataType::Boolean => Ok(Self::Bool),
            DataType::Int16 => Ok(Self::I16),
            DataType::Int32 => Ok(Self::I32),
            DataType::Int64 => Ok(Self::I64),
            DataType::Float64 => Ok(Self::F64),
            DataType::Date32 => Ok(Self::Date32),
            DataType::Timestamp(TimeUnit::Microsecond, None) => Ok(Self::TsMicro),
            DataType::Utf8 => Ok(Self::Utf8),
            other => Err(format!("unsupported v2 column type: {other:?}")),
        }
    }

    pub(crate) fn to_arrow(self) -> DataType {
        match self {
            Self::Bool => DataType::Boolean,
            Self::I16 => DataType::Int16,
            Self::I32 => DataType::Int32,
            Self::I64 => DataType::Int64,
            Self::F64 => DataType::Float64,
            Self::Date32 => DataType::Date32,
            Self::TsMicro => DataType::Timestamp(TimeUnit::Microsecond, None),
            Self::Utf8 => DataType::Utf8,
        }
    }

    pub(crate) fn default_pg_oid(self) -> u32 {
        match self {
            Self::Bool => 16,
            Self::I16 => 21,
            Self::I32 => 23,
            Self::I64 => 20,
            Self::F64 => 701,
            Self::Date32 => 1082,
            Self::TsMicro => 1114,
            Self::Utf8 => 25,
        }
    }

    /// Byte width of an integer-family column's native values (`None` for `Bool`, `F64`,
    /// `Utf8`).
    pub(crate) fn native_int_width(self) -> Option<usize> {
        match self {
            Self::I16 => Some(2),
            Self::I32 | Self::Date32 => Some(4),
            Self::I64 | Self::TsMicro => Some(8),
            _ => None,
        }
    }

    pub(crate) fn is_fixed_width(self) -> bool {
        !matches!(self, Self::Utf8)
    }

    /// Default codec: Zstd gives compact disk footprint (~10 GB on ClickBench, beating
    /// ClickHouse on Cold EBS I/O); sparse/dict UTF-8 columns auto-switch to LZ4 in writer.rs.
    pub(crate) fn default_codec(self) -> CompressionCodec {
        CompressionCodec::Zstd
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum ColEncoding {
    Plain = 0,
    /// String column: `u16` LE codes into `col_<n>.dict`.
    DictU16 = 1,
    /// String column: `u32` LE codes into `col_<n>.dict` (high-cardinality dictionaries).
    DictU32 = 2,
    /// Integer column (`I16`/`I32`/`I64`/`Date32`/`TsMicro`): per-granule frame of reference.
    /// Each value is stored as `(v - base) / scale` in 0, 1, 2, 4 or 8 bytes; see
    /// [`raw::decode_for_granule`] for the exact granule layout.
    FrameOfRef = 3,
    /// Integer-family column: `u16` LE codes into the sorted `col_<n>.idict` (`IDK1`).
    IntDictU16 = 4,
    /// Integer-family column: `u32` LE codes into the sorted `col_<n>.idict` (`IDK1`).
    IntDictU32 = 5,
}

impl ColEncoding {
    /// Code width in bytes of an integer dictionary encoding.
    #[inline]
    pub(crate) fn int_dict_width(self) -> Option<usize> {
        match self {
            Self::IntDictU16 => Some(2),
            Self::IntDictU32 => Some(4),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum CompressionCodec {
    Lz4,
    Zstd,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ColumnMeta {
    pub(crate) name: String,
    pub(crate) col_type: ColType,
    pub(crate) pg_oid: u32,
    pub(crate) nullable: bool,
    pub(crate) encoding: ColEncoding,
    pub(crate) codec: CompressionCodec,
    pub(crate) has_nulls: bool,
    pub(crate) data_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct PartMeta {
    pub(crate) version: u32,
    pub(crate) row_count: u64,
    pub(crate) granule_rows: u32,
    pub(crate) granule_count: u32,
    pub(crate) sort_keys: Vec<usize>,
    pub(crate) columns: Vec<ColumnMeta>,
}

impl PartMeta {
    pub(crate) fn arrow_schema(&self) -> SchemaRef {
        let fields: Vec<Field> = self
            .columns
            .iter()
            .map(|c| Field::new(&c.name, c.col_type.to_arrow(), c.nullable))
            .collect();
        Arc::new(Schema::new(fields))
    }

    pub(crate) fn granule_row_count(&self, granule: usize) -> usize {
        let start = granule * self.granule_rows as usize;
        let rem = (self.row_count as usize).saturating_sub(start);
        rem.min(self.granule_rows as usize)
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>, String> {
        let json = serde_json::to_vec(self).map_err(|e| format!("encode part.meta: {e}"))?;
        let mut out = Vec::with_capacity(8 + json.len());
        out.extend_from_slice(FORMAT_MAGIC);
        out.extend_from_slice(&(json.len() as u32).to_le_bytes());
        out.extend_from_slice(&json);
        Ok(out)
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() < 8 || &bytes[..4] != FORMAT_MAGIC {
            return Err("invalid part.meta magic".into());
        }
        let len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        if bytes.len() < 8 + len {
            return Err("truncated part.meta".into());
        }
        let meta: Self = serde_json::from_slice(&bytes[8..8 + len])
            .map_err(|e| format!("decode part.meta: {e}"))?;
        if meta.version != FORMAT_VERSION {
            return Err(format!("unsupported format_v2 version {}", meta.version));
        }
        Ok(meta)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MarkEntry {
    pub(crate) block_offset: u64,
    pub(crate) compressed_len: u32,
    pub(crate) uncompressed_len: u32,
    pub(crate) offset_in_block: u32,
    pub(crate) granule_len: u32,
}

impl MarkEntry {
    pub(crate) fn write_to(&self, buf: &mut Vec<u8>) {
        buf.extend_from_slice(&self.block_offset.to_le_bytes());
        buf.extend_from_slice(&self.compressed_len.to_le_bytes());
        buf.extend_from_slice(&self.uncompressed_len.to_le_bytes());
        buf.extend_from_slice(&self.offset_in_block.to_le_bytes());
        buf.extend_from_slice(&self.granule_len.to_le_bytes());
    }

    pub(crate) fn read_from(slice: &[u8]) -> Self {
        Self {
            block_offset: u64::from_le_bytes(slice[0..8].try_into().unwrap()),
            compressed_len: u32::from_le_bytes(slice[8..12].try_into().unwrap()),
            uncompressed_len: u32::from_le_bytes(slice[12..16].try_into().unwrap()),
            offset_in_block: u32::from_le_bytes(slice[16..20].try_into().unwrap()),
            granule_len: u32::from_le_bytes(slice[20..24].try_into().unwrap()),
        }
    }
}

pub(crate) fn compress_block(codec: CompressionCodec, raw: &[u8]) -> Result<Vec<u8>, String> {
    match codec {
        CompressionCodec::Lz4 => Ok(lz4_flex::block::compress(raw)),
        CompressionCodec::Zstd => {
            zstd::bulk::compress(raw, 1).map_err(|e| format!("zstd compress failed: {e}"))
        }
    }
}

pub(crate) fn decompress_block(
    codec: CompressionCodec,
    compressed: &[u8],
    uncompressed_len: usize,
) -> Result<Vec<u8>, String> {
    match codec {
        CompressionCodec::Lz4 => lz4_flex::block::decompress(compressed, uncompressed_len)
            .map_err(|e| format!("lz4 decompress failed: {e}")),
        CompressionCodec::Zstd => zstd::bulk::decompress(compressed, uncompressed_len)
            .map_err(|e| format!("zstd decompress failed: {e}")),
    }
}

#[inline]
pub(crate) fn col_bin_name(col_idx: usize) -> String {
    format!("col_{col_idx}.bin")
}

#[inline]
pub(crate) fn col_mrk_name(col_idx: usize) -> String {
    format!("col_{col_idx}.mrk")
}

#[inline]
pub(crate) fn col_mm_name(col_idx: usize) -> String {
    format!("col_{col_idx}.mm")
}

#[inline]
pub(crate) fn col_dict_name(col_idx: usize) -> String {
    format!("col_{col_idx}.dict")
}

#[inline]
pub(crate) fn col_lbin_name(col_idx: usize) -> String {
    format!("col_{col_idx}.lbin")
}

#[inline]
pub(crate) fn col_lmrk_name(col_idx: usize) -> String {
    format!("col_{col_idx}.lmrk")
}

#[inline]
pub(crate) fn col_tidx_name(col_idx: usize) -> String {
    format!("col_{col_idx}.tidx")
}

#[inline]
pub(crate) fn col_idict_name(col_idx: usize) -> String {
    format!("col_{col_idx}.idict")
}

#[inline]
pub(crate) fn col_hgrn_name(col_idx: usize) -> String {
    format!("col_{col_idx}.hgrn")
}

#[inline]
pub(crate) fn col_dups_name(col_idx: usize) -> String {
    format!("col_{col_idx}.dups")
}

#[inline]
pub(crate) fn col_nemp_name(col_idx: usize) -> String {
    format!("col_{col_idx}.nemp")
}

#[inline]
pub(crate) fn col_lmm_name(col_idx: usize) -> String {
    format!("col_{col_idx}.lmm")
}

/// Append `v` as an unsigned LEB128 varint (1 byte for `0..=127`).
#[inline]
pub(crate) fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// Encoded size of `v` as a varint.
#[inline]
pub(crate) fn varint_len(v: u64) -> usize {
    (64 - (v | 1).leading_zeros() as usize).div_ceil(7)
}

/// Read one varint at `*pos`, advancing it. `None` when truncated or longer than 10 bytes.
#[inline]
pub(crate) fn get_varint(buf: &[u8], pos: &mut usize) -> Option<u64> {
    let mut v = 0u64;
    let mut shift = 0u32;
    loop {
        let b = *buf.get(*pos)?;
        *pos += 1;
        if shift == 63 && b > 1 {
            return None;
        }
        v |= ((b & 0x7F) as u64) << shift;
        if b & 0x80 == 0 {
            return Some(v);
        }
        shift += 7;
        if shift > 63 {
            return None;
        }
    }
}

#[inline]
pub(crate) fn col_bf_name(col_idx: usize) -> String {
    format!("col_{col_idx}.bf")
}
