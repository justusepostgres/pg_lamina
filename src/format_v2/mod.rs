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
//! - `col_<n>.lmm`: per-granule length zone maps of a `.lbin` length subcolumn.
//! - `part.bundle`: the small metadata files above (`primary.idx`, `.mrk`, `.mm`, `.lmrk`,
//!   `.lmm`) packed into one file. See [`bundle`].

pub(crate) mod block_cache;
pub(crate) mod bundle;
pub(crate) mod code_stats;
pub(crate) mod dict;
#[cfg(test)]
mod encoding_tests;
pub(crate) mod index;
pub(crate) mod int_dict;
pub(crate) mod raw;
pub(crate) mod reader;
pub(crate) mod token_index;
pub(crate) mod writer;

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use serde::{Deserialize, Serialize};

pub(crate) use lamina_core::format::*;

pub(crate) trait ColTypeExt: Sized {
    fn from_arrow(dt: &DataType) -> Result<Self, String>;
    fn to_arrow(self) -> DataType;
}

impl ColTypeExt for ColType {
    fn from_arrow(dt: &DataType) -> Result<Self, String> {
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

    fn to_arrow(self) -> DataType {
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
}

#[derive(Serialize, Deserialize)]
enum ColTypeJson {
    Bool,
    I16,
    I32,
    I64,
    F64,
    Date32,
    TsMicro,
    Utf8,
}

impl From<ColType> for ColTypeJson {
    fn from(ct: ColType) -> Self {
        match ct {
            ColType::Bool => Self::Bool,
            ColType::I16 => Self::I16,
            ColType::I32 => Self::I32,
            ColType::I64 => Self::I64,
            ColType::F64 => Self::F64,
            ColType::Date32 => Self::Date32,
            ColType::TsMicro => Self::TsMicro,
            ColType::Utf8 => Self::Utf8,
        }
    }
}

impl From<ColTypeJson> for ColType {
    fn from(ct: ColTypeJson) -> Self {
        match ct {
            ColTypeJson::Bool => Self::Bool,
            ColTypeJson::I16 => Self::I16,
            ColTypeJson::I32 => Self::I32,
            ColTypeJson::I64 => Self::I64,
            ColTypeJson::F64 => Self::F64,
            ColTypeJson::Date32 => Self::Date32,
            ColTypeJson::TsMicro => Self::TsMicro,
            ColTypeJson::Utf8 => Self::Utf8,
        }
    }
}

#[derive(Serialize, Deserialize)]
enum ColEncodingJson {
    Plain,
    DictU16,
    DictU32,
    FrameOfRef,
    IntDictU16,
    IntDictU32,
}

impl From<ColEncoding> for ColEncodingJson {
    fn from(e: ColEncoding) -> Self {
        match e {
            ColEncoding::Plain => Self::Plain,
            ColEncoding::DictU16 => Self::DictU16,
            ColEncoding::DictU32 => Self::DictU32,
            ColEncoding::FrameOfRef => Self::FrameOfRef,
            ColEncoding::IntDictU16 => Self::IntDictU16,
            ColEncoding::IntDictU32 => Self::IntDictU32,
        }
    }
}

impl From<ColEncodingJson> for ColEncoding {
    fn from(e: ColEncodingJson) -> Self {
        match e {
            ColEncodingJson::Plain => Self::Plain,
            ColEncodingJson::DictU16 => Self::DictU16,
            ColEncodingJson::DictU32 => Self::DictU32,
            ColEncodingJson::FrameOfRef => Self::FrameOfRef,
            ColEncodingJson::IntDictU16 => Self::IntDictU16,
            ColEncodingJson::IntDictU32 => Self::IntDictU32,
        }
    }
}

#[derive(Serialize, Deserialize)]
enum CompressionCodecJson {
    Lz4,
    Zstd,
}

impl From<CompressionCodec> for CompressionCodecJson {
    fn from(c: CompressionCodec) -> Self {
        match c {
            CompressionCodec::Lz4 => Self::Lz4,
            CompressionCodec::Zstd => Self::Zstd,
        }
    }
}

impl From<CompressionCodecJson> for CompressionCodec {
    fn from(c: CompressionCodecJson) -> Self {
        match c {
            CompressionCodecJson::Lz4 => Self::Lz4,
            CompressionCodecJson::Zstd => Self::Zstd,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct ColumnMetaJson {
    name: String,
    col_type: ColTypeJson,
    pg_oid: u32,
    nullable: bool,
    encoding: ColEncodingJson,
    codec: CompressionCodecJson,
    has_nulls: bool,
    data_bytes: u64,
}

impl From<&ColumnMeta> for ColumnMetaJson {
    fn from(c: &ColumnMeta) -> Self {
        Self {
            name: c.name.clone(),
            col_type: c.col_type.into(),
            pg_oid: c.pg_oid,
            nullable: c.nullable,
            encoding: c.encoding.into(),
            codec: c.codec.into(),
            has_nulls: c.has_nulls,
            data_bytes: c.data_bytes,
        }
    }
}

impl From<ColumnMetaJson> for ColumnMeta {
    fn from(c: ColumnMetaJson) -> Self {
        Self {
            name: c.name,
            col_type: c.col_type.into(),
            pg_oid: c.pg_oid,
            nullable: c.nullable,
            encoding: c.encoding.into(),
            codec: c.codec.into(),
            has_nulls: c.has_nulls,
            data_bytes: c.data_bytes,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct PartMetaJson {
    version: u32,
    row_count: u64,
    granule_rows: u32,
    granule_count: u32,
    sort_keys: Vec<usize>,
    columns: Vec<ColumnMetaJson>,
}

pub(crate) trait PartMetaExt: Sized {
    fn arrow_schema(&self) -> SchemaRef;
    fn encode(&self) -> Result<Vec<u8>, String>;
    fn decode(bytes: &[u8]) -> Result<Self, String>;
}

impl PartMetaExt for PartMeta {
    fn arrow_schema(&self) -> SchemaRef {
        let fields: Vec<Field> = self
            .columns
            .iter()
            .map(|c| Field::new(&c.name, c.col_type.to_arrow(), c.nullable))
            .collect();
        Arc::new(Schema::new(fields))
    }

    fn encode(&self) -> Result<Vec<u8>, String> {
        let json_meta = PartMetaJson {
            version: self.version,
            row_count: self.row_count,
            granule_rows: self.granule_rows,
            granule_count: self.granule_count,
            sort_keys: self.sort_keys.clone(),
            columns: self.columns.iter().map(ColumnMetaJson::from).collect(),
        };
        let json = serde_json::to_vec(&json_meta).map_err(|e| format!("encode part.meta: {e}"))?;
        let json_len =
            u32::try_from(json.len()).map_err(|_| "part.meta json overflows u32".to_string())?;
        let mut out = Vec::with_capacity(8 + json.len());
        out.extend_from_slice(FORMAT_MAGIC);
        out.extend_from_slice(&json_len.to_le_bytes());
        out.extend_from_slice(&json);
        Ok(out)
    }

    fn decode(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() < 8 || &bytes[..4] != FORMAT_MAGIC {
            return Err("invalid part.meta magic".into());
        }
        let len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        if bytes.len() - 8 < len {
            return Err("truncated part.meta".into());
        }
        let meta: PartMetaJson = serde_json::from_slice(&bytes[8..8 + len])
            .map_err(|e| format!("decode part.meta: {e}"))?;
        if meta.version != FORMAT_VERSION {
            return Err(format!("unsupported format_v2 version {}", meta.version));
        }
        Ok(Self {
            version: meta.version,
            row_count: meta.row_count,
            granule_rows: meta.granule_rows,
            granule_count: meta.granule_count,
            sort_keys: meta.sort_keys,
            columns: meta.columns.into_iter().map(ColumnMeta::from).collect(),
        })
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
