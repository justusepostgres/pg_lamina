//! Compact persisted Parquet schema (`PS01`) and per-segment zone-map statistics (`ZM01`)
//! stored transactionally alongside `lamina.tables` and `lamina.segments`.
//!
//! These payloads let fresh PostgreSQL backends discover table schemas, prune segments,
//! and answer metadata-only aggregates without reading Parquet footers from TOAST.

use std::{collections::HashMap, sync::Arc};

use datafusion::{
    arrow::datatypes::{DataType, Field, Schema, TimeUnit},
    common::{stats::Precision, ColumnStatistics, ScalarValue, Statistics},
    parquet::file::metadata::ParquetMetaDataReader,
};
use datafusion_datasource_parquet::metadata::DFParquetMetadata;

use crate::convert::Result;

const SCHEMA_MAGIC: &[u8; 4] = b"PS01";
const ZONE_MAP_MAGIC: &[u8; 4] = b"ZM01";
const MAX_STRING_STAT_BYTES: usize = 64;

const TYPE_NONE: u8 = 0;
const TYPE_BOOL: u8 = 1;
const TYPE_INT16: u8 = 2;
const TYPE_INT32: u8 = 3;
const TYPE_INT64: u8 = 4;
const TYPE_FLOAT64: u8 = 5;
const TYPE_DATE32: u8 = 6;
const TYPE_TIMESTAMP_MICROS: u8 = 7;
const TYPE_UTF8: u8 = 8;

const FLAG_NULL_EXACT: u8 = 0x01;
const FLAG_NULL_NONZERO: u8 = 0x02;
const FLAG_MIN_EXACT: u8 = 0x04;
const FLAG_MAX_EXACT: u8 = 0x08;

/// Extracted transactional metadata persisted on `lamina.segments`.
#[derive(Debug, Clone)]
pub(crate) struct SegmentMeta {
    pub byte_size: i64,
    pub row_count: i64,
    pub footer_len: i32,
    pub schema_hash: i64,
    pub zone_map: Vec<u8>,
    pub footer: Vec<u8>,
}

/// Deterministic 64-bit FNV-1a hash (stable across processes, restarts, and platforms).
pub(crate) fn fnv1a_64(bytes: &[u8]) -> i64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash as i64
}

fn data_type_tag(dt: &DataType) -> Result<u8> {
    Ok(match dt {
        DataType::Boolean => TYPE_BOOL,
        DataType::Int16 => TYPE_INT16,
        DataType::Int32 => TYPE_INT32,
        DataType::Int64 => TYPE_INT64,
        DataType::Float64 => TYPE_FLOAT64,
        DataType::Date32 => TYPE_DATE32,
        DataType::Timestamp(TimeUnit::Microsecond, None) => TYPE_TIMESTAMP_MICROS,
        DataType::Utf8 | DataType::Utf8View => TYPE_UTF8,
        _ => return Err(format!("unsupported Parquet schema type for PS01: {dt:?}").into()),
    })
}

fn tag_to_data_type(tag: u8, force_view_types: bool) -> Option<DataType> {
    Some(match tag {
        TYPE_BOOL => DataType::Boolean,
        TYPE_INT16 => DataType::Int16,
        TYPE_INT32 => DataType::Int32,
        TYPE_INT64 => DataType::Int64,
        TYPE_FLOAT64 => DataType::Float64,
        TYPE_DATE32 => DataType::Date32,
        TYPE_TIMESTAMP_MICROS => DataType::Timestamp(TimeUnit::Microsecond, None),
        TYPE_UTF8 => {
            if force_view_types {
                DataType::Utf8View
            } else {
                DataType::Utf8
            }
        }
        _ => return None,
    })
}

/// Encode an Arrow `Schema` (fields + schema metadata) into compact `PS01` bytes
/// and its deterministic 64-bit hash.
pub(crate) fn encode_parquet_schema(schema: &Schema) -> Result<(Vec<u8>, i64)> {
    let mut out = Vec::with_capacity(64 + schema.fields().len() * 24);
    out.extend_from_slice(SCHEMA_MAGIC);
    let num_fields =
        u16::try_from(schema.fields().len()).map_err(|_| "schema field count exceeds u16::MAX")?;
    out.extend_from_slice(&num_fields.to_le_bytes());

    for field in schema.fields() {
        let name = field.name().as_bytes();
        let name_len =
            u16::try_from(name.len()).map_err(|_| "field name length exceeds u16::MAX")?;
        out.extend_from_slice(&name_len.to_le_bytes());
        out.extend_from_slice(name);
        out.push(data_type_tag(field.data_type())?);
        out.push(u8::from(field.is_nullable()));
    }

    let mut meta_entries: Vec<(&String, &String)> = schema.metadata().iter().collect();
    meta_entries.sort_unstable_by(|a, b| a.0.cmp(b.0));
    let num_meta =
        u16::try_from(meta_entries.len()).map_err(|_| "schema metadata count exceeds u16::MAX")?;
    out.extend_from_slice(&num_meta.to_le_bytes());

    for (k, v) in meta_entries {
        let kb = k.as_bytes();
        let vb = v.as_bytes();
        let k_len =
            u16::try_from(kb.len()).map_err(|_| "schema metadata key length exceeds u16::MAX")?;
        let v_len =
            u32::try_from(vb.len()).map_err(|_| "schema metadata value length exceeds u32::MAX")?;
        out.extend_from_slice(&k_len.to_le_bytes());
        out.extend_from_slice(kb);
        out.extend_from_slice(&v_len.to_le_bytes());
        out.extend_from_slice(vb);
    }

    let hash = fnv1a_64(&out);
    Ok((out, hash))
}

struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn read_bytes(&mut self, n: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(n)?;
        if end > self.buf.len() {
            return None;
        }
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Some(slice)
    }

    fn read_u8(&mut self) -> Option<u8> {
        Some(self.read_bytes(1)?[0])
    }

    fn read_u16(&mut self) -> Option<u16> {
        Some(u16::from_le_bytes(self.read_bytes(2)?.try_into().ok()?))
    }

    fn read_u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.read_bytes(4)?.try_into().ok()?))
    }

    fn read_u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.read_bytes(8)?.try_into().ok()?))
    }

    fn read_i16(&mut self) -> Option<i16> {
        Some(i16::from_le_bytes(self.read_bytes(2)?.try_into().ok()?))
    }

    fn read_i32(&mut self) -> Option<i32> {
        Some(i32::from_le_bytes(self.read_bytes(4)?.try_into().ok()?))
    }

    fn read_i64(&mut self) -> Option<i64> {
        Some(i64::from_le_bytes(self.read_bytes(8)?.try_into().ok()?))
    }

    fn read_f64(&mut self) -> Option<f64> {
        Some(f64::from_le_bytes(self.read_bytes(8)?.try_into().ok()?))
    }

    fn is_eof(&self) -> bool {
        self.pos == self.buf.len()
    }
}

/// Decode `PS01` bytes back into an Arrow `Schema`.
pub(crate) fn decode_parquet_schema(bytes: &[u8], force_view_types: bool) -> Option<Schema> {
    let mut cur = Cursor::new(bytes);
    if cur.read_bytes(4)? != SCHEMA_MAGIC {
        return None;
    }
    let num_fields = usize::from(cur.read_u16()?);
    let mut fields = Vec::with_capacity(num_fields);
    for _ in 0..num_fields {
        let name_len = usize::from(cur.read_u16()?);
        let name = std::str::from_utf8(cur.read_bytes(name_len)?).ok()?;
        let tag = cur.read_u8()?;
        let nullable = cur.read_u8()? != 0;
        let dt = tag_to_data_type(tag, force_view_types)?;
        fields.push(Field::new(name, dt, nullable));
    }

    let num_meta = usize::from(cur.read_u16()?);
    let mut metadata = HashMap::with_capacity(num_meta);
    for _ in 0..num_meta {
        let k_len = usize::from(cur.read_u16()?);
        let k = std::str::from_utf8(cur.read_bytes(k_len)?).ok()?.to_owned();
        let v_len = usize::try_from(cur.read_u32()?).ok()?;
        let v = std::str::from_utf8(cur.read_bytes(v_len)?).ok()?.to_owned();
        metadata.insert(k, v);
    }

    if !cur.is_eof() {
        return None;
    }
    Some(Schema::new_with_metadata(fields, metadata))
}

fn scalar_encodable(val: &ScalarValue) -> Option<u8> {
    match val {
        ScalarValue::Boolean(Some(_)) => Some(TYPE_BOOL),
        ScalarValue::Int16(Some(_)) => Some(TYPE_INT16),
        ScalarValue::Int32(Some(_)) => Some(TYPE_INT32),
        ScalarValue::Int64(Some(_)) => Some(TYPE_INT64),
        ScalarValue::Float64(Some(v)) if !v.is_nan() => Some(TYPE_FLOAT64),
        ScalarValue::Date32(Some(_)) => Some(TYPE_DATE32),
        ScalarValue::TimestampMicrosecond(Some(_), None) => Some(TYPE_TIMESTAMP_MICROS),
        ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s))
            if s.len() <= MAX_STRING_STAT_BYTES =>
        {
            Some(TYPE_UTF8)
        }
        _ => None,
    }
}

fn encode_scalar(val: &ScalarValue, out: &mut Vec<u8>) {
    match val {
        ScalarValue::Boolean(Some(v)) => out.push(u8::from(*v)),
        ScalarValue::Int16(Some(v)) => out.extend_from_slice(&v.to_le_bytes()),
        ScalarValue::Int32(Some(v)) => out.extend_from_slice(&v.to_le_bytes()),
        ScalarValue::Int64(Some(v)) => out.extend_from_slice(&v.to_le_bytes()),
        ScalarValue::Float64(Some(v)) => out.extend_from_slice(&v.to_le_bytes()),
        ScalarValue::Date32(Some(v)) => out.extend_from_slice(&v.to_le_bytes()),
        ScalarValue::TimestampMicrosecond(Some(v), None) => out.extend_from_slice(&v.to_le_bytes()),
        ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)) => {
            let b = s.as_bytes();
            let len = b.len() as u16;
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(b);
        }
        _ => unreachable!("scalar_encodable must gate encode_scalar"),
    }
}

fn decode_scalar(cur: &mut Cursor<'_>, tag: u8, field_dt: &DataType) -> Option<ScalarValue> {
    Some(match (tag, field_dt) {
        (TYPE_BOOL, DataType::Boolean) => ScalarValue::Boolean(Some(cur.read_u8()? != 0)),
        (TYPE_INT16, DataType::Int16) => ScalarValue::Int16(Some(cur.read_i16()?)),
        (TYPE_INT32, DataType::Int32) => ScalarValue::Int32(Some(cur.read_i32()?)),
        (TYPE_INT64, DataType::Int64) => ScalarValue::Int64(Some(cur.read_i64()?)),
        (TYPE_FLOAT64, DataType::Float64) => ScalarValue::Float64(Some(cur.read_f64()?)),
        (TYPE_DATE32, DataType::Date32) => ScalarValue::Date32(Some(cur.read_i32()?)),
        (TYPE_TIMESTAMP_MICROS, DataType::Timestamp(TimeUnit::Microsecond, None)) => {
            ScalarValue::TimestampMicrosecond(Some(cur.read_i64()?), None)
        }
        (TYPE_UTF8, DataType::Utf8) => {
            let len = usize::from(cur.read_u16()?);
            let s = std::str::from_utf8(cur.read_bytes(len)?).ok()?.to_owned();
            ScalarValue::Utf8(Some(s))
        }
        (TYPE_UTF8, DataType::Utf8View) => {
            let len = usize::from(cur.read_u16()?);
            let s = std::str::from_utf8(cur.read_bytes(len)?).ok()?.to_owned();
            ScalarValue::Utf8View(Some(s))
        }
        _ => return None,
    })
}

/// Encode DataFusion `Statistics` into compact `ZM01` binary format.
pub(crate) fn encode_zone_map(stats: &Statistics) -> Result<Vec<u8>> {
    let num_rows = match stats.num_rows {
        Precision::Exact(n) => u64::try_from(n).map_err(|_| "row count overflow")?,
        _ => return Err("zone_map requires exact num_rows".into()),
    };
    let (has_total_bytes, total_bytes_val, total_bytes_exact) = match stats.total_byte_size {
        Precision::Exact(n) => (true, u64::try_from(n).unwrap_or(0), true),
        Precision::Inexact(n) => (true, u64::try_from(n).unwrap_or(0), false),
        Precision::Absent => (false, 0, false),
    };
    let num_cols = u16::try_from(stats.column_statistics.len())
        .map_err(|_| "column count exceeds u16::MAX")?;

    let mut out = Vec::with_capacity(24 + stats.column_statistics.len() * 10);
    out.extend_from_slice(ZONE_MAP_MAGIC);
    out.extend_from_slice(&num_rows.to_le_bytes());
    let byte_flags: u8 = if !has_total_bytes {
        0
    } else if total_bytes_exact {
        2
    } else {
        1
    };
    out.push(byte_flags);
    out.extend_from_slice(&total_bytes_val.to_le_bytes());
    out.extend_from_slice(&num_cols.to_le_bytes());

    for col in &stats.column_statistics {
        let mut flags = 0u8;
        let null_val = match col.null_count {
            Precision::Exact(0) => {
                flags |= FLAG_NULL_EXACT;
                None
            }
            Precision::Exact(n) => {
                flags |= FLAG_NULL_EXACT | FLAG_NULL_NONZERO;
                Some(u64::try_from(n).unwrap_or(u64::MAX))
            }
            _ => None,
        };

        let min_exact = match &col.min_value {
            Precision::Exact(v) => scalar_encodable(v).map(|tag| (tag, v)),
            _ => None,
        };
        let max_exact = match &col.max_value {
            Precision::Exact(v) => scalar_encodable(v).map(|tag| (tag, v)),
            _ => None,
        };

        let mut type_tag = TYPE_NONE;
        if let Some((tag, _)) = min_exact {
            type_tag = tag;
            flags |= FLAG_MIN_EXACT;
        }
        if let Some((tag, _)) = max_exact {
            if type_tag == TYPE_NONE || type_tag == tag {
                type_tag = tag;
                flags |= FLAG_MAX_EXACT;
            }
        }
        flags |= type_tag << 4;
        out.push(flags);

        if let Some(n) = null_val {
            out.extend_from_slice(&n.to_le_bytes());
        }
        if (flags & FLAG_MIN_EXACT) != 0 {
            encode_scalar(min_exact.unwrap().1, &mut out);
        }
        if (flags & FLAG_MAX_EXACT) != 0 {
            encode_scalar(max_exact.unwrap().1, &mut out);
        }
    }

    Ok(out)
}

/// Decode `ZM01` bytes into DataFusion `Statistics` aligned to `schema`.
pub(crate) fn decode_zone_map(bytes: &[u8], schema: &Schema) -> Option<Statistics> {
    let mut cur = Cursor::new(bytes);
    if cur.read_bytes(4)? != ZONE_MAP_MAGIC {
        return None;
    }
    let num_rows = usize::try_from(cur.read_u64()?).ok()?;
    let byte_flags = cur.read_u8()?;
    let total_bytes_raw = usize::try_from(cur.read_u64()?).ok()?;
    let total_byte_size = match byte_flags {
        0 => Precision::Absent,
        1 => Precision::Inexact(total_bytes_raw),
        2 => Precision::Exact(total_bytes_raw),
        _ => return None,
    };
    let num_cols = usize::from(cur.read_u16()?);
    if num_cols != schema.fields().len() {
        return None;
    }

    let mut column_statistics = Vec::with_capacity(num_cols);
    for field in schema.fields() {
        let flags = cur.read_u8()?;
        let type_tag = flags >> 4;

        let null_count = if (flags & FLAG_NULL_EXACT) != 0 {
            if (flags & FLAG_NULL_NONZERO) != 0 {
                Precision::Exact(usize::try_from(cur.read_u64()?).ok()?)
            } else {
                Precision::Exact(0)
            }
        } else {
            Precision::Absent
        };

        let min_value = if (flags & FLAG_MIN_EXACT) != 0 {
            Precision::Exact(decode_scalar(&mut cur, type_tag, field.data_type())?)
        } else {
            Precision::Absent
        };
        let max_value = if (flags & FLAG_MAX_EXACT) != 0 {
            Precision::Exact(decode_scalar(&mut cur, type_tag, field.data_type())?)
        } else {
            Precision::Absent
        };

        column_statistics.push(ColumnStatistics {
            null_count,
            max_value,
            min_value,
            sum_value: Precision::Absent,
            distinct_count: Precision::Absent,
            byte_size: Precision::Absent,
        });
    }

    if !cur.is_eof() {
        return None;
    }

    Some(Statistics {
        num_rows: Precision::Exact(num_rows),
        total_byte_size,
        column_statistics,
    })
}

/// Extract `SegmentMeta` (byte size, row count, footer bytes, and `ZM01` zone map)
/// directly from a freshly written Parquet segment buffer.
pub(crate) fn extract_segment_meta(
    parquet_bytes: &[u8],
    schema: &Schema,
    schema_hash: i64,
) -> Result<SegmentMeta> {
    if parquet_bytes.len() < 8 || &parquet_bytes[parquet_bytes.len() - 4..] != b"PAR1" {
        return Err("invalid Parquet segment trailer".into());
    }
    let footer_len = u32::from_le_bytes(
        parquet_bytes[parquet_bytes.len() - 8..parquet_bytes.len() - 4].try_into()?,
    ) as usize;
    let footer_total = footer_len
        .checked_add(8)
        .ok_or("Parquet footer length overflow")?;
    if footer_total > parquet_bytes.len() {
        return Err("Parquet footer length exceeds segment size".into());
    }
    let footer_start = parquet_bytes.len() - footer_total;
    let footer = parquet_bytes[footer_start..].to_vec();
    let metadata = ParquetMetaDataReader::decode_metadata(&footer[..footer_len])?;
    let row_count = metadata.file_metadata().num_rows();
    if row_count < 0 {
        return Err("negative row count in Parquet metadata".into());
    }
    let schema_arc = Arc::new(schema.clone());
    let stats = DFParquetMetadata::statistics_from_parquet_metadata(&metadata, &schema_arc)?;
    let zone_map = encode_zone_map(&stats)?;

    Ok(SegmentMeta {
        byte_size: i64::try_from(parquet_bytes.len())?,
        row_count,
        footer_len: i32::try_from(footer_len)?,
        schema_hash,
        zone_map,
        footer,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::{
        arrow::{
            array::{
                BooleanArray, Date32Array, Float64Array, Int16Array, Int32Array, Int64Array,
                StringArray, TimestampMicrosecondArray,
            },
            record_batch::RecordBatch,
        },
        parquet::arrow::ArrowWriter,
    };

    fn sample_schema() -> Schema {
        Schema::new_with_metadata(
            vec![
                Field::new("b", DataType::Boolean, true),
                Field::new("s", DataType::Int16, true),
                Field::new("i", DataType::Int32, true),
                Field::new("big", DataType::Int64, true),
                Field::new("f", DataType::Float64, true),
                Field::new("d", DataType::Date32, true),
                Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
                Field::new("short_t", DataType::Utf8, true),
                Field::new("long_t", DataType::Utf8, true),
                Field::new("all_null", DataType::Int32, true),
            ],
            HashMap::from([(
                crate::convert::SORT_COLUMNS_METADATA.to_owned(),
                "[\"i\",\"d\"]".to_owned(),
            )]),
        )
    }

    #[test]
    fn schema_round_trip_and_hash_stability() {
        let schema = sample_schema();
        let (encoded, hash1) = encode_parquet_schema(&schema).unwrap();
        let (encoded2, hash2) = encode_parquet_schema(&schema).unwrap();
        assert_eq!(encoded, encoded2);
        assert_eq!(hash1, hash2);

        let decoded_utf8 = decode_parquet_schema(&encoded, false).unwrap();
        assert_eq!(decoded_utf8, schema);

        let decoded_view = decode_parquet_schema(&encoded, true).unwrap();
        assert_eq!(decoded_view.field(7).data_type(), &DataType::Utf8View);
        assert_eq!(decoded_view.field(8).data_type(), &DataType::Utf8View);
        assert_eq!(decoded_view.metadata(), schema.metadata());
    }

    #[test]
    fn zone_map_extraction_matches_datafusion_and_handles_edge_cases() {
        let schema = Arc::new(sample_schema());
        let long_str = "x".repeat(120);
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
                Arc::new(Int16Array::from(vec![Some(-5), Some(12), Some(0)])),
                Arc::new(Int32Array::from(vec![Some(10), Some(20), Some(30)])),
                Arc::new(Int64Array::from(vec![Some(100), None, Some(500)])),
                Arc::new(Float64Array::from(vec![
                    Some(1.5),
                    Some(f64::NAN),
                    Some(3.5),
                ])),
                Arc::new(Date32Array::from(vec![Some(15887), Some(15917), None])),
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(1_373_846_400_000_000),
                    Some(1_373_932_800_000_000),
                    None,
                ])),
                Arc::new(StringArray::from(vec![Some("alpha"), Some("zeta"), None])),
                Arc::new(StringArray::from(vec![
                    Some(long_str.as_str()),
                    Some("short"),
                    None,
                ])),
                Arc::new(Int32Array::from(vec![None, None, None])),
            ],
        )
        .unwrap();

        let mut writer = ArrowWriter::try_new(Vec::new(), schema.clone(), None).unwrap();
        writer.write(&batch).unwrap();
        let bytes = writer.into_inner().unwrap();

        let (schema_bytes, hash) = encode_parquet_schema(&schema).unwrap();
        let meta = extract_segment_meta(&bytes, &schema, hash).unwrap();
        assert_eq!(meta.byte_size, bytes.len() as i64);
        assert_eq!(meta.row_count, 3);
        assert_eq!(meta.footer.len(), meta.footer_len as usize + 8);

        let view_schema = decode_parquet_schema(&schema_bytes, true).unwrap();
        let decoded = decode_zone_map(&meta.zone_map, &view_schema).unwrap();
        assert_eq!(decoded.num_rows, Precision::Exact(3));

        // Int32 column `i`: 0 nulls, min 10, max 30
        assert_eq!(decoded.column_statistics[2].null_count, Precision::Exact(0));
        assert_eq!(
            decoded.column_statistics[2].min_value,
            Precision::Exact(ScalarValue::Int32(Some(10)))
        );
        assert_eq!(
            decoded.column_statistics[2].max_value,
            Precision::Exact(ScalarValue::Int32(Some(30)))
        );

        // Date32 column `d`: 1 null, min 15887, max 15917
        assert_eq!(decoded.column_statistics[5].null_count, Precision::Exact(1));
        assert_eq!(
            decoded.column_statistics[5].min_value,
            Precision::Exact(ScalarValue::Date32(Some(15887)))
        );
        assert_eq!(
            decoded.column_statistics[5].max_value,
            Precision::Exact(ScalarValue::Date32(Some(15917)))
        );

        // Short string column `short_t`: decoded as Utf8View when schema uses Utf8View
        assert_eq!(
            decoded.column_statistics[7].min_value,
            Precision::Exact(ScalarValue::Utf8View(Some("alpha".to_owned())))
        );
        assert_eq!(
            decoded.column_statistics[7].max_value,
            Precision::Exact(ScalarValue::Utf8View(Some("zeta".to_owned())))
        );

        // Long string max (> 64 bytes) is omitted (Absent) so zone_map stays inline.
        assert_eq!(decoded.column_statistics[8].max_value, Precision::Absent);

        // All-null column: null_count = 3, min/max = Absent
        assert_eq!(decoded.column_statistics[9].null_count, Precision::Exact(3));
        assert_eq!(decoded.column_statistics[9].min_value, Precision::Absent);
        assert_eq!(decoded.column_statistics[9].max_value, Precision::Absent);
    }

    #[test]
    fn zone_map_empty_segment_round_trip() {
        let schema = Arc::new(sample_schema());
        let batch = RecordBatch::new_empty(schema.clone());
        let mut writer = ArrowWriter::try_new(Vec::new(), schema.clone(), None).unwrap();
        writer.write(&batch).unwrap();
        let bytes = writer.into_inner().unwrap();

        let (_, hash) = encode_parquet_schema(&schema).unwrap();
        let meta = extract_segment_meta(&bytes, &schema, hash).unwrap();
        assert_eq!(meta.row_count, 0);
        let decoded = decode_zone_map(&meta.zone_map, &schema).unwrap();
        assert_eq!(decoded.num_rows, Precision::Exact(0));
    }
}
