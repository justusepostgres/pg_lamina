//! Schema normalization, column coercion, and sort-key resolution for Format v2 ingestion.

use std::{collections::BTreeSet, sync::Arc};

use arrow::{
    array::{
        Array, ArrayRef, BinaryArray, Date32Array, Int16Array, Int32Array, Int64Array,
        LargeBinaryArray, StringArray, StringBuilder, TimestampMicrosecondArray, UInt16Array,
        UInt32Array,
    },
    compute::{cast, cast_with_options, CastOptions},
    datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit},
};

use crate::convert::{
    schema::{self, SourceColumn},
    Result,
};

type AsyncError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Debug, Clone)]
pub(crate) enum IngestFormat {
    Parquet,
    Csv { has_header: bool, delimiter: u8 },
    Tsv { has_header: bool },
}

pub fn ingest_file(
    _path: &str,
    _destination: &str,
    _raw_sort_keys: &[String],
    _schema_table: Option<pgrx::pg_sys::Oid>,
    format: IngestFormat,
) -> Result<i64> {
    Err(format!("unsupported format {format:?} in native v2 ingest; use ingest_parquet()").into())
}

pub(crate) fn normalize_arrow_type(dt: &DataType) -> Result<(DataType, u32)> {
    Ok(match dt {
        DataType::Boolean => (DataType::Boolean, 16),
        DataType::Int8 | DataType::Int16 | DataType::UInt8 => (DataType::Int16, 21),
        DataType::Int32 | DataType::UInt16 => (DataType::Int32, 23),
        DataType::Int64 | DataType::UInt32 | DataType::UInt64 => (DataType::Int64, 20),
        DataType::Float16 | DataType::Float32 | DataType::Float64 => (DataType::Float64, 701),
        DataType::Date32 | DataType::Date64 => (DataType::Date32, 1082),
        DataType::Timestamp(_, _) => (DataType::Timestamp(TimeUnit::Microsecond, None), 1114),
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::FixedSizeBinary(_)
        | DataType::Null => (DataType::Utf8, 25),
        DataType::Dictionary(_, value_type) => normalize_arrow_type(value_type)?,
        other => {
            return Err(format!(
                "unsupported input column type {other:?}; supported: boolean, integers, floats, date, timestamp, text/binary"
            )
            .into())
        }
    })
}

/// Convert an input Arrow column into the target `pg_lamina` Arrow `DataType`.
/// Handles Parquet/ClickBench physical representations such as `Binary` strings,
/// `UInt16` days-since-epoch -> `Date32`, and `Int64` epoch seconds -> `Timestamp`.
pub(crate) fn coerce_column(
    col: &ArrayRef,
    target_dt: &DataType,
) -> std::result::Result<ArrayRef, AsyncError> {
    if col.data_type() == target_dt {
        return Ok(col.clone());
    }
    let strict_cast = CastOptions {
        safe: false,
        ..Default::default()
    };
    match (col.data_type(), target_dt) {
        (DataType::Binary, DataType::Utf8) => {
            if let Ok(casted) = cast_with_options(col.as_ref(), target_dt, &strict_cast) {
                return Ok(casted);
            }
            let bin = col
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or("expected BinaryArray")?;
            let mut builder = StringBuilder::with_capacity(bin.len(), bin.value_data().len());
            for i in 0..bin.len() {
                if bin.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value(String::from_utf8_lossy(bin.value(i)));
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        (DataType::LargeBinary, DataType::Utf8) => {
            if let Ok(casted) = cast_with_options(col.as_ref(), target_dt, &strict_cast) {
                return Ok(casted);
            }
            let bin = col
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .ok_or("expected LargeBinaryArray")?;
            let mut builder = StringBuilder::with_capacity(bin.len(), bin.value_data().len());
            for i in 0..bin.len() {
                if bin.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value(String::from_utf8_lossy(bin.value(i)));
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        (DataType::UInt16, DataType::Date32) => {
            let arr = col
                .as_any()
                .downcast_ref::<UInt16Array>()
                .ok_or("expected UInt16Array")?;
            let out: Date32Array = arr.iter().map(|v| v.map(i32::from)).collect();
            Ok(Arc::new(out))
        }
        (DataType::Int16, DataType::Date32) => {
            let arr = col
                .as_any()
                .downcast_ref::<Int16Array>()
                .ok_or("expected Int16Array")?;
            let out: Date32Array = arr.iter().map(|v| v.map(i32::from)).collect();
            Ok(Arc::new(out))
        }
        (DataType::Int32, DataType::Date32) => {
            let arr = col
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or("expected Int32Array")?;
            let out: Date32Array = arr.iter().collect();
            Ok(Arc::new(out))
        }
        (DataType::Int64, DataType::Timestamp(TimeUnit::Microsecond, None)) => {
            let arr = col
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("expected Int64Array")?;
            // ClickBench Parquet encodes EventTime as Unix epoch seconds (i64 ~ 1.37e9).
            // Values with |v| < 1e11 are seconds; larger magnitudes are already microseconds.
            let out: TimestampMicrosecondArray = arr
                .iter()
                .map(|opt| {
                    opt.map(|v| {
                        if v.abs() < 100_000_000_000 {
                            v.saturating_mul(1_000_000)
                        } else {
                            v
                        }
                    })
                })
                .collect();
            Ok(Arc::new(out))
        }
        (DataType::UInt32, DataType::Timestamp(TimeUnit::Microsecond, None)) => {
            let arr = col
                .as_any()
                .downcast_ref::<UInt32Array>()
                .ok_or("expected UInt32Array")?;
            let out: TimestampMicrosecondArray = arr
                .iter()
                .map(|opt| opt.map(|v| i64::from(v) * 1_000_000))
                .collect();
            Ok(Arc::new(out))
        }
        (DataType::Int32, DataType::Timestamp(TimeUnit::Microsecond, None)) => {
            let arr = col
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or("expected Int32Array")?;
            let out: TimestampMicrosecondArray = arr
                .iter()
                .map(|opt| opt.map(|v| i64::from(v) * 1_000_000))
                .collect();
            Ok(Arc::new(out))
        }
        _ => Ok(cast(col.as_ref(), target_dt)?),
    }
}

pub(crate) fn resolve_columns_and_mapping(
    input_schema: &Schema,
    explicit: Option<&[SourceColumn]>,
) -> Result<(Vec<SourceColumn>, Vec<usize>, SchemaRef)> {
    if let Some(target_cols) = explicit {
        // Match target columns to input columns: exact name -> case-insensitive name -> positional.
        let mut indices = Vec::with_capacity(target_cols.len());
        let mut all_matched_by_name = true;
        for col in target_cols {
            if let Ok(idx) = input_schema.index_of(&col.name) {
                indices.push(idx);
            } else if let Some((idx, _)) = input_schema
                .fields()
                .iter()
                .enumerate()
                .find(|(_, f)| f.name().eq_ignore_ascii_case(&col.name))
            {
                indices.push(idx);
            } else {
                all_matched_by_name = false;
                break;
            }
        }
        if !all_matched_by_name {
            if input_schema.fields().len() == target_cols.len() {
                indices = (0..target_cols.len()).collect();
            } else {
                return Err(format!(
                    "input column count ({}) does not match schema_table column count ({})",
                    input_schema.fields().len(),
                    target_cols.len()
                )
                .into());
            }
        }
        let arrow_schema = schema::source_arrow_schema(target_cols)?;
        return Ok((target_cols.to_vec(), indices, arrow_schema));
    }

    if input_schema.fields().is_empty() {
        return Err("zero-column input files are unsupported".into());
    }

    // Lowercase inferred names if there are no case-only collisions so unquoted SQL
    // matches PostgreSQL/DataFusion identifier folding semantics.
    let lower_set: BTreeSet<String> = input_schema
        .fields()
        .iter()
        .map(|f| f.name().to_ascii_lowercase())
        .collect();
    let fold_lowercase = lower_set.len() == input_schema.fields().len();

    let mut cols = Vec::with_capacity(input_schema.fields().len());
    let mut fields = Vec::with_capacity(input_schema.fields().len());
    let mut indices = Vec::with_capacity(input_schema.fields().len());

    for (idx, field) in input_schema.fields().iter().enumerate() {
        let (target_dt, type_oid) = normalize_arrow_type(field.data_type())?;
        let name = if fold_lowercase {
            field.name().to_ascii_lowercase()
        } else {
            field.name().clone()
        };
        cols.push(SourceColumn {
            name: name.clone(),
            type_oid,
            arrow_type: schema::arrow_type_name(&target_dt)?.to_owned(),
        });
        fields.push(Field::new(name, target_dt, true));
        indices.push(idx);
    }

    Ok((cols, indices, Arc::new(Schema::new(fields))))
}

/// Resolve user-supplied `sort_keys` against the target schema (exact match first,
/// then case-insensitive fallback so `ARRAY['CounterID','EventDate','UserID']`
/// matches lowercase `counterid`, `eventdate`, `userid`).
pub(crate) fn resolve_sort_keys(
    raw_keys: &[String],
    target_schema: &Schema,
) -> Result<Vec<String>> {
    let mut resolved = Vec::with_capacity(raw_keys.len());
    for key in raw_keys {
        if target_schema.index_of(key).is_ok() {
            resolved.push(key.clone());
        } else if let Some(field) = target_schema
            .fields()
            .iter()
            .find(|f| f.name().eq_ignore_ascii_case(key))
        {
            resolved.push(field.name().clone());
        } else {
            return Err(format!("sort key column '{key}' not found in target schema").into());
        }
    }
    Ok(resolved)
}
