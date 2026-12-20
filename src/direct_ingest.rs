//! Schema normalization, column coercion, and sort-key resolution for Format v2 ingestion.

use std::{collections::BTreeSet, path::PathBuf, sync::Arc};

use arrow::{
    array::{
        Array, ArrayRef, BinaryArray, BinaryViewArray, Date32Array, FixedSizeBinaryArray,
        Int16Array, Int32Array, Int64Array, LargeBinaryArray, StringArray, StringBuilder,
        TimestampMicrosecondArray, UInt16Array, UInt32Array,
    },
    compute::{cast_with_options, CastOptions},
    datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit},
};

use crate::convert::{
    schema::{self, SourceColumn},
    Result,
};

type AsyncError = Box<dyn std::error::Error + Send + Sync>;

pub(crate) fn validate_supported_parquet_type(dt: &DataType) -> Result<()> {
    match dt {
        DataType::FixedSizeBinary(w) if *w <= 0 => {
            Err(format!("unsupported zero-width FixedSizeBinary({w}) Parquet column").into())
        }
        DataType::Dictionary(_, value_type) => validate_supported_parquet_type(value_type),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => validate_supported_parquet_type(field.data_type()),
        DataType::Struct(fields) => {
            for f in fields {
                validate_supported_parquet_type(f.data_type())?;
            }
            Ok(())
        }
        DataType::RunEndEncoded(_, values) => validate_supported_parquet_type(values.data_type()),
        _ => Ok(()),
    }
}

pub(crate) fn normalize_arrow_type(dt: &DataType) -> Result<(DataType, u32)> {
    validate_supported_parquet_type(dt)?;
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

fn validate_no_nul_bytes(arr: &ArrayRef) -> std::result::Result<(), AsyncError> {
    let str_arr = arr
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or("expected StringArray for NUL byte validation")?;
    if str_arr.null_count() == str_arr.len() {
        return Ok(());
    }
    if str_arr.null_count() == 0 {
        let offsets = str_arr.value_offsets();
        let start = offsets[0] as usize;
        let end = offsets[str_arr.len()] as usize;
        if memchr::memchr(0, &str_arr.value_data()[start..end]).is_some() {
            return Err(
                "string column contains NUL (0x00) byte, which is unsupported by PostgreSQL text/jsonb"
                    .into(),
            );
        }
        return Ok(());
    }
    for i in 0..str_arr.len() {
        if str_arr.is_valid(i) && memchr::memchr(0, str_arr.value(i).as_bytes()).is_some() {
            return Err(
                "string column contains NUL (0x00) byte, which is unsupported by PostgreSQL text/jsonb"
                    .into(),
            );
        }
    }
    Ok(())
}

/// Convert an input Arrow column into the target `pg_lamina` Arrow `DataType`.
/// Handles common Parquet physical representations such as `Binary` strings,
/// `UInt16` days-since-epoch -> `Date32`, and `Int64` Unix epoch timestamps.
pub(crate) fn coerce_column(
    col: &ArrayRef,
    target_dt: &DataType,
) -> std::result::Result<ArrayRef, AsyncError> {
    let out = coerce_column_inner(col, target_dt)?;
    if target_dt == &DataType::Utf8 {
        validate_no_nul_bytes(&out)?;
    }
    Ok(out)
}

fn coerce_column_inner(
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
        (DataType::BinaryView, DataType::Utf8) => {
            if let Ok(casted) = cast_with_options(col.as_ref(), target_dt, &strict_cast) {
                return Ok(casted);
            }
            let bin = col
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .ok_or("expected BinaryViewArray")?;
            let mut builder = StringBuilder::with_capacity(bin.len(), bin.len().saturating_mul(16));
            for i in 0..bin.len() {
                if bin.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value(String::from_utf8_lossy(bin.value(i)));
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        (DataType::FixedSizeBinary(byte_width), DataType::Utf8) => {
            let fsb = col
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .ok_or("expected FixedSizeBinaryArray")?;
            let data_cap = fsb.len().saturating_mul((*byte_width).max(0) as usize);
            let mut builder = StringBuilder::with_capacity(fsb.len(), data_cap);
            for i in 0..fsb.len() {
                if fsb.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value(String::from_utf8_lossy(fsb.value(i)));
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        (DataType::Dictionary(_, value_dt), DataType::Utf8)
            if matches!(
                value_dt.as_ref(),
                DataType::FixedSizeBinary(_)
                    | DataType::Binary
                    | DataType::LargeBinary
                    | DataType::BinaryView
            ) =>
        {
            let unpacked = cast_with_options(col.as_ref(), value_dt.as_ref(), &strict_cast)?;
            coerce_column_inner(&unpacked, target_dt)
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
            // Normalize raw integer Unix epoch timestamps to microseconds:
            //   |v| < 1e11 => seconds      (* 1_000_000)
            //   |v| < 1e14 => milliseconds (* 1_000)
            //   otherwise  => microseconds (unchanged)
            let mut vals = Vec::with_capacity(arr.len());
            for i in 0..arr.len() {
                if arr.is_null(i) {
                    vals.push(None);
                } else {
                    let v = arr.value(i);
                    let abs = v.unsigned_abs();
                    let scaled = if abs < 100_000_000_000 {
                        v.checked_mul(1_000_000)
                            .ok_or("timestamp conversion overflow")?
                    } else if abs < 100_000_000_000_000 {
                        v.checked_mul(1_000)
                            .ok_or("timestamp conversion overflow")?
                    } else {
                        v
                    };
                    vals.push(Some(scaled));
                }
            }
            let out: TimestampMicrosecondArray = vals.into_iter().collect();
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
        _ => Ok(cast_with_options(col.as_ref(), target_dt, &strict_cast)?),
    }
}

fn match_schema_by_name(
    input_schema: &Schema,
    names: &[&str],
    file_label: &str,
) -> Result<Option<Vec<usize>>> {
    let mut indices = Vec::with_capacity(names.len());
    let mut used = vec![false; input_schema.fields().len()];
    for &name in names {
        let exact: Vec<usize> = input_schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| f.name() == name)
            .map(|(i, _)| i)
            .collect();
        let idx = if exact.len() > 1 {
            return Err(format!("duplicate column '{name}' in '{file_label}'").into());
        } else if exact.len() == 1 {
            exact[0]
        } else {
            let ci: Vec<usize> = input_schema
                .fields()
                .iter()
                .enumerate()
                .filter(|(_, f)| f.name().eq_ignore_ascii_case(name))
                .map(|(i, _)| i)
                .collect();
            if ci.len() > 1 {
                return Err(format!(
                    "ambiguous column '{name}' in '{file_label}' (multiple case-insensitive matches)"
                )
                .into());
            } else if ci.len() == 1 {
                ci[0]
            } else {
                return Ok(None);
            }
        };
        if used[idx] {
            return Err(format!(
                "duplicate or case-colliding target mapping for column '{name}' in '{file_label}'"
            )
            .into());
        }
        used[idx] = true;
        indices.push(idx);
    }
    Ok(Some(indices))
}

pub(crate) fn resolve_columns_for_files(
    file_paths: &[PathBuf],
    file_schemas: &[SchemaRef],
    explicit: Option<&[SourceColumn]>,
) -> Result<(Vec<SourceColumn>, Vec<Vec<usize>>, SchemaRef)> {
    if file_schemas.is_empty() {
        return Err("no parquet files found".into());
    }
    if file_paths.len() != file_schemas.len() {
        return Err("internal error: file path and schema count mismatch".into());
    }

    let first_label = file_paths[0].display().to_string();
    let num_files = file_schemas.len();

    if let Some(target_cols) = explicit {
        if target_cols.is_empty() {
            return Err("zero-column schema_table is unsupported".into());
        }
        let target_names: Vec<&str> = target_cols.iter().map(|c| c.name.as_str()).collect();
        let mut per_file_indices: Vec<Vec<usize>> = Vec::with_capacity(num_files);

        if let Some(first_indices) =
            match_schema_by_name(&file_schemas[0], &target_names, &first_label)?
        {
            per_file_indices.push(first_indices);
            for (fpath, fschema) in file_paths[1..].iter().zip(&file_schemas[1..]) {
                let label = fpath.display().to_string();
                let indices = match_schema_by_name(fschema, &target_names, &label)?.ok_or_else(
                    || {
                        format!(
                            "parquet schema mismatch in '{label}': missing one or more schema_table columns"
                        )
                    },
                )?;
                per_file_indices.push(indices);
            }
        } else {
            let first_fields = file_schemas[0].fields();
            if first_fields.len() != target_cols.len() {
                return Err(format!(
                    "input column count ({}) in '{first_label}' does not match schema_table column count ({})",
                    first_fields.len(),
                    target_cols.len()
                )
                .into());
            }
            let first_names: Vec<&str> = first_fields.iter().map(|f| f.name().as_str()).collect();
            let unique_first: BTreeSet<&str> = first_names.iter().copied().collect();
            if unique_first.len() != first_names.len() {
                return Err(format!("duplicate column name in '{first_label}'").into());
            }
            per_file_indices.push((0..target_cols.len()).collect());

            for (fpath, fschema) in file_paths[1..].iter().zip(&file_schemas[1..]) {
                let label = fpath.display().to_string();
                if fschema.fields().len() != target_cols.len() {
                    return Err(format!(
                        "input column count ({}) in '{label}' does not match schema_table column count ({})",
                        fschema.fields().len(),
                        target_cols.len()
                    )
                    .into());
                }
                let indices = match_schema_by_name(fschema, &first_names, &label)?.ok_or_else(
                    || {
                        format!(
                            "parquet schema mismatch in '{label}': columns do not match '{first_label}'"
                        )
                    },
                )?;
                per_file_indices.push(indices);
            }
        }

        for (fschema, f_indices) in file_schemas.iter().zip(per_file_indices.iter()) {
            for &col_idx in f_indices {
                validate_supported_parquet_type(fschema.field(col_idx).data_type())?;
            }
        }
        let mut col_file_indices = vec![Vec::with_capacity(num_files); target_cols.len()];
        for f_indices in &per_file_indices {
            for (c, &idx) in f_indices.iter().enumerate() {
                col_file_indices[c].push(idx);
            }
        }
        let arrow_schema = schema::source_arrow_schema(target_cols)?;
        return Ok((target_cols.to_vec(), col_file_indices, arrow_schema));
    }

    // Inferred schema (`schema_table` is `None`): validate every file matches `files[0]`.
    let first_exact: BTreeSet<&str> = file_schemas[0]
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    if first_exact.len() != file_schemas[0].fields().len() {
        return Err(format!("duplicate column name in '{first_label}'").into());
    }
    let (target_cols, first_indices, target_schema) =
        resolve_columns_and_mapping(&file_schemas[0], None)?;
    let lower_set: BTreeSet<String> = file_schemas[0]
        .fields()
        .iter()
        .map(|f| f.name().to_ascii_lowercase())
        .collect();
    let fold_lowercase = lower_set.len() == file_schemas[0].fields().len();

    let mut per_file_indices: Vec<Vec<usize>> = Vec::with_capacity(num_files);
    per_file_indices.push(first_indices);

    for (fpath, fschema) in file_paths[1..].iter().zip(&file_schemas[1..]) {
        let label = fpath.display().to_string();
        if fschema.fields().len() != target_cols.len() {
            return Err(format!(
                "parquet schema column count mismatch in '{label}': expected {} columns matching '{first_label}', got {}",
                target_cols.len(),
                fschema.fields().len()
            )
            .into());
        }
        if fold_lowercase {
            let f_lower: BTreeSet<String> = fschema
                .fields()
                .iter()
                .map(|f| f.name().to_ascii_lowercase())
                .collect();
            if f_lower.len() != fschema.fields().len() {
                return Err(format!("duplicate normalized column name in '{label}'").into());
            }
        } else {
            let f_exact: BTreeSet<&str> =
                fschema.fields().iter().map(|f| f.name().as_str()).collect();
            if f_exact.len() != fschema.fields().len() {
                return Err(format!("duplicate column name in '{label}'").into());
            }
        }

        let mut f_indices = Vec::with_capacity(target_cols.len());
        for (col_ord, target_col) in target_cols.iter().enumerate() {
            let (f_idx, field) = fschema
                .fields()
                .iter()
                .enumerate()
                .find(|(_, f)| {
                    if fold_lowercase {
                        f.name().eq_ignore_ascii_case(&target_col.name)
                    } else {
                        f.name() == &target_col.name
                    }
                })
                .ok_or_else(|| {
                    format!(
                        "parquet schema mismatch in '{label}': missing column '{}' (expected from '{first_label}')",
                        target_col.name
                    )
                })?;

            let (norm_dt, norm_oid) = normalize_arrow_type(field.data_type())?;
            let expected_dt = target_schema.field(col_ord).data_type();
            if &norm_dt != expected_dt || norm_oid != target_col.type_oid {
                return Err(format!(
                    "parquet schema type mismatch in '{label}' for column '{}': expected {:?} (oid {}), got {:?} (oid {})",
                    target_col.name, expected_dt, target_col.type_oid, norm_dt, norm_oid
                )
                .into());
            }
            f_indices.push(f_idx);
        }
        per_file_indices.push(f_indices);
    }

    let mut col_file_indices = vec![Vec::with_capacity(num_files); target_cols.len()];
    for f_indices in &per_file_indices {
        for (c, &idx) in f_indices.iter().enumerate() {
            col_file_indices[c].push(idx);
        }
    }

    Ok((target_cols, col_file_indices, target_schema))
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
        for &idx in &indices {
            validate_supported_parquet_type(input_schema.field(idx).data_type())?;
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
            attnum: None,
            atttypmod: None,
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

/// Right-pad a `StringArray` with ASCII spaces `' '` (`0x20`) to `width` UTF-8 characters
/// for PostgreSQL `char(N)` (`bpchar`, OID 1042) storage semantics, rejecting values whose
/// trimmed length exceeds `width`.
pub(crate) fn pad_bpchar_array(
    arr: &ArrayRef,
    width: usize,
) -> std::result::Result<ArrayRef, AsyncError> {
    let str_arr = arr
        .as_any()
        .downcast_ref::<arrow::array::StringArray>()
        .ok_or("expected StringArray for bpchar padding")?;
    let mut builder = StringBuilder::with_capacity(str_arr.len(), str_arr.len() * width);
    let mut buf = String::new();
    for i in 0..str_arr.len() {
        if str_arr.is_null(i) {
            builder.append_null();
            continue;
        }
        let s = str_arr.value(i);
        let char_len = if s.is_ascii() {
            s.len()
        } else {
            s.chars().count()
        };
        if char_len <= width {
            buf.clear();
            buf.push_str(s);
            for _ in char_len..width {
                buf.push(' ');
            }
            builder.append_value(&buf);
        } else {
            let cut = s
                .char_indices()
                .nth(width)
                .map(|(idx, _)| idx)
                .unwrap_or(s.len());
            if s[cut..].bytes().all(|b| b == b' ') {
                builder.append_value(&s[..cut]);
            } else {
                return Err(format!("value too long for type character({width})").into());
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

/// Enforce PostgreSQL `varchar(N)` (`character varying(N)`, OID 1043) width semantics on a
/// `StringArray`: preserve values up to `width` UTF-8 characters without right-padding, truncate
/// trailing ASCII spaces `' '` past `width`, and reject non-space characters past `width`.
pub(crate) fn enforce_varchar_array(
    arr: &ArrayRef,
    width: usize,
) -> std::result::Result<ArrayRef, AsyncError> {
    let str_arr = arr
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or("expected StringArray for varchar width check")?;

    let all_within_width = str_arr.iter().all(|opt| {
        opt.is_none_or(|s| {
            let char_len = if s.is_ascii() {
                s.len()
            } else {
                s.chars().count()
            };
            char_len <= width
        })
    });
    if all_within_width {
        return Ok(arr.clone());
    }

    let mut builder = StringBuilder::with_capacity(str_arr.len(), str_arr.value_data().len());
    for i in 0..str_arr.len() {
        if str_arr.is_null(i) {
            builder.append_null();
            continue;
        }
        let s = str_arr.value(i);
        let char_len = if s.is_ascii() {
            s.len()
        } else {
            s.chars().count()
        };
        if char_len <= width {
            builder.append_value(s);
        } else {
            let cut = s
                .char_indices()
                .nth(width)
                .map(|(idx, _)| idx)
                .unwrap_or(s.len());
            if s[cut..].bytes().all(|b| b == b' ') {
                builder.append_value(&s[..cut]);
            } else {
                return Err(format!("value too long for type character varying({width})").into());
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{BooleanArray, Float64Array, NullArray};

    #[test]
    fn test_pad_bpchar_array_padding_utf8_and_overflow() {
        let input: ArrayRef = Arc::new(StringArray::from(vec![
            Some("x"),
            Some("yz"),
            Some(""),
            Some("abcd"),
            Some("ab    "),
            Some("é"),
            None,
        ]));
        let padded = pad_bpchar_array(&input, 4).unwrap();
        let sa = padded.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(sa.value(0), "x   ");
        assert_eq!(sa.value(1), "yz  ");
        assert_eq!(sa.value(2), "    ");
        assert_eq!(sa.value(3), "abcd");
        assert_eq!(sa.value(4), "ab  ");
        assert_eq!(sa.value(5), "é   ");
        assert!(sa.is_null(6));

        let too_long: ArrayRef = Arc::new(StringArray::from(vec![Some("abcde")]));
        let err = pad_bpchar_array(&too_long, 4).unwrap_err().to_string();
        assert!(err.contains("character(4)"), "unexpected err: {err}");
    }

    #[test]
    fn test_enforce_varchar_array_truncation_utf8_and_overflow() {
        // Fast path: all strings <= width
        let short: ArrayRef = Arc::new(StringArray::from(vec![
            Some("ab"),
            Some("ab  "),
            Some("éé"),
            Some(""),
            None,
        ]));
        let out_short = enforce_varchar_array(&short, 4).unwrap();
        let sa_short = out_short.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(sa_short.value(0), "ab");
        assert_eq!(sa_short.value(1), "ab  ");
        assert_eq!(sa_short.value(2), "éé");
        assert_eq!(sa_short.value(3), "");
        assert!(sa_short.is_null(4));

        // Trailing ASCII spaces past width are truncated; shorter values stay unpadded.
        let padded_spaces: ArrayRef = Arc::new(StringArray::from(vec![
            Some("ab"),
            Some("abcd  "),
            Some("éééé  "),
            None,
        ]));
        let out_trunc = enforce_varchar_array(&padded_spaces, 4).unwrap();
        let sa_trunc = out_trunc.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(sa_trunc.value(0), "ab");
        assert_eq!(sa_trunc.value(1), "abcd");
        assert_eq!(sa_trunc.value(2), "éééé");
        assert!(sa_trunc.is_null(3));

        // Non-space characters past width raise PostgreSQL-matching error.
        for bad in ["abcde", "ééééé", "abcd\t"] {
            let arr: ArrayRef = Arc::new(StringArray::from(vec![Some(bad)]));
            let err = enforce_varchar_array(&arr, 4).unwrap_err().to_string();
            assert_eq!(err, "value too long for type character varying(4)");
        }
    }

    #[test]
    fn test_coerce_column_strict_cast_rejects_overflows_and_invalid_parses() {
        // i64 -> Int32 overflow
        let i64_over: ArrayRef = Arc::new(Int64Array::from(vec![Some(42), Some(5_000_000_000)]));
        assert!(coerce_column(&i64_over, &DataType::Int32).is_err());

        // i32 -> Int16 overflow
        let i32_over: ArrayRef = Arc::new(Int32Array::from(vec![Some(42), Some(100_000)]));
        assert!(coerce_column(&i32_over, &DataType::Int16).is_err());

        // f64 -> Int64 overflow / NaN / +/-Inf
        for bad_f in [1e30, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let f_arr: ArrayRef = Arc::new(Float64Array::from(vec![Some(12.0), Some(bad_f)]));
            assert!(
                coerce_column(&f_arr, &DataType::Int64).is_err(),
                "expected strict cast error for f64({bad_f}) -> Int64"
            );
        }

        // Invalid Utf8 parses to Int32 / Date32 / Timestamp / Boolean
        let bad_int: ArrayRef = Arc::new(StringArray::from(vec![Some("42"), Some("not_an_int")]));
        assert!(coerce_column(&bad_int, &DataType::Int32).is_err());

        let bad_date: ArrayRef = Arc::new(StringArray::from(vec![
            Some("2024-01-01"),
            Some("not-a-date"),
        ]));
        assert!(coerce_column(&bad_date, &DataType::Date32).is_err());

        let bad_ts: ArrayRef = Arc::new(StringArray::from(vec![
            Some("2024-01-01 00:00:00"),
            Some("not-a-ts"),
        ]));
        assert!(coerce_column(&bad_ts, &DataType::Timestamp(TimeUnit::Microsecond, None)).is_err());

        let bad_bool: ArrayRef = Arc::new(StringArray::from(vec![Some("true"), Some("maybe")]));
        assert!(coerce_column(&bad_bool, &DataType::Boolean).is_err());

        // Valid casts still succeed
        let ok_int: ArrayRef = Arc::new(StringArray::from(vec![Some("42"), None]));
        let c_int = coerce_column(&ok_int, &DataType::Int32).unwrap();
        let i_arr = c_int.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(i_arr.value(0), 42);
        assert!(i_arr.is_null(1));

        let ok_bool: ArrayRef = Arc::new(StringArray::from(vec![Some("true"), Some("false")]));
        let c_bool = coerce_column(&ok_bool, &DataType::Boolean).unwrap();
        let b_arr = c_bool.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(b_arr.value(0));
        assert!(!b_arr.value(1));

        // Binary invalid UTF-8 lossy fallback is preserved
        let bin: ArrayRef = Arc::new(BinaryArray::from(vec![
            Some(b"ok".as_slice()),
            Some(b"\xff\xfe".as_slice()),
            None,
        ]));
        let c_bin = coerce_column(&bin, &DataType::Utf8).unwrap();
        let s_arr = c_bin.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(s_arr.value(0), "ok");
        assert_eq!(s_arr.value(1), "\u{FFFD}\u{FFFD}");
        assert!(s_arr.is_null(2));

        // NullArray -> Utf8 preserves nulls
        let null_arr: ArrayRef = Arc::new(NullArray::new(2));
        let c_null = coerce_column(&null_arr, &DataType::Utf8).unwrap();
        assert_eq!(c_null.null_count(), 2);

        // Int64(i64::MIN) -> Timestamp does not panic
        let ts_min: ArrayRef =
            Arc::new(Int64Array::from(vec![Some(i64::MIN), Some(1_700_000_000)]));
        let c_ts =
            coerce_column(&ts_min, &DataType::Timestamp(TimeUnit::Microsecond, None)).unwrap();
        let ts_arr = c_ts
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(ts_arr.value(0), i64::MIN);
        assert_eq!(ts_arr.value(1), 1_700_000_000_000_000);
    }

    #[test]
    fn test_resolve_columns_for_files_validation_and_per_file_indices() {
        let p0 = PathBuf::from("f0.parquet");
        let p1 = PathBuf::from("f1.parquet");

        // Swapped column order without schema_table resolves per-file indices
        let s_id_name = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let s_name_id = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("id", DataType::Int32, true),
        ]));
        let (cols, idx_map, _) = resolve_columns_for_files(
            &[p0.clone(), p1.clone()],
            &[s_id_name.clone(), s_name_id.clone()],
            None,
        )
        .unwrap();
        assert_eq!(cols.len(), 2);
        assert_eq!(idx_map, vec![vec![0, 1], vec![1, 0]]);

        // Renamed column -> error
        let s_id_extra = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("extra", DataType::Utf8, true),
        ]));
        assert!(resolve_columns_for_files(
            &[p0.clone(), p1.clone()],
            &[s_id_name.clone(), s_id_extra.clone()],
            None
        )
        .is_err());

        // Missing column -> error
        let s_id_only = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
        assert!(resolve_columns_for_files(
            &[p0.clone(), p1.clone()],
            &[s_id_name.clone(), s_id_only.clone()],
            None
        )
        .is_err());

        // Incompatible / widening type (Int32 vs Int64) -> error
        let s_id_i64 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        assert!(resolve_columns_for_files(
            &[p0.clone(), p1.clone()],
            &[s_id_name.clone(), s_id_i64.clone()],
            None
        )
        .is_err());

        // Duplicate normalized column names -> error
        let s_dup_ci = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("ID", DataType::Utf8, true),
        ]));
        assert!(resolve_columns_for_files(
            &[p0.clone(), p1.clone()],
            &[s_id_name.clone(), s_dup_ci],
            None
        )
        .is_err());

        // With schema_table: swapped order succeeds; renamed/missing column fails
        let explicit = vec![
            SourceColumn {
                name: "id".to_owned(),
                type_oid: 23,
                arrow_type: "Int32".to_owned(),
                attnum: Some(1),
                atttypmod: None,
            },
            SourceColumn {
                name: "name".to_owned(),
                type_oid: 25,
                arrow_type: "Utf8".to_owned(),
                attnum: Some(2),
                atttypmod: None,
            },
        ];
        let (_, explicit_map, _) = resolve_columns_for_files(
            &[p0.clone(), p1.clone()],
            &[s_id_name.clone(), s_name_id],
            Some(&explicit),
        )
        .unwrap();
        assert_eq!(explicit_map, vec![vec![0, 1], vec![1, 0]]);
        assert!(resolve_columns_for_files(
            &[p0.clone(), p1.clone()],
            &[s_id_name.clone(), s_id_extra],
            Some(&explicit),
        )
        .is_err());
        assert!(
            resolve_columns_for_files(&[p0, p1], &[s_id_name, s_id_only], Some(&explicit),)
                .is_err()
        );
    }

    #[test]
    fn test_coerce_column_fixed_size_binary_to_utf8() {
        let fsb = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            [
                Some(b"abcd".as_slice()),
                Some(b"\xff\xfeok".as_slice()),
                None,
                Some(b"ab  ".as_slice()),
            ]
            .into_iter(),
            4,
        )
        .unwrap();
        let col: ArrayRef = Arc::new(fsb);
        let coerced = coerce_column(&col, &DataType::Utf8).unwrap();
        let sa = coerced.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(sa.len(), 4);
        assert_eq!(sa.value(0), "abcd");
        assert_eq!(sa.value(1), "\u{FFFD}\u{FFFD}ok");
        assert!(sa.is_null(2));
        assert_eq!(sa.value(3), "ab  ");

        // Dictionary(_, FixedSizeBinary(_)) -> Utf8
        let keys = Int32Array::from(vec![Some(0), Some(1), None, Some(3)]);
        let dict = arrow::array::DictionaryArray::<arrow::datatypes::Int32Type>::try_new(
            keys,
            col.clone(),
        )
        .unwrap();
        let dict_col: ArrayRef = Arc::new(dict);
        let dict_coerced = coerce_column(&dict_col, &DataType::Utf8).unwrap();
        let dict_sa = dict_coerced.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(dict_sa.value(0), "abcd");
        assert_eq!(dict_sa.value(1), "\u{FFFD}\u{FFFD}ok");
        assert!(dict_sa.is_null(2));
        assert_eq!(dict_sa.value(3), "ab  ");

        // Non-Utf8 target rejects cleanly without panicking.
        assert!(coerce_column(&col, &DataType::Int32).is_err());
    }

    #[test]
    fn test_reject_zero_width_fixed_size_binary_preflight() {
        let p0 = PathBuf::from("f0.parquet");
        let p1 = PathBuf::from("f1.parquet");
        let dict_fsb0 = DataType::Dictionary(
            Box::new(DataType::Int32),
            Box::new(DataType::FixedSizeBinary(0)),
        );

        // normalize_arrow_type rejects FixedSizeBinary(<=0) directly and inside Dictionary.
        for bad_dt in [
            DataType::FixedSizeBinary(0),
            DataType::FixedSizeBinary(-1),
            dict_fsb0.clone(),
        ] {
            let err = normalize_arrow_type(&bad_dt).unwrap_err().to_string();
            assert!(
                err.contains("FixedSizeBinary("),
                "expected explicit FixedSizeBinary error, got: {err}"
            );
        }

        let explicit = vec![
            SourceColumn {
                name: "id".to_owned(),
                type_oid: 23,
                arrow_type: "Int32".to_owned(),
                attnum: Some(1),
                atttypmod: None,
            },
            SourceColumn {
                name: "val".to_owned(),
                type_oid: 25,
                arrow_type: "Utf8".to_owned(),
                attnum: Some(2),
                atttypmod: None,
            },
        ];

        for bad_dt in [DataType::FixedSizeBinary(0), dict_fsb0] {
            let s_bad = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("val", bad_dt.clone(), true),
            ]));
            let s_ok = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("val", DataType::FixedSizeBinary(4), true),
            ]));

            // Single file: inferred & explicit schema_table both reject.
            let err_inf = resolve_columns_for_files(&[p0.clone()], &[s_bad.clone()], None)
                .unwrap_err()
                .to_string();
            assert!(err_inf.contains("FixedSizeBinary(0)"), "got: {err_inf}");

            let err_exp =
                resolve_columns_for_files(&[p0.clone()], &[s_bad.clone()], Some(&explicit))
                    .unwrap_err()
                    .to_string();
            assert!(err_exp.contains("FixedSizeBinary(0)"), "got: {err_exp}");

            // Multi-file glob where second file introduces FixedSizeBinary(0): both paths reject.
            let err_multi_inf = resolve_columns_for_files(
                &[p0.clone(), p1.clone()],
                &[s_ok.clone(), s_bad.clone()],
                None,
            )
            .unwrap_err()
            .to_string();
            assert!(
                err_multi_inf.contains("FixedSizeBinary(0)"),
                "got: {err_multi_inf}"
            );

            let err_multi_exp = resolve_columns_for_files(
                &[p0.clone(), p1.clone()],
                &[s_ok, s_bad],
                Some(&explicit),
            )
            .unwrap_err()
            .to_string();
            assert!(
                err_multi_exp.contains("FixedSizeBinary(0)"),
                "got: {err_multi_exp}"
            );
        }
    }

    #[test]
    fn test_coerce_column_rejects_embedded_nul_bytes_across_string_and_binary_types() {
        use arrow::array::{DictionaryArray, LargeStringArray, StringViewArray};
        use arrow::datatypes::Int32Type;

        let assert_nul_rejected = |col: ArrayRef, label: &str| {
            let err = coerce_column(&col, &DataType::Utf8)
                .expect_err(&format!("expected NUL error for {label}"))
                .to_string();
            assert!(
                err.contains("NUL (0x00)"),
                "expected NUL (0x00) message for {label}, got: {err}"
            );
        };

        // Utf8, LargeUtf8, Utf8View (both non-null and with NULLs)
        assert_nul_rejected(
            Arc::new(StringArray::from(vec![Some("ok"), Some("a\0b")])),
            "Utf8 no-null",
        );
        assert_nul_rejected(
            Arc::new(StringArray::from(vec![None, Some("\0"), Some("clean")])),
            "Utf8 with-null",
        );
        assert_nul_rejected(
            Arc::new(LargeStringArray::from(vec![Some("x\0y"), None])),
            "LargeUtf8",
        );
        assert_nul_rejected(
            Arc::new(StringViewArray::from(vec![Some("clean"), Some("v\0z")])),
            "Utf8View",
        );

        // Binary, LargeBinary, BinaryView (including invalid UTF-8 + NUL)
        assert_nul_rejected(
            Arc::new(BinaryArray::from(vec![
                Some(b"ok".as_slice()),
                Some(b"x\x00y".as_slice()),
            ])),
            "Binary valid-utf8",
        );
        assert_nul_rejected(
            Arc::new(BinaryArray::from(vec![
                None,
                Some(b"\xff\x00\xfe".as_slice()),
            ])),
            "Binary invalid-utf8",
        );
        assert_nul_rejected(
            Arc::new(LargeBinaryArray::from(vec![Some(b"lb\x00".as_slice())])),
            "LargeBinary",
        );
        assert_nul_rejected(
            Arc::new(BinaryViewArray::from(vec![
                Some(b"ok".as_slice()),
                Some(b"\xfe\x00".as_slice()),
            ])),
            "BinaryView",
        );

        // FixedSizeBinary
        let fsb_nul = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            [Some(b"ok12".as_slice()), Some(b"z\x00w!".as_slice()), None].into_iter(),
            4,
        )
        .unwrap();
        assert_nul_rejected(Arc::new(fsb_nul), "FixedSizeBinary");

        // Dictionary(_, Binary) (valid UTF-8 with NUL, and invalid UTF-8 with NUL)
        let dict_bin_vals: ArrayRef = Arc::new(BinaryArray::from(vec![
            Some(b"clean".as_slice()),
            Some(b"x\x00y".as_slice()),
            Some(b"\xff\x00\xfe".as_slice()),
        ]));
        let dict_bin_valid = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), Some(1)]),
            dict_bin_vals.clone(),
        )
        .unwrap();
        assert_nul_rejected(Arc::new(dict_bin_valid), "Dictionary(Int32, Binary) valid");

        let dict_bin_lossy = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![None, Some(2)]),
            dict_bin_vals.clone(),
        )
        .unwrap();
        assert_nul_rejected(Arc::new(dict_bin_lossy), "Dictionary(Int32, Binary) lossy");

        // Dictionary(_, Binary) where NUL entry is NOT referenced by keys succeeds!
        let dict_bin_clean = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), None]),
            dict_bin_vals,
        )
        .unwrap();
        let ok_dict = coerce_column(&(Arc::new(dict_bin_clean) as ArrayRef), &DataType::Utf8)
            .expect("unreferenced NUL dict entry should pass");
        let ok_sa = ok_dict.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(ok_sa.value(0), "clean");
        assert!(ok_sa.is_null(1));

        // Dictionary(_, FixedSizeBinary) and Dictionary(_, Utf8)
        let fsb_dict_vals: ArrayRef = Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                [Some(b"good".as_slice()), Some(b"\x00bad".as_slice())].into_iter(),
                4,
            )
            .unwrap(),
        );
        let dict_fsb =
            DictionaryArray::<Int32Type>::try_new(Int32Array::from(vec![Some(1)]), fsb_dict_vals)
                .unwrap();
        assert_nul_rejected(Arc::new(dict_fsb), "Dictionary(Int32, FixedSizeBinary)");

        let utf8_dict_vals: ArrayRef = Arc::new(StringArray::from(vec![Some("a\0b")]));
        let dict_utf8 =
            DictionaryArray::<Int32Type>::try_new(Int32Array::from(vec![Some(0)]), utf8_dict_vals)
                .unwrap();
        assert_nul_rejected(Arc::new(dict_utf8), "Dictionary(Int32, Utf8)");

        // Clean sliced StringArray (even if original array had NUL outside the slice) succeeds!
        let full = StringArray::from(vec![Some("a\0b"), Some("clean"), Some("ok")]);
        let sliced: ArrayRef = Arc::new(full.slice(1, 2));
        let ok_sliced = coerce_column(&sliced, &DataType::Utf8).unwrap();
        let ok_sliced_sa = ok_sliced.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(ok_sliced_sa.len(), 2);
        assert_eq!(ok_sliced_sa.value(0), "clean");
        assert_eq!(ok_sliced_sa.value(1), "ok");
    }

    #[test]
    fn coerce_column_rejects_out_of_range_integer_cast() {
        let arr: ArrayRef = Arc::new(Int64Array::from(vec![Some(100), Some(40_000)]));
        let err = coerce_column(&arr, &DataType::Int16).unwrap_err();
        assert!(
            err.to_string().to_lowercase().contains("cast")
                || err.to_string().to_lowercase().contains("overflow")
                || err.to_string().to_lowercase().contains("range"),
            "unexpected strict cast error: {err}"
        );

        let ok_arr: ArrayRef = Arc::new(Int64Array::from(vec![Some(-32_768), Some(32_767)]));
        let coerced = coerce_column(&ok_arr, &DataType::Int16).unwrap();
        let out = coerced.as_any().downcast_ref::<Int16Array>().unwrap();
        assert_eq!(out.value(0), -32_768);
        assert_eq!(out.value(1), 32_767);
    }
}
