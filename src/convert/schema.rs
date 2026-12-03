//! Source relation inspection, Arrow/PG schema mapping, and persisted schema validation.
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};

use datafusion::arrow::{
    array::{
        ArrayBuilder, BooleanBuilder, Date32Builder, Float64Builder, Int16Builder, Int32Builder,
        Int64Builder, StringBuilder, TimestampMicrosecondBuilder,
    },
    datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit},
};
use pgrx::prelude::*;
use serde_json::{json, Value};

use super::{config::TableConfig, regex_columns, Result, SORT_COLUMNS_METADATA};

pub(crate) fn identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub(crate) fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 63
        && name
            .bytes()
            .enumerate()
            .all(|(i, c)| c == b'_' || c.is_ascii_lowercase() || (i > 0 && c.is_ascii_digit()))
}

pub(crate) fn field_type(oid: u32) -> Result<DataType> {
    Ok(match oid {
        16 => DataType::Boolean,
        20 => DataType::Int64,
        21 => DataType::Int16,
        23 => DataType::Int32,
        1082 => DataType::Date32,
        1114 => DataType::Timestamp(TimeUnit::Microsecond, None),
        701 => DataType::Float64,
        25 | 1042 | 1043 => DataType::Utf8,
        _ => return Err(format!("unsupported PostgreSQL type OID {oid}; supported: boolean, smallint, integer, bigint, date, timestamp, double precision, text, varchar, char").into()),
    })
}

pub(crate) fn arrow_type_name(ty: &DataType) -> Result<&'static str> {
    Ok(match ty {
        DataType::Boolean => "Boolean",
        DataType::Int16 => "Int16",
        DataType::Int32 => "Int32",
        DataType::Int64 => "Int64",
        DataType::Float64 => "Float64",
        DataType::Date32 => "Date32",
        DataType::Timestamp(TimeUnit::Microsecond, None) => "TimestampMicrosecond",
        DataType::Utf8 => "Utf8",
        _ => return Err(format!("unsupported Arrow type {ty:?}").into()),
    })
}

pub(crate) fn arrow_type_from_name(name: &str) -> Result<DataType> {
    Ok(match name {
        "Boolean" => DataType::Boolean,
        "Int16" => DataType::Int16,
        "Int32" => DataType::Int32,
        "Int64" => DataType::Int64,
        "Float64" => DataType::Float64,
        "Date32" => DataType::Date32,
        "TimestampMicrosecond" => DataType::Timestamp(TimeUnit::Microsecond, None),
        "Utf8" => DataType::Utf8,
        _ => return Err(format!("unsupported Arrow type name {name:?}").into()),
    })
}

pub(crate) fn builder(ty: &DataType) -> Box<dyn ArrayBuilder> {
    match ty {
        DataType::Boolean => Box::new(BooleanBuilder::new()),
        DataType::Int16 => Box::new(Int16Builder::new()),
        DataType::Date32 => Box::new(Date32Builder::new()),
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            Box::new(TimestampMicrosecondBuilder::new())
        }
        DataType::Int32 => Box::new(Int32Builder::new()),
        DataType::Int64 => Box::new(Int64Builder::new()),
        DataType::Float64 => Box::new(Float64Builder::new()),
        DataType::Utf8 => Box::new(StringBuilder::new()),
        _ => unreachable!("types validated before reading"),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SourceColumn {
    pub name: String,
    pub type_oid: u32,
    pub arrow_type: String,
}

pub(crate) fn source_schema_to_json(columns: &[SourceColumn]) -> Value {
    Value::Array(
        columns
            .iter()
            .map(|c| {
                json!({
                    "name": c.name,
                    "type_oid": c.type_oid,
                    "arrow_type": c.arrow_type,
                })
            })
            .collect(),
    )
}

pub(crate) fn source_schema_from_json(value: &Value) -> Result<Vec<SourceColumn>> {
    let items = value
        .as_array()
        .ok_or("source_schema must be a JSON array")?;
    let mut columns = Vec::with_capacity(items.len());
    for (idx, item) in items.iter().enumerate() {
        let obj = item
            .as_object()
            .ok_or_else(|| format!("source_schema[{idx}] must be an object"))?;
        let name = obj
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("source_schema[{idx}].name must be a string"))?;
        let type_oid = obj
            .get("type_oid")
            .and_then(Value::as_u64)
            .and_then(|v| u32::try_from(v).ok())
            .ok_or_else(|| {
                format!("source_schema[{idx}].type_oid must be an unsigned 32-bit integer")
            })?;
        let arrow_type = obj
            .get("arrow_type")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("source_schema[{idx}].arrow_type must be a string"))?;
        let expected_dt = field_type(type_oid)?;
        let parsed_dt = arrow_type_from_name(arrow_type)?;
        if expected_dt != parsed_dt {
            return Err(format!(
                "source_schema[{idx}] type_oid {type_oid} ({expected_dt:?}) does not match arrow_type {arrow_type}"
            )
            .into());
        }
        columns.push(SourceColumn {
            name: name.to_owned(),
            type_oid,
            arrow_type: arrow_type.to_owned(),
        });
    }
    Ok(columns)
}

pub(crate) fn source_arrow_schema(columns: &[SourceColumn]) -> Result<SchemaRef> {
    let fields: Vec<Field> = columns
        .iter()
        .map(|c| Ok(Field::new(&c.name, field_type(c.type_oid)?, true)))
        .collect::<Result<_>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

pub(crate) fn validate_matching_schema(
    expected: &[SourceColumn],
    actual: &[SourceColumn],
) -> Result<()> {
    if expected.len() != actual.len() {
        return Err(format!(
            "source schema column count mismatch: expected {}, got {}",
            expected.len(),
            actual.len()
        )
        .into());
    }
    for (i, (exp, act)) in expected.iter().zip(actual.iter()).enumerate() {
        if exp.name != act.name || exp.type_oid != act.type_oid || exp.arrow_type != act.arrow_type
        {
            return Err(format!(
                "source schema mismatch at column {}: expected '{}' (oid {}), got '{}' (oid {})",
                i + 1,
                exp.name,
                exp.type_oid,
                act.name,
                act.type_oid
            )
            .into());
        }
    }
    Ok(())
}

pub(crate) struct InspectedSource {
    pub oid: pg_sys::Oid,
    pub qualified_name: String,
    pub columns: Vec<SourceColumn>,
    pub arrow_schema: SchemaRef,
}

pub(crate) fn lock_and_inspect_source(source: pg_sys::Oid) -> Result<InspectedSource> {
    let source_oid = source.to_u32();
    let source_name = Spi::get_one::<String>(&format!(
        "SELECT format('%I.%I', n.nspname, c.relname) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE c.oid={source_oid} AND n.nspname NOT IN ('lamina','pg_catalog','information_schema') AND n.nspname NOT LIKE 'pg_toast%'"
    ))?.ok_or("source table does not exist or is in a reserved schema")?;

    Spi::run(&format!(
        "LOCK TABLE {source_name} IN ACCESS EXCLUSIVE MODE"
    ))?;
    if Spi::get_one_with_args::<pg_sys::Oid>(
        "SELECT pg_catalog.to_regclass($1)::oid",
        &[source_name.as_str().into()],
    )? != Some(source)
    {
        return Err("source identity changed while acquiring conversion lock; retry".into());
    }
    let supported = Spi::get_one::<bool>(&format!(
        "SELECT c.relkind='r' AND c.relpersistence='p' AND a.amname='heap' AND NOT c.relispartition AND NOT EXISTS (SELECT FROM pg_catalog.pg_inherits i WHERE i.inhparent=c.oid OR i.inhrelid=c.oid) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_am a ON a.oid=c.relam WHERE c.oid={source_oid}"
    ))?.unwrap_or(false);
    if !supported {
        return Err("prototype conversion requires an ordinary logged heap table without inheritance or partitions".into());
    }

    let columns: Vec<SourceColumn> = Spi::connect(|client| -> Result<_> {
        let rows = client.select(&format!(
            "SELECT attname::text, atttypid::bigint FROM pg_catalog.pg_attribute WHERE attrelid={source_oid} AND attnum>0 AND NOT attisdropped ORDER BY attnum"
        ), None, &[])?;
        rows.map(|row| {
            let name = row.get::<String>(1)?.ok_or("missing column name")?;
            let oid = row.get::<i64>(2)?.ok_or("missing type OID")?;
            let type_oid = u32::try_from(oid).map_err(|_| "invalid type OID")?;
            let dt = field_type(type_oid)?;
            Ok(SourceColumn {
                name,
                type_oid,
                arrow_type: arrow_type_name(&dt)?.to_owned(),
            })
        })
        .collect()
    })?;
    if columns.is_empty() {
        return Err("zero-column tables are unsupported".into());
    }
    let fields: Vec<Field> = columns
        .iter()
        .map(|c| Ok(Field::new(&c.name, field_type(c.type_oid)?, true)))
        .collect::<Result<_>>()?;
    Ok(InspectedSource {
        oid: source,
        qualified_name: source_name,
        columns,
        arrow_schema: Arc::new(Schema::new(fields)),
    })
}

/// Inspect a PostgreSQL relation's column names and types as a read-only schema
/// template (using `ACCESS SHARE` lock, without reading any heap rows).
pub(crate) fn inspect_schema_template(source: pg_sys::Oid) -> Result<InspectedSource> {
    let source_oid = source.to_u32();
    let source_name = Spi::get_one::<String>(&format!(
        "SELECT format('%I.%I', n.nspname, c.relname) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE c.oid={source_oid} AND n.nspname NOT IN ('lamina','pg_catalog','information_schema') AND n.nspname NOT LIKE 'pg_toast%'"
    ))?.ok_or("schema_table does not exist or is in a reserved schema")?;

    Spi::run(&format!("LOCK TABLE {source_name} IN ACCESS SHARE MODE"))?;
    let valid_kind = Spi::get_one::<bool>(&format!(
        "SELECT c.relkind IN ('r','p','v','m','f') FROM pg_catalog.pg_class c WHERE c.oid={source_oid}"
    ))?
    .unwrap_or(false);
    if !valid_kind {
        return Err(
            "schema_table must be a table, partitioned table, view, or foreign table".into(),
        );
    }

    let columns: Vec<SourceColumn> = Spi::connect(|client| -> Result<_> {
        let rows = client.select(
            &format!(
                "SELECT attname::text, atttypid::bigint FROM pg_catalog.pg_attribute WHERE attrelid={source_oid} AND attnum>0 AND NOT attisdropped ORDER BY attnum"
            ),
            None,
            &[],
        )?;
        rows.map(|row| {
            let name = row.get::<String>(1)?.ok_or("missing column name")?;
            let oid = row.get::<i64>(2)?.ok_or("missing type OID")?;
            let type_oid = u32::try_from(oid).map_err(|_| "invalid type OID")?;
            let dt = field_type(type_oid)?;
            Ok(SourceColumn {
                name,
                type_oid,
                arrow_type: arrow_type_name(&dt)?.to_owned(),
            })
        })
        .collect()
    })?;
    if columns.is_empty() {
        return Err("zero-column schema_table is unsupported".into());
    }
    let fields: Vec<Field> = columns
        .iter()
        .map(|c| Ok(Field::new(&c.name, field_type(c.type_oid)?, true)))
        .collect::<Result<_>>()?;
    Ok(InspectedSource {
        oid: source,
        qualified_name: source_name,
        columns,
        arrow_schema: Arc::new(Schema::new(fields)),
    })
}

pub(crate) fn has_v030_catalog_columns() -> Result<bool> {
    Ok(Spi::get_one::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute WHERE attrelid = pg_catalog.to_regclass('lamina.tables') AND attname = 'source_schema' AND NOT attisdropped)",
    )?
    .unwrap_or(false))
}

pub(crate) fn has_v030_ingest_support() -> Result<bool> {
    Ok(has_v030_catalog_columns()?
        && Spi::get_one::<bool>(
            "SELECT pg_catalog.to_regprocedure('lamina._ingest_trigger()') IS NOT NULL",
        )?
        .unwrap_or(false))
}

pub(crate) fn has_v030_segment_meta_columns() -> Result<bool> {
    Ok(Spi::get_one::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute WHERE attrelid = pg_catalog.to_regclass('lamina.segments') AND attname = 'zone_map' AND NOT attisdropped)",
    )?
    .unwrap_or(false))
}

pub(crate) struct TargetSchemas {
    pub cursor_schema: SchemaRef,
    pub parquet_schema: Schema,
    pub regex_columns: BTreeMap<String, String>,
    pub length_indices: Vec<usize>,
    pub sort_expressions: Vec<String>,
}

pub(crate) fn build_target_schemas(
    source_schema: &Schema,
    config: &TableConfig,
    sort_keys: &[String],
) -> Result<TargetSchemas> {
    let regex_columns =
        regex_columns::projections_for_config(source_schema, &config.regexp_replace_columns)?;
    let mut cursor_fields = source_schema.fields().to_vec();
    cursor_fields.extend(
        regex_columns
            .keys()
            .map(|name| Arc::new(Field::new(name, DataType::Utf8, true))),
    );
    let cursor_schema = Arc::new(Schema::new(cursor_fields));
    let (mut parquet_schema, length_indices) =
        crate::byte_lengths::layout(&cursor_schema, config.byte_length_columns.clone())?;

    let mut seen = BTreeSet::new();
    let mut sort_expressions = Vec::new();
    for key in sort_keys {
        if !seen.insert(key) {
            return Err(format!("duplicate sort key: {key}").into());
        }
        let field = cursor_schema.field_with_name(key)?;
        let expression = match field.data_type() {
            DataType::Utf8 => format!(
                "{}::text COLLATE \"C\"",
                regex_columns
                    .get(key)
                    .cloned()
                    .unwrap_or_else(|| identifier(key))
            ),
            DataType::Boolean
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::Timestamp(TimeUnit::Microsecond, None) => identifier(key),
            _ => {
                return Err(format!(
                "unsupported sort key type for {key}; floating point sort keys are not supported"
            )
                .into())
            }
        };
        sort_expressions.push(format!("{expression} ASC NULLS LAST"));
    }
    if !sort_keys.is_empty() {
        parquet_schema = parquet_schema.with_metadata(HashMap::from([(
            SORT_COLUMNS_METADATA.to_owned(),
            serde_json::to_string(sort_keys)?,
        )]));
    }

    Ok(TargetSchemas {
        cursor_schema,
        parquet_schema,
        regex_columns,
        length_indices,
        sort_expressions,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_and_type_rejection() {
        assert!(valid_name("events_2026"));
        assert!(!valid_name("events; drop table x"));
        assert!(!valid_name("1events"));
        assert_eq!(identifier("a\"b"), "\"a\"\"b\"");
        assert!(field_type(1700).is_err()); // Never silently coerce NUMERIC to float.
    }

    #[test]
    fn source_schema_json_round_trip_and_order() {
        let oids = [
            (16u32, "b", "Boolean"),
            (21, "s", "Int16"),
            (23, "i", "Int32"),
            (20, "big", "Int64"),
            (701, "f", "Float64"),
            (1082, "d", "Date32"),
            (1114, "ts", "TimestampMicrosecond"),
            (25, "t", "Utf8"),
            (1042, "c", "Utf8"),
            (1043, "vc", "Utf8"),
        ];
        let cols: Vec<SourceColumn> = oids
            .iter()
            .map(|&(oid, name, arrow)| {
                let dt = field_type(oid).unwrap();
                assert_eq!(arrow_type_name(&dt).unwrap(), arrow);
                SourceColumn {
                    name: name.to_owned(),
                    type_oid: oid,
                    arrow_type: arrow.to_owned(),
                }
            })
            .collect();

        let json = source_schema_to_json(&cols);
        let parsed = source_schema_from_json(&json).unwrap();
        assert_eq!(parsed, cols);

        let arrow = source_arrow_schema(&parsed).unwrap();
        assert_eq!(arrow.fields().len(), cols.len());
        for (field, col) in arrow.fields().iter().zip(&cols) {
            assert_eq!(field.name(), &col.name);
            assert_eq!(field.data_type(), &field_type(col.type_oid).unwrap());
        }
    }

    #[test]
    fn source_schema_validation_and_mismatch_rejection() {
        let base = vec![
            SourceColumn {
                name: "id".to_owned(),
                type_oid: 20,
                arrow_type: "Int64".to_owned(),
            },
            SourceColumn {
                name: "label".to_owned(),
                type_oid: 25,
                arrow_type: "Utf8".to_owned(),
            },
        ];
        assert!(validate_matching_schema(&base, &base).is_ok());

        // Reordered
        let reordered = vec![base[1].clone(), base[0].clone()];
        assert!(validate_matching_schema(&base, &reordered).is_err());

        // Type OID mismatch (varchar vs text)
        let mut diff_oid = base.clone();
        diff_oid[1].type_oid = 1043;
        assert!(validate_matching_schema(&base, &diff_oid).is_err());

        // Extra / missing column
        assert!(validate_matching_schema(&base, &base[..1]).is_err());

        // Invalid JSON shapes
        assert!(source_schema_from_json(&json!({})).is_err());
        assert!(source_schema_from_json(
            &json!([{"name": "x", "type_oid": 20, "arrow_type": "Utf8"}])
        )
        .is_err());
        assert!(source_schema_from_json(
            &json!([{"name": "x", "type_oid": 1700, "arrow_type": "Float64"}])
        )
        .is_err());
    }
}
