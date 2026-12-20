//! Source relation inspection, Arrow/PG schema mapping, and persisted schema validation.
use std::sync::Arc;

use arrow::{
    array::{
        ArrayBuilder, BooleanBuilder, Date32Builder, Float64Builder, Int16Builder, Int32Builder,
        Int64Builder, StringBuilder, TimestampMicrosecondBuilder,
    },
    datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit},
};
use pgrx::{pg_sys, prelude::*, PgRelation};
use serde_json::{json, Value};

use super::Result;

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
    pub attnum: Option<i16>,
    pub atttypmod: Option<i32>,
}

pub(crate) fn bpchar_width(type_oid: u32, atttypmod: Option<i32>) -> Option<usize> {
    if type_oid == 1042 {
        atttypmod.and_then(|m| (m > 4).then_some((m - 4) as usize))
    } else {
        None
    }
}

pub(crate) fn varchar_width(type_oid: u32, atttypmod: Option<i32>) -> Option<usize> {
    if type_oid == 1043 {
        atttypmod.and_then(|m| (m > 4).then_some((m - 4) as usize))
    } else {
        None
    }
}

pub(crate) fn source_schema_to_json(columns: &[SourceColumn]) -> Value {
    Value::Array(
        columns
            .iter()
            .map(|c| {
                let mut map = serde_json::Map::new();
                map.insert("name".to_owned(), Value::String(c.name.clone()));
                map.insert("type_oid".to_owned(), json!(c.type_oid));
                map.insert("arrow_type".to_owned(), Value::String(c.arrow_type.clone()));
                if let Some(attnum) = c.attnum {
                    map.insert("attnum".to_owned(), json!(attnum));
                }
                if let Some(atttypmod) = c.atttypmod.filter(|&m| m >= 0) {
                    map.insert("atttypmod".to_owned(), json!(atttypmod));
                }
                Value::Object(map)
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
        let attnum = match obj.get("attnum") {
            None | Some(Value::Null) => None,
            Some(v) => {
                let raw = v.as_i64().ok_or_else(|| {
                    format!("source_schema[{idx}].attnum must be a positive 16-bit integer")
                })?;
                let num = i16::try_from(raw).ok().filter(|&n| n > 0).ok_or_else(|| {
                    format!("source_schema[{idx}].attnum must be a positive 16-bit integer")
                })?;
                Some(num)
            }
        };
        let atttypmod = match obj.get("atttypmod") {
            None | Some(Value::Null) => None,
            Some(v) => {
                let raw = v.as_i64().ok_or_else(|| {
                    format!("source_schema[{idx}].atttypmod must be a 32-bit integer")
                })?;
                let tm = i32::try_from(raw)
                    .ok()
                    .filter(|&m| m == -1 || m >= 0)
                    .ok_or_else(|| {
                        format!("source_schema[{idx}].atttypmod must be -1 or non-negative")
                    })?;
                (tm >= 0).then_some(tm)
            }
        };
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
            attnum,
            atttypmod,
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
        if exp.type_oid == 1042 && exp.atttypmod != act.atttypmod {
            let fmt_tm =
                |tm: Option<i32>| tm.map_or_else(|| "unbounded".to_owned(), |m| m.to_string());
            return Err(format!(
                "source schema mismatch at column {}: expected bpchar typmod {}, got {}",
                i + 1,
                fmt_tm(exp.atttypmod),
                fmt_tm(act.atttypmod)
            )
            .into());
        }
        if exp.type_oid == 1043 {
            if let Some(em) = exp.atttypmod {
                if !matches!(act.atttypmod, Some(am) if am <= em) {
                    let act_str = act
                        .atttypmod
                        .map_or_else(|| "unbounded".to_owned(), |m| m.to_string());
                    return Err(format!(
                        "source schema mismatch at column {}: expected varchar typmod <= {}, got {}",
                        i + 1,
                        em,
                        act_str
                    )
                    .into());
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn heap_schema_matches(stored: &[SourceColumn], live: &[SourceColumn]) -> bool {
    stored.len() == live.len()
        && stored.iter().zip(live.iter()).all(|(s, l)| {
            s.name == l.name
                && s.type_oid == l.type_oid
                && s.arrow_type == l.arrow_type
                && match (s.attnum, l.attnum) {
                    (Some(sa), Some(la)) => sa == la && s.atttypmod == l.atttypmod,
                    (None, _) | (_, None) => match (s.atttypmod, l.atttypmod) {
                        (Some(sm), Some(lm)) => sm == lm,
                        (None, _) | (_, None) => true,
                    },
                }
        })
}

pub(crate) struct InspectedSource {
    pub oid: pg_sys::Oid,
    pub qualified_name: String,
    pub columns: Vec<SourceColumn>,
    pub arrow_schema: SchemaRef,
}

struct RelationCloseGuard(pg_sys::Relation, pg_sys::LOCKMODE);

impl Drop for RelationCloseGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe {
                pg_sys::relation_close(self.0, self.1);
            }
        }
    }
}

/// Inspect live non-dropped columns directly from an already-open `PgRelation`'s
/// relcache `TupleDesc`, bypassing MVCC snapshot visibility on `pg_attribute`.
pub(crate) fn inspect_live_columns_from_relation(rel: &PgRelation) -> Result<Vec<SourceColumn>> {
    let tupdesc = rel.tuple_desc();
    let mut columns = Vec::new();
    for attr in tupdesc.iter() {
        if attr.attisdropped || attr.attnum <= 0 {
            continue;
        }
        let name = pgrx::name_data_to_str(&attr.attname).to_owned();
        let type_oid = attr.atttypid.to_u32();
        let dt = field_type(type_oid)?;
        columns.push(SourceColumn {
            name,
            type_oid,
            arrow_type: arrow_type_name(&dt)?.to_owned(),
            attnum: Some(attr.attnum),
            atttypmod: (attr.atttypmod >= 0).then_some(attr.atttypmod),
        });
    }
    Ok(columns)
}

/// Open `relid` under `AccessShareLock` via `try_relation_open` (bypassing MVCC
/// catalog snapshots) and return its qualified name and live non-dropped columns,
/// or `Ok(None)` if the relation no longer exists.
pub(crate) fn inspect_open_source(
    relid: pg_sys::Oid,
) -> Result<Option<(String, Vec<SourceColumn>)>> {
    if relid == pg_sys::InvalidOid {
        return Ok(None);
    }
    let lockmode = pg_sys::AccessShareLock as pg_sys::LOCKMODE;
    let rel_ptr = unsafe { pg_sys::try_relation_open(relid, lockmode) };
    if rel_ptr.is_null() {
        return Ok(None);
    }
    let _guard = RelationCloseGuard(rel_ptr, lockmode);
    let rel = unsafe { PgRelation::from_pg(rel_ptr) };
    let qualified = format!(
        "{}.{}",
        identifier(&rel.namespace()),
        identifier(&rel.name())
    );
    let cols = inspect_live_columns_from_relation(&rel)?;
    Ok(Some((qualified, cols)))
}

/// Inspect live non-dropped columns of `relid` via the relation's live `TupleDesc`.
pub(crate) fn inspect_live_columns(relid: pg_sys::Oid) -> Result<Vec<SourceColumn>> {
    let Some((_, cols)) = inspect_open_source(relid)? else {
        return Err(format!("relation {} does not exist", relid.to_u32()).into());
    };
    Ok(cols)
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

    let columns = inspect_live_columns(source)?;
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

    let columns = inspect_live_columns(source)?;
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
            .enumerate()
            .map(|(i, &(oid, name, arrow))| {
                let dt = field_type(oid).unwrap();
                assert_eq!(arrow_type_name(&dt).unwrap(), arrow);
                SourceColumn {
                    name: name.to_owned(),
                    type_oid: oid,
                    arrow_type: arrow.to_owned(),
                    attnum: Some((i + 1) as i16),
                    atttypmod: (oid == 1042).then_some(8),
                }
            })
            .collect();

        let json = source_schema_to_json(&cols);
        let parsed = source_schema_from_json(&json).unwrap();
        assert_eq!(parsed, cols);

        // `attnum: None` omits `"attnum"` in serialized JSON and parses back as `None`.
        let legacy_cols: Vec<SourceColumn> = cols
            .iter()
            .map(|c| SourceColumn {
                attnum: None,
                atttypmod: None,
                ..c.clone()
            })
            .collect();
        let legacy_json = source_schema_to_json(&legacy_cols);
        for item in legacy_json.as_array().unwrap() {
            assert!(item.as_object().unwrap().get("attnum").is_none());
            assert!(item.as_object().unwrap().get("atttypmod").is_none());
        }
        assert_eq!(source_schema_from_json(&legacy_json).unwrap(), legacy_cols);
        assert_eq!(bpchar_width(1042, Some(8)), Some(4));
        assert_eq!(bpchar_width(1042, Some(4)), None);
        assert_eq!(bpchar_width(25, Some(8)), None);
        assert_eq!(varchar_width(1043, Some(8)), Some(4));
        assert_eq!(varchar_width(1043, Some(4)), None);
        assert_eq!(varchar_width(1043, None), None);
        assert_eq!(varchar_width(1042, Some(8)), None);
        assert_eq!(varchar_width(25, Some(8)), None);

        // Explicit legacy JSON without `"attnum"` or with `"attnum": null` parses cleanly.
        let legacy_raw = json!([
            {"name": "id", "type_oid": 20, "arrow_type": "Int64"},
            {"name": "label", "type_oid": 25, "arrow_type": "Utf8", "attnum": null}
        ]);
        let parsed_legacy = source_schema_from_json(&legacy_raw).unwrap();
        assert_eq!(parsed_legacy[0].attnum, None);
        assert_eq!(parsed_legacy[1].attnum, None);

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
                attnum: Some(1),
                atttypmod: None,
            },
            SourceColumn {
                name: "label".to_owned(),
                type_oid: 25,
                arrow_type: "Utf8".to_owned(),
                attnum: Some(2),
                atttypmod: None,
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

        // Invalid JSON shapes and invalid attnum values
        assert!(source_schema_from_json(&json!({})).is_err());
        assert!(source_schema_from_json(
            &json!([{"name": "x", "type_oid": 20, "arrow_type": "Utf8"}])
        )
        .is_err());
        assert!(source_schema_from_json(
            &json!([{"name": "x", "type_oid": 1700, "arrow_type": "Float64"}])
        )
        .is_err());
        for bad_attnum in [json!(0), json!(-1), json!("bad"), json!(40000), json!(1.5)] {
            assert!(source_schema_from_json(&json!([
                {"name": "x", "type_oid": 20, "arrow_type": "Int64", "attnum": bad_attnum}
            ]))
            .is_err());
        }
    }

    #[test]
    fn heap_schema_matches_and_append_compatibility() {
        let stored = vec![
            SourceColumn {
                name: "a".to_owned(),
                type_oid: 23,
                arrow_type: "Int32".to_owned(),
                attnum: Some(1),
                atttypmod: None,
            },
            SourceColumn {
                name: "b".to_owned(),
                type_oid: 23,
                arrow_type: "Int32".to_owned(),
                attnum: Some(2),
                atttypmod: None,
            },
        ];
        assert!(heap_schema_matches(&stored, &stored));

        // DROP COLUMN b + ADD COLUMN b int advances attnum 2 -> 3.
        let mut readded = stored.clone();
        readded[1].attnum = Some(3);
        assert!(!heap_schema_matches(&stored, &readded));

        // Legacy stored schema with attnum: None acts as wildcard.
        let legacy: Vec<SourceColumn> = stored
            .iter()
            .map(|c| SourceColumn {
                attnum: None,
                ..c.clone()
            })
            .collect();
        assert!(heap_schema_matches(&legacy, &readded));

        // validate_matching_schema ignores attnum so append_table across dropped-column
        // staging tables and Parquet tables (attnum: None) remains compatible.
        let staging = vec![
            SourceColumn {
                name: "a".to_owned(),
                type_oid: 23,
                arrow_type: "Int32".to_owned(),
                attnum: Some(2),
                atttypmod: None,
            },
            SourceColumn {
                name: "b".to_owned(),
                type_oid: 23,
                arrow_type: "Int32".to_owned(),
                attnum: Some(4),
                atttypmod: None,
            },
        ];
        assert!(validate_matching_schema(&stored, &staging).is_ok());
        assert!(validate_matching_schema(&legacy, &staging).is_ok());
        assert!(validate_matching_schema(&staging, &legacy).is_ok());

        // bpchar typmod mismatch detected by both heap_schema_matches and validate_matching_schema
        let c4 = vec![SourceColumn {
            name: "c".to_owned(),
            type_oid: 1042,
            arrow_type: "Utf8".to_owned(),
            attnum: Some(1),
            atttypmod: Some(8),
        }];
        let c8 = vec![SourceColumn {
            name: "c".to_owned(),
            type_oid: 1042,
            arrow_type: "Utf8".to_owned(),
            attnum: Some(1),
            atttypmod: Some(12),
        }];
        let c_unb = vec![SourceColumn {
            name: "c".to_owned(),
            type_oid: 1042,
            arrow_type: "Utf8".to_owned(),
            attnum: Some(1),
            atttypmod: None,
        }];
        assert!(!heap_schema_matches(&c4, &c8));
        assert!(!heap_schema_matches(&c4, &c_unb));
        assert!(!heap_schema_matches(&c_unb, &c4));
        assert!(validate_matching_schema(&c4, &c4).is_ok());
        assert!(validate_matching_schema(&c4, &c8).is_err());
        assert!(validate_matching_schema(&c4, &c_unb).is_err());
        assert!(validate_matching_schema(&c_unb, &c4).is_err());

        // varchar(N) typmod enforcement: reject narrowing or unbounded -> bounded; allow widening
        let v4 = vec![SourceColumn {
            name: "v".to_owned(),
            type_oid: 1043,
            arrow_type: "Utf8".to_owned(),
            attnum: Some(1),
            atttypmod: Some(8),
        }];
        let v10 = vec![SourceColumn {
            name: "v".to_owned(),
            type_oid: 1043,
            arrow_type: "Utf8".to_owned(),
            attnum: Some(1),
            atttypmod: Some(14),
        }];
        let v_unb = vec![SourceColumn {
            name: "v".to_owned(),
            type_oid: 1043,
            arrow_type: "Utf8".to_owned(),
            attnum: Some(1),
            atttypmod: None,
        }];
        assert!(validate_matching_schema(&v4, &v4).is_ok());
        assert!(validate_matching_schema(&v10, &v4).is_ok());
        assert!(validate_matching_schema(&v_unb, &v4).is_ok());
        assert!(validate_matching_schema(&v4, &v10).is_err());
        assert!(validate_matching_schema(&v4, &v_unb).is_err());
        assert!(!heap_schema_matches(&v4, &v10));
        assert!(!heap_schema_matches(&v4, &v_unb));
        assert!(!heap_schema_matches(&v_unb, &v4));
    }
}
