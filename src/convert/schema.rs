//! Source relation inspection, Arrow/PG schema mapping, and persisted schema validation.
use std::sync::Arc;

use arrow::{
    array::{
        new_empty_array, Array, ArrayBuilder, ArrayRef, BooleanArray, BooleanBuilder, Date32Array,
        Date32Builder, Float64Array, Float64Builder, Int16Array, Int16Builder, Int32Array,
        Int32Builder, Int64Array, Int64Builder, StringArray, StringBuilder,
        TimestampMicrosecondArray, TimestampMicrosecondBuilder,
    },
    datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit},
};
use pgrx::{pg_sys, prelude::*, PgRelation};
use serde_json::{json, Value};

use super::Result;
use crate::direct_ingest;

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
    pub relfilenode: pg_sys::Oid,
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

pub(crate) fn is_reserved_source_schema(nspname: &str) -> bool {
    matches!(nspname, "lamina" | "pg_catalog" | "information_schema")
        || nspname.starts_with("pg_toast")
}

/// Open `relid` under `AccessShareLock` via `try_relation_open` (bypassing MVCC
/// catalog snapshots) and return `(nspname, qualified_name, relfilenode, columns_res)`,
/// or `Ok(None)` if the relation no longer exists.
pub(crate) fn inspect_open_source_identity(
    relid: pg_sys::Oid,
) -> Result<Option<(String, String, pg_sys::Oid, Result<Vec<SourceColumn>>)>> {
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
    let nspname = rel.namespace().to_owned();
    let relfilenode = unsafe { (*(*rel.as_ptr()).rd_rel).relfilenode };
    let qualified = pgrx::spi::quote_qualified_identifier(&nspname, &rel.name());
    let cols_res = inspect_live_columns_from_relation(&rel);
    Ok(Some((nspname, qualified, relfilenode, cols_res)))
}

/// Open `relid` under `AccessShareLock` via `try_relation_open` (bypassing MVCC
/// catalog snapshots) and return its qualified name, `relfilenode`, and live
/// non-dropped column inspection `Result`, or `Ok(None)` if the relation no longer exists.
pub(crate) fn inspect_open_source_details(
    relid: pg_sys::Oid,
) -> Result<Option<(String, pg_sys::Oid, Result<Vec<SourceColumn>>)>> {
    Ok(inspect_open_source_identity(relid)?
        .map(|(_nspname, qualified, relfilenode, cols_res)| (qualified, relfilenode, cols_res)))
}

/// Open `relid` under `AccessShareLock` via `try_relation_open` (bypassing MVCC
/// catalog snapshots) and return its qualified name and live non-dropped columns,
/// or `Ok(None)` if the relation no longer exists.
pub(crate) fn inspect_open_source(
    relid: pg_sys::Oid,
) -> Result<Option<(String, Vec<SourceColumn>)>> {
    let Some((qualified, _relfilenode, cols_res)) = inspect_open_source_details(relid)? else {
        return Ok(None);
    };
    Ok(Some((qualified, cols_res?)))
}

/// Inspect live non-dropped columns of `relid` via the relation's live `TupleDesc`.
pub(crate) fn inspect_live_columns(relid: pg_sys::Oid) -> Result<Vec<SourceColumn>> {
    let Some((_, cols)) = inspect_open_source(relid)? else {
        return Err(format!("relation {} does not exist", relid.to_u32()).into());
    };
    Ok(cols)
}

fn lookup_non_reserved_relation_name(source: pg_sys::Oid) -> Result<Option<String>> {
    if source == pg_sys::InvalidOid {
        return Ok(None);
    }
    Spi::connect(|client| -> Result<Option<String>> {
        let mut rows = client.select(
            "SELECT pg_catalog.format('%I.%I', n.nspname, c.relname)
             FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             WHERE c.oid = $1
               AND n.nspname NOT IN ('lamina', 'pg_catalog', 'information_schema')
               AND n.nspname NOT LIKE 'pg_toast%'",
            None,
            &[source.into()],
        )?;
        match rows.next() {
            Some(r) => Ok(r.get::<String>(1)?),
            None => Ok(None),
        }
    })
}

pub(crate) fn lock_and_inspect_source(source: pg_sys::Oid) -> Result<InspectedSource> {
    let source_oid = source.to_u32();
    let source_name = lookup_non_reserved_relation_name(source)?
        .ok_or("source table does not exist or is in a reserved schema")?;

    Spi::run(&format!(
        "LOCK TABLE {source_name} IN ACCESS EXCLUSIVE MODE"
    ))?;
    let _snap_guard = crate::convert::TransactionSnapshotGuard::push();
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

    let Some((_, relfilenode, cols_res)) = inspect_open_source_details(source)? else {
        return Err(format!("relation {} does not exist", source.to_u32()).into());
    };
    let columns = cols_res?;
    if columns.is_empty() {
        return Err("zero-column tables are unsupported".into());
    }
    let fields: Vec<Field> = columns
        .iter()
        .map(|c| Ok(Field::new(&c.name, field_type(c.type_oid)?, true)))
        .collect::<Result<_>>()?;
    Ok(InspectedSource {
        oid: source,
        relfilenode,
        qualified_name: source_name,
        columns,
        arrow_schema: Arc::new(Schema::new(fields)),
    })
}

/// Inspect a PostgreSQL relation's column names and types as a read-only schema
/// template (using `ACCESS SHARE` lock, without reading any heap rows).
pub(crate) fn inspect_schema_template(source: pg_sys::Oid) -> Result<InspectedSource> {
    let source_oid = source.to_u32();
    let source_name = lookup_non_reserved_relation_name(source)?
        .ok_or("schema_table does not exist or is in a reserved schema")?;

    Spi::run(&format!("LOCK TABLE {source_name} IN ACCESS SHARE MODE"))?;
    let _snap_guard = crate::convert::TransactionSnapshotGuard::push();
    if Spi::get_one_with_args::<pg_sys::Oid>(
        "SELECT pg_catalog.to_regclass($1)::oid",
        &[source_name.as_str().into()],
    )? != Some(source)
    {
        return Err("schema_table identity changed while acquiring schema lock; retry".into());
    }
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
        relfilenode: pg_sys::InvalidOid,
        qualified_name: source_name,
        columns,
        arrow_schema: Arc::new(Schema::new(fields)),
    })
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ScalarDefault {
    Null,
    Bool(bool),
    I16(i16),
    I32(i32),
    I64(i64),
    F64(f64),
    Date32(i32),
    TsMicro(i64),
    Utf8(String),
}

#[derive(Debug, Clone)]
pub(crate) enum ColumnMigration {
    Existing {
        old_col: SourceColumn,
        new_col: SourceColumn,
        nullable: bool,
    },
    Added {
        new_col: SourceColumn,
        default: ScalarDefault,
        nullable: bool,
    },
}

pub(crate) struct SchemaMigrationPlan {
    pub migrations: Vec<ColumnMigration>,
}

/// Map each `new_col` in `new_cols` to its matching index in `old_cols`.
/// Matches by `attnum` first when `new_col.attnum` is `Some`, falling back to `name` ONLY when
/// `old_col.attnum.is_none()` (pre-`attnum` legacy metadata). Never matches by `name` across
/// differing `Some(attnum)` values, so `DROP col; ADD col` does not reuse dropped column data.
pub(crate) fn map_columns_for_migration(
    old_cols: &[SourceColumn],
    new_cols: &[SourceColumn],
) -> Vec<Option<usize>> {
    new_cols
        .iter()
        .map(|new_col| match new_col.attnum {
            Some(la) => old_cols
                .iter()
                .position(|o| o.attnum == Some(la))
                .or_else(|| {
                    old_cols
                        .iter()
                        .position(|o| o.attnum.is_none() && o.name == new_col.name)
                }),
            None => old_cols.iter().position(|o| o.name == new_col.name),
        })
        .collect()
}

/// Map `sort_keys` across a schema migration from `old_cols` to `new_cols` using
/// `map_columns_for_migration` (`attnum`-first with legacy `attnum: None` fallback).
/// - Surviving/renamed sort-key columns preserve their position with the new column name.
/// - Dropped sort-key columns are omitted unless a newly added (unclaimed) column in `new_cols`
///   has the same name (`DROP col; ADD col`), preserving existing `sort_keys` semantics without
///   reusing the dropped column's data.
pub(crate) fn map_sort_keys_for_migration(
    sort_keys: &[String],
    old_cols: &[SourceColumn],
    new_cols: &[SourceColumn],
) -> Vec<String> {
    let mapping = map_columns_for_migration(old_cols, new_cols);
    sort_keys
        .iter()
        .filter_map(|k| {
            let old_idx = old_cols.iter().position(|o| o.name == *k)?;
            if let Some(new_idx) = mapping.iter().position(|m| *m == Some(old_idx)) {
                return Some(new_cols[new_idx].name.clone());
            }
            new_cols
                .iter()
                .zip(mapping.iter())
                .find(|(nc, m)| m.is_none() && nc.name == *k)
                .map(|(nc, _)| nc.name.clone())
        })
        .collect()
}

pub(crate) fn is_pure_rust_fast_path(old_col: &SourceColumn, new_col: &SourceColumn) -> bool {
    (old_col.type_oid == new_col.type_oid && old_col.atttypmod == new_col.atttypmod)
        || matches!(
            (old_col.type_oid, new_col.type_oid),
            (21, 23 | 20 | 701) | (23, 20 | 701) | (20, 701) | (1082, 1114)
        )
        || (matches!(old_col.type_oid, 25 | 1042 | 1043)
            && matches!(new_col.type_oid, 25 | 1042 | 1043))
}

fn run_in_subtransaction<T, F>(f: F) -> Result<T>
where
    F: FnOnce() -> Result<T>,
{
    let old_ctx = unsafe { pg_sys::CurrentMemoryContext };
    let old_owner = unsafe { pg_sys::CurrentResourceOwner };
    unsafe {
        pg_sys::BeginInternalSubTransaction(std::ptr::null());
    }
    pg_sys::PgTryBuilder::new(std::panic::AssertUnwindSafe(|| {
        let out = f();
        unsafe {
            if out.is_ok() {
                pg_sys::ReleaseCurrentSubTransaction();
            } else {
                pg_sys::RollbackAndReleaseCurrentSubTransaction();
            }
            pg_sys::MemoryContextSwitchTo(old_ctx);
            pg_sys::CurrentResourceOwner = old_owner;
        }
        out
    }))
    .catch_others(|err| {
        let msg = match &err {
            pg_sys::panic::CaughtError::PostgresError(e)
            | pg_sys::panic::CaughtError::ErrorReport(e)
            | pg_sys::panic::CaughtError::RustPanic { ereport: e, .. } => e.message().to_owned(),
        };
        unsafe {
            pg_sys::RollbackAndReleaseCurrentSubTransaction();
            pg_sys::MemoryContextSwitchTo(old_ctx);
            pg_sys::CurrentResourceOwner = old_owner;
        }
        Err(msg.into())
    })
    .execute()
}

fn format_type_sql(type_oid: u32, atttypmod: Option<i32>) -> Result<String> {
    let typmod = atttypmod.unwrap_or(-1);
    Spi::get_one_with_args::<String>(
        "SELECT pg_catalog.format_type($1::oid, $2::int4)",
        &[pg_sys::Oid::from(type_oid).into(), typmod.into()],
    )?
    .ok_or_else(|| format!("failed to format type OID {type_oid}").into())
}

unsafe fn scalar_default_from_datum(
    datum: pg_sys::Datum,
    col: &SourceColumn,
) -> Result<ScalarDefault> {
    Ok(match col.type_oid {
        16 => {
            ScalarDefault::Bool(bool::from_datum(datum, false).ok_or("null boolean default datum")?)
        }
        21 => ScalarDefault::I16(i16::from_datum(datum, false).ok_or("null int2 default datum")?),
        23 => ScalarDefault::I32(i32::from_datum(datum, false).ok_or("null int4 default datum")?),
        20 => ScalarDefault::I64(i64::from_datum(datum, false).ok_or("null int8 default datum")?),
        701 => {
            ScalarDefault::F64(f64::from_datum(datum, false).ok_or("null float8 default datum")?)
        }
        1082 => {
            let date = pgrx::datum::Date::from_datum(datum, false).ok_or("null date datum")?;
            if !date.is_finite() {
                return Err("infinite dates are unsupported".into());
            }
            let days = date
                .to_pg_epoch_days()
                .checked_add(10_957)
                .ok_or("date exceeds Arrow range")?;
            ScalarDefault::Date32(days)
        }
        1114 => {
            let ts =
                pgrx::datum::Timestamp::from_datum(datum, false).ok_or("null timestamp datum")?;
            let raw = ts.into_inner();
            if raw == i64::MIN || raw == i64::MAX {
                return Err("infinite timestamps are unsupported".into());
            }
            let micros = raw
                .checked_add(946_684_800_000_000)
                .ok_or("timestamp exceeds Arrow range")?;
            ScalarDefault::TsMicro(micros)
        }
        25 | 1042 | 1043 => {
            let s = String::from_datum(datum, false).ok_or("null string default datum")?;
            ScalarDefault::Utf8(s)
        }
        _ => return Err(format!("unsupported default column type OID {}", col.type_oid).into()),
    })
}

fn scalar_default_from_array_row(
    arr: &ArrayRef,
    row: usize,
    col: &SourceColumn,
) -> Result<ScalarDefault> {
    if arr.is_null(row) {
        return Ok(ScalarDefault::Null);
    }
    Ok(match col.type_oid {
        16 => ScalarDefault::Bool(
            arr.as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .value(row),
        ),
        21 => ScalarDefault::I16(
            arr.as_any()
                .downcast_ref::<Int16Array>()
                .unwrap()
                .value(row),
        ),
        23 => ScalarDefault::I32(
            arr.as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(row),
        ),
        20 => ScalarDefault::I64(
            arr.as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(row),
        ),
        701 => ScalarDefault::F64(
            arr.as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(row),
        ),
        1082 => ScalarDefault::Date32(
            arr.as_any()
                .downcast_ref::<Date32Array>()
                .unwrap()
                .value(row),
        ),
        1114 => ScalarDefault::TsMicro(
            arr.as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap()
                .value(row),
        ),
        25 | 1042 | 1043 => {
            let s = arr
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(row);
            ScalarDefault::Utf8(s.to_owned())
        }
        _ => return Err(format!("unsupported default column type OID {}", col.type_oid).into()),
    })
}

/// Inspect `attnotnull` for `col` on an already-locked `relid`.
fn inspect_column_nullable(relid: pg_sys::Oid, col: &SourceColumn) -> Result<bool> {
    let lockmode = pg_sys::AccessShareLock as pg_sys::LOCKMODE;
    let rel_ptr = unsafe { pg_sys::try_relation_open(relid, lockmode) };
    if rel_ptr.is_null() {
        return Err(format!("relation {} does not exist", relid.to_u32()).into());
    }
    let _guard = RelationCloseGuard(rel_ptr, lockmode);
    let rel = unsafe { PgRelation::from_pg(rel_ptr) };
    let tupdesc = rel.tuple_desc();
    for attr in tupdesc.iter() {
        if attr.attisdropped || attr.attnum <= 0 {
            continue;
        }
        let matched = match col.attnum {
            Some(an) => attr.attnum == an,
            None => pgrx::name_data_to_str(&attr.attname) == col.name,
        };
        if matched {
            return Ok(!attr.attnotnull);
        }
    }
    Err(format!("column '{}' not found on source table", col.name).into())
}

/// Resolve the backfill `ScalarDefault` (and `nullable`) for a newly added column on `relid`.
pub(crate) fn resolve_added_column_default(
    relid: pg_sys::Oid,
    col: &SourceColumn,
) -> Result<(ScalarDefault, bool)> {
    let lockmode = pg_sys::AccessShareLock as pg_sys::LOCKMODE;
    let rel_ptr = unsafe { pg_sys::try_relation_open(relid, lockmode) };
    if rel_ptr.is_null() {
        return Err(format!("relation {} does not exist", relid.to_u32()).into());
    }
    let guard = RelationCloseGuard(rel_ptr, lockmode);
    let rel = unsafe { PgRelation::from_pg(rel_ptr) };
    let tupdesc = rel.tuple_desc();

    let mut found = None;
    for attr in tupdesc.iter() {
        if attr.attisdropped || attr.attnum <= 0 {
            continue;
        }
        let matched = match col.attnum {
            Some(an) => attr.attnum == an,
            None => pgrx::name_data_to_str(&attr.attname) == col.name,
        };
        if matched {
            found = Some((
                attr.attnum,
                attr.attnotnull,
                attr.atthasdef,
                attr.attgenerated,
            ));
            break;
        }
    }
    let Some((attnum, attnotnull, atthasdef, attgenerated)) = found else {
        return Err(format!("column '{}' not found on source table", col.name).into());
    };

    if attgenerated != 0 {
        drop(guard);
        return Err(format!(
            "cannot migrate appended parts: newly added generated column '{}' cannot be populated for appended rows",
            col.name
        )
        .into());
    }

    let mut is_null = true;
    let missing_datum = unsafe {
        pg_sys::getmissingattr(tupdesc.as_ptr(), attnum as std::ffi::c_int, &mut is_null)
    };
    if !is_null {
        // Materialize missing datum (including varlena text) before dropping RelationCloseGuard.
        let val = unsafe { scalar_default_from_datum(missing_datum, col)? };
        drop(guard);
        return Ok((val, !attnotnull));
    }
    drop(guard);

    if !attnotnull && !atthasdef {
        return Ok((ScalarDefault::Null, true));
    }
    if attnotnull && !atthasdef {
        return Err(format!(
            "cannot migrate appended parts: newly added NOT NULL column '{}' has no default value",
            col.name
        )
        .into());
    }

    let expr_sql = Spi::get_one_with_args::<String>(
        "SELECT pg_catalog.pg_get_expr(adbin, adrelid)
         FROM pg_catalog.pg_attrdef
         WHERE adrelid = $1 AND adnum = $2",
        &[relid.into(), attnum.into()],
    )?
    .ok_or_else(|| {
        format!(
            "cannot migrate appended parts: default expression missing for column '{}'",
            col.name
        )
    })?;
    let target_type_sql = format_type_sql(col.type_oid, col.atttypmod)?;
    let eval_sql = format!("SELECT ({expr_sql})::{target_type_sql}");
    let single_schema = Arc::new(Schema::new(vec![Field::new(
        &col.name,
        field_type(col.type_oid)?,
        true,
    )]));

    let default_val = run_in_subtransaction(|| -> Result<ScalarDefault> {
        let _snap_guard = crate::convert::TransactionSnapshotGuard::push();
        Spi::connect_mut(|client| -> Result<ScalarDefault> {
            let mut cursor = client.try_open_cursor_mut(&eval_sql, &[])?;
            let Some(batch) = crate::convert::fetch::next(&mut cursor, &single_schema)? else {
                return Err(format!(
                    "cannot migrate appended parts: newly added column '{}' default returned no rows",
                    col.name
                )
                .into());
            };
            if batch.num_rows() == 0 {
                return Err(format!(
                    "cannot migrate appended parts: newly added column '{}' default returned no rows",
                    col.name
                )
                .into());
            }
            scalar_default_from_array_row(batch.column(0), 0, col)
        })
    })
    .map_err(|e| {
        format!(
            "cannot migrate appended parts: failed to evaluate default for column '{}': {e}",
            col.name
        )
    })?;

    if attnotnull && matches!(default_val, ScalarDefault::Null) {
        return Err(format!(
            "cannot migrate appended parts: newly added NOT NULL column '{}' default evaluated to NULL",
            col.name
        )
        .into());
    }

    Ok((default_val, !attnotnull))
}

impl SchemaMigrationPlan {
    pub(crate) fn build(
        relid: pg_sys::Oid,
        old_cols: &[SourceColumn],
        effective_columns: &[SourceColumn],
    ) -> Result<Self> {
        let mapping = map_columns_for_migration(old_cols, effective_columns);
        let mut migrations = Vec::with_capacity(effective_columns.len());
        for (new_col, old_idx_opt) in effective_columns.iter().zip(mapping) {
            match old_idx_opt {
                Some(old_idx) => {
                    let old_col = old_cols[old_idx].clone();
                    let nullable = inspect_column_nullable(relid, new_col)?;
                    if old_col.type_oid != new_col.type_oid
                        && !is_pure_rust_fast_path(&old_col, new_col)
                    {
                        let old_type_sql = format_type_sql(old_col.type_oid, old_col.atttypmod)?;
                        let new_type_sql = format_type_sql(new_col.type_oid, new_col.atttypmod)?;
                        let check_sql = format!("SELECT NULL::{old_type_sql}::{new_type_sql}");
                        run_in_subtransaction(|| -> Result<()> {
                            let _snap_guard = crate::convert::TransactionSnapshotGuard::push();
                            Spi::run(&check_sql)?;
                            Ok(())
                        })
                        .map_err(|e| {
                            format!(
                                "cannot migrate appended parts for column '{}' from {} to {}: {e}",
                                new_col.name, old_type_sql, new_type_sql
                            )
                        })?;
                    }
                    migrations.push(ColumnMigration::Existing {
                        old_col,
                        new_col: new_col.clone(),
                        nullable,
                    });
                }
                None => {
                    let (default, nullable) = resolve_added_column_default(relid, new_col)?;
                    if !nullable && matches!(default, ScalarDefault::Null) {
                        return Err(format!(
                            "cannot migrate appended parts: newly added NOT NULL column '{}' has NULL default",
                            new_col.name
                        )
                        .into());
                    }
                    migrations.push(ColumnMigration::Added {
                        new_col: new_col.clone(),
                        default,
                        nullable,
                    });
                }
            }
        }
        Ok(Self { migrations })
    }
}

pub(crate) fn convert_column_array_fast_path(
    arr: &ArrayRef,
    old_col: &SourceColumn,
    new_col: &SourceColumn,
) -> Option<Result<ArrayRef>> {
    if old_col.type_oid == new_col.type_oid && old_col.atttypmod == new_col.atttypmod {
        return Some(Ok(arr.clone()));
    }

    match (old_col.type_oid, new_col.type_oid) {
        (21, 23) => {
            let src = match arr.as_any().downcast_ref::<Int16Array>() {
                Some(s) => s,
                None => return Some(Err("expected Int16Array".into())),
            };
            let out: Int32Array = src.iter().map(|v| v.map(i32::from)).collect();
            Some(Ok(Arc::new(out)))
        }
        (21, 20) => {
            let src = match arr.as_any().downcast_ref::<Int16Array>() {
                Some(s) => s,
                None => return Some(Err("expected Int16Array".into())),
            };
            let out: Int64Array = src.iter().map(|v| v.map(i64::from)).collect();
            Some(Ok(Arc::new(out)))
        }
        (21, 701) => {
            let src = match arr.as_any().downcast_ref::<Int16Array>() {
                Some(s) => s,
                None => return Some(Err("expected Int16Array".into())),
            };
            let out: Float64Array = src.iter().map(|v| v.map(f64::from)).collect();
            Some(Ok(Arc::new(out)))
        }
        (23, 20) => {
            let src = match arr.as_any().downcast_ref::<Int32Array>() {
                Some(s) => s,
                None => return Some(Err("expected Int32Array".into())),
            };
            let out: Int64Array = src.iter().map(|v| v.map(i64::from)).collect();
            Some(Ok(Arc::new(out)))
        }
        (23, 701) => {
            let src = match arr.as_any().downcast_ref::<Int32Array>() {
                Some(s) => s,
                None => return Some(Err("expected Int32Array".into())),
            };
            let out: Float64Array = src.iter().map(|v| v.map(f64::from)).collect();
            Some(Ok(Arc::new(out)))
        }
        (20, 701) => {
            let src = match arr.as_any().downcast_ref::<Int64Array>() {
                Some(s) => s,
                None => return Some(Err("expected Int64Array".into())),
            };
            let out: Float64Array = src.iter().map(|v| v.map(|x| x as f64)).collect();
            Some(Ok(Arc::new(out)))
        }
        (1082, 1114) => {
            let src = match arr.as_any().downcast_ref::<Date32Array>() {
                Some(s) => s,
                None => return Some(Err("expected Date32Array".into())),
            };
            let mut vals = Vec::with_capacity(src.len());
            for opt in src.iter() {
                match opt {
                    None => vals.push(None),
                    Some(days) => match i64::from(days).checked_mul(86_400_000_000) {
                        Some(micros) => vals.push(Some(micros)),
                        None => return Some(Err("date to timestamp conversion overflow".into())),
                    },
                }
            }
            let out: TimestampMicrosecondArray = vals.into_iter().collect();
            Some(Ok(Arc::new(out)))
        }
        (25 | 1042 | 1043, 25 | 1042 | 1043) => {
            let mut tmp = if old_col.type_oid == 1042 && new_col.type_oid != 1042 {
                let src = match arr.as_any().downcast_ref::<StringArray>() {
                    Some(s) => s,
                    None => return Some(Err("expected StringArray".into())),
                };
                let out: StringArray = src
                    .iter()
                    .map(|opt| opt.map(|s| s.trim_end_matches(' ')))
                    .collect();
                Arc::new(out) as ArrayRef
            } else {
                arr.clone()
            };
            if new_col.type_oid == 1042 {
                if let Some(w) = bpchar_width(1042, new_col.atttypmod) {
                    tmp = match direct_ingest::pad_bpchar_array(&tmp, w) {
                        Ok(a) => a,
                        Err(e) => {
                            return Some(Err(format!(
                                "cannot migrate appended parts for column '{}': {e}",
                                new_col.name
                            )
                            .into()))
                        }
                    };
                }
            } else if new_col.type_oid == 1043 {
                if let Some(w) = varchar_width(1043, new_col.atttypmod) {
                    tmp = match direct_ingest::enforce_varchar_array(&tmp, w) {
                        Ok(a) => a,
                        Err(e) => {
                            return Some(Err(format!(
                                "cannot migrate appended parts for column '{}': {e}",
                                new_col.name
                            )
                            .into()))
                        }
                    };
                }
            }
            Some(Ok(tmp))
        }
        _ => None,
    }
}

pub(crate) fn convert_column_array(
    arr: &ArrayRef,
    old_col: &SourceColumn,
    new_col: &SourceColumn,
) -> Result<ArrayRef> {
    if let Some(res) = convert_column_array_fast_path(arr, old_col, new_col) {
        return res;
    }

    let target_dt = field_type(new_col.type_oid)?;
    if arr.is_empty() {
        return Ok(new_empty_array(&target_dt));
    }

    let old_type_sql = format_type_sql(old_col.type_oid, old_col.atttypmod)?;
    let new_type_sql = format_type_sql(new_col.type_oid, new_col.atttypmod)?;
    let single_schema = Arc::new(Schema::new(vec![Field::new(
        &new_col.name,
        target_dt.clone(),
        true,
    )]));

    let cast_sql = if matches!(old_col.type_oid, 1042 | 1043) {
        format!(
            "SELECT (v::{old_type_sql})::{new_type_sql} FROM pg_catalog.unnest($1::text[]) AS t(v)"
        )
    } else {
        format!("SELECT v::{new_type_sql} FROM pg_catalog.unnest($1::{old_type_sql}[]) AS t(v)")
    };

    run_in_subtransaction(|| -> Result<ArrayRef> {
        let _snap_guard = crate::convert::TransactionSnapshotGuard::push();
        Spi::connect_mut(|client| -> Result<ArrayRef> {
            let mut cursor = match old_col.type_oid {
                16 => {
                    let vals: Vec<Option<bool>> = arr
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .ok_or("expected BooleanArray")?
                        .iter()
                        .collect();
                    client.try_open_cursor_mut(&cast_sql, &[vals.into()])?
                }
                21 => {
                    let vals: Vec<Option<i16>> = arr
                        .as_any()
                        .downcast_ref::<Int16Array>()
                        .ok_or("expected Int16Array")?
                        .iter()
                        .collect();
                    client.try_open_cursor_mut(&cast_sql, &[vals.into()])?
                }
                23 => {
                    let vals: Vec<Option<i32>> = arr
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .ok_or("expected Int32Array")?
                        .iter()
                        .collect();
                    client.try_open_cursor_mut(&cast_sql, &[vals.into()])?
                }
                20 => {
                    let vals: Vec<Option<i64>> = arr
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or("expected Int64Array")?
                        .iter()
                        .collect();
                    client.try_open_cursor_mut(&cast_sql, &[vals.into()])?
                }
                701 => {
                    let vals: Vec<Option<f64>> = arr
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .ok_or("expected Float64Array")?
                        .iter()
                        .collect();
                    client.try_open_cursor_mut(&cast_sql, &[vals.into()])?
                }
                1082 => {
                    let src = arr
                        .as_any()
                        .downcast_ref::<Date32Array>()
                        .ok_or("expected Date32Array")?;
                    let mut vals = Vec::with_capacity(src.len());
                    for opt in src.iter() {
                        match opt {
                            None => vals.push(None),
                            Some(days) => {
                                let pg_days = days
                                    .checked_sub(10_957)
                                    .ok_or("date out of PostgreSQL range")?;
                                let d = pgrx::datum::Date::try_from(pg_days)
                                    .map_err(|_| "date out of PostgreSQL range")?;
                                vals.push(Some(d));
                            }
                        }
                    }
                    client.try_open_cursor_mut(&cast_sql, &[vals.into()])?
                }
                1114 => {
                    let src = arr
                        .as_any()
                        .downcast_ref::<TimestampMicrosecondArray>()
                        .ok_or("expected TimestampMicrosecondArray")?;
                    let mut vals = Vec::with_capacity(src.len());
                    for opt in src.iter() {
                        match opt {
                            None => vals.push(None),
                            Some(micros) => {
                                let pg_micros = micros
                                    .checked_sub(946_684_800_000_000)
                                    .ok_or("timestamp out of PostgreSQL range")?;
                                let ts = pgrx::datum::Timestamp::try_from(pg_micros)
                                    .map_err(|_| "timestamp out of PostgreSQL range")?;
                                vals.push(Some(ts));
                            }
                        }
                    }
                    client.try_open_cursor_mut(&cast_sql, &[vals.into()])?
                }
                25 | 1042 | 1043 => {
                    let vals: Vec<Option<String>> = arr
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .ok_or("expected StringArray")?
                        .iter()
                        .map(|opt| opt.map(str::to_owned))
                        .collect();
                    client.try_open_cursor_mut(&cast_sql, &[vals.into()])?
                }
                _ => {
                    return Err(
                        format!("unsupported source column type OID {}", old_col.type_oid).into(),
                    )
                }
            };

            let mut chunks = Vec::new();
            while let Some(batch) = crate::convert::fetch::next(&mut cursor, &single_schema)? {
                chunks.push(batch.column(0).clone());
            }
            if chunks.is_empty() {
                Ok(new_empty_array(&target_dt))
            } else if chunks.len() == 1 {
                Ok(chunks.pop().unwrap())
            } else {
                let refs: Vec<&dyn Array> = chunks.iter().map(Arc::as_ref).collect();
                Ok(arrow::compute::concat(&refs)?)
            }
        })
    })
    .map_err(|e| {
        format!(
            "cannot migrate appended parts for column '{}' from {} to {}: {e}",
            new_col.name, old_type_sql, new_type_sql
        )
        .into()
    })
}

pub(crate) fn has_source_relfilenode_column() -> bool {
    unsafe {
        let lamina_nsp = pg_sys::get_namespace_oid(c"lamina".as_ptr(), true);
        if lamina_nsp == pg_sys::InvalidOid {
            return false;
        }
        let tables_oid = pg_sys::get_relname_relid(c"tables".as_ptr(), lamina_nsp);
        if tables_oid == pg_sys::InvalidOid {
            return false;
        }
        pg_sys::get_attnum(tables_oid, c"source_relfilenode".as_ptr())
            != pg_sys::InvalidAttrNumber as i16
    }
}

pub(crate) fn has_is_appended_column() -> bool {
    unsafe {
        let lamina_nsp = pg_sys::get_namespace_oid(c"lamina".as_ptr(), true);
        if lamina_nsp == pg_sys::InvalidOid {
            return false;
        }
        let parts_oid = pg_sys::get_relname_relid(c"parts".as_ptr(), lamina_nsp);
        if parts_oid == pg_sys::InvalidOid {
            return false;
        }
        pg_sys::get_attnum(parts_oid, c"is_appended".as_ptr()) != pg_sys::InvalidAttrNumber as i16
    }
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

    #[test]
    fn map_columns_for_migration_handles_rename_drop_add_and_legacy_attnum() {
        let col = |name: &str, oid: u32, arrow: &str, attnum: Option<i16>| SourceColumn {
            name: name.to_owned(),
            type_oid: oid,
            arrow_type: arrow.to_owned(),
            attnum,
            atttypmod: None,
        };
        // Old: (a@1, b@2, c@3)
        let old = vec![
            col("a", 23, "Int32", Some(1)),
            col("b", 23, "Int32", Some(2)),
            col("c", 25, "Utf8", Some(3)),
        ];
        // New: DROP b@2, RENAME a@1 -> a_ren@1, ADD b@4 (same name!), ADD d@5
        let new = vec![
            col("a_ren", 20, "Int64", Some(1)),
            col("c", 25, "Utf8", Some(3)),
            col("b", 23, "Int32", Some(4)),
            col("d", 25, "Utf8", Some(5)),
        ];
        assert_eq!(
            map_columns_for_migration(&old, &new),
            vec![Some(0), Some(2), None, None]
        );

        // Legacy metadata (`attnum: None`) falls back to name only for columns lacking attnum.
        let legacy_old = vec![col("a", 23, "Int32", None), col("b", 25, "Utf8", None)];
        let legacy_new = vec![
            col("a", 23, "Int32", Some(1)),
            col("b", 25, "Utf8", Some(2)),
            col("added", 20, "Int64", Some(3)),
        ];
        assert_eq!(
            map_columns_for_migration(&legacy_old, &legacy_new),
            vec![Some(0), Some(1), None]
        );
    }

    #[test]
    fn map_sort_keys_for_migration_handles_rename_drop_and_readd() {
        let col = |name: &str, oid: u32, arrow: &str, attnum: Option<i16>| SourceColumn {
            name: name.to_owned(),
            type_oid: oid,
            arrow_type: arrow.to_owned(),
            attnum,
            atttypmod: None,
        };
        let old = vec![
            col("k1", 23, "Int32", Some(1)),
            col("k2", 25, "Utf8", Some(2)),
            col("k3", 20, "Int64", Some(3)),
            col("v", 25, "Utf8", Some(4)),
        ];
        // Rename k1 -> k1_ren, DROP k2, DROP k3 + ADD k3 (new attnum 5), rename v -> v_ren
        let new = vec![
            col("k1_ren", 23, "Int32", Some(1)),
            col("v_ren", 25, "Utf8", Some(4)),
            col("k3", 20, "Int64", Some(5)),
        ];
        let sort_keys = vec!["k1".to_owned(), "k2".to_owned(), "k3".to_owned()];
        assert_eq!(
            map_sort_keys_for_migration(&sort_keys, &old, &new),
            vec!["k1_ren".to_owned(), "k3".to_owned()]
        );

        // DROP k1 + RENAME k2 -> k1 must not duplicate k1 (k2 claims the renamed column)
        let swap_new = vec![
            col("k1", 25, "Utf8", Some(2)),
            col("v", 25, "Utf8", Some(4)),
        ];
        assert_eq!(
            map_sort_keys_for_migration(&["k1".to_owned(), "k2".to_owned()], &old, &swap_new),
            vec!["k1".to_owned()]
        );

        // Single sort key renamed preserves it instead of becoming empty
        assert_eq!(
            map_sort_keys_for_migration(
                &["k2".to_owned()],
                &old,
                &[col("k2_ren", 25, "Utf8", Some(2))]
            ),
            vec!["k2_ren".to_owned()]
        );

        // Legacy metadata (attnum: None) preserves matching column name
        let legacy_old = vec![col("id", 23, "Int32", None), col("v", 25, "Utf8", None)];
        let legacy_new = vec![
            col("id", 23, "Int32", Some(1)),
            col("v", 25, "Utf8", Some(2)),
        ];
        assert_eq!(
            map_sort_keys_for_migration(&["id".to_owned()], &legacy_old, &legacy_new),
            vec!["id".to_owned()]
        );
    }

    #[test]
    fn convert_column_array_fast_paths_and_width_enforcement() {
        let col = |name: &str, oid: u32, arrow: &str, typmod: Option<i32>| SourceColumn {
            name: name.to_owned(),
            type_oid: oid,
            arrow_type: arrow.to_owned(),
            attnum: Some(1),
            atttypmod: typmod,
        };

        // i16 -> i32, i64, f64
        let i16_arr: ArrayRef = Arc::new(Int16Array::from(vec![Some(-5), None, Some(42)]));
        let c_i16 = col("x", 21, "Int16", None);
        let c_i32 = col("x", 23, "Int32", None);
        let c_i64 = col("x", 20, "Int64", None);
        let c_f64 = col("x", 701, "Float64", None);

        let r_i32 = convert_column_array_fast_path(&i16_arr, &c_i16, &c_i32)
            .unwrap()
            .unwrap();
        assert_eq!(
            r_i32
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(-5), None, Some(42)]
        );
        let r_i64 = convert_column_array_fast_path(&r_i32, &c_i32, &c_i64)
            .unwrap()
            .unwrap();
        assert_eq!(
            r_i64
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(-5), None, Some(42)]
        );
        let r_f64 = convert_column_array_fast_path(&r_i64, &c_i64, &c_f64)
            .unwrap()
            .unwrap();
        assert_eq!(
            r_f64
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(-5.0), None, Some(42.0)]
        );

        // Date32 -> TsMicro
        let d_arr: ArrayRef = Arc::new(Date32Array::from(vec![Some(0), None, Some(10)]));
        let c_date = col("d", 1082, "Date32", None);
        let c_ts = col("d", 1114, "TimestampMicrosecond", None);
        let r_ts = convert_column_array_fast_path(&d_arr, &c_date, &c_ts)
            .unwrap()
            .unwrap();
        assert_eq!(
            r_ts.as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(0), None, Some(864_000_000_000)]
        );

        // bpchar(4) -> text trims trailing spaces; text -> bpchar(4) pads; text -> varchar(4) checks width
        let bp_arr: ArrayRef = Arc::new(StringArray::from(vec![Some("ab  "), None, Some("xy  ")]));
        let c_bp4 = col("s", 1042, "Utf8", Some(8));
        let c_txt = col("s", 25, "Utf8", None);
        let c_vc4 = col("s", 1043, "Utf8", Some(8));

        let r_txt = convert_column_array_fast_path(&bp_arr, &c_bp4, &c_txt)
            .unwrap()
            .unwrap();
        assert_eq!(
            r_txt
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some("ab"), None, Some("xy")]
        );
        let r_bp4 = convert_column_array_fast_path(&r_txt, &c_txt, &c_bp4)
            .unwrap()
            .unwrap();
        assert_eq!(
            r_bp4
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some("ab  "), None, Some("xy  ")]
        );
        let r_vc4 = convert_column_array_fast_path(&r_txt, &c_txt, &c_vc4)
            .unwrap()
            .unwrap();
        assert_eq!(
            r_vc4
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some("ab"), None, Some("xy")]
        );

        let too_long: ArrayRef = Arc::new(StringArray::from(vec![Some("abcde")]));
        assert!(convert_column_array_fast_path(&too_long, &c_txt, &c_bp4)
            .unwrap()
            .is_err());
        assert!(convert_column_array_fast_path(&too_long, &c_txt, &c_vc4)
            .unwrap()
            .is_err());
        assert!(convert_column_array_fast_path(&r_txt, &c_txt, &c_i64).is_none());
    }
}
