//! Format v2 partitioning: expression parsing, canonical key encoding,
//! batch row routing, sound pre-open partition pruning, and transactional
//! lifecycle operations (`set_partition_by`, `list_partitions`, `drop_partition`,
//! `detach_partition`, `truncate_partition`, `compact_partition`).

use std::{cmp::Ordering, collections::BTreeMap, fs, path::Path, sync::Arc};

use arrow::{
    array::{
        Array, BooleanArray, Date32Array, Float64Array, Int16Array, Int32Array, Int64Array,
        StringArray, TimestampMicrosecondArray,
    },
    datatypes::Schema,
    record_batch::RecordBatch,
};
use pgrx::prelude::*;
use sqlparser::{
    ast::{BinaryOperator, DateTimeField, Expr as SqlExpr, UnaryOperator, Value as SqlValue},
    dialect::PostgreSqlDialect,
    parser::Parser,
    tokenizer::Token,
};

use crate::{
    convert::{
        self,
        schema::{self, SourceColumn},
        Result,
    },
    dialect::{func_name_lower, plain_args, SqlDialect},
    exec_v2::{
        generic::time::{self, US_PER_DAY},
        plan::{is_null_literal_expr, parse_literal_for_col, unwrap_nested, CmpOp, NativePred},
    },
    format_v2::{
        index::{pg_f64_cmp, KeyValue},
        reader::PartReader,
        ColType, ColTypeExt, CompressionCodec,
    },
    ingest_v2::{self, FlatColumn, WrittenPartRecord, TARGET_PART_ROWS},
    native_store, reconcile,
};

const PARTITION_BUF_INIT_CAP: usize = 256;

/// Canonical partition key representation.
///
/// Storing `is_null` separately from `key` guarantees `NULL` never collides with
/// empty string `''` or any user-supplied string value.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct PartitionKey {
    pub(crate) is_null: bool,
    pub(crate) key: String,
}

impl PartitionKey {
    #[inline]
    pub(crate) fn null() -> Self {
        Self {
            is_null: true,
            key: String::new(),
        }
    }

    #[inline]
    pub(crate) fn non_null(key: String) -> Self {
        Self {
            is_null: false,
            key,
        }
    }

    pub(crate) fn from_db(key: String, is_null: bool) -> Self {
        if is_null {
            Self::null()
        } else {
            Self::non_null(key)
        }
    }

    pub(crate) fn from_user_arg(arg: Option<&str>, pexpr: &PartitionExpr) -> Self {
        match arg {
            None => Self::null(),
            Some(s) => {
                if pexpr.kind == PartitionExprKind::Column && pexpr.is_bpchar {
                    Self::non_null(s.trim_end_matches(' ').to_string())
                } else {
                    Self::non_null(s.to_string())
                }
            }
        }
    }

    #[allow(dead_code)]
    pub(crate) fn to_option_string(&self) -> Option<String> {
        if self.is_null {
            None
        } else {
            Some(self.key.clone())
        }
    }

    pub(crate) fn display_label(&self) -> String {
        if self.is_null {
            "NULL".to_string()
        } else {
            format!("'{}'", self.key)
        }
    }

    pub(crate) fn sanitize_for_dir(&self) -> String {
        if self.is_null {
            return "NULL".to_string();
        }
        if self.key.is_empty() {
            return "EMPTY".to_string();
        }
        let mut out = String::with_capacity(self.key.len().min(64));
        for b in self.key.bytes().take(64) {
            if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.' {
                out.push(b as char);
            } else {
                out.push('_');
            }
        }
        out
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TruncUnit {
    Year,
    Month,
    Day,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PartitionExprKind {
    Column,
    ToYYYYMM,
    ToYYYYMMDD,
    ToYear,
    DateTrunc(TruncUnit),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PartitionExpr {
    pub(crate) kind: PartitionExprKind,
    pub(crate) col_idx: usize,
    pub(crate) col_name: String,
    pub(crate) col_type: ColType,
    pub(crate) is_bpchar: bool,
}

/// Catalog metadata for one Format v2 part, read before opening `PartReader`s.
#[derive(Debug, Clone)]
pub(crate) struct PartMetaEntry {
    pub(crate) part_id: i64,
    pub(crate) rel_path: String,
    pub(crate) partition_key: PartitionKey,
    pub(crate) granule_count: usize,
    #[allow(dead_code)]
    pub(crate) row_count: i64,
}

/// Written part plus its single partition key.
#[derive(Debug, Clone)]
pub(crate) struct PartitionedWrittenPart {
    pub(crate) record: WrittenPartRecord,
    pub(crate) key: PartitionKey,
}

/// Partition-expression predicate extracted from PostgreSQL FDW quals (`date_trunc`,
/// `date_part`, `toYYYYMM`, `toYYYYMMDD`, `toYear`, `toStartOf*`).
#[derive(Debug, Clone)]
pub(crate) struct PartExprPred {
    pub(crate) kind: PartitionExprKind,
    pub(crate) col_idx: usize,
    pub(crate) op: CmpOp,
    pub(crate) val: KeyValue,
}

fn parse_single_expr(sql: &str) -> std::result::Result<SqlExpr, String> {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return Err("partition expression cannot be empty".into());
    }
    let parse_with = |mut parser: Parser<'_>| -> std::result::Result<SqlExpr, String> {
        let expr = parser
            .parse_expr()
            .map_err(|e| format!("invalid partition expression '{trimmed}': {e}"))?;
        if parser.peek_token().token != Token::EOF {
            return Err(format!(
                "invalid partition expression '{trimmed}': unexpected trailing tokens"
            ));
        }
        Ok(expr)
    };

    let ch_res = crate::dialect::new_clickhouse_parser(trimmed)
        .map_err(|e| format!("invalid partition expression '{trimmed}': {e}"))
        .and_then(&parse_with);
    ch_res.or_else(|ch_err| {
        Parser::new(&PostgreSqlDialect {})
            .try_with_sql(trimmed)
            .map_err(|e| format!("invalid partition expression '{trimmed}': {e}"))
            .and_then(&parse_with)
            .map_err(|_| ch_err)
    })
}

fn resolve_source_col<'a>(
    expr: &SqlExpr,
    columns: &'a [SourceColumn],
) -> std::result::Result<(usize, &'a SourceColumn), String> {
    let SqlExpr::Identifier(ident) = unwrap_nested(expr) else {
        return Err("partition expression argument must be a column name".into());
    };
    let Some((idx, col)) = columns
        .iter()
        .enumerate()
        .find(|(_, c)| c.name.eq_ignore_ascii_case(&ident.value))
    else {
        return Err(format!("partition column '{}' does not exist", ident.value));
    };
    Ok((idx, col))
}

fn require_temporal_col(
    col: &SourceColumn,
    expr_desc: &str,
) -> std::result::Result<ColType, String> {
    let dt = schema::field_type(col.type_oid).map_err(|e| e.to_string())?;
    let ct = ColType::from_arrow(&dt)?;
    if !matches!(ct, ColType::Date32 | ColType::TsMicro) {
        return Err(format!(
            "{expr_desc} requires a DATE or TIMESTAMP column, got '{}' ({:?})",
            col.name, ct
        ));
    }
    Ok(ct)
}

fn extract_str_lit(expr: &SqlExpr) -> Option<&str> {
    match unwrap_nested(expr) {
        SqlExpr::Value(v) => match &v.value {
            SqlValue::SingleQuotedString(s) => Some(s.as_str()),
            _ => None,
        },
        _ => None,
    }
}

/// Parse and validate a `partition_by` expression against `columns`.
pub(crate) fn parse_partition_expr(
    expr_str: &str,
    columns: &[SourceColumn],
) -> std::result::Result<PartitionExpr, String> {
    let ast = parse_single_expr(expr_str)?;
    let node = unwrap_nested(&ast);
    match node {
        SqlExpr::Identifier(_) => {
            let (col_idx, col) = resolve_source_col(node, columns)?;
            let dt = schema::field_type(col.type_oid).map_err(|e| e.to_string())?;
            let col_type = ColType::from_arrow(&dt)?;
            Ok(PartitionExpr {
                kind: PartitionExprKind::Column,
                col_idx,
                col_name: col.name.clone(),
                col_type,
                is_bpchar: col.type_oid == 1042,
            })
        }
        SqlExpr::Extract { field, expr, .. } => {
            if !matches!(field, DateTimeField::Year) {
                return Err(format!(
                    "unsupported EXTRACT field in partition expression: {field}; supported: YEAR"
                ));
            }
            let (col_idx, col) = resolve_source_col(expr, columns)?;
            let col_type = require_temporal_col(col, "EXTRACT(YEAR FROM ...)")?;
            Ok(PartitionExpr {
                kind: PartitionExprKind::ToYear,
                col_idx,
                col_name: col.name.clone(),
                col_type,
                is_bpchar: false,
            })
        }
        SqlExpr::Function(func) => {
            if func.filter.is_some()
                || func.over.is_some()
                || !func.within_group.is_empty()
                || func.null_treatment.is_some()
            {
                return Err(format!("unsupported partition expression '{expr_str}'"));
            }
            let fname = func_name_lower(func);
            let args = plain_args(func).ok_or_else(|| {
                format!("unsupported arguments in partition expression '{expr_str}'")
            })?;
            match fname.as_str() {
                "toyyyymm" => {
                    if args.len() != 1 {
                        return Err("toYYYYMM() expects 1 argument".into());
                    }
                    let (col_idx, col) = resolve_source_col(args[0], columns)?;
                    let col_type = require_temporal_col(col, "toYYYYMM()")?;
                    Ok(PartitionExpr {
                        kind: PartitionExprKind::ToYYYYMM,
                        col_idx,
                        col_name: col.name.clone(),
                        col_type,
                        is_bpchar: false,
                    })
                }
                "toyyyymmdd" => {
                    if args.len() != 1 {
                        return Err("toYYYYMMDD() expects 1 argument".into());
                    }
                    let (col_idx, col) = resolve_source_col(args[0], columns)?;
                    let col_type = require_temporal_col(col, "toYYYYMMDD()")?;
                    Ok(PartitionExpr {
                        kind: PartitionExprKind::ToYYYYMMDD,
                        col_idx,
                        col_name: col.name.clone(),
                        col_type,
                        is_bpchar: false,
                    })
                }
                "toyear" => {
                    if args.len() != 1 {
                        return Err("toYear() expects 1 argument".into());
                    }
                    let (col_idx, col) = resolve_source_col(args[0], columns)?;
                    let col_type = require_temporal_col(col, "toYear()")?;
                    Ok(PartitionExpr {
                        kind: PartitionExprKind::ToYear,
                        col_idx,
                        col_name: col.name.clone(),
                        col_type,
                        is_bpchar: false,
                    })
                }
                "tostartofyear" => {
                    if args.len() != 1 {
                        return Err("toStartOfYear() expects 1 argument".into());
                    }
                    let (col_idx, col) = resolve_source_col(args[0], columns)?;
                    let col_type = require_temporal_col(col, "toStartOfYear()")?;
                    Ok(PartitionExpr {
                        kind: PartitionExprKind::DateTrunc(TruncUnit::Year),
                        col_idx,
                        col_name: col.name.clone(),
                        col_type,
                        is_bpchar: false,
                    })
                }
                "tostartofmonth" => {
                    if args.len() != 1 {
                        return Err("toStartOfMonth() expects 1 argument".into());
                    }
                    let (col_idx, col) = resolve_source_col(args[0], columns)?;
                    let col_type = require_temporal_col(col, "toStartOfMonth()")?;
                    Ok(PartitionExpr {
                        kind: PartitionExprKind::DateTrunc(TruncUnit::Month),
                        col_idx,
                        col_name: col.name.clone(),
                        col_type,
                        is_bpchar: false,
                    })
                }
                "tostartofday" => {
                    if args.len() != 1 {
                        return Err("toStartOfDay() expects 1 argument".into());
                    }
                    let (col_idx, col) = resolve_source_col(args[0], columns)?;
                    let col_type = require_temporal_col(col, "toStartOfDay()")?;
                    Ok(PartitionExpr {
                        kind: PartitionExprKind::DateTrunc(TruncUnit::Day),
                        col_idx,
                        col_name: col.name.clone(),
                        col_type,
                        is_bpchar: false,
                    })
                }
                "date_trunc" | "datetrunc" => {
                    if args.len() != 2 {
                        return Err("date_trunc() expects 2 arguments".into());
                    }
                    let unit_raw = extract_str_lit(args[0])
                        .ok_or("date_trunc() first argument must be a string literal")?;
                    let unit = match unit_raw.trim().to_ascii_lowercase().as_str() {
                        "year" | "years" => TruncUnit::Year,
                        "month" | "months" => TruncUnit::Month,
                        "day" | "days" => TruncUnit::Day,
                        other => {
                            return Err(format!(
                                "unsupported date_trunc unit '{other}' in partition expression; supported: 'year', 'month', 'day'"
                            ));
                        }
                    };
                    let (col_idx, col) = resolve_source_col(args[1], columns)?;
                    let col_type = require_temporal_col(col, "date_trunc()")?;
                    Ok(PartitionExpr {
                        kind: PartitionExprKind::DateTrunc(unit),
                        col_idx,
                        col_name: col.name.clone(),
                        col_type,
                        is_bpchar: false,
                    })
                }
                "date_part" | "datepart" => {
                    if args.len() != 2 {
                        return Err("date_part() expects 2 arguments".into());
                    }
                    let field_raw = extract_str_lit(args[0])
                        .ok_or("date_part() first argument must be a string literal")?;
                    if !field_raw.trim().eq_ignore_ascii_case("year") {
                        return Err(format!(
                            "unsupported date_part field '{field_raw}' in partition expression; supported: 'year'"
                        ));
                    }
                    let (col_idx, col) = resolve_source_col(args[1], columns)?;
                    let col_type = require_temporal_col(col, "date_part()")?;
                    Ok(PartitionExpr {
                        kind: PartitionExprKind::ToYear,
                        col_idx,
                        col_name: col.name.clone(),
                        col_type,
                        is_bpchar: false,
                    })
                }
                _ => Err(format!(
                    "unsupported partition expression '{expr_str}'; supported: column, toYYYYMM(col), toYYYYMMDD(col), toYear(col), EXTRACT(YEAR FROM col), date_trunc('year'|'month'|'day', col), toStartOfYear/Month/Day(col)"
                )),
            }
        }
        _ => Err(format!("unsupported partition expression '{expr_str}'")),
    }
}

#[inline]
fn format_f64_canonical(v: f64) -> String {
    if v.is_nan() {
        "NaN".to_string()
    } else if v == 0.0 {
        // Canonicalize -0.0 -> 0.0.
        "0".to_string()
    } else if v.is_infinite() {
        if v.is_sign_positive() {
            "Infinity".to_string()
        } else {
            "-Infinity".to_string()
        }
    } else {
        v.to_string()
    }
}

#[inline]
fn format_date_days(days: i64) -> String {
    let (y, m, d) = time::civil_from_days(days);
    if y < 0 {
        format!("-{:04}-{m:02}-{d:02}", y.unsigned_abs())
    } else {
        format!("{y:04}-{m:02}-{d:02}")
    }
}

#[inline]
fn format_ts_micro(us: i64) -> String {
    let days = time::floor_div(us, US_PER_DAY);
    let (y, m, d) = time::civil_from_days(days);
    let rem = (us - days * US_PER_DAY) as u64;
    let secs = rem / 1_000_000;
    let frac = rem % 1_000_000;
    let hh = secs / 3600;
    let mm = (secs / 60) % 60;
    let ss = secs % 60;
    let date_part = if y < 0 {
        format!("-{:04}-{m:02}-{d:02}", y.unsigned_abs())
    } else {
        format!("{y:04}-{m:02}-{d:02}")
    };
    if frac == 0 {
        format!("{date_part} {hh:02}:{mm:02}:{ss:02}")
    } else {
        let frac_full = format!("{frac:06}");
        let frac_trimmed = frac_full.trim_end_matches('0');
        format!("{date_part} {hh:02}:{mm:02}:{ss:02}.{frac_trimmed}")
    }
}

#[inline]
fn eval_temporal_days(kind: PartitionExprKind, days: i64) -> String {
    let (y, m, d) = time::civil_from_days(days);
    match kind {
        PartitionExprKind::Column => format_date_days(days),
        PartitionExprKind::ToYYYYMM => {
            if y < 0 {
                format!("-{:04}{m:02}", y.unsigned_abs())
            } else {
                format!("{y:04}{m:02}")
            }
        }
        PartitionExprKind::ToYYYYMMDD => {
            if y < 0 {
                format!("-{:04}{m:02}{d:02}", y.unsigned_abs())
            } else {
                format!("{y:04}{m:02}{d:02}")
            }
        }
        PartitionExprKind::ToYear => y.to_string(),
        PartitionExprKind::DateTrunc(TruncUnit::Year) => {
            format_date_days(time::days_from_civil(y, 1, 1))
        }
        PartitionExprKind::DateTrunc(TruncUnit::Month) => {
            format_date_days(time::days_from_civil(y, m, 1))
        }
        PartitionExprKind::DateTrunc(TruncUnit::Day) => format_date_days(days),
    }
}

/// Evaluate `expr` on a `KeyValue`.
#[allow(dead_code)]
pub(crate) fn eval_partition_key_value(expr: &PartitionExpr, kv: &KeyValue) -> PartitionKey {
    match kv {
        KeyValue::Null => PartitionKey::null(),
        KeyValue::Bool(b) => PartitionKey::non_null(if *b { "true" } else { "false" }.to_string()),
        KeyValue::I16(v) => PartitionKey::non_null(v.to_string()),
        KeyValue::I32(v) => PartitionKey::non_null(v.to_string()),
        KeyValue::I64(v) => PartitionKey::non_null(v.to_string()),
        KeyValue::F64(v) => PartitionKey::non_null(format_f64_canonical(*v)),
        KeyValue::Date32(days) => {
            PartitionKey::non_null(eval_temporal_days(expr.kind, *days as i64))
        }
        KeyValue::TsMicro(us) => match expr.kind {
            PartitionExprKind::Column => PartitionKey::non_null(format_ts_micro(*us)),
            _ => {
                let days = time::floor_div(*us, US_PER_DAY);
                PartitionKey::non_null(eval_temporal_days(expr.kind, days))
            }
        },
        KeyValue::Utf8(s) => {
            if expr.is_bpchar {
                PartitionKey::non_null(s.trim_end_matches(' ').to_string())
            } else {
                PartitionKey::non_null(s.clone())
            }
        }
    }
}

/// Evaluate `expr` across all rows in `batch`.
pub(crate) fn eval_partition_keys_batch(
    expr: &PartitionExpr,
    batch: &RecordBatch,
) -> std::result::Result<Vec<PartitionKey>, String> {
    let n = batch.num_rows();
    let arr = batch.column(expr.col_idx);
    let mut keys = Vec::with_capacity(n);
    match expr.col_type {
        ColType::Bool => {
            let a = arr
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or("expected BooleanArray for partition column")?;
            for i in 0..n {
                if !a.is_valid(i) {
                    keys.push(PartitionKey::null());
                } else {
                    keys.push(PartitionKey::non_null(
                        if a.value(i) { "true" } else { "false" }.to_string(),
                    ));
                }
            }
        }
        ColType::I16 => {
            let a = arr
                .as_any()
                .downcast_ref::<Int16Array>()
                .ok_or("expected Int16Array for partition column")?;
            for i in 0..n {
                if !a.is_valid(i) {
                    keys.push(PartitionKey::null());
                } else {
                    keys.push(PartitionKey::non_null(a.value(i).to_string()));
                }
            }
        }
        ColType::I32 => {
            let a = arr
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or("expected Int32Array for partition column")?;
            for i in 0..n {
                if !a.is_valid(i) {
                    keys.push(PartitionKey::null());
                } else {
                    keys.push(PartitionKey::non_null(a.value(i).to_string()));
                }
            }
        }
        ColType::I64 => {
            let a = arr
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("expected Int64Array for partition column")?;
            for i in 0..n {
                if !a.is_valid(i) {
                    keys.push(PartitionKey::null());
                } else {
                    keys.push(PartitionKey::non_null(a.value(i).to_string()));
                }
            }
        }
        ColType::F64 => {
            let a = arr
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or("expected Float64Array for partition column")?;
            for i in 0..n {
                if !a.is_valid(i) {
                    keys.push(PartitionKey::null());
                } else {
                    keys.push(PartitionKey::non_null(format_f64_canonical(a.value(i))));
                }
            }
        }
        ColType::Date32 => {
            let a = arr
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or("expected Date32Array for partition column")?;
            for i in 0..n {
                if !a.is_valid(i) {
                    keys.push(PartitionKey::null());
                } else {
                    keys.push(PartitionKey::non_null(eval_temporal_days(
                        expr.kind,
                        a.value(i) as i64,
                    )));
                }
            }
        }
        ColType::TsMicro => {
            let a = arr
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or("expected TimestampMicrosecondArray for partition column")?;
            for i in 0..n {
                if !a.is_valid(i) {
                    keys.push(PartitionKey::null());
                } else {
                    let us = a.value(i);
                    let s = match expr.kind {
                        PartitionExprKind::Column => format_ts_micro(us),
                        _ => eval_temporal_days(expr.kind, time::floor_div(us, US_PER_DAY)),
                    };
                    keys.push(PartitionKey::non_null(s));
                }
            }
        }
        ColType::Utf8 => {
            let a = arr
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or("expected StringArray for partition column")?;
            for i in 0..n {
                if !a.is_valid(i) {
                    keys.push(PartitionKey::null());
                } else if expr.is_bpchar {
                    keys.push(PartitionKey::non_null(
                        a.value(i).trim_end_matches(' ').to_string(),
                    ));
                } else {
                    keys.push(PartitionKey::non_null(a.value(i).to_string()));
                }
            }
        }
    }
    Ok(keys)
}

// ---------------------------------------------------------------------------------------
// Batch-to-Partitioned-Parts Streaming Router
// ---------------------------------------------------------------------------------------

struct PartitionBuffer {
    cols: Vec<FlatColumn>,
    rows: usize,
}

impl PartitionBuffer {
    fn new(col_types: &[ColType]) -> Self {
        Self {
            cols: col_types
                .iter()
                .map(|&ct| FlatColumn::new(ct, PARTITION_BUF_INIT_CAP))
                .collect(),
            rows: 0,
        }
    }
}

pub(crate) struct PartitionedPartSink<'a> {
    table_id: i64,
    columns: &'a [SourceColumn],
    col_types: Vec<ColType>,
    sort_key_ordinals: &'a [usize],
    already_sorted: bool,
    codec: CompressionCodec,
    partition_expr: Option<&'a PartitionExpr>,
    next_part_id: i64,
    total_rows: i64,
    total_buffered: usize,
    buffers: BTreeMap<PartitionKey, PartitionBuffer>,
    parts: Vec<PartitionedWrittenPart>,
}

impl<'a> PartitionedPartSink<'a> {
    pub(crate) fn new(
        table_id: i64,
        start_part_id: i64,
        columns: &'a [SourceColumn],
        sort_key_ordinals: &'a [usize],
        already_sorted: bool,
        codec: CompressionCodec,
        partition_expr: Option<&'a PartitionExpr>,
    ) -> Result<Self> {
        let col_types = columns
            .iter()
            .map(|c| {
                let dt = schema::field_type(c.type_oid)?;
                ColType::from_arrow(&dt).map_err(|e| -> Box<dyn std::error::Error> { e.into() })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            table_id,
            columns,
            col_types,
            sort_key_ordinals,
            already_sorted,
            codec,
            partition_expr,
            next_part_id: start_part_id,
            total_rows: 0,
            total_buffered: 0,
            buffers: BTreeMap::new(),
            parts: Vec::new(),
        })
    }

    fn flush_key(&mut self, key: &PartitionKey) -> Result<()> {
        let Some(buf) = self.buffers.remove(key) else {
            return Ok(());
        };
        self.total_buffered = self.total_buffered.saturating_sub(buf.rows);
        if buf.rows == 0 {
            return Ok(());
        }
        let rec = ingest_v2::write_flat_columns_as_part(
            self.table_id,
            self.next_part_id,
            self.columns,
            &self.col_types,
            self.sort_key_ordinals,
            &buf.cols,
            buf.rows,
            self.already_sorted,
            self.codec,
        )?;
        self.next_part_id += 1;
        self.parts.push(PartitionedWrittenPart {
            record: rec,
            key: key.clone(),
        });
        Ok(())
    }

    pub(crate) fn push_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(());
        }
        let Some(pexpr) = self.partition_expr else {
            let unpart_key = PartitionKey::non_null(String::new());
            let buf = self
                .buffers
                .entry(unpart_key.clone())
                .or_insert_with(|| PartitionBuffer::new(&self.col_types));
            for (c, arr) in batch.columns().iter().enumerate() {
                buf.cols[c].push_array(arr)?;
            }
            buf.rows += n;
            self.total_rows += n as i64;
            self.total_buffered += n;
            if buf.rows >= TARGET_PART_ROWS {
                self.flush_key(&unpart_key)?;
            }
            return Ok(());
        };

        let keys = eval_partition_keys_batch(pexpr, batch)?;
        let mut start = 0usize;
        while start < n {
            let k = &keys[start];
            let mut end = start + 1;
            while end < n && &keys[end] == k {
                end += 1;
            }
            let run_len = end - start;
            let buf = self
                .buffers
                .entry(k.clone())
                .or_insert_with(|| PartitionBuffer::new(&self.col_types));
            if run_len == n {
                for (c, arr) in batch.columns().iter().enumerate() {
                    buf.cols[c].push_array(arr)?;
                }
            } else if run_len > 1 {
                for (c, arr) in batch.columns().iter().enumerate() {
                    let sliced = arr.slice(start, run_len);
                    buf.cols[c].push_array(&sliced)?;
                }
            } else {
                for (c, arr) in batch.columns().iter().enumerate() {
                    buf.cols[c].push_array_row(arr.as_ref(), start)?;
                }
            }
            buf.rows += run_len;
            self.total_rows += run_len as i64;
            self.total_buffered += run_len;
            if buf.rows >= TARGET_PART_ROWS {
                let k_owned = k.clone();
                self.flush_key(&k_owned)?;
            }
            start = end;
        }

        while self.total_buffered >= TARGET_PART_ROWS {
            let largest_key = self
                .buffers
                .iter()
                .max_by_key(|(_, b)| b.rows)
                .map(|(k, _)| k.clone());
            match largest_key {
                Some(k) => self.flush_key(&k)?,
                None => break,
            }
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<(i64, Vec<PartitionedWrittenPart>, i64)> {
        let keys: Vec<PartitionKey> = self.buffers.keys().cloned().collect();
        for k in keys {
            self.flush_key(&k)?;
        }
        Ok((self.total_rows, self.parts, self.next_part_id))
    }
}

/// Stream rows from an SPI `query` into single-partition Format v2 parts when
/// `partition_expr` is `Some(...)`, or unpartitioned parts when `None`.
pub(crate) fn stream_query_to_parts_partitioned(
    query: &str,
    table_id: i64,
    start_part_id: i64,
    columns: &[SourceColumn],
    arrow_schema: &Arc<Schema>,
    sort_key_ordinals: &[usize],
    already_sorted: bool,
    partition_expr: Option<&PartitionExpr>,
) -> Result<(i64, Vec<PartitionedWrittenPart>, i64)> {
    let codec = crate::configured_storage_compression();
    let mut sink = PartitionedPartSink::new(
        table_id,
        start_part_id,
        columns,
        sort_key_ordinals,
        already_sorted,
        codec,
        partition_expr,
    )?;

    {
        let _snap_guard = convert::TransactionSnapshotGuard::push();
        Spi::connect(|client| -> Result<()> {
            let mut cursor = client.open_cursor(query, &[]);
            while let Some(batch) = convert::fetch::next(&mut cursor, arrow_schema)? {
                sink.push_batch(&batch)?;
            }
            Ok(())
        })?;
    }

    sink.finish()
}

pub(crate) fn insert_part_records_partitioned(
    table_id: i64,
    parts: &[PartitionedWrittenPart],
    is_appended: bool,
) -> Result<()> {
    if parts.is_empty() {
        return Ok(());
    }
    Spi::connect_mut(|client| -> Result<()> {
        for p in parts {
            client.update(
                "INSERT INTO lamina.parts
                    (table_id, part_id, rel_path, row_count, byte_size, granule_count, is_appended, partition_key, partition_is_null)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
                None,
                &[
                    table_id.into(),
                    p.record.part_id.into(),
                    p.record.rel_path.as_str().into(),
                    p.record.row_count.into(),
                    p.record.byte_size.into(),
                    p.record.granule_count.into(),
                    is_appended.into(),
                    p.key.key.as_str().into(),
                    p.key.is_null.into(),
                ],
            )?;
        }
        Ok(())
    })
}

// ---------------------------------------------------------------------------------------
// Sound Pre-Open Partition Pruning
// ---------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PartPredEval {
    DefiniteTrue,
    DefiniteFalse,
    DefiniteNull,
    /// Definitely `FALSE` or `NULL` (never `TRUE`), e.g. `Indeterminate AND DefiniteNull`.
    FalseOrNull,
    Indeterminate,
}

impl PartPredEval {
    #[inline]
    fn may_pass_where(self) -> bool {
        matches!(self, Self::DefiniteTrue | Self::Indeterminate)
    }

    #[inline]
    fn not(self) -> Self {
        match self {
            Self::DefiniteTrue => Self::DefiniteFalse,
            Self::DefiniteFalse => Self::DefiniteTrue,
            Self::DefiniteNull => Self::DefiniteNull,
            Self::FalseOrNull | Self::Indeterminate => Self::Indeterminate,
        }
    }

    #[inline]
    fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::DefiniteFalse, _) | (_, Self::DefiniteFalse) => Self::DefiniteFalse,
            (Self::DefiniteTrue, x) | (x, Self::DefiniteTrue) => x,
            (Self::DefiniteNull, Self::DefiniteNull) => Self::DefiniteNull,
            (Self::DefiniteNull | Self::FalseOrNull, _)
            | (_, Self::DefiniteNull | Self::FalseOrNull) => Self::FalseOrNull,
            (Self::Indeterminate, Self::Indeterminate) => Self::Indeterminate,
        }
    }

    #[inline]
    fn or(self, other: Self) -> Self {
        match (self, other) {
            (Self::DefiniteTrue, _) | (_, Self::DefiniteTrue) => Self::DefiniteTrue,
            (Self::DefiniteFalse, x) | (x, Self::DefiniteFalse) => x,
            (Self::DefiniteNull, Self::DefiniteNull) => Self::DefiniteNull,
            (Self::FalseOrNull, Self::DefiniteNull | Self::FalseOrNull)
            | (Self::DefiniteNull, Self::FalseOrNull) => Self::FalseOrNull,
            _ => Self::Indeterminate,
        }
    }
}

#[inline]
fn flip_cmp(op: CmpOp) -> CmpOp {
    match op {
        CmpOp::Eq => CmpOp::Eq,
        CmpOp::Neq => CmpOp::Neq,
        CmpOp::Lt => CmpOp::Gt,
        CmpOp::LtEq => CmpOp::GtEq,
        CmpOp::Gt => CmpOp::Lt,
        CmpOp::GtEq => CmpOp::LtEq,
    }
}

#[derive(Debug, Clone)]
enum TypedRange {
    Exact(KeyValue),
    I64Interval(i64, i64),
    F64Point(f64),
    Date32Interval(i32, i32),
    TsMicroInterval(i64, i64),
}

fn parse_partition_key_to_base_range(
    pk: &PartitionKey,
    pexpr: &PartitionExpr,
) -> Option<TypedRange> {
    if pk.is_null {
        return None;
    }
    let s = pk.key.as_str();
    match pexpr.kind {
        PartitionExprKind::Column => match pexpr.col_type {
            ColType::Bool => match s {
                "true" => Some(TypedRange::Exact(KeyValue::Bool(true))),
                "false" => Some(TypedRange::Exact(KeyValue::Bool(false))),
                _ => None,
            },
            ColType::I16 => s
                .parse::<i16>()
                .ok()
                .map(|v| TypedRange::Exact(KeyValue::I16(v))),
            ColType::I32 => s
                .parse::<i32>()
                .ok()
                .map(|v| TypedRange::Exact(KeyValue::I32(v))),
            ColType::I64 => s
                .parse::<i64>()
                .ok()
                .map(|v| TypedRange::Exact(KeyValue::I64(v))),
            ColType::F64 => {
                let v = if s == "NaN" {
                    f64::NAN
                } else if s == "Infinity" {
                    f64::INFINITY
                } else if s == "-Infinity" {
                    f64::NEG_INFINITY
                } else {
                    s.parse::<f64>().ok()?
                };
                Some(TypedRange::F64Point(v))
            }
            ColType::Date32 => {
                let d = time::parse_date(s).and_then(|v| i32::try_from(v).ok())?;
                Some(TypedRange::Date32Interval(d, d))
            }
            ColType::TsMicro => {
                let us = time::parse_timestamp(s)?;
                Some(TypedRange::TsMicroInterval(us, us))
            }
            ColType::Utf8 => {
                let val = if pexpr.is_bpchar {
                    s.trim_end_matches(' ').to_string()
                } else {
                    s.to_string()
                };
                Some(TypedRange::Exact(KeyValue::Utf8(val)))
            }
        },
        PartitionExprKind::ToYYYYMM => {
            if s.len() != 6 || !s.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            let y: i64 = s[..4].parse().ok()?;
            let m: u32 = s[4..6].parse().ok()?;
            if !(1..=12).contains(&m) {
                return None;
            }
            let lo_d = time::days_from_civil(y, m, 1);
            let hi_d = time::days_from_civil(y, m, time::days_in_month(y, m));
            temporal_days_to_range(pexpr.col_type, lo_d, hi_d)
        }
        PartitionExprKind::ToYYYYMMDD => {
            if s.len() != 8 || !s.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            let y: i64 = s[..4].parse().ok()?;
            let m: u32 = s[4..6].parse().ok()?;
            let d: u32 = s[6..8].parse().ok()?;
            if !(1..=12).contains(&m) || d == 0 || d > time::days_in_month(y, m) {
                return None;
            }
            let day = time::days_from_civil(y, m, d);
            temporal_days_to_range(pexpr.col_type, day, day)
        }
        PartitionExprKind::ToYear => {
            let y: i64 = s.parse().ok()?;
            let lo_d = time::days_from_civil(y, 1, 1);
            let hi_d = time::days_from_civil(y, 12, 31);
            temporal_days_to_range(pexpr.col_type, lo_d, hi_d)
        }
        PartitionExprKind::DateTrunc(unit) => {
            let d0 = time::parse_date(s)?;
            let (y, m, d) = time::civil_from_days(d0);
            let (lo_d, hi_d) = match unit {
                TruncUnit::Year => (
                    time::days_from_civil(y, 1, 1),
                    time::days_from_civil(y, 12, 31),
                ),
                TruncUnit::Month => (
                    time::days_from_civil(y, m, 1),
                    time::days_from_civil(y, m, time::days_in_month(y, m)),
                ),
                TruncUnit::Day => (
                    time::days_from_civil(y, m, d),
                    time::days_from_civil(y, m, d),
                ),
            };
            temporal_days_to_range(pexpr.col_type, lo_d, hi_d)
        }
    }
}

fn temporal_days_to_range(col_type: ColType, lo_d: i64, hi_d: i64) -> Option<TypedRange> {
    match col_type {
        ColType::Date32 => {
            let lo = i32::try_from(lo_d).ok()?;
            let hi = i32::try_from(hi_d).ok()?;
            Some(TypedRange::Date32Interval(lo, hi))
        }
        ColType::TsMicro => {
            let lo = lo_d.checked_mul(US_PER_DAY)?;
            let hi = (hi_d + 1).checked_mul(US_PER_DAY)?.checked_sub(1)?;
            Some(TypedRange::TsMicroInterval(lo, hi))
        }
        _ => None,
    }
}

fn parse_partition_key_to_expr_range(
    pk: &PartitionKey,
    pexpr: &PartitionExpr,
) -> Option<TypedRange> {
    if pk.is_null {
        return None;
    }
    match pexpr.kind {
        PartitionExprKind::Column => parse_partition_key_to_base_range(pk, pexpr),
        PartitionExprKind::ToYYYYMM | PartitionExprKind::ToYYYYMMDD | PartitionExprKind::ToYear => {
            let v = pk.key.parse::<i64>().ok()?;
            Some(TypedRange::I64Interval(v, v))
        }
        PartitionExprKind::DateTrunc(_) => {
            let us = time::parse_timestamp(&pk.key)?;
            Some(TypedRange::TsMicroInterval(us, us))
        }
    }
}

fn cmp_interval<T: Ord>(lo: T, hi: T, op: CmpOp, rhs: T) -> PartPredEval {
    match op {
        CmpOp::Eq => {
            if rhs < lo || rhs > hi {
                PartPredEval::DefiniteFalse
            } else if lo == hi && lo == rhs {
                PartPredEval::DefiniteTrue
            } else {
                PartPredEval::Indeterminate
            }
        }
        CmpOp::Neq => {
            if rhs < lo || rhs > hi {
                PartPredEval::DefiniteTrue
            } else if lo == hi && lo == rhs {
                PartPredEval::DefiniteFalse
            } else {
                PartPredEval::Indeterminate
            }
        }
        CmpOp::Lt => {
            if hi < rhs {
                PartPredEval::DefiniteTrue
            } else if lo >= rhs {
                PartPredEval::DefiniteFalse
            } else {
                PartPredEval::Indeterminate
            }
        }
        CmpOp::LtEq => {
            if hi <= rhs {
                PartPredEval::DefiniteTrue
            } else if lo > rhs {
                PartPredEval::DefiniteFalse
            } else {
                PartPredEval::Indeterminate
            }
        }
        CmpOp::Gt => {
            if lo > rhs {
                PartPredEval::DefiniteTrue
            } else if hi <= rhs {
                PartPredEval::DefiniteFalse
            } else {
                PartPredEval::Indeterminate
            }
        }
        CmpOp::GtEq => {
            if lo >= rhs {
                PartPredEval::DefiniteTrue
            } else if hi < rhs {
                PartPredEval::DefiniteFalse
            } else {
                PartPredEval::Indeterminate
            }
        }
    }
}

fn eval_range_cmp(range: &TypedRange, op: CmpOp, rhs: &KeyValue, is_bpchar: bool) -> PartPredEval {
    if matches!(rhs, KeyValue::Null) {
        return PartPredEval::DefiniteNull;
    }
    match (range, rhs) {
        (TypedRange::Exact(KeyValue::Bool(a)), KeyValue::Bool(b)) => cmp_interval(*a, *a, op, *b),
        (TypedRange::Exact(KeyValue::I16(a)), KeyValue::I16(b)) => cmp_interval(*a, *a, op, *b),
        (TypedRange::Exact(KeyValue::I16(a)), KeyValue::I64(b)) => {
            cmp_interval(*a as i64, *a as i64, op, *b)
        }
        (TypedRange::Exact(KeyValue::I32(a)), KeyValue::I32(b)) => cmp_interval(*a, *a, op, *b),
        (TypedRange::Exact(KeyValue::I32(a)), KeyValue::I64(b)) => {
            cmp_interval(*a as i64, *a as i64, op, *b)
        }
        (TypedRange::Exact(KeyValue::I64(a)), KeyValue::I64(b)) => cmp_interval(*a, *a, op, *b),
        (TypedRange::I64Interval(lo, hi), KeyValue::I64(b)) => cmp_interval(*lo, *hi, op, *b),
        (TypedRange::I64Interval(lo, hi), KeyValue::I32(b)) => {
            cmp_interval(*lo, *hi, op, *b as i64)
        }
        (TypedRange::I64Interval(lo, hi), KeyValue::I16(b)) => {
            cmp_interval(*lo, *hi, op, *b as i64)
        }
        (TypedRange::Exact(KeyValue::Utf8(a)), KeyValue::Utf8(b)) => {
            let lhs = if is_bpchar {
                a.trim_end_matches(' ')
            } else {
                a.as_str()
            };
            let rhs_s = if is_bpchar {
                b.trim_end_matches(' ')
            } else {
                b.as_str()
            };
            cmp_interval(lhs, lhs, op, rhs_s)
        }
        (TypedRange::Date32Interval(lo, hi), KeyValue::Date32(b)) => cmp_interval(*lo, *hi, op, *b),
        (TypedRange::Date32Interval(lo, hi), KeyValue::TsMicro(b)) => {
            let lo_us = (*lo as i64).saturating_mul(US_PER_DAY);
            let hi_us = (*hi as i64).saturating_mul(US_PER_DAY);
            cmp_interval(lo_us, hi_us, op, *b)
        }
        (TypedRange::TsMicroInterval(lo, hi), KeyValue::TsMicro(b)) => {
            cmp_interval(*lo, *hi, op, *b)
        }
        (TypedRange::TsMicroInterval(lo, hi), KeyValue::Date32(b)) => {
            let rhs_us = (*b as i64).saturating_mul(US_PER_DAY);
            cmp_interval(*lo, *hi, op, rhs_us)
        }
        (TypedRange::F64Point(a), KeyValue::F64(b)) => {
            if a.is_nan() || b.is_nan() {
                if matches!(op, CmpOp::Eq) && !a.is_nan() && b.is_nan()
                    || matches!(op, CmpOp::Eq) && a.is_nan() && !b.is_nan()
                {
                    return PartPredEval::DefiniteFalse;
                }
                return PartPredEval::Indeterminate;
            }
            let ord = pg_f64_cmp(*a, *b);
            let res = match op {
                CmpOp::Eq => ord == Ordering::Equal,
                CmpOp::Neq => ord != Ordering::Equal,
                CmpOp::Lt => ord == Ordering::Less,
                CmpOp::LtEq => ord != Ordering::Greater,
                CmpOp::Gt => ord == Ordering::Greater,
                CmpOp::GtEq => ord != Ordering::Less,
            };
            if res {
                PartPredEval::DefiniteTrue
            } else {
                PartPredEval::DefiniteFalse
            }
        }
        _ => PartPredEval::Indeterminate,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SqlTargetMatch {
    BaseCol,
    PartExpr(PartitionExprKind),
}

fn match_sql_expr_target(expr: &SqlExpr, pexpr: &PartitionExpr) -> Option<SqlTargetMatch> {
    let node = unwrap_nested(expr);
    match node {
        SqlExpr::Identifier(id) if id.value.eq_ignore_ascii_case(&pexpr.col_name) => {
            Some(SqlTargetMatch::BaseCol)
        }
        SqlExpr::CompoundIdentifier(parts)
            if parts
                .last()
                .is_some_and(|id| id.value.eq_ignore_ascii_case(&pexpr.col_name)) =>
        {
            Some(SqlTargetMatch::BaseCol)
        }
        SqlExpr::Extract {
            field: DateTimeField::Year,
            expr: inner,
            ..
        } if matches!(pexpr.kind, PartitionExprKind::ToYear)
            && match_sql_expr_target(inner, pexpr) == Some(SqlTargetMatch::BaseCol) =>
        {
            Some(SqlTargetMatch::PartExpr(PartitionExprKind::ToYear))
        }
        SqlExpr::Function(func) => {
            if func.filter.is_some() || func.over.is_some() || !func.within_group.is_empty() {
                return None;
            }
            let fname = func_name_lower(func);
            let args = plain_args(func)?;
            let matched_kind = match (fname.as_str(), args.len()) {
                ("toyyyymm", 1)
                    if match_sql_expr_target(args[0], pexpr) == Some(SqlTargetMatch::BaseCol) =>
                {
                    PartitionExprKind::ToYYYYMM
                }
                ("toyyyymmdd", 1)
                    if match_sql_expr_target(args[0], pexpr) == Some(SqlTargetMatch::BaseCol) =>
                {
                    PartitionExprKind::ToYYYYMMDD
                }
                ("toyear", 1)
                    if match_sql_expr_target(args[0], pexpr) == Some(SqlTargetMatch::BaseCol) =>
                {
                    PartitionExprKind::ToYear
                }
                ("tostartofyear", 1)
                    if match_sql_expr_target(args[0], pexpr) == Some(SqlTargetMatch::BaseCol) =>
                {
                    PartitionExprKind::DateTrunc(TruncUnit::Year)
                }
                ("tostartofmonth", 1)
                    if match_sql_expr_target(args[0], pexpr) == Some(SqlTargetMatch::BaseCol) =>
                {
                    PartitionExprKind::DateTrunc(TruncUnit::Month)
                }
                ("tostartofday", 1)
                    if match_sql_expr_target(args[0], pexpr) == Some(SqlTargetMatch::BaseCol) =>
                {
                    PartitionExprKind::DateTrunc(TruncUnit::Day)
                }
                ("date_trunc" | "datetrunc", 2)
                    if match_sql_expr_target(args[1], pexpr) == Some(SqlTargetMatch::BaseCol) =>
                {
                    let unit_raw = extract_str_lit(args[0])?;
                    let unit = match unit_raw.trim().to_ascii_lowercase().as_str() {
                        "year" | "years" => TruncUnit::Year,
                        "month" | "months" => TruncUnit::Month,
                        "day" | "days" => TruncUnit::Day,
                        _ => return None,
                    };
                    PartitionExprKind::DateTrunc(unit)
                }
                ("date_part" | "datepart", 2)
                    if match_sql_expr_target(args[1], pexpr) == Some(SqlTargetMatch::BaseCol) =>
                {
                    let field_raw = extract_str_lit(args[0])?;
                    if !field_raw.trim().eq_ignore_ascii_case("year") {
                        return None;
                    }
                    PartitionExprKind::ToYear
                }
                _ => return None,
            };
            if matched_kind == pexpr.kind {
                Some(SqlTargetMatch::PartExpr(matched_kind))
            } else {
                None
            }
        }
        _ => None,
    }
}

fn parse_literal_for_target(
    expr: &SqlExpr,
    target: SqlTargetMatch,
    pexpr: &PartitionExpr,
) -> Option<KeyValue> {
    if is_null_literal_expr(expr) {
        return Some(KeyValue::Null);
    }
    match target {
        SqlTargetMatch::BaseCol => {
            if let Some(kv) = parse_literal_for_col(expr, pexpr.col_type, pexpr.is_bpchar, false) {
                return Some(kv);
            }
            if pexpr.col_type == ColType::Date32 {
                return parse_literal_for_col(expr, ColType::TsMicro, false, false);
            }
            None
        }
        SqlTargetMatch::PartExpr(
            PartitionExprKind::ToYYYYMM | PartitionExprKind::ToYYYYMMDD | PartitionExprKind::ToYear,
        ) => {
            if let Some(kv) = parse_literal_for_col(expr, ColType::I64, false, false) {
                return Some(kv);
            }
            if let Some(s) = extract_str_lit(expr) {
                if let Ok(v) = s.trim().parse::<i64>() {
                    return Some(KeyValue::I64(v));
                }
            }
            None
        }
        SqlTargetMatch::PartExpr(PartitionExprKind::DateTrunc(_)) => {
            parse_literal_for_col(expr, ColType::TsMicro, false, false).or_else(|| {
                if let Some(KeyValue::Date32(d)) =
                    parse_literal_for_col(expr, ColType::Date32, false, false)
                {
                    (d as i64).checked_mul(US_PER_DAY).map(KeyValue::TsMicro)
                } else {
                    None
                }
            })
        }
        SqlTargetMatch::PartExpr(PartitionExprKind::Column) => {
            parse_literal_for_col(expr, pexpr.col_type, pexpr.is_bpchar, false)
        }
    }
}

fn eval_sql_expr_on_partition(
    pk: &PartitionKey,
    pexpr: &PartitionExpr,
    pred: &SqlExpr,
    _dialect: SqlDialect,
) -> PartPredEval {
    match unwrap_nested(pred) {
        SqlExpr::Identifier(_) | SqlExpr::CompoundIdentifier(_)
            if pexpr.kind == PartitionExprKind::Column
                && pexpr.col_type == ColType::Bool
                && match_sql_expr_target(pred, pexpr) == Some(SqlTargetMatch::BaseCol) =>
        {
            if pk.is_null {
                return PartPredEval::DefiniteNull;
            }
            match pk.key.as_str() {
                "true" => PartPredEval::DefiniteTrue,
                "false" => PartPredEval::DefiniteFalse,
                _ => PartPredEval::Indeterminate,
            }
        }
        SqlExpr::UnaryOp {
            op: UnaryOperator::Not,
            expr,
        } => eval_sql_expr_on_partition(pk, pexpr, expr, _dialect).not(),
        SqlExpr::IsNull(inner) => {
            if match_sql_expr_target(inner, pexpr).is_some() {
                if pk.is_null {
                    PartPredEval::DefiniteTrue
                } else {
                    PartPredEval::DefiniteFalse
                }
            } else {
                PartPredEval::Indeterminate
            }
        }
        SqlExpr::IsNotNull(inner) => {
            if match_sql_expr_target(inner, pexpr).is_some() {
                if pk.is_null {
                    PartPredEval::DefiniteFalse
                } else {
                    PartPredEval::DefiniteTrue
                }
            } else {
                PartPredEval::Indeterminate
            }
        }
        SqlExpr::BinaryOp { left, op, right } => match op {
            BinaryOperator::And => eval_sql_expr_on_partition(pk, pexpr, left, _dialect)
                .and(eval_sql_expr_on_partition(pk, pexpr, right, _dialect)),
            BinaryOperator::Or => eval_sql_expr_on_partition(pk, pexpr, left, _dialect)
                .or(eval_sql_expr_on_partition(pk, pexpr, right, _dialect)),
            BinaryOperator::Eq
            | BinaryOperator::NotEq
            | BinaryOperator::Lt
            | BinaryOperator::LtEq
            | BinaryOperator::Gt
            | BinaryOperator::GtEq => {
                let base_cmp = match op {
                    BinaryOperator::Eq => CmpOp::Eq,
                    BinaryOperator::NotEq => CmpOp::Neq,
                    BinaryOperator::Lt => CmpOp::Lt,
                    BinaryOperator::LtEq => CmpOp::LtEq,
                    BinaryOperator::Gt => CmpOp::Gt,
                    BinaryOperator::GtEq => CmpOp::GtEq,
                    _ => unreachable!(),
                };
                let (target, lit_expr, cmp_op) = if let Some(t) = match_sql_expr_target(left, pexpr)
                {
                    (t, right.as_ref(), base_cmp)
                } else if let Some(t) = match_sql_expr_target(right, pexpr) {
                    (t, left.as_ref(), flip_cmp(base_cmp))
                } else {
                    return PartPredEval::Indeterminate;
                };
                let Some(rhs) = parse_literal_for_target(lit_expr, target, pexpr) else {
                    return PartPredEval::Indeterminate;
                };
                if pk.is_null || matches!(rhs, KeyValue::Null) {
                    return PartPredEval::DefiniteNull;
                }
                let range_opt = match target {
                    SqlTargetMatch::BaseCol => parse_partition_key_to_base_range(pk, pexpr),
                    SqlTargetMatch::PartExpr(_) => parse_partition_key_to_expr_range(pk, pexpr),
                };
                let Some(range) = range_opt else {
                    return PartPredEval::Indeterminate;
                };
                eval_range_cmp(&range, cmp_op, &rhs, pexpr.is_bpchar)
            }
            _ => PartPredEval::Indeterminate,
        },
        SqlExpr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let Some(target) = match_sql_expr_target(expr, pexpr) else {
                return PartPredEval::Indeterminate;
            };
            let Some(lo_val) = parse_literal_for_target(low, target, pexpr) else {
                return PartPredEval::Indeterminate;
            };
            let Some(hi_val) = parse_literal_for_target(high, target, pexpr) else {
                return PartPredEval::Indeterminate;
            };
            if pk.is_null {
                return PartPredEval::DefiniteNull;
            }
            let range_opt = match target {
                SqlTargetMatch::BaseCol => parse_partition_key_to_base_range(pk, pexpr),
                SqlTargetMatch::PartExpr(_) => parse_partition_key_to_expr_range(pk, pexpr),
            };
            let Some(range) = range_opt else {
                return PartPredEval::Indeterminate;
            };
            let lo_eval = eval_range_cmp(&range, CmpOp::GtEq, &lo_val, pexpr.is_bpchar);
            let hi_eval = eval_range_cmp(&range, CmpOp::LtEq, &hi_val, pexpr.is_bpchar);
            let base = lo_eval.and(hi_eval);
            if *negated {
                base.not()
            } else {
                base
            }
        }
        SqlExpr::InList {
            expr,
            list,
            negated,
        } => {
            let Some(target) = match_sql_expr_target(expr, pexpr) else {
                return PartPredEval::Indeterminate;
            };
            if list.is_empty() {
                return if *negated {
                    PartPredEval::DefiniteTrue
                } else {
                    PartPredEval::DefiniteFalse
                };
            }
            if pk.is_null {
                return PartPredEval::DefiniteNull;
            }
            let range_opt = match target {
                SqlTargetMatch::BaseCol => parse_partition_key_to_base_range(pk, pexpr),
                SqlTargetMatch::PartExpr(_) => parse_partition_key_to_expr_range(pk, pexpr),
            };
            let Some(range) = range_opt else {
                return PartPredEval::Indeterminate;
            };
            let mut acc = PartPredEval::DefiniteFalse;
            for item in list {
                let Some(val) = parse_literal_for_target(item, target, pexpr) else {
                    acc = acc.or(PartPredEval::Indeterminate);
                    continue;
                };
                let eq_eval = eval_range_cmp(&range, CmpOp::Eq, &val, pexpr.is_bpchar);
                acc = acc.or(eq_eval);
                if acc == PartPredEval::DefiniteTrue {
                    break;
                }
            }
            if *negated {
                acc.not()
            } else {
                acc
            }
        }
        _ => PartPredEval::Indeterminate,
    }
}

/// Prune `parts` using a SQL AST predicate `pred`, returning `(surviving, pruned_parts, pruned_granules)`.
pub(crate) fn prune_part_metas(
    parts: &[PartMetaEntry],
    pexpr: &PartitionExpr,
    pred: &SqlExpr,
    dialect: SqlDialect,
) -> (Vec<PartMetaEntry>, usize, usize) {
    let mut surviving = Vec::with_capacity(parts.len());
    let mut pruned_parts = 0usize;
    let mut pruned_granules = 0usize;
    for part in parts {
        if eval_sql_expr_on_partition(&part.partition_key, pexpr, pred, dialect).may_pass_where() {
            surviving.push(part.clone());
        } else {
            pruned_parts += 1;
            pruned_granules += part.granule_count;
        }
    }
    (surviving, pruned_parts, pruned_granules)
}

fn eval_native_pred_on_partition(
    pk: &PartitionKey,
    pexpr: &PartitionExpr,
    pred: &NativePred,
) -> PartPredEval {
    match pred {
        NativePred::Unknown => PartPredEval::DefiniteNull,
        NativePred::And(l, r) => eval_native_pred_on_partition(pk, pexpr, l)
            .and(eval_native_pred_on_partition(pk, pexpr, r)),
        NativePred::Or(l, r) => eval_native_pred_on_partition(pk, pexpr, l)
            .or(eval_native_pred_on_partition(pk, pexpr, r)),
        NativePred::Not(inner) => eval_native_pred_on_partition(pk, pexpr, inner).not(),
        NativePred::IsNull { col, negated } => {
            if *col != pexpr.col_idx {
                return PartPredEval::Indeterminate;
            }
            if pk.is_null {
                if *negated {
                    PartPredEval::DefiniteFalse
                } else {
                    PartPredEval::DefiniteTrue
                }
            } else if *negated {
                PartPredEval::DefiniteTrue
            } else {
                PartPredEval::DefiniteFalse
            }
        }
        NativePred::Cmp { col, op, val } => {
            if *col != pexpr.col_idx {
                return PartPredEval::Indeterminate;
            }
            if pk.is_null || matches!(val, KeyValue::Null) {
                return PartPredEval::DefiniteNull;
            }
            let Some(range) = parse_partition_key_to_base_range(pk, pexpr) else {
                return PartPredEval::Indeterminate;
            };
            eval_range_cmp(&range, *op, val, pexpr.is_bpchar)
        }
        NativePred::Between {
            col,
            lo,
            hi,
            negated,
        } => {
            if *col != pexpr.col_idx {
                return PartPredEval::Indeterminate;
            }
            if pk.is_null {
                return PartPredEval::DefiniteNull;
            }
            let Some(range) = parse_partition_key_to_base_range(pk, pexpr) else {
                return PartPredEval::Indeterminate;
            };
            let base = eval_range_cmp(&range, CmpOp::GtEq, lo, pexpr.is_bpchar)
                .and(eval_range_cmp(&range, CmpOp::LtEq, hi, pexpr.is_bpchar));
            if *negated {
                base.not()
            } else {
                base
            }
        }
        NativePred::InList {
            col,
            vals,
            negated,
            has_null,
        } => {
            if *col != pexpr.col_idx {
                return PartPredEval::Indeterminate;
            }
            if pk.is_null {
                return if vals.is_empty() && !has_null {
                    if *negated {
                        PartPredEval::DefiniteTrue
                    } else {
                        PartPredEval::DefiniteFalse
                    }
                } else {
                    PartPredEval::DefiniteNull
                };
            }
            let Some(range) = parse_partition_key_to_base_range(pk, pexpr) else {
                return PartPredEval::Indeterminate;
            };
            let mut acc = if *has_null {
                PartPredEval::DefiniteNull
            } else {
                PartPredEval::DefiniteFalse
            };
            for v in vals {
                let eq_eval = eval_range_cmp(&range, CmpOp::Eq, v, pexpr.is_bpchar);
                acc = acc.or(eq_eval);
                if acc == PartPredEval::DefiniteTrue {
                    break;
                }
            }
            if *negated {
                acc.not()
            } else {
                acc
            }
        }
        NativePred::Like { .. } => PartPredEval::Indeterminate,
    }
}

fn eval_part_expr_pred_on_partition(
    pk: &PartitionKey,
    pexpr: &PartitionExpr,
    ep: &PartExprPred,
) -> PartPredEval {
    if ep.col_idx != pexpr.col_idx || ep.kind != pexpr.kind {
        return PartPredEval::Indeterminate;
    }
    if pk.is_null || matches!(ep.val, KeyValue::Null) {
        return PartPredEval::DefiniteNull;
    }
    let Some(range) = parse_partition_key_to_expr_range(pk, pexpr) else {
        return PartPredEval::Indeterminate;
    };
    eval_range_cmp(&range, ep.op, &ep.val, pexpr.is_bpchar)
}

/// Prune `parts` for FDW using lowered `NativePred` + extracted `PartExprPred`s.
pub(crate) fn prune_part_metas_fdw(
    parts: &[PartMetaEntry],
    pexpr: &PartitionExpr,
    native_pred: Option<&NativePred>,
    expr_preds: &[PartExprPred],
) -> (Vec<PartMetaEntry>, usize, usize) {
    let mut surviving = Vec::with_capacity(parts.len());
    let mut pruned_parts = 0usize;
    let mut pruned_granules = 0usize;
    for part in parts {
        let mut ev = match native_pred {
            Some(np) => eval_native_pred_on_partition(&part.partition_key, pexpr, np),
            None => PartPredEval::DefiniteTrue,
        };
        for ep in expr_preds {
            ev = ev.and(eval_part_expr_pred_on_partition(
                &part.partition_key,
                pexpr,
                ep,
            ));
        }
        if ev.may_pass_where() {
            surviving.push(part.clone());
        } else {
            pruned_parts += 1;
            pruned_granules += part.granule_count;
        }
    }
    (surviving, pruned_parts, pruned_granules)
}

// ---------------------------------------------------------------------------------------
// M5.2 Hook Points (wired to src/projection.rs)
// ---------------------------------------------------------------------------------------

#[inline]
pub(crate) fn on_table_repartitioned(table_id: i64) {
    crate::projection::on_table_repartitioned(table_id);
}

#[inline]
pub(crate) fn on_base_partition_removed(table_id: i64, _partition_key: &PartitionKey) {
    crate::projection::on_base_partition_removed(table_id);
}

#[inline]
pub(crate) fn on_base_rows_appended(table_id: i64, added_rel_paths: &[String]) {
    crate::projection::on_base_rows_appended(table_id, added_rel_paths);
}

#[inline]
pub(crate) fn on_base_rebuilt(table_id: i64) {
    crate::projection::on_base_rebuilt(table_id);
}

// ---------------------------------------------------------------------------------------
// Lifecycle Helpers & 6 SQL Operations
// ---------------------------------------------------------------------------------------

fn lookup_table_id_by_name(table_name: &str) -> Result<i64> {
    let id_opt = Spi::connect(|client| -> Result<Option<i64>> {
        let mut rows = client.select(
            "SELECT id FROM lamina.tables WHERE name = $1 AND format_version = 2",
            None,
            &[table_name.into()],
        )?;
        match rows.next() {
            Some(r) => Ok(r.get::<i64>(1)?),
            None => Ok(None),
        }
    })?;
    id_opt.ok_or_else(|| format!("lamina v2 table '{table_name}' not found").into())
}

fn hardlink_or_copy_dir(src: &Path, dst: &Path) -> Result<()> {
    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let src_path = entry.path();
        let dst_path = dst.join(entry.file_name());
        if src_path.is_dir() {
            hardlink_or_copy_dir(&src_path, &dst_path)?;
        } else if fs::hard_link(&src_path, &dst_path).is_err() {
            fs::copy(&src_path, &dst_path)?;
        }
    }
    Ok(())
}

fn recompute_table_row_count(table_id: i64) -> Result<i64> {
    Spi::connect_mut(|client| -> Result<i64> {
        let mut rows = client.update(
            "UPDATE lamina.tables
             SET row_count = COALESCE((SELECT sum(row_count)::bigint FROM lamina.parts WHERE table_id = $1), 0)
             WHERE id = $1
             RETURNING row_count",
            None,
            &[table_id.into()],
        )?;
        let rc = rows
            .next()
            .and_then(|r| r.get::<i64>(1).ok().flatten())
            .unwrap_or(0);
        Ok(rc)
    })
}

fn read_part_granules_into_sink(
    rel_paths: &[String],
    columns: &[SourceColumn],
    col_types: &[ColType],
    sink: &mut PartitionedPartSink<'_>,
) -> Result<()> {
    for rel in rel_paths {
        let dir = native_store::resolve_part_dir(rel)?;
        let reader = Arc::new(PartReader::open(&dir)?);
        if reader.meta().row_count == 0 {
            continue;
        }
        let mut col_map = Vec::with_capacity(columns.len());
        for (c, col) in columns.iter().enumerate() {
            let idx = reader
                .meta()
                .columns
                .iter()
                .position(|pc| pc.name == col.name)
                .ok_or_else(|| {
                    format!(
                        "part {} missing column '{}' during repartition",
                        dir.display(),
                        col.name
                    )
                })?;
            if reader.meta().columns[idx].col_type != col_types[c] {
                return Err(format!(
                    "part {} column '{}' type mismatch during repartition",
                    dir.display(),
                    col.name
                )
                .into());
            }
            col_map.push(idx);
        }
        let granule_count = reader.meta().granule_count as usize;
        for g in 0..granule_count {
            let batch = reader.read_granules_batch(&col_map, &[g])?;
            sink.push_batch(&batch)?;
        }
    }
    Ok(())
}

/// Set or change the partitioning expression on an existing Format v2 table and
/// rewrite committed parts into single-partition parts.
pub(crate) fn set_partition_by(table_name: &str, partition_expr: &str) -> Result<i64> {
    let trimmed_expr = partition_expr.trim();
    if trimmed_expr.is_empty() {
        return Err("partition_expr cannot be empty".into());
    }
    let table_id = lookup_table_id_by_name(table_name)?;

    // Acquire canonical lock order (`AccessShareLock(source_relid)` -> `lamina.tables FOR UPDATE`
    // -> `lamina.sync_state FOR UPDATE`) and clean any uncommitted crash orphans.
    let (
        _source_relid,
        pending_inserts,
        needs_rebuild,
        next_part_id,
        meta,
        is_parquet,
        qualified_source,
        live_columns,
    ) = reconcile::lock_table_for_partition_op(table_id)?;

    let effective_columns = if !is_parquet {
        live_columns.clone().unwrap_or_else(|| meta.columns.clone())
    } else {
        meta.columns.clone()
    };
    if effective_columns.is_empty() {
        return Err("zero-column tables are unsupported".into());
    }
    // Validate expression BEFORE mutating anything on disk or in catalog.
    let pexpr = parse_partition_expr(trimmed_expr, &effective_columns)?;

    let schema_changed = !is_parquet
        && live_columns
            .as_ref()
            .is_some_and(|live| !schema::heap_schema_matches(&meta.columns, live));
    let should_rebuild = !is_parquet && (needs_rebuild || schema_changed);

    let effective_sort_keys: Vec<String> = meta
        .sort_keys
        .iter()
        .filter(|k| effective_columns.iter().any(|c| c.name == **k))
        .cloned()
        .collect();
    let arrow_schema = schema::source_arrow_schema(&effective_columns)?;
    let col_types: Vec<ColType> = arrow_schema
        .fields()
        .iter()
        .map(|f| ColType::from_arrow(f.data_type()))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let sort_key_ordinals: Vec<usize> = effective_sort_keys
        .iter()
        .filter_map(|k| arrow_schema.index_of(k).ok())
        .collect();
    let codec = crate::configured_storage_compression();

    let old_parts: Vec<(String, bool)> =
        Spi::connect_mut(|client| -> Result<Vec<(String, bool)>> {
            let rows = client.update(
            "SELECT rel_path, is_appended FROM lamina.parts WHERE table_id = $1 ORDER BY part_id",
            None,
            &[table_id.into()],
        )?;
            let mut out = Vec::new();
            for r in rows {
                if let Some(p) = r.get::<String>(1)? {
                    out.push((p, r.get::<bool>(2)?.unwrap_or(false)));
                }
            }
            Ok(out)
        })?;

    let non_appended_paths: Vec<String> = old_parts
        .iter()
        .filter(|(_, is_app)| is_parquet || !*is_app)
        .map(|(p, _)| p.clone())
        .collect();
    let appended_paths: Vec<String> = old_parts
        .iter()
        .filter(|(_, is_app)| !is_parquet && *is_app)
        .map(|(p, _)| p.clone())
        .collect();
    let old_rel_paths: Vec<String> = old_parts.into_iter().map(|(p, _)| p).collect();

    let (heap_total, new_parts, mid_next_part_id) = if should_rebuild {
        let qsrc = qualified_source.ok_or("linked source heap table was dropped or is missing")?;
        let select_sql = convert::build_select_sql(&qsrc, &effective_columns, &effective_sort_keys);
        stream_query_to_parts_partitioned(
            &select_sql,
            table_id,
            next_part_id,
            &effective_columns,
            &arrow_schema,
            &sort_key_ordinals,
            !effective_sort_keys.is_empty(),
            Some(&pexpr),
        )?
    } else {
        let mut sink = PartitionedPartSink::new(
            table_id,
            next_part_id,
            &effective_columns,
            &sort_key_ordinals,
            false,
            codec,
            Some(&pexpr),
        )?;
        read_part_granules_into_sink(
            &non_appended_paths,
            &effective_columns,
            &col_types,
            &mut sink,
        )?;
        if pending_inserts > 0 && !is_parquet {
            let delta_name = meta
                .delta_table
                .as_deref()
                .ok_or("missing delta_table during set_partition_by")?;
            let qdelta = reconcile::qualified_delta_table(delta_name);
            let select_sql =
                convert::build_select_sql(&qdelta, &effective_columns, &effective_sort_keys);
            let _snap_guard = convert::TransactionSnapshotGuard::push();
            Spi::connect(|client| -> Result<()> {
                let mut cursor = client.open_cursor(&select_sql, &[]);
                while let Some(batch) = convert::fetch::next(&mut cursor, &arrow_schema)? {
                    sink.push_batch(&batch)?;
                }
                Ok(())
            })?;
        }
        sink.finish()?
    };

    let (appended_total, new_appended_parts, new_next_part_id) = if schema_changed
        || appended_paths.is_empty()
    {
        (0i64, Vec::new(), mid_next_part_id)
    } else {
        let mut sink = PartitionedPartSink::new(
            table_id,
            mid_next_part_id,
            &effective_columns,
            &sort_key_ordinals,
            false,
            codec,
            Some(&pexpr),
        )?;
        read_part_granules_into_sink(&appended_paths, &effective_columns, &col_types, &mut sink)?;
        sink.finish()?
    };

    let new_total = heap_total + appended_total;

    Spi::connect_mut(|client| -> Result<()> {
        client.update(
            "DELETE FROM lamina.parts WHERE table_id = $1",
            None,
            &[table_id.into()],
        )?;
        Ok(())
    })?;
    insert_part_records_partitioned(table_id, &new_parts, false)?;
    insert_part_records_partitioned(table_id, &new_appended_parts, true)?;

    if schema_changed {
        let new_delta_name = if let Some(ref old_delta) = meta.delta_table {
            let qold = reconcile::qualified_delta_table(old_delta);
            Spi::run(&format!("DROP TABLE IF EXISTS {qold}"))?;
            Some(reconcile::create_delta_table(table_id, &effective_columns)?)
        } else {
            None
        };
        let schema_json = schema::source_schema_to_json(&effective_columns);
        let sort_keys_opt: Option<Vec<String>> = if effective_sort_keys.is_empty() {
            None
        } else {
            Some(effective_sort_keys)
        };
        Spi::connect_mut(|client| -> Result<()> {
            client.update(
                "UPDATE lamina.tables
                 SET row_count = $1,
                     source_schema = $2::jsonb,
                     sort_keys = $3,
                     delta_table = $4,
                     partition_by = $5
                 WHERE id = $6",
                None,
                &[
                    new_total.into(),
                    pgrx::JsonB(schema_json).into(),
                    sort_keys_opt.into(),
                    new_delta_name.as_deref().into(),
                    trimmed_expr.into(),
                    table_id.into(),
                ],
            )?;
            Ok(())
        })?;
    } else {
        if (should_rebuild || pending_inserts > 0) && !is_parquet {
            if let Some(ref delta_name) = meta.delta_table {
                let qdelta = reconcile::qualified_delta_table(delta_name);
                Spi::run(&format!("DELETE FROM {qdelta}"))?;
            }
        }
        if meta.columns != effective_columns {
            let schema_json = schema::source_schema_to_json(&effective_columns);
            Spi::connect_mut(|client| -> Result<()> {
                client.update(
                    "UPDATE lamina.tables
                     SET row_count = $1,
                         source_schema = $2::jsonb,
                         partition_by = $3
                     WHERE id = $4",
                    None,
                    &[
                        new_total.into(),
                        pgrx::JsonB(schema_json).into(),
                        trimmed_expr.into(),
                        table_id.into(),
                    ],
                )?;
                Ok(())
            })?;
        } else {
            Spi::connect_mut(|client| -> Result<()> {
                client.update(
                    "UPDATE lamina.tables SET row_count = $1, partition_by = $2 WHERE id = $3",
                    None,
                    &[new_total.into(), trimmed_expr.into(), table_id.into()],
                )?;
                Ok(())
            })?;
        }
    }

    Spi::connect_mut(|client| -> Result<()> {
        client.update(
            "UPDATE lamina.sync_state
             SET pending_inserts = 0,
                 needs_rebuild = false,
                 dirty_since = NULL,
                 next_part_id = $1,
                 last_reconciled_at = now(),
                 last_error = NULL
             WHERE table_id = $2",
            None,
            &[new_next_part_id.into(), table_id.into()],
        )?;
        Ok(())
    })?;

    for rel in old_rel_paths {
        if let Ok(dir) = native_store::resolve_part_dir(&rel) {
            native_store::schedule_retire_on_commit(table_id, dir);
        }
    }
    on_table_repartitioned(table_id);

    Ok(new_total)
}

/// List committed partitions on `table_name`.
pub(crate) fn list_partitions(table_name: &str) -> Result<Vec<(Option<String>, i64, i64, i64)>> {
    let (table_id, partition_by): (i64, Option<String>) = Spi::connect(|client| -> Result<_> {
        let mut rows = client.select(
            "SELECT id, partition_by FROM lamina.tables WHERE name = $1 AND format_version = 2",
            None,
            &[table_name.into()],
        )?;
        let row = rows
            .next()
            .ok_or_else(|| format!("lamina v2 table '{table_name}' not found"))?;
        Ok((
            row.get::<i64>(1)?.ok_or("missing table id")?,
            row.get::<String>(2)?,
        ))
    })?;

    if partition_by.is_none() {
        return Ok(Vec::new());
    }

    Spi::connect(|client| -> Result<Vec<(Option<String>, i64, i64, i64)>> {
        let rows = client.select(
            "SELECT CASE WHEN partition_is_null THEN NULL ELSE partition_key END AS pk,
                    count(*)::bigint AS part_count,
                    COALESCE(sum(row_count), 0)::bigint AS row_count,
                    COALESCE(sum(byte_size), 0)::bigint AS byte_size
             FROM lamina.parts
             WHERE table_id = $1
             GROUP BY partition_is_null, partition_key
             ORDER BY partition_is_null ASC, partition_key ASC",
            None,
            &[table_id.into()],
        )?;
        let mut out = Vec::new();
        for r in rows {
            out.push((
                r.get::<String>(1)?,
                r.get::<i64>(2)?.unwrap_or(0),
                r.get::<i64>(3)?.unwrap_or(0),
                r.get::<i64>(4)?.unwrap_or(0),
            ));
        }
        Ok(out)
    })
}

fn remove_partition_impl(
    table_name: &str,
    partition_key: Option<&str>,
    detach: bool,
) -> Result<i64> {
    let table_id = lookup_table_id_by_name(table_name)?;
    let (
        _source_relid,
        pending_inserts,
        needs_rebuild,
        mut next_part_id,
        meta,
        is_parquet,
        _qsrc,
        live_columns,
    ) = reconcile::lock_table_for_partition_op(table_id)?;

    let Some(ref part_by) = meta.partition_by else {
        return Err(format!("lamina table '{table_name}' is not partitioned").into());
    };
    let effective_columns = if !is_parquet {
        live_columns.as_deref().unwrap_or(&meta.columns)
    } else {
        &meta.columns
    };
    let pexpr = parse_partition_expr(part_by, effective_columns)?;
    let target_pk = PartitionKey::from_user_arg(partition_key, &pexpr);

    // Flush pending `_delta_<id>` inserts into single-partition parts first when safe so
    // buffered inserts in the target partition are dropped/detached consistently while
    // buffered inserts in other partitions remain intact.
    let schema_changed = !is_parquet
        && live_columns
            .as_ref()
            .is_some_and(|live| !schema::heap_schema_matches(&meta.columns, live));
    if pending_inserts > 0 && !is_parquet && !needs_rebuild && !schema_changed {
        let arrow_schema = schema::source_arrow_schema(&meta.columns)?;
        let sort_key_ordinals: Vec<usize> = meta
            .sort_keys
            .iter()
            .filter_map(|k| arrow_schema.index_of(k).ok())
            .collect();
        let delta_name = meta
            .delta_table
            .as_deref()
            .ok_or("missing delta_table during partition operation")?;
        let qdelta = reconcile::qualified_delta_table(delta_name);
        let select_sql = convert::build_select_sql(&qdelta, &meta.columns, &meta.sort_keys);
        let (added_rows, new_parts, new_next_part_id) = stream_query_to_parts_partitioned(
            &select_sql,
            table_id,
            next_part_id,
            &meta.columns,
            &arrow_schema,
            &sort_key_ordinals,
            !meta.sort_keys.is_empty(),
            Some(&pexpr),
        )?;
        let flushed_rel_paths: Vec<String> = new_parts
            .iter()
            .map(|p| p.record.rel_path.clone())
            .collect();
        insert_part_records_partitioned(table_id, &new_parts, false)?;
        Spi::run(&format!("DELETE FROM {qdelta}"))?;
        next_part_id = new_next_part_id;
        Spi::connect_mut(|client| -> Result<()> {
            client.update(
                "UPDATE lamina.sync_state
                 SET pending_inserts = 0,
                     dirty_since = NULL,
                     next_part_id = $1,
                     last_reconciled_at = now()
                 WHERE table_id = $2",
                None,
                &[next_part_id.into(), table_id.into()],
            )?;
            Ok(())
        })?;
        let _ = recompute_table_row_count(table_id)?;
        let _ = added_rows;
        on_base_rows_appended(table_id, &flushed_rel_paths);
    }

    let targets: Vec<(i64, String, i64)> = Spi::connect_mut(|client| -> Result<_> {
        let rows = client.update(
            "SELECT part_id, rel_path, row_count
             FROM lamina.parts
             WHERE table_id = $1 AND partition_is_null = $2 AND partition_key = $3
             ORDER BY part_id",
            None,
            &[
                table_id.into(),
                target_pk.is_null.into(),
                target_pk.key.as_str().into(),
            ],
        )?;
        let mut out = Vec::new();
        for r in rows {
            if let (Some(pid), Some(rel)) = (r.get::<i64>(1)?, r.get::<String>(2)?) {
                out.push((pid, rel, r.get::<i64>(3)?.unwrap_or(0)));
            }
        }
        Ok(out)
    })?;

    if targets.is_empty() {
        return Err(format!(
            "partition {} not found on table '{table_name}'",
            target_pk.display_label()
        )
        .into());
    }

    let removed_rows: i64 = targets.iter().map(|(_, _, rc)| *rc).sum();

    if detach {
        let detached_root = native_store::table_dir(table_id)?.join("_detached");
        fs::create_dir_all(&detached_root)?;
        let prefix = target_pk.sanitize_for_dir();
        for (pid, rel, _) in &targets {
            let src_dir = native_store::resolve_part_dir(rel)?;
            let mut dst_dir = detached_root.join(format!("{prefix}_{pid}"));
            if dst_dir.exists() {
                let mut seq = 1usize;
                loop {
                    let cand = detached_root.join(format!("{prefix}_{pid}_{seq}"));
                    if !cand.exists() {
                        dst_dir = cand;
                        break;
                    }
                    seq += 1;
                }
            }
            hardlink_or_copy_dir(&src_dir, &dst_dir)?;
            native_store::schedule_remove_on_abort(dst_dir);
        }
    }

    Spi::connect_mut(|client| -> Result<()> {
        client.update(
            "DELETE FROM lamina.parts
             WHERE table_id = $1 AND partition_is_null = $2 AND partition_key = $3",
            None,
            &[
                table_id.into(),
                target_pk.is_null.into(),
                target_pk.key.as_str().into(),
            ],
        )?;
        Ok(())
    })?;

    let _new_row_count = recompute_table_row_count(table_id)?;

    for (_, rel, _) in targets {
        if let Ok(dir) = native_store::resolve_part_dir(&rel) {
            native_store::schedule_retire_on_commit(table_id, dir);
        }
    }

    on_base_partition_removed(table_id, &target_pk);
    let _ = next_part_id;
    Ok(removed_rows)
}

pub(crate) fn drop_partition(table_name: &str, partition_key: Option<&str>) -> Result<i64> {
    remove_partition_impl(table_name, partition_key, false)
}

pub(crate) fn detach_partition(table_name: &str, partition_key: Option<&str>) -> Result<i64> {
    remove_partition_impl(table_name, partition_key, true)
}

pub(crate) fn truncate_partition(table_name: &str, partition_key: Option<&str>) -> Result<i64> {
    remove_partition_impl(table_name, partition_key, false)
}

pub(crate) fn compact_partition(table_name: &str, partition_key: Option<&str>) -> Result<i64> {
    let table_id = lookup_table_id_by_name(table_name)?;
    reconcile::compact_partition_by_id(table_id, table_name, partition_key)
}

// ---------------------------------------------------------------------------------------
// Unit Tests
// ---------------------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::{
        array::{
            BooleanArray, Date32Array, Float64Array, Int64Array, StringArray,
            TimestampMicrosecondArray,
        },
        datatypes::{DataType, Field, Schema, TimeUnit},
    };

    use super::*;
    use crate::dialect::parse_query;

    fn sample_columns() -> Vec<SourceColumn> {
        vec![
            SourceColumn {
                name: "id".into(),
                type_oid: 20,
                arrow_type: "Int64".into(),
                attnum: Some(1),
                atttypmod: None,
            },
            SourceColumn {
                name: "event_date".into(),
                type_oid: 1082,
                arrow_type: "Date32".into(),
                attnum: Some(2),
                atttypmod: None,
            },
            SourceColumn {
                name: "ts".into(),
                type_oid: 1114,
                arrow_type: "TimestampMicrosecond".into(),
                attnum: Some(3),
                atttypmod: None,
            },
            SourceColumn {
                name: "region".into(),
                type_oid: 25,
                arrow_type: "Utf8".into(),
                attnum: Some(4),
                atttypmod: None,
            },
            SourceColumn {
                name: "code".into(),
                type_oid: 1042,
                arrow_type: "Utf8".into(),
                attnum: Some(5),
                atttypmod: Some(8),
            },
            SourceColumn {
                name: "score".into(),
                type_oid: 701,
                arrow_type: "Float64".into(),
                attnum: Some(6),
                atttypmod: None,
            },
            SourceColumn {
                name: "active".into(),
                type_oid: 16,
                arrow_type: "Boolean".into(),
                attnum: Some(7),
                atttypmod: None,
            },
        ]
    }

    #[test]
    fn parse_valid_and_invalid_partition_exprs() {
        let cols = sample_columns();
        assert_eq!(
            parse_partition_expr("region", &cols).unwrap().kind,
            PartitionExprKind::Column
        );
        assert_eq!(
            parse_partition_expr("toYYYYMM(event_date)", &cols)
                .unwrap()
                .kind,
            PartitionExprKind::ToYYYYMM
        );
        assert_eq!(
            parse_partition_expr("toYYYYMMDD(ts)", &cols).unwrap().kind,
            PartitionExprKind::ToYYYYMMDD
        );
        assert_eq!(
            parse_partition_expr("toYear(ts)", &cols).unwrap().kind,
            PartitionExprKind::ToYear
        );
        assert_eq!(
            parse_partition_expr("EXTRACT(YEAR FROM event_date)", &cols)
                .unwrap()
                .kind,
            PartitionExprKind::ToYear
        );
        assert_eq!(
            parse_partition_expr("date_trunc('month', event_date)", &cols)
                .unwrap()
                .kind,
            PartitionExprKind::DateTrunc(TruncUnit::Month)
        );
        assert_eq!(
            parse_partition_expr("toStartOfDay(ts)", &cols)
                .unwrap()
                .kind,
            PartitionExprKind::DateTrunc(TruncUnit::Day)
        );
        assert_eq!(
            parse_partition_expr("toStartOfYear(ts)", &cols)
                .unwrap()
                .kind,
            PartitionExprKind::DateTrunc(TruncUnit::Year)
        );

        // Reject invalid/missing/volatile/arithmetic expressions cleanly.
        assert!(parse_partition_expr("", &cols).is_err());
        assert!(parse_partition_expr("missing_col", &cols).is_err());
        assert!(parse_partition_expr("toYYYYMM((", &cols).is_err());
        assert!(parse_partition_expr("toYYYYMM(region)", &cols).is_err());
        assert!(parse_partition_expr("now()", &cols).is_err());
        assert!(parse_partition_expr("id + 1", &cols).is_err());
        assert!(parse_partition_expr("date_trunc('second', ts)", &cols).is_err());
        assert!(parse_partition_expr("EXTRACT(MONTH FROM ts)", &cols).is_err());
        assert!(parse_partition_expr("region extra", &cols).is_err());
    }

    #[test]
    fn batch_routing_null_empty_neg_zero_bpchar_and_temporal() {
        let cols = sample_columns();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("event_date", DataType::Date32, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("region", DataType::Utf8, true),
            Field::new("code", DataType::Utf8, true),
            Field::new("score", DataType::Float64, true),
            Field::new("active", DataType::Boolean, true),
        ]));
        let d_feb = time::days_from_civil(2024, 2, 15) as i32;
        let ts_mar = time::days_from_civil(2024, 3, 5) * US_PER_DAY + 3_661_500_000;
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![Some(1), Some(2), Some(3)])),
                Arc::new(Date32Array::from(vec![Some(d_feb), None, Some(d_feb)])),
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(ts_mar),
                    None,
                    Some(ts_mar),
                ])),
                Arc::new(StringArray::from(vec![Some(""), None, Some("us")])),
                Arc::new(StringArray::from(vec![Some("AB  "), Some("AB"), None])),
                Arc::new(Float64Array::from(vec![
                    Some(-0.0),
                    Some(0.0),
                    Some(f64::NAN),
                ])),
                Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
            ],
        )
        .unwrap();

        // NULL vs empty string never collide.
        let p_region = parse_partition_expr("region", &cols).unwrap();
        let rk = eval_partition_keys_batch(&p_region, &batch).unwrap();
        assert_eq!(rk[0], PartitionKey::non_null("".into()));
        assert_eq!(rk[1], PartitionKey::null());
        assert_eq!(rk[2], PartitionKey::non_null("us".into()));
        assert_ne!(rk[0], rk[1]);

        // bpchar trims trailing spaces.
        let p_code = parse_partition_expr("code", &cols).unwrap();
        let ck = eval_partition_keys_batch(&p_code, &batch).unwrap();
        assert_eq!(ck[0], PartitionKey::non_null("AB".into()));
        assert_eq!(ck[1], PartitionKey::non_null("AB".into()));
        assert_eq!(ck[2], PartitionKey::null());

        // -0.0 canonicalizes to 0.0.
        let p_score = parse_partition_expr("score", &cols).unwrap();
        let sk = eval_partition_keys_batch(&p_score, &batch).unwrap();
        assert_eq!(sk[0], PartitionKey::non_null("0".into()));
        assert_eq!(sk[1], PartitionKey::non_null("0".into()));
        assert_eq!(sk[2], PartitionKey::non_null("NaN".into()));

        // Temporal expressions.
        let p_ym = parse_partition_expr("toYYYYMM(event_date)", &cols).unwrap();
        let ymk = eval_partition_keys_batch(&p_ym, &batch).unwrap();
        assert_eq!(ymk[0], PartitionKey::non_null("202402".into()));
        assert_eq!(ymk[1], PartitionKey::null());

        let p_trunc = parse_partition_expr("date_trunc('month', ts)", &cols).unwrap();
        let tk = eval_partition_keys_batch(&p_trunc, &batch).unwrap();
        assert_eq!(tk[0], PartitionKey::non_null("2024-03-01".into()));
        assert_eq!(tk[1], PartitionKey::null());
    }

    fn extract_where(sql: &str, dialect: SqlDialect) -> SqlExpr {
        let q = parse_query(sql, dialect).unwrap();
        let sqlparser::ast::SetExpr::Select(sel) = q.body.as_ref() else {
            panic!("expected select");
        };
        sel.selection.clone().unwrap()
    }

    #[test]
    fn prune_part_metas_soundness_across_predicates() {
        let cols = sample_columns();
        let pexpr = parse_partition_expr("date_trunc('month', event_date)", &cols).unwrap();
        let parts = vec![
            PartMetaEntry {
                part_id: 0,
                rel_path: "p0".into(),
                partition_key: PartitionKey::non_null("2024-01-01".into()),
                granule_count: 2,
                row_count: 100,
            },
            PartMetaEntry {
                part_id: 1,
                rel_path: "p1".into(),
                partition_key: PartitionKey::non_null("2024-02-01".into()),
                granule_count: 3,
                row_count: 150,
            },
            PartMetaEntry {
                part_id: 2,
                rel_path: "p2".into(),
                partition_key: PartitionKey::non_null("2024-03-01".into()),
                granule_count: 4,
                row_count: 200,
            },
            PartMetaEntry {
                part_id: 3,
                rel_path: "p3".into(),
                partition_key: PartitionKey::null(),
                granule_count: 1,
                row_count: 10,
            },
        ];

        // Monotonic base-column half-open range prunes Jan, Mar, NULL.
        let pred = extract_where(
            "SELECT * FROM t WHERE event_date >= DATE '2024-02-01' AND event_date < DATE '2024-03-01'",
            SqlDialect::Postgres,
        );
        let (surv, pp, pg) = prune_part_metas(&parts, &pexpr, &pred, SqlDialect::Postgres);
        assert_eq!(surv.iter().map(|p| p.part_id).collect::<Vec<_>>(), vec![1]);
        assert_eq!(pp, 3);
        assert_eq!(pg, 7);

        // Direct partition expression equality.
        let pred = extract_where(
            "SELECT * FROM t WHERE date_trunc('month', event_date) = '2024-03-01'",
            SqlDialect::Postgres,
        );
        let (surv, pp, pg) = prune_part_metas(&parts, &pexpr, &pred, SqlDialect::Postgres);
        assert_eq!(surv.iter().map(|p| p.part_id).collect::<Vec<_>>(), vec![2]);
        assert_eq!(pp, 3);
        assert_eq!(pg, 6);

        // IS NULL keeps only NULL partition.
        let pred = extract_where(
            "SELECT * FROM t WHERE event_date IS NULL",
            SqlDialect::Postgres,
        );
        let (surv, pp, pg) = prune_part_metas(&parts, &pexpr, &pred, SqlDialect::Postgres);
        assert_eq!(surv.iter().map(|p| p.part_id).collect::<Vec<_>>(), vec![3]);
        assert_eq!(pp, 3);
        assert_eq!(pg, 9);

        // NOT on partial range keeps partial partition Feb and Jan, prunes Mar (and NULL).
        let pred = extract_where(
            "SELECT * FROM t WHERE NOT (event_date >= DATE '2024-02-15')",
            SqlDialect::Postgres,
        );
        let (surv, pp, pg) = prune_part_metas(&parts, &pexpr, &pred, SqlDialect::Postgres);
        assert_eq!(
            surv.iter().map(|p| p.part_id).collect::<Vec<_>>(),
            vec![0, 1]
        );
        assert_eq!(pp, 2);
        assert_eq!(pg, 5);

        // OR with IS NULL keeps matching non-null and NULL partition.
        let pred = extract_where(
            "SELECT * FROM t WHERE event_date = DATE '2024-01-10' OR event_date IS NULL",
            SqlDialect::Postgres,
        );
        let (surv, _, _) = prune_part_metas(&parts, &pexpr, &pred, SqlDialect::Postgres);
        assert_eq!(
            surv.iter().map(|p| p.part_id).collect::<Vec<_>>(),
            vec![0, 3]
        );
    }

    #[test]
    fn prune_part_metas_negative_ints_between_in_and_fdw() {
        let cols = sample_columns();
        let p_id = parse_partition_expr("id", &cols).unwrap();
        let int_parts = vec![
            PartMetaEntry {
                part_id: 0,
                rel_path: "p0".into(),
                partition_key: PartitionKey::non_null("-10".into()),
                granule_count: 1,
                row_count: 5,
            },
            PartMetaEntry {
                part_id: 1,
                rel_path: "p1".into(),
                partition_key: PartitionKey::non_null("-2".into()),
                granule_count: 1,
                row_count: 5,
            },
            PartMetaEntry {
                part_id: 2,
                rel_path: "p2".into(),
                partition_key: PartitionKey::non_null("5".into()),
                granule_count: 1,
                row_count: 5,
            },
            PartMetaEntry {
                part_id: 3,
                rel_path: "p3".into(),
                partition_key: PartitionKey::null(),
                granule_count: 1,
                row_count: 5,
            },
        ];

        // Numeric ordering (-10 < -2), NOT lexicographic!
        let pred_lt = extract_where("SELECT * FROM t WHERE id < -2", SqlDialect::Postgres);
        let (surv, _, _) = prune_part_metas(&int_parts, &p_id, &pred_lt, SqlDialect::Postgres);
        assert_eq!(surv.iter().map(|p| p.part_id).collect::<Vec<_>>(), vec![0]);

        let pred_btw = extract_where(
            "SELECT * FROM t WHERE id BETWEEN -5 AND 6",
            SqlDialect::Postgres,
        );
        let (surv, _, _) = prune_part_metas(&int_parts, &p_id, &pred_btw, SqlDialect::Postgres);
        assert_eq!(
            surv.iter().map(|p| p.part_id).collect::<Vec<_>>(),
            vec![1, 2]
        );

        let pred_not_in_null = extract_where(
            "SELECT * FROM t WHERE id NOT IN (-10, NULL)",
            SqlDialect::Postgres,
        );
        let (surv, _, _) =
            prune_part_metas(&int_parts, &p_id, &pred_not_in_null, SqlDialect::Postgres);
        assert!(surv.is_empty());

        // FDW pruning with NativePred + PartExprPred (`date_trunc`).
        let p_trunc = parse_partition_expr("date_trunc('month', ts)", &cols).unwrap();
        let ts_parts = vec![
            PartMetaEntry {
                part_id: 0,
                rel_path: "p0".into(),
                partition_key: PartitionKey::non_null("2024-01-01".into()),
                granule_count: 2,
                row_count: 10,
            },
            PartMetaEntry {
                part_id: 1,
                rel_path: "p1".into(),
                partition_key: PartitionKey::non_null("2024-02-01".into()),
                granule_count: 3,
                row_count: 10,
            },
        ];
        let ep = PartExprPred {
            kind: PartitionExprKind::DateTrunc(TruncUnit::Month),
            col_idx: 2,
            op: CmpOp::Eq,
            val: KeyValue::TsMicro(time::days_from_civil(2024, 2, 1) * US_PER_DAY),
        };
        let (surv, pp, pg) = prune_part_metas_fdw(&ts_parts, &p_trunc, None, &[ep]);
        assert_eq!(surv.iter().map(|p| p.part_id).collect::<Vec<_>>(), vec![1]);
        assert_eq!(pp, 1);
        assert_eq!(pg, 2);

        let np = NativePred::Cmp {
            col: 2,
            op: CmpOp::Lt,
            val: KeyValue::TsMicro(time::days_from_civil(2024, 2, 1) * US_PER_DAY),
        };
        let (surv, pp, pg) = prune_part_metas_fdw(&ts_parts, &p_trunc, Some(&np), &[]);
        assert_eq!(surv.iter().map(|p| p.part_id).collect::<Vec<_>>(), vec![0]);
        assert_eq!(pp, 1);
        assert_eq!(pg, 3);
    }

    #[test]
    fn prune_part_metas_null_vs_empty_string() {
        let cols = sample_columns();
        let pexpr = parse_partition_expr("region", &cols).unwrap();
        let parts = vec![
            PartMetaEntry {
                part_id: 0,
                rel_path: "p0".into(),
                partition_key: PartitionKey::non_null("".into()),
                granule_count: 1,
                row_count: 5,
            },
            PartMetaEntry {
                part_id: 1,
                rel_path: "p1".into(),
                partition_key: PartitionKey::null(),
                granule_count: 1,
                row_count: 5,
            },
        ];

        let pred_empty = extract_where("SELECT * FROM t WHERE region = ''", SqlDialect::Postgres);
        let (surv, _, _) = prune_part_metas(&parts, &pexpr, &pred_empty, SqlDialect::Postgres);
        assert_eq!(surv.iter().map(|p| p.part_id).collect::<Vec<_>>(), vec![0]);

        let pred_null = extract_where("SELECT * FROM t WHERE region IS NULL", SqlDialect::Postgres);
        let (surv, _, _) = prune_part_metas(&parts, &pexpr, &pred_null, SqlDialect::Postgres);
        assert_eq!(surv.iter().map(|p| p.part_id).collect::<Vec<_>>(), vec![1]);
    }

    #[test]
    fn false_or_null_eval_and_fdw_null_partition_pruning() {
        // Verify 5-valued PartPredEval truth table for FalseOrNull.
        assert_eq!(
            PartPredEval::Indeterminate.and(PartPredEval::DefiniteNull),
            PartPredEval::FalseOrNull
        );
        assert_eq!(
            PartPredEval::DefiniteNull.and(PartPredEval::Indeterminate),
            PartPredEval::FalseOrNull
        );
        assert_eq!(
            PartPredEval::DefiniteFalse.and(PartPredEval::FalseOrNull),
            PartPredEval::DefiniteFalse
        );
        assert_eq!(
            PartPredEval::DefiniteTrue.and(PartPredEval::FalseOrNull),
            PartPredEval::FalseOrNull
        );
        assert!(!PartPredEval::FalseOrNull.may_pass_where());
        assert_eq!(PartPredEval::FalseOrNull.not(), PartPredEval::Indeterminate);
        assert_eq!(
            PartPredEval::FalseOrNull.or(PartPredEval::DefiniteFalse),
            PartPredEval::FalseOrNull
        );
        assert_eq!(
            PartPredEval::FalseOrNull.or(PartPredEval::DefiniteNull),
            PartPredEval::FalseOrNull
        );
        assert_eq!(
            PartPredEval::FalseOrNull.or(PartPredEval::FalseOrNull),
            PartPredEval::FalseOrNull
        );
        assert_eq!(
            PartPredEval::FalseOrNull.or(PartPredEval::Indeterminate),
            PartPredEval::Indeterminate
        );
        assert_eq!(
            PartPredEval::DefiniteTrue.or(PartPredEval::FalseOrNull),
            PartPredEval::DefiniteTrue
        );

        let cols = sample_columns();
        let p_trunc = parse_partition_expr("date_trunc('month', ts)", &cols).unwrap();
        let ts_parts = vec![
            PartMetaEntry {
                part_id: 0,
                rel_path: "p0".into(),
                partition_key: PartitionKey::non_null("2024-01-01".into()),
                granule_count: 2,
                row_count: 10,
            },
            PartMetaEntry {
                part_id: 1,
                rel_path: "p1".into(),
                partition_key: PartitionKey::non_null("2024-02-01".into()),
                granule_count: 3,
                row_count: 10,
            },
            PartMetaEntry {
                part_id: 2,
                rel_path: "p2".into(),
                partition_key: PartitionKey::null(),
                granule_count: 1,
                row_count: 5,
            },
        ];

        // 1. native_pred = None + PartExprPred prunes NULL partition.
        let ep_feb = PartExprPred {
            kind: PartitionExprKind::DateTrunc(TruncUnit::Month),
            col_idx: 2,
            op: CmpOp::Eq,
            val: KeyValue::TsMicro(time::days_from_civil(2024, 2, 1) * US_PER_DAY),
        };
        let (surv, pp, pg) = prune_part_metas_fdw(&ts_parts, &p_trunc, None, &[ep_feb.clone()]);
        assert_eq!(surv.iter().map(|p| p.part_id).collect::<Vec<_>>(), vec![1]);
        assert_eq!(pp, 2);
        assert_eq!(pg, 3);

        // 2. 0-match PartExprPred prunes all partitions including NULL.
        let ep_none = PartExprPred {
            kind: PartitionExprKind::DateTrunc(TruncUnit::Month),
            col_idx: 2,
            op: CmpOp::Eq,
            val: KeyValue::TsMicro(time::days_from_civil(2099, 1, 1) * US_PER_DAY),
        };
        let (surv, pp, pg) = prune_part_metas_fdw(&ts_parts, &p_trunc, None, &[ep_none]);
        assert!(surv.is_empty());
        assert_eq!(pp, 3);
        assert_eq!(pg, 6);

        // 3. Unprunable NativePred (id >= 1 => Indeterminate) AND PartExprPred prunes NULL partition.
        let np_id = NativePred::Cmp {
            col: 0,
            op: CmpOp::GtEq,
            val: KeyValue::I64(1),
        };
        let (surv, pp, pg) = prune_part_metas_fdw(&ts_parts, &p_trunc, Some(&np_id), &[ep_feb]);
        assert_eq!(surv.iter().map(|p| p.part_id).collect::<Vec<_>>(), vec![1]);
        assert_eq!(pp, 2);
        assert_eq!(pg, 3);

        // 4. `id >= 1 AND date_trunc('month', ts) = '2024-02-01'` prunes Jan and NULL.
        let pred_and = extract_where(
            "SELECT * FROM t WHERE id >= 1 AND date_trunc('month', ts) = '2024-02-01'",
            SqlDialect::Postgres,
        );
        let (surv, _, _) = prune_part_metas(&ts_parts, &p_trunc, &pred_and, SqlDialect::Postgres);
        assert_eq!(surv.iter().map(|p| p.part_id).collect::<Vec<_>>(), vec![1]);

        // 5. Soundness under NOT: `NOT (id >= 1 AND date_trunc('month', ts) = '2024-02-01')`
        // must keep NULL partition (when `id < 1`, `FALSE AND NULL = FALSE`, so `NOT FALSE = TRUE`)
        // as well as Jan and Feb.
        let pred_not = extract_where(
            "SELECT * FROM t WHERE NOT (id >= 1 AND date_trunc('month', ts) = '2024-02-01')",
            SqlDialect::Postgres,
        );
        let (surv, _, _) = prune_part_metas(&ts_parts, &p_trunc, &pred_not, SqlDialect::Postgres);
        assert_eq!(
            surv.iter().map(|p| p.part_id).collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
    }
}
