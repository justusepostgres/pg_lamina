//! General-purpose SQL recognizer lowering single-table analytical queries
//! (`SELECT ... FROM t [WHERE ...] [ORDER BY ...] [LIMIT ...] [OFFSET ...]`)
//! into a compact native execution plan (`NativePlan`).
//!
//! Any unsupported SQL construct (joins, GROUP BY in M2, CTEs, window functions,
//! unknown expressions) returns `None` and falls back seamlessly to DataFusion.

use datafusion::{
    arrow::datatypes::Schema,
    sql::sqlparser::{
        ast::{
            BinaryOperator, Expr as SqlExpr, FunctionArg, FunctionArgExpr, FunctionArguments,
            Ident, ObjectName, Query, SelectItem, SetExpr, Statement, TableFactor, UnaryOperator,
            Value as SqlValue,
        },
        dialect::PostgreSqlDialect,
        parser::Parser,
    },
};

use crate::format_v2::{index::KeyValue, ColType};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CmpOp {
    Eq,
    Neq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

#[derive(Debug, Clone)]
pub(crate) enum LikePattern {
    Contains(Vec<u8>),
    Prefix(Vec<u8>),
    Suffix(Vec<u8>),
    Exact(Vec<u8>),
}

#[derive(Debug, Clone)]
pub(crate) enum NativePred {
    And(Box<NativePred>, Box<NativePred>),
    Or(Box<NativePred>, Box<NativePred>),
    Not(Box<NativePred>),
    Cmp {
        col: usize,
        op: CmpOp,
        val: KeyValue,
    },
    Between {
        col: usize,
        lo: KeyValue,
        hi: KeyValue,
        negated: bool,
    },
    InList {
        col: usize,
        vals: Vec<KeyValue>,
        negated: bool,
    },
    IsNull {
        col: usize,
        negated: bool,
    },
    Like {
        col: usize,
        pattern: LikePattern,
        negated: bool,
    },
}

#[derive(Debug, Clone)]
pub(crate) enum AggKind {
    CountStar,
    CountCol(usize),
    CountDistinct(usize),
    SumCol { col: usize, add_const: i64 },
    AvgCol { col: usize, add_const: i64 },
    MinCol(usize),
    MaxCol(usize),
}

#[derive(Debug, Clone)]
pub(crate) struct AggItem {
    pub(crate) kind: AggKind,
    pub(crate) output_name: String,
}

#[derive(Debug, Clone)]
pub(crate) struct OrderKeySpec {
    pub(crate) col: usize,
    pub(crate) descending: bool,
    pub(crate) nulls_first: bool,
}

#[derive(Debug, Clone)]
pub(crate) enum NativePlanKind {
    UngroupedAgg {
        aggs: Vec<AggItem>,
    },
    ScanSelect {
        /// `(col_idx, output_name)`
        projections: Vec<(usize, String)>,
        order_by: Vec<OrderKeySpec>,
        limit: Option<usize>,
        offset: usize,
    },
}

#[derive(Debug, Clone)]
pub(crate) struct NativePlan {
    pub(crate) table_name: String,
    pub(crate) filter: Option<NativePred>,
    pub(crate) kind: NativePlanKind,
}

fn unquote_ident(ident: &Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_ascii_lowercase()
    }
}

fn object_name_last(name: &ObjectName) -> Option<String> {
    name.0.last().and_then(|p| p.as_ident()).map(unquote_ident)
}

fn resolve_col(schema: &Schema, expr: &SqlExpr) -> Option<usize> {
    match expr {
        SqlExpr::Identifier(ident) => {
            let name = unquote_ident(ident);
            schema.index_of(&name).ok().or_else(|| {
                schema
                    .fields()
                    .iter()
                    .position(|f| f.name().eq_ignore_ascii_case(&name))
            })
        }
        SqlExpr::CompoundIdentifier(parts) => {
            let last = parts.last()?;
            let name = unquote_ident(last);
            schema.index_of(&name).ok().or_else(|| {
                schema
                    .fields()
                    .iter()
                    .position(|f| f.name().eq_ignore_ascii_case(&name))
            })
        }
        SqlExpr::Nested(inner) => resolve_col(schema, inner),
        _ => None,
    }
}

/// Parse a YYYY-MM-DD date literal to days since 1970-01-01 (Date32).
fn parse_date32(s: &str) -> Option<i32> {
    let parts: Vec<&str> = s.trim().split('-').collect();
    if parts.len() != 3 {
        return None;
    }
    let y: i64 = parts[0].parse().ok()?;
    let m: i64 = parts[1].parse().ok()?;
    let d: i64 = parts[2].parse().ok()?;
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    // Howard Hinnant's civil_from_days inverse (exact proleptic Gregorian calendar).
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let doy = ((153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1) as u64;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146097 + doe as i64 - 719468;
    i32::try_from(days).ok()
}

/// Parse `YYYY-MM-DD[ T]HH:MM:SS[.ffffff]` to microseconds since 1970-01-01.
fn parse_ts_micro(s: &str) -> Option<i64> {
    let s = s.trim();
    let (date_part, time_part) = s.split_once(' ').or_else(|| s.split_once('T'))?;
    let days = parse_date32(date_part)? as i64;
    let (hms, frac) = match time_part.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (time_part, None),
    };
    let tp: Vec<&str> = hms.split(':').collect();
    if tp.len() != 3 {
        return None;
    }
    let hh: i64 = tp[0].parse().ok()?;
    let mm: i64 = tp[1].parse().ok()?;
    let ss: i64 = tp[2].parse().ok()?;
    let mut micros = 0i64;
    if let Some(f) = frac {
        let mut padded = f.chars().take(6).collect::<String>();
        while padded.len() < 6 {
            padded.push('0');
        }
        micros = padded.parse().ok()?;
    }
    Some((days * 86_400 + hh * 3600 + mm * 60 + ss) * 1_000_000 + micros)
}

fn parse_literal_for_type(expr: &SqlExpr, col_type: ColType) -> Option<KeyValue> {
    match expr {
        SqlExpr::Value(val) => match &val.value {
            SqlValue::Number(n, _) => match col_type {
                ColType::I16 => n.parse::<i16>().ok().map(KeyValue::I16),
                ColType::I32 => n.parse::<i32>().ok().map(KeyValue::I32),
                ColType::I64 => n.parse::<i64>().ok().map(KeyValue::I64),
                ColType::F64 => n.parse::<f64>().ok().map(KeyValue::F64),
                _ => None,
            },
            SqlValue::SingleQuotedString(s) => match col_type {
                ColType::Utf8 => Some(KeyValue::Utf8(s.clone())),
                ColType::Date32 => parse_date32(s).map(KeyValue::Date32),
                ColType::TsMicro => parse_ts_micro(s).map(KeyValue::TsMicro),
                _ => None,
            },
            SqlValue::Boolean(b) if col_type == ColType::Bool => Some(KeyValue::Bool(*b)),
            _ => None,
        },
        SqlExpr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => match parse_literal_for_type(expr, col_type)? {
            KeyValue::I16(v) => v.checked_neg().map(KeyValue::I16),
            KeyValue::I32(v) => v.checked_neg().map(KeyValue::I32),
            KeyValue::I64(v) => v.checked_neg().map(KeyValue::I64),
            KeyValue::F64(v) => Some(KeyValue::F64(-v)),
            _ => None,
        },
        SqlExpr::TypedString(ts) => {
            let s = match &ts.value.value {
                SqlValue::SingleQuotedString(s) => s.as_str(),
                _ => return None,
            };
            match col_type {
                ColType::Date32 => parse_date32(s).map(KeyValue::Date32),
                ColType::TsMicro => parse_ts_micro(s).map(KeyValue::TsMicro),
                ColType::Utf8 => Some(KeyValue::Utf8(s.to_string())),
                _ => None,
            }
        }
        SqlExpr::Nested(inner) => parse_literal_for_type(inner, col_type),
        _ => None,
    }
}

fn parse_like_pattern(pat: &str) -> Option<LikePattern> {
    // Reject `_` single-char wildcard or escaped wildcards -> fall back to DataFusion.
    if pat.contains('_') || pat.contains('\\') {
        return None;
    }
    let bytes = pat.as_bytes();
    let starts = bytes.starts_with(b"%");
    let ends = bytes.ends_with(b"%");
    let inner = match (starts, ends) {
        (true, true) if bytes.len() >= 2 => &bytes[1..bytes.len() - 1],
        (true, false) => &bytes[1..],
        (false, true) => &bytes[..bytes.len() - 1],
        _ => bytes,
    };
    if inner.contains(&b'%') {
        return None;
    }
    Some(match (starts, ends) {
        (true, true) => LikePattern::Contains(inner.to_vec()),
        (false, true) => LikePattern::Prefix(inner.to_vec()),
        (true, false) => LikePattern::Suffix(inner.to_vec()),
        (false, false) => LikePattern::Exact(inner.to_vec()),
    })
}

fn lower_pred(expr: &SqlExpr, schema: &Schema, col_types: &[ColType]) -> Option<NativePred> {
    match expr {
        SqlExpr::Nested(inner) => lower_pred(inner, schema, col_types),
        SqlExpr::UnaryOp {
            op: UnaryOperator::Not,
            expr,
        } => Some(NativePred::Not(Box::new(lower_pred(
            expr, schema, col_types,
        )?))),
        SqlExpr::BinaryOp { left, op, right } => match op {
            BinaryOperator::And => Some(NativePred::And(
                Box::new(lower_pred(left, schema, col_types)?),
                Box::new(lower_pred(right, schema, col_types)?),
            )),
            BinaryOperator::Or => Some(NativePred::Or(
                Box::new(lower_pred(left, schema, col_types)?),
                Box::new(lower_pred(right, schema, col_types)?),
            )),
            BinaryOperator::Eq
            | BinaryOperator::NotEq
            | BinaryOperator::Lt
            | BinaryOperator::LtEq
            | BinaryOperator::Gt
            | BinaryOperator::GtEq => {
                let (col, lit_expr, flipped) = if let Some(c) = resolve_col(schema, left) {
                    (c, right.as_ref(), false)
                } else if let Some(c) = resolve_col(schema, right) {
                    (c, left.as_ref(), true)
                } else {
                    return None;
                };
                let val = parse_literal_for_type(lit_expr, col_types[col])?;
                let mut cmp_op = match op {
                    BinaryOperator::Eq => CmpOp::Eq,
                    BinaryOperator::NotEq => CmpOp::Neq,
                    BinaryOperator::Lt => CmpOp::Lt,
                    BinaryOperator::LtEq => CmpOp::LtEq,
                    BinaryOperator::Gt => CmpOp::Gt,
                    BinaryOperator::GtEq => CmpOp::GtEq,
                    _ => return None,
                };
                if flipped {
                    cmp_op = match cmp_op {
                        CmpOp::Lt => CmpOp::Gt,
                        CmpOp::LtEq => CmpOp::GtEq,
                        CmpOp::Gt => CmpOp::Lt,
                        CmpOp::GtEq => CmpOp::LtEq,
                        other => other,
                    };
                }
                Some(NativePred::Cmp {
                    col,
                    op: cmp_op,
                    val,
                })
            }
            _ => None,
        },
        SqlExpr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let col = resolve_col(schema, expr)?;
            let lo = parse_literal_for_type(low, col_types[col])?;
            let hi = parse_literal_for_type(high, col_types[col])?;
            Some(NativePred::Between {
                col,
                lo,
                hi,
                negated: *negated,
            })
        }
        SqlExpr::InList {
            expr,
            list,
            negated,
        } => {
            let col = resolve_col(schema, expr)?;
            let mut vals = Vec::with_capacity(list.len());
            for item in list {
                vals.push(parse_literal_for_type(item, col_types[col])?);
            }
            Some(NativePred::InList {
                col,
                vals,
                negated: *negated,
            })
        }
        SqlExpr::IsNull(inner) => {
            let col = resolve_col(schema, inner)?;
            Some(NativePred::IsNull {
                col,
                negated: false,
            })
        }
        SqlExpr::IsNotNull(inner) => {
            let col = resolve_col(schema, inner)?;
            Some(NativePred::IsNull { col, negated: true })
        }
        SqlExpr::Like {
            negated,
            expr,
            pattern,
            escape_char,
            ..
        } => {
            if escape_char.is_some() {
                return None;
            }
            let col = resolve_col(schema, expr)?;
            if col_types[col] != ColType::Utf8 {
                return None;
            }
            let KeyValue::Utf8(pat_str) = parse_literal_for_type(pattern, ColType::Utf8)? else {
                return None;
            };
            let parsed = parse_like_pattern(&pat_str)?;
            Some(NativePred::Like {
                col,
                pattern: parsed,
                negated: *negated,
            })
        }
        _ => None,
    }
}

/// Extract `(col_idx, add_const)` from `col` or `col + const` or `col - const`.
fn extract_col_plus_const(
    expr: &SqlExpr,
    schema: &Schema,
    col_types: &[ColType],
) -> Option<(usize, i64)> {
    if let Some(col) = resolve_col(schema, expr) {
        return Some((col, 0));
    }
    if let SqlExpr::BinaryOp { left, op, right } = expr {
        if matches!(op, BinaryOperator::Plus | BinaryOperator::Minus) {
            if let Some(col) = resolve_col(schema, left) {
                if matches!(col_types[col], ColType::I16 | ColType::I32 | ColType::I64) {
                    if let SqlExpr::Value(v) = right.as_ref() {
                        if let SqlValue::Number(n, _) = &v.value {
                            let k = n.parse::<i64>().ok()?;
                            let signed = if *op == BinaryOperator::Minus { -k } else { k };
                            return Some((col, signed));
                        }
                    }
                }
            }
        }
    }
    None
}

fn lower_agg_expr(
    expr: &SqlExpr,
    alias: Option<&Ident>,
    schema: &Schema,
    col_types: &[ColType],
) -> Option<AggItem> {
    let SqlExpr::Function(func) = expr else {
        return None;
    };
    if func.filter.is_some() || func.over.is_some() || func.within_group.len() > 0 {
        return None;
    }
    let fname = object_name_last(&func.name)?.to_ascii_lowercase();
    let FunctionArguments::List(arg_list) = &func.args else {
        return None;
    };
    if !arg_list.clauses.is_empty() || arg_list.args.len() != 1 {
        return None;
    }
    let is_distinct = matches!(
        arg_list.duplicate_treatment,
        Some(datafusion::sql::sqlparser::ast::DuplicateTreatment::Distinct)
    );
    let arg = match &arg_list.args[0] {
        FunctionArg::Unnamed(a) => a,
        _ => return None,
    };

    let (kind, default_name) = match (fname.as_str(), is_distinct, arg) {
        ("count", false, FunctionArgExpr::Wildcard) => (AggKind::CountStar, "count(*)".to_string()),
        ("count", false, FunctionArgExpr::Expr(e)) => {
            if matches!(e, SqlExpr::Value(_)) {
                (AggKind::CountStar, format!("count({e})"))
            } else {
                let col = resolve_col(schema, e)?;
                (
                    AggKind::CountCol(col),
                    format!("count({})", schema.field(col).name()),
                )
            }
        }
        ("count", true, FunctionArgExpr::Expr(e)) => {
            let col = resolve_col(schema, e)?;
            (
                AggKind::CountDistinct(col),
                format!("count(DISTINCT {})", schema.field(col).name()),
            )
        }
        ("sum", false, FunctionArgExpr::Expr(e)) => {
            let (col, add_const) = extract_col_plus_const(e, schema, col_types)?;
            if !matches!(
                col_types[col],
                ColType::I16 | ColType::I32 | ColType::I64 | ColType::F64
            ) {
                return None;
            }
            let dname = if add_const == 0 {
                format!("sum({})", schema.field(col).name())
            } else {
                format!("sum({} + Int64({add_const}))", schema.field(col).name())
            };
            (AggKind::SumCol { col, add_const }, dname)
        }
        ("avg", false, FunctionArgExpr::Expr(e)) => {
            let (col, add_const) = extract_col_plus_const(e, schema, col_types)?;
            if !matches!(
                col_types[col],
                ColType::I16 | ColType::I32 | ColType::I64 | ColType::F64
            ) {
                return None;
            }
            let dname = format!("avg({})", schema.field(col).name());
            (AggKind::AvgCol { col, add_const }, dname)
        }
        ("min", false, FunctionArgExpr::Expr(e)) => {
            let col = resolve_col(schema, e)?;
            (
                AggKind::MinCol(col),
                format!("min({})", schema.field(col).name()),
            )
        }
        ("max", false, FunctionArgExpr::Expr(e)) => {
            let col = resolve_col(schema, e)?;
            (
                AggKind::MaxCol(col),
                format!("max({})", schema.field(col).name()),
            )
        }
        _ => return None,
    };

    let output_name = match alias {
        Some(a) => unquote_ident(a),
        None => default_name,
    };
    Some(AggItem { kind, output_name })
}

fn parse_usize_expr(expr: &SqlExpr) -> Option<usize> {
    if let SqlExpr::Value(v) = expr {
        if let SqlValue::Number(n, _) = &v.value {
            return n.parse::<usize>().ok();
        }
    }
    None
}

/// Try to lower `sql` into a `NativePlan` against `table_name` and `schema`.
/// Returns `None` for any unsupported SQL (which cleanly falls back to DataFusion).
pub(crate) fn try_lower_sql(
    sql: &str,
    expected_table: &str,
    schema: &Schema,
) -> Option<NativePlan> {
    let dialect = PostgreSqlDialect {};
    let stmts = Parser::parse_sql(&dialect, sql).ok()?;
    if stmts.len() != 1 {
        return None;
    }
    let Statement::Query(query) = &stmts[0] else {
        return None;
    };
    lower_query(query, expected_table, schema)
}

fn lower_query(query: &Query, expected_table: &str, schema: &Schema) -> Option<NativePlan> {
    if query.with.is_some() || query.fetch.is_some() || !query.locks.is_empty() {
        return None;
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    if select.distinct.is_some()
        || select.top.is_some()
        || select.into.is_some()
        || select.having.is_some()
        || select.qualify.is_some()
        || !select.lateral_views.is_empty()
        || !select.named_window.is_empty()
    {
        return None;
    }
    // Check GROUP BY is empty (GROUP BY comes in Milestone 3).
    match &select.group_by {
        datafusion::sql::sqlparser::ast::GroupByExpr::Expressions(v, _) if v.is_empty() => {}
        _ => return None,
    }
    // Single table, no joins.
    if select.from.len() != 1 || !select.from[0].joins.is_empty() {
        return None;
    }
    let TableFactor::Table { name, .. } = &select.from[0].relation else {
        return None;
    };
    let tbl_name = object_name_last(name)?;
    if !tbl_name.eq_ignore_ascii_case(expected_table) {
        return None;
    }

    let col_types: Vec<ColType> = schema
        .fields()
        .iter()
        .map(|f| ColType::from_arrow(f.data_type()).ok())
        .collect::<Option<Vec<_>>>()?;

    let filter = match &select.selection {
        Some(sel) => Some(lower_pred(sel, schema, &col_types)?),
        None => None,
    };

    // Check whether all projection items are aggregates (UngroupedAgg) or plain columns (ScanSelect).
    let mut aggs = Vec::new();
    let mut all_aggs = !select.projection.is_empty();
    for item in &select.projection {
        match item {
            SelectItem::UnnamedExpr(e) => {
                if let Some(a) = lower_agg_expr(e, None, schema, &col_types) {
                    aggs.push(a);
                } else {
                    all_aggs = false;
                    break;
                }
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                if let Some(a) = lower_agg_expr(expr, Some(alias), schema, &col_types) {
                    aggs.push(a);
                } else {
                    all_aggs = false;
                    break;
                }
            }
            _ => {
                all_aggs = false;
                break;
            }
        }
    }

    if all_aggs {
        if query.order_by.is_some() || query.limit_clause.is_some() {
            return None;
        }
        return Some(NativePlan {
            table_name: expected_table.to_string(),
            filter,
            kind: NativePlanKind::UngroupedAgg { aggs },
        });
    }

    // Otherwise, lower as ScanSelect (`SELECT cols/* FROM t [WHERE ...] [ORDER BY ...] [LIMIT K] [OFFSET O]`).
    let mut projections = Vec::new();
    for item in &select.projection {
        match item {
            SelectItem::Wildcard(_) => {
                for (i, f) in schema.fields().iter().enumerate() {
                    projections.push((i, f.name().clone()));
                }
            }
            SelectItem::UnnamedExpr(e) => {
                let col = resolve_col(schema, e)?;
                projections.push((col, schema.field(col).name().clone()));
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                let col = resolve_col(schema, expr)?;
                projections.push((col, unquote_ident(alias)));
            }
            _ => return None,
        }
    }
    if projections.is_empty() {
        return None;
    }

    let mut order_by = Vec::new();
    if let Some(ob) = &query.order_by {
        if let datafusion::sql::sqlparser::ast::OrderByKind::Expressions(exprs) = &ob.kind {
            for o in exprs {
                let col = resolve_col(schema, &o.expr)?;
                let descending = o.options.asc == Some(false);
                // PostgreSQL/DataFusion default: ASC -> NULLS LAST, DESC -> NULLS FIRST.
                let nulls_first = o.options.nulls_first.unwrap_or(descending);
                order_by.push(OrderKeySpec {
                    col,
                    descending,
                    nulls_first,
                });
            }
        } else {
            return None;
        }
    }

    let (limit, offset) = match &query.limit_clause {
        None => (None, 0usize),
        Some(datafusion::sql::sqlparser::ast::LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        }) => {
            if !limit_by.is_empty() {
                return None;
            }
            let lim = match limit {
                Some(e) => Some(parse_usize_expr(e)?),
                None => None,
            };
            let off = match offset {
                Some(o) => parse_usize_expr(&o.value)?,
                None => 0,
            };
            (lim, off)
        }
        _ => return None,
    };

    Some(NativePlan {
        table_name: expected_table.to_string(),
        filter,
        kind: NativePlanKind::ScanSelect {
            projections,
            order_by,
            limit,
            offset,
        },
    })
}
