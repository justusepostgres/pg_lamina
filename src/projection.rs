//! Incremental rollups, sorted projections, lifecycle SQL API, and transparent query rewrite.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    hash::{Hash, Hasher},
    sync::Arc,
};

use ahash::RandomState;
use arrow::{
    array::{
        new_null_array, Array, ArrayRef, BooleanArray, Date32Array, Float64Array, Int16Array,
        Int32Array, Int64Array, StringArray, TimestampMicrosecondArray,
    },
    datatypes::DataType,
    record_batch::RecordBatch,
};
use pgrx::prelude::*;
use serde::{Deserialize, Serialize};
use sqlparser::ast::{
    BinaryOperator, CastKind, DataType as SqlDataType, Distinct, DuplicateTreatment, Expr,
    FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, Ident, OrderByKind, Query,
    SelectItem, SetExpr, TableFactor, Value as SqlValue,
};

use crate::{
    convert::{
        schema::{self, SourceColumn},
        Result,
    },
    dialect::{expr_queries, func_name_lower, make_func, parse_query, visit_expr, SqlDialect},
    engine::{LatestSnapshotGuard, ResolvedV2Table},
    exec_v2::{
        generic::{execute_query_to_batch, norm_expr_for_dialect, CanonicalExpr},
        plan::{extract_prunable_filter, CmpOp, NativePred},
        CatalogMap,
    },
    format_v2::{
        index::{canonical_f64_bits, pg_f64_cmp, trim_bpchar_bytes},
        reader::PartReader,
        ColType, ColTypeExt,
    },
    ingest_v2::{write_flat_columns_as_part_at, FlatColumn, WrittenPartRecord, TARGET_PART_ROWS},
    native_store,
    partition::PartMetaEntry,
    provider_v2::V2TableDesc,
    reconcile::{
        lock_table_for_partition_op, merge_streams_into_parts, BatchStream, PartGranuleStream,
        COMPACT_PART_THRESHOLD,
    },
};

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct RollupGroupKey {
    pub(crate) expr_sql: String,
    pub(crate) col_name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RollupAggKind {
    CountStar,
    CountCol,
    Sum,
    Min,
    Max,
    Avg,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct RollupAggDef {
    pub(crate) kind: RollupAggKind,
    pub(crate) arg_sql: Option<String>,
    pub(crate) storage_cols: Vec<String>,
    #[serde(default = "default_true")]
    pub(crate) arg_nullable: bool,
    #[serde(default)]
    pub(crate) arg_is_float: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct RollupSpec {
    pub(crate) where_sql: Option<String>,
    pub(crate) group_keys: Vec<RollupGroupKey>,
    pub(crate) aggs: Vec<RollupAggDef>,
}

#[derive(Debug, Clone)]
struct ProjectionRecord {
    id: i64,
    table_id: i64,
    name: String,
    kind: String,
    query_sql: String,
    sort_keys: Vec<String>,
    row_count: i64,
    status: String,
    next_part_id: i64,
    columns: Vec<SourceColumn>,
    rollup_spec: Option<RollupSpec>,
    dialect: SqlDialect,
    parts: Vec<ProjectionPartRecord>,
}

#[derive(Debug, Clone)]
struct ProjectionPartRecord {
    part_id: i64,
    rel_path: String,
    row_count: i64,
    byte_size: i64,
    granule_count: i32,
}

fn pg_oid_for_arrow_dt(dt: &DataType, str_kind_oid: Option<u32>) -> Result<(u32, &'static str)> {
    Ok(match dt {
        DataType::Boolean => (16, "Boolean"),
        DataType::Int16 => (21, "Int16"),
        DataType::Int32 => (23, "Int32"),
        DataType::Int64 | DataType::UInt64 => (20, "Int64"),
        DataType::Float32 | DataType::Float64 => (701, "Float64"),
        DataType::Date32 => (1082, "Date32"),
        DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None) => {
            (1114, "TimestampMicrosecond")
        }
        DataType::Utf8 => {
            let oid = match str_kind_oid {
                Some(1042) => 1042,
                Some(1043) => 1043,
                _ => 25,
            };
            (oid, "Utf8")
        }
        other => return Err(format!("unsupported projection output type {other:?}").into()),
    })
}

fn unwrap_nested(mut e: &Expr) -> &Expr {
    while let Expr::Nested(inner) = e {
        e = inner;
    }
    e
}

fn default_col_name(e: &Expr) -> String {
    match e {
        Expr::Identifier(i) => i.value.clone(),
        Expr::CompoundIdentifier(v) => v.last().map(|i| i.value.clone()).unwrap_or_default(),
        other => other.to_string(),
    }
}

fn is_null_literal(e: &Expr) -> bool {
    matches!(
        unwrap_nested(e),
        Expr::Value(v) if matches!(v.value, SqlValue::Null)
    )
}

fn split_top_level_and<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    let cur = unwrap_nested(expr);
    if let Expr::BinaryOp {
        left,
        op: BinaryOperator::And,
        right,
    } = cur
    {
        split_top_level_and(left, out);
        split_top_level_and(right, out);
    } else {
        out.push(cur);
    }
}

fn is_atomic_expr_for_precedence(e: &Expr) -> bool {
    match e {
        Expr::Identifier(_)
        | Expr::CompoundIdentifier(_)
        | Expr::Value(_)
        | Expr::Nested(_)
        | Expr::Case { .. }
        | Expr::Subquery(_)
        | Expr::Tuple(_)
        | Expr::Array(_)
        | Expr::Struct { .. }
        | Expr::Extract { .. }
        | Expr::Substring { .. }
        | Expr::Trim { .. }
        | Expr::Overlay { .. }
        | Expr::Position { .. }
        | Expr::Ceil { .. }
        | Expr::Floor { .. } => true,
        Expr::Function(f) if f.over.is_none() => true,
        _ => false,
    }
}

fn is_self_delimited_sql_expr(e: &Expr) -> bool {
    is_atomic_expr_for_precedence(e)
        || matches!(
            e,
            Expr::Cast {
                kind: CastKind::Cast | CastKind::TryCast | CastKind::SafeCast,
                ..
            }
        )
}

fn wrap_if_compound(e: Expr) -> Expr {
    if is_atomic_expr_for_precedence(&e) {
        e
    } else {
        Expr::Nested(Box::new(e))
    }
}

fn wrap_child_if_not_delimited(slot: &mut Expr) {
    if !is_self_delimited_sql_expr(slot) {
        let inner = std::mem::replace(slot, Expr::Identifier(Ident::new("")));
        *slot = Expr::Nested(Box::new(inner));
    }
}

fn wrap_binop_child_if_needed(slot: &mut Expr) {
    if !is_self_delimited_sql_expr(slot) && !matches!(slot, Expr::Cast { .. }) {
        let inner = std::mem::replace(slot, Expr::Identifier(Ident::new("")));
        *slot = Expr::Nested(Box::new(inner));
    }
}

fn parenthesize_compound_children(e: &mut Expr) {
    crate::dialect::walk_expr_mut(
        e,
        &mut |node| match node {
            Expr::BinaryOp {
                left,
                op: BinaryOperator::And,
                right,
            } => {
                if matches!(
                    left.as_ref(),
                    Expr::BinaryOp {
                        op: BinaryOperator::Or | BinaryOperator::Xor,
                        ..
                    }
                ) {
                    wrap_child_if_not_delimited(left);
                }
                if matches!(
                    right.as_ref(),
                    Expr::BinaryOp {
                        op: BinaryOperator::Or | BinaryOperator::Xor,
                        ..
                    }
                ) {
                    wrap_child_if_not_delimited(right);
                }
            }
            Expr::BinaryOp {
                op: BinaryOperator::Or,
                ..
            } => {}
            Expr::BinaryOp { left, right, .. }
            | Expr::AnyOp { left, right, .. }
            | Expr::AllOp { left, right, .. } => {
                wrap_binop_child_if_needed(left);
                wrap_binop_child_if_needed(right);
            }
            Expr::Cast {
                kind: CastKind::DoubleColon,
                expr,
                ..
            }
            | Expr::UnaryOp { expr, .. }
            | Expr::Collate { expr, .. }
            | Expr::IsNull(expr)
            | Expr::IsNotNull(expr)
            | Expr::IsTrue(expr)
            | Expr::IsFalse(expr)
            | Expr::IsNotTrue(expr)
            | Expr::IsNotFalse(expr)
            | Expr::IsUnknown(expr)
            | Expr::IsNotUnknown(expr)
            | Expr::InList { expr, .. } => {
                wrap_child_if_not_delimited(expr);
            }
            Expr::Like { expr, pattern, .. }
            | Expr::ILike { expr, pattern, .. }
            | Expr::SimilarTo { expr, pattern, .. }
            | Expr::RLike { expr, pattern, .. } => {
                wrap_child_if_not_delimited(expr);
                wrap_child_if_not_delimited(pattern);
            }
            Expr::IsDistinctFrom(a, b)
            | Expr::IsNotDistinctFrom(a, b)
            | Expr::AtTimeZone {
                timestamp: a,
                time_zone: b,
            } => {
                wrap_child_if_not_delimited(a);
                wrap_child_if_not_delimited(b);
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                wrap_child_if_not_delimited(expr);
                wrap_child_if_not_delimited(low);
                wrap_child_if_not_delimited(high);
            }
            _ => {}
        },
        false,
    );
}

fn expr_to_sql_for_dialect(expr: &Expr, dialect: SqlDialect) -> String {
    if !dialect.is_clickhouse() {
        return expr.to_string();
    }
    let mut cloned = expr.clone();
    crate::dialect::walk_expr_mut(
        &mut cloned,
        &mut |node| {
            if let Expr::Value(v) = node {
                if let SqlValue::SingleQuotedString(ref mut s) = v.value {
                    if s.contains('\\') {
                        *s = s.replace('\\', "\\\\");
                    }
                }
            }
        },
        true,
    );
    cloned.to_string()
}

fn combine_and_exprs(mut exprs: Vec<Expr>) -> Option<Expr> {
    if exprs.is_empty() {
        return None;
    }
    if exprs.len() == 1 {
        return Some(exprs.remove(0));
    }
    let wrap = |e: Expr| match &e {
        Expr::BinaryOp {
            op: BinaryOperator::Or | BinaryOperator::Xor,
            ..
        } => Expr::Nested(Box::new(e)),
        _ => e,
    };
    let first = wrap(exprs.remove(0));
    Some(exprs.into_iter().fold(first, |acc, e| Expr::BinaryOp {
        left: Box::new(acc),
        op: BinaryOperator::And,
        right: Box::new(wrap(e)),
    }))
}

fn contains_agg_expr(e: &Expr) -> bool {
    let mut found = false;
    visit_expr(e, &mut |node| {
        if found {
            return false;
        }
        if let Expr::Function(f) = node {
            if f.over.is_none() && crate::exec_v2::generic::agg::parse_agg(f).is_ok() {
                found = true;
                return false;
            }
        }
        true
    });
    found
}

fn contains_window_expr(e: &Expr) -> bool {
    let mut found = false;
    visit_expr(e, &mut |node| {
        if found {
            return false;
        }
        if let Expr::Function(f) = node {
            if f.over.is_some() {
                found = true;
                return false;
            }
        }
        true
    });
    found
}

fn contains_subquery_expr(e: &Expr) -> bool {
    let mut found = false;
    visit_expr(e, &mut |node| {
        if found {
            return false;
        }
        if !expr_queries(node).is_empty() {
            found = true;
            return false;
        }
        true
    });
    found
}

fn validate_single_table_select<'a>(
    q: &'a Query,
    expected_table: &str,
    allow_order_by: bool,
) -> Result<(&'a sqlparser::ast::Select, String, Option<String>)> {
    if q.with.is_some() {
        return Err("CTEs (WITH) are not supported in projections".into());
    }
    if q.fetch.is_some() || !q.locks.is_empty() {
        return Err("FETCH / locking clauses are not supported in projections".into());
    }
    if q.limit_clause.is_some() {
        return Err("LIMIT / OFFSET is not supported in projections".into());
    }
    if !allow_order_by && q.order_by.is_some() {
        return Err(
            "ORDER BY is not supported in rollup projection definitions; pass sort_keys instead"
                .into(),
        );
    }
    let SetExpr::Select(sel) = q.body.as_ref() else {
        return Err("projection query must be a single SELECT statement".into());
    };
    if sel.from.len() != 1 || !sel.from[0].joins.is_empty() {
        return Err("projection query must reference exactly one table without JOINs".into());
    }
    let TableFactor::Table {
        name, alias, args, ..
    } = &sel.from[0].relation
    else {
        return Err("projection FROM clause must be a base lamina table".into());
    };
    if args.is_some() {
        return Err("table functions are not supported in projections".into());
    }
    if name.0.len() > 2 {
        return Err(format!("invalid table reference '{name}' in projection").into());
    }
    let tbl_name = name
        .0
        .last()
        .and_then(|p| p.as_ident())
        .map(|i| i.value.clone())
        .ok_or_else(|| format!("invalid table reference '{name}'"))?;
    if !tbl_name.eq_ignore_ascii_case(expected_table) {
        return Err(format!(
            "projection query references table '{tbl_name}', expected '{expected_table}'"
        )
        .into());
    }
    if matches!(sel.distinct, Some(Distinct::Distinct | Distinct::On(_))) {
        return Err("DISTINCT is not supported in projections".into());
    }
    if sel.having.is_some() {
        return Err("HAVING is not supported in projection definitions".into());
    }
    if !sel.named_window.is_empty() {
        return Err("WINDOW clauses are not supported in projections".into());
    }
    for item in &sel.projection {
        match item {
            SelectItem::UnnamedExpr(e)
            | SelectItem::ExprWithAlias { expr: e, .. }
            | SelectItem::ExprWithAliases { expr: e, .. } => {
                if contains_window_expr(e) || contains_subquery_expr(e) {
                    return Err(
                        "window functions and subqueries are not supported in projections".into(),
                    );
                }
            }
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => {}
        }
    }
    if let Some(ref w) = sel.selection {
        if contains_agg_expr(w) || contains_window_expr(w) || contains_subquery_expr(w) {
            return Err(
                "WHERE clause in projection cannot contain aggregates, windows, or subqueries"
                    .into(),
            );
        }
    }
    if let Some(ref pw) = sel.prewhere {
        if contains_agg_expr(pw) || contains_window_expr(pw) || contains_subquery_expr(pw) {
            return Err(
                "PREWHERE clause in projection cannot contain aggregates, windows, or subqueries"
                    .into(),
            );
        }
    }
    let from_alias = alias.as_ref().map(|a| a.name.value.clone());
    Ok((sel.as_ref(), tbl_name, from_alias))
}

fn validate_expr_columns(
    expr: &Expr,
    base_cols: &[SourceColumn],
    tbl_name: &str,
    from_alias: Option<&str>,
    shadowed_aliases: &BTreeSet<String>,
) -> Result<()> {
    let mut err_msg: Option<String> = None;
    visit_expr(expr, &mut |node| {
        if err_msg.is_some() {
            return false;
        }
        match node {
            Expr::CompoundIdentifier(parts) => {
                if parts.len() != 2 {
                    err_msg = Some(format!(
                        "unsupported qualified column reference '{}'",
                        parts
                            .iter()
                            .map(|p| p.value.as_str())
                            .collect::<Vec<_>>()
                            .join(".")
                    ));
                    return false;
                }
                let qual = &parts[0].value;
                let col = &parts[1].value;
                let expected_qual = from_alias.unwrap_or(tbl_name);
                if !qual.eq_ignore_ascii_case(expected_qual) && !qual.eq_ignore_ascii_case(tbl_name)
                {
                    err_msg = Some(format!("unknown table qualifier '{qual}' in projection"));
                    return false;
                }
                if !base_cols.iter().any(|c| c.name.eq_ignore_ascii_case(col)) {
                    err_msg = Some(format!("column '{col}' does not exist in base table"));
                    return false;
                }
                false
            }
            Expr::Identifier(id) => {
                let name = &id.value;
                if !shadowed_aliases.contains(&name.to_ascii_lowercase())
                    && !base_cols.iter().any(|c| c.name.eq_ignore_ascii_case(name))
                {
                    err_msg = Some(format!("column '{name}' does not exist in base table"));
                    return false;
                }
                false
            }
            _ => true,
        }
    });
    if let Some(m) = err_msg {
        return Err(m.into());
    }
    Ok(())
}

fn parse_rollup_agg(
    expr: &Expr,
    base_cols: &[SourceColumn],
    base_schema: &arrow::datatypes::Schema,
    dialect: SqlDialect,
) -> Result<Option<(RollupAggKind, Option<Expr>, bool, bool)>> {
    let Expr::Function(func) = unwrap_nested(expr) else {
        return Ok(None);
    };
    if func.over.is_some() || func.filter.is_some() || !func.within_group.is_empty() {
        return Err(
            "FILTER, OVER, and WITHIN GROUP are not supported on projection aggregates".into(),
        );
    }
    if crate::exec_v2::generic::agg::parse_agg(func).is_err() {
        return Ok(None);
    }
    let fname = func_name_lower(func);
    let FunctionArguments::List(arg_list) = &func.args else {
        return Err(format!("unsupported aggregate syntax '{expr}' in projection").into());
    };
    if !arg_list.clauses.is_empty()
        || matches!(
            arg_list.duplicate_treatment,
            Some(DuplicateTreatment::Distinct)
        )
    {
        return Err(format!(
            "DISTINCT / clauses are not supported on aggregate '{expr}' in projection"
        )
        .into());
    }
    let arg_opt = if arg_list.args.is_empty() {
        None
    } else if arg_list.args.len() == 1 {
        Some(&arg_list.args[0])
    } else {
        return Err(format!("unsupported multi-argument aggregate '{expr}' in projection").into());
    };

    let check_arg_float = |arg_e: &Expr| -> bool {
        let mut float_found = false;
        visit_expr(arg_e, &mut |node| {
            if float_found {
                return false;
            }
            let col_name = match node {
                Expr::Identifier(id) => Some(id.value.as_str()),
                Expr::CompoundIdentifier(parts) => parts.last().map(|p| p.value.as_str()),
                _ => None,
            };
            if let Some(cname) = col_name {
                if let Some(bc) = base_cols
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(cname))
                {
                    if bc.type_oid == 701 {
                        float_found = true;
                    }
                }
            }
            true
        });
        float_found
    };

    let res = match fname.as_str() {
        "count" => match arg_opt {
            None | Some(FunctionArg::Unnamed(FunctionArgExpr::Wildcard)) => {
                (RollupAggKind::CountStar, None, false, false)
            }
            Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) => {
                if is_null_literal(e) {
                    return Err("count(NULL) is not supported in projection".into());
                } else if matches!(unwrap_nested(e), Expr::Value(_)) {
                    (RollupAggKind::CountStar, None, false, false)
                } else {
                    if contains_agg_expr(e) {
                        return Err("nested aggregates are not supported in projection".into());
                    }
                    let _ =
                        norm_expr_for_dialect(e, Some(base_schema), Some(dialect.is_clickhouse()));
                    (RollupAggKind::CountCol, Some(e.clone()), true, false)
                }
            }
            _ => return Err(format!("unsupported count() argument in '{expr}'").into()),
        },
        "sum" | "min" | "max" | "avg" => {
            let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) = arg_opt else {
                return Err(format!("{fname}() requires a single expression argument").into());
            };
            if contains_agg_expr(e) {
                return Err("nested aggregates are not supported in projection".into());
            }
            let is_float = check_arg_float(e)
                || (dialect.is_clickhouse() && {
                    let mut has_div = false;
                    visit_expr(e, &mut |node| {
                        if matches!(
                            node,
                            Expr::BinaryOp {
                                op: BinaryOperator::Divide,
                                ..
                            }
                        ) {
                            has_div = true;
                            return false;
                        }
                        true
                    });
                    has_div
                });
            let kind = match fname.as_str() {
                "sum" => RollupAggKind::Sum,
                "min" => RollupAggKind::Min,
                "max" => RollupAggKind::Max,
                "avg" => RollupAggKind::Avg,
                _ => unreachable!(),
            };
            (kind, Some(e.clone()), true, is_float)
        }
        other => {
            return Err(format!(
            "unsupported aggregate '{other}' in projection (supported: count, sum, min, max, avg)"
        )
            .into())
        }
    };
    Ok(Some(res))
}

fn empty_catalog_for_base(table_name: &str, base_cols: &[SourceColumn]) -> Result<CatalogMap> {
    let schema = schema::source_arrow_schema(base_cols)?;
    let pg_oids: Vec<u32> = base_cols.iter().map(|c| c.type_oid).collect();
    let desc = V2TableDesc {
        table_id: 0,
        name: table_name.to_string(),
        schema,
        sort_keys: Vec::new(),
        row_count: 0,
        parts: Vec::new(),
        pg_oids,
        pruned_parts: 0,
        pruned_granules: 0,
    };
    let mut cat = CatalogMap::new();
    cat.insert(table_name.to_ascii_lowercase(), Arc::new(desc));
    Ok(cat)
}

fn build_materialization_query(
    table_name: &str,
    where_sql: Option<&str>,
    group_keys: &[RollupGroupKey],
    aggs: &[RollupAggDef],
    dialect: SqlDialect,
) -> Result<Query> {
    let mut select_parts = Vec::with_capacity(group_keys.len() + aggs.len() * 2);
    for gk in group_keys {
        select_parts.push(format!(
            "({}) AS {}",
            gk.expr_sql,
            schema::identifier(&gk.col_name)
        ));
    }
    for agg in aggs {
        match agg.kind {
            RollupAggKind::CountStar => {
                select_parts.push(format!(
                    "count(*) AS {}",
                    schema::identifier(&agg.storage_cols[0])
                ));
            }
            RollupAggKind::CountCol => {
                let arg = agg
                    .arg_sql
                    .as_deref()
                    .ok_or("missing arg_sql for count(col)")?;
                select_parts.push(format!(
                    "count({arg}) AS {}",
                    schema::identifier(&agg.storage_cols[0])
                ));
            }
            RollupAggKind::Sum => {
                let arg = agg.arg_sql.as_deref().ok_or("missing arg_sql for sum")?;
                select_parts.push(format!(
                    "CASE WHEN count({arg}) = 0 THEN NULL ELSE sum({arg}) END AS {}",
                    schema::identifier(&agg.storage_cols[0])
                ));
            }
            RollupAggKind::Min => {
                let arg = agg.arg_sql.as_deref().ok_or("missing arg_sql for min")?;
                select_parts.push(format!(
                    "min({arg}) AS {}",
                    schema::identifier(&agg.storage_cols[0])
                ));
            }
            RollupAggKind::Max => {
                let arg = agg.arg_sql.as_deref().ok_or("missing arg_sql for max")?;
                select_parts.push(format!(
                    "max({arg}) AS {}",
                    schema::identifier(&agg.storage_cols[0])
                ));
            }
            RollupAggKind::Avg => {
                let arg = agg.arg_sql.as_deref().ok_or("missing arg_sql for avg")?;
                select_parts.push(format!(
                    "CASE WHEN count({arg}) = 0 THEN NULL ELSE CAST(sum({arg}) AS DOUBLE PRECISION) END AS {}",
                    schema::identifier(&agg.storage_cols[0])
                ));
                select_parts.push(format!(
                    "count({arg}) AS {}",
                    schema::identifier(&agg.storage_cols[1])
                ));
            }
        }
    }
    let mut sql = format!(
        "SELECT {} FROM {}",
        select_parts.join(", "),
        schema::identifier(table_name)
    );
    if let Some(w) = where_sql {
        sql.push_str(" WHERE ");
        sql.push_str(w);
    }
    if !group_keys.is_empty() {
        let g_exprs: Vec<String> = group_keys
            .iter()
            .map(|g| format!("({})", g.expr_sql))
            .collect();
        sql.push_str(" GROUP BY ");
        sql.push_str(&g_exprs.join(", "));
    }
    parse_query(&sql, dialect).map_err(|e| e.into())
}

enum ParsedProjectionDef {
    Rollup {
        spec: RollupSpec,
        proj_schema: Vec<SourceColumn>,
        sort_keys: Vec<String>,
    },
    Sorted {
        proj_schema: Vec<SourceColumn>,
        sort_keys: Vec<String>,
    },
}

fn strip_qualifier_for_base(expr: &mut Expr, base_cols: &[SourceColumn]) {
    crate::dialect::walk_expr_pre_mut(expr, &mut |node| {
        if let Expr::CompoundIdentifier(parts) = node {
            if let Some(last) = parts.last() {
                if let Some(bc) = base_cols
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(&last.value))
                {
                    *node = Expr::Identifier(Ident::new(&bc.name));
                    return false;
                }
            }
        }
        true
    });
}

fn infer_expr_str_oid(expr: &Expr, base_cols: &[SourceColumn]) -> Option<u32> {
    match unwrap_nested(expr) {
        Expr::Identifier(id) => base_cols
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(&id.value))
            .map(|c| c.type_oid),
        Expr::CompoundIdentifier(parts) => parts.last().and_then(|id| {
            base_cols
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(&id.value))
                .map(|c| c.type_oid)
        }),
        _ => None,
    }
}

fn infer_expr_atttypmod(expr: &Expr, base_cols: &[SourceColumn]) -> Option<i32> {
    match unwrap_nested(expr) {
        Expr::Identifier(id) => base_cols
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(&id.value))
            .and_then(|c| c.atttypmod),
        Expr::CompoundIdentifier(parts) => parts.last().and_then(|id| {
            base_cols
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(&id.value))
                .and_then(|c| c.atttypmod)
        }),
        _ => None,
    }
}

fn analyze_projection_definition(
    table_name: &str,
    base_cols: &[SourceColumn],
    query_sql: &str,
    explicit_sort_keys: Option<&[String]>,
    dialect: SqlDialect,
) -> Result<ParsedProjectionDef> {
    if query_sql.trim().is_empty() {
        return Err("projection query_sql cannot be empty".into());
    }
    let parsed_q =
        parse_query(query_sql, dialect).map_err(|e| format!("invalid projection SQL: {e}"))?;
    let (sel, tbl_name, from_alias) = validate_single_table_select(&parsed_q, table_name, true)?;
    let base_schema = schema::source_arrow_schema(base_cols)?;

    let mut shadowed_aliases = BTreeSet::new();
    let mut alias_map: HashMap<String, Expr> = HashMap::new();
    for item in &sel.projection {
        if let SelectItem::ExprWithAlias { expr, alias } = item {
            let a_lc = alias.value.to_ascii_lowercase();
            alias_map
                .entry(a_lc.clone())
                .or_insert_with(|| expr.clone());
            if !base_cols
                .iter()
                .any(|c| c.name.eq_ignore_ascii_case(&alias.value))
            {
                shadowed_aliases.insert(a_lc);
            }
        }
    }

    // Validate WHERE / PREWHERE columns
    let mut where_exprs: Vec<Expr> = Vec::new();
    if let Some(ref pw) = sel.prewhere {
        validate_expr_columns(
            pw,
            base_cols,
            &tbl_name,
            from_alias.as_deref(),
            &BTreeSet::new(),
        )?;
        let mut e = pw.clone();
        strip_qualifier_for_base(&mut e, base_cols);
        where_exprs.push(e);
    }
    if let Some(ref w) = sel.selection {
        validate_expr_columns(
            w,
            base_cols,
            &tbl_name,
            from_alias.as_deref(),
            &BTreeSet::new(),
        )?;
        let mut e = w.clone();
        strip_qualifier_for_base(&mut e, base_cols);
        where_exprs.push(e);
    }
    let combined_where = combine_and_exprs(where_exprs);
    let where_sql = combined_where
        .as_ref()
        .map(|e| expr_to_sql_for_dialect(e, dialect));

    let group_exprs: Vec<Expr> = match &sel.group_by {
        GroupByExpr::Expressions(exprs, mods) => {
            if !mods.is_empty() {
                return Err("GROUP BY modifiers (WITH TOTALS / ROLLUP / CUBE) are not supported in projection definitions".into());
            }
            for e in exprs {
                if matches!(
                    unwrap_nested(e),
                    Expr::Rollup(_) | Expr::Cube(_) | Expr::GroupingSets(_)
                ) {
                    return Err(
                        "ROLLUP / CUBE / GROUPING SETS are not supported in projection definitions"
                            .into(),
                    );
                }
            }
            exprs.clone()
        }
        GroupByExpr::All(_) => {
            return Err("GROUP BY ALL is not supported in projection definitions".into());
        }
    };

    let has_agg = sel.projection.iter().any(|item| match item {
        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
            contains_agg_expr(e)
        }
        _ => false,
    });

    if !group_exprs.is_empty() || has_agg {
        if parsed_q.order_by.is_some() {
            return Err(
                "ORDER BY is not supported in rollup projection definitions; pass sort_keys instead"
                    .into(),
            );
        }
        if group_exprs.is_empty() {
            return Err("rollup projection must specify GROUP BY".into());
        }

        // Resolve GROUP BY expressions (supports ordinals and SELECT aliases).
        let mut resolved_gks: Vec<(Expr, CanonicalExpr, String)> = Vec::new();
        let mut used_col_names: BTreeSet<String> = BTreeSet::new();
        for (g_idx, g_expr) in group_exprs.iter().enumerate() {
            let mut actual_expr = match unwrap_nested(g_expr) {
                Expr::Value(v) => {
                    if let SqlValue::Number(s, _) = &v.value {
                        let ord = s
                            .parse::<usize>()
                            .map_err(|_| format!("invalid GROUP BY ordinal '{s}' in projection"))?;
                        if ord == 0 || ord > sel.projection.len() {
                            return Err(format!("GROUP BY ordinal {ord} out of range").into());
                        }
                        match &sel.projection[ord - 1] {
                            SelectItem::UnnamedExpr(e)
                            | SelectItem::ExprWithAlias { expr: e, .. } => e.clone(),
                            _ => return Err("wildcard not allowed with GROUP BY ordinal".into()),
                        }
                    } else {
                        g_expr.clone()
                    }
                }
                Expr::Identifier(id)
                    if !base_cols
                        .iter()
                        .any(|c| c.name.eq_ignore_ascii_case(&id.value)) =>
                {
                    alias_map
                        .get(&id.value.to_ascii_lowercase())
                        .cloned()
                        .ok_or_else(|| {
                            format!("column '{}' does not exist in base table", id.value)
                        })?
                }
                other => other.clone(),
            };
            validate_expr_columns(
                &actual_expr,
                base_cols,
                &tbl_name,
                from_alias.as_deref(),
                &BTreeSet::new(),
            )?;
            if contains_agg_expr(&actual_expr) || contains_subquery_expr(&actual_expr) {
                return Err("GROUP BY expression cannot contain aggregates or subqueries".into());
            }
            strip_qualifier_for_base(&mut actual_expr, base_cols);
            let canon = norm_expr_for_dialect(
                &actual_expr,
                Some(&base_schema),
                Some(dialect.is_clickhouse()),
            );
            if resolved_gks.iter().any(|(_, c, _)| *c == canon) {
                continue;
            }

            // Pick a clean storage column name for the group key.
            let mut col_name = match unwrap_nested(&actual_expr) {
                Expr::Identifier(id) => base_cols
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(&id.value))
                    .map(|c| c.name.clone())
                    .unwrap_or_else(|| id.value.clone()),
                _ => {
                    // Check if SELECT has an explicit alias for this exact expression.
                    let mut found_alias = None;
                    for item in &sel.projection {
                        if let SelectItem::ExprWithAlias { expr, alias } = item {
                            let mut ce = expr.clone();
                            strip_qualifier_for_base(&mut ce, base_cols);
                            if norm_expr_for_dialect(
                                &ce,
                                Some(&base_schema),
                                Some(dialect.is_clickhouse()),
                            ) == canon
                                && schema::valid_name(&alias.value.to_ascii_lowercase())
                            {
                                found_alias = Some(alias.value.to_ascii_lowercase());
                                break;
                            }
                        }
                    }
                    found_alias.unwrap_or_else(|| format!("_lamina_gk_{g_idx}"))
                }
            };
            if !used_col_names.insert(col_name.to_ascii_lowercase()) {
                col_name = format!("_lamina_gk_{g_idx}");
                used_col_names.insert(col_name.to_ascii_lowercase());
            }
            resolved_gks.push((actual_expr, canon, col_name));
        }

        let group_keys: Vec<RollupGroupKey> = resolved_gks
            .iter()
            .map(|(e, _, name)| RollupGroupKey {
                expr_sql: expr_to_sql_for_dialect(e, dialect),
                col_name: name.clone(),
            })
            .collect();

        // Parse SELECT items -> map group keys and aggregates.
        let mut aggs: Vec<RollupAggDef> = Vec::new();
        let mut agg_arg_exprs: Vec<Option<Expr>> = Vec::new();
        let mut public_output_names: Vec<String> = Vec::new();
        for (item_idx, item) in sel.projection.iter().enumerate() {
            let (raw_expr, alias_opt) = match item {
                SelectItem::UnnamedExpr(e) => (e, None),
                SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias)),
                _ => {
                    return Err(
                        "wildcards (*) are not supported in rollup projection definitions".into(),
                    )
                }
            };
            validate_expr_columns(
                raw_expr,
                base_cols,
                &tbl_name,
                from_alias.as_deref(),
                &BTreeSet::new(),
            )?;
            let mut expr_stripped = raw_expr.clone();
            strip_qualifier_for_base(&mut expr_stripped, base_cols);

            if let Some((agg_kind, arg_expr_opt, arg_nullable, is_float)) =
                parse_rollup_agg(&expr_stripped, base_cols, &base_schema, dialect)?
            {
                let arg_sql = arg_expr_opt
                    .as_ref()
                    .map(|e| expr_to_sql_for_dialect(e, dialect));
                let pub_name = alias_opt
                    .map(|a| a.value.clone())
                    .unwrap_or_else(|| default_col_name(&expr_stripped));
                public_output_names.push(pub_name.clone());

                let storage_cols = match agg_kind {
                    RollupAggKind::Avg => vec![
                        format!("_lamina_avg_sum_{item_idx}"),
                        format!("_lamina_avg_cnt_{item_idx}"),
                    ],
                    _ => {
                        let base_name = alias_opt
                            .map(|a| a.value.to_ascii_lowercase())
                            .filter(|s| schema::valid_name(s))
                            .unwrap_or_else(|| format!("_lamina_agg_{item_idx}"));
                        let final_name = if used_col_names.insert(base_name.clone()) {
                            base_name
                        } else {
                            let alt = format!("_lamina_agg_{item_idx}");
                            used_col_names.insert(alt.clone());
                            alt
                        };
                        vec![final_name]
                    }
                };
                aggs.push(RollupAggDef {
                    kind: agg_kind,
                    arg_sql,
                    storage_cols,
                    arg_nullable,
                    arg_is_float: is_float,
                });
                agg_arg_exprs.push(arg_expr_opt);
            } else {
                if contains_agg_expr(&expr_stripped) {
                    return Err(format!(
                        "complex aggregate expression '{raw_expr}' is not supported in rollup projection"
                    )
                    .into());
                }
                let canon = norm_expr_for_dialect(
                    &expr_stripped,
                    Some(&base_schema),
                    Some(dialect.is_clickhouse()),
                );
                if !resolved_gks.iter().any(|(_, gc, _)| *gc == canon) {
                    return Err(format!(
                        "SELECT expression '{raw_expr}' must be in GROUP BY or an aggregate"
                    )
                    .into());
                }
                let pub_name = alias_opt
                    .map(|a| a.value.clone())
                    .unwrap_or_else(|| default_col_name(&expr_stripped));
                public_output_names.push(pub_name);
            }
        }

        // Validate materialization query via 0-row schema evaluation (catches any subtle type/fn errors).
        let mat_q = build_materialization_query(
            table_name,
            where_sql.as_deref(),
            &group_keys,
            &aggs,
            dialect,
        )?;
        let empty_cat = empty_catalog_for_base(table_name, base_cols)?;
        let empty_batch = execute_query_to_batch(&mat_q, &empty_cat, dialect, 1)
            .map_err(|e| format!("invalid rollup projection query: {e}"))?;

        let out_schema = empty_batch.schema();
        let mut proj_schema = Vec::with_capacity(out_schema.fields().len());
        // First `group_keys.len()` columns correspond to `group_keys`, followed by `aggs` storage cols.
        let mut col_src_exprs: Vec<Option<&Expr>> = Vec::with_capacity(out_schema.fields().len());
        for (gk_expr, _, _) in &resolved_gks {
            col_src_exprs.push(Some(gk_expr));
        }
        for (agg, arg_opt) in aggs.iter().zip(agg_arg_exprs.iter()) {
            let expr_ref = if matches!(agg.kind, RollupAggKind::Min | RollupAggKind::Max) {
                arg_opt.as_ref()
            } else {
                None
            };
            for _ in &agg.storage_cols {
                col_src_exprs.push(expr_ref);
            }
        }
        for (i, field) in out_schema.fields().iter().enumerate() {
            let src_expr = col_src_exprs.get(i).and_then(|o| *o);
            let str_oid = src_expr.and_then(|e| infer_expr_str_oid(e, base_cols));
            let atttypmod = src_expr.and_then(|e| infer_expr_atttypmod(e, base_cols));
            let (oid, arrow_ty) = pg_oid_for_arrow_dt(field.data_type(), str_oid)?;
            proj_schema.push(SourceColumn {
                name: field.name().clone(),
                type_oid: oid,
                arrow_type: arrow_ty.to_string(),
                attnum: Some((i + 1) as i16),
                atttypmod,
            });
        }

        let sort_keys = match explicit_sort_keys {
            Some(keys) => {
                let mut resolved_sk = Vec::with_capacity(keys.len());
                for k in keys {
                    if let Some(sc) = proj_schema.iter().find(|c| c.name.eq_ignore_ascii_case(k)) {
                        resolved_sk.push(sc.name.clone());
                    } else {
                        return Err(
                            format!("sort key '{k}' is not a column in projection output").into(),
                        );
                    }
                }
                resolved_sk
            }
            None => group_keys.iter().map(|g| g.col_name.clone()).collect(),
        };

        Ok(ParsedProjectionDef::Rollup {
            spec: RollupSpec {
                where_sql,
                group_keys,
                aggs,
            },
            proj_schema,
            sort_keys,
        })
    } else {
        // Sorted / column-subset projection
        let mut proj_schema: Vec<SourceColumn> = Vec::new();
        let mut seen_names: BTreeSet<String> = BTreeSet::new();
        for item in &sel.projection {
            match item {
                SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => {
                    for bc in base_cols {
                        if seen_names.insert(bc.name.to_ascii_lowercase()) {
                            let mut c = bc.clone();
                            c.attnum = Some((proj_schema.len() + 1) as i16);
                            proj_schema.push(c);
                        }
                    }
                }
                SelectItem::UnnamedExpr(e) => {
                    validate_expr_columns(
                        e,
                        base_cols,
                        &tbl_name,
                        from_alias.as_deref(),
                        &BTreeSet::new(),
                    )?;
                    let mut stripped = e.clone();
                    strip_qualifier_for_base(&mut stripped, base_cols);
                    let Expr::Identifier(id) = unwrap_nested(&stripped) else {
                        return Err(format!(
                            "non-rollup projection SELECT item '{e}' must be a column reference"
                        )
                        .into());
                    };
                    let bc = base_cols
                        .iter()
                        .find(|c| c.name.eq_ignore_ascii_case(&id.value))
                        .ok_or_else(|| {
                            format!("column '{}' does not exist in base table", id.value)
                        })?;
                    if !seen_names.insert(bc.name.to_ascii_lowercase()) {
                        return Err(format!("duplicate column '{}' in projection", bc.name).into());
                    }
                    let mut c = bc.clone();
                    c.attnum = Some((proj_schema.len() + 1) as i16);
                    proj_schema.push(c);
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    validate_expr_columns(
                        expr,
                        base_cols,
                        &tbl_name,
                        from_alias.as_deref(),
                        &BTreeSet::new(),
                    )?;
                    let mut stripped = expr.clone();
                    strip_qualifier_for_base(&mut stripped, base_cols);
                    let Expr::Identifier(id) = unwrap_nested(&stripped) else {
                        return Err(format!(
                            "non-rollup projection SELECT item '{expr}' must be a column reference"
                        )
                        .into());
                    };
                    let bc = base_cols
                        .iter()
                        .find(|c| c.name.eq_ignore_ascii_case(&id.value))
                        .ok_or_else(|| {
                            format!("column '{}' does not exist in base table", id.value)
                        })?;
                    if !alias.value.eq_ignore_ascii_case(&bc.name) {
                        return Err(format!(
                            "sorted projection column alias '{}' must match base column '{}'",
                            alias.value, bc.name
                        )
                        .into());
                    }
                    if !seen_names.insert(bc.name.to_ascii_lowercase()) {
                        return Err(format!("duplicate column '{}' in projection", bc.name).into());
                    }
                    let mut c = bc.clone();
                    c.attnum = Some((proj_schema.len() + 1) as i16);
                    proj_schema.push(c);
                }
                SelectItem::ExprWithAliases { .. } => {
                    return Err("multi-alias expressions are not supported in projections".into());
                }
            }
        }
        if proj_schema.is_empty() {
            return Err("projection SELECT list cannot be empty".into());
        }

        // Derive sort_keys either from explicit_sort_keys or from ORDER BY if provided.
        let sort_keys = match explicit_sort_keys {
            Some(keys) => {
                let mut resolved_sk = Vec::with_capacity(keys.len());
                for k in keys {
                    let Some(sc) = proj_schema.iter().find(|c| c.name.eq_ignore_ascii_case(k))
                    else {
                        return Err(format!(
                            "sort key '{k}' must be included in the projection's SELECT columns"
                        )
                        .into());
                    };
                    resolved_sk.push(sc.name.clone());
                }
                resolved_sk
            }
            None => {
                let mut sk = Vec::new();
                if let Some(ref ob) = parsed_q.order_by {
                    if let OrderByKind::Expressions(ref list) = ob.kind {
                        for o in list {
                            let mut e = o.expr.clone();
                            strip_qualifier_for_base(&mut e, base_cols);
                            if let Expr::Identifier(id) = unwrap_nested(&e) {
                                if let Some(sc) = proj_schema
                                    .iter()
                                    .find(|c| c.name.eq_ignore_ascii_case(&id.value))
                                {
                                    sk.push(sc.name.clone());
                                    continue;
                                }
                            }
                            return Err("ORDER BY in sorted projection must reference projected columns; pass sort_keys instead".into());
                        }
                    }
                }
                sk
            }
        };

        // Validate WHERE on 0-row catalog
        if let Some(ref w_sql) = where_sql {
            let check_sql = format!(
                "SELECT {} FROM {} WHERE {}",
                proj_schema
                    .iter()
                    .map(|c| schema::identifier(&c.name))
                    .collect::<Vec<_>>()
                    .join(", "),
                schema::identifier(table_name),
                w_sql
            );
            let check_q = parse_query(&check_sql, dialect)?;
            let empty_cat = empty_catalog_for_base(table_name, base_cols)?;
            execute_query_to_batch(&check_q, &empty_cat, dialect, 1)
                .map_err(|e| format!("invalid sorted projection WHERE clause: {e}"))?;
        }

        Ok(ParsedProjectionDef::Sorted {
            proj_schema,
            sort_keys,
        })
    }
}

fn coerce_array_to_dt(arr: &ArrayRef, target_dt: &DataType) -> Result<ArrayRef> {
    if arr.data_type() == target_dt {
        return Ok(arr.clone());
    }
    if *arr.data_type() == DataType::Null {
        return Ok(new_null_array(target_dt, arr.len()));
    }
    arrow::compute::cast(arr, target_dt).map_err(|e| format!("cast column failed: {e}").into())
}

fn batch_to_flat_columns(batch: &RecordBatch, cols: &[SourceColumn]) -> Result<Vec<FlatColumn>> {
    let mut flat_cols = Vec::with_capacity(cols.len());
    for (idx, col) in cols.iter().enumerate() {
        let target_dt = schema::field_type(col.type_oid)?;
        let col_type = ColType::from_arrow(&target_dt)?;
        let mut fc = FlatColumn::new(col_type, batch.num_rows());
        let coerced = coerce_array_to_dt(batch.column(idx), &target_dt)?;
        fc.push_array(&coerced)?;
        flat_cols.push(fc);
    }
    Ok(flat_cols)
}

fn write_projection_part(
    table_id: i64,
    proj_id: i64,
    part_id: i64,
    target_cols: &[SourceColumn],
    col_types: &[ColType],
    sort_key_ordinals: &[usize],
    flat_cols: &[FlatColumn],
    row_count: usize,
    already_sorted: bool,
) -> Result<WrittenPartRecord> {
    let staging_dir = native_store::staging_projection_part_dir(table_id, proj_id, part_id)?;
    let db_oid = native_store::current_db_oid();
    let rel_path = native_store::projection_rel_path(db_oid, table_id, proj_id, part_id);
    let codec = crate::configured_storage_compression();
    write_flat_columns_as_part_at(
        staging_dir,
        rel_path,
        part_id,
        target_cols,
        col_types,
        sort_key_ordinals,
        flat_cols,
        row_count,
        already_sorted,
        codec,
    )
}

fn write_batch_as_projection_parts(
    table_id: i64,
    proj_id: i64,
    mut next_part_id: i64,
    target_cols: &[SourceColumn],
    sort_keys: &[String],
    batch: &RecordBatch,
) -> Result<(Vec<WrittenPartRecord>, i64)> {
    if batch.num_rows() == 0 {
        return Ok((Vec::new(), next_part_id));
    }
    let arrow_schema = schema::source_arrow_schema(target_cols)?;
    let col_types: Vec<ColType> = arrow_schema
        .fields()
        .iter()
        .map(|f| ColType::from_arrow(f.data_type()))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let sort_key_ordinals: Vec<usize> = sort_keys
        .iter()
        .filter_map(|k| arrow_schema.index_of(k).ok())
        .collect();

    let total = batch.num_rows();
    let mut written = Vec::new();
    let mut offset = 0usize;
    while offset < total {
        let len = (total - offset).min(TARGET_PART_ROWS);
        let slice = batch.slice(offset, len);
        let flat_cols = batch_to_flat_columns(&slice, target_cols)?;
        let rec = write_projection_part(
            table_id,
            proj_id,
            next_part_id,
            target_cols,
            &col_types,
            &sort_key_ordinals,
            &flat_cols,
            len,
            false,
        )?;
        written.push(rec);
        next_part_id += 1;
        offset += len;
    }
    Ok((written, next_part_id))
}

// ---------------------------------------------------------------------------------------
// Incremental Rollup Merger (Postgres NULL semantics, pg_f64_cmp, bpchar-aware)
// ---------------------------------------------------------------------------------------

#[derive(Clone, Debug)]
enum RollupVal {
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

impl RollupVal {
    fn from_array(arr: &dyn Array, row: usize, ct: ColType) -> Result<Self> {
        if arr.is_null(row) {
            return Ok(Self::Null);
        }
        Ok(match ct {
            ColType::Bool => Self::Bool(
                arr.as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or("expected BooleanArray")?
                    .value(row),
            ),
            ColType::I16 => {
                if let Some(a) = arr.as_any().downcast_ref::<Int16Array>() {
                    Self::I16(a.value(row))
                } else if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
                    Self::I16(a.value(row) as i16)
                } else {
                    return Err("expected Int16Array".into());
                }
            }
            ColType::I32 => {
                if let Some(a) = arr.as_any().downcast_ref::<Int32Array>() {
                    Self::I32(a.value(row))
                } else if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
                    Self::I32(a.value(row) as i32)
                } else {
                    return Err("expected Int32Array".into());
                }
            }
            ColType::I64 => Self::I64(
                arr.as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or("expected Int64Array")?
                    .value(row),
            ),
            ColType::F64 => Self::F64(
                arr.as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or("expected Float64Array")?
                    .value(row),
            ),
            ColType::Date32 => Self::Date32(
                arr.as_any()
                    .downcast_ref::<Date32Array>()
                    .ok_or("expected Date32Array")?
                    .value(row),
            ),
            ColType::TsMicro => Self::TsMicro(
                arr.as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .ok_or("expected TimestampMicrosecondArray")?
                    .value(row),
            ),
            ColType::Utf8 => Self::Utf8(
                arr.as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or("expected StringArray")?
                    .value(row)
                    .to_string(),
            ),
        })
    }

    fn cmp_pg(&self, other: &Self, is_bpchar: bool) -> std::cmp::Ordering {
        use std::cmp::Ordering;
        match (self, other) {
            (Self::Null, Self::Null) => Ordering::Equal,
            (Self::Null, _) => Ordering::Greater,
            (_, Self::Null) => Ordering::Less,
            (Self::Bool(a), Self::Bool(b)) => a.cmp(b),
            (Self::I16(a), Self::I16(b)) => a.cmp(b),
            (Self::I32(a), Self::I32(b)) => a.cmp(b),
            (Self::I64(a), Self::I64(b)) => a.cmp(b),
            (Self::Date32(a), Self::Date32(b)) => a.cmp(b),
            (Self::TsMicro(a), Self::TsMicro(b)) => a.cmp(b),
            (Self::F64(a), Self::F64(b)) => pg_f64_cmp(*a, *b),
            (Self::Utf8(a), Self::Utf8(b)) => {
                if is_bpchar {
                    trim_bpchar_bytes(a.as_bytes()).cmp(trim_bpchar_bytes(b.as_bytes()))
                } else {
                    a.as_bytes().cmp(b.as_bytes())
                }
            }
            _ => Ordering::Equal,
        }
    }

    fn push_to_flat(&self, fc: &mut FlatColumn) -> Result<()> {
        match (self, fc) {
            (Self::Null, FlatColumn::Bool(v, val)) => {
                ensure_valid_push(val, v.len(), false);
                v.push(false);
            }
            (Self::Bool(x), FlatColumn::Bool(v, val)) => {
                if let Some(val) = val {
                    val.push(true);
                }
                v.push(*x);
            }
            (Self::Null, FlatColumn::I16(v, val)) => {
                ensure_valid_push(val, v.len(), false);
                v.push(0);
            }
            (Self::I16(x), FlatColumn::I16(v, val)) => {
                if let Some(val) = val {
                    val.push(true);
                }
                v.push(*x);
            }
            (Self::Null, FlatColumn::I32(v, val)) | (Self::Null, FlatColumn::Date32(v, val)) => {
                ensure_valid_push(val, v.len(), false);
                v.push(0);
            }
            (Self::I32(x), FlatColumn::I32(v, val))
            | (Self::Date32(x), FlatColumn::Date32(v, val)) => {
                if let Some(val) = val {
                    val.push(true);
                }
                v.push(*x);
            }
            (Self::Null, FlatColumn::I64(v, val)) | (Self::Null, FlatColumn::TsMicro(v, val)) => {
                ensure_valid_push(val, v.len(), false);
                v.push(0);
            }
            (Self::I64(x), FlatColumn::I64(v, val))
            | (Self::TsMicro(x), FlatColumn::TsMicro(v, val)) => {
                if let Some(val) = val {
                    val.push(true);
                }
                v.push(*x);
            }
            (Self::Null, FlatColumn::F64(v, val)) => {
                ensure_valid_push(val, v.len(), false);
                v.push(0.0);
            }
            (Self::F64(x), FlatColumn::F64(v, val)) => {
                if let Some(val) = val {
                    val.push(true);
                }
                v.push(*x);
            }
            (Self::Null, FlatColumn::Utf8(buf)) => buf.push_opt(None),
            (Self::Utf8(s), FlatColumn::Utf8(buf)) => buf.push_opt(Some(s.as_str())),
            _ => return Err("type mismatch pushing RollupVal into FlatColumn".into()),
        }
        Ok(())
    }
}

fn ensure_valid_push(valid: &mut Option<Vec<bool>>, prev_len: usize, is_valid: bool) {
    if !is_valid && valid.is_none() {
        let mut v = vec![true; prev_len];
        v.push(false);
        *valid = Some(v);
    } else if let Some(ref mut v) = valid {
        v.push(is_valid);
    }
}

#[derive(Clone)]
struct GroupKey {
    vals: Vec<RollupVal>,
    is_bpchar: Arc<Vec<bool>>,
}

impl PartialEq for GroupKey {
    fn eq(&self, other: &Self) -> bool {
        self.vals
            .iter()
            .zip(other.vals.iter())
            .enumerate()
            .all(|(i, (a, b))| match (a, b) {
                (RollupVal::Null, RollupVal::Null) => true,
                (RollupVal::Bool(x), RollupVal::Bool(y)) => x == y,
                (RollupVal::I16(x), RollupVal::I16(y)) => x == y,
                (RollupVal::I32(x), RollupVal::I32(y)) => x == y,
                (RollupVal::I64(x), RollupVal::I64(y)) => x == y,
                (RollupVal::Date32(x), RollupVal::Date32(y)) => x == y,
                (RollupVal::TsMicro(x), RollupVal::TsMicro(y)) => x == y,
                (RollupVal::F64(x), RollupVal::F64(y)) => {
                    canonical_f64_bits(*x) == canonical_f64_bits(*y)
                }
                (RollupVal::Utf8(x), RollupVal::Utf8(y)) => {
                    if self.is_bpchar.get(i).copied().unwrap_or(false) {
                        trim_bpchar_bytes(x.as_bytes()) == trim_bpchar_bytes(y.as_bytes())
                    } else {
                        x == y
                    }
                }
                _ => false,
            })
    }
}

impl Eq for GroupKey {}

impl Hash for GroupKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        for (i, v) in self.vals.iter().enumerate() {
            match v {
                RollupVal::Null => 0u8.hash(state),
                RollupVal::Bool(x) => {
                    1u8.hash(state);
                    x.hash(state);
                }
                RollupVal::I16(x) => {
                    2u8.hash(state);
                    x.hash(state);
                }
                RollupVal::I32(x) => {
                    3u8.hash(state);
                    x.hash(state);
                }
                RollupVal::I64(x) => {
                    4u8.hash(state);
                    x.hash(state);
                }
                RollupVal::Date32(x) => {
                    5u8.hash(state);
                    x.hash(state);
                }
                RollupVal::TsMicro(x) => {
                    6u8.hash(state);
                    x.hash(state);
                }
                RollupVal::F64(x) => {
                    7u8.hash(state);
                    canonical_f64_bits(*x).hash(state);
                }
                RollupVal::Utf8(x) => {
                    8u8.hash(state);
                    if self.is_bpchar.get(i).copied().unwrap_or(false) {
                        trim_bpchar_bytes(x.as_bytes()).hash(state);
                    } else {
                        x.as_bytes().hash(state);
                    }
                }
            }
        }
    }
}

#[derive(Clone, Debug)]
enum RollupAcc {
    Count(i64),
    SumI64(Option<i128>),
    SumF64(Option<f64>),
    Min(Option<RollupVal>, ColType, bool),
    Max(Option<RollupVal>, ColType, bool),
    Avg { sum: Option<f64>, cnt: i64 },
}

impl RollupAcc {
    fn new_for_def(
        def: &RollupAggDef,
        storage_col_types: &[ColType],
        is_bpchar: &[bool],
        col_idx: usize,
    ) -> Self {
        match def.kind {
            RollupAggKind::CountStar | RollupAggKind::CountCol => Self::Count(0),
            RollupAggKind::Sum => match storage_col_types[col_idx] {
                ColType::F64 => Self::SumF64(None),
                _ => Self::SumI64(None),
            },
            RollupAggKind::Min => Self::Min(None, storage_col_types[col_idx], is_bpchar[col_idx]),
            RollupAggKind::Max => Self::Max(None, storage_col_types[col_idx], is_bpchar[col_idx]),
            RollupAggKind::Avg => Self::Avg { sum: None, cnt: 0 },
        }
    }

    fn merge_batch_row(&mut self, batch: &RecordBatch, row: usize, start_col: usize) -> Result<()> {
        match self {
            Self::Count(c) => {
                let arr = batch.column(start_col);
                if !arr.is_null(row) {
                    let v = arr
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or("expected Int64Array for count")?
                        .value(row);
                    *c = c.checked_add(v).ok_or("rollup count overflow")?;
                }
            }
            Self::SumI64(s) => {
                let arr = batch.column(start_col);
                if !arr.is_null(row) {
                    let v = if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
                        a.value(row) as i128
                    } else if let Some(a) = arr.as_any().downcast_ref::<Int32Array>() {
                        a.value(row) as i128
                    } else if let Some(a) = arr.as_any().downcast_ref::<Int16Array>() {
                        a.value(row) as i128
                    } else {
                        return Err("expected integer array for SumI64".into());
                    };
                    *s = Some(match *s {
                        Some(cur) => cur.checked_add(v).ok_or("SUM overflowed i64")?,
                        None => v,
                    });
                }
            }
            Self::SumF64(s) => {
                let arr = batch.column(start_col);
                if !arr.is_null(row) {
                    let v = arr
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .ok_or("expected Float64Array for SumF64")?
                        .value(row);
                    *s = Some(match *s {
                        Some(cur) => cur + v,
                        None => v,
                    });
                }
            }
            Self::Min(cur, ct, is_bp) => {
                let val = RollupVal::from_array(batch.column(start_col).as_ref(), row, *ct)?;
                if !matches!(val, RollupVal::Null) {
                    let replace = match cur {
                        None => true,
                        Some(prev) => val.cmp_pg(prev, *is_bp) == std::cmp::Ordering::Less,
                    };
                    if replace {
                        *cur = Some(val);
                    }
                }
            }
            Self::Max(cur, ct, is_bp) => {
                let val = RollupVal::from_array(batch.column(start_col).as_ref(), row, *ct)?;
                if !matches!(val, RollupVal::Null) {
                    let replace = match cur {
                        None => true,
                        Some(prev) => val.cmp_pg(prev, *is_bp) == std::cmp::Ordering::Greater,
                    };
                    if replace {
                        *cur = Some(val);
                    }
                }
            }
            Self::Avg { sum, cnt } => {
                let sum_arr = batch.column(start_col);
                if !sum_arr.is_null(row) {
                    let v = sum_arr
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .ok_or("expected Float64Array for avg sum")?
                        .value(row);
                    *sum = Some(match *sum {
                        Some(cur) => cur + v,
                        None => v,
                    });
                }
                let cnt_arr = batch.column(start_col + 1);
                if !cnt_arr.is_null(row) {
                    let c = cnt_arr
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or("expected Int64Array for avg cnt")?
                        .value(row);
                    *cnt = cnt.checked_add(c).ok_or("rollup avg count overflow")?;
                }
            }
        }
        Ok(())
    }

    fn push_to_flat(&self, flat_cols: &mut [FlatColumn], start_col: usize) -> Result<()> {
        match self {
            Self::Count(c) => RollupVal::I64(*c).push_to_flat(&mut flat_cols[start_col]),
            Self::SumI64(Some(v)) => {
                let i64_val = i64::try_from(*v).map_err(|_| "SUM overflowed i64")?;
                RollupVal::I64(i64_val).push_to_flat(&mut flat_cols[start_col])
            }
            Self::SumI64(None) => RollupVal::Null.push_to_flat(&mut flat_cols[start_col]),
            Self::SumF64(Some(v)) => RollupVal::F64(*v).push_to_flat(&mut flat_cols[start_col]),
            Self::SumF64(None) => RollupVal::Null.push_to_flat(&mut flat_cols[start_col]),
            Self::Min(Some(v), _, _) | Self::Max(Some(v), _, _) => {
                v.push_to_flat(&mut flat_cols[start_col])
            }
            Self::Min(None, _, _) | Self::Max(None, _, _) => {
                RollupVal::Null.push_to_flat(&mut flat_cols[start_col])
            }
            Self::Avg { sum, cnt } => {
                match sum {
                    Some(v) => RollupVal::F64(*v).push_to_flat(&mut flat_cols[start_col])?,
                    None => RollupVal::Null.push_to_flat(&mut flat_cols[start_col])?,
                }
                RollupVal::I64(*cnt).push_to_flat(&mut flat_cols[start_col + 1])?;
                Ok(())
            }
        }
    }
}

struct RollupMergeMap {
    num_keys: usize,
    key_col_types: Vec<ColType>,
    key_bpchar: Arc<Vec<bool>>,
    col_types: Vec<ColType>,
    col_bpchar: Vec<bool>,
    aggs_template: Vec<(RollupAggDef, usize)>,
    groups: HashMap<GroupKey, Vec<RollupAcc>, RandomState>,
}

impl RollupMergeMap {
    fn new(cols: &[SourceColumn], spec: &RollupSpec) -> Result<Self> {
        let arrow_schema = schema::source_arrow_schema(cols)?;
        let col_types: Vec<ColType> = arrow_schema
            .fields()
            .iter()
            .map(|f| ColType::from_arrow(f.data_type()))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let col_bpchar: Vec<bool> = cols.iter().map(|c| c.type_oid == 1042).collect();
        let num_keys = spec.group_keys.len();
        let key_col_types = col_types[..num_keys].to_vec();
        let key_bpchar = Arc::new(col_bpchar[..num_keys].to_vec());

        let mut aggs_template = Vec::with_capacity(spec.aggs.len());
        let mut cur_col = num_keys;
        for def in &spec.aggs {
            aggs_template.push((def.clone(), cur_col));
            cur_col += def.storage_cols.len();
        }
        Ok(Self {
            num_keys,
            key_col_types,
            key_bpchar,
            col_types,
            col_bpchar,
            aggs_template,
            groups: HashMap::with_hasher(RandomState::new()),
        })
    }

    fn ingest_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(());
        }
        for row in 0..n {
            let mut key_vals = Vec::with_capacity(self.num_keys);
            for k in 0..self.num_keys {
                key_vals.push(RollupVal::from_array(
                    batch.column(k).as_ref(),
                    row,
                    self.key_col_types[k],
                )?);
            }
            let gk = GroupKey {
                vals: key_vals,
                is_bpchar: Arc::clone(&self.key_bpchar),
            };
            let accs = self.groups.entry(gk).or_insert_with(|| {
                self.aggs_template
                    .iter()
                    .map(|(def, start_col)| {
                        RollupAcc::new_for_def(def, &self.col_types, &self.col_bpchar, *start_col)
                    })
                    .collect()
            });
            for (i, acc) in accs.iter_mut().enumerate() {
                let start_col = self.aggs_template[i].1;
                acc.merge_batch_row(batch, row, start_col)?;
            }
        }
        Ok(())
    }

    fn write_parts(
        self,
        table_id: i64,
        proj_id: i64,
        mut next_part_id: i64,
        target_cols: &[SourceColumn],
        sort_keys: &[String],
    ) -> Result<(i64, Vec<WrittenPartRecord>, i64)> {
        let total = self.groups.len() as i64;
        if total == 0 {
            return Ok((0, Vec::new(), next_part_id));
        }
        let arrow_schema = schema::source_arrow_schema(target_cols)?;
        let sort_key_ordinals: Vec<usize> = sort_keys
            .iter()
            .filter_map(|k| arrow_schema.index_of(k).ok())
            .collect();

        let entries: Vec<(GroupKey, Vec<RollupAcc>)> = self.groups.into_iter().collect();
        let mut written = Vec::new();
        let mut offset = 0usize;
        while offset < entries.len() {
            let chunk_len = (entries.len() - offset).min(TARGET_PART_ROWS);
            let mut flat_cols: Vec<FlatColumn> = self
                .col_types
                .iter()
                .map(|&ct| FlatColumn::new(ct, chunk_len))
                .collect();
            for (gk, accs) in &entries[offset..offset + chunk_len] {
                for (k, val) in gk.vals.iter().enumerate() {
                    val.push_to_flat(&mut flat_cols[k])?;
                }
                for (i, acc) in accs.iter().enumerate() {
                    let start_col = self.aggs_template[i].1;
                    acc.push_to_flat(&mut flat_cols, start_col)?;
                }
            }
            let rec = write_projection_part(
                table_id,
                proj_id,
                next_part_id,
                target_cols,
                &self.col_types,
                &sort_key_ordinals,
                &flat_cols,
                chunk_len,
                false,
            )?;
            written.push(rec);
            next_part_id += 1;
            offset += chunk_len;
        }
        Ok((total, written, next_part_id))
    }
}

// ---------------------------------------------------------------------------------------
// Catalog Load / Save / Rebuild / Incremental Maintenance
// ---------------------------------------------------------------------------------------

fn load_base_table_name_and_cols(table_id: i64) -> Result<(String, Vec<SourceColumn>)> {
    Spi::connect_mut(|client| -> Result<(String, Vec<SourceColumn>)> {
        let mut rows = client.update(
            "SELECT name, source_schema::text FROM lamina.tables WHERE id = $1 AND format_version = 2",
            None,
            &[table_id.into()],
        )?;
        let row = rows
            .next()
            .ok_or_else(|| format!("lamina v2 table id {table_id} not found"))?;
        let name = row.get::<String>(1)?.ok_or("missing table name")?;
        let schema_str = row.get::<String>(2)?.ok_or("missing source_schema")?;
        let val: serde_json::Value = serde_json::from_str(&schema_str)?;
        let cols = schema::source_schema_from_json(&val)?;
        Ok((name, cols))
    })
}

fn load_base_part_rel_paths(table_id: i64) -> Result<Vec<String>> {
    Spi::connect_mut(|client| -> Result<Vec<String>> {
        let rows = client.update(
            "SELECT rel_path FROM lamina.parts WHERE table_id = $1 ORDER BY part_id",
            None,
            &[table_id.into()],
        )?;
        let mut out = Vec::new();
        for r in rows {
            if let Some(p) = r.get::<String>(1)? {
                out.push(p);
            }
        }
        Ok(out)
    })
}

fn build_catalog_for_rel_paths(
    table_id: i64,
    table_name: &str,
    base_cols: &[SourceColumn],
    rel_paths: &[String],
) -> Result<CatalogMap> {
    let mut parts = Vec::with_capacity(rel_paths.len());
    for rel in rel_paths {
        let dir = native_store::resolve_part_dir(rel)?;
        parts.push(Arc::new(PartReader::open(&dir)?));
    }
    let arrow_schema = schema::source_arrow_schema(base_cols)?;
    let pg_oids: Vec<u32> = base_cols.iter().map(|c| c.type_oid).collect();
    let row_count: u64 = parts.iter().map(|p| p.meta().row_count).sum();
    let sort_keys = parts
        .first()
        .map(|p| p.meta().sort_keys.clone())
        .unwrap_or_default();
    let desc = V2TableDesc {
        table_id,
        name: table_name.to_string(),
        schema: arrow_schema,
        sort_keys,
        row_count,
        parts,
        pg_oids,
        pruned_parts: 0,
        pruned_granules: 0,
    };
    let mut cat = CatalogMap::new();
    cat.insert(table_name.to_ascii_lowercase(), Arc::new(desc));
    Ok(cat)
}

fn load_projections_for_table(
    table_id: i64,
    only_ready: bool,
    latest_snapshot: bool,
) -> Result<Vec<ProjectionRecord>> {
    let _snap_guard = if latest_snapshot {
        Some(LatestSnapshotGuard::push())
    } else {
        None
    };
    Spi::connect(|client| -> Result<Vec<ProjectionRecord>> {
        let has_tbl = client
            .select(
                "SELECT pg_catalog.to_regclass('lamina.projections') IS NOT NULL",
                None,
                &[],
            )?
            .next()
            .and_then(|r| r.get::<bool>(1).ok().flatten())
            .unwrap_or(false);
        if !has_tbl {
            return Ok(Vec::new());
        }
        let sql = if only_ready {
            "SELECT id, table_id, name, kind, query_sql, sort_keys, row_count, status, next_part_id, proj_schema::text, rollup_spec::text, dialect
             FROM lamina.projections
             WHERE table_id = $1 AND status = 'ready'
             ORDER BY id"
        } else {
            "SELECT id, table_id, name, kind, query_sql, sort_keys, row_count, status, next_part_id, proj_schema::text, rollup_spec::text, dialect
             FROM lamina.projections
             WHERE table_id = $1
             ORDER BY id"
        };
        let rows = client.select(sql, None, &[table_id.into()])?;
        let mut projs = Vec::new();
        let mut proj_ids = Vec::new();
        for r in rows {
            let id = r.get::<i64>(1)?.ok_or("missing projection id")?;
            let tid = r.get::<i64>(2)?.ok_or("missing projection table_id")?;
            let name = r.get::<String>(3)?.ok_or("missing projection name")?;
            let kind = r.get::<String>(4)?.ok_or("missing projection kind")?;
            let query_sql = r.get::<String>(5)?.ok_or("missing projection query_sql")?;
            let sort_keys = r.get::<Vec<String>>(6)?.unwrap_or_default();
            let row_count = r.get::<i64>(7)?.unwrap_or(0);
            let status = r.get::<String>(8)?.unwrap_or_else(|| "ready".into());
            let next_part_id = r.get::<i64>(9)?.unwrap_or(0);
            let schema_str = r.get::<String>(10)?.ok_or("missing proj_schema")?;
            let val: serde_json::Value = serde_json::from_str(&schema_str)?;
            let columns = schema::source_schema_from_json(&val)?;
            let rollup_spec = match r.get::<String>(11)? {
                Some(rs) => Some(serde_json::from_str::<RollupSpec>(&rs)?),
                None => None,
            };
            let dialect = r
                .get::<String>(12)?
                .as_deref()
                .map(SqlDialect::from_db_str)
                .unwrap_or(SqlDialect::Postgres);
            proj_ids.push(id);
            projs.push(ProjectionRecord {
                id,
                table_id: tid,
                name,
                kind,
                query_sql,
                sort_keys,
                row_count,
                status,
                next_part_id,
                columns,
                rollup_spec,
                dialect,
                parts: Vec::new(),
            });
        }
        if !proj_ids.is_empty() {
            let mut by_id: HashMap<i64, usize> = HashMap::with_capacity(projs.len());
            for (i, p) in projs.iter().enumerate() {
                by_id.insert(p.id, i);
            }
            let part_rows = client.select(
                "SELECT projection_id, part_id, rel_path, row_count, byte_size, granule_count
                 FROM lamina.projection_parts
                 WHERE projection_id = ANY($1)
                 ORDER BY projection_id, part_id",
                None,
                &[proj_ids.into()],
            )?;
            for pr in part_rows {
                let Some(pid) = pr.get::<i64>(1)? else {
                    continue;
                };
                let Some(&idx) = by_id.get(&pid) else {
                    continue;
                };
                let part_id = pr.get::<i64>(2)?.unwrap_or(0);
                let Some(rel_path) = pr.get::<String>(3)? else {
                    continue;
                };
                projs[idx].parts.push(ProjectionPartRecord {
                    part_id,
                    rel_path,
                    row_count: pr.get::<i64>(4)?.unwrap_or(0),
                    byte_size: pr.get::<i64>(5)?.unwrap_or(0),
                    granule_count: pr.get::<i32>(6)?.unwrap_or(0),
                });
            }
        }
        Ok(projs)
    })
}

fn load_projections_for_table_mut(table_id: i64) -> Result<Vec<ProjectionRecord>> {
    Spi::connect_mut(|client| -> Result<Vec<ProjectionRecord>> {
        let has_tbl = client
            .update(
                "SELECT pg_catalog.to_regclass('lamina.projections') IS NOT NULL",
                None,
                &[],
            )?
            .next()
            .and_then(|r| r.get::<bool>(1).ok().flatten())
            .unwrap_or(false);
        if !has_tbl {
            return Ok(Vec::new());
        }
        let rows = client.update(
            "SELECT id, table_id, name, kind, query_sql, sort_keys, row_count, status, next_part_id, proj_schema::text, rollup_spec::text, dialect
             FROM lamina.projections
             WHERE table_id = $1
             ORDER BY id
             FOR UPDATE",
            None,
            &[table_id.into()],
        )?;
        let mut projs = Vec::new();
        let mut proj_ids = Vec::new();
        for r in rows {
            let id = r.get::<i64>(1)?.ok_or("missing projection id")?;
            let tid = r.get::<i64>(2)?.ok_or("missing projection table_id")?;
            let name = r.get::<String>(3)?.ok_or("missing projection name")?;
            let kind = r.get::<String>(4)?.ok_or("missing projection kind")?;
            let query_sql = r.get::<String>(5)?.ok_or("missing projection query_sql")?;
            let sort_keys = r.get::<Vec<String>>(6)?.unwrap_or_default();
            let row_count = r.get::<i64>(7)?.unwrap_or(0);
            let status = r.get::<String>(8)?.unwrap_or_else(|| "ready".into());
            let next_part_id = r.get::<i64>(9)?.unwrap_or(0);
            let schema_str = r.get::<String>(10)?.ok_or("missing proj_schema")?;
            let val: serde_json::Value = serde_json::from_str(&schema_str)?;
            let columns = schema::source_schema_from_json(&val)?;
            let rollup_spec = match r.get::<String>(11)? {
                Some(rs) => Some(serde_json::from_str::<RollupSpec>(&rs)?),
                None => None,
            };
            let dialect = r
                .get::<String>(12)?
                .as_deref()
                .map(SqlDialect::from_db_str)
                .unwrap_or(SqlDialect::Postgres);
            proj_ids.push(id);
            projs.push(ProjectionRecord {
                id,
                table_id: tid,
                name,
                kind,
                query_sql,
                sort_keys,
                row_count,
                status,
                next_part_id,
                columns,
                rollup_spec,
                dialect,
                parts: Vec::new(),
            });
        }
        if !proj_ids.is_empty() {
            let mut by_id: HashMap<i64, usize> = HashMap::with_capacity(projs.len());
            for (i, p) in projs.iter().enumerate() {
                by_id.insert(p.id, i);
            }
            let part_rows = client.update(
                "SELECT projection_id, part_id, rel_path, row_count, byte_size, granule_count
                 FROM lamina.projection_parts
                 WHERE projection_id = ANY($1)
                 ORDER BY projection_id, part_id",
                None,
                &[proj_ids.into()],
            )?;
            for pr in part_rows {
                let Some(pid) = pr.get::<i64>(1)? else {
                    continue;
                };
                let Some(&idx) = by_id.get(&pid) else {
                    continue;
                };
                let part_id = pr.get::<i64>(2)?.unwrap_or(0);
                let Some(rel_path) = pr.get::<String>(3)? else {
                    continue;
                };
                projs[idx].parts.push(ProjectionPartRecord {
                    part_id,
                    rel_path,
                    row_count: pr.get::<i64>(4)?.unwrap_or(0),
                    byte_size: pr.get::<i64>(5)?.unwrap_or(0),
                    granule_count: pr.get::<i32>(6)?.unwrap_or(0),
                });
            }
        }
        Ok(projs)
    })
}

fn replace_projection_parts_in_catalog(
    proj: &ProjectionRecord,
    new_parts: &[WrittenPartRecord],
    new_row_count: i64,
    new_next_part_id: i64,
    new_status: &str,
) -> Result<()> {
    Spi::connect_mut(|client| -> Result<()> {
        client.update(
            "DELETE FROM lamina.projection_parts WHERE projection_id = $1",
            None,
            &[proj.id.into()],
        )?;
        for p in new_parts {
            client.update(
                "INSERT INTO lamina.projection_parts (projection_id, part_id, rel_path, row_count, byte_size, granule_count)
                 VALUES ($1, $2, $3, $4, $5, $6)",
                None,
                &[
                    proj.id.into(),
                    p.part_id.into(),
                    p.rel_path.as_str().into(),
                    p.row_count.into(),
                    p.byte_size.into(),
                    p.granule_count.into(),
                ],
            )?;
        }
        let sort_keys_opt = if proj.sort_keys.is_empty() {
            None
        } else {
            Some(proj.sort_keys.clone())
        };
        let schema_json = schema::source_schema_to_json(&proj.columns);
        let rollup_json = proj
            .rollup_spec
            .as_ref()
            .map(serde_json::to_value)
            .transpose()?;
        client.update(
            "UPDATE lamina.projections
             SET row_count = $1,
                 next_part_id = $2,
                 status = $3,
                 sort_keys = $4,
                 proj_schema = $5::jsonb,
                 rollup_spec = $6::jsonb
             WHERE id = $7",
            None,
            &[
                new_row_count.into(),
                new_next_part_id.into(),
                new_status.into(),
                sort_keys_opt.into(),
                pgrx::JsonB(schema_json).into(),
                rollup_json.map(pgrx::JsonB).into(),
                proj.id.into(),
            ],
        )?;
        Ok(())
    })?;
    for old_p in &proj.parts {
        if let Ok(dir) = native_store::resolve_part_dir(&old_p.rel_path) {
            native_store::schedule_retire_on_commit(proj.table_id, dir);
        }
    }
    Ok(())
}

fn sorted_materialization_query(
    table_name: &str,
    proj_cols: &[SourceColumn],
    where_sql: Option<&str>,
    dialect: SqlDialect,
) -> Result<Query> {
    let col_list: Vec<String> = proj_cols
        .iter()
        .map(|c| schema::identifier(&c.name))
        .collect();
    let mut sql = format!(
        "SELECT {} FROM {}",
        col_list.join(", "),
        schema::identifier(table_name)
    );
    if let Some(w) = where_sql {
        sql.push_str(" WHERE ");
        sql.push_str(w);
    }
    parse_query(&sql, dialect).map_err(|e| e.into())
}

fn extract_sorted_where_sql(
    query_sql: &str,
    base_cols: &[SourceColumn],
    dialect: SqlDialect,
) -> Option<String> {
    let q = parse_query(query_sql, dialect).ok()?;
    let SetExpr::Select(sel) = q.body.as_ref() else {
        return None;
    };
    let mut exprs = Vec::new();
    if let Some(ref pw) = sel.prewhere {
        let mut e = pw.clone();
        strip_qualifier_for_base(&mut e, base_cols);
        exprs.push(e);
    }
    if let Some(ref w) = sel.selection {
        let mut e = w.clone();
        strip_qualifier_for_base(&mut e, base_cols);
        exprs.push(e);
    }
    combine_and_exprs(exprs).map(|e| expr_to_sql_for_dialect(&e, dialect))
}

fn rebuild_single_projection(
    proj: &mut ProjectionRecord,
    table_name: &str,
    base_cols: &[SourceColumn],
    base_rel_paths: &[String],
) -> Result<i64> {
    let workers = crate::effective_query_workers();
    if base_rel_paths.is_empty() {
        replace_projection_parts_in_catalog(proj, &[], 0, proj.next_part_id, "ready")?;
        proj.row_count = 0;
        proj.status = "ready".into();
        proj.parts.clear();
        return Ok(0);
    }

    if proj.kind == "rollup" {
        let spec = proj
            .rollup_spec
            .as_ref()
            .ok_or("missing rollup_spec on rollup projection")?;
        let mat_q = build_materialization_query(
            table_name,
            spec.where_sql.as_deref(),
            &spec.group_keys,
            &spec.aggs,
            proj.dialect,
        )?;
        let mut merger = RollupMergeMap::new(&proj.columns, spec)?;
        for chunk in base_rel_paths.chunks(8) {
            let cat = build_catalog_for_rel_paths(proj.table_id, table_name, base_cols, chunk)?;
            let batch = execute_query_to_batch(&mat_q, &cat, proj.dialect, workers)?;
            merger.ingest_batch(&batch)?;
        }
        let (row_count, new_parts, new_next_pid) = merger.write_parts(
            proj.table_id,
            proj.id,
            proj.next_part_id,
            &proj.columns,
            &proj.sort_keys,
        )?;
        replace_projection_parts_in_catalog(proj, &new_parts, row_count, new_next_pid, "ready")?;
        proj.row_count = row_count;
        proj.next_part_id = new_next_pid;
        proj.status = "ready".into();
        proj.parts = new_parts
            .into_iter()
            .map(|w| ProjectionPartRecord {
                part_id: w.part_id,
                rel_path: w.rel_path,
                row_count: w.row_count,
                byte_size: w.byte_size,
                granule_count: w.granule_count,
            })
            .collect();
        Ok(row_count)
    } else {
        let where_sql = extract_sorted_where_sql(&proj.query_sql, base_cols, proj.dialect);
        let mat_q = sorted_materialization_query(
            table_name,
            &proj.columns,
            where_sql.as_deref(),
            proj.dialect,
        )?;
        let arrow_schema = schema::source_arrow_schema(&proj.columns)?;
        let col_types: Vec<ColType> = arrow_schema
            .fields()
            .iter()
            .map(|f| ColType::from_arrow(f.data_type()))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let sort_key_ordinals: Vec<usize> = proj
            .sort_keys
            .iter()
            .filter_map(|k| arrow_schema.index_of(k).ok())
            .collect();

        let mut flat_cols: Vec<FlatColumn> = col_types
            .iter()
            .map(|&ct| FlatColumn::new(ct, 65_536))
            .collect();
        let mut part_rows = 0usize;
        let mut total_rows = 0i64;
        let mut next_pid = proj.next_part_id;
        let mut new_parts = Vec::new();

        for chunk in base_rel_paths.chunks(4) {
            let cat = build_catalog_for_rel_paths(proj.table_id, table_name, base_cols, chunk)?;
            let batch = execute_query_to_batch(&mat_q, &cat, proj.dialect, workers)?;
            let n = batch.num_rows();
            if n == 0 {
                continue;
            }
            for (c, col_def) in proj.columns.iter().enumerate() {
                let target_dt = schema::field_type(col_def.type_oid)?;
                let coerced = coerce_array_to_dt(batch.column(c), &target_dt)?;
                flat_cols[c].push_array(&coerced)?;
            }
            part_rows += n;
            total_rows += n as i64;
            if part_rows >= TARGET_PART_ROWS {
                let rec = write_projection_part(
                    proj.table_id,
                    proj.id,
                    next_pid,
                    &proj.columns,
                    &col_types,
                    &sort_key_ordinals,
                    &flat_cols,
                    part_rows,
                    false,
                )?;
                new_parts.push(rec);
                next_pid += 1;
                part_rows = 0;
                flat_cols = col_types
                    .iter()
                    .map(|&ct| FlatColumn::new(ct, 65_536))
                    .collect();
            }
        }
        if part_rows > 0 {
            let rec = write_projection_part(
                proj.table_id,
                proj.id,
                next_pid,
                &proj.columns,
                &col_types,
                &sort_key_ordinals,
                &flat_cols,
                part_rows,
                false,
            )?;
            new_parts.push(rec);
            next_pid += 1;
        }
        replace_projection_parts_in_catalog(proj, &new_parts, total_rows, next_pid, "ready")?;
        proj.row_count = total_rows;
        proj.next_part_id = next_pid;
        proj.status = "ready".into();
        proj.parts = new_parts
            .into_iter()
            .map(|w| ProjectionPartRecord {
                part_id: w.part_id,
                rel_path: w.rel_path,
                row_count: w.row_count,
                byte_size: w.byte_size,
                granule_count: w.granule_count,
            })
            .collect();
        Ok(total_rows)
    }
}

fn compact_sorted_projection_parts(proj: &mut ProjectionRecord) -> Result<()> {
    if proj.parts.is_empty() {
        return Ok(());
    }
    let arrow_schema = schema::source_arrow_schema(&proj.columns)?;
    let col_types: Vec<ColType> = arrow_schema
        .fields()
        .iter()
        .map(|f| ColType::from_arrow(f.data_type()))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let col_is_bpchar: Vec<bool> = proj.columns.iter().map(|c| c.type_oid == 1042).collect();
    let sort_key_ordinals: Vec<usize> = proj
        .sort_keys
        .iter()
        .filter_map(|k| arrow_schema.index_of(k).ok())
        .collect();

    let mut part_sources: Vec<(Arc<PartReader>, Vec<usize>)> = Vec::with_capacity(proj.parts.len());
    for p in &proj.parts {
        let dir = native_store::resolve_part_dir(&p.rel_path)?;
        let reader = Arc::new(PartReader::open(&dir)?);
        if reader.meta().row_count == 0 {
            continue;
        }
        let col_map: Vec<usize> = (0..proj.columns.len()).collect();
        part_sources.push((reader, col_map));
    }
    let all_sorted = part_sources
        .iter()
        .all(|(r, _)| r.meta().sort_keys == sort_key_ordinals);
    let mut streams: Vec<Box<dyn BatchStream>> = Vec::with_capacity(part_sources.len());
    for (reader, col_map) in part_sources {
        let granule_count = reader.meta().granule_count as usize;
        streams.push(Box::new(PartGranuleStream {
            reader,
            col_map,
            next_granule: 0,
            granule_count,
        }));
    }
    let table_id = proj.table_id;
    let proj_id = proj.id;
    let cols_ref = &proj.columns;
    let (total, new_parts, new_next_pid) = merge_streams_into_parts(
        streams,
        &col_types,
        &col_is_bpchar,
        &sort_key_ordinals,
        all_sorted,
        proj.next_part_id,
        TARGET_PART_ROWS,
        |pid, flat_cols, rows, already_sorted| {
            write_projection_part(
                table_id,
                proj_id,
                pid,
                cols_ref,
                &col_types,
                &sort_key_ordinals,
                flat_cols,
                rows,
                already_sorted,
            )
        },
    )?;
    replace_projection_parts_in_catalog(proj, &new_parts, total, new_next_pid, "ready")?;
    proj.row_count = total;
    proj.next_part_id = new_next_pid;
    proj.parts = new_parts
        .into_iter()
        .map(|w| ProjectionPartRecord {
            part_id: w.part_id,
            rel_path: w.rel_path,
            row_count: w.row_count,
            byte_size: w.byte_size,
            granule_count: w.granule_count,
        })
        .collect();
    Ok(())
}

fn update_projection_incremental(
    proj: &mut ProjectionRecord,
    table_name: &str,
    base_cols: &[SourceColumn],
    delta_rel_paths: &[String],
) -> Result<()> {
    if delta_rel_paths.is_empty() || proj.status != "ready" {
        return Ok(());
    }
    let workers = crate::effective_query_workers();
    let delta_cat =
        build_catalog_for_rel_paths(proj.table_id, table_name, base_cols, delta_rel_paths)?;

    if proj.kind == "rollup" {
        let spec = proj
            .rollup_spec
            .as_ref()
            .ok_or("missing rollup_spec on rollup projection")?;
        let mat_q = build_materialization_query(
            table_name,
            spec.where_sql.as_deref(),
            &spec.group_keys,
            &spec.aggs,
            proj.dialect,
        )?;
        let delta_batch = execute_query_to_batch(&mat_q, &delta_cat, proj.dialect, workers)?;
        if delta_batch.num_rows() == 0 {
            return Ok(());
        }

        let mut merger = RollupMergeMap::new(&proj.columns, spec)?;
        for p in &proj.parts {
            let dir = native_store::resolve_part_dir(&p.rel_path)?;
            let reader = PartReader::open(&dir)?;
            let col_map: Vec<usize> = (0..proj.columns.len()).collect();
            for g in 0..(reader.meta().granule_count as usize) {
                let b = reader.read_granules_batch(&col_map, &[g])?;
                merger.ingest_batch(&b)?;
            }
        }
        merger.ingest_batch(&delta_batch)?;
        let (new_row_count, new_parts, new_next_pid) = merger.write_parts(
            proj.table_id,
            proj.id,
            proj.next_part_id,
            &proj.columns,
            &proj.sort_keys,
        )?;
        replace_projection_parts_in_catalog(
            proj,
            &new_parts,
            new_row_count,
            new_next_pid,
            "ready",
        )?;
        proj.row_count = new_row_count;
        proj.next_part_id = new_next_pid;
        proj.parts = new_parts
            .into_iter()
            .map(|w| ProjectionPartRecord {
                part_id: w.part_id,
                rel_path: w.rel_path,
                row_count: w.row_count,
                byte_size: w.byte_size,
                granule_count: w.granule_count,
            })
            .collect();
    } else {
        let where_sql = extract_sorted_where_sql(&proj.query_sql, base_cols, proj.dialect);
        let mat_q = sorted_materialization_query(
            table_name,
            &proj.columns,
            where_sql.as_deref(),
            proj.dialect,
        )?;
        let delta_batch = execute_query_to_batch(&mat_q, &delta_cat, proj.dialect, workers)?;
        if delta_batch.num_rows() == 0 {
            return Ok(());
        }
        let added = delta_batch.num_rows() as i64;
        let (new_parts, new_next_pid) = write_batch_as_projection_parts(
            proj.table_id,
            proj.id,
            proj.next_part_id,
            &proj.columns,
            &proj.sort_keys,
            &delta_batch,
        )?;
        let new_total = proj.row_count + added;
        Spi::connect_mut(|client| -> Result<()> {
            for p in &new_parts {
                client.update(
                    "INSERT INTO lamina.projection_parts (projection_id, part_id, rel_path, row_count, byte_size, granule_count)
                     VALUES ($1, $2, $3, $4, $5, $6)",
                    None,
                    &[
                        proj.id.into(),
                        p.part_id.into(),
                        p.rel_path.as_str().into(),
                        p.row_count.into(),
                        p.byte_size.into(),
                        p.granule_count.into(),
                    ],
                )?;
            }
            client.update(
                "UPDATE lamina.projections SET row_count = $1, next_part_id = $2 WHERE id = $3",
                None,
                &[new_total.into(), new_next_pid.into(), proj.id.into()],
            )?;
            Ok(())
        })?;
        proj.row_count = new_total;
        proj.next_part_id = new_next_pid;
        for w in new_parts {
            proj.parts.push(ProjectionPartRecord {
                part_id: w.part_id,
                rel_path: w.rel_path,
                row_count: w.row_count,
                byte_size: w.byte_size,
                granule_count: w.granule_count,
            });
        }
        if proj.parts.len() as i64 >= COMPACT_PART_THRESHOLD {
            compact_sorted_projection_parts(proj)?;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------
// Hooks called by convert.rs, reconcile.rs, partition.rs
// ---------------------------------------------------------------------------------------

pub(crate) fn on_base_rows_appended(table_id: i64, added_rel_paths: &[String]) {
    if added_rel_paths.is_empty() {
        return;
    }
    let res: Result<()> = (|| {
        let mut projs = load_projections_for_table_mut(table_id)?;
        if projs.is_empty() {
            return Ok(());
        }
        let (table_name, base_cols) = load_base_table_name_and_cols(table_id)?;
        for proj in &mut projs {
            if proj.status == "ready" {
                update_projection_incremental(proj, &table_name, &base_cols, added_rel_paths)?;
            }
        }
        Ok(())
    })();
    if let Err(e) = res {
        pgrx::error!("projection incremental update failed: {e}");
    }
}

pub(crate) fn on_base_rebuilt(table_id: i64) {
    let res: Result<()> = (|| {
        let mut projs = load_projections_for_table_mut(table_id)?;
        if projs.is_empty() {
            return Ok(());
        }
        let (table_name, base_cols) = load_base_table_name_and_cols(table_id)?;
        let base_rel_paths = load_base_part_rel_paths(table_id)?;

        for proj in &mut projs {
            if proj.status == "invalid" {
                continue;
            }
            let explicit_sk = if proj.sort_keys.is_empty() {
                None
            } else {
                Some(proj.sort_keys.as_slice())
            };
            match analyze_projection_definition(
                &table_name,
                &base_cols,
                &proj.query_sql,
                explicit_sk,
                proj.dialect,
            ) {
                Ok(parsed) => {
                    match parsed {
                        ParsedProjectionDef::Rollup {
                            spec,
                            proj_schema,
                            sort_keys,
                        } => {
                            proj.rollup_spec = Some(spec);
                            proj.columns = proj_schema;
                            proj.sort_keys = sort_keys;
                        }
                        ParsedProjectionDef::Sorted {
                            proj_schema,
                            sort_keys,
                        } => {
                            proj.rollup_spec = None;
                            proj.columns = proj_schema;
                            proj.sort_keys = sort_keys;
                        }
                    }
                    rebuild_single_projection(proj, &table_name, &base_cols, &base_rel_paths)?;
                }
                Err(_) => {
                    replace_projection_parts_in_catalog(
                        proj,
                        &[],
                        0,
                        proj.next_part_id,
                        "invalid",
                    )?;
                    proj.status = "invalid".into();
                    proj.row_count = 0;
                    proj.parts.clear();
                }
            }
        }
        Ok(())
    })();
    if let Err(e) = res {
        pgrx::error!("projection rebuild failed: {e}");
    }
}

pub(crate) fn on_base_partition_removed(table_id: i64) {
    on_base_rebuilt(table_id);
}

pub(crate) fn on_table_repartitioned(table_id: i64) {
    on_base_rebuilt(table_id);
}

// ---------------------------------------------------------------------------------------
// 4 SQL API Functions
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

pub(crate) fn create_projection(
    table_name: &str,
    projection_name: &str,
    query_sql: &str,
    sort_keys: Option<Vec<String>>,
) -> Result<i64> {
    if !schema::valid_name(projection_name) {
        return Err(format!(
            "invalid projection name '{projection_name}'; must match ^[a-z_][a-z0-9_]{{0,62}}$"
        )
        .into());
    }
    let table_id = lookup_table_id_by_name(table_name)?;
    let (
        _source_relid,
        _pending_inserts,
        needs_rebuild,
        _next_part_id,
        meta,
        is_parquet,
        _qsrc,
        live_columns,
    ) = lock_table_for_partition_op(table_id)?;

    let effective_columns = if !is_parquet {
        live_columns.as_deref().unwrap_or(&meta.columns)
    } else {
        &meta.columns
    };

    let dup: bool = Spi::connect_mut(|client| -> Result<bool> {
        let mut rows = client.update(
            "SELECT EXISTS (SELECT 1 FROM lamina.projections WHERE table_id = $1 AND name = $2)",
            None,
            &[table_id.into(), projection_name.into()],
        )?;
        Ok(rows
            .next()
            .and_then(|r| r.get::<bool>(1).ok().flatten())
            .unwrap_or(false))
    })?;
    if dup {
        return Err(format!(
            "projection '{projection_name}' already exists on table '{table_name}'"
        )
        .into());
    }

    let explicit_sk = sort_keys.as_deref().filter(|v| !v.is_empty());
    let dialect = crate::effective_sql_dialect();
    let parsed = analyze_projection_definition(
        table_name,
        effective_columns,
        query_sql,
        explicit_sk,
        dialect,
    )?;

    let (kind, proj_schema, final_sort_keys, rollup_spec) = match parsed {
        ParsedProjectionDef::Rollup {
            spec,
            proj_schema,
            sort_keys,
        } => ("rollup".to_string(), proj_schema, sort_keys, Some(spec)),
        ParsedProjectionDef::Sorted {
            proj_schema,
            sort_keys,
        } => ("sorted".to_string(), proj_schema, sort_keys, None),
    };

    let schema_json = schema::source_schema_to_json(&proj_schema);
    let rollup_json = rollup_spec.as_ref().map(serde_json::to_value).transpose()?;
    let sk_opt = if final_sort_keys.is_empty() {
        None
    } else {
        Some(final_sort_keys.clone())
    };

    let proj_id: i64 = Spi::connect_mut(|client| -> Result<i64> {
        let mut rows = client.update(
            "INSERT INTO lamina.projections
                (table_id, name, kind, query_sql, sort_keys, row_count, status, next_part_id, proj_schema, rollup_spec, dialect)
             VALUES ($1, $2, $3, $4, $5, 0, 'ready', 0, $6::jsonb, $7::jsonb, $8)
             RETURNING id",
            None,
            &[
                table_id.into(),
                projection_name.into(),
                kind.as_str().into(),
                query_sql.into(),
                sk_opt.into(),
                pgrx::JsonB(schema_json).into(),
                rollup_json.map(pgrx::JsonB).into(),
                dialect.as_str().into(),
            ],
        )?;
        rows.next()
            .and_then(|r| r.get::<i64>(1).ok().flatten())
            .ok_or_else(|| "failed to insert lamina.projections row".into())
    })?;

    let proj_dir = native_store::projection_dir(table_id, proj_id)?;
    std::fs::create_dir_all(&proj_dir)?;
    native_store::schedule_remove_on_abort(proj_dir);

    let mut proj = ProjectionRecord {
        id: proj_id,
        table_id,
        name: projection_name.to_string(),
        kind,
        query_sql: query_sql.to_string(),
        sort_keys: final_sort_keys,
        row_count: 0,
        status: "ready".into(),
        next_part_id: 0,
        columns: proj_schema,
        rollup_spec,
        dialect,
        parts: Vec::new(),
    };

    if needs_rebuild {
        Spi::connect_mut(|client| -> Result<()> {
            client.update(
                "UPDATE lamina.projections SET status = 'stale' WHERE id = $1",
                None,
                &[proj_id.into()],
            )?;
            Ok(())
        })?;
        return Ok(0);
    }

    let base_rel_paths = load_base_part_rel_paths(table_id)?;
    rebuild_single_projection(&mut proj, table_name, effective_columns, &base_rel_paths)
}

pub(crate) fn drop_projection(table_name: &str, projection_name: &str) -> Result<i64> {
    let table_id = lookup_table_id_by_name(table_name)?;
    let _lock = lock_table_for_partition_op(table_id)?;

    let row_opt: Option<(i64, i64)> = Spi::connect_mut(|client| -> Result<_> {
        let mut rows = client.update(
            "DELETE FROM lamina.projections
             WHERE table_id = $1 AND name = $2
             RETURNING id, row_count",
            None,
            &[table_id.into(), projection_name.into()],
        )?;
        match rows.next() {
            Some(r) => Ok(Some((
                r.get::<i64>(1)?.ok_or("missing deleted projection id")?,
                r.get::<i64>(2)?.unwrap_or(0),
            ))),
            None => Ok(None),
        }
    })?;

    let Some((proj_id, row_count)) = row_opt else {
        return Err(
            format!("projection '{projection_name}' not found on table '{table_name}'").into(),
        );
    };

    if let Ok(proj_dir) = native_store::projection_dir(table_id, proj_id) {
        if proj_dir.exists() {
            native_store::schedule_retire_on_commit(table_id, proj_dir);
        }
    }
    if let Ok(root) = native_store::projections_root_dir(table_id) {
        if root.exists() {
            native_store::schedule_remove_if_empty_on_commit(root);
        }
    }

    Ok(row_count)
}

pub(crate) fn list_projections(
    table_name: &str,
) -> Result<Vec<(String, String, String, Option<Vec<String>>, i64, String)>> {
    let table_id = lookup_table_id_by_name(table_name)?;
    let projs = load_projections_for_table(table_id, false, false)?;
    Ok(projs
        .into_iter()
        .map(|p| {
            let sk = if p.sort_keys.is_empty() {
                None
            } else {
                Some(p.sort_keys)
            };
            (p.name, p.kind, p.query_sql, sk, p.row_count, p.status)
        })
        .collect())
}

pub(crate) fn refresh_projection(table_name: &str, projection_name: &str) -> Result<i64> {
    let table_id = lookup_table_id_by_name(table_name)?;
    let (
        _source_relid,
        _pending_inserts,
        needs_rebuild,
        _next_part_id,
        meta,
        is_parquet,
        _qsrc,
        live_columns,
    ) = lock_table_for_partition_op(table_id)?;

    let effective_columns = if !is_parquet {
        live_columns.as_deref().unwrap_or(&meta.columns)
    } else {
        &meta.columns
    };

    let mut projs = load_projections_for_table_mut(table_id)?;
    let Some(proj) = projs.iter_mut().find(|p| p.name == projection_name) else {
        return Err(
            format!("projection '{projection_name}' not found on table '{table_name}'").into(),
        );
    };

    if needs_rebuild {
        return Err(format!(
            "base table '{table_name}' has uncommitted DML changes; call lamina.reconcile_table('{table_name}') first"
        )
        .into());
    }

    let explicit_sk = if proj.sort_keys.is_empty() {
        None
    } else {
        Some(proj.sort_keys.as_slice())
    };
    let parsed = analyze_projection_definition(
        table_name,
        effective_columns,
        &proj.query_sql,
        explicit_sk,
        proj.dialect,
    )?;
    match parsed {
        ParsedProjectionDef::Rollup {
            spec,
            proj_schema,
            sort_keys,
        } => {
            proj.rollup_spec = Some(spec);
            proj.columns = proj_schema;
            proj.sort_keys = sort_keys;
        }
        ParsedProjectionDef::Sorted {
            proj_schema,
            sort_keys,
        } => {
            proj.rollup_spec = None;
            proj.columns = proj_schema;
            proj.sort_keys = sort_keys;
        }
    }

    let base_rel_paths = load_base_part_rel_paths(table_id)?;
    rebuild_single_projection(proj, table_name, effective_columns, &base_rel_paths)
}

// ---------------------------------------------------------------------------------------
// Transparent Query Rewrite & Selection (Rollup + Sorted Projections)
// ---------------------------------------------------------------------------------------

fn make_cast_f64(expr: Expr) -> Expr {
    Expr::Cast {
        kind: CastKind::Cast,
        expr: Box::new(expr),
        data_type: SqlDataType::DoublePrecision,
        format: None,
        array: false,
    }
}

fn make_coalesce_zero(expr: Expr) -> Expr {
    make_func(
        "coalesce",
        vec![
            expr,
            Expr::Value(SqlValue::Number("0".into(), false).into()),
        ],
        false,
    )
}

fn make_nullif_zero(expr: Expr) -> Expr {
    make_func(
        "nullif",
        vec![
            expr,
            Expr::Value(SqlValue::Number("0".into(), false).into()),
        ],
        false,
    )
}

fn col_is_text_like(e: &Expr, base_cols: &[SourceColumn]) -> Option<bool> {
    let col_name = match unwrap_nested(e) {
        Expr::Identifier(id) => id.value.as_str(),
        Expr::CompoundIdentifier(parts) => parts.last()?.value.as_str(),
        _ => return None,
    };
    base_cols
        .iter()
        .find(|c| c.name.eq_ignore_ascii_case(col_name))
        .map(|c| matches!(c.type_oid, 25 | 1042 | 1043))
}

fn str_literal_value(e: &Expr) -> Option<&str> {
    match unwrap_nested(e) {
        Expr::Value(v) => match &v.value {
            SqlValue::SingleQuotedString(s) | SqlValue::EscapedStringLiteral(s) => Some(s.as_str()),
            _ => None,
        },
        _ => None,
    }
}

fn is_str_literal(e: &Expr) -> bool {
    str_literal_value(e).is_some()
}

fn pair_str_lit_dialect_safe(a: &Expr, b: &Expr, base_cols: &[SourceColumn]) -> bool {
    if is_str_literal(a) && matches!(col_is_text_like(b, base_cols), Some(false)) {
        return false;
    }
    if is_str_literal(b) && matches!(col_is_text_like(a, base_cols), Some(false)) {
        return false;
    }
    true
}

/// Conservative check for whether an expression evaluates identically in both
/// `ClickHouse` and `Postgres` dialects (e.g., excludes `/`, `%`, arithmetic overflow ops,
/// casts, functions, and string-literal coercion against non-text columns).
fn expr_is_dialect_invariant(expr: &Expr, base_cols: &[SourceColumn]) -> bool {
    match expr {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) | Expr::TypedString(_) => true,
        Expr::Value(v) => matches!(
            v.value,
            SqlValue::Number(_, _)
                | SqlValue::Boolean(_)
                | SqlValue::Null
                | SqlValue::SingleQuotedString(_)
                | SqlValue::EscapedStringLiteral(_)
        ),
        Expr::Nested(inner)
        | Expr::IsNull(inner)
        | Expr::IsNotNull(inner)
        | Expr::IsTrue(inner)
        | Expr::IsFalse(inner)
        | Expr::IsNotTrue(inner)
        | Expr::IsNotFalse(inner)
        | Expr::IsUnknown(inner)
        | Expr::IsNotUnknown(inner) => expr_is_dialect_invariant(inner, base_cols),
        Expr::UnaryOp {
            op: sqlparser::ast::UnaryOperator::Not,
            expr,
        } => expr_is_dialect_invariant(expr, base_cols),
        Expr::UnaryOp {
            op: sqlparser::ast::UnaryOperator::Minus,
            expr,
        } => matches!(
            unwrap_nested(expr),
            Expr::Value(v) if matches!(v.value, SqlValue::Number(_, _))
        ),
        Expr::BinaryOp { left, op, right } => {
            let ok_op = matches!(
                op,
                BinaryOperator::And
                    | BinaryOperator::Or
                    | BinaryOperator::Eq
                    | BinaryOperator::NotEq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq
            );
            ok_op
                && pair_str_lit_dialect_safe(left, right, base_cols)
                && expr_is_dialect_invariant(left, base_cols)
                && expr_is_dialect_invariant(right, base_cols)
        }
        Expr::IsDistinctFrom(a, b) | Expr::IsNotDistinctFrom(a, b) => {
            pair_str_lit_dialect_safe(a, b, base_cols)
                && expr_is_dialect_invariant(a, base_cols)
                && expr_is_dialect_invariant(b, base_cols)
        }
        Expr::Like {
            expr,
            pattern,
            escape_char: None,
            ..
        }
        | Expr::ILike {
            expr,
            pattern,
            escape_char: None,
            ..
        } => {
            str_literal_value(pattern).is_some_and(|s| !s.contains('\\'))
                && expr_is_dialect_invariant(expr, base_cols)
                && expr_is_dialect_invariant(pattern, base_cols)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            pair_str_lit_dialect_safe(expr, low, base_cols)
                && pair_str_lit_dialect_safe(expr, high, base_cols)
                && expr_is_dialect_invariant(expr, base_cols)
                && expr_is_dialect_invariant(low, base_cols)
                && expr_is_dialect_invariant(high, base_cols)
        }
        Expr::InList { expr, list, .. } => {
            expr_is_dialect_invariant(expr, base_cols)
                && list.iter().all(|item| {
                    pair_str_lit_dialect_safe(expr, item, base_cols)
                        && expr_is_dialect_invariant(item, base_cols)
                })
        }
        _ => false,
    }
}

fn rollup_spec_is_dialect_invariant(
    spec: &RollupSpec,
    base_cols: &[SourceColumn],
    proj_dialect: SqlDialect,
) -> bool {
    if let Some(ref w_sql) = spec.where_sql {
        let Ok(we) = parse_expr_fragment(w_sql, proj_dialect) else {
            return false;
        };
        if !expr_is_dialect_invariant(&we, base_cols) {
            return false;
        }
    }
    for gk in &spec.group_keys {
        let Ok(ge) = parse_expr_fragment(&gk.expr_sql, proj_dialect) else {
            return false;
        };
        if !expr_is_dialect_invariant(&ge, base_cols) {
            return false;
        }
    }
    for agg in &spec.aggs {
        if let Some(ref arg_sql) = agg.arg_sql {
            let Ok(ae) = parse_expr_fragment(arg_sql, proj_dialect) else {
                return false;
            };
            if !expr_is_dialect_invariant(&ae, base_cols) {
                return false;
            }
        }
    }
    true
}

fn is_rollup_compatible_and_rewrite(
    q: &Query,
    base_name: &str,
    base_cols: &[SourceColumn],
    proj: &ProjectionRecord,
    dialect: SqlDialect,
) -> Option<String> {
    if proj.status != "ready" || proj.kind != "rollup" {
        return None;
    }
    let spec = proj.rollup_spec.as_ref()?;
    if proj.dialect != dialect && !rollup_spec_is_dialect_invariant(spec, base_cols, proj.dialect) {
        return None;
    }
    if q.with.is_some() || q.fetch.is_some() || !q.locks.is_empty() {
        return None;
    }
    let SetExpr::Select(sel) = q.body.as_ref() else {
        return None;
    };
    if sel.from.len() != 1 || !sel.from[0].joins.is_empty() {
        return None;
    }
    let TableFactor::Table {
        name, alias, args, ..
    } = &sel.from[0].relation
    else {
        return None;
    };
    if args.is_some() {
        return None;
    }
    let tbl_ident = name.0.last().and_then(|p| p.as_ident())?;
    if !tbl_ident.value.eq_ignore_ascii_case(base_name) {
        return None;
    }
    if matches!(sel.distinct, Some(Distinct::Distinct | Distinct::On(_)))
        || !sel.named_window.is_empty()
    {
        return None;
    }
    if sel.projection.iter().any(|item| {
        matches!(
            item,
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _)
        )
    }) {
        return None;
    }

    // Reject window functions and subqueries anywhere in Q.
    for item in &sel.projection {
        if let SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } = item {
            if contains_window_expr(e) || contains_subquery_expr(e) {
                return None;
            }
        } else {
            return None;
        }
    }
    if let Some(ref w) = sel.selection {
        if contains_window_expr(w) || contains_subquery_expr(w) {
            return None;
        }
    }
    if let Some(ref pw) = sel.prewhere {
        if contains_window_expr(pw) || contains_subquery_expr(pw) {
            return None;
        }
    }
    if let Some(ref h) = sel.having {
        if contains_window_expr(h) || contains_subquery_expr(h) {
            return None;
        }
    }
    if let Some(ref ob) = q.order_by {
        if let OrderByKind::Expressions(ref list) = ob.kind {
            for o in list {
                if contains_window_expr(&o.expr) || contains_subquery_expr(&o.expr) {
                    return None;
                }
            }
        }
    }

    let base_schema = schema::source_arrow_schema(base_cols).ok()?;
    let is_ch = dialect.is_clickhouse();
    let from_alias = alias.as_ref().map(|a| a.name.value.clone());

    // Validate qualifiers belong to this table.
    let check_quals = |e: &Expr| -> bool {
        let mut ok = true;
        visit_expr(e, &mut |node| {
            if !ok {
                return false;
            }
            if let Expr::CompoundIdentifier(parts) = node {
                if parts.len() != 2 {
                    ok = false;
                    return false;
                }
                let qn = &parts[0].value;
                let expected = from_alias.as_deref().unwrap_or(base_name);
                if !qn.eq_ignore_ascii_case(expected) && !qn.eq_ignore_ascii_case(base_name) {
                    ok = false;
                    return false;
                }
            }
            true
        });
        ok
    };

    let mut q_aliases: HashMap<String, Expr> = HashMap::new();
    for item in &sel.projection {
        if let SelectItem::ExprWithAlias { expr, alias } = item {
            q_aliases
                .entry(alias.value.to_ascii_lowercase())
                .or_insert_with(|| expr.clone());
        }
    }

    let subst_aliases_if_ch = |e: &mut Expr| {
        if is_ch {
            fn rec(
                expr: &mut Expr,
                q_aliases: &HashMap<String, Expr>,
                base_cols: &[SourceColumn],
                visited: &mut HashSet<String>,
            ) {
                crate::dialect::walk_expr_pre_mut(expr, &mut |node| {
                    if let Expr::Identifier(id) = node {
                        let k = id.value.to_ascii_lowercase();
                        if !base_cols
                            .iter()
                            .any(|c| c.name.eq_ignore_ascii_case(&id.value))
                            && !visited.contains(&k)
                        {
                            if let Some(repl) = q_aliases.get(&k) {
                                let mut expanded = repl.clone();
                                visited.insert(k.clone());
                                rec(&mut expanded, q_aliases, base_cols, visited);
                                visited.remove(&k);
                                *node = wrap_if_compound(expanded);
                                return false;
                            }
                        }
                    }
                    true
                });
            }
            let mut visited = HashSet::new();
            rec(e, &q_aliases, base_cols, &mut visited);
        }
    };

    // Parse P's grouping keys
    let mut p_gks: Vec<(CanonicalExpr, String)> = Vec::with_capacity(spec.group_keys.len());
    for gk in &spec.group_keys {
        let ge = parse_expr_fragment(&gk.expr_sql, proj.dialect).ok()?;
        let canon = norm_expr_for_dialect(&ge, Some(&base_schema), Some(is_ch));
        p_gks.push((canon, gk.col_name.clone()));
    }

    // Parse P's aggs
    struct ParsedPAgg<'a> {
        def: &'a RollupAggDef,
        arg_canon: Option<CanonicalExpr>,
    }
    let mut p_aggs: Vec<ParsedPAgg<'_>> = Vec::with_capacity(spec.aggs.len());
    for def in &spec.aggs {
        let arg_canon = match &def.arg_sql {
            Some(s) => {
                let ae = parse_expr_fragment(s, proj.dialect).ok()?;
                Some(norm_expr_for_dialect(&ae, Some(&base_schema), Some(is_ch)))
            }
            None => None,
        };
        p_aggs.push(ParsedPAgg { def, arg_canon });
    }

    // Parse Q's GROUP BY
    let (gb_exprs, gb_mods) = match &sel.group_by {
        GroupByExpr::Expressions(exprs, mods) => (exprs, mods),
        GroupByExpr::All(_) => return None,
    };
    let has_rollup_or_totals = !gb_mods.is_empty()
        || gb_exprs.iter().any(|e| {
            matches!(
                unwrap_nested(e),
                Expr::Rollup(_) | Expr::Cube(_) | Expr::GroupingSets(_)
            )
        });

    let resolve_gb_leaf = |raw: &Expr| -> Option<Expr> {
        match unwrap_nested(raw) {
            Expr::Value(v) => {
                if let SqlValue::Number(s, _) = &v.value {
                    let ord = s.parse::<usize>().ok()?;
                    if ord >= 1 && ord <= sel.projection.len() {
                        if let SelectItem::UnnamedExpr(e)
                        | SelectItem::ExprWithAlias { expr: e, .. } = &sel.projection[ord - 1]
                        {
                            return Some(e.clone());
                        }
                    }
                    return None;
                }
                Some(raw.clone())
            }
            Expr::Identifier(id)
                if !base_cols
                    .iter()
                    .any(|c| c.name.eq_ignore_ascii_case(&id.value)) =>
            {
                q_aliases.get(&id.value.to_ascii_lowercase()).cloned()
            }
            _ => Some(raw.clone()),
        }
    };

    let mut q_group_leaves: Vec<Expr> = Vec::new();
    for g in gb_exprs {
        match unwrap_nested(g) {
            Expr::Rollup(groups) | Expr::Cube(groups) => {
                for grp in groups {
                    for e in grp {
                        q_group_leaves.push(resolve_gb_leaf(e)?);
                    }
                }
            }
            Expr::GroupingSets(sets) => {
                for set in sets {
                    for e in set {
                        q_group_leaves.push(resolve_gb_leaf(e)?);
                    }
                }
            }
            _ => q_group_leaves.push(resolve_gb_leaf(g)?),
        }
    }

    let q_has_agg = sel.projection.iter().any(|item| match item {
        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
            contains_agg_expr(e)
        }
        _ => false,
    });

    // Reject ungrouped non-aggregate row-level SELECTs (both filtered and unfiltered,
    // since rollups collapse row multiplicity), and never rewrite unfiltered ungrouped
    // MetadataOnly queries.
    if q_group_leaves.is_empty()
        && sel.having.is_none()
        && !has_rollup_or_totals
        && (!q_has_agg || (sel.selection.is_none() && sel.prewhere.is_none()))
    {
        return None;
    }

    // Non-aggregate expression rewriter against P's grouping keys.
    let rewrite_non_agg = |expr: &Expr| -> Option<Expr> {
        if !check_quals(expr) {
            return None;
        }
        fn rec(
            e: &Expr,
            base_schema: &arrow::datatypes::Schema,
            is_ch: bool,
            p_gks: &[(CanonicalExpr, String)],
        ) -> Option<Expr> {
            let canon = norm_expr_for_dialect(e, Some(base_schema), Some(is_ch));
            if let Some((_, col_name)) = p_gks.iter().find(|(gc, _)| *gc == canon) {
                return Some(Expr::Identifier(Ident::new(col_name)));
            }
            match e {
                Expr::Identifier(_) | Expr::CompoundIdentifier(_) => None,
                Expr::Function(f) if crate::exec_v2::generic::agg::parse_agg(f).is_ok() => None,
                _ => {
                    let mut cloned = e.clone();
                    let children = crate::dialect::expr_children_mut(&mut cloned);
                    for ch in children {
                        *ch = rec(ch, base_schema, is_ch, p_gks)?;
                    }
                    Some(cloned)
                }
            }
        }
        rec(expr, &base_schema, is_ch, &p_gks)
    };

    // Check WHERE compatibility
    let mut q_where_raw: Vec<Expr> = Vec::new();
    if let Some(ref pw) = sel.prewhere {
        let mut pwc = pw.clone();
        subst_aliases_if_ch(&mut pwc);
        if !check_quals(&pwc) {
            return None;
        }
        let mut tmp = Vec::new();
        split_top_level_and(&pwc, &mut tmp);
        for c in tmp {
            q_where_raw.push(c.clone());
        }
    }
    if let Some(ref w) = sel.selection {
        let mut wc = w.clone();
        subst_aliases_if_ch(&mut wc);
        if !check_quals(&wc) {
            return None;
        }
        let mut tmp = Vec::new();
        split_top_level_and(&wc, &mut tmp);
        for c in tmp {
            q_where_raw.push(c.clone());
        }
    }

    let q_where_canons: Vec<CanonicalExpr> = q_where_raw
        .iter()
        .map(|c| norm_expr_for_dialect(c, Some(&base_schema), Some(is_ch)))
        .collect();
    let mut consumed = vec![false; q_where_raw.len()];

    if let Some(ref pw_sql) = spec.where_sql {
        let pw_expr = parse_expr_fragment(pw_sql, proj.dialect).ok()?;
        let mut p_conjs = Vec::new();
        split_top_level_and(&pw_expr, &mut p_conjs);
        for pc in p_conjs {
            let p_canon = norm_expr_for_dialect(pc, Some(&base_schema), Some(is_ch));
            let Some(pos) = q_where_canons
                .iter()
                .enumerate()
                .position(|(i, qc)| !consumed[i] && *qc == p_canon)
            else {
                return None;
            };
            consumed[pos] = true;
        }
    }

    let mut remaining_where: Vec<Expr> = Vec::new();
    for (i, c) in q_where_raw.iter().enumerate() {
        if !consumed[i] {
            if contains_agg_expr(c) {
                return None;
            }
            remaining_where.push(rewrite_non_agg(c)?);
        }
    }

    let wrap_count_empty = q_group_leaves.is_empty() || has_rollup_or_totals;

    // Aggregate expression rewriter
    let rewrite_agg_call = |func: &sqlparser::ast::Function| -> Option<Expr> {
        if func.filter.is_some() || func.over.is_some() || !func.within_group.is_empty() {
            return None;
        }
        let fname = func_name_lower(func);
        let FunctionArguments::List(arg_list) = &func.args else {
            return None;
        };
        if !arg_list.clauses.is_empty()
            || matches!(
                arg_list.duplicate_treatment,
                Some(DuplicateTreatment::Distinct)
            )
        {
            return None;
        }
        let arg_opt = if arg_list.args.is_empty() {
            None
        } else if arg_list.args.len() == 1 {
            Some(&arg_list.args[0])
        } else {
            return None;
        };

        let find_agg =
            |kind: RollupAggKind, arg_c: Option<&CanonicalExpr>| -> Option<&RollupAggDef> {
                p_aggs
                    .iter()
                    .find(|pa| pa.def.kind == kind && pa.arg_canon.as_ref() == arg_c)
                    .map(|pa| pa.def)
            };

        match fname.as_str() {
            "count" => match arg_opt {
                None | Some(FunctionArg::Unnamed(FunctionArgExpr::Wildcard)) => {
                    let def = find_agg(RollupAggKind::CountStar, None)?;
                    let sum_e = make_func(
                        "sum",
                        vec![Expr::Identifier(Ident::new(&def.storage_cols[0]))],
                        false,
                    );
                    Some(if wrap_count_empty {
                        make_coalesce_zero(sum_e)
                    } else {
                        sum_e
                    })
                }
                Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) => {
                    if is_null_literal(e) {
                        return None;
                    } else if matches!(unwrap_nested(e), Expr::Value(_)) {
                        let def = find_agg(RollupAggKind::CountStar, None)?;
                        let sum_e = make_func(
                            "sum",
                            vec![Expr::Identifier(Ident::new(&def.storage_cols[0]))],
                            false,
                        );
                        return Some(if wrap_count_empty {
                            make_coalesce_zero(sum_e)
                        } else {
                            sum_e
                        });
                    }
                    if !check_quals(e) {
                        return None;
                    }
                    let arg_c = norm_expr_for_dialect(e, Some(&base_schema), Some(is_ch));
                    let col_name =
                        if let Some(def) = find_agg(RollupAggKind::CountCol, Some(&arg_c)) {
                            &def.storage_cols[0]
                        } else if let Some(def) = find_agg(RollupAggKind::Avg, Some(&arg_c)) {
                            &def.storage_cols[1]
                        } else {
                            return None;
                        };
                    let sum_e =
                        make_func("sum", vec![Expr::Identifier(Ident::new(col_name))], false);
                    Some(if wrap_count_empty {
                        make_coalesce_zero(sum_e)
                    } else {
                        sum_e
                    })
                }
                _ => None,
            },
            "sum" => {
                let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) = arg_opt else {
                    return None;
                };
                if !check_quals(e) {
                    return None;
                }
                let arg_c = norm_expr_for_dialect(e, Some(&base_schema), Some(is_ch));
                let col_name = if let Some(def) = find_agg(RollupAggKind::Sum, Some(&arg_c)) {
                    &def.storage_cols[0]
                } else if let Some(def) = p_aggs.iter().find(|pa| {
                    pa.def.kind == RollupAggKind::Avg
                        && pa.def.arg_is_float
                        && pa.arg_canon.as_ref() == Some(&arg_c)
                }) {
                    &def.def.storage_cols[0]
                } else {
                    return None;
                };
                Some(make_func(
                    "sum",
                    vec![Expr::Identifier(Ident::new(col_name))],
                    false,
                ))
            }
            "min" | "max" => {
                let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) = arg_opt else {
                    return None;
                };
                if !check_quals(e) {
                    return None;
                }
                let arg_c = norm_expr_for_dialect(e, Some(&base_schema), Some(is_ch));
                let kind = if fname == "min" {
                    RollupAggKind::Min
                } else {
                    RollupAggKind::Max
                };
                let col_name = if let Some(def) = find_agg(kind, Some(&arg_c)) {
                    &def.storage_cols[0]
                } else if let Some((_, gk_col)) = p_gks.iter().find(|(gc, _)| *gc == arg_c) {
                    gk_col
                } else {
                    return None;
                };
                Some(make_func(
                    &fname,
                    vec![Expr::Identifier(Ident::new(col_name))],
                    false,
                ))
            }
            "avg" => {
                let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(e))) = arg_opt else {
                    return None;
                };
                if !check_quals(e) {
                    return None;
                }
                let arg_c = norm_expr_for_dialect(e, Some(&base_schema), Some(is_ch));
                let (sum_col, cnt_col) =
                    if let Some(def) = find_agg(RollupAggKind::Avg, Some(&arg_c)) {
                        (&def.storage_cols[0], &def.storage_cols[1])
                    } else if let (Some(s_def), Some(c_def)) = (
                        find_agg(RollupAggKind::Sum, Some(&arg_c)),
                        find_agg(RollupAggKind::CountCol, Some(&arg_c)),
                    ) {
                        (&s_def.storage_cols[0], &c_def.storage_cols[0])
                    } else {
                        return None;
                    };
                let num = make_cast_f64(make_func(
                    "sum",
                    vec![Expr::Identifier(Ident::new(sum_col))],
                    false,
                ));
                let den = make_nullif_zero(make_func(
                    "sum",
                    vec![Expr::Identifier(Ident::new(cnt_col))],
                    false,
                ));
                Some(Expr::Nested(Box::new(Expr::BinaryOp {
                    left: Box::new(num),
                    op: BinaryOperator::Divide,
                    right: Box::new(den),
                })))
            }
            _ => None,
        }
    };

    let rewrite_any_expr = |expr: &Expr| -> Option<Expr> {
        if !check_quals(expr) {
            return None;
        }
        fn rec(
            e: &Expr,
            base_schema: &arrow::datatypes::Schema,
            is_ch: bool,
            p_gks: &[(CanonicalExpr, String)],
            rewrite_agg: &dyn Fn(&sqlparser::ast::Function) -> Option<Expr>,
            rewrite_non_agg: &dyn Fn(&Expr) -> Option<Expr>,
        ) -> Option<Expr> {
            if let Expr::Function(f) = e {
                if crate::exec_v2::generic::agg::parse_agg(f).is_ok() {
                    return rewrite_agg(f);
                }
            }
            if !contains_agg_expr(e) {
                return rewrite_non_agg(e);
            }
            let mut cloned = e.clone();
            let children = crate::dialect::expr_children_mut(&mut cloned);
            for ch in children {
                *ch = rec(ch, base_schema, is_ch, p_gks, rewrite_agg, rewrite_non_agg)?;
            }
            Some(cloned)
        }
        rec(
            expr,
            &base_schema,
            is_ch,
            &p_gks,
            &rewrite_agg_call,
            &rewrite_non_agg,
        )
    };

    // Rewrite GROUP BY
    let mut new_gb_exprs = Vec::with_capacity(gb_exprs.len());
    for g in gb_exprs {
        let rewritten_g = match unwrap_nested(g) {
            Expr::Rollup(groups) => {
                let mut new_groups = Vec::with_capacity(groups.len());
                for grp in groups {
                    let mut ng = Vec::with_capacity(grp.len());
                    for e in grp {
                        let leaf = resolve_gb_leaf(e)?;
                        ng.push(rewrite_non_agg(&leaf)?);
                    }
                    new_groups.push(ng);
                }
                Expr::Rollup(new_groups)
            }
            Expr::Cube(groups) => {
                let mut new_groups = Vec::with_capacity(groups.len());
                for grp in groups {
                    let mut ng = Vec::with_capacity(grp.len());
                    for e in grp {
                        let leaf = resolve_gb_leaf(e)?;
                        ng.push(rewrite_non_agg(&leaf)?);
                    }
                    new_groups.push(ng);
                }
                Expr::Cube(new_groups)
            }
            Expr::GroupingSets(sets) => {
                let mut new_sets = Vec::with_capacity(sets.len());
                for set in sets {
                    let mut ns = Vec::with_capacity(set.len());
                    for e in set {
                        let leaf = resolve_gb_leaf(e)?;
                        ns.push(rewrite_non_agg(&leaf)?);
                    }
                    new_sets.push(ns);
                }
                Expr::GroupingSets(new_sets)
            }
            _ => {
                let leaf = resolve_gb_leaf(g)?;
                rewrite_non_agg(&leaf)?
            }
        };
        new_gb_exprs.push(rewritten_g);
    }

    // Rewrite SELECT list (preserving exact output column names for UnnamedExpr!).
    let mut new_proj_items = Vec::with_capacity(sel.projection.len());
    let mut explicit_aliases: BTreeSet<String> = BTreeSet::new();
    for item in &sel.projection {
        match item {
            SelectItem::UnnamedExpr(e) => {
                let rewritten = rewrite_any_expr(e)?;
                let orig_name = default_col_name(e);
                let unchanged_ident = matches!(
                    (&rewritten, unwrap_nested(e)),
                    (Expr::Identifier(ra), Expr::Identifier(oa))
                        if ra.value.eq_ignore_ascii_case(&oa.value)
                );
                if unchanged_ident {
                    new_proj_items.push(SelectItem::UnnamedExpr(rewritten));
                } else {
                    new_proj_items.push(SelectItem::ExprWithAlias {
                        expr: rewritten,
                        alias: Ident::with_quote('"', orig_name),
                    });
                }
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                explicit_aliases.insert(alias.value.to_ascii_lowercase());
                let rewritten = rewrite_any_expr(expr)?;
                new_proj_items.push(SelectItem::ExprWithAlias {
                    expr: rewritten,
                    alias: alias.clone(),
                });
            }
            _ => return None,
        }
    }

    // Rewrite HAVING
    let new_having = match &sel.having {
        Some(h) => {
            let mut hc = h.clone();
            subst_aliases_if_ch(&mut hc);
            Some(rewrite_any_expr(&hc)?)
        }
        None => None,
    };

    // Rewrite ORDER BY
    let mut new_q = q.clone();
    if let Some(ref mut ob) = new_q.order_by {
        if let OrderByKind::Expressions(ref mut list) = ob.kind {
            for o in list.iter_mut() {
                let is_pos = matches!(
                    unwrap_nested(&o.expr),
                    Expr::Value(v) if matches!(v.value, SqlValue::Number(_, _))
                );
                if is_pos {
                    continue;
                }
                if let Expr::Identifier(id) = unwrap_nested(&o.expr) {
                    if explicit_aliases.contains(&id.value.to_ascii_lowercase()) {
                        continue;
                    }
                }
                o.expr = rewrite_any_expr(&o.expr)?;
            }
        }
    }

    if let SetExpr::Select(ref mut new_sel) = *new_q.body {
        new_sel.projection = new_proj_items;
        new_sel.prewhere = None;
        new_sel.selection = combine_and_exprs(remaining_where);
        new_sel.group_by = GroupByExpr::Expressions(new_gb_exprs, gb_mods.clone());
        new_sel.having = new_having;
    }
    crate::dialect::walk_query_exprs_mut(&mut new_q, &mut parenthesize_compound_children);

    Some(new_q.to_string())
}

fn parse_expr_fragment(expr_sql: &str, dialect: SqlDialect) -> Result<Expr> {
    let q = parse_query(&format!("SELECT {expr_sql}"), dialect).map_err(|e| e.to_string())?;
    let SetExpr::Select(sel) = q.body.as_ref() else {
        return Err("expected SELECT fragment".into());
    };
    let Some(SelectItem::UnnamedExpr(e)) = sel.projection.first() else {
        return Err("expected UnnamedExpr fragment".into());
    };
    Ok(e.clone())
}

pub(crate) fn sort_key_match_score(
    sort_keys: &[String],
    cols: &[SourceColumn],
    pred: Option<&NativePred>,
    order_by_cols: &[String],
) -> usize {
    if sort_keys.is_empty() {
        return 0;
    }
    let mut eq_cols: HashSet<usize> = HashSet::new();
    let mut range_cols: HashSet<usize> = HashSet::new();
    if let Some(p) = pred {
        fn collect_top_and(p: &NativePred, eqs: &mut HashSet<usize>, rngs: &mut HashSet<usize>) {
            match p {
                NativePred::And(l, r) => {
                    collect_top_and(l, eqs, rngs);
                    collect_top_and(r, eqs, rngs);
                }
                NativePred::Cmp { col, op, .. } => match op {
                    CmpOp::Eq => {
                        eqs.insert(*col);
                    }
                    CmpOp::Lt | CmpOp::LtEq | CmpOp::Gt | CmpOp::GtEq => {
                        rngs.insert(*col);
                    }
                    CmpOp::Neq => {}
                },
                NativePred::InList {
                    col,
                    negated: false,
                    ..
                } => {
                    eqs.insert(*col);
                }
                NativePred::Between {
                    col,
                    negated: false,
                    ..
                } => {
                    rngs.insert(*col);
                }
                NativePred::Like {
                    col,
                    pattern: crate::exec_v2::plan::LikePattern::Prefix(_),
                    negated: false,
                    ..
                } => {
                    rngs.insert(*col);
                }
                _ => {}
            }
        }
        collect_top_and(p, &mut eq_cols, &mut range_cols);
    }

    let mut score = 0usize;
    for sk in sort_keys {
        let Some(col_idx) = cols.iter().position(|c| c.name.eq_ignore_ascii_case(sk)) else {
            break;
        };
        if eq_cols.contains(&col_idx) {
            score += 100;
        } else if range_cols.contains(&col_idx) {
            score += 50;
            break;
        } else {
            break;
        }
    }
    if !order_by_cols.is_empty()
        && sort_keys
            .first()
            .is_some_and(|k| k.eq_ignore_ascii_case(&order_by_cols[0]))
    {
        score += 10;
    }
    score
}

fn collect_referenced_cols_in_query(
    q: &Query,
    base_name: &str,
    base_cols: &[SourceColumn],
    from_alias: Option<&str>,
) -> Option<(bool, BTreeSet<String>)> {
    let SetExpr::Select(sel) = q.body.as_ref() else {
        return None;
    };
    let mut has_wildcard = false;
    let mut cols = BTreeSet::new();
    let mut ok = true;

    let mut collect_expr = |e: &Expr| {
        visit_expr(e, &mut |node| {
            if !ok {
                return false;
            }
            if !expr_queries(node).is_empty() {
                ok = false;
                return false;
            }
            match node {
                Expr::CompoundIdentifier(parts) => {
                    if parts.len() != 2 {
                        ok = false;
                        return false;
                    }
                    let qn = &parts[0].value;
                    let expected = from_alias.unwrap_or(base_name);
                    if !qn.eq_ignore_ascii_case(expected) && !qn.eq_ignore_ascii_case(base_name) {
                        ok = false;
                        return false;
                    }
                    if let Some(bc) = base_cols
                        .iter()
                        .find(|c| c.name.eq_ignore_ascii_case(&parts[1].value))
                    {
                        cols.insert(bc.name.to_ascii_lowercase());
                    }
                    false
                }
                Expr::Identifier(id) => {
                    if let Some(bc) = base_cols
                        .iter()
                        .find(|c| c.name.eq_ignore_ascii_case(&id.value))
                    {
                        cols.insert(bc.name.to_ascii_lowercase());
                    }
                    false
                }
                _ => true,
            }
        });
    };

    for item in &sel.projection {
        match item {
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => {
                has_wildcard = true;
            }
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                collect_expr(e);
            }
            _ => return None,
        }
    }
    if let Some(ref pw) = sel.prewhere {
        collect_expr(pw);
    }
    if let Some(ref w) = sel.selection {
        collect_expr(w);
    }
    if let GroupByExpr::Expressions(ref exprs, _) = sel.group_by {
        for e in exprs {
            collect_expr(e);
        }
    }
    if let Some(ref h) = sel.having {
        collect_expr(h);
    }
    if let Some(ref ob) = q.order_by {
        if let OrderByKind::Expressions(ref list) = ob.kind {
            for o in list {
                collect_expr(&o.expr);
            }
        }
    }
    ok.then_some((has_wildcard, cols))
}

fn sorted_projection_where_matches(
    proj_where_sql: Option<&str>,
    proj_dialect: SqlDialect,
    query_dialect: SqlDialect,
    sel: &sqlparser::ast::Select,
    base_cols: &[SourceColumn],
    base_schema: &arrow::datatypes::Schema,
) -> bool {
    let Some(pw_sql) = proj_where_sql else {
        return true;
    };
    let Ok(pw_expr) = parse_expr_fragment(pw_sql, proj_dialect) else {
        return false;
    };
    if proj_dialect != query_dialect && !expr_is_dialect_invariant(&pw_expr, base_cols) {
        return false;
    }
    let is_ch = query_dialect.is_clickhouse();
    let mut p_conjs = Vec::new();
    split_top_level_and(&pw_expr, &mut p_conjs);

    let mut q_conjs = Vec::new();
    if let Some(ref pw) = sel.prewhere {
        split_top_level_and(pw, &mut q_conjs);
    }
    if let Some(ref w) = sel.selection {
        split_top_level_and(w, &mut q_conjs);
    }
    let q_canons: Vec<CanonicalExpr> = q_conjs
        .iter()
        .map(|c| norm_expr_for_dialect(c, Some(base_schema), Some(is_ch)))
        .collect();
    p_conjs.iter().all(|pc| {
        let p_c = norm_expr_for_dialect(pc, Some(base_schema), Some(is_ch));
        q_canons.contains(&p_c)
    })
}

fn apply_projection_to_resolved(tbl: &mut ResolvedV2Table, proj: &ProjectionRecord) {
    tbl.pg_oids = proj.columns.iter().map(|c| c.type_oid).collect();
    tbl.columns = proj.columns.clone();
    tbl.partition_by = None;
    tbl.rel_paths = proj.parts.iter().map(|p| p.rel_path.clone()).collect();
    tbl.parts = proj
        .parts
        .iter()
        .map(|p| PartMetaEntry {
            part_id: p.part_id,
            rel_path: p.rel_path.clone(),
            partition_key: crate::partition::PartitionKey::non_null(String::new()),
            granule_count: p.granule_count.max(0) as usize,
            row_count: p.row_count,
        })
        .collect();
    tbl.pruned_parts = 0;
    tbl.pruned_granules = 0;
    tbl.override_meta = Some((proj.row_count.max(0) as u64, proj.sort_keys.clone()));
    tbl.projection_used = Some(proj.name.clone());
}

/// Try rewriting a single-table query to a matching ready rollup projection.
/// Returns `Some(rewritten_sql)` if rewritten (and mutates `resolved[0]` in place).
pub(crate) fn maybe_rewrite_rollup_projection(
    sql: &str,
    dialect: SqlDialect,
    resolved: &mut [ResolvedV2Table],
) -> Option<String> {
    if resolved.len() != 1 {
        return None;
    }
    let projs = load_projections_for_table(resolved[0].id, true, true).ok()?;
    if !projs
        .iter()
        .any(|p| p.kind == "rollup" && p.status == "ready")
    {
        return None;
    }
    let q = parse_query(sql, dialect).ok()?;
    let base_name = resolved[0].name.clone();
    let base_cols = resolved[0].columns.clone();

    // Prefer projections with fewer rows/granules.
    let mut candidates: Vec<&ProjectionRecord> = projs
        .iter()
        .filter(|p| p.kind == "rollup" && p.status == "ready")
        .collect();
    candidates.sort_by_key(|p| (p.row_count, p.parts.len(), p.id));

    for proj in candidates {
        if let Some(rewritten) =
            is_rollup_compatible_and_rewrite(&q, &base_name, &base_cols, proj, dialect)
        {
            apply_projection_to_resolved(&mut resolved[0], proj);
            return Some(rewritten);
        }
    }
    None
}

/// After partition pruning on the base table, check whether a ready sorted projection
/// gives strictly better sort-key prefix pruning (or filtered row reduction).
pub(crate) fn maybe_select_sorted_projection(
    sql: &str,
    dialect: SqlDialect,
    tbl: &mut ResolvedV2Table,
) {
    if tbl.projection_used.is_some() {
        return;
    }
    let Ok(projs) = load_projections_for_table(tbl.id, true, true) else {
        return;
    };
    let sorted_projs: Vec<&ProjectionRecord> = projs
        .iter()
        .filter(|p| p.kind == "sorted" && p.status == "ready")
        .collect();
    if sorted_projs.is_empty() {
        return;
    }
    let Ok(q) = parse_query(sql, dialect) else {
        return;
    };
    if q.with.is_some() || q.fetch.is_some() || !q.locks.is_empty() {
        return;
    }
    let SetExpr::Select(sel) = q.body.as_ref() else {
        return;
    };
    if sel.from.len() != 1 || !sel.from[0].joins.is_empty() {
        return;
    }
    let TableFactor::Table {
        name, alias, args, ..
    } = &sel.from[0].relation
    else {
        return;
    };
    if args.is_some() {
        return;
    }
    let Some(t_ident) = name.0.last().and_then(|p| p.as_ident()) else {
        return;
    };
    if !t_ident.value.eq_ignore_ascii_case(&tbl.name) {
        return;
    }
    let from_alias = alias.as_ref().map(|a| a.name.value.as_str());
    let Some((has_wildcard, ref_cols)) =
        collect_referenced_cols_in_query(&q, &tbl.name, &tbl.columns, from_alias)
    else {
        return;
    };

    let Ok(base_schema) = schema::source_arrow_schema(&tbl.columns) else {
        return;
    };
    let Ok(base_col_types) = base_schema
        .fields()
        .iter()
        .map(|f| ColType::from_arrow(f.data_type()))
        .collect::<std::result::Result<Vec<_>, _>>()
    else {
        return;
    };
    let base_pred = combine_and_exprs({
        let mut v = Vec::new();
        if let Some(ref pw) = sel.prewhere {
            v.push(pw.clone());
        }
        if let Some(ref w) = sel.selection {
            v.push(w.clone());
        }
        v
    })
    .and_then(|e| extract_prunable_filter(&e, &base_schema, &base_col_types, &tbl.pg_oids));

    let base_sort_keys: Vec<String> = Spi::connect(|client| -> Result<Vec<String>> {
        let mut rows = client.select(
            "SELECT sort_keys FROM lamina.tables WHERE id = $1",
            None,
            &[tbl.id.into()],
        )?;
        Ok(rows
            .next()
            .and_then(|r| r.get::<Vec<String>>(1).ok().flatten())
            .unwrap_or_default())
    })
    .unwrap_or_default();

    let mut order_by_cols = Vec::new();
    if let Some(ref ob) = q.order_by {
        if let OrderByKind::Expressions(ref list) = ob.kind {
            for o in list {
                match unwrap_nested(&o.expr) {
                    Expr::Identifier(id) => order_by_cols.push(id.value.clone()),
                    Expr::CompoundIdentifier(parts) => {
                        if let Some(last) = parts.last() {
                            order_by_cols.push(last.value.clone());
                        }
                    }
                    _ => break,
                }
            }
        }
    }

    let base_score = sort_key_match_score(
        &base_sort_keys,
        &tbl.columns,
        base_pred.as_ref(),
        &order_by_cols,
    );
    let base_surviving_granules: usize = tbl.parts.iter().map(|p| p.granule_count).sum();

    let mut best: Option<(usize, &ProjectionRecord)> = None;
    for proj in sorted_projs {
        if has_wildcard {
            // Wildcard requires exact same column list and order.
            let same_cols = proj.columns.len() == tbl.columns.len()
                && proj
                    .columns
                    .iter()
                    .zip(tbl.columns.iter())
                    .all(|(a, b)| a.name.eq_ignore_ascii_case(&b.name));
            if !same_cols {
                continue;
            }
        } else if !ref_cols
            .iter()
            .all(|rc| proj.columns.iter().any(|c| c.name.eq_ignore_ascii_case(rc)))
        {
            continue;
        }

        let proj_where = extract_sorted_where_sql(&proj.query_sql, &tbl.columns, proj.dialect);
        if !sorted_projection_where_matches(
            proj_where.as_deref(),
            proj.dialect,
            dialect,
            sel,
            &tbl.columns,
            &base_schema,
        ) {
            continue;
        }

        // Re-extract NativePred against proj's column ordinals
        let Ok(proj_schema) = schema::source_arrow_schema(&proj.columns) else {
            continue;
        };
        let Ok(proj_col_types) = proj_schema
            .fields()
            .iter()
            .map(|f| ColType::from_arrow(f.data_type()))
            .collect::<std::result::Result<Vec<_>, _>>()
        else {
            continue;
        };
        let proj_oids: Vec<u32> = proj.columns.iter().map(|c| c.type_oid).collect();
        let proj_pred = combine_and_exprs({
            let mut v = Vec::new();
            if let Some(ref pw) = sel.prewhere {
                v.push(pw.clone());
            }
            if let Some(ref w) = sel.selection {
                v.push(w.clone());
            }
            v
        })
        .and_then(|e| extract_prunable_filter(&e, &proj_schema, &proj_col_types, &proj_oids));

        let p_score = sort_key_match_score(
            &proj.sort_keys,
            &proj.columns,
            proj_pred.as_ref(),
            &order_by_cols,
        );
        let has_strict_filter = proj_where.is_some();
        let better = has_strict_filter
            || (p_score > base_score && (tbl.pruned_parts == 0 || base_surviving_granules > 1));
        if better {
            let total_score = p_score + usize::from(has_strict_filter) * 1000;
            if best.is_none_or(|(bs, _)| total_score > bs) {
                best = Some((total_score, proj));
            }
        }
    }

    if let Some((_, winner)) = best {
        apply_projection_to_resolved(tbl, winner);
    }
}

/// FDW sorted projection selection (`where_sql.is_none()`, covers all `needed_col_names`).
pub(crate) fn maybe_select_sorted_projection_for_fdw(
    tbl: &mut ResolvedV2Table,
    needed_col_names: &BTreeSet<String>,
    base_pred: Option<&NativePred>,
    base_sort_keys: &[String],
) -> bool {
    let Ok(projs) = load_projections_for_table(tbl.id, true, true) else {
        return false;
    };
    let sorted_projs: Vec<&ProjectionRecord> = projs
        .iter()
        .filter(|p| p.kind == "sorted" && p.status == "ready")
        .collect();
    if sorted_projs.is_empty() {
        return false;
    }

    let base_score = sort_key_match_score(base_sort_keys, &tbl.columns, base_pred, &[]);
    let base_surviving_granules: usize = tbl.parts.iter().map(|p| p.granule_count).sum();

    let remap_pred = |p: &NativePred, proj_cols: &[SourceColumn]| -> Option<NativePred> {
        fn rec(
            node: &NativePred,
            base_cols: &[SourceColumn],
            proj_cols: &[SourceColumn],
        ) -> Option<NativePred> {
            let map_col = |c: usize| -> Option<usize> {
                let name = &base_cols.get(c)?.name;
                proj_cols
                    .iter()
                    .position(|pc| pc.name.eq_ignore_ascii_case(name))
            };
            Some(match node {
                NativePred::Unknown => NativePred::Unknown,
                NativePred::And(l, r) => NativePred::And(
                    Box::new(rec(l, base_cols, proj_cols)?),
                    Box::new(rec(r, base_cols, proj_cols)?),
                ),
                NativePred::Or(l, r) => NativePred::Or(
                    Box::new(rec(l, base_cols, proj_cols)?),
                    Box::new(rec(r, base_cols, proj_cols)?),
                ),
                NativePred::Not(inner) => {
                    NativePred::Not(Box::new(rec(inner, base_cols, proj_cols)?))
                }
                NativePred::Cmp { col, op, val } => NativePred::Cmp {
                    col: map_col(*col)?,
                    op: *op,
                    val: val.clone(),
                },
                NativePred::Between {
                    col,
                    lo,
                    hi,
                    negated,
                } => NativePred::Between {
                    col: map_col(*col)?,
                    lo: lo.clone(),
                    hi: hi.clone(),
                    negated: *negated,
                },
                NativePred::InList {
                    col,
                    vals,
                    negated,
                    has_null,
                } => NativePred::InList {
                    col: map_col(*col)?,
                    vals: vals.clone(),
                    negated: *negated,
                    has_null: *has_null,
                },
                NativePred::IsNull { col, negated } => NativePred::IsNull {
                    col: map_col(*col)?,
                    negated: *negated,
                },
                NativePred::Like {
                    col,
                    pattern,
                    negated,
                    dict_masks,
                } => NativePred::Like {
                    col: map_col(*col)?,
                    pattern: pattern.clone(),
                    negated: *negated,
                    dict_masks: dict_masks.clone(),
                },
            })
        }
        rec(p, &tbl.columns, proj_cols)
    };

    let mut best: Option<(usize, &ProjectionRecord)> = None;
    for proj in sorted_projs {
        if extract_sorted_where_sql(&proj.query_sql, &tbl.columns, proj.dialect).is_some() {
            continue;
        }
        if !needed_col_names
            .iter()
            .all(|nc| proj.columns.iter().any(|c| c.name.eq_ignore_ascii_case(nc)))
        {
            continue;
        }
        let remapped_pred = base_pred.and_then(|p| remap_pred(p, &proj.columns));
        let p_score =
            sort_key_match_score(&proj.sort_keys, &proj.columns, remapped_pred.as_ref(), &[]);
        if p_score > base_score && (tbl.pruned_parts == 0 || base_surviving_granules > 1) {
            if best.is_none_or(|(bs, _)| p_score > bs) {
                best = Some((p_score, proj));
            }
        }
    }

    if let Some((_, winner)) = best {
        apply_projection_to_resolved(tbl, winner);
        true
    } else {
        false
    }
}

// ---------------------------------------------------------------------------------------
// Unit Tests
// ---------------------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_base_cols() -> Vec<SourceColumn> {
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
                name: "month_key".into(),
                type_oid: 25,
                arrow_type: "Utf8".into(),
                attnum: Some(3),
                atttypmod: None,
            },
            SourceColumn {
                name: "service".into(),
                type_oid: 25,
                arrow_type: "Utf8".into(),
                attnum: Some(4),
                atttypmod: None,
            },
            SourceColumn {
                name: "status_code".into(),
                type_oid: 23,
                arrow_type: "Int32".into(),
                attnum: Some(5),
                atttypmod: None,
            },
            SourceColumn {
                name: "latency_ms".into(),
                type_oid: 701,
                arrow_type: "Float64".into(),
                attnum: Some(6),
                atttypmod: None,
            },
        ]
    }

    fn make_rollup_proj_with_dialect(
        cols: &[SourceColumn],
        query_sql: &str,
        dialect: SqlDialect,
    ) -> ProjectionRecord {
        let parsed = analyze_projection_definition("events", cols, query_sql, None, dialect)
            .expect("valid rollup definition");
        let ParsedProjectionDef::Rollup {
            spec,
            proj_schema,
            sort_keys,
        } = parsed
        else {
            panic!("expected rollup");
        };
        ProjectionRecord {
            id: 1,
            table_id: 10,
            name: "rollup_svc_mo".into(),
            kind: "rollup".into(),
            query_sql: query_sql.into(),
            sort_keys,
            row_count: 24,
            status: "ready".into(),
            next_part_id: 1,
            columns: proj_schema,
            rollup_spec: Some(spec),
            dialect,
            parts: Vec::new(),
        }
    }

    fn make_rollup_proj(cols: &[SourceColumn], query_sql: &str) -> ProjectionRecord {
        make_rollup_proj_with_dialect(cols, query_sql, SqlDialect::Postgres)
    }

    #[test]
    fn rollup_definition_validation_rejects_bad_sql() {
        let cols = sample_base_cols();
        assert!(analyze_projection_definition(
            "events",
            &cols,
            "SELECT no_col, count(*) FROM events GROUP BY no_col",
            None,
            SqlDialect::Postgres
        )
        .is_err());
        assert!(analyze_projection_definition(
            "events",
            &cols,
            "SELECT service, count(*) FROM other_tbl GROUP BY service",
            None,
            SqlDialect::Postgres
        )
        .is_err());
        assert!(analyze_projection_definition(
            "events",
            &cols,
            "SELECT a.service, count(*) FROM events a JOIN dim b ON a.id = b.id GROUP BY a.service",
            None,
            SqlDialect::Postgres
        )
        .is_err());
        assert!(analyze_projection_definition(
            "events",
            &cols,
            "SELECT id, service FROM events",
            Some(&["missing_col".to_string()]),
            SqlDialect::Postgres
        )
        .is_err());
    }

    #[test]
    fn rollup_rewrite_exact_coarser_where_and_avg() {
        let cols = sample_base_cols();
        let proj = make_rollup_proj(
            &cols,
            "SELECT service, month_key, count(*) AS cnt, count(latency_ms) AS c_lat, sum(latency_ms) AS s_lat, min(latency_ms) AS mn, max(latency_ms) AS mx FROM events GROUP BY service, month_key",
        );

        // 1. Exact GROUP BY with UnnamedExpr output name preservation
        let q1 = parse_query(
            "SELECT service, month_key, count(*), sum(latency_ms) FROM events GROUP BY service, month_key ORDER BY service, month_key",
            SqlDialect::Postgres,
        )
        .unwrap();
        let rw1 =
            is_rollup_compatible_and_rewrite(&q1, "events", &cols, &proj, SqlDialect::Postgres)
                .expect("exact rollup match");
        assert!(rw1.contains("sum(cnt) AS \"count(*)\""), "{rw1}");
        assert!(rw1.contains("sum(s_lat) AS \"sum(latency_ms)\""), "{rw1}");

        // 2. Coarser GROUP BY + WHERE on grouping key + avg() from sum/count
        let q2 = parse_query(
            "SELECT service, avg(latency_ms) AS avg_lat FROM events WHERE month_key = '2024-01' GROUP BY 1 HAVING sum(latency_ms) > 10",
            SqlDialect::Postgres,
        )
        .unwrap();
        let rw2 =
            is_rollup_compatible_and_rewrite(&q2, "events", &cols, &proj, SqlDialect::Postgres)
                .expect("coarser rollup with avg");
        assert!(
            rw2.contains("CAST(sum(s_lat) AS DOUBLE PRECISION) / nullif(sum(c_lat), 0)"),
            "{rw2}"
        );
        assert!(rw2.contains("HAVING sum(s_lat) > 10"), "{rw2}");

        // 3. ROLLUP uses COALESCE(sum(cnt), 0)
        let q3 = parse_query(
            "SELECT service, count(*) AS cnt FROM events GROUP BY ROLLUP(service)",
            SqlDialect::Postgres,
        )
        .unwrap();
        let rw3 =
            is_rollup_compatible_and_rewrite(&q3, "events", &cols, &proj, SqlDialect::Postgres)
                .expect("ROLLUP match");
        assert!(rw3.contains("coalesce(sum(cnt), 0)"), "{rw3}");

        // 4. Reject unprojected columns (status_code, event_date), DISTINCT, WINDOW, MetadataOnly,
        //    and ungrouped non-aggregate row-level SELECTs (both unfiltered and filtered).
        for rejected in [
            "SELECT service, count(*) FROM events WHERE status_code = 500 GROUP BY service",
            "SELECT service, status_code, count(*) FROM events GROUP BY service, status_code",
            "SELECT service, count(*) FROM events WHERE event_date >= DATE '2024-02-01' GROUP BY service",
            "SELECT DISTINCT service FROM events GROUP BY service",
            "SELECT service, row_number() OVER (ORDER BY service) FROM events GROUP BY service",
            "SELECT count(*), sum(latency_ms) FROM events",
            "SELECT service FROM events",
            "SELECT service FROM events WHERE service = 'api'",
            "SELECT 1 FROM events WHERE month_key = '2024-01'",
        ] {
            let qr = parse_query(rejected, SqlDialect::Postgres).unwrap();
            assert!(
                is_rollup_compatible_and_rewrite(&qr, "events", &cols, &proj, SqlDialect::Postgres)
                    .is_none(),
                "should not rewrite: {rejected}"
            );
        }

        // ClickHouse PREWHERE row-level SELECT without aggregates must also be rejected.
        let ch_row_level = parse_query(
            "SELECT service FROM events PREWHERE service = 'api'",
            SqlDialect::ClickHouse,
        )
        .unwrap();
        assert!(is_rollup_compatible_and_rewrite(
            &ch_row_level,
            "events",
            &cols,
            &proj,
            SqlDialect::ClickHouse
        )
        .is_none());

        // Filtered ungrouped aggregate queries (including compound aggregate expressions) are still accepted.
        for accepted_sql in [
            "SELECT count(*), sum(latency_ms) FROM events WHERE service = 'api'",
            "SELECT sum(latency_ms) + 1 AS s1, COALESCE(count(*), 0) AS c1 FROM events WHERE service = 'api'",
        ] {
            let qa = parse_query(accepted_sql, SqlDialect::Postgres).unwrap();
            let rwa =
                is_rollup_compatible_and_rewrite(&qa, "events", &cols, &proj, SqlDialect::Postgres)
                    .unwrap_or_else(|| {
                        panic!("filtered ungrouped aggregate should rewrite: {accepted_sql}")
                    });
            assert!(rwa.contains("WHERE service = 'api'"), "{rwa}");
            assert!(rwa.contains("sum(s_lat)"), "{rwa}");
        }
    }

    #[test]
    fn rollup_min_max_preserves_bpchar_oid_and_typmod() {
        let mut cols = sample_base_cols();
        cols.push(SourceColumn {
            name: "code".into(),
            type_oid: 1042,
            arrow_type: "Utf8".into(),
            attnum: Some(7),
            atttypmod: Some(8),
        });
        let proj = make_rollup_proj(
            &cols,
            "SELECT service, min(code) AS min_code, max(code) AS max_code, count(*) AS cnt FROM events GROUP BY service",
        );
        let min_col = proj
            .columns
            .iter()
            .find(|c| c.name == "min_code")
            .expect("min_code column");
        let max_col = proj
            .columns
            .iter()
            .find(|c| c.name == "max_code")
            .expect("max_code column");
        assert_eq!(min_col.type_oid, 1042);
        assert_eq!(min_col.atttypmod, Some(8));
        assert_eq!(max_col.type_oid, 1042);
        assert_eq!(max_col.atttypmod, Some(8));

        // Verify RollupMergeMap uses bpchar trailing-space-insensitive min/max comparison.
        let spec = proj.rollup_spec.as_ref().unwrap();
        let mut merger = RollupMergeMap::new(&proj.columns, spec).unwrap();
        let arrow_schema = schema::source_arrow_schema(&proj.columns).unwrap();
        let b1 = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![Some("api")])),
                Arc::new(StringArray::from(vec![Some("ab  ")])),
                Arc::new(StringArray::from(vec![Some("xy")])),
                Arc::new(Int64Array::from(vec![1])),
            ],
        )
        .unwrap();
        let b2 = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(StringArray::from(vec![Some("api")])),
                Arc::new(StringArray::from(vec![Some("ab")])),
                Arc::new(StringArray::from(vec![Some("xy  ")])),
                Arc::new(Int64Array::from(vec![1])),
            ],
        )
        .unwrap();
        merger.ingest_batch(&b1).unwrap();
        merger.ingest_batch(&b2).unwrap();
        let gk = GroupKey {
            vals: vec![RollupVal::Utf8("api".into())],
            is_bpchar: Arc::new(vec![false]),
        };
        let accs = &merger.groups[&gk];
        assert!(
            matches!(accs[0], RollupAcc::Min(Some(RollupVal::Utf8(ref s)), _, true) if s == "ab  ")
        );
        assert!(
            matches!(accs[1], RollupAcc::Max(Some(RollupVal::Utf8(ref s)), _, true) if s == "xy")
        );
    }

    #[test]
    fn rollup_avg_requires_count_col_and_matching_where() {
        let cols = sample_base_cols();
        // Projection without count(latency_ms) cannot serve avg(latency_ms) on nullable column
        let proj_no_cnt_col = make_rollup_proj(
            &cols,
            "SELECT service, count(*) AS cnt, sum(latency_ms) AS s_lat FROM events GROUP BY service",
        );
        let q_avg = parse_query(
            "SELECT service, avg(latency_ms) FROM events GROUP BY service",
            SqlDialect::Postgres,
        )
        .unwrap();
        assert!(is_rollup_compatible_and_rewrite(
            &q_avg,
            "events",
            &cols,
            &proj_no_cnt_col,
            SqlDialect::Postgres
        )
        .is_none());

        // Filtered rollup requires matching WHERE conjunct in query
        let proj_filtered = make_rollup_proj(
            &cols,
            "SELECT service, count(*) AS cnt FROM events WHERE status_code = 200 GROUP BY service",
        );
        let q_match = parse_query(
            "SELECT service, count(*) AS cnt FROM events WHERE status_code = 200 AND service = 'api' GROUP BY service",
            SqlDialect::Postgres,
        )
        .unwrap();
        let rw = is_rollup_compatible_and_rewrite(
            &q_match,
            "events",
            &cols,
            &proj_filtered,
            SqlDialect::Postgres,
        )
        .expect("matching WHERE conjunct should rewrite");
        assert!(rw.contains("WHERE service = 'api'"), "{rw}");

        let q_nomatch = parse_query(
            "SELECT service, count(*) AS cnt FROM events GROUP BY service",
            SqlDialect::Postgres,
        )
        .unwrap();
        assert!(is_rollup_compatible_and_rewrite(
            &q_nomatch,
            "events",
            &cols,
            &proj_filtered,
            SqlDialect::Postgres
        )
        .is_none());
    }

    #[test]
    fn sorted_projection_scoring_prefers_matching_prefix() {
        let cols = sample_base_cols();
        let arrow_schema = schema::source_arrow_schema(&cols).unwrap();
        let col_types: Vec<ColType> = arrow_schema
            .fields()
            .iter()
            .map(|f| ColType::from_arrow(f.data_type()).unwrap())
            .collect();
        let pg_oids: Vec<u32> = cols.iter().map(|c| c.type_oid).collect();
        let w = parse_expr_fragment(
            "service = 'api' AND event_date >= DATE '2024-05-01'",
            SqlDialect::Postgres,
        )
        .unwrap();
        let pred = extract_prunable_filter(&w, &arrow_schema, &col_types, &pg_oids).unwrap();

        let base_score = sort_key_match_score(&["id".into()], &cols, Some(&pred), &[]);
        let proj_score = sort_key_match_score(
            &["service".into(), "event_date".into()],
            &cols,
            Some(&pred),
            &[],
        );
        assert_eq!(base_score, 0);
        assert_eq!(proj_score, 150);
    }

    #[test]
    fn rollup_merge_map_preserves_postgres_null_semantics() {
        let cols = vec![
            SourceColumn {
                name: "service".into(),
                type_oid: 25,
                arrow_type: "Utf8".into(),
                attnum: Some(1),
                atttypmod: None,
            },
            SourceColumn {
                name: "cnt".into(),
                type_oid: 20,
                arrow_type: "Int64".into(),
                attnum: Some(2),
                atttypmod: None,
            },
            SourceColumn {
                name: "s_lat".into(),
                type_oid: 701,
                arrow_type: "Float64".into(),
                attnum: Some(3),
                atttypmod: None,
            },
            SourceColumn {
                name: "mn".into(),
                type_oid: 701,
                arrow_type: "Float64".into(),
                attnum: Some(4),
                atttypmod: None,
            },
        ];
        let spec = RollupSpec {
            where_sql: None,
            group_keys: vec![RollupGroupKey {
                expr_sql: "service".into(),
                col_name: "service".into(),
            }],
            aggs: vec![
                RollupAggDef {
                    kind: RollupAggKind::CountStar,
                    arg_sql: None,
                    storage_cols: vec!["cnt".into()],
                    arg_nullable: false,
                    arg_is_float: false,
                },
                RollupAggDef {
                    kind: RollupAggKind::Sum,
                    arg_sql: Some("latency_ms".into()),
                    storage_cols: vec!["s_lat".into()],
                    arg_nullable: true,
                    arg_is_float: true,
                },
                RollupAggDef {
                    kind: RollupAggKind::Min,
                    arg_sql: Some("latency_ms".into()),
                    storage_cols: vec!["mn".into()],
                    arg_nullable: true,
                    arg_is_float: true,
                },
            ],
        };
        let mut merger = RollupMergeMap::new(&cols, &spec).unwrap();
        let arrow_schema = schema::source_arrow_schema(&cols).unwrap();
        let batch1 = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![Some("all_null"), None])),
                Arc::new(Int64Array::from(vec![2, 1])),
                Arc::new(Float64Array::from(vec![None, Some(10.0)])),
                Arc::new(Float64Array::from(vec![None, Some(10.0)])),
            ],
        )
        .unwrap();
        let batch2 = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(StringArray::from(vec![Some("all_null"), None])),
                Arc::new(Int64Array::from(vec![1, 1])),
                Arc::new(Float64Array::from(vec![None, Some(5.0)])),
                Arc::new(Float64Array::from(vec![None, Some(3.0)])),
            ],
        )
        .unwrap();
        merger.ingest_batch(&batch1).unwrap();
        merger.ingest_batch(&batch2).unwrap();

        let key_all_null = GroupKey {
            vals: vec![RollupVal::Utf8("all_null".into())],
            is_bpchar: Arc::new(vec![false]),
        };
        let accs_an = &merger.groups[&key_all_null];
        assert!(matches!(accs_an[0], RollupAcc::Count(3)));
        assert!(matches!(accs_an[1], RollupAcc::SumF64(None)));
        assert!(matches!(accs_an[2], RollupAcc::Min(None, _, _)));

        let key_null = GroupKey {
            vals: vec![RollupVal::Null],
            is_bpchar: Arc::new(vec![false]),
        };
        let accs_null = &merger.groups[&key_null];
        assert!(matches!(accs_null[0], RollupAcc::Count(2)));
        assert!(matches!(accs_null[1], RollupAcc::SumF64(Some(v)) if (v - 15.0).abs() < 1e-9));
        assert!(
            matches!(accs_null[2], RollupAcc::Min(Some(RollupVal::F64(v)), _, _) if (v - 3.0).abs() < 1e-9)
        );
    }

    #[test]
    fn rollup_avg_rewrite_preserves_operator_precedence() {
        let cols = sample_base_cols();
        let proj = make_rollup_proj(
            &cols,
            "SELECT service, count(*) AS cnt, count(latency_ms) AS c_lat, sum(latency_ms) AS s_lat FROM events GROUP BY service",
        );

        let q = parse_query(
            "SELECT service, 100.0 / avg(latency_ms) AS inv, 100.0 / (avg(latency_ms) + 0) AS inv_paren FROM events GROUP BY service ORDER BY service",
            SqlDialect::Postgres,
        )
        .unwrap();
        let rw = is_rollup_compatible_and_rewrite(&q, "events", &cols, &proj, SqlDialect::Postgres)
            .expect("rollup rewrite for 100.0 / avg(latency_ms)");
        assert!(
            rw.contains(
                "100.0 / (CAST(sum(s_lat) AS DOUBLE PRECISION) / nullif(sum(c_lat), 0)) AS inv"
            ),
            "missing outer parens around avg() rewrite: {rw}"
        );

        // Re-parse rewritten SQL and verify AST structure is 100.0 / Nested(Divide(...))
        let reparsed = parse_query(&rw, SqlDialect::Postgres).unwrap();
        let SetExpr::Select(sel) = reparsed.body.as_ref() else {
            panic!("expected select");
        };
        let SelectItem::ExprWithAlias { expr, .. } = &sel.projection[1] else {
            panic!("expected aliased inv expr");
        };
        match expr {
            Expr::BinaryOp {
                op: BinaryOperator::Divide,
                right,
                ..
            } => {
                assert!(
                    matches!(right.as_ref(), Expr::Nested(_)),
                    "right-hand side of 100.0 / avg() must be parenthesized: {expr}"
                );
            }
            other => panic!("expected top-level Divide, got: {other}"),
        }
    }

    #[test]
    fn sorted_projection_aliased_where_and_prewhere_strip_qualifiers() {
        let cols = sample_base_cols();
        for sql in [
            "SELECT e.id, e.service FROM events e WHERE e.status_code = 200",
            "SELECT e.id, e.service FROM events e PREWHERE e.status_code = 200",
            "SELECT e.id, e.service FROM events e PREWHERE e.status_code = 200 OR e.status_code = 201 WHERE e.service = 'api'",
        ] {
            let parsed = analyze_projection_definition(
                "events",
                &cols,
                sql,
                Some(&["service".to_string(), "id".to_string()]),
                SqlDialect::ClickHouse,
            )
            .expect("aliased sorted projection definition should succeed");
            let ParsedProjectionDef::Sorted { proj_schema, .. } = parsed else {
                panic!("expected sorted projection");
            };
            let where_sql = extract_sorted_where_sql(sql, &cols, SqlDialect::ClickHouse)
                .expect("expected extracted WHERE SQL");
            assert!(
                !where_sql.contains("e."),
                "qualifier 'e.' leaked into where_sql: {where_sql}"
            );
            let mat_q = sorted_materialization_query(
                "events",
                &proj_schema,
                Some(&where_sql),
                SqlDialect::ClickHouse,
            )
            .expect("materialization query must parse cleanly");
            if sql.contains(" OR ") {
                assert!(
                    mat_q.to_string().contains("(status_code = 200 OR status_code = 201) AND service = 'api'"),
                    "OR precedence lost in materialization query: {mat_q}"
                );
            }
        }
    }

    #[test]
    fn rollup_clickhouse_alias_and_operator_precedence_preserved() {
        let cols = sample_base_cols();
        let proj = make_rollup_proj(
            &cols,
            "SELECT service, count(*) AS c, sum(status_code) AS sv FROM events GROUP BY service",
        );

        let cases = [
            (
                "SELECT service, service LIKE 'a%' AS lk, count() AS c FROM events PREWHERE lk = true GROUP BY service ORDER BY service",
                "(service LIKE 'a%') = true",
            ),
            (
                "SELECT service, service LIKE 'a%' AS lk, count() AS c FROM events WHERE lk = false GROUP BY service ORDER BY service",
                "(service LIKE 'a%') = false",
            ),
            (
                "SELECT service, service ILIKE 'A%' AS ilk, count() AS c FROM events WHERE ilk = true GROUP BY service ORDER BY service",
                "(service ILIKE 'A%') = true",
            ),
            (
                "SELECT service, service IS DISTINCT FROM 'api' AS df, count() AS c FROM events WHERE df = true GROUP BY service ORDER BY service",
                "(service IS DISTINCT FROM 'api') = true",
            ),
            (
                "SELECT service, service IS NOT DISTINCT FROM 'api' AS ndf, count() AS c FROM events WHERE ndf = true GROUP BY service ORDER BY service",
                "(service IS NOT DISTINCT FROM 'api') = true",
            ),
            (
                "SELECT service, service BETWEEN 'a' AND 'b' AS in_r, count() AS c FROM events WHERE in_r::int = 1 GROUP BY service ORDER BY service",
                "(service BETWEEN 'a' AND 'b')::INT = 1",
            ),
            (
                "SELECT service, service LIKE 'a%' AS lk, count() AS c FROM events WHERE lk::int = 1 GROUP BY service ORDER BY service",
                "(service LIKE 'a%')::INT = 1",
            ),
            (
                "SELECT service, service IS DISTINCT FROM 'api' AS df, count() AS c FROM events WHERE df::int = 1 GROUP BY service ORDER BY service",
                "(service IS DISTINCT FROM 'api')::INT = 1",
            ),
            (
                "SELECT service, NOT service LIKE 'a%' AS nlk, count() AS c FROM events WHERE nlk = true GROUP BY service ORDER BY service",
                "(NOT (service LIKE 'a%')) = true",
            ),
            (
                "SELECT service, service LIKE 'a%' AS lk, count() AS c FROM events WHERE (NOT lk)::int = 1 GROUP BY service ORDER BY service",
                "(NOT (service LIKE 'a%'))::INT = 1",
            ),
            (
                "SELECT service, count() AS c FROM events WHERE notEmpty(service) = true GROUP BY service ORDER BY service",
                "(service <> '') = true",
            ),
            (
                "SELECT service, service LIKE 'a%' AS lk, count() AS c FROM events GROUP BY service HAVING lk = true ORDER BY service",
                "HAVING (service LIKE 'a%') = true",
            ),
        ];

        for (sql, expected_substr) in cases {
            let q = parse_query(sql, SqlDialect::ClickHouse).unwrap();
            let rw = is_rollup_compatible_and_rewrite(
                &q,
                "events",
                &cols,
                &proj,
                SqlDialect::ClickHouse,
            )
            .unwrap_or_else(|| panic!("expected rollup rewrite for `{sql}`"));
            assert!(
                rw.contains(expected_substr),
                "expected `{expected_substr}` in rewritten SQL `{rw}` (from `{sql}`)"
            );
            // Re-parse rewritten SQL and confirm top-level BinaryOp(Eq) is preserved.
            let reparsed = parse_query(&rw, SqlDialect::ClickHouse)
                .unwrap_or_else(|e| panic!("failed to reparse `{rw}`: {e}"));
            let SetExpr::Select(sel) = reparsed.body.as_ref() else {
                panic!("expected SELECT");
            };
            let pred = sel.selection.as_ref().or(sel.having.as_ref()).unwrap();
            assert!(
                matches!(
                    pred,
                    Expr::BinaryOp {
                        op: BinaryOperator::Eq,
                        ..
                    }
                ),
                "top-level `=` precedence lost after reparse in `{rw}`: {pred:?}"
            );
        }
    }

    #[test]
    fn rollup_merge_map_rejects_sum_overflow_and_allows_cancellation() {
        let cols = vec![
            SourceColumn {
                name: "service".into(),
                type_oid: 25,
                arrow_type: "Utf8".into(),
                attnum: Some(1),
                atttypmod: None,
            },
            SourceColumn {
                name: "sv".into(),
                type_oid: 20,
                arrow_type: "Int64".into(),
                attnum: Some(2),
                atttypmod: None,
            },
        ];
        let spec = RollupSpec {
            where_sql: None,
            group_keys: vec![RollupGroupKey {
                expr_sql: "service".into(),
                col_name: "service".into(),
            }],
            aggs: vec![RollupAggDef {
                kind: RollupAggKind::Sum,
                arg_sql: Some("val".into()),
                storage_cols: vec!["sv".into()],
                arg_nullable: true,
                arg_is_float: false,
            }],
        };
        let arrow_schema = schema::source_arrow_schema(&cols).unwrap();

        // Overflow on push_to_flat rejects cleanly.
        let mut merger_ov = RollupMergeMap::new(&cols, &spec).unwrap();
        let b1 = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![Some("gamma")])),
                Arc::new(Int64Array::from(vec![Some(9_223_372_036_854_775_800)])),
            ],
        )
        .unwrap();
        let b2 = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![Some("gamma")])),
                Arc::new(Int64Array::from(vec![Some(100)])),
            ],
        )
        .unwrap();
        merger_ov.ingest_batch(&b1).unwrap();
        merger_ov.ingest_batch(&b2).unwrap();
        let mut fc = vec![
            FlatColumn::new(ColType::Utf8, 1),
            FlatColumn::new(ColType::I64, 1),
        ];
        let gk = GroupKey {
            vals: vec![RollupVal::Utf8("gamma".into())],
            is_bpchar: Arc::new(vec![false]),
        };
        let err = merger_ov.groups[&gk][0]
            .push_to_flat(&mut fc, 1)
            .unwrap_err()
            .to_string();
        assert!(err.contains("SUM overflowed i64"), "got: {err}");

        // Intermediate overflow cancelled by third batch succeeds.
        let mut merger_ok = RollupMergeMap::new(&cols, &spec).unwrap();
        let b3 = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(StringArray::from(vec![Some("gamma")])),
                Arc::new(Int64Array::from(vec![Some(-200)])),
            ],
        )
        .unwrap();
        merger_ok.ingest_batch(&b1).unwrap();
        merger_ok.ingest_batch(&b2).unwrap();
        merger_ok.ingest_batch(&b3).unwrap();
        let mut fc_ok = vec![
            FlatColumn::new(ColType::Utf8, 1),
            FlatColumn::new(ColType::I64, 1),
        ];
        merger_ok.groups[&gk][0]
            .push_to_flat(&mut fc_ok, 1)
            .unwrap();
        assert!(
            matches!(merger_ok.groups[&gk][0], RollupAcc::SumI64(Some(v)) if v == 9_223_372_036_854_775_700)
        );
    }

    #[test]
    fn projection_dialect_materialization_and_cross_dialect_guard() {
        let cols = sample_base_cols();

        // 1. ClickHouse rollup with sum(status_code / 2) infers Float64 (701), NOT Int64 (20).
        let proj_ch_div = make_rollup_proj_with_dialect(
            &cols,
            "SELECT service, sum(status_code / 2) AS sd, count() AS c FROM events GROUP BY service",
            SqlDialect::ClickHouse,
        );
        let sd_col = proj_ch_div
            .columns
            .iter()
            .find(|c| c.name == "sd")
            .expect("sd column");
        assert_eq!(
            sd_col.type_oid, 701,
            "ClickHouse sum(int/2) must be Float64"
        );
        assert_eq!(proj_ch_div.dialect, SqlDialect::ClickHouse);
        let spec_ch = proj_ch_div.rollup_spec.as_ref().unwrap();
        let mat_sql = build_materialization_query(
            "events",
            spec_ch.where_sql.as_deref(),
            &spec_ch.group_keys,
            &spec_ch.aggs,
            SqlDialect::ClickHouse,
        )
        .unwrap()
        .to_string();
        assert!(
            mat_sql.contains(
                "CASE WHEN count(status_code / 2) = 0 THEN NULL ELSE sum(status_code / 2) END"
            ),
            "materialization SUM must preserve NULL for all-NULL groups: {mat_sql}"
        );

        // Matches ClickHouse query, MUST NOT match Postgres query!
        let q_ch = parse_query(
            "SELECT service, sum(status_code / 2) AS sd FROM events GROUP BY service",
            SqlDialect::ClickHouse,
        )
        .unwrap();
        assert!(is_rollup_compatible_and_rewrite(
            &q_ch,
            "events",
            &cols,
            &proj_ch_div,
            SqlDialect::ClickHouse
        )
        .is_some());

        let q_pg = parse_query(
            "SELECT service, sum(status_code / 2) AS sd FROM events GROUP BY service",
            SqlDialect::Postgres,
        )
        .unwrap();
        assert!(
            is_rollup_compatible_and_rewrite(
                &q_pg,
                "events",
                &cols,
                &proj_ch_div,
                SqlDialect::Postgres
            )
            .is_none(),
            "ClickHouse sum(v/2) projection must NOT rewrite Postgres query"
        );

        // 2. Dialect-invariant ClickHouse rollup (no /, %, arithmetic, casts) still serves Postgres queries.
        let proj_ch_inv = make_rollup_proj_with_dialect(
            &cols,
            "SELECT service, month_key, count() AS cnt, sum(latency_ms) AS s_lat FROM events WHERE status_code = 200 GROUP BY service, month_key",
            SqlDialect::ClickHouse,
        );
        let q_pg_inv = parse_query(
            "SELECT service, count(*) AS cnt, sum(latency_ms) AS s_lat FROM events WHERE status_code = 200 GROUP BY service",
            SqlDialect::Postgres,
        )
        .unwrap();
        assert!(
            is_rollup_compatible_and_rewrite(
                &q_pg_inv,
                "events",
                &cols,
                &proj_ch_inv,
                SqlDialect::Postgres
            )
            .is_some(),
            "dialect-invariant ClickHouse rollup should still serve Postgres queries"
        );

        // 3. Sorted projection WHERE with '/' matches same dialect, rejects cross-dialect!
        let arrow_schema = schema::source_arrow_schema(&cols).unwrap();
        let q_ch_div_where = parse_query(
            "SELECT id, service FROM events WHERE status_code / 2 > 100",
            SqlDialect::ClickHouse,
        )
        .unwrap();
        let SetExpr::Select(sel_ch) = q_ch_div_where.body.as_ref() else {
            panic!("expected SELECT");
        };
        assert!(sorted_projection_where_matches(
            Some("status_code / 2 > 100"),
            SqlDialect::ClickHouse,
            SqlDialect::ClickHouse,
            sel_ch,
            &cols,
            &arrow_schema,
        ));

        let q_pg_div_where = parse_query(
            "SELECT id, service FROM events WHERE status_code / 2 > 100",
            SqlDialect::Postgres,
        )
        .unwrap();
        let SetExpr::Select(sel_pg) = q_pg_div_where.body.as_ref() else {
            panic!("expected SELECT");
        };
        assert!(
            !sorted_projection_where_matches(
                Some("status_code / 2 > 100"),
                SqlDialect::ClickHouse,
                SqlDialect::Postgres,
                sel_pg,
                &cols,
                &arrow_schema,
            ),
            "sorted WHERE with '/' must NOT match across dialects"
        );
        assert!(
            sorted_projection_where_matches(
                Some("status_code = 200 AND service = 'api'"),
                SqlDialect::ClickHouse,
                SqlDialect::Postgres,
                &{
                    let q = parse_query(
                        "SELECT id, service FROM events WHERE status_code = 200 AND service = 'api'",
                        SqlDialect::Postgres,
                    )
                    .unwrap();
                    match q.body.as_ref() {
                        SetExpr::Select(s) => s.as_ref().clone(),
                        _ => unreachable!(),
                    }
                },
                &cols,
                &arrow_schema,
            ),
            "dialect-invariant sorted WHERE should match across dialects"
        );

        // 4. Backslash LIKE / ILIKE without ESCAPE and dynamic LIKE patterns are NOT dialect-invariant.
        let proj_ch_like_bs = make_rollup_proj_with_dialect(
            &cols,
            r"SELECT service, sum(latency_ms) AS s_lat, count() AS cnt FROM events WHERE service LIKE 'a\\b' GROUP BY service",
            SqlDialect::ClickHouse,
        );
        let q_pg_like_bs = parse_query(
            r"SELECT service, sum(latency_ms) AS s_lat FROM events WHERE service LIKE 'a\b' GROUP BY service",
            SqlDialect::Postgres,
        )
        .unwrap();
        assert!(
            is_rollup_compatible_and_rewrite(
                &q_pg_like_bs,
                "events",
                &cols,
                &proj_ch_like_bs,
                SqlDialect::Postgres,
            )
            .is_none(),
            "ClickHouse LIKE with backslash must NOT rewrite Postgres query"
        );

        let dyn_like = parse_expr_fragment("service LIKE service", SqlDialect::ClickHouse).unwrap();
        assert!(
            !expr_is_dialect_invariant(&dyn_like, &cols),
            "LIKE with non-literal pattern and escape_char=None must NOT be dialect-invariant"
        );
        let ilike_bs =
            parse_expr_fragment(r"service ILIKE 'a\\b'", SqlDialect::ClickHouse).unwrap();
        assert!(
            !expr_is_dialect_invariant(&ilike_bs, &cols),
            "ILIKE with backslash literal and escape_char=None must NOT be dialect-invariant"
        );
        let safe_like = parse_expr_fragment("service LIKE 'api%'", SqlDialect::ClickHouse).unwrap();
        assert!(
            expr_is_dialect_invariant(&safe_like, &cols),
            "LIKE with literal pattern without backslash should remain dialect-invariant"
        );
    }
}
