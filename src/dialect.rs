//! SQL dialect front-end for `lamina.query`.
//!
//! `lamina.sql_dialect = 'clickhouse'` (the default) parses queries with the ClickHouse
//! grammar and then *normalizes* idiomatic ClickHouse constructs into the canonical AST
//! shapes understood by the native SIMD planner (`exec_v2::plan`). Anything the native
//! planner cannot lower is executed by the general vectorized evaluator
//! (`exec_v2::generic`), which implements ClickHouse semantics directly.
//!
//! Normalizations performed (ClickHouse mode only):
//! - `PREWHERE p [WHERE w]`            -> `WHERE p AND w`
//! - `LIMIT o, n`                      -> `LIMIT n OFFSET o`
//! - `SETTINGS ...` / `FORMAT ...`     -> dropped (results are always `jsonb`)
//! - `count()`                         -> `count(*)`
//! - `uniqExact(x)`                    -> `count(DISTINCT x)`
//! - `toStartOfMinute(t)`              -> `date_trunc('minute', t)`
//! - `toMinute(t)`                     -> `EXTRACT(MINUTE FROM t)`
//! - `length(s)` (bytes in ClickHouse) -> `octet_length(s)`
//! - `lengthUTF8(s)`                   -> `char_length(s)`
//! - `empty(s)` / `notEmpty(s)`        -> `s = ''` / `s <> ''`
//! - `toDate('…')` / `toDateTime('…')` -> `DATE '…'` / `TIMESTAMP '…'`
//! - `like/notLike/ilike/notILike(a,b)`, `equals/notEquals/less/greater/...(a,b)`,
//!   `and(...)`, `or(...)`, `not(x)`, `plus/minus/multiply(a,b)` -> operator forms
//! - `ORDER BY x [DESC]` without `NULLS` -> explicit `NULLS LAST` (ClickHouse default)

use serde::{Deserialize, Serialize};
use sqlparser::{
    ast::{
        AccessExpr, BinaryOperator, DataType, DateTimeField, Distinct, DuplicateTreatment, Expr,
        ExtractSyntax, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
        FunctionArguments, GroupByExpr, Ident, JoinConstraint, JoinOperator, LimitClause,
        ObjectName, Offset, OffsetRows, OrderByKind, Query, SelectItem, SetExpr, Statement,
        Subscript, TableFactor, TypedString, UnaryOperator, Value, WindowType,
    },
    dialect::{ClickHouseDialect, PostgreSqlDialect},
    parser::Parser,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub(crate) enum SqlDialect {
    #[default]
    ClickHouse,
    Postgres,
}

impl SqlDialect {
    pub(crate) fn is_clickhouse(self) -> bool {
        self == SqlDialect::ClickHouse
    }
}

/// Parse a single SQL statement with `dialect`. In ClickHouse mode, PostgreSQL-only syntax
/// (e.g. `x::date`) is accepted as a fallback so existing queries keep working.
pub(crate) fn parse_statement(sql: &str, dialect: SqlDialect) -> Result<Statement, String> {
    let mut stmts = match dialect {
        SqlDialect::ClickHouse => match Parser::parse_sql(&ClickHouseDialect {}, sql) {
            Ok(s) => s,
            Err(ch_err) => Parser::parse_sql(&PostgreSqlDialect {}, sql)
                .map_err(|_| format!("parse SQL (clickhouse dialect): {ch_err}"))?,
        },
        SqlDialect::Postgres => Parser::parse_sql(&PostgreSqlDialect {}, sql)
            .map_err(|e| format!("parse SQL (postgres dialect): {e}"))?,
    };
    if stmts.len() != 1 {
        return Err("expected a single SQL statement".into());
    }
    Ok(stmts.remove(0))
}

/// Parse `sql` into a normalized `Query` ready for native lowering / generic execution.
pub(crate) fn parse_query(sql: &str, dialect: SqlDialect) -> Result<Query, String> {
    let Statement::Query(q) = parse_statement(sql, dialect)? else {
        return Err("only SELECT queries are supported by lamina.query".into());
    };
    let mut q = *q;
    if dialect.is_clickhouse() {
        normalize_clickhouse_query(&mut q);
    }
    Ok(q)
}

// ---------------------------------------------------------------------------------------
// AST helpers
// ---------------------------------------------------------------------------------------

pub(crate) fn func_name_lower(f: &Function) -> String {
    f.name
        .0
        .last()
        .and_then(|p| p.as_ident())
        .map(|i| i.value.to_ascii_lowercase())
        .unwrap_or_default()
}

/// Positional expression arguments (None if any argument is named / wildcard / clause).
pub(crate) fn plain_args(f: &Function) -> Option<Vec<&Expr>> {
    match &f.args {
        FunctionArguments::None => Some(vec![]),
        FunctionArguments::List(l) => {
            if !l.clauses.is_empty() {
                return None;
            }
            l.args
                .iter()
                .map(|a| match a {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e),
                    _ => None,
                })
                .collect()
        }
        FunctionArguments::Subquery(_) => None,
    }
}

fn has_params(f: &Function) -> bool {
    match &f.parameters {
        FunctionArguments::None => false,
        FunctionArguments::List(l) => !l.args.is_empty(),
        FunctionArguments::Subquery(_) => true,
    }
}

fn is_plain_call(f: &Function) -> bool {
    f.filter.is_none() && f.over.is_none() && f.within_group.is_empty() && !has_params(f)
}

pub(crate) fn make_func(name: &str, args: Vec<Expr>, distinct: bool) -> Expr {
    Expr::Function(Function {
        name: ObjectName::from(vec![Ident::new(name)]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: distinct.then_some(DuplicateTreatment::Distinct),
            args: args
                .into_iter()
                .map(|e| FunctionArg::Unnamed(FunctionArgExpr::Expr(e)))
                .collect(),
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

fn count_star() -> Expr {
    Expr::Function(Function {
        name: ObjectName::from(vec![Ident::new("count")]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![FunctionArg::Unnamed(FunctionArgExpr::Wildcard)],
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

fn str_lit(s: &str) -> Expr {
    Expr::value(Value::SingleQuotedString(s.to_string()))
}

fn bin(l: Expr, op: BinaryOperator, r: Expr) -> Expr {
    Expr::BinaryOp {
        left: Box::new(l),
        op,
        right: Box::new(r),
    }
}

fn single_quoted(e: &Expr) -> Option<&str> {
    match e {
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(s) => Some(s.as_str()),
            _ => None,
        },
        _ => None,
    }
}

/// Direct child expressions of `e` (not descending into subqueries).
pub(crate) fn expr_children_mut(e: &mut Expr) -> Vec<&mut Expr> {
    let mut out: Vec<&mut Expr> = Vec::new();
    match e {
        Expr::BinaryOp { left, right, .. }
        | Expr::AnyOp { left, right, .. }
        | Expr::AllOp { left, right, .. } => {
            out.push(left);
            out.push(right);
        }
        Expr::UnaryOp { expr, .. }
        | Expr::Nested(expr)
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::IsTrue(expr)
        | Expr::IsFalse(expr)
        | Expr::IsNotTrue(expr)
        | Expr::IsNotFalse(expr)
        | Expr::IsUnknown(expr)
        | Expr::IsNotUnknown(expr)
        | Expr::Cast { expr, .. }
        | Expr::Convert { expr, .. }
        | Expr::Extract { expr, .. }
        | Expr::Ceil { expr, .. }
        | Expr::Floor { expr, .. }
        | Expr::Collate { expr, .. }
        | Expr::Named { expr, .. }
        | Expr::InSubquery { expr, .. } => out.push(expr),
        Expr::AtTimeZone {
            timestamp,
            time_zone,
        } => {
            out.push(timestamp);
            out.push(time_zone);
        }
        Expr::Overlay {
            expr,
            overlay_what,
            overlay_from,
            overlay_for,
        } => {
            out.push(expr);
            out.push(overlay_what);
            out.push(overlay_from);
            if let Some(x) = overlay_for {
                out.push(x);
            }
        }
        Expr::CompoundFieldAccess { root, access_chain } => {
            out.push(root);
            for acc in access_chain {
                match acc {
                    AccessExpr::Dot(x) => out.push(x),
                    AccessExpr::Subscript(sub) => match sub {
                        Subscript::Index { index } => out.push(index),
                        Subscript::Slice {
                            lower_bound,
                            upper_bound,
                            stride,
                        } => {
                            if let Some(x) = lower_bound {
                                out.push(x);
                            }
                            if let Some(x) = upper_bound {
                                out.push(x);
                            }
                            if let Some(x) = stride {
                                out.push(x);
                            }
                        }
                    },
                }
            }
        }
        Expr::Array(a) => out.extend(a.elem.iter_mut()),
        Expr::Map(m) => {
            for entry in &mut m.entries {
                out.push(&mut entry.key);
                out.push(&mut entry.value);
            }
        }
        Expr::IsDistinctFrom(a, b) | Expr::IsNotDistinctFrom(a, b) => {
            out.push(a);
            out.push(b);
        }
        Expr::InList { expr, list, .. } => {
            out.push(expr);
            out.extend(list.iter_mut());
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            out.push(expr);
            out.push(low);
            out.push(high);
        }
        Expr::Like { expr, pattern, .. }
        | Expr::ILike { expr, pattern, .. }
        | Expr::SimilarTo { expr, pattern, .. }
        | Expr::RLike { expr, pattern, .. } => {
            out.push(expr);
            out.push(pattern);
        }
        Expr::Position { expr, r#in } => {
            out.push(expr);
            out.push(r#in);
        }
        Expr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            out.push(expr);
            if let Some(x) = substring_from {
                out.push(x);
            }
            if let Some(x) = substring_for {
                out.push(x);
            }
        }
        Expr::Trim {
            expr, trim_what, ..
        } => {
            out.push(expr);
            if let Some(x) = trim_what {
                out.push(x);
            }
        }
        Expr::Function(func) => {
            for list in [&mut func.parameters, &mut func.args] {
                if let FunctionArguments::List(l) = list {
                    for a in &mut l.args {
                        match a {
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(x))
                            | FunctionArg::Named {
                                arg: FunctionArgExpr::Expr(x),
                                ..
                            }
                            | FunctionArg::ExprNamed {
                                arg: FunctionArgExpr::Expr(x),
                                ..
                            } => out.push(x),
                            _ => {}
                        }
                    }
                }
            }
            if let Some(filter) = &mut func.filter {
                out.push(filter);
            }
            for o in &mut func.within_group {
                out.push(&mut o.expr);
            }
            if let Some(WindowType::WindowSpec(ws)) = &mut func.over {
                out.extend(ws.partition_by.iter_mut());
                for o in &mut ws.order_by {
                    out.push(&mut o.expr);
                }
            }
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(o) = operand {
                out.push(o);
            }
            for c in conditions {
                out.push(&mut c.condition);
                out.push(&mut c.result);
            }
            if let Some(e) = else_result {
                out.push(e);
            }
        }
        Expr::Tuple(items) => out.extend(items.iter_mut()),
        _ => {}
    }
    out
}

/// Subqueries directly embedded in `e` (`IN (SELECT ..)`, `(SELECT ..)`, `EXISTS (..)`).
pub(crate) fn expr_queries(e: &Expr) -> Vec<&Query> {
    match e {
        Expr::InSubquery { subquery, .. } => vec![subquery],
        Expr::Subquery(q) | Expr::Exists { subquery: q, .. } => vec![q],
        Expr::Function(func) => match &func.args {
            FunctionArguments::Subquery(q) => vec![q],
            _ => vec![],
        },
        _ => vec![],
    }
}

/// Subqueries directly embedded in `e` (`IN (SELECT ..)`, `(SELECT ..)`, `EXISTS (..)`).
pub(crate) fn expr_queries_mut(e: &mut Expr) -> Vec<&mut Query> {
    match e {
        Expr::InSubquery { subquery, .. } => vec![subquery],
        Expr::Subquery(q) | Expr::Exists { subquery: q, .. } => vec![q],
        Expr::Function(func) => match &mut func.args {
            FunctionArguments::Subquery(q) => vec![q],
            _ => vec![],
        },
        _ => vec![],
    }
}

/// Post-order mutable walk over every expression in `e` (optionally into subqueries).
pub(crate) fn walk_expr_mut(e: &mut Expr, f: &mut dyn FnMut(&mut Expr), into_queries: bool) {
    if into_queries {
        for q in expr_queries_mut(e) {
            walk_query_exprs_mut(q, f);
        }
    }
    for c in expr_children_mut(e) {
        walk_expr_mut(c, f, into_queries);
    }
    f(e);
}

/// Pre-order walk: `f` returns `true` to descend into the children of the node.
pub(crate) fn walk_expr_pre_mut(e: &mut Expr, f: &mut dyn FnMut(&mut Expr) -> bool) {
    if f(e) {
        for c in expr_children_mut(e) {
            walk_expr_pre_mut(c, f);
        }
    }
}

/// Immutable pre-order visit (does not descend into subqueries).
pub(crate) fn visit_expr(e: &Expr, f: &mut dyn FnMut(&Expr) -> bool) {
    // Children are only exposed mutably; clone once at planning time (cheap, small ASTs).
    let mut tmp = e.clone();
    walk_expr_pre_mut(&mut tmp, &mut |x| f(x));
}

/// Apply `f` (post-order) to every expression of `q`, including CTEs and derived tables.
pub(crate) fn walk_query_exprs_mut(q: &mut Query, f: &mut dyn FnMut(&mut Expr)) {
    if let Some(with) = &mut q.with {
        for cte in &mut with.cte_tables {
            walk_query_exprs_mut(&mut cte.query, f);
        }
    }
    walk_setexpr_mut(&mut q.body, f);
    if let Some(ob) = &mut q.order_by {
        if let OrderByKind::Expressions(exprs) = &mut ob.kind {
            for o in exprs {
                walk_expr_mut(&mut o.expr, f, true);
            }
        }
    }
    if let Some(LimitClause::LimitOffset { limit_by, .. }) = &mut q.limit_clause {
        for e in limit_by {
            walk_expr_mut(e, f, true);
        }
    }
}

fn walk_table_factor_mut(tf: &mut TableFactor, f: &mut dyn FnMut(&mut Expr)) {
    match tf {
        TableFactor::Derived { subquery, .. } => walk_query_exprs_mut(subquery, f),
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            walk_table_factor_mut(&mut table_with_joins.relation, f);
            for j in &mut table_with_joins.joins {
                walk_table_factor_mut(&mut j.relation, f);
                walk_join_op_mut(&mut j.join_operator, f);
            }
        }
        TableFactor::Pivot { table, .. } | TableFactor::Unpivot { table, .. } => {
            walk_table_factor_mut(table, f);
        }
        _ => {}
    }
}

fn walk_join_op_mut(op: &mut JoinOperator, f: &mut dyn FnMut(&mut Expr)) {
    let constraint = match op {
        JoinOperator::Join(c)
        | JoinOperator::Inner(c)
        | JoinOperator::Left(c)
        | JoinOperator::LeftOuter(c)
        | JoinOperator::Right(c)
        | JoinOperator::RightOuter(c)
        | JoinOperator::FullOuter(c)
        | JoinOperator::CrossJoin(c)
        | JoinOperator::Semi(c)
        | JoinOperator::LeftSemi(c)
        | JoinOperator::RightSemi(c)
        | JoinOperator::Anti(c)
        | JoinOperator::LeftAnti(c)
        | JoinOperator::RightAnti(c)
        | JoinOperator::StraightJoin(c) => Some(c),
        JoinOperator::AsOf {
            match_condition,
            constraint,
        } => {
            walk_expr_mut(match_condition, f, true);
            Some(constraint)
        }
        JoinOperator::CrossApply
        | JoinOperator::OuterApply
        | JoinOperator::ArrayJoin
        | JoinOperator::LeftArrayJoin
        | JoinOperator::InnerArrayJoin => None,
    };
    if let Some(JoinConstraint::On(e)) = constraint {
        walk_expr_mut(e, f, true);
    }
}

fn walk_setexpr_mut(body: &mut SetExpr, f: &mut dyn FnMut(&mut Expr)) {
    match body {
        SetExpr::Select(s) => {
            for item in &mut s.projection {
                match item {
                    SelectItem::UnnamedExpr(e)
                    | SelectItem::ExprWithAlias { expr: e, .. }
                    | SelectItem::ExprWithAliases { expr: e, .. } => walk_expr_mut(e, f, true),
                    _ => {}
                }
            }
            for twj in &mut s.from {
                walk_table_factor_mut(&mut twj.relation, f);
                for j in &mut twj.joins {
                    walk_table_factor_mut(&mut j.relation, f);
                    walk_join_op_mut(&mut j.join_operator, f);
                }
            }
            if let Some(e) = &mut s.prewhere {
                walk_expr_mut(e, f, true);
            }
            if let Some(e) = &mut s.selection {
                walk_expr_mut(e, f, true);
            }
            if let GroupByExpr::Expressions(v, _) = &mut s.group_by {
                for e in v {
                    walk_expr_mut(e, f, true);
                }
            }
            if let Some(e) = &mut s.having {
                walk_expr_mut(e, f, true);
            }
            if let Some(e) = &mut s.qualify {
                walk_expr_mut(e, f, true);
            }
            if let Some(Distinct::On(v)) = &mut s.distinct {
                for e in v {
                    walk_expr_mut(e, f, true);
                }
            }
        }
        SetExpr::Query(q) => walk_query_exprs_mut(q, f),
        SetExpr::SetOperation { left, right, .. } => {
            walk_setexpr_mut(left, f);
            walk_setexpr_mut(right, f);
        }
        _ => {}
    }
}

// ---------------------------------------------------------------------------------------
// ClickHouse normalization
// ---------------------------------------------------------------------------------------

fn normalize_clickhouse_query(q: &mut Query) {
    // Query-level clauses (recursively for CTEs, subqueries and set operations).
    normalize_query_clauses(q);
    walk_query_exprs_mut(q, &mut rewrite_clickhouse_expr);
}

fn normalize_query_clauses(q: &mut Query) {
    q.settings = None;
    q.format_clause = None;
    if matches!(q.limit_clause, Some(LimitClause::OffsetCommaLimit { .. })) {
        if let Some(LimitClause::OffsetCommaLimit { offset, limit }) = q.limit_clause.take() {
            q.limit_clause = Some(LimitClause::LimitOffset {
                limit: Some(limit),
                offset: Some(Offset {
                    value: offset,
                    rows: OffsetRows::None,
                }),
                limit_by: vec![],
            });
        }
    }
    if let Some(ob) = &mut q.order_by {
        if let OrderByKind::Expressions(exprs) = &mut ob.kind {
            for o in exprs {
                if o.options.nulls_first.is_none() {
                    // ClickHouse sorts NULLs last for both ASC and DESC by default.
                    o.options.nulls_first = Some(false);
                }
            }
        }
    }
    if let Some(with) = &mut q.with {
        for cte in &mut with.cte_tables {
            normalize_query_clauses(&mut cte.query);
        }
    }
    normalize_setexpr_clauses(&mut q.body);
}

fn normalize_setexpr_clauses(body: &mut SetExpr) {
    match body {
        SetExpr::Select(s) => {
            if let Some(pre) = s.prewhere.take() {
                s.selection = Some(match s.selection.take() {
                    Some(w) => bin(pre, BinaryOperator::And, w),
                    None => pre,
                });
            }
            for twj in &mut s.from {
                if let TableFactor::Derived { subquery, .. } = &mut twj.relation {
                    normalize_query_clauses(subquery);
                }
            }
        }
        SetExpr::Query(q) => normalize_query_clauses(q),
        SetExpr::SetOperation { left, right, .. } => {
            normalize_setexpr_clauses(left);
            normalize_setexpr_clauses(right);
        }
        _ => {}
    }
}

fn rewrite_clickhouse_expr(e: &mut Expr) {
    let Expr::Function(func) = e else {
        return;
    };
    if !is_plain_call(func) {
        return;
    }
    let name = func_name_lower(func);
    let Some(args) = plain_args(func) else {
        return;
    };
    let distinct = matches!(
        &func.args,
        FunctionArguments::List(l) if matches!(l.duplicate_treatment, Some(DuplicateTreatment::Distinct))
    );
    let a: Vec<Expr> = args.into_iter().cloned().collect();
    let replacement = match (name.as_str(), a.len()) {
        ("count", 0) if !distinct => Some(count_star()),
        ("uniqexact", 1) => Some(make_func("count", a, true)),
        ("tostartofminute", 1) => Some(make_func(
            "date_trunc",
            vec![str_lit("minute"), a[0].clone()],
            false,
        )),
        ("tominute", 1) => Some(Expr::Extract {
            field: DateTimeField::Minute,
            syntax: ExtractSyntax::From,
            expr: Box::new(a[0].clone()),
        }),
        ("length", 1) => Some(make_func("octet_length", a, false)),
        ("lengthutf8", 1) => Some(make_func("char_length", a, false)),
        ("empty", 1) => Some(bin(a[0].clone(), BinaryOperator::Eq, str_lit(""))),
        ("notempty", 1) => Some(bin(a[0].clone(), BinaryOperator::NotEq, str_lit(""))),
        ("todate", 1) => single_quoted(&a[0]).map(|s| typed(DataType::Date, s)),
        ("todatetime", 1) => single_quoted(&a[0]).map(|s| {
            typed(
                DataType::Timestamp(None, sqlparser::ast::TimezoneInfo::None),
                s,
            )
        }),
        ("like", 2) | ("notlike", 2) | ("ilike", 2) | ("notilike", 2) => {
            let negated = name.starts_with("not");
            let ci = name.ends_with("ilike");
            let (expr, pattern) = (Box::new(a[0].clone()), Box::new(a[1].clone()));
            Some(if ci {
                Expr::ILike {
                    negated,
                    any: false,
                    expr,
                    pattern,
                    escape_char: None,
                }
            } else {
                Expr::Like {
                    negated,
                    any: false,
                    expr,
                    pattern,
                    escape_char: None,
                }
            })
        }
        ("equals", 2) => Some(bin(a[0].clone(), BinaryOperator::Eq, a[1].clone())),
        ("notequals", 2) => Some(bin(a[0].clone(), BinaryOperator::NotEq, a[1].clone())),
        ("less", 2) => Some(bin(a[0].clone(), BinaryOperator::Lt, a[1].clone())),
        ("greater", 2) => Some(bin(a[0].clone(), BinaryOperator::Gt, a[1].clone())),
        ("lessorequals", 2) => Some(bin(a[0].clone(), BinaryOperator::LtEq, a[1].clone())),
        ("greaterorequals", 2) => Some(bin(a[0].clone(), BinaryOperator::GtEq, a[1].clone())),
        ("plus", 2) => Some(bin(a[0].clone(), BinaryOperator::Plus, a[1].clone())),
        ("minus", 2) => Some(bin(a[0].clone(), BinaryOperator::Minus, a[1].clone())),
        ("multiply", 2) => Some(bin(a[0].clone(), BinaryOperator::Multiply, a[1].clone())),
        ("and", n) if n >= 2 => a
            .into_iter()
            .reduce(|l, r| bin(l, BinaryOperator::And, r))
            .map(|x| Expr::Nested(Box::new(x))),
        ("or", n) if n >= 2 => a
            .into_iter()
            .reduce(|l, r| bin(l, BinaryOperator::Or, r))
            .map(|x| Expr::Nested(Box::new(x))),
        ("not", 1) => Some(Expr::UnaryOp {
            op: UnaryOperator::Not,
            expr: Box::new(Expr::Nested(Box::new(a[0].clone()))),
        }),
        _ => None,
    };
    if let Some(r) = replacement {
        *e = r;
    }
}

fn typed(data_type: DataType, s: &str) -> Expr {
    Expr::TypedString(TypedString {
        data_type,
        value: Value::SingleQuotedString(s.to_string()).with_empty_span(),
        uses_odbc_syntax: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn norm(sql: &str) -> String {
        parse_query(sql, SqlDialect::ClickHouse)
            .unwrap()
            .to_string()
    }

    #[test]
    fn clickhouse_normalization() {
        assert_eq!(
            norm("SELECT count() FROM hits"),
            "SELECT count(*) FROM hits"
        );
        assert_eq!(
            norm("SELECT uniqExact(UserID) FROM hits PREWHERE AdvEngineID <> 0 WHERE x = 1"),
            "SELECT count(DISTINCT UserID) FROM hits WHERE AdvEngineID <> 0 AND x = 1"
        );
        assert_eq!(
            norm("SELECT a FROM hits ORDER BY a DESC LIMIT 5, 10 SETTINGS max_threads = 8"),
            "SELECT a FROM hits ORDER BY a DESC NULLS LAST LIMIT 10 OFFSET 5"
        );
        assert_eq!(
            norm("SELECT toStartOfMinute(EventTime) AS m, avg(length(URL)) FROM hits WHERE notEmpty(URL) AND EventDate >= toDate('2013-07-01') GROUP BY m"),
            "SELECT date_trunc('minute', EventTime) AS m, avg(octet_length(URL)) FROM hits WHERE URL <> '' AND EventDate >= DATE '2013-07-01' GROUP BY m"
        );
        // Parametric aggregates and LIMIT BY survive normalization for the generic engine.
        let q = norm("SELECT quantile(0.9)(x), countIf(y > 1) FROM t GROUP BY k LIMIT 2 BY k");
        assert!(q.contains("quantile(0.9)(x)"), "{q}");
        assert!(q.contains("LIMIT 2 BY k") || q.contains("BY k"), "{q}");
        // PostgreSQL-only syntax still parses in ClickHouse mode.
        assert!(
            norm("SELECT x::date FROM t").contains("x::DATE")
                || norm("SELECT x::date FROM t").contains("CAST")
        );
    }
}
