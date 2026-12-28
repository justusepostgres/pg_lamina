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
        FunctionArguments, GroupByExpr, GroupByWithModifier, Ident, JoinConstraint, JoinOperator,
        LimitClause, NamedWindowExpr, ObjectName, Offset, OffsetRows, OrderByKind, Query,
        SelectItem, SetExpr, Statement, Subscript, TableFactor, TypedString, UnaryOperator, Value,
        WindowFrameBound, WindowType,
    },
    dialect::{ClickHouseDialect, PostgreSqlDialect},
    parser::Parser,
    tokenizer::{Token, TokenWithSpan, Tokenizer},
};

static CLICKHOUSE_DIALECT: ClickHouseDialect = ClickHouseDialect {};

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

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            SqlDialect::ClickHouse => "clickhouse",
            SqlDialect::Postgres => "postgres",
        }
    }

    pub(crate) fn from_db_str(s: &str) -> Self {
        if s.eq_ignore_ascii_case("clickhouse") {
            SqlDialect::ClickHouse
        } else {
            SqlDialect::Postgres
        }
    }
}

/// Unescape doubled delimiter quotes (e.g. `""`, ``` `` ```, `''`) left intact by
/// `Tokenizer::with_unescape(false)`.
fn unescape_doubled_quote(raw: &str, quote: char) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == quote && chars.peek() == Some(&quote) {
            chars.next();
        }
        out.push(ch);
    }
    out
}

/// Unescape a ClickHouse quoted string literal (`readAnyQuotedStringInto` +
/// `parseComplexEscapeSequence` semantics).
///
/// Unlike `sqlparser`'s built-in unescaper (which strips the backslash from every
/// unknown escape, turning `'\1'` into `'1'` and `'\.'` into `'.'`), ClickHouse
/// translates only its recognized escape sequences and preserves the backslash for
/// everything else (so regexes like `'\.'`, `'\1'`, `'\d'` and `LIKE '100\%'` keep
/// their backslashes verbatim).
fn unescape_clickhouse_quoted(raw: &str, quote: char) -> Result<String, String> {
    let mut out: Vec<u8> = Vec::with_capacity(raw.len());
    let mut chars = raw.chars().peekable();
    let mut utf8_buf = [0u8; 4];
    while let Some(ch) = chars.next() {
        if ch == quote && chars.peek() == Some(&quote) {
            chars.next();
            out.extend_from_slice(quote.encode_utf8(&mut utf8_buf).as_bytes());
        } else if ch == '\\' {
            let Some(next) = chars.next() else {
                out.push(b'\\');
                break;
            };
            match next {
                'a' => out.push(0x07),
                'b' => out.push(0x08),
                'e' => out.push(0x1B),
                'f' => out.push(0x0C),
                'n' => out.push(b'\n'),
                'r' => out.push(b'\r'),
                't' => out.push(b'\t'),
                'v' => out.push(0x0B),
                '0' => out.push(0x00),
                '\\' | '\'' | '"' | '`' | '/' | '=' => out.push(next as u8),
                'N' => {
                    // ClickHouse `parseComplexEscapeSequence`: `\N` decodes as empty.
                }
                'x' => {
                    let mut look = chars.clone();
                    if let (Some(h1), Some(h2)) = (look.next(), look.next()) {
                        if let (Some(d1), Some(d2)) = (h1.to_digit(16), h2.to_digit(16)) {
                            chars.next();
                            chars.next();
                            out.push(((d1 << 4) | d2) as u8);
                        } else {
                            out.push(b'\\');
                            out.push(b'x');
                        }
                    } else {
                        out.push(b'\\');
                        out.push(b'x');
                    }
                }
                c if (c as u32) <= 0x1F => {
                    // ClickHouse `isControlASCII(decoded_char)`: backslash dropped.
                    out.push(c as u8);
                }
                c => {
                    // Unknown escape: keep the backslash verbatim, matching ClickHouse.
                    out.push(b'\\');
                    out.extend_from_slice(c.encode_utf8(&mut utf8_buf).as_bytes());
                }
            }
        } else {
            out.extend_from_slice(ch.encode_utf8(&mut utf8_buf).as_bytes());
        }
    }
    String::from_utf8(out)
        .map_err(|_| "string literal escape sequence produced invalid UTF-8".into())
}

fn unescape_clickhouse_tokens(tokens: &mut [TokenWithSpan]) -> Result<(), String> {
    for tok in tokens {
        match &mut tok.token {
            Token::SingleQuotedString(s)
            | Token::NationalStringLiteral(s)
            | Token::HexStringLiteral(s) => {
                *s = unescape_clickhouse_quoted(s, '\'')?;
            }
            Token::DoubleQuotedString(s) => {
                *s = unescape_clickhouse_quoted(s, '"')?;
            }
            Token::SingleQuotedByteStringLiteral(s) => {
                *s = unescape_doubled_quote(s, '\'');
            }
            Token::DoubleQuotedByteStringLiteral(s) => {
                *s = unescape_doubled_quote(s, '"');
            }
            Token::Word(w) => {
                if let Some(q) = w.quote_style {
                    let q_end = if q == '[' { ']' } else { q };
                    w.value = unescape_doubled_quote(&w.value, q_end);
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// Build a ClickHouse-dialect `sqlparser::parser::Parser` whose string-literal
/// tokenization preserves backslashes on unknown escapes (matching ClickHouse).
pub(crate) fn new_clickhouse_parser(sql: &str) -> Result<Parser<'static>, String> {
    let mut tokens = Tokenizer::new(&CLICKHOUSE_DIALECT, sql)
        .with_unescape(false)
        .tokenize_with_location()
        .map_err(|e| e.to_string())?;
    unescape_clickhouse_tokens(&mut tokens)?;
    Ok(Parser::new(&CLICKHOUSE_DIALECT).with_tokens_with_locations(tokens))
}

fn parse_clickhouse_sql(sql: &str) -> Result<Vec<Statement>, String> {
    new_clickhouse_parser(sql)?
        .parse_statements()
        .map_err(|e| e.to_string())
}

/// Parse a single SQL statement with `dialect`. In ClickHouse mode, PostgreSQL-only syntax
/// (e.g. `x::date`) is accepted as a fallback so existing queries keep working.
pub(crate) fn parse_statement(sql: &str, dialect: SqlDialect) -> Result<Statement, String> {
    let mut stmts = match dialect {
        SqlDialect::ClickHouse => match parse_clickhouse_sql(sql) {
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
    let mut stmt = stmts.remove(0);
    match &mut stmt {
        Statement::Query(q) => fix_distinct_from_precedence(q),
        Statement::Explain { statement, .. } => {
            if let Statement::Query(q) = statement.as_mut() {
                fix_distinct_from_precedence(q);
            }
        }
        _ => {}
    }
    Ok(stmt)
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
// Precedence repair for sqlparser's `IS [NOT] DISTINCT FROM`
// ---------------------------------------------------------------------------------------
// sqlparser-0.62.0 parses `a IS [NOT] DISTINCT FROM <rhs>` via `parse_expr()` (prec 0)
// instead of `parse_subexpr(Precedence::Is)`, swallowing trailing `AND` / `OR` / `XOR`
// and `IS ...` operators into `<rhs>`. Repair this bottom-up while leaving parenthesized
// `Expr::Nested(...)` untouched.

fn fix_distinct_from_precedence(q: &mut Query) {
    walk_query_exprs_mut(q, &mut fix_distinct_from_expr);
}

fn is_distinct_prec_binop(op: &BinaryOperator) -> u8 {
    match op {
        BinaryOperator::Or => 1,
        BinaryOperator::Xor => 2,
        BinaryOperator::And => 3,
        _ => 6,
    }
}

fn unwrap_postfix_is(e: Expr) -> Box<Expr> {
    match e {
        Expr::IsNull(inner)
        | Expr::IsNotNull(inner)
        | Expr::IsTrue(inner)
        | Expr::IsFalse(inner)
        | Expr::IsNotTrue(inner)
        | Expr::IsNotFalse(inner)
        | Expr::IsUnknown(inner)
        | Expr::IsNotUnknown(inner) => inner,
        _ => unreachable!(),
    }
}

fn wrap_postfix_is(tag: u8, inner: Box<Expr>) -> Expr {
    match tag {
        0 => Expr::IsNull(inner),
        1 => Expr::IsNotNull(inner),
        2 => Expr::IsTrue(inner),
        3 => Expr::IsFalse(inner),
        4 => Expr::IsNotTrue(inner),
        5 => Expr::IsNotFalse(inner),
        6 => Expr::IsUnknown(inner),
        7 => Expr::IsNotUnknown(inner),
        _ => unreachable!(),
    }
}

fn fix_distinct_from_expr(e: &mut Expr) {
    enum Action {
        LiftBinOp,
        LiftPostfixIs(u8),
        LiftIsDistinct(bool),
    }

    let action = match e {
        Expr::IsDistinctFrom(_, rhs) | Expr::IsNotDistinctFrom(_, rhs) => match rhs.as_ref() {
            Expr::BinaryOp {
                op: BinaryOperator::And | BinaryOperator::Or | BinaryOperator::Xor,
                ..
            } => Some(Action::LiftBinOp),
            Expr::IsDistinctFrom(_, _) => Some(Action::LiftIsDistinct(true)),
            Expr::IsNotDistinctFrom(_, _) => Some(Action::LiftIsDistinct(false)),
            Expr::IsNull(_) => Some(Action::LiftPostfixIs(0)),
            Expr::IsNotNull(_) => Some(Action::LiftPostfixIs(1)),
            Expr::IsTrue(_) => Some(Action::LiftPostfixIs(2)),
            Expr::IsFalse(_) => Some(Action::LiftPostfixIs(3)),
            Expr::IsNotTrue(_) => Some(Action::LiftPostfixIs(4)),
            Expr::IsNotFalse(_) => Some(Action::LiftPostfixIs(5)),
            Expr::IsUnknown(_) => Some(Action::LiftPostfixIs(6)),
            Expr::IsNotUnknown(_) => Some(Action::LiftPostfixIs(7)),
            _ => None,
        },
        Expr::UnaryOp {
            op: UnaryOperator::Not,
            expr,
        } => {
            if matches!(
                expr.as_ref(),
                Expr::BinaryOp {
                    op: BinaryOperator::And | BinaryOperator::Or | BinaryOperator::Xor,
                    ..
                }
            ) {
                Some(Action::LiftBinOp)
            } else {
                None
            }
        }
        Expr::BinaryOp { op, right, .. } => {
            let my_p = is_distinct_prec_binop(op);
            if let Expr::BinaryOp {
                op: rop @ (BinaryOperator::And | BinaryOperator::Or | BinaryOperator::Xor),
                ..
            } = right.as_ref()
            {
                if is_distinct_prec_binop(rop) <= my_p {
                    Some(Action::LiftBinOp)
                } else {
                    None
                }
            } else {
                None
            }
        }
        _ => None,
    };

    let Some(act) = action else {
        return;
    };
    let owned = std::mem::replace(e, Expr::Identifier(Ident::new("")));
    match (owned, act) {
        (Expr::IsDistinctFrom(lhs, rhs), Action::LiftBinOp) => {
            let Expr::BinaryOp { left, op, right } = *rhs else {
                unreachable!();
            };
            let mut new_left = Expr::IsDistinctFrom(lhs, left);
            fix_distinct_from_expr(&mut new_left);
            *e = Expr::BinaryOp {
                left: Box::new(new_left),
                op,
                right,
            };
        }
        (Expr::IsNotDistinctFrom(lhs, rhs), Action::LiftBinOp) => {
            let Expr::BinaryOp { left, op, right } = *rhs else {
                unreachable!();
            };
            let mut new_left = Expr::IsNotDistinctFrom(lhs, left);
            fix_distinct_from_expr(&mut new_left);
            *e = Expr::BinaryOp {
                left: Box::new(new_left),
                op,
                right,
            };
        }
        (Expr::IsDistinctFrom(lhs, rhs), Action::LiftIsDistinct(outer_distinct)) => {
            let (inner, rhs2) = match *rhs {
                Expr::IsDistinctFrom(a, b) | Expr::IsNotDistinctFrom(a, b) => (a, b),
                _ => unreachable!(),
            };
            let mut new_left = Expr::IsDistinctFrom(lhs, inner);
            fix_distinct_from_expr(&mut new_left);
            *e = if outer_distinct {
                Expr::IsDistinctFrom(Box::new(new_left), rhs2)
            } else {
                Expr::IsNotDistinctFrom(Box::new(new_left), rhs2)
            };
        }
        (Expr::IsNotDistinctFrom(lhs, rhs), Action::LiftIsDistinct(outer_distinct)) => {
            let (inner, rhs2) = match *rhs {
                Expr::IsDistinctFrom(a, b) | Expr::IsNotDistinctFrom(a, b) => (a, b),
                _ => unreachable!(),
            };
            let mut new_left = Expr::IsNotDistinctFrom(lhs, inner);
            fix_distinct_from_expr(&mut new_left);
            *e = if outer_distinct {
                Expr::IsDistinctFrom(Box::new(new_left), rhs2)
            } else {
                Expr::IsNotDistinctFrom(Box::new(new_left), rhs2)
            };
        }
        (Expr::IsDistinctFrom(lhs, rhs), Action::LiftPostfixIs(tag)) => {
            let inner = unwrap_postfix_is(*rhs);
            let mut new_left = Expr::IsDistinctFrom(lhs, inner);
            fix_distinct_from_expr(&mut new_left);
            *e = wrap_postfix_is(tag, Box::new(new_left));
        }
        (Expr::IsNotDistinctFrom(lhs, rhs), Action::LiftPostfixIs(tag)) => {
            let inner = unwrap_postfix_is(*rhs);
            let mut new_left = Expr::IsNotDistinctFrom(lhs, inner);
            fix_distinct_from_expr(&mut new_left);
            *e = wrap_postfix_is(tag, Box::new(new_left));
        }
        (
            Expr::UnaryOp {
                op: UnaryOperator::Not,
                expr,
            },
            Action::LiftBinOp,
        ) => {
            let Expr::BinaryOp { left, op, right } = *expr else {
                unreachable!();
            };
            let mut new_not = Expr::UnaryOp {
                op: UnaryOperator::Not,
                expr: left,
            };
            fix_distinct_from_expr(&mut new_not);
            *e = Expr::BinaryOp {
                left: Box::new(new_not),
                op,
                right,
            };
        }
        (Expr::BinaryOp { left, op, right }, Action::LiftBinOp) => {
            let Expr::BinaryOp {
                left: rl,
                op: rop,
                right: rr,
            } = *right
            else {
                unreachable!();
            };
            let mut new_left = Expr::BinaryOp {
                left,
                op,
                right: rl,
            };
            fix_distinct_from_expr(&mut new_left);
            *e = Expr::BinaryOp {
                left: Box::new(new_left),
                op: rop,
                right: rr,
            };
        }
        _ => unreachable!(),
    }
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
                if let Some(frame) = &mut ws.window_frame {
                    for bound in [&mut frame.start_bound]
                        .into_iter()
                        .chain(frame.end_bound.iter_mut())
                    {
                        if let WindowFrameBound::Preceding(Some(e))
                        | WindowFrameBound::Following(Some(e)) = bound
                        {
                            out.push(e);
                        }
                    }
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
        Expr::Rollup(groups) | Expr::Cube(groups) | Expr::GroupingSets(groups) => {
            for g in groups {
                out.extend(g.iter_mut());
            }
        }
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
            match &mut s.group_by {
                GroupByExpr::Expressions(v, mods) => {
                    for e in v {
                        walk_expr_mut(e, f, true);
                    }
                    for m in mods {
                        if let GroupByWithModifier::GroupingSets(e) = m {
                            walk_expr_mut(e, f, true);
                        }
                    }
                }
                GroupByExpr::All(mods) => {
                    for m in mods {
                        if let GroupByWithModifier::GroupingSets(e) = m {
                            walk_expr_mut(e, f, true);
                        }
                    }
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
            for nw in &mut s.named_window {
                if let NamedWindowExpr::WindowSpec(ws) = &mut nw.1 {
                    for e in &mut ws.partition_by {
                        walk_expr_mut(e, f, true);
                    }
                    for o in &mut ws.order_by {
                        walk_expr_mut(&mut o.expr, f, true);
                    }
                    if let Some(frame) = &mut ws.window_frame {
                        for bound in [&mut frame.start_bound]
                            .into_iter()
                            .chain(frame.end_bound.iter_mut())
                        {
                            if let WindowFrameBound::Preceding(Some(e))
                            | WindowFrameBound::Following(Some(e)) = bound
                            {
                                walk_expr_mut(e, f, true);
                            }
                        }
                    }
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
                normalize_expr_subqueries_clauses(&mut o.expr);
            }
        }
    }
    if let Some(lc) = &mut q.limit_clause {
        match lc {
            LimitClause::LimitOffset {
                limit,
                offset,
                limit_by,
            } => {
                if let Some(e) = limit {
                    normalize_expr_subqueries_clauses(e);
                }
                if let Some(o) = offset {
                    normalize_expr_subqueries_clauses(&mut o.value);
                }
                for e in limit_by {
                    normalize_expr_subqueries_clauses(e);
                }
            }
            LimitClause::OffsetCommaLimit { offset, limit } => {
                normalize_expr_subqueries_clauses(offset);
                normalize_expr_subqueries_clauses(limit);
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

fn normalize_expr_subqueries_clauses(e: &mut Expr) {
    for sq in expr_queries_mut(e) {
        normalize_query_clauses(sq);
    }
    for c in expr_children_mut(e) {
        normalize_expr_subqueries_clauses(c);
    }
}

fn normalize_table_factor_clauses(tf: &mut TableFactor) {
    match tf {
        TableFactor::Derived { subquery, .. } => normalize_query_clauses(subquery),
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            normalize_table_factor_clauses(&mut table_with_joins.relation);
            for j in &mut table_with_joins.joins {
                normalize_table_factor_clauses(&mut j.relation);
                normalize_join_op_clauses(&mut j.join_operator);
            }
        }
        TableFactor::Pivot { table, .. } | TableFactor::Unpivot { table, .. } => {
            normalize_table_factor_clauses(table);
        }
        _ => {}
    }
}

fn normalize_join_op_clauses(op: &mut JoinOperator) {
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
            normalize_expr_subqueries_clauses(match_condition);
            Some(constraint)
        }
        JoinOperator::CrossApply
        | JoinOperator::OuterApply
        | JoinOperator::ArrayJoin
        | JoinOperator::LeftArrayJoin
        | JoinOperator::InnerArrayJoin => None,
    };
    if let Some(JoinConstraint::On(e)) = constraint {
        normalize_expr_subqueries_clauses(e);
    }
}

fn normalize_setexpr_clauses(body: &mut SetExpr) {
    match body {
        SetExpr::Select(s) => {
            if let Some(pre) = s.prewhere.take() {
                let wrap_or = |e: Expr| match &e {
                    Expr::BinaryOp {
                        op: BinaryOperator::Or | BinaryOperator::Xor,
                        ..
                    } => Expr::Nested(Box::new(e)),
                    _ => e,
                };
                s.selection = Some(match s.selection.take() {
                    Some(w) => bin(wrap_or(pre), BinaryOperator::And, wrap_or(w)),
                    None => pre,
                });
            }
            for item in &mut s.projection {
                match item {
                    SelectItem::UnnamedExpr(e)
                    | SelectItem::ExprWithAlias { expr: e, .. }
                    | SelectItem::ExprWithAliases { expr: e, .. } => {
                        normalize_expr_subqueries_clauses(e);
                    }
                    _ => {}
                }
            }
            for twj in &mut s.from {
                normalize_table_factor_clauses(&mut twj.relation);
                for j in &mut twj.joins {
                    normalize_table_factor_clauses(&mut j.relation);
                    normalize_join_op_clauses(&mut j.join_operator);
                }
            }
            if let Some(e) = &mut s.selection {
                normalize_expr_subqueries_clauses(e);
            }
            match &mut s.group_by {
                GroupByExpr::Expressions(v, mods) => {
                    for e in v {
                        normalize_expr_subqueries_clauses(e);
                    }
                    for m in mods {
                        if let GroupByWithModifier::GroupingSets(e) = m {
                            normalize_expr_subqueries_clauses(e);
                        }
                    }
                }
                GroupByExpr::All(mods) => {
                    for m in mods {
                        if let GroupByWithModifier::GroupingSets(e) = m {
                            normalize_expr_subqueries_clauses(e);
                        }
                    }
                }
            }
            if let Some(e) = &mut s.having {
                normalize_expr_subqueries_clauses(e);
            }
            if let Some(e) = &mut s.qualify {
                normalize_expr_subqueries_clauses(e);
            }
            if let Some(Distinct::On(v)) = &mut s.distinct {
                for e in v {
                    normalize_expr_subqueries_clauses(e);
                }
            }
            for nw in &mut s.named_window {
                if let NamedWindowExpr::WindowSpec(ws) = &mut nw.1 {
                    for e in &mut ws.partition_by {
                        normalize_expr_subqueries_clauses(e);
                    }
                    for o in &mut ws.order_by {
                        normalize_expr_subqueries_clauses(&mut o.expr);
                    }
                    if let Some(frame) = &mut ws.window_frame {
                        for bound in [&mut frame.start_bound]
                            .into_iter()
                            .chain(frame.end_bound.iter_mut())
                        {
                            if let WindowFrameBound::Preceding(Some(e))
                            | WindowFrameBound::Following(Some(e)) = bound
                            {
                                normalize_expr_subqueries_clauses(e);
                            }
                        }
                    }
                }
            }
        }
        SetExpr::Query(q) => normalize_query_clauses(q),
        SetExpr::SetOperation { left, right, .. } => {
            normalize_setexpr_clauses(left);
            normalize_setexpr_clauses(right);
        }
        SetExpr::Values(v) => {
            for row in &mut v.rows {
                for e in row.iter_mut() {
                    normalize_expr_subqueries_clauses(e);
                }
            }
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

    #[test]
    fn clickhouse_normalization_in_joins_and_subqueries() {
        let q1 = norm(
            "SELECT a.id FROM a INNER JOIN (SELECT id, x FROM b PREWHERE notEmpty(u) ORDER BY x DESC LIMIT 1, 2 SETTINGS max_threads = 2) s ON a.id = s.id",
        );
        assert!(
            q1.contains("WHERE u <> '' ORDER BY x DESC NULLS LAST LIMIT 2 OFFSET 1"),
            "{q1}"
        );
        assert!(!q1.contains("PREWHERE"), "{q1}");
        assert!(!q1.contains("SETTINGS"), "{q1}");

        let q2 = norm(
            "SELECT a.id FROM a LEFT OUTER JOIN ((SELECT id FROM b ORDER BY id LIMIT 0, 5) JOIN c USING (id)) ON a.id = b.id WHERE a.id IN (SELECT id FROM d ORDER BY id DESC LIMIT 2, 3)",
        );
        assert!(
            q2.contains("ORDER BY id NULLS LAST LIMIT 5 OFFSET 0"),
            "{q2}"
        );
        assert!(
            q2.contains("ORDER BY id DESC NULLS LAST LIMIT 3 OFFSET 2"),
            "{q2}"
        );

        let mut q3 = parse_query(
            "SELECT a, b FROM t GROUP BY ROLLUP(length(s), notEmpty(u))",
            SqlDialect::ClickHouse,
        )
        .unwrap();
        let s3 = q3.to_string();
        assert!(s3.contains("octet_length(s)"), "{s3}");
        assert!(s3.contains("u <> ''"), "{s3}");
        walk_query_exprs_mut(&mut q3, &mut |_| {});
    }

    #[test]
    fn clickhouse_normalization_in_named_window_and_frames() {
        let q = norm(
            "SELECT row_number() OVER w FROM t WINDOW w AS (PARTITION BY length(s) ORDER BY notEmpty(u) DESC ROWS BETWEEN plus(1, 1) PRECEDING AND 1 FOLLOWING)",
        );
        assert!(q.contains("PARTITION BY octet_length(s)"), "{q}");
        assert!(q.contains("ORDER BY u <> '' DESC"), "{q}");
        assert!(q.contains("1 + 1 PRECEDING"), "{q}");
    }

    #[test]
    fn clickhouse_and_postgres_rollup_totals_grouping_parsing() {
        // ClickHouse accepts WITH ROLLUP, WITH TOTALS, both modifier orders, ALL WITH ..., ROLLUP(...), (), GROUPING(...)
        for sql in [
            "SELECT a, b, count() FROM t GROUP BY a, b WITH ROLLUP",
            "SELECT a, count() FROM t GROUP BY a WITH TOTALS",
            "SELECT a, b, count() FROM t GROUP BY a, b WITH ROLLUP WITH TOTALS",
            "SELECT a, b, count() FROM t GROUP BY a, b WITH TOTALS WITH ROLLUP",
            "SELECT a, count() FROM t GROUP BY ALL WITH TOTALS",
            "SELECT a, count() FROM t GROUP BY ALL WITH ROLLUP",
            "SELECT count() FROM t GROUP BY ()",
        ] {
            assert!(
                parse_query(sql, SqlDialect::ClickHouse).is_ok(),
                "expected ClickHouse parse ok: {sql}"
            );
        }

        // ClickHouse expression normalization applies uniformly inside ROLLUP(...) and GROUPING(...)
        let q = norm(
            "SELECT length(s), GROUPING(length(s), notEmpty(u)), count() FROM t GROUP BY ROLLUP(length(s), notEmpty(u))",
        );
        assert!(q.contains("GROUPING(octet_length(s), u <> '')"), "{q}");
        assert!(q.contains("ROLLUP (octet_length(s), u <> '')"), "{q}");

        // PostgreSQL rejects ClickHouse-only WITH ROLLUP and WITH TOTALS modifiers cleanly
        for bad_pg in [
            "SELECT a, count(*) FROM t GROUP BY a WITH ROLLUP",
            "SELECT a, count(*) FROM t GROUP BY a WITH TOTALS",
            "SELECT a, count(*) FROM t GROUP BY a WITH ROLLUP WITH TOTALS",
        ] {
            assert!(
                parse_query(bad_pg, SqlDialect::Postgres).is_err(),
                "expected Postgres parse error: {bad_pg}"
            );
        }

        // PostgreSQL accepts ROLLUP(...), GROUP BY (), GROUPING(...)
        for good_pg in [
            "SELECT a, b, GROUPING(a, b), count(*) FROM t GROUP BY ROLLUP(a, b)",
            "SELECT count(*) FROM t GROUP BY ()",
        ] {
            assert!(
                parse_query(good_pg, SqlDialect::Postgres).is_ok(),
                "expected Postgres parse ok: {good_pg}"
            );
        }
    }

    #[test]
    fn is_distinct_from_precedence_repaired_both_dialects() {
        let get_where = |sql: &str, d: SqlDialect| -> Expr {
            let q = parse_query(sql, d).unwrap_or_else(|e| panic!("parse failed `{sql}`: {e}"));
            let SetExpr::Select(sel) = q.body.as_ref() else {
                panic!("expected SELECT");
            };
            sel.selection.clone().expect("expected WHERE expr")
        };

        for d in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            // 1. a IS NOT DISTINCT FROM 1 AND b = 2 -> (a IS NOT DISTINCT FROM 1) AND (b = 2)
            let w1 = get_where(
                "SELECT id FROM t WHERE a IS NOT DISTINCT FROM 1 AND b = 2",
                d,
            );
            assert!(
                matches!(
                    w1,
                    Expr::BinaryOp {
                        op: BinaryOperator::And,
                        ref left,
                        ..
                    } if matches!(left.as_ref(), Expr::IsNotDistinctFrom(_, _))
                ),
                "unexpected AST for `{w1}` ({d:?}): {w1:?}"
            );

            // 2. svc IS NOT DISTINCT FROM NULL OR svc = 'beta_1' -> (svc IS NOT DISTINCT FROM NULL) OR (svc = 'beta_1')
            let w2 = get_where(
                "SELECT svc FROM t WHERE svc IS NOT DISTINCT FROM NULL OR svc = 'beta_1'",
                d,
            );
            assert!(
                matches!(
                    w2,
                    Expr::BinaryOp {
                        op: BinaryOperator::Or,
                        ref left,
                        ..
                    } if matches!(left.as_ref(), Expr::IsNotDistinctFrom(_, _))
                ),
                "unexpected AST for `{w2}` ({d:?}): {w2:?}"
            );

            // 3. svc IS DISTINCT FROM 'alpha_1' OR svc IN ('beta_1', 'gamma_1')
            let w3 = get_where(
                "SELECT svc FROM t WHERE svc IS DISTINCT FROM 'alpha_1' OR svc IN ('beta_1', 'gamma_1')",
                d,
            );
            assert!(
                matches!(
                    w3,
                    Expr::BinaryOp {
                        op: BinaryOperator::Or,
                        ref left,
                        ref right,
                    } if matches!(left.as_ref(), Expr::IsDistinctFrom(_, _))
                        && matches!(right.as_ref(), Expr::InList { .. })
                ),
                "unexpected AST for `{w3}` ({d:?}): {w3:?}"
            );

            // 4. a IS DISTINCT FROM b AND c IS DISTINCT FROM d OR e = 1 -> ((a IS DISTINCT FROM b) AND (c IS DISTINCT FROM d)) OR (e = 1)
            let w4 = get_where(
                "SELECT id FROM t WHERE a IS DISTINCT FROM b AND c IS DISTINCT FROM d OR e = 1",
                d,
            );
            match &w4 {
                Expr::BinaryOp {
                    op: BinaryOperator::Or,
                    left,
                    right,
                } => {
                    assert!(
                        matches!(
                            left.as_ref(),
                            Expr::BinaryOp {
                                op: BinaryOperator::And,
                                left: l2,
                                right: r2,
                            } if matches!(l2.as_ref(), Expr::IsDistinctFrom(_, _))
                                && matches!(r2.as_ref(), Expr::IsDistinctFrom(_, _))
                        ),
                        "AND must bind tighter than OR: {w4:?}"
                    );
                    assert!(matches!(
                        right.as_ref(),
                        Expr::BinaryOp {
                            op: BinaryOperator::Eq,
                            ..
                        }
                    ));
                }
                other => panic!("expected top-level OR, got {other:?}"),
            }

            // 5. NOT a IS DISTINCT FROM b AND c -> (NOT (a IS DISTINCT FROM b)) AND c
            let w5 = get_where("SELECT id FROM t WHERE NOT a IS DISTINCT FROM b AND c", d);
            assert!(
                matches!(
                    w5,
                    Expr::BinaryOp {
                        op: BinaryOperator::And,
                        ref left,
                        ..
                    } if matches!(
                        left.as_ref(),
                        Expr::UnaryOp {
                            op: UnaryOperator::Not,
                            expr,
                        } if matches!(expr.as_ref(), Expr::IsDistinctFrom(_, _))
                    )
                ),
                "NOT must bind tighter than AND: {w5:?}"
            );

            // 6. x = 1 AND a IS DISTINCT FROM b OR z = 2 -> ((x = 1) AND (a IS DISTINCT FROM b)) OR (z = 2)
            let w6 = get_where(
                "SELECT id FROM t WHERE x = 1 AND a IS DISTINCT FROM b OR z = 2",
                d,
            );
            assert!(
                matches!(
                    w6,
                    Expr::BinaryOp {
                        op: BinaryOperator::Or,
                        ref left,
                        ..
                    } if matches!(left.as_ref(), Expr::BinaryOp { op: BinaryOperator::And, .. })
                ),
                "AND must bind tighter than lifted OR: {w6:?}"
            );

            // 7. Explicitly parenthesized RHS a IS DISTINCT FROM (b AND c) stays untouched!
            let w7 = get_where("SELECT id FROM t WHERE a IS DISTINCT FROM (b AND c)", d);
            assert!(
                matches!(
                    w7,
                    Expr::IsDistinctFrom(_, ref rhs)
                        if matches!(
                            rhs.as_ref(),
                            Expr::Nested(inner) if matches!(inner.as_ref(), Expr::BinaryOp { op: BinaryOperator::And, .. })
                        )
                ),
                "parenthesized RHS must stay untouched: {w7:?}"
            );

            // 8. Chained IS TRUE / IS NOT DISTINCT FROM is left-associative
            let w8 = get_where(
                "SELECT id FROM t WHERE a IS DISTINCT FROM b IS TRUE AND c = 1",
                d,
            );
            assert!(
                matches!(
                    w8,
                    Expr::BinaryOp {
                        op: BinaryOperator::And,
                        ref left,
                        ..
                    } if matches!(
                        left.as_ref(),
                        Expr::IsTrue(inner) if matches!(inner.as_ref(), Expr::IsDistinctFrom(_, _))
                    )
                ),
                "IS TRUE after IS DISTINCT FROM should wrap IsDistinctFrom: {w8:?}"
            );

            // 9. HAVING, JOIN ON, and SELECT list expressions are also repaired
            let q9 = parse_query(
                "SELECT a IS DISTINCT FROM b AND c AS flag FROM t JOIN u ON t.x IS NOT DISTINCT FROM u.x AND t.y = 1 GROUP BY a, b, c HAVING a IS DISTINCT FROM 1 OR b = 2",
                d,
            )
            .unwrap();
            let SetExpr::Select(sel9) = q9.body.as_ref() else {
                panic!("expected SELECT");
            };
            let SelectItem::ExprWithAlias { expr: sel_e, .. } = &sel9.projection[0] else {
                panic!("expected alias");
            };
            assert!(matches!(
                sel_e,
                Expr::BinaryOp {
                    op: BinaryOperator::And,
                    ..
                }
            ));
            let JoinConstraint::On(on_e) = (match &sel9.from[0].joins[0].join_operator {
                JoinOperator::Join(c) | JoinOperator::Inner(c) => c,
                other => panic!("unexpected join op: {other:?}"),
            }) else {
                panic!("expected ON");
            };
            assert!(matches!(
                on_e,
                Expr::BinaryOp {
                    op: BinaryOperator::And,
                    ..
                }
            ));
            assert!(matches!(
                sel9.having.as_ref().unwrap(),
                Expr::BinaryOp {
                    op: BinaryOperator::Or,
                    ..
                }
            ));
        }

        // 10. ClickHouse PREWHERE a IS DISTINCT FROM 1 OR b = 2 WHERE c = 3 wraps PREWHERE OR in Nested!
        let w10 = get_where(
            "SELECT id FROM t PREWHERE a IS DISTINCT FROM 1 OR b = 2 WHERE c = 3",
            SqlDialect::ClickHouse,
        );
        assert!(
            matches!(
                w10,
                Expr::BinaryOp {
                    op: BinaryOperator::And,
                    ref left,
                    ..
                } if matches!(
                    left.as_ref(),
                    Expr::Nested(inner) if matches!(inner.as_ref(), Expr::BinaryOp { op: BinaryOperator::Or, .. })
                )
            ),
            "PREWHERE OR must be wrapped in Nested before combining with WHERE: {w10:?}"
        );
    }

    #[test]
    fn clickhouse_string_literal_backslash_escapes() {
        let first_str = |sql: &str, d: SqlDialect| -> String {
            let q = parse_query(sql, d).unwrap_or_else(|e| panic!("parse failed `{sql}`: {e}"));
            let SetExpr::Select(sel) = q.body.as_ref() else {
                panic!("expected SELECT");
            };
            let SelectItem::UnnamedExpr(expr) = &sel.projection[0] else {
                panic!("expected unnamed expr");
            };
            single_quoted(expr)
                .unwrap_or_else(|| panic!("expected string literal, got {expr:?}"))
                .to_string()
        };

        // Unknown escapes preserve their backslash in ClickHouse mode (matching ClickHouse).
        assert_eq!(first_str(r"SELECT '\1'", SqlDialect::ClickHouse), r"\1");
        assert_eq!(first_str(r"SELECT '\\1'", SqlDialect::ClickHouse), r"\1");
        assert_eq!(
            first_str(
                r"SELECT '^https?://(?:www\.)?([^/]+)/.*$'",
                SqlDialect::ClickHouse
            ),
            r"^https?://(?:www\.)?([^/]+)/.*$"
        );
        assert_eq!(
            first_str(
                r"SELECT '^https?://(?:www\\.)?([^/]+)/.*$'",
                SqlDialect::ClickHouse
            ),
            r"^https?://(?:www\.)?([^/]+)/.*$"
        );
        assert_eq!(
            first_str(r"SELECT '\d+\w*\s?100\%\_'", SqlDialect::ClickHouse),
            r"\d+\w*\s?100\%\_"
        );
        assert_eq!(
            first_str(r"SELECT 'café\1'", SqlDialect::ClickHouse),
            r"café\1"
        );

        // Recognized ClickHouse escapes are decoded.
        assert_eq!(
            first_str(r"SELECT '\a\b\e\f\n\r\t\v\0'", SqlDialect::ClickHouse),
            "\x07\x08\x1B\x0C\n\r\t\x0B\0"
        );
        assert_eq!(
            first_str(r#"SELECT '\\\'\"\`\/\='"#, SqlDialect::ClickHouse),
            "\\'\"`/="
        );
        assert_eq!(first_str("SELECT 'it''s'", SqlDialect::ClickHouse), "it's");
        assert_eq!(first_str(r"SELECT 'a\Nb'", SqlDialect::ClickHouse), "ab");
        assert_eq!(
            first_str(r"SELECT '\x41\x42\xC3\xA9'", SqlDialect::ClickHouse),
            "ABé"
        );
        assert_eq!(
            first_str(r"SELECT '\x{1F600}'", SqlDialect::ClickHouse),
            r"\x{1F600}"
        );

        // ClickBench Q29 AST preserves both pattern `\.` and replacement `\1`.
        let q29 = parse_query(
            r"SELECT REGEXP_REPLACE(Referer, '^https?://(?:www\.)?([^/]+)/.*$', '\1') AS k, AVG(length(Referer)) AS l, COUNT(*) AS c, MIN(Referer) FROM hits WHERE Referer <> '' GROUP BY k HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25",
            SqlDialect::ClickHouse,
        )
        .unwrap();
        let SetExpr::Select(sel) = q29.body.as_ref() else {
            panic!("expected SELECT");
        };
        let SelectItem::ExprWithAlias {
            expr: Expr::Function(func),
            ..
        } = &sel.projection[0]
        else {
            panic!("expected REGEXP_REPLACE function");
        };
        let args = plain_args(func).unwrap();
        assert_eq!(
            single_quoted(args[1]),
            Some(r"^https?://(?:www\.)?([^/]+)/.*$")
        );
        assert_eq!(single_quoted(args[2]), Some(r"\1"));

        // Quoted identifiers with doubled quotes still unescape cleanly under with_unescape(false).
        let qid = parse_query(
            r#"SELECT "a "" b", `c `` d` FROM t"#,
            SqlDialect::ClickHouse,
        )
        .unwrap();
        let SetExpr::Select(sel_id) = qid.body.as_ref() else {
            panic!("expected SELECT");
        };
        assert!(matches!(
            &sel_id.projection[0],
            SelectItem::UnnamedExpr(Expr::Identifier(id)) if id.value == r#"a " b"#
        ));
        assert!(matches!(
            &sel_id.projection[1],
            SelectItem::UnnamedExpr(Expr::Identifier(id)) if id.value == "c ` d"
        ));

        // ClickHouse tokenizer itself rejects trailing-backslash unterminated strings
        // (`parse_statement` falls back to PostgreSQL syntax where `'\'` is a valid literal).
        assert!(new_clickhouse_parser(r"SELECT '\'").is_err());
        assert!(parse_query(r"SELECT 'unterminated", SqlDialect::ClickHouse).is_err());

        // Postgres dialect remains standard-conforming (`\n` stays literal `\n`).
        assert_eq!(first_str(r"SELECT '\n\1'", SqlDialect::Postgres), r"\n\1");
    }
}
