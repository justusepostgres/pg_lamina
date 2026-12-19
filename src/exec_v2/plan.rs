//! General-purpose SQL recognizer lowering single-table analytical queries
//! (`SELECT ... FROM t [WHERE ...] [ORDER BY ...] [LIMIT ...] [OFFSET ...]`)
//! into a compact native execution plan (`NativePlan`).
//!
//! Any unsupported SQL construct (joins, GROUP BY in M2, CTEs, window functions,
//! unknown expressions) returns `None` and falls back seamlessly to DataFusion.

use arrow::datatypes::Schema;
use sqlparser::{
    ast::{
        BinaryOperator, Expr as SqlExpr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident,
        ObjectName, Query, SelectItem, SetExpr, Statement, TableFactor, UnaryOperator,
        Value as SqlValue,
    },
    dialect::PostgreSqlDialect,
    parser::Parser,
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

impl CmpOp {
    pub(crate) fn negate(self) -> Self {
        match self {
            Self::Eq => Self::Neq,
            Self::Neq => Self::Eq,
            Self::Lt => Self::GtEq,
            Self::GtEq => Self::Lt,
            Self::Gt => Self::LtEq,
            Self::LtEq => Self::Gt,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) enum LikePattern {
    Contains(Vec<u8>),
    Prefix(Vec<u8>),
    Suffix(Vec<u8>),
    Exact(Vec<u8>),
}

impl LikePattern {
    /// The literal bytes of the pattern (without `%` wildcards).
    pub(crate) fn needle(&self) -> &[u8] {
        match self {
            Self::Contains(n) | Self::Prefix(n) | Self::Suffix(n) | Self::Exact(n) => n,
        }
    }

    /// A reusable matcher for this pattern (SIMD `memmem` for `%needle%`).
    pub(crate) fn matcher(&self) -> impl Fn(&[u8]) -> bool + '_ {
        let finder = memchr::memmem::Finder::new(self.needle());
        move |s: &[u8]| match self {
            Self::Contains(_) => finder.find(s).is_some(),
            Self::Prefix(p) => s.starts_with(p),
            Self::Suffix(x) => s.ends_with(x),
            Self::Exact(e) => s == e.as_slice(),
        }
    }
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
        /// Query-local per-part dictionary match masks (attached by
        /// [`crate::exec_v2::filter::attach_dict_like_masks`] before execution). Masks hold
        /// the *un-negated* pattern matches, so `negated()` can share them.
        dict_masks: Option<std::sync::Arc<crate::exec_v2::filter::DictLikeMasks>>,
    },
}

impl NativePred {
    pub(crate) fn negated(self) -> Self {
        match self {
            Self::And(l, r) => Self::Or(Box::new(l.negated()), Box::new(r.negated())),
            Self::Or(l, r) => Self::And(Box::new(l.negated()), Box::new(r.negated())),
            Self::Not(inner) => *inner,
            Self::Cmp { col, op, val } => Self::Cmp {
                col,
                op: op.negate(),
                val,
            },
            Self::Between {
                col,
                lo,
                hi,
                negated,
            } => Self::Between {
                col,
                lo,
                hi,
                negated: !negated,
            },
            Self::InList { col, vals, negated } => Self::InList {
                col,
                vals,
                negated: !negated,
            },
            Self::IsNull { col, negated } => Self::IsNull {
                col,
                negated: !negated,
            },
            Self::Like {
                col,
                pattern,
                negated,
                dict_masks,
            } => Self::Like {
                col,
                pattern,
                negated: !negated,
                dict_masks,
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AggKind {
    CountStar,
    CountNull,
    CountCol(usize),
    CountDistinct(usize),
    SumCol { col: usize, add_const: i64 },
    AvgCol { col: usize, add_const: i64 },
    AvgOctetLength(usize),
    AvgCharLength(usize),
    MinCol(usize),
    MaxCol(usize),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum GroupKeyExpr {
    Col(usize),
    ConstI64(i64),
    ColAddConst {
        col: usize,
        add: i64,
    },
    ExtractMinute(usize),
    DateTruncMinute(usize),
    RegexpReplace {
        col: usize,
        pattern: String,
        replacement: String,
    },
    CaseWhenZero {
        cond_cols: Vec<usize>,
        then_col: usize,
        else_lit: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GroupOutputRef {
    Key(usize),
    Agg(usize),
}

#[derive(Debug, Clone)]
pub(crate) struct GroupOutputItem {
    pub(crate) item_ref: GroupOutputRef,
    pub(crate) output_name: String,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum HavingPred {
    CountStarGt(u64),
    CountStarGtEq(u64),
}

#[derive(Debug, Clone)]
pub(crate) struct GroupOrderSpec {
    pub(crate) output_idx: usize,
    pub(crate) descending: bool,
    pub(crate) nulls_first: bool,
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
    GroupBy {
        group_keys: Vec<GroupKeyExpr>,
        aggs: Vec<AggItem>,
        outputs: Vec<GroupOutputItem>,
        having: Option<HavingPred>,
        order_by: Vec<GroupOrderSpec>,
        limit: Option<usize>,
        offset: usize,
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
    if parts.len() != 3
        || parts
            .iter()
            .any(|p| p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit()))
    {
        return None;
    }
    let y: i64 = parts[0].parse().ok()?;
    let m: i64 = parts[1].parse().ok()?;
    let d: i64 = parts[2].parse().ok()?;
    if y < 1 || !(1..=12).contains(&m) {
        return None;
    }
    let is_leap = (y % 4 == 0) && (y % 100 != 0 || y % 400 == 0);
    let max_day = match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap {
                29
            } else {
                28
            }
        }
        _ => return None,
    };
    if !(1..=max_day).contains(&d) {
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
    let (date_part, time_part) = s
        .split_once(' ')
        .or_else(|| s.split_once('T'))
        .or_else(|| s.split_once('t'))?;
    let days = parse_date32(date_part)? as i64;
    let time_part = time_part.trim_start();
    let (hms, frac) = match time_part.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (time_part, None),
    };
    let tp: Vec<&str> = hms.split(':').collect();
    if tp.len() != 3
        || tp
            .iter()
            .any(|p| p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit()))
    {
        return None;
    }
    let hh: i64 = tp[0].parse().ok()?;
    let mm: i64 = tp[1].parse().ok()?;
    let mut ss: i64 = tp[2].parse().ok()?;
    let valid_input_hms =
        ((0..=23).contains(&hh) && (0..=59).contains(&mm) && (0..=60).contains(&ss))
            || (hh == 24 && mm == 0 && ss == 0);
    if !valid_input_hms {
        return None;
    }
    let mut micros = 0i64;
    if let Some(f) = frac {
        if f.is_empty() || !f.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let fb = f.as_bytes();
        let mut base = 0i64;
        for i in 0..6 {
            let d = if i < fb.len() {
                (fb[i] - b'0') as i64
            } else {
                0
            };
            base = base * 10 + d;
        }
        if fb.len() > 6 {
            let d7 = fb[6];
            let round_up = if d7 > b'5' {
                true
            } else if d7 == b'5' {
                let has_nonzero_tail = fb[7..].iter().any(|&b| b != b'0');
                has_nonzero_tail || (base % 2 != 0)
            } else {
                false
            };
            if round_up {
                base += 1;
            }
        }
        if base == 1_000_000 {
            ss += 1;
            base = 0;
        }
        micros = base;
    }
    let day_micros = hh
        .checked_mul(3600)?
        .checked_add(mm.checked_mul(60)?)?
        .checked_add(ss)?
        .checked_mul(1_000_000)?
        .checked_add(micros)?;
    if day_micros > 86_400_000_000 {
        return None;
    }
    days.checked_mul(86_400_000_000)?.checked_add(day_micros)
}

fn is_pg_float_type(dt: &sqlparser::ast::DataType) -> bool {
    use sqlparser::ast::{DataType, ExactNumberInfo};
    match dt {
        DataType::Float(info) => match info {
            ExactNumberInfo::None => true,
            ExactNumberInfo::Precision(p) => (1..=53).contains(p),
            ExactNumberInfo::PrecisionAndScale(_, _) => false,
        },
        DataType::Float4
        | DataType::Float8
        | DataType::Float32
        | DataType::Float64
        | DataType::Double(ExactNumberInfo::None)
        | DataType::DoublePrecision
        | DataType::Real => true,
        _ => false,
    }
}

fn is_pg_float4_type(dt: &sqlparser::ast::DataType) -> bool {
    use sqlparser::ast::{DataType, ExactNumberInfo};
    match dt {
        DataType::Float4 | DataType::Real | DataType::Float32 => true,
        DataType::Float(ExactNumberInfo::Precision(p)) => (1..=24).contains(p),
        _ => false,
    }
}

fn has_nonzero_mantissa(s: &str) -> bool {
    for &b in s.as_bytes() {
        if matches!(b, b'e' | b'E') {
            break;
        }
        if matches!(b, b'1'..=b'9') {
            return true;
        }
    }
    false
}

fn parse_finite_f64_checked(s: &str) -> Option<f64> {
    let v = s.parse::<f64>().ok().filter(|v| v.is_finite())?;
    if v == 0.0 && has_nonzero_mantissa(s) {
        return None;
    }
    Some(v)
}

fn parse_pg_f64(s: &str) -> Option<f64> {
    let t = s.trim();
    if t.eq_ignore_ascii_case("nan")
        || t.eq_ignore_ascii_case("+nan")
        || t.eq_ignore_ascii_case("-nan")
    {
        return Some(f64::NAN);
    }
    if t.eq_ignore_ascii_case("inf")
        || t.eq_ignore_ascii_case("+inf")
        || t.eq_ignore_ascii_case("infinity")
        || t.eq_ignore_ascii_case("+infinity")
    {
        return Some(f64::INFINITY);
    }
    if t.eq_ignore_ascii_case("-inf") || t.eq_ignore_ascii_case("-infinity") {
        return Some(f64::NEG_INFINITY);
    }
    parse_finite_f64_checked(t)
}

fn unwrap_nested(mut expr: &SqlExpr) -> &SqlExpr {
    while let SqlExpr::Nested(inner) = expr {
        expr = inner;
    }
    expr
}

fn is_null_literal_expr(expr: &SqlExpr) -> bool {
    match unwrap_nested(expr) {
        SqlExpr::Value(v) => matches!(v.value, SqlValue::Null),
        SqlExpr::Cast { expr: inner, .. } => is_null_literal_expr(inner),
        _ => false,
    }
}

fn parse_signed_i64(expr: &SqlExpr) -> Option<i64> {
    match unwrap_nested(expr) {
        SqlExpr::Value(v) => match &v.value {
            SqlValue::Number(n, _) => n.parse::<i64>().ok(),
            _ => None,
        },
        SqlExpr::UnaryOp {
            op: UnaryOperator::Plus,
            expr: inner,
        } => parse_signed_i64(inner),
        SqlExpr::UnaryOp {
            op: UnaryOperator::Minus,
            expr: inner,
        } => {
            let inner = unwrap_nested(inner);
            if let SqlExpr::Value(v) = inner {
                if let SqlValue::Number(n, _) = &v.value {
                    return format!("-{n}").parse::<i64>().ok();
                }
            }
            parse_signed_i64(inner)?.checked_neg()
        }
        _ => None,
    }
}

fn parse_literal_for_type(expr: &SqlExpr, col_type: ColType) -> Option<KeyValue> {
    match expr {
        SqlExpr::Value(val) => match &val.value {
            SqlValue::Number(n, _) => match col_type {
                ColType::I16 => n.parse::<i16>().ok().map(KeyValue::I16),
                ColType::I32 => n.parse::<i32>().ok().map(KeyValue::I32),
                ColType::I64 => n.parse::<i64>().ok().map(KeyValue::I64),
                ColType::F64 => parse_finite_f64_checked(n).map(KeyValue::F64),
                _ => None,
            },
            SqlValue::SingleQuotedString(s) => match col_type {
                ColType::Utf8 => Some(KeyValue::Utf8(s.clone())),
                ColType::Date32 => parse_date32(s).map(KeyValue::Date32),
                ColType::TsMicro => parse_ts_micro(s).map(KeyValue::TsMicro),
                ColType::F64 => parse_pg_f64(s).map(KeyValue::F64),
                _ => None,
            },
            SqlValue::Boolean(b) if col_type == ColType::Bool => Some(KeyValue::Bool(*b)),
            _ => None,
        },
        SqlExpr::UnaryOp {
            op: UnaryOperator::Plus,
            expr,
        } => parse_literal_for_type(expr, col_type),
        SqlExpr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => {
            let inner = unwrap_nested(expr);
            if let SqlExpr::Value(val) = inner {
                if let SqlValue::Number(n, _) = &val.value {
                    let neg_str = format!("-{n}");
                    return match col_type {
                        ColType::I16 => neg_str.parse::<i16>().ok().map(KeyValue::I16),
                        ColType::I32 => neg_str.parse::<i32>().ok().map(KeyValue::I32),
                        ColType::I64 => neg_str.parse::<i64>().ok().map(KeyValue::I64),
                        ColType::F64 => parse_finite_f64_checked(&neg_str).map(KeyValue::F64),
                        _ => None,
                    };
                }
            }
            match parse_literal_for_type(inner, col_type)? {
                KeyValue::I16(v) => v.checked_neg().map(KeyValue::I16),
                KeyValue::I32(v) => v.checked_neg().map(KeyValue::I32),
                KeyValue::I64(v) => v.checked_neg().map(KeyValue::I64),
                KeyValue::F64(v) => Some(KeyValue::F64(-v)),
                _ => None,
            }
        }
        SqlExpr::TypedString(ts) => {
            let s = match &ts.value.value {
                SqlValue::SingleQuotedString(s) => s.as_str(),
                _ => return None,
            };
            match col_type {
                ColType::Date32 => parse_date32(s).map(KeyValue::Date32),
                ColType::TsMicro => parse_ts_micro(s).map(KeyValue::TsMicro),
                ColType::Utf8 => Some(KeyValue::Utf8(s.to_string())),
                ColType::F64 if is_pg_float_type(&ts.data_type) => {
                    let v = parse_pg_f64(s)?;
                    if is_pg_float4_type(&ts.data_type) {
                        let f32_v = v as f32;
                        if (v.is_finite() && !f32_v.is_finite()) || (v != 0.0 && f32_v == 0.0) {
                            return None;
                        }
                        Some(KeyValue::F64(f32_v as f64))
                    } else {
                        Some(KeyValue::F64(v))
                    }
                }
                _ => None,
            }
        }
        SqlExpr::Cast {
            kind: sqlparser::ast::CastKind::Cast | sqlparser::ast::CastKind::DoubleColon,
            expr,
            data_type,
            array,
            format,
        } if !*array && format.is_none() => {
            if col_type == ColType::F64 && is_pg_float_type(data_type) {
                let kv = parse_literal_for_type(expr, ColType::F64)?;
                if is_pg_float4_type(data_type) {
                    if let KeyValue::F64(v) = kv {
                        let f32_v = v as f32;
                        if (v.is_finite() && !f32_v.is_finite()) || (v != 0.0 && f32_v == 0.0) {
                            return None;
                        }
                        return Some(KeyValue::F64(f32_v as f64));
                    }
                }
                Some(kv)
            } else {
                None
            }
        }
        SqlExpr::Nested(inner) => parse_literal_for_type(inner, col_type),
        _ => None,
    }
}

fn parse_like_pattern(pat: &str) -> Option<LikePattern> {
    // Reject `_` single-char wildcard or escaped wildcards -> fall back.
    if pat.contains('_') || pat.contains('\\') {
        return None;
    }
    let bytes = pat.as_bytes();
    let starts = bytes.starts_with(b"%");
    let ends = bytes.ends_with(b"%");
    if starts && ends && bytes.iter().all(|&b| b == b'%') {
        return Some(LikePattern::Contains(Vec::new()));
    }
    let mut inner = bytes;
    if starts {
        while let Some(rest) = inner.strip_prefix(b"%") {
            inner = rest;
        }
    }
    if ends {
        while let Some(rest) = inner.strip_suffix(b"%") {
            inner = rest;
        }
    }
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
        } => Some(lower_pred(expr, schema, col_types)?.negated()),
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
                dict_masks: None,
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
    let expr = unwrap_nested(expr);
    if let Some(col) = resolve_col(schema, expr) {
        return Some((col, 0));
    }
    if let SqlExpr::BinaryOp { left, op, right } = expr {
        if matches!(op, BinaryOperator::Plus | BinaryOperator::Minus) {
            if let Some(col) = resolve_col(schema, left) {
                if matches!(col_types[col], ColType::I16 | ColType::I32 | ColType::I64) {
                    let signed = if *op == BinaryOperator::Minus {
                        if let SqlExpr::Value(v) = unwrap_nested(right) {
                            if let SqlValue::Number(n, _) = &v.value {
                                format!("-{n}").parse::<i64>().ok()?
                            } else {
                                return None;
                            }
                        } else {
                            parse_signed_i64(right)?.checked_neg()?
                        }
                    } else {
                        parse_signed_i64(right)?
                    };
                    return Some((col, signed));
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
    let SqlExpr::Function(func) = unwrap_nested(expr) else {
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
        Some(sqlparser::ast::DuplicateTreatment::Distinct)
    );
    let arg = match &arg_list.args[0] {
        FunctionArg::Unnamed(a) => a,
        _ => return None,
    };

    let (kind, default_name) = match (fname.as_str(), is_distinct, arg) {
        ("count", false, FunctionArgExpr::Wildcard) => (AggKind::CountStar, "count(*)".to_string()),
        ("count", false, FunctionArgExpr::Expr(e)) => {
            if is_null_literal_expr(e) {
                (AggKind::CountNull, format!("count({e})"))
            } else if matches!(unwrap_nested(e), SqlExpr::Value(_)) {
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
            if is_null_literal_expr(e) {
                (AggKind::CountNull, format!("count(DISTINCT {e})"))
            } else {
                let col = resolve_col(schema, e)?;
                (
                    AggKind::CountDistinct(col),
                    format!("count(DISTINCT {})", schema.field(col).name()),
                )
            }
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
            if let Some((str_col, is_char_len)) = extract_str_length_col(e, schema, col_types) {
                if is_char_len {
                    (
                        AggKind::AvgCharLength(str_col),
                        format!("avg(length({}))", schema.field(str_col).name()),
                    )
                } else {
                    (
                        AggKind::AvgOctetLength(str_col),
                        format!("avg(octet_length({}))", schema.field(str_col).name()),
                    )
                }
            } else {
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
        }
        ("min", false, FunctionArgExpr::Expr(e)) => {
            let col = resolve_col(schema, e)?;
            if col_types[col] == ColType::Bool {
                return None;
            }
            (
                AggKind::MinCol(col),
                format!("min({})", schema.field(col).name()),
            )
        }
        ("max", false, FunctionArgExpr::Expr(e)) => {
            let col = resolve_col(schema, e)?;
            if col_types[col] == ColType::Bool {
                return None;
            }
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

fn extract_str_length_col(
    expr: &SqlExpr,
    schema: &Schema,
    col_types: &[ColType],
) -> Option<(usize, bool)> {
    let SqlExpr::Function(func) = expr else {
        return None;
    };
    let fname = object_name_last(&func.name)?.to_ascii_lowercase();
    let is_char_len = match fname.as_str() {
        "octet_length" | "byte_length" => false,
        "length" | "char_length" | "character_length" => true,
        _ => return None,
    };
    let FunctionArguments::List(arg_list) = &func.args else {
        return None;
    };
    if arg_list.args.len() != 1 {
        return None;
    }
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(inner)) = &arg_list.args[0] else {
        return None;
    };
    let col = resolve_col(schema, inner)?;
    if col_types[col] == ColType::Utf8 {
        Some((col, is_char_len))
    } else {
        None
    }
}

fn lower_group_key_expr(
    expr: &SqlExpr,
    schema: &Schema,
    col_types: &[ColType],
) -> Option<(GroupKeyExpr, String)> {
    if let SqlExpr::Nested(inner) = expr {
        return lower_group_key_expr(inner, schema, col_types);
    }
    if let Some(col) = resolve_col(schema, expr) {
        return Some((GroupKeyExpr::Col(col), schema.field(col).name().clone()));
    }
    if let Some(k) = parse_signed_i64(expr) {
        return Some((GroupKeyExpr::ConstI64(k), format!("Int64({k})")));
    }
    if let Some((col, add)) = extract_col_plus_const(expr, schema, col_types) {
        if add != 0 {
            return Some((
                GroupKeyExpr::ColAddConst { col, add },
                format!("{} + Int64({add})", schema.field(col).name()),
            ));
        }
    }
    if let SqlExpr::Extract { field, expr, .. } = expr {
        if matches!(field, sqlparser::ast::DateTimeField::Minute) {
            let col = resolve_col(schema, expr)?;
            if col_types[col] == ColType::TsMicro {
                return Some((
                    GroupKeyExpr::ExtractMinute(col),
                    format!("extract(minute, {})", schema.field(col).name()),
                ));
            }
        }
    }
    if let SqlExpr::Function(func) = expr {
        let fname = object_name_last(&func.name)?.to_ascii_lowercase();
        let FunctionArguments::List(arg_list) = &func.args else {
            return None;
        };
        if fname == "date_trunc" && arg_list.args.len() == 2 {
            let FunctionArg::Unnamed(FunctionArgExpr::Expr(a0)) = &arg_list.args[0] else {
                return None;
            };
            let FunctionArg::Unnamed(FunctionArgExpr::Expr(a1)) = &arg_list.args[1] else {
                return None;
            };
            if let Some(KeyValue::Utf8(unit)) = parse_literal_for_type(a0, ColType::Utf8) {
                if unit.eq_ignore_ascii_case("minute") {
                    let col = resolve_col(schema, a1)?;
                    if col_types[col] == ColType::TsMicro {
                        return Some((
                            GroupKeyExpr::DateTruncMinute(col),
                            format!("date_trunc('minute', {})", schema.field(col).name()),
                        ));
                    }
                }
            }
        } else if fname == "regexp_replace" && arg_list.args.len() == 3 {
            let FunctionArg::Unnamed(FunctionArgExpr::Expr(a0)) = &arg_list.args[0] else {
                return None;
            };
            let FunctionArg::Unnamed(FunctionArgExpr::Expr(a1)) = &arg_list.args[1] else {
                return None;
            };
            let FunctionArg::Unnamed(FunctionArgExpr::Expr(a2)) = &arg_list.args[2] else {
                return None;
            };
            let col = resolve_col(schema, a0)?;
            if col_types[col] != ColType::Utf8 {
                return None;
            }
            let KeyValue::Utf8(pat) = parse_literal_for_type(a1, ColType::Utf8)? else {
                return None;
            };
            let KeyValue::Utf8(rep) = parse_literal_for_type(a2, ColType::Utf8)? else {
                return None;
            };
            return Some((
                GroupKeyExpr::RegexpReplace {
                    col,
                    pattern: pat,
                    replacement: rep,
                },
                format!("regexp_replace({})", schema.field(col).name()),
            ));
        }
    }
    if let SqlExpr::Case {
        operand: None,
        conditions,
        else_result,
        ..
    } = expr
    {
        if conditions.len() == 1 {
            let mut cond_cols = Vec::new();
            fn collect_zero_eqs(
                e: &SqlExpr,
                schema: &Schema,
                col_types: &[ColType],
                out: &mut Vec<usize>,
            ) -> bool {
                match e {
                    SqlExpr::Nested(inner) => collect_zero_eqs(inner, schema, col_types, out),
                    SqlExpr::BinaryOp {
                        left,
                        op: BinaryOperator::And,
                        right,
                    } => {
                        collect_zero_eqs(left, schema, col_types, out)
                            && collect_zero_eqs(right, schema, col_types, out)
                    }
                    SqlExpr::BinaryOp {
                        left,
                        op: BinaryOperator::Eq,
                        right,
                    } => {
                        let Some(c) = resolve_col(schema, left) else {
                            return false;
                        };
                        let Some(kv) = parse_literal_for_type(right, col_types[c]) else {
                            return false;
                        };
                        if kv.to_raw_i64() == Some(0) {
                            out.push(c);
                            true
                        } else {
                            false
                        }
                    }
                    _ => false,
                }
            }
            if collect_zero_eqs(&conditions[0].condition, schema, col_types, &mut cond_cols)
                && !cond_cols.is_empty()
            {
                let then_col = resolve_col(schema, &conditions[0].result)?;
                if col_types[then_col] != ColType::Utf8 {
                    return None;
                }
                let else_lit = match else_result {
                    Some(e) => match parse_literal_for_type(e, ColType::Utf8)? {
                        KeyValue::Utf8(s) => s,
                        _ => return None,
                    },
                    None => return None,
                };
                return Some((
                    GroupKeyExpr::CaseWhenZero {
                        cond_cols,
                        then_col,
                        else_lit,
                    },
                    "case".to_string(),
                ));
            }
        }
    }
    None
}

fn lower_having(expr: &SqlExpr) -> Option<HavingPred> {
    let SqlExpr::BinaryOp { left, op, right } = expr else {
        return None;
    };
    let SqlExpr::Function(func) = left.as_ref() else {
        return None;
    };
    let fname = object_name_last(&func.name)?.to_ascii_lowercase();
    if fname != "count" {
        return None;
    }
    let FunctionArguments::List(arg_list) = &func.args else {
        return None;
    };
    if arg_list.args.len() != 1 {
        return None;
    }
    if !matches!(
        arg_list.args[0],
        FunctionArg::Unnamed(FunctionArgExpr::Wildcard)
    ) {
        return None;
    }
    let n = parse_usize_expr(right)? as u64;
    match op {
        BinaryOperator::Gt => Some(HavingPred::CountStarGt(n)),
        BinaryOperator::GtEq => Some(HavingPred::CountStarGtEq(n)),
        _ => None,
    }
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
        || select.qualify.is_some()
        || !select.lateral_views.is_empty()
        || !select.named_window.is_empty()
    {
        return None;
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

    // Check if this is a GROUP BY query.
    let group_by_exprs: &[SqlExpr] = match &select.group_by {
        sqlparser::ast::GroupByExpr::Expressions(v, mods) if mods.is_empty() => v,
        _ => return None,
    };

    if !group_by_exprs.is_empty() {
        return lower_group_by_query(
            query,
            select,
            expected_table,
            schema,
            &col_types,
            filter,
            group_by_exprs,
        );
    }
    if select.having.is_some() {
        return None;
    }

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
    // Map SELECT output names/aliases -> `Some(col_idx)` when unambiguous (same underlying column),
    // or `None` when two outputs share a name for different columns (PG17 ambiguous ORDER BY error).
    let mut output_name_map: std::collections::BTreeMap<String, Option<usize>> =
        std::collections::BTreeMap::new();
    let mut record_output_name = |name: String, col: usize| {
        output_name_map
            .entry(name)
            .and_modify(|slot| {
                if *slot != Some(col) {
                    *slot = None;
                }
            })
            .or_insert(Some(col));
    };
    for item in &select.projection {
        match item {
            SelectItem::Wildcard(_) => {
                for (i, f) in schema.fields().iter().enumerate() {
                    record_output_name(f.name().clone(), i);
                    projections.push((i, f.name().clone()));
                }
            }
            SelectItem::UnnamedExpr(e) => {
                let col = resolve_col(schema, e)?;
                let name = schema.field(col).name().clone();
                record_output_name(name.clone(), col);
                projections.push((col, name));
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                let col = resolve_col(schema, expr)?;
                let name = unquote_ident(alias);
                record_output_name(name.clone(), col);
                projections.push((col, name));
            }
            _ => return None,
        }
    }
    if projections.is_empty() {
        return None;
    }

    let mut order_by = Vec::new();
    if let Some(ob) = &query.order_by {
        if let sqlparser::ast::OrderByKind::Expressions(exprs) = &ob.kind {
            for o in exprs {
                let col = if let SqlExpr::Identifier(id) = unwrap_nested(&o.expr) {
                    match output_name_map.get(&unquote_ident(id)) {
                        Some(Some(col_idx)) => *col_idx,
                        Some(None) => return None,
                        None => resolve_col(schema, &o.expr)?,
                    }
                } else {
                    resolve_col(schema, &o.expr)?
                };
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
        Some(sqlparser::ast::LimitClause::LimitOffset {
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

fn canonical_expr_key(expr: &SqlExpr, schema: &Schema) -> String {
    let expr = unwrap_nested(expr);
    if let Some(col) = resolve_col(schema, expr) {
        return format!("$col({col})");
    }
    match expr {
        SqlExpr::Value(v) => match &v.value {
            SqlValue::SingleQuotedString(s) => format!("'{}'", s.replace('\'', "''")),
            SqlValue::Number(n, _) => n.clone(),
            SqlValue::Null => "null".to_string(),
            SqlValue::Boolean(b) => b.to_string(),
            other => other.to_string(),
        },
        SqlExpr::UnaryOp { op, expr } => {
            format!("({op}{})", canonical_expr_key(expr, schema))
        }
        SqlExpr::BinaryOp { left, op, right } => {
            format!(
                "({} {op} {})",
                canonical_expr_key(left, schema),
                canonical_expr_key(right, schema)
            )
        }
        SqlExpr::Cast {
            expr, data_type, ..
        } => {
            format!(
                "cast({} as {})",
                canonical_expr_key(expr, schema),
                data_type.to_string().to_ascii_lowercase()
            )
        }
        SqlExpr::Extract { field, expr, .. } => {
            format!(
                "extract({} from {})",
                field.to_string().to_ascii_lowercase(),
                canonical_expr_key(expr, schema)
            )
        }
        SqlExpr::Function(func) => {
            let fname = object_name_last(&func.name)
                .map(|s| s.to_ascii_lowercase())
                .unwrap_or_else(|| func.name.to_string().to_ascii_lowercase());
            if let FunctionArguments::List(arg_list) = &func.args {
                let distinct = match &arg_list.duplicate_treatment {
                    Some(dt) => format!("{} ", dt.to_string().to_ascii_lowercase()),
                    None => String::new(),
                };
                let args: Vec<String> = arg_list
                    .args
                    .iter()
                    .map(|a| match a {
                        FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => "*".to_string(),
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => {
                            canonical_expr_key(e, schema)
                        }
                        other => other.to_string(),
                    })
                    .collect();
                format!("{fname}({distinct}{})", args.join(", "))
            } else {
                format!("{fname}({})", func.args)
            }
        }
        SqlExpr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            let op_s = operand
                .as_ref()
                .map(|e| canonical_expr_key(e, schema))
                .unwrap_or_default();
            let conds: Vec<String> = conditions
                .iter()
                .map(|c| {
                    format!(
                        "when {} then {}",
                        canonical_expr_key(&c.condition, schema),
                        canonical_expr_key(&c.result, schema)
                    )
                })
                .collect();
            let else_s = else_result
                .as_ref()
                .map(|e| format!(" else {}", canonical_expr_key(e, schema)))
                .unwrap_or_default();
            format!("case {op_s} {}{else_s} end", conds.join(" "))
        }
        other => other.to_string(),
    }
}

fn record_order_by_name(
    map: &mut std::collections::BTreeMap<String, Option<(usize, String)>>,
    name: String,
    out_idx: usize,
    canon_expr: String,
) {
    map.entry(name)
        .and_modify(|slot| {
            if let Some((_, prev_expr)) = slot {
                if prev_expr != &canon_expr {
                    *slot = None;
                }
            }
        })
        .or_insert(Some((out_idx, canon_expr)));
}

fn lower_group_by_query(
    query: &Query,
    select: &sqlparser::ast::Select,
    expected_table: &str,
    schema: &Schema,
    col_types: &[ColType],
    filter: Option<NativePred>,
    group_by_exprs: &[SqlExpr],
) -> Option<NativePlan> {
    // 1. Parse SELECT projection items into either group-key candidates or aggregates,
    //    recording aliases so `GROUP BY alias` and `ORDER BY alias` resolve cleanly.
    let mut group_keys: Vec<GroupKeyExpr> = Vec::new();
    let mut aggs: Vec<AggItem> = Vec::new();
    let mut outputs: Vec<GroupOutputItem> = Vec::new();
    // Explicit `AS` aliases only (used by GROUP BY fallback): `Some((idx, canon_expr))` for unique, `None` for ambiguous.
    let mut alias_to_output: std::collections::BTreeMap<String, Option<(usize, String)>> =
        std::collections::BTreeMap::new();
    // Both explicit `AS` aliases AND unnamed output column/function names (used by ORDER BY).
    let mut order_by_name_to_output: std::collections::BTreeMap<String, Option<(usize, String)>> =
        std::collections::BTreeMap::new();
    let mut expr_str_to_output: std::collections::BTreeMap<String, usize> =
        std::collections::BTreeMap::new();

    for item in &select.projection {
        let (expr, alias) = match item {
            SelectItem::UnnamedExpr(e) => (e, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias)),
            _ => return None,
        };
        let out_idx = outputs.len();
        let canon_expr = canonical_expr_key(expr, schema);
        expr_str_to_output.insert(canon_expr.clone(), out_idx);

        if let Some(agg) = lower_agg_expr(expr, alias, schema, col_types) {
            let out_name = agg.output_name.clone();
            let agg_idx = aggs.len();
            aggs.push(agg);
            outputs.push(GroupOutputItem {
                item_ref: GroupOutputRef::Agg(agg_idx),
                output_name: out_name,
            });
            if let Some(a) = alias {
                let key = unquote_ident(a);
                record_order_by_name(
                    &mut alias_to_output,
                    key.clone(),
                    out_idx,
                    canon_expr.clone(),
                );
                record_order_by_name(&mut order_by_name_to_output, key, out_idx, canon_expr);
            } else if let SqlExpr::Function(func) = unwrap_nested(expr) {
                if let Some(fname) = object_name_last(&func.name) {
                    record_order_by_name(
                        &mut order_by_name_to_output,
                        fname.to_ascii_lowercase(),
                        out_idx,
                        canon_expr,
                    );
                }
            }
        } else if let Some((gk, default_name)) = lower_group_key_expr(expr, schema, col_types) {
            let out_name = match alias {
                Some(a) => unquote_ident(a),
                None => default_name,
            };
            let key_idx = match group_keys.iter().position(|k| k == &gk) {
                Some(existing) => existing,
                None => {
                    let idx = group_keys.len();
                    group_keys.push(gk.clone());
                    idx
                }
            };
            outputs.push(GroupOutputItem {
                item_ref: GroupOutputRef::Key(key_idx),
                output_name: out_name,
            });
            if let Some(a) = alias {
                let key = unquote_ident(a);
                record_order_by_name(
                    &mut alias_to_output,
                    key.clone(),
                    out_idx,
                    canon_expr.clone(),
                );
                record_order_by_name(&mut order_by_name_to_output, key, out_idx, canon_expr);
            } else {
                let unnamed_ob_name = match &gk {
                    GroupKeyExpr::Col(col) => Some(schema.field(*col).name().clone()),
                    GroupKeyExpr::ExtractMinute(_) => Some("extract".to_string()),
                    GroupKeyExpr::DateTruncMinute(_) => Some("date_trunc".to_string()),
                    GroupKeyExpr::RegexpReplace { .. } => Some("regexp_replace".to_string()),
                    GroupKeyExpr::CaseWhenZero { .. } => Some("case".to_string()),
                    GroupKeyExpr::ConstI64(_) | GroupKeyExpr::ColAddConst { .. } => None,
                };
                if let Some(name) = unnamed_ob_name {
                    record_order_by_name(&mut order_by_name_to_output, name, out_idx, canon_expr);
                }
            }
        } else {
            return None;
        }
    }

    if group_keys.is_empty() || outputs.is_empty() {
        return None;
    }

    // 2. Resolve every GROUP BY expression (PG order: positional ordinal -> table column/expr -> unique explicit alias)
    //    and verify every non-constant SELECT key is covered by GROUP BY.
    let select_key_count = group_keys.len();
    let mut matched_keys = vec![false; select_key_count];
    for gb_expr in group_by_exprs {
        // Handle `GROUP BY <ordinal>` positional ordinal (`1..=outputs.len()`), including
        // parenthesized ordinals `(1)` / `(0)` / `(99)` and negative ordinals `-1` / `(-1)`.
        // Unary `+1` / `(+1)` is treated as a constant expression, matching PostgreSQL 17.
        match unwrap_nested(gb_expr) {
            SqlExpr::Value(v) => {
                if let SqlValue::Number(n, _) = &v.value {
                    let ord = n.parse::<usize>().ok()?;
                    if ord >= 1 && ord <= outputs.len() {
                        if let GroupOutputRef::Key(ki) = outputs[ord - 1].item_ref {
                            if ki < matched_keys.len() {
                                matched_keys[ki] = true;
                            }
                            continue;
                        }
                    }
                    return None;
                }
            }
            SqlExpr::UnaryOp {
                op: UnaryOperator::Minus,
                expr: inner,
            } => {
                if let SqlExpr::Value(v) = unwrap_nested(inner) {
                    if matches!(v.value, SqlValue::Number(_, _)) {
                        return None;
                    }
                }
            }
            _ => {}
        }
        // Table columns & expressions take precedence over SELECT aliases!
        if let Some((gk, _)) = lower_group_key_expr(gb_expr, schema, col_types) {
            if let Some(ki) = group_keys.iter().position(|k| k == &gk) {
                if ki < matched_keys.len() {
                    matched_keys[ki] = true;
                }
            } else {
                // Extra GROUP BY key not projected in SELECT (e.g., `SELECT a, count(*) FROM t GROUP BY a, b`).
                group_keys.push(gk);
            }
            continue;
        }
        // Explicit SELECT alias fallback (only when not a table column/expression)
        if let SqlExpr::Identifier(id) = gb_expr {
            let name = unquote_ident(id);
            if let Some(Some((out_idx, _))) = alias_to_output.get(&name) {
                if let GroupOutputRef::Key(ki) = outputs[*out_idx].item_ref {
                    if ki < matched_keys.len() {
                        matched_keys[ki] = true;
                    }
                    continue;
                }
            }
            return None;
        }
        return None;
    }

    // Verify all non-constant SELECT group keys were covered by GROUP BY.
    let is_col_grouped = |c: usize| -> bool {
        group_keys.iter().enumerate().any(|(j, g)| {
            matches!(g, GroupKeyExpr::Col(col) if *col == c)
                && (j >= select_key_count || matched_keys[j])
        })
    };
    for (ki, gk) in group_keys[..select_key_count].iter().enumerate() {
        if matched_keys[ki] {
            continue;
        }
        let covered = match gk {
            GroupKeyExpr::ConstI64(_) => true,
            GroupKeyExpr::Col(_) => false,
            GroupKeyExpr::ColAddConst { col, .. }
            | GroupKeyExpr::ExtractMinute(col)
            | GroupKeyExpr::DateTruncMinute(col)
            | GroupKeyExpr::RegexpReplace { col, .. } => is_col_grouped(*col),
            GroupKeyExpr::CaseWhenZero {
                cond_cols,
                then_col,
                ..
            } => cond_cols.iter().all(|c| is_col_grouped(*c)) && is_col_grouped(*then_col),
        };
        if !covered {
            return None;
        }
    }

    // 3. Optional HAVING (`HAVING COUNT(*) > N` / `>= N`).
    let having = match &select.having {
        Some(h) => Some(lower_having(h)?),
        None => None,
    };

    // 4. Optional ORDER BY referencing any output item (by alias, column name, or expression).
    let mut order_by = Vec::new();
    if let Some(ob) = &query.order_by {
        let sqlparser::ast::OrderByKind::Expressions(exprs) = &ob.kind else {
            return None;
        };
        for o in exprs {
            let descending = o.options.asc == Some(false);
            let nulls_first = o.options.nulls_first.unwrap_or(descending);

            let out_idx = if let SqlExpr::Identifier(id) = unwrap_nested(&o.expr) {
                match order_by_name_to_output.get(&unquote_ident(id)) {
                    Some(Some((idx, _))) => Some(*idx),
                    Some(None) => return None,
                    None => None,
                }
            } else {
                None
            }
            .or_else(|| {
                expr_str_to_output
                    .get(&canonical_expr_key(&o.expr, schema))
                    .copied()
            })
            .or_else(|| {
                // Match aggregate expression like `ORDER BY COUNT(*) DESC`
                let agg = lower_agg_expr(&o.expr, None, schema, col_types)?;
                outputs.iter().position(|out| {
                    if let GroupOutputRef::Agg(ai) = out.item_ref {
                        aggs[ai].kind == agg.kind
                    } else {
                        false
                    }
                })
            })
            .or_else(|| {
                // Match group key expression like `ORDER BY DATE_TRUNC('minute', EventTime)`
                let (gk, _) = lower_group_key_expr(&o.expr, schema, col_types)?;
                let ki = group_keys.iter().position(|k| k == &gk)?;
                outputs
                    .iter()
                    .position(|out| matches!(out.item_ref, GroupOutputRef::Key(i) if i == ki))
            })?;

            order_by.push(GroupOrderSpec {
                output_idx: out_idx,
                descending,
                nulls_first,
            });
        }
    }

    let (limit, offset) = match &query.limit_clause {
        None => (None, 0usize),
        Some(sqlparser::ast::LimitClause::LimitOffset {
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
        kind: NativePlanKind::GroupBy {
            group_keys,
            aggs,
            outputs,
            having,
            order_by,
            limit,
            offset,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};

    fn test_schema() -> Schema {
        Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
            Field::new("s", DataType::Int16, true),
            Field::new("bi", DataType::Int64, true),
            Field::new("f", DataType::Float64, true),
            Field::new("txt", DataType::Utf8, true),
            Field::new("d", DataType::Date32, true),
            Field::new(
                "ts",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None),
                true,
            ),
        ])
    }

    #[test]
    fn test_not_pushdown_3vl_demorgan() {
        let schema = test_schema();
        let p = try_lower_sql("SELECT count(*) FROM t WHERE NOT (a = 0)", "t", &schema)
            .unwrap()
            .filter
            .unwrap();
        assert!(matches!(
            p,
            NativePred::Cmp {
                col: 0,
                op: CmpOp::Neq,
                val: KeyValue::I32(0)
            }
        ));

        let p2 = try_lower_sql("SELECT count(*) FROM t WHERE NOT (a > 1)", "t", &schema)
            .unwrap()
            .filter
            .unwrap();
        assert!(matches!(
            p2,
            NativePred::Cmp {
                col: 0,
                op: CmpOp::LtEq,
                val: KeyValue::I32(1)
            }
        ));

        let p3 = try_lower_sql(
            "SELECT count(*) FROM t WHERE NOT (a = 1 AND b = 2)",
            "t",
            &schema,
        )
        .unwrap()
        .filter
        .unwrap();
        assert!(matches!(p3, NativePred::Or(_, _)));

        let p4 = try_lower_sql(
            "SELECT count(*) FROM t WHERE NOT (a = 1 OR b = 2)",
            "t",
            &schema,
        )
        .unwrap()
        .filter
        .unwrap();
        assert!(matches!(p4, NativePred::And(_, _)));

        let p5 = try_lower_sql(
            "SELECT count(*) FROM t WHERE NOT (a IN (1, 2))",
            "t",
            &schema,
        )
        .unwrap()
        .filter
        .unwrap();
        assert!(matches!(p5, NativePred::InList { negated: true, .. }));

        let p6 = try_lower_sql(
            "SELECT count(*) FROM t WHERE NOT (a BETWEEN 1 AND 5)",
            "t",
            &schema,
        )
        .unwrap()
        .filter
        .unwrap();
        assert!(matches!(p6, NativePred::Between { negated: true, .. }));

        let p7 = try_lower_sql(
            "SELECT count(*) FROM t WHERE NOT (txt LIKE '%foo%')",
            "t",
            &schema,
        )
        .unwrap()
        .filter
        .unwrap();
        assert!(matches!(p7, NativePred::Like { negated: true, .. }));

        let p8 = try_lower_sql("SELECT count(*) FROM t WHERE NOT (a IS NULL)", "t", &schema)
            .unwrap()
            .filter
            .unwrap();
        assert!(matches!(p8, NativePred::IsNull { negated: true, .. }));

        let p9 = try_lower_sql(
            "SELECT count(*) FROM t WHERE NOT (a IS NOT NULL)",
            "t",
            &schema,
        )
        .unwrap()
        .filter
        .unwrap();
        assert!(matches!(p9, NativePred::IsNull { negated: false, .. }));
    }

    #[test]
    fn test_count_null_and_count_literal_lowering() {
        let schema = test_schema();
        for sql in [
            "SELECT count(NULL) FROM t",
            "SELECT count((NULL)) FROM t",
            "SELECT count(NULL::int) FROM t",
            "SELECT count(DISTINCT NULL) FROM t",
            "SELECT count(DISTINCT NULL::int) FROM t",
        ] {
            let plan = try_lower_sql(sql, "t", &schema).unwrap();
            let NativePlanKind::UngroupedAgg { aggs } = plan.kind else {
                panic!("expected ungrouped agg for {sql}");
            };
            assert!(matches!(aggs[0].kind, AggKind::CountNull), "sql={sql}");
        }
        for sql in [
            "SELECT count(1) FROM t",
            "SELECT count('x') FROM t",
            "SELECT count((1)) FROM t",
        ] {
            let plan = try_lower_sql(sql, "t", &schema).unwrap();
            let NativePlanKind::UngroupedAgg { aggs } = plan.kind else {
                panic!("expected ungrouped agg for {sql}");
            };
            assert!(matches!(aggs[0].kind, AggKind::CountStar), "sql={sql}");
        }
    }

    #[test]
    fn test_min_signed_integers_and_float_casts() {
        let schema = test_schema();
        assert!(try_lower_sql("SELECT count(*) FROM t WHERE s = -32768", "t", &schema).is_some());
        assert!(try_lower_sql("SELECT count(*) FROM t WHERE s = -(32768)", "t", &schema).is_some());
        assert!(
            try_lower_sql("SELECT count(*) FROM t WHERE a = -2147483648", "t", &schema).is_some()
        );
        assert!(try_lower_sql(
            "SELECT count(*) FROM t WHERE bi = -9223372036854775808",
            "t",
            &schema
        )
        .is_some());
        assert!(try_lower_sql(
            "SELECT sum(bi + (-9223372036854775808)) FROM t",
            "t",
            &schema
        )
        .is_some());
        assert!(try_lower_sql(
            "SELECT -9223372036854775808, count(*) FROM t GROUP BY 1",
            "t",
            &schema
        )
        .is_some());

        // Out-of-range integers must return None
        assert!(try_lower_sql("SELECT count(*) FROM t WHERE s = -32769", "t", &schema).is_none());
        assert!(
            try_lower_sql("SELECT count(*) FROM t WHERE s = -(-32768)", "t", &schema).is_none()
        );
        assert!(
            try_lower_sql("SELECT count(*) FROM t WHERE a = -2147483649", "t", &schema).is_none()
        );
        assert!(try_lower_sql(
            "SELECT count(*) FROM t WHERE bi = -9223372036854775809",
            "t",
            &schema
        )
        .is_none());

        // Float casts & string literals
        assert!(try_lower_sql(
            "SELECT count(*) FROM t WHERE f = 'NaN'::double precision",
            "t",
            &schema
        )
        .is_some());
        assert!(try_lower_sql(
            "SELECT count(*) FROM t WHERE f = 'Infinity'::float8",
            "t",
            &schema
        )
        .is_some());
        assert!(try_lower_sql(
            "SELECT count(*) FROM t WHERE f = '-Infinity'::double precision",
            "t",
            &schema
        )
        .is_some());
        assert!(try_lower_sql(
            "SELECT count(*) FROM t WHERE f IN ('NaN', -0.0, +'Infinity'::float8)",
            "t",
            &schema
        )
        .is_some());
    }

    #[test]
    fn test_group_by_validation_and_precedence() {
        let schema = test_schema();
        // Missing SELECT column in GROUP BY
        assert!(try_lower_sql("SELECT b, s, count(*) FROM t GROUP BY b", "t", &schema).is_none());
        // Table column `s` takes precedence over alias `k AS s`
        assert!(try_lower_sql("SELECT a AS s, count(*) FROM t GROUP BY s", "t", &schema).is_none());
        assert!(try_lower_sql(
            "SELECT a + 1 AS s, count(*) FROM t GROUP BY s",
            "t",
            &schema
        )
        .is_none());
        // Ambiguous alias
        assert!(try_lower_sql(
            "SELECT a AS x, b AS x, count(*) FROM t GROUP BY x",
            "t",
            &schema
        )
        .is_none());
        // Invalid ordinals
        assert!(try_lower_sql("SELECT a, count(*) FROM t GROUP BY 0", "t", &schema).is_none());
        assert!(try_lower_sql("SELECT a, count(*) FROM t GROUP BY 99", "t", &schema).is_none());
        assert!(try_lower_sql("SELECT a, count(*) FROM t GROUP BY 2", "t", &schema).is_none());
        // ORDER BY unprojected key
        assert!(try_lower_sql(
            "SELECT a, count(*) FROM t GROUP BY a ORDER BY b",
            "t",
            &schema
        )
        .is_none());

        // Valid extra GROUP BY key (T2-75)
        let p_extra = try_lower_sql(
            "SELECT a, count(*) AS c FROM t GROUP BY a, b ORDER BY a, c",
            "t",
            &schema,
        )
        .unwrap();
        if let NativePlanKind::GroupBy {
            group_keys,
            outputs,
            ..
        } = p_extra.kind
        {
            assert_eq!(group_keys.len(), 2);
            assert_eq!(outputs.len(), 2);
        } else {
            panic!("expected GroupBy");
        }

        // Valid unique alias for computed expression
        assert!(try_lower_sql(
            "SELECT a + 1 AS a_plus, count(*) FROM t GROUP BY a_plus",
            "t",
            &schema
        )
        .is_some());
        // Valid ordinal
        assert!(try_lower_sql("SELECT s, count(*) FROM t GROUP BY 1", "t", &schema).is_some());
        // ORDER BY alias resolves to outputs[0]
        let p_ob = try_lower_sql(
            "SELECT a AS b, count(*) FROM t GROUP BY a ORDER BY b",
            "t",
            &schema,
        )
        .unwrap();
        if let NativePlanKind::GroupBy { order_by, .. } = p_ob.kind {
            assert_eq!(order_by[0].output_idx, 0);
        } else {
            panic!("expected GroupBy");
        }
    }

    #[test]
    fn test_like_percent_patterns() {
        for pat in ["%", "%%", "%%%"] {
            assert!(
                matches!(parse_like_pattern(pat), Some(LikePattern::Contains(v)) if v.is_empty()),
                "pat={pat}"
            );
        }
        assert!(matches!(parse_like_pattern("foo%%"), Some(LikePattern::Prefix(v)) if v == b"foo"));
        assert!(matches!(parse_like_pattern("%%foo"), Some(LikePattern::Suffix(v)) if v == b"foo"));
        assert!(
            matches!(parse_like_pattern("%%foo%%"), Some(LikePattern::Contains(v)) if v == b"foo")
        );
        assert!(matches!(parse_like_pattern(""), Some(LikePattern::Exact(v)) if v.is_empty()));
        assert!(parse_like_pattern("%a%b%").is_none());
        assert!(parse_like_pattern("_a").is_none());
    }

    #[test]
    fn test_strict_date_and_ts_validation() {
        assert!(parse_date32("2024-02-29").is_some());
        assert!(parse_date32("2000-02-29").is_some());
        for bad in [
            "2023-02-29",
            "1900-02-29",
            "2024-02-30",
            "2024-02-31",
            "2024-04-31",
            "2024-06-31",
            "2024-09-31",
            "2024-11-31",
            "2024-00-01",
            "2024-13-01",
            "2024-01-00",
            "2024-01-32",
            "0000-01-01",
        ] {
            assert!(parse_date32(bad).is_none(), "expected None for {bad}");
        }

        assert!(parse_ts_micro("2024-02-29 23:59:59.999999").is_some());
        assert!(parse_ts_micro("2024-02-29T12:00:00").is_some());
        assert!(parse_ts_micro("2024-01-01 24:00:00").is_some());
        assert_eq!(
            parse_ts_micro("2024-01-01 23:59:60"),
            parse_ts_micro("2024-01-02 00:00:00")
        );
        for bad in [
            "2024-01-01 24:00:01",
            "2024-01-01 25:00:00",
            "2024-01-01 23:60:00",
            "2024-01-01 23:59:61",
            "2024-01-01 24:00:00.0000006",
            "2024-01-01 24:00:00.00000051",
            "2024-01-01 12:00:00.abc",
            "2024-01-01 +12:00:00",
        ] {
            assert!(parse_ts_micro(bad).is_none(), "expected None for {bad}");
        }
    }

    #[test]
    fn test_scan_select_order_by_aliases_and_ambiguity() {
        let schema = test_schema();
        // Swapped output aliases: ORDER BY must follow output aliases first (`b`->col 0, `a`->col 1)
        let p = try_lower_sql(
            "SELECT a AS b, b AS a FROM t ORDER BY a NULLS LAST, b NULLS LAST",
            "t",
            &schema,
        )
        .unwrap();
        let NativePlanKind::ScanSelect { order_by, .. } = p.kind else {
            panic!("expected ScanSelect");
        };
        assert_eq!(order_by[0].col, 1);
        assert_eq!(order_by[1].col, 0);

        // Parenthesized output alias also follows output alias
        let p_paren =
            try_lower_sql("SELECT a AS b, b AS a FROM t ORDER BY (a)", "t", &schema).unwrap();
        let NativePlanKind::ScanSelect {
            order_by: ob_paren, ..
        } = p_paren.kind
        else {
            panic!("expected ScanSelect");
        };
        assert_eq!(ob_paren[0].col, 1);

        // Qualified table column bypasses output aliases
        let p_qual =
            try_lower_sql("SELECT a AS b, b AS a FROM t ORDER BY t.a", "t", &schema).unwrap();
        let NativePlanKind::ScanSelect {
            order_by: ob_qual, ..
        } = p_qual.kind
        else {
            panic!("expected ScanSelect");
        };
        assert_eq!(ob_qual[0].col, 0);

        // Unprojected table column fallback works
        let p_unproj = try_lower_sql("SELECT a AS b FROM t ORDER BY a", "t", &schema).unwrap();
        let NativePlanKind::ScanSelect {
            order_by: ob_unproj,
            ..
        } = p_unproj.kind
        else {
            panic!("expected ScanSelect");
        };
        assert_eq!(ob_unproj[0].col, 0);

        // Duplicate identical output columns/aliases are unambiguous in PG17
        assert!(try_lower_sql("SELECT a, a FROM t ORDER BY a", "t", &schema).is_some());
        assert!(try_lower_sql("SELECT a, a AS a FROM t ORDER BY a", "t", &schema).is_some());
        assert!(try_lower_sql("SELECT a AS x, a AS x FROM t ORDER BY x", "t", &schema).is_some());
        assert!(try_lower_sql("SELECT *, a FROM t ORDER BY a", "t", &schema).is_some());

        // Conflicting output names for different columns are ambiguous -> None
        assert!(try_lower_sql("SELECT a, b AS a FROM t ORDER BY a", "t", &schema).is_none());
        assert!(try_lower_sql("SELECT a, b AS a FROM t ORDER BY (a)", "t", &schema).is_none());
        assert!(try_lower_sql("SELECT a AS x, b AS x FROM t ORDER BY x", "t", &schema).is_none());
        assert!(try_lower_sql("SELECT *, a AS b FROM t ORDER BY b", "t", &schema).is_none());
    }

    #[test]
    fn test_group_by_order_by_unnamed_and_alias_ambiguity() {
        let schema = test_schema();
        // Collisions between unnamed output and explicit alias must be rejected in ORDER BY
        assert!(try_lower_sql(
            "SELECT a, b AS a, count(*) AS c FROM t GROUP BY a, b ORDER BY a",
            "t",
            &schema
        )
        .is_none());
        assert!(try_lower_sql(
            "SELECT a, count(*) AS a FROM t GROUP BY a ORDER BY a",
            "t",
            &schema
        )
        .is_none());
        assert!(try_lower_sql(
            "SELECT a, count(*) AS a FROM t GROUP BY a ORDER BY (a)",
            "t",
            &schema
        )
        .is_none());
        assert!(try_lower_sql(
            "SELECT a + 0 AS a, a, count(*) FROM t GROUP BY a ORDER BY a",
            "t",
            &schema
        )
        .is_none());
        assert!(try_lower_sql(
            "SELECT count(*), a AS count FROM t GROUP BY a ORDER BY count",
            "t",
            &schema
        )
        .is_none());

        // Duplicate identical expressions remain unambiguous (matches PG17)
        assert!(try_lower_sql(
            "SELECT a, a, count(*) FROM t GROUP BY a ORDER BY a",
            "t",
            &schema
        )
        .is_some());
        assert!(try_lower_sql(
            "SELECT a, a AS a, count(*) FROM t GROUP BY a ORDER BY a",
            "t",
            &schema
        )
        .is_some());
        assert!(try_lower_sql(
            "SELECT count(*) AS c, count(*) AS c, a FROM t GROUP BY a ORDER BY c",
            "t",
            &schema
        )
        .is_some());

        // Qualified ORDER BY bypasses output name ambiguity and resolves to table col
        assert!(try_lower_sql(
            "SELECT a, count(*) AS a FROM t GROUP BY a ORDER BY t.a",
            "t",
            &schema
        )
        .is_some());
    }

    #[test]
    fn test_ts_micro_rounding_and_24h() {
        // Mid-second rounding (including PG17 round-half-to-even ties)
        assert_eq!(
            parse_ts_micro("2024-01-01 12:00:00.1234567"),
            parse_ts_micro("2024-01-01 12:00:00.123457")
        );
        assert_eq!(
            parse_ts_micro("2024-01-01 12:00:00.1234564"),
            parse_ts_micro("2024-01-01 12:00:00.123456")
        );
        assert_eq!(
            parse_ts_micro("2024-01-01 12:00:00.1234565"),
            parse_ts_micro("2024-01-01 12:00:00.123456")
        );
        assert_eq!(
            parse_ts_micro("2024-01-01 12:00:00.1234575"),
            parse_ts_micro("2024-01-01 12:00:00.123458")
        );
        assert_eq!(
            parse_ts_micro("2024-01-01 12:00:00.1234565001"),
            parse_ts_micro("2024-01-01 12:00:00.123457")
        );

        // Second & midnight rollover
        assert_eq!(
            parse_ts_micro("2024-01-01 12:00:00.9999999"),
            parse_ts_micro("2024-01-01 12:00:01")
        );
        assert_eq!(
            parse_ts_micro("2024-01-01 23:59:59.9999999"),
            parse_ts_micro("2024-01-02 00:00:00")
        );
        assert_eq!(
            parse_ts_micro("2024-01-01 23:59:59.9999995"),
            parse_ts_micro("2024-01-02 00:00:00")
        );
        assert_eq!(
            parse_ts_micro("2024-12-31 23:59:59.9999999"),
            parse_ts_micro("2025-01-01 00:00:00")
        );

        // 24:00:00 boundary rounding
        assert_eq!(
            parse_ts_micro("2024-01-01 24:00:00.0000001"),
            parse_ts_micro("2024-01-02 00:00:00")
        );
        assert_eq!(
            parse_ts_micro("2024-01-01 24:00:00.0000005"),
            parse_ts_micro("2024-01-02 00:00:00")
        );
    }

    #[test]
    fn test_f64_f32_underflow_rejection() {
        let schema = test_schema();
        // Underflow with non-zero mantissa must be rejected (None)
        for bad in [
            "SELECT count(*) FROM t WHERE f = '1e-400'::float8",
            "SELECT count(*) FROM t WHERE f = '-1e-400'::float8",
            "SELECT count(*) FROM t WHERE f = '1e-324'::float8",
            "SELECT count(*) FROM t WHERE f = '2.4e-324'::float8",
            "SELECT count(*) FROM t WHERE f = 1e-400",
            "SELECT count(*) FROM t WHERE f = -1e-400",
            "SELECT count(*) FROM t WHERE f = '1e-50'::float4",
            "SELECT count(*) FROM t WHERE f = 1e-50::real",
        ] {
            assert!(try_lower_sql(bad, "t", &schema).is_none(), "bad={bad}");
        }

        // Genuine zero / smallest subnormal must remain accepted
        for good in [
            "SELECT count(*) FROM t WHERE f = '0'::float8",
            "SELECT count(*) FROM t WHERE f = '0.0'::float8",
            "SELECT count(*) FROM t WHERE f = '-0.0'::float8",
            "SELECT count(*) FROM t WHERE f = '0e-400'::float8",
            "SELECT count(*) FROM t WHERE f = '-0e-400'::float8",
            "SELECT count(*) FROM t WHERE f = 0e-400",
            "SELECT count(*) FROM t WHERE f = '5e-324'::float8",
            "SELECT count(*) FROM t WHERE f = '0e-50'::float4",
            "SELECT count(*) FROM t WHERE f = '1e-45'::float4",
        ] {
            assert!(try_lower_sql(good, "t", &schema).is_some(), "good={good}");
        }
    }

    #[test]
    fn test_group_by_order_by_agg_expr_matching() {
        let schema = test_schema();
        // Alias "min(a)" on min(s) must NOT hijack ORDER BY min(a) when min(t.a) is present
        let p = try_lower_sql(
            "SELECT a, min(s) AS \"min(a)\", min(t.a) AS c FROM t GROUP BY a ORDER BY min(a) NULLS LAST, a NULLS LAST",
            "t",
            &schema,
        )
        .unwrap();
        let NativePlanKind::GroupBy { order_by, .. } = p.kind else {
            panic!("expected GroupBy");
        };
        assert_eq!(order_by[0].output_idx, 2);

        // When min(a) is NOT projected, ORDER BY min(a) must return None (never sort by min(s))
        assert!(try_lower_sql(
            "SELECT a, min(s) AS \"min(a)\" FROM t GROUP BY a ORDER BY min(a) NULLS LAST, a NULLS LAST",
            "t",
            &schema,
        )
        .is_none());

        // Quoted identifier ORDER BY "min(a)" resolves to the alias
        let p_alias = try_lower_sql(
            "SELECT a, min(s) AS \"min(a)\" FROM t GROUP BY a ORDER BY \"min(a)\" NULLS LAST, a NULLS LAST",
            "t",
            &schema,
        )
        .unwrap();
        let NativePlanKind::GroupBy { order_by: ob_a, .. } = p_alias.kind else {
            panic!("expected GroupBy");
        };
        assert_eq!(ob_a[0].output_idx, 1);

        // Standard ORDER BY min(s) when aliased as x
        let p_min_s = try_lower_sql(
            "SELECT a, min(s) AS x FROM t GROUP BY a ORDER BY min(s)",
            "t",
            &schema,
        )
        .unwrap();
        let NativePlanKind::GroupBy {
            order_by: ob_ms, ..
        } = p_min_s.kind
        else {
            panic!("expected GroupBy");
        };
        assert_eq!(ob_ms[0].output_idx, 1);

        // count(a) and sum(a) also match exact AggKind, not output_name
        let p_cnt = try_lower_sql(
            "SELECT a, count(s) AS \"count(a)\", count(t.a) AS c FROM t GROUP BY a ORDER BY count(a), a",
            "t",
            &schema,
        )
        .unwrap();
        let NativePlanKind::GroupBy { order_by: ob_c, .. } = p_cnt.kind else {
            panic!("expected GroupBy");
        };
        assert_eq!(ob_c[0].output_idx, 2);

        let p_sum = try_lower_sql(
            "SELECT a, sum(s) AS \"sum(a)\", sum(t.a) AS c FROM t GROUP BY a ORDER BY sum(a), a",
            "t",
            &schema,
        )
        .unwrap();
        let NativePlanKind::GroupBy { order_by: ob_s, .. } = p_sum.kind else {
            panic!("expected GroupBy");
        };
        assert_eq!(ob_s[0].output_idx, 2);

        // Parenthesized arg min((a)) and outer parens (min(a))
        for sql in [
            "SELECT a, min(s) AS \"min(a)\", min(t.a) AS c FROM t GROUP BY a ORDER BY min((a))",
            "SELECT a, min(s) AS \"min(a)\", min(t.a) AS c FROM t GROUP BY a ORDER BY (min(a))",
        ] {
            let p_par = try_lower_sql(sql, "t", &schema).unwrap();
            let NativePlanKind::GroupBy { order_by: ob_p, .. } = p_par.kind else {
                panic!("expected GroupBy for {sql}");
            };
            assert_eq!(ob_p[0].output_idx, 2, "sql={sql}");
        }
    }

    #[test]
    fn test_group_by_order_by_syntactic_ambiguity_and_case() {
        let schema = test_schema();
        // Distinct expressions folded to the same AggKind must still be rejected as ambiguous
        for bad in [
            "SELECT a, sum(s), sum(s + 0) FROM t GROUP BY a ORDER BY sum",
            "SELECT a, count(*), count(1) FROM t GROUP BY a ORDER BY count",
            "SELECT a, count(NULL), count(DISTINCT NULL) FROM t GROUP BY a ORDER BY count",
            "SELECT a, count(s), count(DISTINCT s) FROM t GROUP BY a ORDER BY count",
            // Unnamed CASE collides with AS "case" and with distinct CASE
            "SELECT a, a + 1 AS \"case\", CASE WHEN a = 0 THEN txt ELSE 'x' END, count(*) AS c FROM t GROUP BY a, txt ORDER BY \"case\"",
            "SELECT a, CASE WHEN a = 0 THEN txt ELSE 'x' END, CASE WHEN a = 0 THEN txt ELSE 'X' END, count(*) FROM t GROUP BY a, txt ORDER BY \"case\"",
        ] {
            assert!(try_lower_sql(bad, "t", &schema).is_none(), "bad={bad}");
        }

        // Syntactically identical / equivalent Var & parens remain unambiguous
        for good in [
            "SELECT a, count(*), count(*) FROM t GROUP BY a ORDER BY count",
            "SELECT a, a, a, count(*) FROM t GROUP BY a ORDER BY a",
            "SELECT t.a, a, count(*) FROM t GROUP BY a ORDER BY a",
            "SELECT a, min(t.a), min(a) FROM t GROUP BY a ORDER BY min",
            "SELECT a, min((a)), min(a) FROM t GROUP BY a ORDER BY min",
            "SELECT a, CASE WHEN a = 0 THEN txt ELSE 'x' END, CASE WHEN a = 0 THEN txt ELSE 'x' END, count(*) FROM t GROUP BY a, txt ORDER BY \"case\"",
        ] {
            assert!(try_lower_sql(good, "t", &schema).is_some(), "good={good}");
        }

        // Single unnamed CASE resolves ORDER BY "case" to outputs[1]
        let p_case = try_lower_sql(
            "SELECT a, CASE WHEN a = 0 THEN txt ELSE 'x' END, count(*) FROM t GROUP BY a, txt ORDER BY \"case\"",
            "t",
            &schema,
        )
        .unwrap();
        let NativePlanKind::GroupBy { order_by, .. } = p_case.kind else {
            panic!("expected GroupBy");
        };
        assert_eq!(order_by[0].output_idx, 1);
    }

    #[test]
    fn test_float_precision_bounds() {
        let schema = test_schema();
        for bad in [
            "SELECT count(*) FROM t WHERE f = '1e-50'::float(24)",
            "SELECT count(*) FROM t WHERE f = '1e40'::float(24)",
            "SELECT count(*) FROM t WHERE f = '-1e40'::float(24)",
            "SELECT count(*) FROM t WHERE f = '1e-50'::float(1)",
            "SELECT count(*) FROM t WHERE f = '1e40'::float(1)",
            "SELECT count(*) FROM t WHERE f = 1e-50::float(24)",
            "SELECT count(*) FROM t WHERE f = '1.5'::float(0)",
            "SELECT count(*) FROM t WHERE f = '1.5'::float(54)",
            "SELECT count(*) FROM t WHERE f = '1.5'::float(24, 2)",
            "SELECT count(*) FROM t WHERE f = '1e-400'::float(25)",
            "SELECT count(*) FROM t WHERE f = '1e-400'::float",
        ] {
            assert!(try_lower_sql(bad, "t", &schema).is_none(), "bad={bad}");
        }

        for good in [
            "SELECT count(*) FROM t WHERE f = '1e-45'::float(24)",
            "SELECT count(*) FROM t WHERE f = '1e-45'::float(1)",
            "SELECT count(*) FROM t WHERE f = '1e-50'::float(25)",
            "SELECT count(*) FROM t WHERE f = '1e40'::float(25)",
            "SELECT count(*) FROM t WHERE f = '1e-50'::float(53)",
            "SELECT count(*) FROM t WHERE f = '1e-50'::float",
            "SELECT count(*) FROM t WHERE f = 'NaN'::float(24)",
            "SELECT count(*) FROM t WHERE f = 'Infinity'::float(24)",
            "SELECT count(*) FROM t WHERE f = '-0.0'::float(24)",
        ] {
            assert!(try_lower_sql(good, "t", &schema).is_some(), "good={good}");
        }
    }

    #[test]
    fn test_extract_col_plus_const_i64_min_boundary() {
        let schema = test_schema();
        let p = try_lower_sql(
            "SELECT bi - 9223372036854775808, count(*) FROM t GROUP BY bi - 9223372036854775808",
            "t",
            &schema,
        )
        .unwrap();
        let NativePlanKind::GroupBy { group_keys, .. } = p.kind else {
            panic!("expected GroupBy");
        };
        assert!(matches!(
            group_keys[0],
            GroupKeyExpr::ColAddConst { add: i64::MIN, .. }
        ));

        let p_paren = try_lower_sql(
            "SELECT bi - (9223372036854775808), count(*) FROM t GROUP BY bi - (9223372036854775808)",
            "t",
            &schema,
        )
        .unwrap();
        let NativePlanKind::GroupBy {
            group_keys: gk2, ..
        } = p_paren.kind
        else {
            panic!("expected GroupBy");
        };
        assert!(matches!(
            gk2[0],
            GroupKeyExpr::ColAddConst { add: i64::MIN, .. }
        ));

        // Negating i64::MIN overflows i64 and must be rejected
        assert!(try_lower_sql(
            "SELECT bi - (-9223372036854775808), count(*) FROM t GROUP BY bi - (-9223372036854775808)",
            "t",
            &schema,
        )
        .is_none());
    }

    #[test]
    fn test_m5_group_by_ordinals_bool_minmax_and_leap_seconds() {
        let mut fields = test_schema().fields().to_vec();
        fields.push(std::sync::Arc::new(Field::new(
            "flag",
            DataType::Boolean,
            true,
        )));
        let schema = Schema::new(fields);

        // BUG-M5-04: negative / zero / out-of-range / parenthesized ordinals
        for bad in [
            "SELECT -1 AS k, count(*) FROM t GROUP BY -1",
            "SELECT -1 AS k, count(*) FROM t GROUP BY (-1)",
            "SELECT -1 AS k, count(*) FROM t GROUP BY -(1)",
            "SELECT 0 AS k, count(*) FROM t GROUP BY 0",
            "SELECT 0 AS k, count(*) FROM t GROUP BY (0)",
            "SELECT 99 AS k, count(*) FROM t GROUP BY 99",
            "SELECT 99 AS k, count(*) FROM t GROUP BY (99)",
            "SELECT a, count(*) FROM t GROUP BY +1",
            "SELECT a, count(*) FROM t GROUP BY (+1)",
            "SELECT -1.0 AS k, count(*) FROM t GROUP BY -1.0",
        ] {
            assert!(try_lower_sql(bad, "t", &schema).is_none(), "bad={bad}");
        }
        for good in [
            "SELECT a, count(*) FROM t GROUP BY (1)",
            "SELECT 1 AS k, count(*) FROM t GROUP BY +1",
            "SELECT 1 AS k, count(*) FROM t GROUP BY (+1)",
            "SELECT -1 AS k, count(*) FROM t GROUP BY 1",
        ] {
            assert!(try_lower_sql(good, "t", &schema).is_some(), "good={good}");
        }

        // BUG-M5-06: MIN(boolean) and MAX(boolean) must be rejected
        for bad in [
            "SELECT min(flag) FROM t",
            "SELECT max(flag) FROM t",
            "SELECT a, min(flag) FROM t GROUP BY a",
            "SELECT a, max(flag) FROM t GROUP BY a",
        ] {
            assert!(try_lower_sql(bad, "t", &schema).is_none(), "bad={bad}");
        }

        // BUG-M5-05: leap second :60 rollover & PG17 boundary checks
        assert_eq!(
            parse_ts_micro("2024-02-29 12:00:60"),
            parse_ts_micro("2024-02-29 12:01:00")
        );
        assert_eq!(
            parse_ts_micro("2024-02-29 12:00:60.5"),
            parse_ts_micro("2024-02-29 12:01:00.5")
        );
        assert_eq!(
            parse_ts_micro("2024-02-29 12:00:60.9999999"),
            parse_ts_micro("2024-02-29 12:01:01")
        );
        assert_eq!(
            parse_ts_micro("2024-02-29 12:59:60.9999999"),
            parse_ts_micro("2024-02-29 13:00:01")
        );
        assert_eq!(
            parse_ts_micro("2024-02-29 23:59:60"),
            parse_ts_micro("2024-03-01 00:00:00")
        );
        assert_eq!(
            parse_ts_micro("2024-02-29 23:59:60.0000005"),
            parse_ts_micro("2024-03-01 00:00:00")
        );
        assert_eq!(
            parse_ts_micro("2024-02-29 23:59:59.9999999"),
            parse_ts_micro("2024-03-01 00:00:00")
        );
        for bad_ts in [
            "2024-02-29 23:59:60.5",
            "2024-02-29 23:59:60.000001",
            "2024-02-29 23:59:60.9999999",
            "2024-02-29 24:00:60",
            "2024-02-29 24:00:00.5",
            "2024-02-29 12:00:61",
            "2024-02-29 12:60:00",
        ] {
            assert!(parse_ts_micro(bad_ts).is_none(), "bad_ts={bad_ts}");
        }
    }
}
