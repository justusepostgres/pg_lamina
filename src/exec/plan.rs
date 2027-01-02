//! General-purpose SQL recognizer lowering single-table analytical queries
//! (`SELECT ... FROM t [WHERE ...] [ORDER BY ...] [LIMIT ...] [OFFSET ...]`)
//! into a compact native execution plan (`NativePlan`).
//!
//! Any unsupported SQL construct (joins, GROUP BY in M2, CTEs, window functions,
//! unknown expressions) returns `None` and falls back seamlessly to DataFusion.

use arrow::datatypes::Schema;
use sqlparser::ast::{
    BinaryOperator, Expr as SqlExpr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident,
    ObjectName, Query, SelectItem, SetExpr, TableAlias, TableFactor, UnaryOperator,
    Value as SqlValue,
};

#[cfg(test)]
use crate::dialect::SqlDialect;
use crate::format::{index::KeyValue, ColType, ColTypeExt};

pub(crate) use lamina_core::filter_zm::CmpOp;

pub(crate) trait CmpOpExt {
    fn negate(self) -> Self;
}

impl CmpOpExt for CmpOp {
    fn negate(self) -> Self {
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
    Unknown,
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
        has_null: bool,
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
        /// [`crate::exec::filter::attach_dict_like_masks`] before execution). Masks hold
        /// the *un-negated* pattern matches, so `negated()` can share them.
        dict_masks: Option<std::sync::Arc<crate::exec::filter::DictLikeMasks>>,
    },
}

impl NativePred {
    pub(crate) fn negated(self) -> Self {
        match self {
            Self::Unknown => Self::Unknown,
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
            Self::InList {
                col,
                vals,
                negated,
                has_null,
            } => Self::InList {
                col,
                vals,
                negated: !negated,
                has_null,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TimeUnit {
    Second,
    Minute,
    Hour,
    Day,
    Month,
    Year,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AggKind {
    CountStar,
    CountNull,
    CountCol(usize),
    CountDistinct(usize),
    SumCol { col: usize, add_const: i64 },
    AvgCol { col: usize, add_const: i64 },
    SumOctetLength(usize),
    SumCharLength(usize),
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
    Extract {
        col: usize,
        unit: TimeUnit,
    },
    DateTrunc {
        col: usize,
        unit: TimeUnit,
    },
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HavingPred {
    /// Any comparison on `COUNT(*)` (`=`, `<>`, `<`, `<=`, `>`, `>=`).
    CountStarCmp { op: CmpOp, val: u64 },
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
    pub(crate) is_bpchar: bool,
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
    match unwrap_nested(expr) {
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

/// Parse `YYYY-MM-DD[ T]HH:MM:SS[.ffffff]` or date-only `YYYY-MM-DD` to microseconds since 1970-01-01.
fn parse_ts_micro(s: &str) -> Option<i64> {
    let s = s.trim();
    let Some((date_part, time_part)) = s
        .split_once(' ')
        .or_else(|| s.split_once('T'))
        .or_else(|| s.split_once('t'))
    else {
        let days = parse_date32(s)? as i64;
        return days.checked_mul(86_400_000_000);
    };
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

pub(crate) fn unwrap_nested(mut expr: &SqlExpr) -> &SqlExpr {
    while let SqlExpr::Nested(inner) = expr {
        expr = inner;
    }
    expr
}

pub(crate) fn is_null_literal_expr(expr: &SqlExpr) -> bool {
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

fn parse_pg_bool(s: &str) -> Option<bool> {
    match s.trim().to_ascii_lowercase().as_str() {
        "t" | "true" | "y" | "yes" | "on" | "1" => Some(true),
        "f" | "false" | "n" | "no" | "off" | "0" => Some(false),
        _ => None,
    }
}

fn parse_int_literal_i64(expr: &SqlExpr) -> Option<i64> {
    if let Some(v) = parse_signed_i64(expr) {
        return Some(v);
    }
    if let SqlExpr::Value(v) = unwrap_nested(expr) {
        if let SqlValue::SingleQuotedString(s) = &v.value {
            return s.trim().parse::<i64>().ok();
        }
    }
    None
}

fn parse_pg_int_cast_width(dt: &sqlparser::ast::DataType) -> Option<u8> {
    use sqlparser::ast::DataType;
    match dt {
        DataType::SmallInt(None) | DataType::Int2(None) => Some(2),
        DataType::Int(None) | DataType::Integer(None) | DataType::Int4(None) => Some(4),
        DataType::BigInt(None) | DataType::Int8(None) => Some(8),
        _ => None,
    }
}

/// Returns `Some((max_chars_opt, is_fixed_char))` for supported PostgreSQL string cast types.
fn parse_pg_string_cast(dt: &sqlparser::ast::DataType) -> Option<(Option<usize>, bool)> {
    use sqlparser::ast::{CharacterLength, DataType};
    match dt {
        DataType::Text
        | DataType::Varchar(None)
        | DataType::CharacterVarying(None)
        | DataType::CharVarying(None) => Some((None, false)),
        DataType::Custom(name, mods)
            if mods.is_empty()
                && name.0.last().and_then(|p| p.as_ident()).is_some_and(|i| {
                    (i.quote_style.is_none() && i.value.eq_ignore_ascii_case("bpchar"))
                        || (i.quote_style == Some('"') && i.value == "bpchar")
                }) =>
        {
            Some((None, true))
        }
        DataType::Char(None) | DataType::Character(None) => Some((Some(1), true)),
        DataType::Varchar(Some(CharacterLength::IntegerLength { length, .. }))
        | DataType::CharacterVarying(Some(CharacterLength::IntegerLength { length, .. }))
        | DataType::CharVarying(Some(CharacterLength::IntegerLength { length, .. })) => {
            if *length == 0 {
                None
            } else {
                Some((Some(*length as usize), false))
            }
        }
        DataType::Char(Some(CharacterLength::IntegerLength { length, .. }))
        | DataType::Character(Some(CharacterLength::IntegerLength { length, .. })) => {
            if *length == 0 {
                None
            } else {
                Some((Some(*length as usize), true))
            }
        }
        _ => None,
    }
}

fn validate_pg_string_cast_literal(
    data_type: &sqlparser::ast::DataType,
    s: String,
    col_is_bpchar: bool,
    col_is_varchar: bool,
) -> Option<KeyValue> {
    let (max_chars, is_fixed_char) = parse_pg_string_cast(data_type)?;
    if let Some(max_c) = max_chars {
        if s.chars().count() > max_c {
            return None;
        }
    }
    if (is_fixed_char || (col_is_bpchar && matches!(data_type, sqlparser::ast::DataType::Text)))
        && s.ends_with(' ')
    {
        return None;
    }
    // PostgreSQL evaluates `varchar OP bpchar` as `bpchar OP bpchar` (trailing-space-insensitive),
    // whereas our native executor evaluates `varchar` columns with bytewise `Utf8` semantics.
    // Guard cleanly so `lamina.query` falls back / rejects rather than returning wrong rows.
    if col_is_varchar && is_fixed_char {
        return None;
    }
    Some(KeyValue::Utf8(s))
}

fn has_typed_cast_or_string(expr: &SqlExpr) -> bool {
    match expr {
        SqlExpr::Cast { .. } | SqlExpr::TypedString(_) => true,
        SqlExpr::Nested(inner) => has_typed_cast_or_string(inner),
        SqlExpr::UnaryOp { expr: inner, .. } => has_typed_cast_or_string(inner),
        _ => false,
    }
}

fn parse_literal_for_type(expr: &SqlExpr, col_type: ColType) -> Option<KeyValue> {
    parse_literal_for_col(expr, col_type, false, false)
}

pub(crate) fn parse_literal_for_col(
    expr: &SqlExpr,
    col_type: ColType,
    col_is_bpchar: bool,
    col_is_varchar: bool,
) -> Option<KeyValue> {
    use sqlparser::ast::{DataType, TimezoneInfo};
    match expr {
        SqlExpr::Value(val) => match &val.value {
            SqlValue::Number(n, _) => match col_type {
                ColType::I16 => n
                    .parse::<i16>()
                    .map(KeyValue::I16)
                    .or_else(|_| n.parse::<i64>().map(KeyValue::I64))
                    .ok(),
                ColType::I32 => n
                    .parse::<i32>()
                    .map(KeyValue::I32)
                    .or_else(|_| n.parse::<i64>().map(KeyValue::I64))
                    .ok(),
                ColType::I64 => n.parse::<i64>().ok().map(KeyValue::I64),
                ColType::F64 => parse_finite_f64_checked(n).map(KeyValue::F64),
                _ => None,
            },
            SqlValue::SingleQuotedString(s) => match col_type {
                ColType::Utf8 => Some(KeyValue::Utf8(s.clone())),
                ColType::Bool => parse_pg_bool(s).map(KeyValue::Bool),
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
        } => {
            let inner = unwrap_nested(expr);
            if matches!(
                inner,
                SqlExpr::Value(val) if matches!(val.value, SqlValue::SingleQuotedString(_))
            ) {
                return None;
            }
            match parse_literal_for_col(inner, col_type, col_is_bpchar, col_is_varchar)? {
                kv
                @ (KeyValue::I16(_) | KeyValue::I32(_) | KeyValue::I64(_) | KeyValue::F64(_)) => {
                    Some(kv)
                }
                _ => None,
            }
        }
        SqlExpr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => {
            let inner = unwrap_nested(expr);
            if let SqlExpr::Value(val) = inner {
                if let SqlValue::Number(n, _) = &val.value {
                    let neg_str = format!("-{n}");
                    return match col_type {
                        ColType::I16 => neg_str
                            .parse::<i16>()
                            .map(KeyValue::I16)
                            .or_else(|_| neg_str.parse::<i64>().map(KeyValue::I64))
                            .ok(),
                        ColType::I32 => neg_str
                            .parse::<i32>()
                            .map(KeyValue::I32)
                            .or_else(|_| neg_str.parse::<i64>().map(KeyValue::I64))
                            .ok(),
                        ColType::I64 => neg_str.parse::<i64>().ok().map(KeyValue::I64),
                        ColType::F64 => parse_finite_f64_checked(&neg_str).map(KeyValue::F64),
                        _ => None,
                    };
                }
                return None;
            }
            let allow_int_widen = !has_typed_cast_or_string(inner);
            match parse_literal_for_col(inner, col_type, col_is_bpchar, col_is_varchar)? {
                KeyValue::I16(v) => v.checked_neg().map(KeyValue::I16).or_else(|| {
                    if allow_int_widen {
                        (v as i64).checked_neg().map(KeyValue::I64)
                    } else {
                        None
                    }
                }),
                KeyValue::I32(v) => v.checked_neg().map(KeyValue::I32).or_else(|| {
                    if allow_int_widen {
                        (v as i64).checked_neg().map(KeyValue::I64)
                    } else {
                        None
                    }
                }),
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
                ColType::Bool if matches!(ts.data_type, DataType::Bool | DataType::Boolean) => {
                    parse_pg_bool(s).map(KeyValue::Bool)
                }
                ColType::Date32 if matches!(ts.data_type, DataType::Date) => {
                    parse_date32(s).map(KeyValue::Date32)
                }
                ColType::TsMicro => match ts.data_type {
                    DataType::Timestamp(
                        None | Some(6),
                        TimezoneInfo::None | TimezoneInfo::WithoutTimeZone,
                    ) => parse_ts_micro(s).map(KeyValue::TsMicro),
                    DataType::Date => (parse_date32(s)? as i64)
                        .checked_mul(86_400_000_000)
                        .map(KeyValue::TsMicro),
                    _ => None,
                },
                ColType::Utf8 => validate_pg_string_cast_literal(
                    &ts.data_type,
                    s.to_string(),
                    col_is_bpchar,
                    col_is_varchar,
                ),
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
        } if !*array && format.is_none() => match col_type {
            ColType::F64 if is_pg_float_type(data_type) => {
                let kv = parse_literal_for_col(expr, ColType::F64, false, false)?;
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
            }
            ColType::I16 | ColType::I32 | ColType::I64 => {
                let width = parse_pg_int_cast_width(data_type)?;
                let v = parse_int_literal_i64(expr)?;
                match width {
                    2 => i16::try_from(v).ok().map(KeyValue::I16),
                    4 => i32::try_from(v).ok().map(KeyValue::I32),
                    8 => Some(KeyValue::I64(v)),
                    _ => None,
                }
            }
            ColType::Date32 if matches!(data_type, DataType::Date) => {
                parse_literal_for_col(expr, ColType::Date32, false, false)
            }
            ColType::TsMicro => match data_type {
                DataType::Timestamp(
                    None | Some(6),
                    TimezoneInfo::None | TimezoneInfo::WithoutTimeZone,
                ) => parse_literal_for_col(expr, ColType::TsMicro, false, false),
                DataType::Date => {
                    let KeyValue::Date32(days) =
                        parse_literal_for_col(expr, ColType::Date32, false, false)?
                    else {
                        return None;
                    };
                    (days as i64)
                        .checked_mul(86_400_000_000)
                        .map(KeyValue::TsMicro)
                }
                _ => None,
            },
            ColType::Bool if matches!(data_type, DataType::Bool | DataType::Boolean) => {
                parse_literal_for_col(expr, ColType::Bool, false, false).or_else(|| {
                    parse_signed_i64(expr)
                        .and_then(|v| i32::try_from(v).ok())
                        .map(|i| KeyValue::Bool(i != 0))
                })
            }
            ColType::Utf8 => {
                let KeyValue::Utf8(s) =
                    parse_literal_for_col(expr, ColType::Utf8, col_is_bpchar, col_is_varchar)?
                else {
                    return None;
                };
                validate_pg_string_cast_literal(data_type, s, col_is_bpchar, col_is_varchar)
            }
            _ => None,
        },
        SqlExpr::Nested(inner) => {
            parse_literal_for_col(inner, col_type, col_is_bpchar, col_is_varchar)
        }
        _ => None,
    }
}

pub(crate) fn parse_like_pattern(pat: &str) -> Option<LikePattern> {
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

fn lower_pred(
    expr: &SqlExpr,
    schema: &Schema,
    col_types: &[ColType],
    pg_oids: &[u32],
) -> Option<NativePred> {
    match expr {
        SqlExpr::Nested(inner) => lower_pred(inner, schema, col_types, pg_oids),
        SqlExpr::UnaryOp {
            op: UnaryOperator::Not,
            expr,
        } => Some(lower_pred(expr, schema, col_types, pg_oids)?.negated()),
        SqlExpr::BinaryOp { left, op, right } => match op {
            BinaryOperator::And => Some(NativePred::And(
                Box::new(lower_pred(left, schema, col_types, pg_oids)?),
                Box::new(lower_pred(right, schema, col_types, pg_oids)?),
            )),
            BinaryOperator::Or => Some(NativePred::Or(
                Box::new(lower_pred(left, schema, col_types, pg_oids)?),
                Box::new(lower_pred(right, schema, col_types, pg_oids)?),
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
                if is_null_literal_expr(lit_expr) {
                    return Some(NativePred::Unknown);
                }
                let oid = pg_oids.get(col).copied().unwrap_or(0);
                let col_bpchar = oid == 1042;
                let col_varchar = oid == 1043;
                let val = parse_literal_for_col(lit_expr, col_types[col], col_bpchar, col_varchar)?;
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
            let oid = pg_oids.get(col).copied().unwrap_or(0);
            let col_bpchar = oid == 1042;
            let col_varchar = oid == 1043;
            let lo_null = is_null_literal_expr(low);
            let hi_null = is_null_literal_expr(high);
            if lo_null || hi_null {
                let lo_pred = if lo_null {
                    NativePred::Unknown
                } else {
                    NativePred::Cmp {
                        col,
                        op: CmpOp::GtEq,
                        val: parse_literal_for_col(low, col_types[col], col_bpchar, col_varchar)?,
                    }
                };
                let hi_pred = if hi_null {
                    NativePred::Unknown
                } else {
                    NativePred::Cmp {
                        col,
                        op: CmpOp::LtEq,
                        val: parse_literal_for_col(high, col_types[col], col_bpchar, col_varchar)?,
                    }
                };
                let base = NativePred::And(Box::new(lo_pred), Box::new(hi_pred));
                return Some(if *negated { base.negated() } else { base });
            }
            let lo = parse_literal_for_col(low, col_types[col], col_bpchar, col_varchar)?;
            let hi = parse_literal_for_col(high, col_types[col], col_bpchar, col_varchar)?;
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
            let oid = pg_oids.get(col).copied().unwrap_or(0);
            let col_bpchar = oid == 1042;
            let col_varchar = oid == 1043;
            let mut vals = Vec::with_capacity(list.len());
            let mut has_null = false;
            for item in list {
                if is_null_literal_expr(item) {
                    has_null = true;
                } else {
                    vals.push(parse_literal_for_col(
                        item,
                        col_types[col],
                        col_bpchar,
                        col_varchar,
                    )?);
                }
            }
            Some(NativePred::InList {
                col,
                vals,
                negated: *negated,
                has_null,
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
            if let Some((str_col, is_char_len)) = extract_str_length_col(e, schema, col_types) {
                if is_char_len {
                    (
                        AggKind::SumCharLength(str_col),
                        format!("sum(length({}))", schema.field(str_col).name()),
                    )
                } else {
                    (
                        AggKind::SumOctetLength(str_col),
                        format!("sum(octet_length({}))", schema.field(str_col).name()),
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
                let dname = if add_const == 0 {
                    format!("sum({})", schema.field(col).name())
                } else {
                    format!("sum({} + Int64({add_const}))", schema.field(col).name())
                };
                (AggKind::SumCol { col, add_const }, dname)
            }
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
                let dname = if add_const != 0 {
                    format!("avg({} + Int64({add_const}))", schema.field(col).name())
                } else {
                    format!("avg({})", schema.field(col).name())
                };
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
    if func.over.is_some() || func.filter.is_some() || !func.within_group.is_empty() {
        return None;
    }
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
    pg_oids: &[u32],
) -> Option<(GroupKeyExpr, String)> {
    if let SqlExpr::Nested(inner) = expr {
        return lower_group_key_expr(inner, schema, col_types, pg_oids);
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
        let unit = match field {
            sqlparser::ast::DateTimeField::Second => Some((TimeUnit::Second, "second")),
            sqlparser::ast::DateTimeField::Minute => Some((TimeUnit::Minute, "minute")),
            sqlparser::ast::DateTimeField::Hour => Some((TimeUnit::Hour, "hour")),
            sqlparser::ast::DateTimeField::Day => Some((TimeUnit::Day, "day")),
            sqlparser::ast::DateTimeField::Month => Some((TimeUnit::Month, "month")),
            sqlparser::ast::DateTimeField::Year => Some((TimeUnit::Year, "year")),
            _ => None,
        };
        if let Some((unit, unit_name)) = unit {
            let col = resolve_col(schema, expr)?;
            let valid_type = match col_types[col] {
                ColType::TsMicro => true,
                ColType::Date32 => matches!(unit, TimeUnit::Day | TimeUnit::Month | TimeUnit::Year),
                _ => false,
            };
            if valid_type {
                return Some((
                    GroupKeyExpr::Extract { col, unit },
                    format!("extract({unit_name}, {})", schema.field(col).name()),
                ));
            }
        }
    }
    if let SqlExpr::Function(func) = expr {
        if func.over.is_some() || func.filter.is_some() || !func.within_group.is_empty() {
            return None;
        }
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
            if let Some(KeyValue::Utf8(unit_str)) = parse_literal_for_type(a0, ColType::Utf8) {
                let unit = match unit_str.to_ascii_lowercase().as_str() {
                    "second" | "seconds" => Some((TimeUnit::Second, "second")),
                    "minute" | "minutes" => Some((TimeUnit::Minute, "minute")),
                    "hour" | "hours" => Some((TimeUnit::Hour, "hour")),
                    "day" | "days" => Some((TimeUnit::Day, "day")),
                    _ => None,
                };
                if let Some((unit, unit_name)) = unit {
                    let col = resolve_col(schema, a1)?;
                    if col_types[col] == ColType::TsMicro {
                        return Some((
                            GroupKeyExpr::DateTrunc { col, unit },
                            format!("date_trunc('{unit_name}', {})", schema.field(col).name()),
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
                let then_bpchar = pg_oids.get(then_col).copied() == Some(1042);
                if col_types[then_col] != ColType::Utf8 || then_bpchar {
                    return None;
                }
                // Guard against fixed-width char(N)/bpchar ELSE literals on varchar/text `then_col`,
                // since PG promotes `CASE ... THEN varchar/text ELSE char(N)` to `bpchar`.
                let else_lit = match else_result {
                    Some(e) => match parse_literal_for_col(e, ColType::Utf8, false, true)? {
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
    let val = parse_usize_expr(right)? as u64;
    let cmp = match op {
        BinaryOperator::Eq => CmpOp::Eq,
        BinaryOperator::NotEq => CmpOp::Neq,
        BinaryOperator::Lt => CmpOp::Lt,
        BinaryOperator::LtEq => CmpOp::LtEq,
        BinaryOperator::Gt => CmpOp::Gt,
        BinaryOperator::GtEq => CmpOp::GtEq,
        _ => return None,
    };
    Some(HavingPred::CountStarCmp { op: cmp, val })
}

fn parse_usize_expr(expr: &SqlExpr) -> Option<usize> {
    if let SqlExpr::Value(v) = expr {
        if let SqlValue::Number(n, _) = &v.value {
            return n.parse::<usize>().ok();
        }
    }
    None
}

#[cfg(test)]
fn check_expr_ordered_set(expr: &SqlExpr) -> Result<(), String> {
    match expr {
        SqlExpr::Function(func) => {
            let fname = object_name_last(&func.name)
                .map(|s| s.to_ascii_lowercase())
                .unwrap_or_default();
            if !func.within_group.is_empty()
                && !matches!(fname.as_str(), "percentile_cont" | "percentile_disc")
            {
                return Err(format!(
                    "ordered-set aggregate '{fname}(...) WITHIN GROUP' is unsupported in pg_lamina"
                ));
            }
            if let FunctionArguments::List(arg_list) = &func.args {
                for arg in &arg_list.args {
                    if let FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
                    | FunctionArg::Named {
                        arg: FunctionArgExpr::Expr(e),
                        ..
                    } = arg
                    {
                        check_expr_ordered_set(e)?;
                    }
                }
            }
            if let Some(filter) = &func.filter {
                check_expr_ordered_set(filter)?;
            }
            Ok(())
        }
        SqlExpr::Nested(e) | SqlExpr::IsNull(e) | SqlExpr::IsNotNull(e) => {
            check_expr_ordered_set(e)
        }
        SqlExpr::UnaryOp { expr, .. }
        | SqlExpr::Cast { expr, .. }
        | SqlExpr::Extract { expr, .. } => check_expr_ordered_set(expr),
        SqlExpr::BinaryOp { left, right, .. } => {
            check_expr_ordered_set(left)?;
            check_expr_ordered_set(right)
        }
        SqlExpr::Like { expr, pattern, .. } | SqlExpr::ILike { expr, pattern, .. } => {
            check_expr_ordered_set(expr)?;
            check_expr_ordered_set(pattern)
        }
        SqlExpr::Between {
            expr, low, high, ..
        } => {
            check_expr_ordered_set(expr)?;
            check_expr_ordered_set(low)?;
            check_expr_ordered_set(high)
        }
        SqlExpr::InList { expr, list, .. } => {
            check_expr_ordered_set(expr)?;
            for item in list {
                check_expr_ordered_set(item)?;
            }
            Ok(())
        }
        SqlExpr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                check_expr_ordered_set(op)?;
            }
            for cw in conditions {
                check_expr_ordered_set(&cw.condition)?;
                check_expr_ordered_set(&cw.result)?;
            }
            if let Some(el) = else_result {
                check_expr_ordered_set(el)?;
            }
            Ok(())
        }
        SqlExpr::Tuple(exprs) => {
            for e in exprs {
                check_expr_ordered_set(e)?;
            }
            Ok(())
        }
        SqlExpr::Subquery(q) | SqlExpr::Exists { subquery: q, .. } => check_query_ordered_set(q),
        SqlExpr::InSubquery { expr, subquery, .. } => {
            check_expr_ordered_set(expr)?;
            check_query_ordered_set(subquery)
        }
        SqlExpr::AnyOp { left, right, .. } | SqlExpr::AllOp { left, right, .. } => {
            check_expr_ordered_set(left)?;
            check_expr_ordered_set(right)
        }
        _ => Ok(()),
    }
}

/// Reject `TABLESAMPLE` and table column alias lists (`FROM t AS alias(col, ...)`) across
/// any query, CTE, derived table, or set operation before execution.
pub(crate) fn check_unsupported_table_factors(query: &Query) -> Result<(), String> {
    if let Some(with) = &query.with {
        for cte in &with.cte_tables {
            if !cte.alias.columns.is_empty() || cte.alias.at.is_some() {
                // CTE column lists are allowed or handled separately; only check inner query.
            }
            check_unsupported_table_factors(&cte.query)?;
        }
    }
    check_set_expr_table_factors(&query.body)
}

fn check_set_expr_table_factors(body: &SetExpr) -> Result<(), String> {
    match body {
        SetExpr::Select(select) => {
            for twj in &select.from {
                check_table_factor_supported(&twj.relation)?;
                for j in &twj.joins {
                    check_table_factor_supported(&j.relation)?;
                }
            }
            Ok(())
        }
        SetExpr::Query(q) => check_unsupported_table_factors(q),
        SetExpr::SetOperation { left, right, .. } => {
            check_set_expr_table_factors(left)?;
            check_set_expr_table_factors(right)
        }
        _ => Ok(()),
    }
}

fn check_table_factor_supported(tf: &TableFactor) -> Result<(), String> {
    match tf {
        TableFactor::Table { sample, alias, .. } => {
            if sample.is_some() {
                return Err("TABLESAMPLE is not supported by the native v2 executor".into());
            }
            if alias
                .as_ref()
                .is_some_and(|a| !a.columns.is_empty() || a.at.is_some())
            {
                return Err(
                    "table column alias lists (FROM t AS alias(col, ...)) are not supported by the native v2 executor"
                        .into(),
                );
            }
            Ok(())
        }
        TableFactor::Derived {
            subquery,
            alias,
            sample,
            ..
        } => {
            if sample.is_some() {
                return Err("TABLESAMPLE is not supported by the native v2 executor".into());
            }
            if alias
                .as_ref()
                .is_some_and(|a| !a.columns.is_empty() || a.at.is_some())
            {
                return Err(
                    "table column alias lists (FROM t AS alias(col, ...)) are not supported by the native v2 executor"
                        .into(),
                );
            }
            check_unsupported_table_factors(subquery)
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            check_table_factor_supported(&table_with_joins.relation)?;
            for j in &table_with_joins.joins {
                check_table_factor_supported(&j.relation)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
fn check_table_factor_ordered_set(tf: &TableFactor) -> Result<(), String> {
    match tf {
        TableFactor::Table { sample, alias, .. } => {
            if sample.is_some() {
                return Err("TABLESAMPLE is not supported by the native v2 executor".into());
            }
            if alias
                .as_ref()
                .is_some_and(|a| !a.columns.is_empty() || a.at.is_some())
            {
                return Err(
                    "table column alias lists (FROM t AS alias(col, ...)) are not supported by the native v2 executor"
                        .into(),
                );
            }
            Ok(())
        }
        TableFactor::Derived {
            subquery,
            alias,
            sample,
            ..
        } => {
            if sample.is_some() {
                return Err("TABLESAMPLE is not supported by the native v2 executor".into());
            }
            if alias
                .as_ref()
                .is_some_and(|a| !a.columns.is_empty() || a.at.is_some())
            {
                return Err(
                    "table column alias lists (FROM t AS alias(col, ...)) are not supported by the native v2 executor"
                        .into(),
                );
            }
            check_query_ordered_set(subquery)
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            check_table_factor_ordered_set(&table_with_joins.relation)?;
            for j in &table_with_joins.joins {
                check_table_factor_ordered_set(&j.relation)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
fn check_set_expr_ordered_set(body: &SetExpr) -> Result<(), String> {
    match body {
        SetExpr::Select(select) => {
            for item in &select.projection {
                match item {
                    SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                        check_expr_ordered_set(e)?;
                    }
                    _ => {}
                }
            }
            for twj in &select.from {
                check_table_factor_ordered_set(&twj.relation)?;
                for j in &twj.joins {
                    check_table_factor_ordered_set(&j.relation)?;
                }
            }
            if let Some(sel) = &select.selection {
                check_expr_ordered_set(sel)?;
            }
            if let Some(having) = &select.having {
                check_expr_ordered_set(having)?;
            }
            if let sqlparser::ast::GroupByExpr::Expressions(exprs, _) = &select.group_by {
                for e in exprs {
                    check_expr_ordered_set(e)?;
                }
            }
            Ok(())
        }
        SetExpr::Query(q) => check_query_ordered_set(q),
        SetExpr::SetOperation { left, right, .. } => {
            check_set_expr_ordered_set(left)?;
            check_set_expr_ordered_set(right)
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
fn check_query_ordered_set(query: &Query) -> Result<(), String> {
    if let Some(with) = &query.with {
        for cte in &with.cte_tables {
            check_query_ordered_set(&cte.query)?;
        }
    }
    check_set_expr_ordered_set(query.body.as_ref())?;
    if let Some(ob) = &query.order_by {
        if let sqlparser::ast::OrderByKind::Expressions(exprs) = &ob.kind {
            for o in exprs {
                check_expr_ordered_set(&o.expr)?;
            }
        }
    }
    Ok(())
}

/// Detect unsupported ordered-set aggregates (`WITHIN GROUP` other than `percentile_cont` /
/// `percentile_disc`) and return an explicit unsupported error.
#[cfg(test)]
pub(crate) fn check_unsupported_ordered_set(sql: &str) -> std::result::Result<(), String> {
    let Ok(query) = crate::dialect::parse_query(sql, SqlDialect::Postgres) else {
        return Ok(());
    };
    check_query_ordered_set(&query)
}

/// Try to lower a pre-parsed `Query` into a `NativePlan` against `expected_table`, `schema`,
/// and `pg_oids`. Returns `None` for any unsupported SQL (which cleanly falls back to the
/// general evaluator).
pub(crate) fn try_lower_query_with_oids(
    query: &Query,
    expected_table: &str,
    schema: &Schema,
    pg_oids: &[u32],
) -> Option<NativePlan> {
    lower_query(query, expected_table, schema, pg_oids)
}

/// Try to lower a pre-parsed `Query` into a `NativePlan` against `expected_table` and `schema`.
#[allow(dead_code)]
pub(crate) fn try_lower_query(
    query: &Query,
    expected_table: &str,
    schema: &Schema,
) -> Option<NativePlan> {
    try_lower_query_with_oids(query, expected_table, schema, &[])
}

/// Extract any top-level AND conjuncts from `expr` that can be used for primary-key / zone-map
/// granule pruning by the general evaluator. Conservative: unsupported conjuncts are dropped.
pub(crate) fn extract_prunable_filter(
    expr: &SqlExpr,
    schema: &Schema,
    col_types: &[ColType],
    pg_oids: &[u32],
) -> Option<NativePred> {
    let mut parts = Vec::new();
    fn collect(
        e: &SqlExpr,
        schema: &Schema,
        col_types: &[ColType],
        pg_oids: &[u32],
        out: &mut Vec<NativePred>,
    ) {
        match e {
            SqlExpr::Nested(inner) => collect(inner, schema, col_types, pg_oids, out),
            SqlExpr::BinaryOp {
                left,
                op: BinaryOperator::And,
                right,
            } => {
                collect(left, schema, col_types, pg_oids, out);
                collect(right, schema, col_types, pg_oids, out);
            }
            other => {
                if let Some(p) = lower_pred(other, schema, col_types, pg_oids) {
                    out.push(p);
                }
            }
        }
    }
    collect(expr, schema, col_types, pg_oids, &mut parts);
    parts
        .into_iter()
        .reduce(|a, b| NativePred::And(Box::new(a), Box::new(b)))
}

#[cfg(test)]
pub(crate) fn try_lower_sql(
    sql: &str,
    expected_table: &str,
    schema: &Schema,
) -> Option<NativePlan> {
    try_lower_sql_typed(sql, expected_table, schema, &[])
}

#[cfg(test)]
pub(crate) fn try_lower_sql_typed(
    sql: &str,
    expected_table: &str,
    schema: &Schema,
    is_bpchar: &[bool],
) -> Option<NativePlan> {
    let pg_oids: Vec<u32> = is_bpchar
        .iter()
        .map(|&bp| if bp { 1042 } else { 0 })
        .collect();
    try_lower_sql_with_oids(sql, expected_table, schema, &pg_oids)
}

#[cfg(test)]
pub(crate) fn try_lower_sql_with_oids(
    sql: &str,
    expected_table: &str,
    schema: &Schema,
    pg_oids: &[u32],
) -> Option<NativePlan> {
    let query = crate::dialect::parse_query(sql, SqlDialect::Postgres).ok()?;
    lower_query(&query, expected_table, schema, pg_oids)
}

fn expr_has_window(expr: &SqlExpr) -> bool {
    let mut found = false;
    crate::dialect::visit_expr(expr, &mut |node| {
        if let SqlExpr::Function(f) = node {
            if f.over.is_some() || f.filter.is_some() || !f.within_group.is_empty() {
                found = true;
                return false;
            }
        }
        true
    });
    found
}

fn lower_query(
    query: &Query,
    expected_table: &str,
    schema: &Schema,
    pg_oids: &[u32],
) -> Option<NativePlan> {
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
    let has_window_in_select = select.projection.iter().any(|item| match item {
        SelectItem::UnnamedExpr(e)
        | SelectItem::ExprWithAlias { expr: e, .. }
        | SelectItem::ExprWithAliases { expr: e, .. }
        | SelectItem::QualifiedWildcard(
            sqlparser::ast::SelectItemQualifiedWildcardKind::Expr(e),
            _,
        ) => expr_has_window(e),
        _ => false,
    }) || select.selection.as_ref().is_some_and(expr_has_window)
        || match &select.group_by {
            sqlparser::ast::GroupByExpr::Expressions(v, _) => v.iter().any(expr_has_window),
            sqlparser::ast::GroupByExpr::All(_) => false,
        }
        || select.having.as_ref().is_some_and(expr_has_window)
        || query.order_by.as_ref().is_some_and(|ob| match &ob.kind {
            sqlparser::ast::OrderByKind::Expressions(exprs) => {
                exprs.iter().any(|o| expr_has_window(&o.expr))
            }
            _ => false,
        })
        || query.limit_clause.as_ref().is_some_and(|lc| match lc {
            sqlparser::ast::LimitClause::LimitOffset {
                limit,
                offset,
                limit_by,
            } => {
                limit.as_ref().is_some_and(expr_has_window)
                    || offset.as_ref().is_some_and(|o| expr_has_window(&o.value))
                    || limit_by.iter().any(expr_has_window)
            }
            sqlparser::ast::LimitClause::OffsetCommaLimit { offset, limit } => {
                expr_has_window(offset) || expr_has_window(limit)
            }
        });
    if has_window_in_select {
        return None;
    }
    // Single table, no joins.
    if select.from.len() != 1 || !select.from[0].joins.is_empty() {
        return None;
    }
    let TableFactor::Table {
        name,
        alias,
        args,
        with_hints,
        version,
        with_ordinality,
        partitions,
        json_path,
        sample,
        index_hints,
    } = &select.from[0].relation
    else {
        return None;
    };
    if args.is_some()
        || !with_hints.is_empty()
        || version.is_some()
        || *with_ordinality
        || !partitions.is_empty()
        || json_path.is_some()
        || sample.is_some()
        || !index_hints.is_empty()
    {
        return None;
    }
    let tbl_name = object_name_last(name)?;
    if !tbl_name.eq_ignore_ascii_case(expected_table) {
        return None;
    }
    let from_schema = if name.0.len() == 2 {
        name.0[0].as_ident().map(unquote_ident)
    } else if name.0.len() == 1 {
        None
    } else {
        return None;
    };
    let from_alias = match alias {
        Some(TableAlias {
            explicit: _,
            name: alias_name,
            columns,
            at,
        }) => {
            if !columns.is_empty() || at.is_some() {
                return None;
            }
            Some(unquote_ident(alias_name))
        }
        None => None,
    };
    let valid_compound_ident = |parts: &[Ident]| -> bool {
        match parts {
            [_col] => true,
            [qual, _col] => {
                let q = unquote_ident(qual);
                match &from_alias {
                    Some(a) => q == *a,
                    None => q == tbl_name,
                }
            }
            [sch, tbl, _col] => {
                if from_alias.is_some() {
                    return false;
                }
                let s = unquote_ident(sch);
                let t = unquote_ident(tbl);
                t == tbl_name && from_schema.as_deref().unwrap_or("public") == s.as_str()
            }
            _ => false,
        }
    };
    fn validate_expr_qualifiers(expr: &SqlExpr, check: &dyn Fn(&[Ident]) -> bool) -> bool {
        match expr {
            SqlExpr::CompoundIdentifier(parts) => check(parts),
            SqlExpr::Nested(inner) | SqlExpr::UnaryOp { expr: inner, .. } => {
                validate_expr_qualifiers(inner, check)
            }
            SqlExpr::IsNull(e) | SqlExpr::IsNotNull(e) | SqlExpr::Cast { expr: e, .. } => {
                validate_expr_qualifiers(e, check)
            }
            SqlExpr::BinaryOp { left, right, .. } => {
                validate_expr_qualifiers(left, check) && validate_expr_qualifiers(right, check)
            }
            SqlExpr::Between {
                expr, low, high, ..
            } => {
                validate_expr_qualifiers(expr, check)
                    && validate_expr_qualifiers(low, check)
                    && validate_expr_qualifiers(high, check)
            }
            SqlExpr::InList { expr, list, .. } => {
                validate_expr_qualifiers(expr, check)
                    && list.iter().all(|e| validate_expr_qualifiers(e, check))
            }
            SqlExpr::Like { expr, pattern, .. } | SqlExpr::ILike { expr, pattern, .. } => {
                validate_expr_qualifiers(expr, check) && validate_expr_qualifiers(pattern, check)
            }
            SqlExpr::Extract { expr, .. } => validate_expr_qualifiers(expr, check),
            SqlExpr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                operand
                    .as_ref()
                    .is_none_or(|e| validate_expr_qualifiers(e, check))
                    && conditions.iter().all(|cw| {
                        validate_expr_qualifiers(&cw.condition, check)
                            && validate_expr_qualifiers(&cw.result, check)
                    })
                    && else_result
                        .as_ref()
                        .is_none_or(|e| validate_expr_qualifiers(e, check))
            }
            SqlExpr::Function(func) => {
                if func.filter.is_some() || func.over.is_some() || !func.within_group.is_empty() {
                    return false;
                }
                if let FunctionArguments::List(ref arg_list) = func.args {
                    arg_list.args.iter().all(|a| match a {
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
                        | FunctionArg::Named {
                            arg: FunctionArgExpr::Expr(e),
                            ..
                        } => validate_expr_qualifiers(e, check),
                        _ => true,
                    })
                } else {
                    true
                }
            }
            _ => true,
        }
    }
    for item in &select.projection {
        match item {
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                if !validate_expr_qualifiers(e, &valid_compound_ident) {
                    return None;
                }
            }
            SelectItem::QualifiedWildcard(
                sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(obj),
                _,
            ) => {
                let mut with_dummy: Vec<Ident> =
                    obj.0.iter().filter_map(|p| p.as_ident().cloned()).collect();
                with_dummy.push(Ident::new("_"));
                if !valid_compound_ident(&with_dummy) {
                    return None;
                }
            }
            _ => {}
        }
    }
    if let Some(ref sel) = select.selection {
        if !validate_expr_qualifiers(sel, &valid_compound_ident) {
            return None;
        }
    }
    if let sqlparser::ast::GroupByExpr::Expressions(ref exprs, _) = select.group_by {
        for e in exprs {
            if !validate_expr_qualifiers(e, &valid_compound_ident) {
                return None;
            }
        }
    }
    if let Some(ref hav) = select.having {
        if !validate_expr_qualifiers(hav, &valid_compound_ident) {
            return None;
        }
    }
    if let Some(ref ob) = query.order_by {
        if let sqlparser::ast::OrderByKind::Expressions(ref exprs) = ob.kind {
            for oe in exprs {
                if !validate_expr_qualifiers(&oe.expr, &valid_compound_ident) {
                    return None;
                }
            }
        }
    }

    let col_types: Vec<ColType> = schema
        .fields()
        .iter()
        .map(|f| ColType::from_arrow(f.data_type()).ok())
        .collect::<Option<Vec<_>>>()?;

    let filter = match &select.selection {
        Some(sel) => Some(lower_pred(sel, schema, &col_types, pg_oids)?),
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
            pg_oids,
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
                    is_bpchar: false,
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
    pg_oids: &[u32],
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
        } else if let Some((gk, default_name)) =
            lower_group_key_expr(expr, schema, col_types, pg_oids)
        {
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
                    GroupKeyExpr::Extract { .. } => Some("extract".to_string()),
                    GroupKeyExpr::DateTrunc { .. } => Some("date_trunc".to_string()),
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
        if let Some((gk, _)) = lower_group_key_expr(gb_expr, schema, col_types, pg_oids) {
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
        if let SqlExpr::Identifier(id) = unwrap_nested(gb_expr) {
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
            | GroupKeyExpr::Extract { col, .. }
            | GroupKeyExpr::DateTrunc { col, .. }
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
                // Match aggregate expression like `ORDER BY COUNT(*) DESC` or `ORDER BY ((COUNT(*)))`
                let agg = lower_agg_expr(unwrap_nested(&o.expr), None, schema, col_types)?;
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
                let (gk, _) = lower_group_key_expr(&o.expr, schema, col_types, pg_oids)?;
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

        // Cross-width integer comparisons widen to i64 when within i64 range; outside i64 returns None
        assert!(matches!(
            try_lower_sql("SELECT count(*) FROM t WHERE s = -32769", "t", &schema)
                .unwrap()
                .filter
                .unwrap(),
            NativePred::Cmp {
                val: KeyValue::I64(-32769),
                ..
            }
        ));
        assert!(matches!(
            try_lower_sql("SELECT count(*) FROM t WHERE s = -(-32768)", "t", &schema)
                .unwrap()
                .filter
                .unwrap(),
            NativePred::Cmp {
                val: KeyValue::I64(32768),
                ..
            }
        ));
        assert!(matches!(
            try_lower_sql("SELECT count(*) FROM t WHERE a = -2147483649", "t", &schema)
                .unwrap()
                .filter
                .unwrap(),
            NativePred::Cmp {
                val: KeyValue::I64(-2147483649),
                ..
            }
        ));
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

        assert!(check_unsupported_ordered_set(
            "SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY a) FROM t",
        )
        .is_ok());
        assert!(check_unsupported_ordered_set(
            "SELECT a, percentile_disc(0.5) WITHIN GROUP (ORDER BY b) FROM t GROUP BY a",
        )
        .is_ok());

        let err_mode =
            check_unsupported_ordered_set("SELECT mode() WITHIN GROUP (ORDER BY a) FROM t")
                .unwrap_err()
                .to_ascii_lowercase();
        assert!(err_mode.contains("within group"));
        assert!(err_mode.contains("mode"));
        assert!(err_mode.contains("unsupported"));

        let err_derived = check_unsupported_ordered_set(
            "SELECT * FROM (SELECT mode() WITHIN GROUP (ORDER BY id) AS p FROM t) sub",
        )
        .unwrap_err()
        .to_ascii_lowercase();
        assert!(err_derived.contains("within group"));
        assert!(err_derived.contains("mode"));
        assert!(err_derived.contains("unsupported"));

        let err_nested_join = check_unsupported_ordered_set(
            "SELECT * FROM t JOIN (SELECT mode() WITHIN GROUP (ORDER BY id) AS p FROM t) sub ON true",
        )
        .unwrap_err()
        .to_ascii_lowercase();
        assert!(err_nested_join.contains("within group"));
        assert!(err_nested_join.contains("mode"));
        assert!(err_nested_join.contains("unsupported"));

        assert!(check_unsupported_ordered_set("SELECT COUNT(*), SUM(a) FROM t").is_ok());
    }

    #[test]
    fn iss006_null_literal_three_valued_logic_lowering() {
        let schema = test_schema();
        for sql in [
            "SELECT count(*) FROM t WHERE a = NULL",
            "SELECT count(*) FROM t WHERE a <> NULL",
            "SELECT count(*) FROM t WHERE a < NULL",
            "SELECT count(*) FROM t WHERE a <= NULL",
            "SELECT count(*) FROM t WHERE a > NULL",
            "SELECT count(*) FROM t WHERE a >= NULL",
            "SELECT count(*) FROM t WHERE a BETWEEN NULL AND 5",
            "SELECT count(*) FROM t WHERE a NOT BETWEEN NULL AND 5",
            "SELECT count(*) FROM t WHERE a BETWEEN 1 AND NULL",
            "SELECT count(*) FROM t WHERE a NOT BETWEEN 1 AND NULL",
            "SELECT count(*) FROM t WHERE a IN (1, NULL)",
            "SELECT count(*) FROM t WHERE a NOT IN (1, NULL)",
            "SELECT count(*) FROM t WHERE NOT (a = NULL)",
            "SELECT count(*) FROM t WHERE NOT (a IN (1, NULL))",
            "SELECT count(*) FROM t WHERE NOT (a NOT IN (1, NULL))",
        ] {
            assert!(try_lower_sql(sql, "t", &schema).is_some(), "sql={sql}");
        }
    }

    #[test]
    fn t5_gap02_cross_width_ints_casts_date_ts_and_bool_strings() {
        let mut fields = test_schema().fields().to_vec();
        fields.push(std::sync::Arc::new(Field::new(
            "flag",
            DataType::Boolean,
            true,
        )));
        let schema = Schema::new(fields);

        // 1. Cross-width integer comparisons (smallint/int vs i64 literals)
        for sql in [
            "SELECT count(*) FROM t WHERE s = 40000",
            "SELECT count(*) FROM t WHERE s < 40000",
            "SELECT count(*) FROM t WHERE s = -40000",
            "SELECT count(*) FROM t WHERE a = 3000000000",
            "SELECT count(*) FROM t WHERE a > -3000000000",
        ] {
            assert!(try_lower_sql(sql, "t", &schema).is_some(), "sql={sql}");
        }

        // 2. Date-only timestamp strings
        let ts_date_only = parse_ts_micro("2024-01-01").unwrap();
        assert_eq!(ts_date_only, parse_ts_micro("2024-01-01 00:00:00").unwrap());
        assert_eq!(parse_ts_micro("1969-12-31").unwrap(), -86_400_000_000_i64);
        assert!(parse_ts_micro("2024-01-01 garbage").is_none());
        assert!(try_lower_sql(
            "SELECT count(*) FROM t WHERE ts = '2024-01-01'",
            "t",
            &schema
        )
        .is_some());

        // 3. PG boolean string literals (case-insensitive trimmed)
        for (lit, expected) in [
            ("'t'", true),
            ("'T'", true),
            ("' true '", true),
            ("'y'", true),
            ("'yes'", true),
            ("'ON'", true),
            ("'1'", true),
            ("'f'", false),
            ("'FALSE'", false),
            ("' n '", false),
            ("'no'", false),
            ("'off'", false),
            ("'0'", false),
        ] {
            let sql = format!("SELECT count(*) FROM t WHERE flag = {lit}");
            let plan = try_lower_sql(&sql, "t", &schema).unwrap_or_else(|| panic!("sql={sql}"));
            assert!(
                matches!(
                    plan.filter,
                    Some(NativePred::Cmp {
                        val: KeyValue::Bool(v),
                        ..
                    }) if v == expected
                ),
                "sql={sql}"
            );
        }
        assert!(
            try_lower_sql("SELECT count(*) FROM t WHERE flag = 'maybe'", "t", &schema).is_none()
        );

        // 4. Matching typed casts
        for sql in [
            "SELECT count(*) FROM t WHERE d = '2024-01-01'::date",
            "SELECT count(*) FROM t WHERE ts = '2024-01-01 00:00:00'::timestamp",
            "SELECT count(*) FROM t WHERE ts = '2024-01-01'::timestamp without time zone",
            "SELECT count(*) FROM t WHERE ts = '2024-01-01'::date",
            "SELECT count(*) FROM t WHERE bi = 9223372036854775807::bigint",
            "SELECT count(*) FROM t WHERE bi = (-9223372036854775808)::int8",
            "SELECT count(*) FROM t WHERE s = 100::smallint",
            "SELECT count(*) FROM t WHERE s = 40000::integer",
            "SELECT count(*) FROM t WHERE a = 3000000000::bigint",
            "SELECT count(*) FROM t WHERE flag = 'true'::boolean",
            "SELECT count(*) FROM t WHERE flag = 'f'::bool",
            "SELECT count(*) FROM t WHERE flag = 1::boolean",
            "SELECT count(*) FROM t WHERE txt = 'abc'::text",
            "SELECT count(*) FROM t WHERE txt = 'abc'::varchar(10)",
            "SELECT count(*) FROM t WHERE txt = 'abc'::bpchar",
            "SELECT count(*) FROM t WHERE txt = 'abc'::char(4)",
        ] {
            assert!(try_lower_sql(sql, "t", &schema).is_some(), "sql={sql}");
        }

        // Rejected mismatched or overflowing casts
        for bad_sql in [
            "SELECT count(*) FROM t WHERE s = 40000::smallint",
            "SELECT count(*) FROM t WHERE a = 3000000000::integer",
            "SELECT count(*) FROM t WHERE a = '2024-01-01'::date",
            "SELECT count(*) FROM t WHERE txt = '2024-01-01'::date",
            "SELECT count(*) FROM t WHERE d = '123'::integer",
            "SELECT count(*) FROM t WHERE d = '2024-01-01 00:00:00'::timestamp",
            "SELECT count(*) FROM t WHERE ts = '2024-01-01 00:00:00'::timestamptz",
            "SELECT count(*) FROM t WHERE flag = 'true'::text",
            "SELECT count(*) FROM t WHERE txt = 'true'::boolean",
            "SELECT count(*) FROM t WHERE txt = 'abcde'::char(4)",
            "SELECT count(*) FROM t WHERE txt = 'ab'::char",
        ] {
            assert!(
                try_lower_sql(bad_sql, "t", &schema).is_none(),
                "expected None for mismatched/overflow cast: {bad_sql}"
            );
        }
    }

    #[test]
    fn t5_r2_gap01_02_03_typed_string_bool_cast_and_unary_neg_guards() {
        let mut fields = test_schema().fields().to_vec();
        fields.push(std::sync::Arc::new(Field::new(
            "flag",
            DataType::Boolean,
            true,
        )));
        let schema = Schema::new(fields);

        // T5-R2-GAP-01: TypedString valid cases
        for good_sql in [
            "SELECT count(*) FROM t WHERE d = date '2024-01-01'",
            "SELECT count(*) FROM t WHERE ts = date '2024-01-01'",
            "SELECT count(*) FROM t WHERE ts = timestamp '2024-01-01 00:00:00'",
            "SELECT count(*) FROM t WHERE ts = timestamp without time zone '2024-01-01 00:00:00'",
            "SELECT count(*) FROM t WHERE txt = text 'abc'",
            "SELECT count(*) FROM t WHERE txt = varchar 'abc'",
            "SELECT count(*) FROM t WHERE txt = varchar(10) 'abc'",
            "SELECT count(*) FROM t WHERE txt = char(4) 'ab'",
            "SELECT count(*) FROM t WHERE txt = 'ab'::bpchar",
            "SELECT count(*) FROM t WHERE flag = bool 'true'",
            "SELECT count(*) FROM t WHERE flag = boolean 'f'",
        ] {
            assert!(
                try_lower_sql(good_sql, "t", &schema).is_some(),
                "expected Some for valid TypedString: {good_sql}"
            );
        }

        // T5-R2-GAP-01: TypedString cross-type / invalid cases must reject (None)
        for bad_sql in [
            "SELECT count(*) FROM t WHERE d = text '2020-01-02'",
            "SELECT count(*) FROM t WHERE d = varchar '2020-01-02'",
            "SELECT count(*) FROM t WHERE d = timestamp '2024-01-01 00:00:00'",
            "SELECT count(*) FROM t WHERE d = timestamp '2024-01-01'",
            "SELECT count(*) FROM t WHERE ts = text '2024-01-01 00:00:00'",
            "SELECT count(*) FROM t WHERE ts = timestamptz '2024-01-01 00:00:00Z'",
            "SELECT count(*) FROM t WHERE ts = timestamp with time zone '2024-01-01 00:00:00Z'",
            "SELECT count(*) FROM t WHERE ts = date '2024-01-01 12:00:00'",
            "SELECT count(*) FROM t WHERE txt = date '2024-01-01'",
            "SELECT count(*) FROM t WHERE txt = int '42'",
            "SELECT count(*) FROM t WHERE txt = timestamp '2024-01-01 00:00:00'",
            "SELECT count(*) FROM t WHERE txt = timestamptz '2024-01-01 00:00:00Z'",
            "SELECT count(*) FROM t WHERE txt = char(4) 'abcde'",
            "SELECT count(*) FROM t WHERE txt = char(4) 'ab  '",
            "SELECT count(*) FROM t WHERE txt = 'ab '::bpchar",
            "SELECT count(*) FROM t WHERE txt = char 'ab'",
            "SELECT count(*) FROM t WHERE txt = varchar(2) 'abc'",
            "SELECT count(*) FROM t WHERE txt = ''::char(0)",
            "SELECT count(*) FROM t WHERE txt = ''::varchar(0)",
        ] {
            assert!(
                try_lower_sql(bad_sql, "t", &schema).is_none(),
                "expected None for invalid TypedString/Cast: {bad_sql}"
            );
        }

        // T5-R2-GAP-02: int4 -> boolean cast bounds
        for (sql, expected) in [
            ("SELECT count(*) FROM t WHERE flag = 0::boolean", false),
            ("SELECT count(*) FROM t WHERE flag = 1::boolean", true),
            ("SELECT count(*) FROM t WHERE flag = 2::boolean", true),
            (
                "SELECT count(*) FROM t WHERE flag = (-2147483648)::boolean",
                true,
            ),
            (
                "SELECT count(*) FROM t WHERE flag = 2147483647::boolean",
                true,
            ),
        ] {
            let plan = try_lower_sql(sql, "t", &schema).unwrap_or_else(|| panic!("sql={sql}"));
            assert!(
                matches!(
                    plan.filter,
                    Some(NativePred::Cmp {
                        val: KeyValue::Bool(v),
                        ..
                    }) if v == expected
                ),
                "sql={sql}"
            );
        }
        for bad_sql in [
            "SELECT count(*) FROM t WHERE flag = 9999999999::boolean",
            "SELECT count(*) FROM t WHERE flag = 2147483648::boolean",
            "SELECT count(*) FROM t WHERE flag = (-2147483649)::boolean",
            "SELECT count(*) FROM t WHERE flag = (-(-2147483648))::boolean",
            "SELECT count(*) FROM t WHERE flag = -2147483648::boolean",
            "SELECT count(*) FROM t WHERE flag = (1::bigint)::boolean",
        ] {
            assert!(
                try_lower_sql(bad_sql, "t", &schema).is_none(),
                "expected None for out-of-range/bigint->bool cast: {bad_sql}"
            );
        }

        // T5-R2-GAP-03: UnaryOp(Minus/Plus) with typed Cast vs untyped literals
        let p_s_untyped = try_lower_sql("SELECT count(*) FROM t WHERE s = -(-32768)", "t", &schema)
            .unwrap()
            .filter
            .unwrap();
        assert!(matches!(
            p_s_untyped,
            NativePred::Cmp {
                val: KeyValue::I64(32768),
                ..
            }
        ));
        let p_a_untyped = try_lower_sql(
            "SELECT count(*) FROM t WHERE a = -(-2147483648)",
            "t",
            &schema,
        )
        .unwrap()
        .filter
        .unwrap();
        assert!(matches!(
            p_a_untyped,
            NativePred::Cmp {
                val: KeyValue::I64(2_147_483_648),
                ..
            }
        ));
        for good_sql in [
            "SELECT count(*) FROM t WHERE s = -(10)::smallint",
            "SELECT count(*) FROM t WHERE a = -(10)::integer",
            "SELECT count(*) FROM t WHERE s = +(-32768)::smallint",
            "SELECT count(*) FROM t WHERE a = +(-2147483648)::integer",
            "SELECT count(*) FROM t WHERE f = +'1.5'::float8",
            "SELECT count(*) FROM t WHERE f = +'Infinity'::float8",
        ] {
            assert!(
                try_lower_sql(good_sql, "t", &schema).is_some(),
                "expected Some for valid unary op: {good_sql}"
            );
        }
        for bad_sql in [
            "SELECT count(*) FROM t WHERE s = -(-32768)::smallint",
            "SELECT count(*) FROM t WHERE a = -(-2147483648)::integer",
            "SELECT count(*) FROM t WHERE bi = -(-9223372036854775808)::bigint",
            "SELECT count(*) FROM t WHERE s = -(+(-32768)::smallint)",
            "SELECT count(*) FROM t WHERE s = -((-32768)::smallint)",
            "SELECT count(*) FROM t WHERE s = +40000::smallint",
            "SELECT count(*) FROM t WHERE txt = +'abc'",
            "SELECT count(*) FROM t WHERE txt = +'abc'::text",
            "SELECT count(*) FROM t WHERE txt = +varchar 'abc'",
            "SELECT count(*) FROM t WHERE flag = +true",
            "SELECT count(*) FROM t WHERE flag = +1::boolean",
            "SELECT count(*) FROM t WHERE d = +date '2024-01-01'",
            "SELECT count(*) FROM t WHERE f = +'1.5'",
            "SELECT count(*) FROM t WHERE f = -'1.5'",
        ] {
            assert!(
                try_lower_sql(bad_sql, "t", &schema).is_none(),
                "expected None for overflowing/invalid unary op: {bad_sql}"
            );
        }
    }

    #[test]
    fn t5_r3_bpchar_vs_text_trailing_space_guards() {
        let mut fields = test_schema().fields().to_vec();
        fields.push(std::sync::Arc::new(Field::new("c", DataType::Utf8, true)));
        let schema = Schema::new(fields);
        // Column `c` is at the end and has pg_oid == 1042 (bpchar); `txt` is not bpchar.
        let mut is_bpchar = vec![false; schema.fields().len()];
        let c_idx = schema.index_of("c").unwrap();
        is_bpchar[c_idx] = true;

        // Valid bpchar comparisons: untyped, varchar, and text without trailing spaces
        for good_sql in [
            "SELECT count(*) FROM t WHERE c = 'ab '",
            "SELECT count(*) FROM t WHERE c = varchar 'ab '",
            "SELECT count(*) FROM t WHERE c = 'ab '::varchar(4)",
            "SELECT count(*) FROM t WHERE c = 'ab '::character varying",
            "SELECT count(*) FROM t WHERE c = text 'ab'",
            "SELECT count(*) FROM t WHERE c = 'ab'::text",
            "SELECT count(*) FROM t WHERE c = text ''",
            "SELECT count(*) FROM t WHERE c IN ('ab ', varchar 'xy ')",
            "SELECT count(*) FROM t WHERE c BETWEEN varchar 'ab ' AND 'xy '",
            "SELECT count(*) FROM t WHERE c LIKE text 'ab '",
            // Non-bpchar `txt` still permits `text 'ab '`
            "SELECT count(*) FROM t WHERE txt = text 'ab '",
            "SELECT count(*) FROM t WHERE txt = 'ab '::text",
        ] {
            assert!(
                try_lower_sql_typed(good_sql, "t", &schema, &is_bpchar).is_some(),
                "expected Some for valid bpchar/text comparison: {good_sql}"
            );
        }

        // bpchar vs text TypedString/Cast with trailing spaces must reject cleanly (None)
        for bad_sql in [
            "SELECT count(*) FROM t WHERE c = text 'ab '",
            "SELECT count(*) FROM t WHERE text 'ab ' = c",
            "SELECT count(*) FROM t WHERE c != text 'ab '",
            "SELECT count(*) FROM t WHERE NOT (c = text 'ab ')",
            "SELECT count(*) FROM t WHERE c < text 'ab '",
            "SELECT count(*) FROM t WHERE c = 'ab '::text",
            "SELECT count(*) FROM t WHERE c = CAST('ab ' AS TEXT)",
            "SELECT count(*) FROM t WHERE c = ('ab '::text)",
            "SELECT count(*) FROM t WHERE c = (('ab ')::text)",
            "SELECT count(*) FROM t WHERE c = ('ab '::varchar)::text",
            "SELECT count(*) FROM t WHERE c = ('ab '::text)::varchar",
            "SELECT count(*) FROM t WHERE c = text ' '",
            "SELECT count(*) FROM t WHERE c IN (text 'ab ')",
            "SELECT count(*) FROM t WHERE c IN ('xy', 'ab '::text)",
            "SELECT count(*) FROM t WHERE c NOT IN (text 'ab ')",
            "SELECT count(*) FROM t WHERE c BETWEEN text 'ab ' AND text 'xy'",
            "SELECT count(*) FROM t WHERE c BETWEEN 'aa' AND text 'ab '",
            "SELECT count(*) FROM t WHERE c BETWEEN text 'ab ' AND NULL",
            "SELECT count(*) FROM t WHERE c = char(4) 'ab '",
            "SELECT count(*) FROM t WHERE c = 'ab '::bpchar",
        ] {
            assert!(
                try_lower_sql_typed(bad_sql, "t", &schema, &is_bpchar).is_none(),
                "expected None for bpchar vs trailing-space text literal: {bad_sql}"
            );
        }
    }

    #[test]
    fn t5_r4_case_when_zero_bpchar_rejects_cleanly() {
        let mut fields = test_schema().fields().to_vec();
        fields.push(std::sync::Arc::new(Field::new("c", DataType::Utf8, true)));
        let schema = Schema::new(fields);
        let mut is_bpchar = vec![false; schema.fields().len()];
        let c_idx = schema.index_of("c").unwrap();
        is_bpchar[c_idx] = true;

        for bad_sql in [
            "SELECT CASE WHEN a = 0 THEN c ELSE 'ab ' END AS k, count(*) FROM t GROUP BY k",
            "SELECT CASE WHEN a = 0 THEN c ELSE 'ab  ' END AS k, count(*) FROM t GROUP BY k",
            "SELECT CASE WHEN a = 0 THEN c ELSE 'ab' END AS k, count(*) FROM t GROUP BY k",
            "SELECT CASE WHEN a = 0 THEN c ELSE varchar 'ab ' END AS k, count(*) FROM t GROUP BY k",
            "SELECT CASE WHEN a = 0 THEN c ELSE text 'ab ' END AS k, count(*) FROM t GROUP BY k",
            "SELECT CASE WHEN a = 0 THEN c ELSE 'zz' END AS k, count(*) FROM t GROUP BY k",
        ] {
            assert!(
                try_lower_sql_typed(bad_sql, "t", &schema, &is_bpchar).is_none(),
                "expected None for CaseWhenZero with bpchar then_col: {bad_sql}"
            );
        }

        for good_sql in [
            "SELECT CASE WHEN a = 0 THEN txt ELSE varchar 'ab ' END AS k, count(*) FROM t GROUP BY k",
            "SELECT CASE WHEN a = 0 THEN txt ELSE 'ab ' END AS k, count(*) FROM t GROUP BY k",
            "SELECT CASE WHEN a = 0 THEN txt ELSE text 'ab ' END AS k, count(*) FROM t GROUP BY k",
        ] {
            assert!(
                try_lower_sql_typed(good_sql, "t", &schema, &is_bpchar).is_some(),
                "expected Some for CaseWhenZero with text/varchar then_col: {good_sql}"
            );
        }
    }

    #[test]
    fn t5_r3_gap02_varchar_vs_fixed_char_guards() {
        let mut fields = test_schema().fields().to_vec();
        fields.push(std::sync::Arc::new(Field::new("vc", DataType::Utf8, true)));
        fields.push(std::sync::Arc::new(Field::new("c", DataType::Utf8, true)));
        let schema = Schema::new(fields);
        let mut pg_oids = vec![0u32; schema.fields().len()];
        pg_oids[schema.index_of("txt").unwrap()] = 25;
        pg_oids[schema.index_of("vc").unwrap()] = 1043;
        pg_oids[schema.index_of("c").unwrap()] = 1042;

        // varchar (1043) vs fixed-width char(N)/bpchar must reject cleanly (None) across all shapes.
        for bad_sql in [
            "SELECT count(*) FROM t WHERE vc = 'ab'::char(4)",
            "SELECT count(*) FROM t WHERE vc = 'ab'::bpchar",
            "SELECT count(*) FROM t WHERE vc = 'ab'::char",
            "SELECT count(*) FROM t WHERE vc = 'ab '::char(4)",
            "SELECT count(*) FROM t WHERE vc = char(4) 'ab'",
            "SELECT count(*) FROM t WHERE vc = (('ab'::char(4)))",
            "SELECT count(*) FROM t WHERE vc = ('ab'::varchar)::char(4)",
            "SELECT count(*) FROM t WHERE vc = ('ab'::char(4))::varchar",
            "SELECT count(*) FROM t WHERE 'ab'::char(4) = vc",
            "SELECT count(*) FROM t WHERE vc != 'ab'::char(4)",
            "SELECT count(*) FROM t WHERE NOT (vc = 'ab'::char(4))",
            "SELECT count(*) FROM t WHERE vc > 'ab'::char(4)",
            "SELECT count(*) FROM t WHERE vc <= 'ab'::char(4)",
            "SELECT count(*) FROM t WHERE vc IN ('ab'::char(4))",
            "SELECT count(*) FROM t WHERE vc IN ('xy', 'ab'::char(4))",
            "SELECT count(*) FROM t WHERE vc NOT IN ('ab'::bpchar)",
            "SELECT count(*) FROM t WHERE vc BETWEEN 'aa' AND 'ab'::char(4)",
            "SELECT count(*) FROM t WHERE vc BETWEEN 'ab'::char(4) AND 'ac'",
            "SELECT count(*) FROM t WHERE vc BETWEEN NULL AND 'ab'::char(4)",
            "SELECT CASE WHEN a = 0 THEN vc ELSE 'ab'::char(4) END AS k, count(*) FROM t GROUP BY k",
            "SELECT CASE WHEN a = 0 THEN vc ELSE 'ab'::bpchar END AS k, count(*) FROM t GROUP BY k",
            "SELECT CASE WHEN a = 0 THEN txt ELSE 'ab'::char(4) END AS k, count(*) FROM t GROUP BY k",
        ] {
            assert!(
                try_lower_sql_with_oids(bad_sql, "t", &schema, &pg_oids).is_none(),
                "expected None for varchar vs char(N)/bpchar: {bad_sql}"
            );
        }

        // Valid varchar vs varchar/text/untyped/LIKE AND text (25) vs char(4) still lower cleanly.
        for good_sql in [
            "SELECT count(*) FROM t WHERE vc = 'ab '",
            "SELECT count(*) FROM t WHERE vc = 'ab '::varchar(4)",
            "SELECT count(*) FROM t WHERE vc = 'ab '::varchar",
            "SELECT count(*) FROM t WHERE vc = 'ab '::text",
            "SELECT count(*) FROM t WHERE vc LIKE 'ab'::char(4)",
            "SELECT count(*) FROM t WHERE vc LIKE 'ab'::bpchar",
            "SELECT count(*) FROM t WHERE txt = 'ab'::char(4)",
            "SELECT count(*) FROM t WHERE txt = 'ab'::bpchar",
            "SELECT count(*) FROM t WHERE c = 'ab'::char(4)",
            "SELECT count(*) FROM t WHERE c = 'ab'::bpchar",
            "SELECT CASE WHEN a = 0 THEN vc ELSE 'ab '::varchar(4) END AS k, count(*) FROM t GROUP BY k",
            "SELECT CASE WHEN a = 0 THEN vc ELSE 'ab '::text END AS k, count(*) FROM t GROUP BY k",
        ] {
            assert!(
                try_lower_sql_with_oids(good_sql, "t", &schema, &pg_oids).is_some(),
                "expected Some for valid varchar/text/bpchar query: {good_sql}"
            );
        }
    }

    #[test]
    fn window_queries_never_lower_to_fast_path() {
        let schema = test_schema();
        let pg_oids = vec![0u32; schema.fields().len()];
        for sql in [
            "SELECT a, sum(b) OVER () FROM t",
            "SELECT a FROM t WINDOW w AS (ORDER BY a)",
            "SELECT a FROM t ORDER BY row_number() OVER ()",
            "SELECT (a, row_number() OVER ()) FROM t",
            "SELECT substring(txt FROM row_number() OVER ()::int FOR 1) FROM t",
            "SELECT a FROM t GROUP BY a HAVING count(*) > 0 ORDER BY rank() OVER (ORDER BY a)",
            "SELECT a FROM t GROUP BY date_trunc('day', row_number() OVER ())",
            "SELECT sum(octet_length(txt) OVER ()) FROM t",
        ] {
            assert!(
                try_lower_sql_with_oids(sql, "t", &schema, &pg_oids).is_none(),
                "expected None for window query: {sql}"
            );
        }
    }

    #[test]
    fn rollup_totals_grouping_never_lower_to_fast_path() {
        let schema = test_schema();
        let pg_oids = vec![0u32; schema.fields().len()];
        for (sql, dialect) in [
            (
                "SELECT a, b, count(*) FROM t GROUP BY ROLLUP(a, b)",
                SqlDialect::Postgres,
            ),
            (
                "SELECT a, b, count(*) FROM t GROUP BY ROLLUP(a, b)",
                SqlDialect::ClickHouse,
            ),
            (
                "SELECT a, b, count() FROM t GROUP BY a, b WITH ROLLUP",
                SqlDialect::ClickHouse,
            ),
            (
                "SELECT a, count() FROM t GROUP BY a WITH TOTALS",
                SqlDialect::ClickHouse,
            ),
            (
                "SELECT a, b, count() FROM t GROUP BY a, b WITH ROLLUP WITH TOTALS",
                SqlDialect::ClickHouse,
            ),
            (
                "SELECT a, count() FROM t GROUP BY ALL WITH TOTALS",
                SqlDialect::ClickHouse,
            ),
            ("SELECT count(*) FROM t GROUP BY ()", SqlDialect::Postgres),
            (
                "SELECT a, GROUPING(a), count(*) FROM t GROUP BY a",
                SqlDialect::Postgres,
            ),
            (
                "SELECT a, count(*) FROM t GROUP BY a HAVING GROUPING(a) = 0",
                SqlDialect::Postgres,
            ),
            (
                "SELECT a, count(*) FROM t GROUP BY a ORDER BY GROUPING(a)",
                SqlDialect::Postgres,
            ),
            ("SELECT GROUPING(a) FROM t", SqlDialect::Postgres),
        ] {
            let q = crate::dialect::parse_query(sql, dialect).unwrap();
            assert!(
                try_lower_query_with_oids(&q, "t", &schema, &pg_oids).is_none(),
                "expected None for M2.3 query ({dialect:?}): {sql}"
            );
        }
    }

    #[test]
    fn issue13_rejects_tablesample_and_table_alias_column_lists() {
        let schema = test_schema();
        for bad_sql in [
            "SELECT count(*) FROM t TABLESAMPLE SYSTEM (10)",
            "SELECT a FROM t TABLESAMPLE BERNOULLI (50)",
            "SELECT count(*) FROM t TABLESAMPLE SYSTEM (10) REPEATABLE (42)",
            "SELECT count(*) FROM t AS s TABLESAMPLE SYSTEM (10)",
            "SELECT a FROM t AS e(x)",
            "SELECT count(*) FROM t e(x, y)",
            "SELECT a FROM t(1)",
            "SELECT a FROM t WITH (NOLOCK)",
            "SELECT a FROM t PARTITION (p1)",
            "SELECT a FROM t WITH ORDINALITY",
        ] {
            assert!(
                try_lower_sql(bad_sql, "t", &schema).is_none(),
                "expected try_lower_sql to return None for {bad_sql}"
            );
        }

        for sample_sql in [
            "SELECT count(*) FROM t TABLESAMPLE SYSTEM (10)",
            "SELECT a FROM t TABLESAMPLE BERNOULLI (25) REPEATABLE (1)",
            "SELECT * FROM (SELECT a FROM t) sub TABLESAMPLE SYSTEM (10)",
            "WITH c AS (SELECT a FROM t TABLESAMPLE SYSTEM (5)) SELECT count(*) FROM c",
            "SELECT count(*) FROM t a JOIN t b TABLESAMPLE BERNOULLI (10) ON a.a = b.a",
            "SELECT count(*) FROM t WHERE a IN (SELECT a FROM t TABLESAMPLE SYSTEM (10))",
            "SELECT count(*) FROM t WHERE a = ANY (SELECT a FROM t TABLESAMPLE SYSTEM (10))",
            "SELECT count(*) FROM t WHERE a > ALL (SELECT a FROM t TABLESAMPLE BERNOULLI (10))",
            "SELECT count(*) FROM t UNION ALL SELECT count(*) FROM t TABLESAMPLE SYSTEM (10)",
        ] {
            let err = check_unsupported_ordered_set(sample_sql).unwrap_err();
            assert!(err.contains("TABLESAMPLE"), "{sample_sql} -> {err}");
        }

        for alias_sql in [
            "SELECT x FROM t AS e(x)",
            "WITH c AS (SELECT x FROM t AS e(x)) SELECT x FROM c",
            "SELECT count(*) FROM t a(x) JOIN t b ON a.x = b.a",
            "SELECT x FROM (SELECT a FROM t) AS s(x)",
        ] {
            let err = check_unsupported_ordered_set(alias_sql).unwrap_err();
            assert!(
                err.contains("table column alias lists"),
                "{alias_sql} -> {err}"
            );
        }

        assert!(
            check_unsupported_ordered_set("SELECT count(*) FROM t WHERE txt = 'tablesample'")
                .is_ok()
        );
        assert!(try_lower_sql("SELECT e.a FROM t AS e", "t", &schema).is_some());
    }

    #[test]
    fn test_q18_clickhouse_dialect_lowering() {
        let schema = std::sync::Arc::new(Schema::new(vec![
            Field::new("userid", DataType::Int64, false),
            Field::new(
                "eventtime",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None),
                false,
            ),
            Field::new("searchphrase", DataType::Utf8, false),
        ]));
        let sql = "SELECT UserID, extract(minute FROM EventTime) AS m, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, m, SearchPhrase ORDER BY COUNT(*) DESC LIMIT 10;";
        let q = crate::dialect::parse_query(sql, crate::dialect::SqlDialect::ClickHouse).unwrap();
        let lowered = try_lower_query_with_oids(&q, "hits", &schema, &[20, 1114, 25]);
        assert!(
            lowered.is_some(),
            "Q18 failed to lower in ClickHouse dialect"
        );
    }
}
