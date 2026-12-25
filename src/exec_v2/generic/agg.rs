//! Grouped aggregate accumulators for the generic evaluator.
//!
//! Implements SQL and ClickHouse aggregates with the `-If` combinator and
//! `FILTER (WHERE ...)`. Approximate aggregates follow ClickHouse semantics:
//! - `uniq`, `uniqCombined`, `uniqHLL12`, `approx_count_distinct`: HyperLogLog (2^12
//!   registers, exact up to 256 distinct values per group, ~1.6% standard error beyond).
//! - `quantile(level)`, `median`, `quantileTDigest`, `quantileTiming`: reservoir sampling
//!   (8,192 samples, exact below that) with linear interpolation.
//! - `quantileExact`, `medianExact`, `percentile_cont`, `percentile_disc`: exact.

use std::{any::Any, collections::HashSet, sync::Arc};

use arrow::{
    array::{
        Array, ArrayRef, AsArray, BooleanArray, Date32Array, Float64Array, Int64Array, NullArray,
        StringArray, TimestampMicrosecondArray, UInt64Array,
    },
    datatypes::{
        DataType, Date32Type, Float64Type, Int64Type, TimeUnit, TimestampMicrosecondType,
        UInt64Type,
    },
};
use sqlparser::ast::{
    BinaryOperator, DuplicateTreatment, Expr, Function, FunctionArg, FunctionArgExpr,
    FunctionArguments, UnaryOperator, Value,
};

use super::expr::{cast_arr, is_float, is_int, is_str, is_uint, type_name, R};
use crate::{
    dialect::{func_name_lower, SqlDialect},
    format_v2::index::{canonical_f64_bits, pg_f64_cmp, pg_f64_max, trim_bpchar_bytes},
};

const BASES: &[&str] = &[
    "count",
    "sum",
    "avg",
    "mean",
    "min",
    "max",
    "any",
    "any_value",
    "anylast",
    "argmin",
    "argmax",
    "arg_min",
    "arg_max",
    "uniq",
    "uniqexact",
    "uniqcombined",
    "uniqcombined64",
    "uniqhll12",
    "approx_count_distinct",
    "quantile",
    "quantileexact",
    "quantiletdigest",
    "quantiletiming",
    "quantiledeterministic",
    "median",
    "medianexact",
    "percentile_cont",
    "percentile_disc",
    "stddevpop",
    "stddevsamp",
    "stddev",
    "stddev_pop",
    "stddev_samp",
    "varpop",
    "varsamp",
    "variance",
    "var_pop",
    "var_samp",
    "bool_and",
    "bool_or",
    "every",
];

/// `(base_name, has_if_combinator)` for aggregate function names.
pub(crate) fn parse_agg_name(name: &str) -> Option<(&'static str, bool)> {
    if let Some(b) = BASES.iter().find(|b| **b == name) {
        return Some((b, false));
    }
    let stripped = name.strip_suffix("if")?;
    BASES.iter().find(|b| **b == stripped).map(|b| (*b, true))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QuantileKind {
    ApproxInterp,
    ExactFloor,
    PercentileCont { desc: bool },
    PercentileDisc { desc: bool },
}

impl QuantileKind {
    #[inline]
    fn is_exact(self) -> bool {
        !matches!(self, QuantileKind::ApproxInterp)
    }

    #[inline]
    fn skip_nan(self) -> bool {
        matches!(self, QuantileKind::ApproxInterp | QuantileKind::ExactFloor)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum AggFn {
    CountStar,
    Count,
    Sum,
    Avg,
    Min,
    Max,
    Any,
    AnyLast,
    ArgMin,
    ArgMax,
    UniqExact,
    Uniq,
    Quantile {
        level: Option<f64>,
        kind: QuantileKind,
    },
    Var {
        samp: bool,
        sqrt: bool,
    },
    BoolAnd,
    BoolOr,
}

#[derive(Debug, Clone)]
pub(crate) struct AggSpec {
    pub(crate) func: AggFn,
    pub(crate) args: Vec<Expr>,
    pub(crate) cond: Option<Expr>,
}

fn is_float_or_numeric_dt(dt: &sqlparser::ast::DataType) -> bool {
    match dt {
        sqlparser::ast::DataType::Float(_)
        | sqlparser::ast::DataType::Float4
        | sqlparser::ast::DataType::Float8
        | sqlparser::ast::DataType::Float32
        | sqlparser::ast::DataType::Float64
        | sqlparser::ast::DataType::Double(_)
        | sqlparser::ast::DataType::DoublePrecision
        | sqlparser::ast::DataType::Real
        | sqlparser::ast::DataType::Numeric(_)
        | sqlparser::ast::DataType::Decimal(_)
        | sqlparser::ast::DataType::Dec(_) => true,
        sqlparser::ast::DataType::Custom(name, mods) if name.0.len() == 1 => {
            let Some(id) = name.0[0].as_ident() else {
                return false;
            };
            let unquoted = id.quote_style.is_none();
            let allow_pg_quoted =
                id.quote_style == Some('"') && super::is_pg_quoted_typname(id.value.as_str());
            if !(unquoted || allow_pg_quoted) {
                return false;
            }
            let lower = id.value.to_ascii_lowercase();
            match lower.as_str() {
                "float4" | "float8" | "float32" | "float64" | "double" | "double precision"
                | "real" => mods.is_empty(),
                "float" => {
                    mods.is_empty()
                        || (mods.len() == 1
                            && mods[0]
                                .trim()
                                .parse::<u64>()
                                .is_ok_and(|p| (1..=53).contains(&p)))
                }
                "numeric" | "decimal" | "dec" => {
                    mods.is_empty()
                        || (mods.len() == 1 && mods[0].trim().parse::<u64>().is_ok())
                        || (mods.len() == 2
                            && mods[0].trim().parse::<u64>().is_ok()
                            && mods[1].trim().parse::<i64>().is_ok())
                }
                _ => false,
            }
        }
        _ => false,
    }
}

fn is_int_dt(dt: &sqlparser::ast::DataType) -> bool {
    match dt {
        sqlparser::ast::DataType::TinyInt(_)
        | sqlparser::ast::DataType::SmallInt(_)
        | sqlparser::ast::DataType::MediumInt(_)
        | sqlparser::ast::DataType::Int(_)
        | sqlparser::ast::DataType::Integer(_)
        | sqlparser::ast::DataType::Int2(_)
        | sqlparser::ast::DataType::Int4(_)
        | sqlparser::ast::DataType::Int8(_)
        | sqlparser::ast::DataType::BigInt(_)
        | sqlparser::ast::DataType::Int64 => true,
        sqlparser::ast::DataType::Custom(name, mods) if name.0.len() == 1 && mods.is_empty() => {
            let Some(id) = name.0[0].as_ident() else {
                return false;
            };
            let unquoted = id.quote_style.is_none();
            let allow_pg_quoted =
                id.quote_style == Some('"') && super::is_pg_quoted_typname(id.value.as_str());
            if !(unquoted || allow_pg_quoted) {
                return false;
            }
            matches!(
                id.value.to_ascii_lowercase().as_str(),
                "tinyint"
                    | "smallint"
                    | "mediumint"
                    | "int"
                    | "integer"
                    | "int2"
                    | "int4"
                    | "int8"
                    | "bigint"
                    | "int64"
            )
        }
        _ => false,
    }
}

fn is_null_percentile_level(e: &Expr) -> bool {
    match e {
        Expr::Value(v) => matches!(v.value, Value::Null),
        Expr::Nested(x) => is_null_percentile_level(x),
        Expr::UnaryOp {
            op: UnaryOperator::Plus | UnaryOperator::Minus,
            expr,
        } => is_null_percentile_level(expr),
        Expr::Cast {
            expr, data_type, ..
        } if is_float_or_numeric_dt(data_type) || is_int_dt(data_type) => {
            is_null_percentile_level(expr)
        }
        _ => false,
    }
}

fn percentile_level_param(e: &Expr) -> R<Option<f64>> {
    if is_null_percentile_level(e) {
        return Ok(None);
    }
    let level = number_param(e).ok_or("percentile level must be a constant")?;
    if !level.is_finite() || !(0.0..=1.0).contains(&level) {
        return Err(format!("percentile value {level} is not between 0 and 1"));
    }
    Ok(Some(level))
}

fn parse_float_str(s: &str) -> Option<f64> {
    let t = s.trim();
    if t.eq_ignore_ascii_case("nan") {
        Some(f64::NAN)
    } else if matches!(
        t.to_ascii_lowercase().as_str(),
        "infinity" | "+infinity" | "inf" | "+inf"
    ) {
        Some(f64::INFINITY)
    } else if matches!(t.to_ascii_lowercase().as_str(), "-infinity" | "-inf") {
        Some(f64::NEG_INFINITY)
    } else {
        t.parse().ok()
    }
}

fn number_param(e: &Expr) -> Option<f64> {
    match e {
        Expr::Value(v) => match &v.value {
            Value::Number(s, _) => s.parse().ok(),
            _ => None,
        },
        Expr::UnaryOp { op, expr } => match op {
            sqlparser::ast::UnaryOperator::Plus => number_param(expr),
            sqlparser::ast::UnaryOperator::Minus => number_param(expr).map(|v| -v),
            _ => None,
        },
        Expr::Nested(x) => number_param(x),
        Expr::Cast {
            expr, data_type, ..
        } if is_float_or_numeric_dt(data_type) => match expr.as_ref() {
            Expr::Value(v) => match &v.value {
                Value::SingleQuotedString(s) => parse_float_str(s),
                _ => number_param(expr),
            },
            _ => number_param(expr),
        },
        Expr::TypedString(ts) if is_float_or_numeric_dt(&ts.data_type) => ts
            .value
            .value
            .clone()
            .into_string()
            .and_then(|s| parse_float_str(&s)),
        _ => None,
    }
}

pub(crate) fn parse_agg(f: &Function) -> R<AggSpec> {
    parse_agg_inner(f, false)
}

pub(crate) fn parse_window_agg(f: &Function) -> R<AggSpec> {
    let name = func_name_lower(f);
    let spec = parse_agg_inner(f, true).map_err(|e| {
        if e.ends_with("is not an aggregate") {
            format!("unsupported window function {name}()")
        } else {
            e
        }
    })?;
    if !matches!(
        spec.func,
        AggFn::CountStar
            | AggFn::Count
            | AggFn::Sum
            | AggFn::Avg
            | AggFn::Min
            | AggFn::Max
            | AggFn::BoolAnd
            | AggFn::BoolOr
    ) {
        return Err(format!("unsupported window function {name}()"));
    }
    Ok(spec)
}

fn parse_agg_inner(f: &Function, allow_over: bool) -> R<AggSpec> {
    let name = func_name_lower(f);
    let (base, is_if) =
        parse_agg_name(&name).ok_or_else(|| format!("{name} is not an aggregate"))?;
    if !allow_over && f.over.is_some() {
        return Err(format!(
            "window function {name}() OVER (...) is not allowed in this context"
        ));
    }
    let mut distinct = false;
    let mut star = false;
    let mut args: Vec<Expr> = Vec::new();
    match &f.args {
        FunctionArguments::None => {}
        FunctionArguments::Subquery(_) => return Err(format!("unsupported arguments to {name}()")),
        FunctionArguments::List(l) => {
            if !l.clauses.is_empty() {
                return Err(format!("unsupported clause inside {name}()"));
            }
            distinct = matches!(l.duplicate_treatment, Some(DuplicateTreatment::Distinct));
            if allow_over && distinct {
                return Err("DISTINCT is not implemented for window functions".into());
            }
            for a in &l.args {
                match a {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => args.push(e.clone()),
                    FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => star = true,
                    _ => return Err(format!("unsupported argument in {name}()")),
                }
            }
        }
    }
    let mut cond = None;
    if is_if {
        cond = Some(
            args.pop()
                .ok_or_else(|| format!("{name}() requires a condition argument"))?,
        );
    }
    if let Some(filter) = &f.filter {
        cond = Some(match cond {
            Some(c) => Expr::BinaryOp {
                left: Box::new(c),
                op: BinaryOperator::And,
                right: Box::new((**filter).clone()),
            },
            None => (**filter).clone(),
        });
    }
    let params: Vec<f64> = match &f.parameters {
        FunctionArguments::List(l) => l
            .args
            .iter()
            .map(|a| match a {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => number_param(e),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| format!("{name}() parameters must be numeric constants"))?,
        _ => vec![],
    };
    let level = params.first().copied().unwrap_or(0.5);
    if !level.is_finite() || !(0.0..=1.0).contains(&level) {
        return Err(format!("{name}() level must be within [0, 1]"));
    }
    let want = |k: usize, args: &Vec<Expr>| -> R<()> {
        if args.len() == k {
            Ok(())
        } else {
            Err(format!(
                "{name}() expects {k} argument(s), got {}",
                args.len()
            ))
        }
    };

    let func = match base {
        "count" => {
            if distinct {
                if args.is_empty() {
                    return Err("count(DISTINCT) requires arguments".into());
                }
                AggFn::UniqExact
            } else if star
                || args.is_empty()
                || (args.len() == 1 && {
                    let mut e = &args[0];
                    while let Expr::Nested(inner) = e {
                        e = inner;
                    }
                    matches!(e, Expr::Value(v) if !matches!(v.value, sqlparser::ast::Value::Null))
                })
            {
                args.clear();
                AggFn::CountStar
            } else {
                want(1, &args)?;
                AggFn::Count
            }
        }
        "sum" | "avg" | "mean" if distinct => {
            return Err(format!("{name}(DISTINCT ...) is not supported yet"))
        }
        "sum" => {
            want(1, &args)?;
            AggFn::Sum
        }
        "avg" | "mean" => {
            want(1, &args)?;
            AggFn::Avg
        }
        "min" => {
            want(1, &args)?;
            AggFn::Min
        }
        "max" => {
            want(1, &args)?;
            AggFn::Max
        }
        "any" | "any_value" => {
            want(1, &args)?;
            AggFn::Any
        }
        "anylast" => {
            want(1, &args)?;
            AggFn::AnyLast
        }
        "argmin" | "arg_min" => {
            want(2, &args)?;
            AggFn::ArgMin
        }
        "argmax" | "arg_max" => {
            want(2, &args)?;
            AggFn::ArgMax
        }
        "uniqexact" => {
            if args.is_empty() {
                return Err("uniqExact() requires arguments".into());
            }
            AggFn::UniqExact
        }
        "uniq" | "uniqcombined" | "uniqcombined64" | "uniqhll12" | "approx_count_distinct" => {
            if args.is_empty() {
                return Err(format!("{name}() requires arguments"));
            }
            if distinct {
                AggFn::UniqExact
            } else {
                AggFn::Uniq
            }
        }
        "quantile" | "quantiletdigest" | "quantiletiming" | "quantiledeterministic" => {
            if base == "quantiledeterministic" {
                args.truncate(1);
            }
            want(1, &args)?;
            AggFn::Quantile {
                level: Some(level),
                kind: QuantileKind::ApproxInterp,
            }
        }
        "median" => {
            want(1, &args)?;
            AggFn::Quantile {
                level: Some(0.5),
                kind: QuantileKind::ApproxInterp,
            }
        }
        "quantileexact" | "medianexact" => {
            want(1, &args)?;
            AggFn::Quantile {
                level: Some(if base == "medianexact" { 0.5 } else { level }),
                kind: QuantileKind::ExactFloor,
            }
        }
        "percentile_cont" | "percentile_disc" => {
            // PostgreSQL: percentile_cont(0.5) WITHIN GROUP (ORDER BY x)
            if is_if {
                return Err(format!("{name}() is not supported with WITHIN GROUP"));
            }
            if distinct {
                return Err(format!("{name}() does not support DISTINCT"));
            }
            if !matches!(f.parameters, FunctionArguments::None) {
                return Err(format!("{name}() does not accept parametric arguments"));
            }
            want(1, &args)?;
            let level = percentile_level_param(&args[0])?;
            if f.within_group.len() != 1 {
                return Err(format!(
                    "{name}() requires WITHIN GROUP (ORDER BY <expr>) with 1 sort expression"
                ));
            }
            let order = &f.within_group[0];
            let desc = order.options.asc == Some(false);
            args = vec![order.expr.clone()];
            AggFn::Quantile {
                level,
                kind: if base == "percentile_cont" {
                    QuantileKind::PercentileCont { desc }
                } else {
                    QuantileKind::PercentileDisc { desc }
                },
            }
        }
        "stddevpop" | "stddev_pop" => {
            want(1, &args)?;
            AggFn::Var {
                samp: false,
                sqrt: true,
            }
        }
        "stddevsamp" | "stddev_samp" | "stddev" => {
            want(1, &args)?;
            AggFn::Var {
                samp: true,
                sqrt: true,
            }
        }
        "varpop" | "var_pop" => {
            want(1, &args)?;
            AggFn::Var {
                samp: false,
                sqrt: false,
            }
        }
        "varsamp" | "var_samp" | "variance" => {
            want(1, &args)?;
            AggFn::Var {
                samp: true,
                sqrt: false,
            }
        }
        "bool_and" | "every" => {
            want(1, &args)?;
            AggFn::BoolAnd
        }
        "bool_or" => {
            want(1, &args)?;
            AggFn::BoolOr
        }
        _ => return Err(format!("unsupported aggregate {name}()")),
    };
    if !f.within_group.is_empty() && !matches!(base, "percentile_cont" | "percentile_disc") {
        return Err(format!("WITHIN GROUP is not supported for {name}()"));
    }
    Ok(AggSpec { func, args, cond })
}

// ---------------------------------------------------------------------------------------
// Value canonicalization
// ---------------------------------------------------------------------------------------

/// Canonical physical type used by value-based accumulators.
pub(crate) fn canon_type(dt: &DataType) -> DataType {
    match dt {
        d if is_int(d) => DataType::Int64,
        d if is_uint(d) => DataType::UInt64,
        d if is_float(d) => DataType::Float64,
        d if is_str(d) => DataType::Utf8,
        DataType::Timestamp(_, _) => DataType::Timestamp(TimeUnit::Microsecond, None),
        DataType::Date64 => DataType::Date32,
        other => other.clone(),
    }
}

pub(crate) fn canon(a: &ArrayRef) -> R<ArrayRef> {
    cast_arr(a, &canon_type(a.data_type()))
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Val {
    I(i64),
    U(u64),
    F(f64),
    S(Box<str>),
    B(bool),
}

impl Val {
    pub(crate) fn extra_heap_bytes(&self) -> usize {
        match self {
            Val::S(s) => s.len(),
            _ => 0,
        }
    }

    pub(crate) fn cmp_bpchar(&self, o: &Val, is_bpchar: bool) -> std::cmp::Ordering {
        use std::cmp::Ordering::Equal;
        match (self, o) {
            (Val::I(a), Val::I(b)) => a.cmp(b),
            (Val::U(a), Val::U(b)) => a.cmp(b),
            (Val::F(a), Val::F(b)) => pg_f64_cmp(*a, *b),
            (Val::S(a), Val::S(b)) => {
                if is_bpchar {
                    trim_bpchar_bytes(a.as_bytes()).cmp(trim_bpchar_bytes(b.as_bytes()))
                } else {
                    a.cmp(b)
                }
            }
            (Val::B(a), Val::B(b)) => a.cmp(b),
            _ => Equal,
        }
    }
}

pub(crate) fn val_at(a: &ArrayRef, i: usize) -> Option<Val> {
    if a.is_null(i) {
        return None;
    }
    Some(match a.data_type() {
        DataType::Int64 => Val::I(a.as_primitive::<Int64Type>().value(i)),
        DataType::UInt64 => Val::U(a.as_primitive::<UInt64Type>().value(i)),
        DataType::Float64 => Val::F(a.as_primitive::<Float64Type>().value(i)),
        DataType::Date32 => Val::I(a.as_primitive::<Date32Type>().value(i) as i64),
        DataType::Timestamp(_, _) => Val::I(a.as_primitive::<TimestampMicrosecondType>().value(i)),
        DataType::Utf8 => Val::S(a.as_string::<i32>().value(i).into()),
        DataType::Boolean => Val::B(a.as_boolean().value(i)),
        _ => return None,
    })
}

pub(crate) fn build_vals(dt: &DataType, vals: Vec<Option<Val>>) -> ArrayRef {
    let n = vals.len();
    match dt {
        DataType::Int64 => Arc::new(Int64Array::from_iter(vals.into_iter().map(|v| match v {
            Some(Val::I(x)) => Some(x),
            _ => None,
        }))),
        DataType::UInt64 => Arc::new(UInt64Array::from_iter(vals.into_iter().map(|v| match v {
            Some(Val::U(x)) => Some(x),
            _ => None,
        }))),
        DataType::Float64 => Arc::new(Float64Array::from_iter(vals.into_iter().map(|v| match v {
            Some(Val::F(x)) => Some(x),
            _ => None,
        }))),
        DataType::Date32 => Arc::new(Date32Array::from_iter(vals.into_iter().map(|v| match v {
            Some(Val::I(x)) => Some(x as i32),
            _ => None,
        }))),
        DataType::Timestamp(_, _) => Arc::new(TimestampMicrosecondArray::from_iter(
            vals.into_iter().map(|v| match v {
                Some(Val::I(x)) => Some(x),
                _ => None,
            }),
        )),
        DataType::Utf8 => Arc::new(StringArray::from_iter(vals.into_iter().map(|v| match v {
            Some(Val::S(x)) => Some(x.into_string()),
            _ => None,
        }))),
        DataType::Boolean => Arc::new(BooleanArray::from_iter(vals.into_iter().map(|v| match v {
            Some(Val::B(x)) => Some(x),
            _ => None,
        }))),
        _ => Arc::new(NullArray::new(n)),
    }
}

#[inline]
fn mix64(mut x: u64) -> u64 {
    x ^= x >> 33;
    x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
    x ^= x >> 33;
    x = x.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    x ^ (x >> 33)
}

fn hasher() -> ahash::RandomState {
    ahash::RandomState::with_seeds(
        0x5eed_1a31_0000_0001,
        0x5eed_1a31_0000_0002,
        0x5eed_1a31_0000_0003,
        0x5eed_1a31_0000_0004,
    )
}

/// 64-bit hash of each row over the (canonicalized) argument columns.
fn row_hashes(args: &[ArrayRef], is_bpchar: &[bool], len: usize) -> Vec<u64> {
    let rs = hasher();
    let mut out = vec![0x9e37_79b9_7f4a_7c15u64; len];
    for (idx, a) in args.iter().enumerate() {
        let bp = is_bpchar.get(idx).copied().unwrap_or(false);
        match a.data_type() {
            DataType::Utf8 => {
                let s = a.as_string::<i32>();
                for (i, h) in out.iter_mut().enumerate() {
                    if s.is_valid(i) {
                        let bytes = if bp {
                            trim_bpchar_bytes(s.value(i).as_bytes())
                        } else {
                            s.value(i).as_bytes()
                        };
                        *h = mix64(h.rotate_left(5) ^ rs.hash_one(bytes));
                    }
                }
            }
            _ => {
                for (i, h) in out.iter_mut().enumerate() {
                    let v = match val_at(a, i) {
                        Some(Val::I(x)) => x as u64,
                        Some(Val::U(x)) => x,
                        Some(Val::F(x)) => canonical_f64_bits(x),
                        Some(Val::B(b)) => b as u64,
                        _ => continue,
                    };
                    *h = mix64(h.rotate_left(5) ^ rs.hash_one(v));
                }
            }
        }
    }
    out
}

// ---------------------------------------------------------------------------------------
// Accumulator trait
// ---------------------------------------------------------------------------------------

pub(crate) trait Acc: Send {
    /// Accumulate rows; `gids[r]` is the group of row `r`, `mask` is pre-null-stripped.
    fn update(
        &mut self,
        gids: &[u32],
        ngroups: usize,
        args: &[ArrayRef],
        mask: Option<&BooleanArray>,
    ) -> R<()>;
    /// Merge `other`, whose group `i` corresponds to `map[i]` in `self`.
    fn merge(&mut self, other: Box<dyn Acc>, map: &[u32], ngroups: usize) -> R<()>;
    fn finish(&mut self, ngroups: usize) -> R<ArrayRef>;
    fn clone_box(&self) -> Box<dyn Acc>;
    fn into_any(self: Box<Self>) -> Box<dyn Any>;
    fn estimated_bytes(&self) -> usize;
}

fn downcast<T: 'static>(b: Box<dyn Acc>) -> R<Box<T>> {
    b.into_any()
        .downcast::<T>()
        .map_err(|_| "internal error: mismatched aggregate states".to_string())
}

#[inline]
fn row_ok(r: usize, args: &[ArrayRef], mask: Option<&BooleanArray>) -> bool {
    mask.is_none_or(|m| m.value(r))
        && args
            .iter()
            .all(|a| *a.data_type() != DataType::Null && !a.is_null(r))
}

pub(crate) fn make_acc(
    spec: &AggSpec,
    arg_types: &[DataType],
    arg_is_bpchar: &[bool],
    dialect: SqlDialect,
) -> R<Box<dyn Acc>> {
    let ch = dialect.is_clickhouse();
    let t0 = arg_types.first().map(canon_type).unwrap_or(DataType::Null);
    let bp0 = arg_is_bpchar.first().copied().unwrap_or(false);
    Ok(match &spec.func {
        AggFn::CountStar | AggFn::Count => Box::new(CountAcc { v: vec![] }),
        AggFn::Sum => {
            let float = match &t0 {
                DataType::Float64 => true,
                DataType::Int64 | DataType::UInt64 | DataType::Boolean | DataType::Null => false,
                other => return Err(format!("sum() is not defined for {}", type_name(other))),
            };
            Box::new(SumAcc {
                float,
                i: vec![],
                f: vec![],
                seen: vec![],
                null_if_empty: !ch,
            })
        }
        AggFn::Avg | AggFn::Var { .. } => {
            if !(matches!(
                t0,
                DataType::Int64
                    | DataType::UInt64
                    | DataType::Float64
                    | DataType::Boolean
                    | DataType::Null
            )) {
                return Err(format!(
                    "numeric aggregate is not defined for {}",
                    type_name(&t0)
                ));
            }
            match spec.func {
                AggFn::Avg => Box::new(AvgAcc {
                    s: vec![],
                    c: vec![],
                }),
                AggFn::Var { samp, sqrt } => Box::new(VarAcc {
                    n: vec![],
                    mean: vec![],
                    m2: vec![],
                    samp,
                    sqrt,
                }),
                _ => unreachable!(),
            }
        }
        AggFn::Min | AggFn::Max | AggFn::Any | AggFn::AnyLast => {
            if !ch && matches!(spec.func, AggFn::Min | AggFn::Max) && t0 == DataType::Boolean {
                return Err(format!(
                    "function {}(boolean) does not exist",
                    if spec.func == AggFn::Min {
                        "min"
                    } else {
                        "max"
                    }
                ));
            }
            Box::new(ValAcc {
                v: vec![],
                dt: t0,
                is_bpchar: bp0,
                mode: match spec.func {
                    AggFn::Min => 0,
                    AggFn::Max => 1,
                    AggFn::Any => 2,
                    _ => 3,
                },
                str_bytes: 0,
            })
        }
        AggFn::ArgMin | AggFn::ArgMax => Box::new(ArgAcc {
            v: vec![],
            arg_dt: t0,
            by_is_bpchar: arg_is_bpchar.get(1).copied().unwrap_or(false),
            max: spec.func == AggFn::ArgMax,
            str_bytes: 0,
        }),
        AggFn::UniqExact => Box::new(UniqExactAcc {
            v: vec![],
            arg_is_bpchar: arg_is_bpchar.to_vec(),
            total_entries: 0,
        }),
        AggFn::Uniq => Box::new(HllAcc {
            v: vec![],
            arg_is_bpchar: arg_is_bpchar.to_vec(),
            extra_bytes: 0,
        }),
        AggFn::Quantile { level, kind } => Box::new(QuantileAcc {
            v: vec![],
            level: *level,
            kind: *kind,
            dt: t0,
            total_vals: 0,
        }),
        AggFn::BoolAnd | AggFn::BoolOr => Box::new(BoolAcc {
            v: vec![],
            and: spec.func == AggFn::BoolAnd,
        }),
    })
}

/// Canonicalize argument arrays before handing them to an accumulator.
pub(crate) fn canon_args(args: &[ArrayRef]) -> R<Vec<ArrayRef>> {
    args.iter().map(canon).collect()
}

// ---- count ------------------------------------------------------------------------------

#[derive(Clone)]
struct CountAcc {
    v: Vec<i64>,
}

impl Acc for CountAcc {
    fn update(
        &mut self,
        gids: &[u32],
        ng: usize,
        args: &[ArrayRef],
        mask: Option<&BooleanArray>,
    ) -> R<()> {
        self.v.resize(ng, 0);
        if args.is_empty() && mask.is_none() {
            for &g in gids {
                self.v[g as usize] += 1;
            }
        } else {
            for (r, &g) in gids.iter().enumerate() {
                if row_ok(r, args, mask) {
                    self.v[g as usize] += 1;
                }
            }
        }
        Ok(())
    }
    fn merge(&mut self, other: Box<dyn Acc>, map: &[u32], ng: usize) -> R<()> {
        let o = downcast::<Self>(other)?;
        self.v.resize(ng, 0);
        for (i, c) in o.v.into_iter().enumerate() {
            self.v[map[i] as usize] += c;
        }
        Ok(())
    }
    fn finish(&mut self, ng: usize) -> R<ArrayRef> {
        self.v.resize(ng, 0);
        Ok(Arc::new(Int64Array::from(std::mem::take(&mut self.v))))
    }
    fn clone_box(&self) -> Box<dyn Acc> {
        Box::new(self.clone())
    }
    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
    fn estimated_bytes(&self) -> usize {
        self.v.capacity() * std::mem::size_of::<i64>()
    }
}

// ---- sum --------------------------------------------------------------------------------

#[derive(Clone)]
struct SumAcc {
    float: bool,
    i: Vec<i128>,
    f: Vec<f64>,
    seen: Vec<bool>,
    null_if_empty: bool,
}

impl Acc for SumAcc {
    fn update(
        &mut self,
        gids: &[u32],
        ng: usize,
        args: &[ArrayRef],
        mask: Option<&BooleanArray>,
    ) -> R<()> {
        self.seen.resize(ng, false);
        if self.float {
            self.f.resize(ng, 0.0);
            let a = cast_arr(&args[0], &DataType::Float64)?;
            let p = a.as_primitive::<Float64Type>();
            for (r, &g) in gids.iter().enumerate() {
                if row_ok(r, args, mask) {
                    self.f[g as usize] += p.value(r);
                    self.seen[g as usize] = true;
                }
            }
        } else {
            self.i.resize(ng, 0);
            if *args[0].data_type() == DataType::UInt64 {
                let p = args[0].as_primitive::<UInt64Type>();
                for (r, &g) in gids.iter().enumerate() {
                    if row_ok(r, args, mask) {
                        let s = &mut self.i[g as usize];
                        *s = s
                            .checked_add(p.value(r) as i128)
                            .ok_or_else(|| "SUM overflowed i64".to_string())?;
                        self.seen[g as usize] = true;
                    }
                }
            } else {
                let a = cast_arr(&args[0], &DataType::Int64)?;
                let p = a.as_primitive::<Int64Type>();
                for (r, &g) in gids.iter().enumerate() {
                    if row_ok(r, args, mask) {
                        let s = &mut self.i[g as usize];
                        *s = s
                            .checked_add(p.value(r) as i128)
                            .ok_or_else(|| "SUM overflowed i64".to_string())?;
                        self.seen[g as usize] = true;
                    }
                }
            }
        }
        Ok(())
    }
    fn merge(&mut self, other: Box<dyn Acc>, map: &[u32], ng: usize) -> R<()> {
        let o = downcast::<Self>(other)?;
        self.seen.resize(ng, false);
        if self.float {
            self.f.resize(ng, 0.0);
        } else {
            self.i.resize(ng, 0);
        }
        for (k, &s) in o.seen.iter().enumerate() {
            if !s {
                continue;
            }
            let g = map[k] as usize;
            self.seen[g] = true;
            if self.float {
                self.f[g] += o.f[k];
            } else {
                self.i[g] = self.i[g]
                    .checked_add(o.i[k])
                    .ok_or_else(|| "SUM overflowed i64".to_string())?;
            }
        }
        Ok(())
    }
    fn finish(&mut self, ng: usize) -> R<ArrayRef> {
        self.seen.resize(ng, false);
        let nie = self.null_if_empty;
        Ok(if self.float {
            self.f.resize(ng, 0.0);
            Arc::new(Float64Array::from_iter(
                (0..ng).map(|g| (!nie || self.seen[g]).then_some(self.f[g])),
            ))
        } else {
            self.i.resize(ng, 0);
            let mut out = Vec::with_capacity(ng);
            for g in 0..ng {
                if !nie || self.seen[g] {
                    let v =
                        i64::try_from(self.i[g]).map_err(|_| "SUM overflowed i64".to_string())?;
                    out.push(Some(v));
                } else {
                    out.push(None);
                }
            }
            Arc::new(Int64Array::from(out))
        })
    }
    fn clone_box(&self) -> Box<dyn Acc> {
        Box::new(self.clone())
    }
    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
    fn estimated_bytes(&self) -> usize {
        self.i.capacity() * std::mem::size_of::<i128>()
            + self.f.capacity() * std::mem::size_of::<f64>()
            + self.seen.capacity() * std::mem::size_of::<bool>()
    }
}

// ---- avg --------------------------------------------------------------------------------

#[derive(Clone)]
struct AvgAcc {
    s: Vec<f64>,
    c: Vec<u64>,
}

impl Acc for AvgAcc {
    fn update(
        &mut self,
        gids: &[u32],
        ng: usize,
        args: &[ArrayRef],
        mask: Option<&BooleanArray>,
    ) -> R<()> {
        self.s.resize(ng, 0.0);
        self.c.resize(ng, 0);
        let a = cast_arr(&args[0], &DataType::Float64)?;
        let p = a.as_primitive::<Float64Type>();
        for (r, &g) in gids.iter().enumerate() {
            if row_ok(r, args, mask) {
                self.s[g as usize] += p.value(r);
                self.c[g as usize] += 1;
            }
        }
        Ok(())
    }
    fn merge(&mut self, other: Box<dyn Acc>, map: &[u32], ng: usize) -> R<()> {
        let o = downcast::<Self>(other)?;
        self.s.resize(ng, 0.0);
        self.c.resize(ng, 0);
        for k in 0..o.c.len() {
            let g = map[k] as usize;
            self.s[g] += o.s[k];
            self.c[g] += o.c[k];
        }
        Ok(())
    }
    fn finish(&mut self, ng: usize) -> R<ArrayRef> {
        self.s.resize(ng, 0.0);
        self.c.resize(ng, 0);
        Ok(Arc::new(Float64Array::from_iter((0..ng).map(|g| {
            (self.c[g] > 0).then(|| self.s[g] / self.c[g] as f64)
        }))))
    }
    fn clone_box(&self) -> Box<dyn Acc> {
        Box::new(self.clone())
    }
    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
    fn estimated_bytes(&self) -> usize {
        self.s.capacity() * 8 + self.c.capacity() * 8
    }
}

// ---- variance / stddev -----------------------------------------------------------------------

#[derive(Clone)]
struct VarAcc {
    n: Vec<f64>,
    mean: Vec<f64>,
    m2: Vec<f64>,
    samp: bool,
    sqrt: bool,
}

impl Acc for VarAcc {
    fn update(
        &mut self,
        gids: &[u32],
        ng: usize,
        args: &[ArrayRef],
        mask: Option<&BooleanArray>,
    ) -> R<()> {
        self.n.resize(ng, 0.0);
        self.mean.resize(ng, 0.0);
        self.m2.resize(ng, 0.0);
        let a = cast_arr(&args[0], &DataType::Float64)?;
        let p = a.as_primitive::<Float64Type>();
        for (r, &g) in gids.iter().enumerate() {
            if row_ok(r, args, mask) {
                let g = g as usize;
                let x = p.value(r);
                self.n[g] += 1.0;
                let d = x - self.mean[g];
                self.mean[g] += d / self.n[g];
                self.m2[g] += d * (x - self.mean[g]);
            }
        }
        Ok(())
    }
    fn merge(&mut self, other: Box<dyn Acc>, map: &[u32], ng: usize) -> R<()> {
        let o = downcast::<Self>(other)?;
        self.n.resize(ng, 0.0);
        self.mean.resize(ng, 0.0);
        self.m2.resize(ng, 0.0);
        for k in 0..o.n.len() {
            if o.n[k] == 0.0 {
                continue;
            }
            let g = map[k] as usize;
            let (na, nb) = (self.n[g], o.n[k]);
            if na == 0.0 {
                self.n[g] = nb;
                self.mean[g] = o.mean[k];
                self.m2[g] = o.m2[k];
                continue;
            }
            let n = na + nb;
            let d = o.mean[k] - self.mean[g];
            self.mean[g] += d * nb / n;
            self.m2[g] += o.m2[k] + d * d * na * nb / n;
            self.n[g] = n;
        }
        Ok(())
    }
    fn finish(&mut self, ng: usize) -> R<ArrayRef> {
        self.n.resize(ng, 0.0);
        self.m2.resize(ng, 0.0);
        Ok(Arc::new(Float64Array::from_iter((0..ng).map(|g| {
            let n = self.n[g];
            let denom = if self.samp { n - 1.0 } else { n };
            if denom <= 0.0 {
                return None;
            }
            let v = pg_f64_max(0.0, self.m2[g] / denom);
            Some(if self.sqrt { v.sqrt() } else { v })
        }))))
    }
    fn clone_box(&self) -> Box<dyn Acc> {
        Box::new(self.clone())
    }
    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
    fn estimated_bytes(&self) -> usize {
        (self.n.capacity() + self.mean.capacity() + self.m2.capacity()) * 8
    }
}

// ---- min / max / any / anyLast --------------------------------------------------------------

#[derive(Clone)]
struct ValAcc {
    v: Vec<Option<Val>>,
    dt: DataType,
    is_bpchar: bool,
    /// 0 = min, 1 = max, 2 = any (first), 3 = anyLast
    mode: u8,
    str_bytes: usize,
}

impl ValAcc {
    fn offer(&mut self, g: usize, x: Val) {
        let slot = &mut self.v[g];
        let replace = match (slot.as_ref(), self.mode) {
            (None, _) => true,
            (Some(cur), 0) => x.cmp_bpchar(cur, self.is_bpchar).is_lt(),
            (Some(cur), 1) => x.cmp_bpchar(cur, self.is_bpchar).is_gt(),
            (Some(_), 2) => false,
            _ => true,
        };
        if replace {
            if let Some(old) = slot.as_ref() {
                self.str_bytes = self.str_bytes.saturating_sub(old.extra_heap_bytes());
            }
            self.str_bytes += x.extra_heap_bytes();
            *slot = Some(x);
        }
    }
}

impl Acc for ValAcc {
    fn update(
        &mut self,
        gids: &[u32],
        ng: usize,
        args: &[ArrayRef],
        mask: Option<&BooleanArray>,
    ) -> R<()> {
        self.v.resize(ng, None);
        for (r, &g) in gids.iter().enumerate() {
            if row_ok(r, args, mask) {
                if self.mode == 2 && self.v[g as usize].is_some() {
                    continue;
                }
                if let Some(x) = val_at(&args[0], r) {
                    self.offer(g as usize, x);
                }
            }
        }
        Ok(())
    }
    fn merge(&mut self, other: Box<dyn Acc>, map: &[u32], ng: usize) -> R<()> {
        let o = downcast::<Self>(other)?;
        self.v.resize(ng, None);
        for (k, x) in o.v.into_iter().enumerate() {
            if let Some(x) = x {
                self.offer(map[k] as usize, x);
            }
        }
        Ok(())
    }
    fn finish(&mut self, ng: usize) -> R<ArrayRef> {
        self.v.resize(ng, None);
        self.str_bytes = 0;
        Ok(build_vals(&self.dt, std::mem::take(&mut self.v)))
    }
    fn clone_box(&self) -> Box<dyn Acc> {
        Box::new(self.clone())
    }
    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
    fn estimated_bytes(&self) -> usize {
        self.v.capacity() * std::mem::size_of::<Option<Val>>() + self.str_bytes
    }
}

// ---- argMin / argMax --------------------------------------------------------------------------

#[derive(Clone)]
struct ArgAcc {
    v: Vec<Option<(Val, Val)>>,
    arg_dt: DataType,
    by_is_bpchar: bool,
    max: bool,
    str_bytes: usize,
}

impl ArgAcc {
    fn offer(&mut self, g: usize, by: Val, arg: Val) {
        let better = match &self.v[g] {
            None => true,
            Some((cur, _)) => {
                if self.max {
                    by.cmp_bpchar(cur, self.by_is_bpchar).is_gt()
                } else {
                    by.cmp_bpchar(cur, self.by_is_bpchar).is_lt()
                }
            }
        };
        if better {
            if let Some((old_by, old_arg)) = self.v[g].as_ref() {
                self.str_bytes = self
                    .str_bytes
                    .saturating_sub(old_by.extra_heap_bytes() + old_arg.extra_heap_bytes());
            }
            self.str_bytes += by.extra_heap_bytes() + arg.extra_heap_bytes();
            self.v[g] = Some((by, arg));
        }
    }
}

impl Acc for ArgAcc {
    fn update(
        &mut self,
        gids: &[u32],
        ng: usize,
        args: &[ArrayRef],
        mask: Option<&BooleanArray>,
    ) -> R<()> {
        self.v.resize(ng, None);
        for (r, &g) in gids.iter().enumerate() {
            if row_ok(r, args, mask) {
                if let (Some(arg), Some(by)) = (val_at(&args[0], r), val_at(&args[1], r)) {
                    self.offer(g as usize, by, arg);
                }
            }
        }
        Ok(())
    }
    fn merge(&mut self, other: Box<dyn Acc>, map: &[u32], ng: usize) -> R<()> {
        let o = downcast::<Self>(other)?;
        self.v.resize(ng, None);
        for (k, x) in o.v.into_iter().enumerate() {
            if let Some((by, arg)) = x {
                self.offer(map[k] as usize, by, arg);
            }
        }
        Ok(())
    }
    fn finish(&mut self, ng: usize) -> R<ArrayRef> {
        self.v.resize(ng, None);
        self.str_bytes = 0;
        let vals = std::mem::take(&mut self.v)
            .into_iter()
            .map(|x| x.map(|(_, a)| a))
            .collect();
        Ok(build_vals(&self.arg_dt, vals))
    }
    fn clone_box(&self) -> Box<dyn Acc> {
        Box::new(self.clone())
    }
    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
    fn estimated_bytes(&self) -> usize {
        self.v.capacity() * std::mem::size_of::<Option<(Val, Val)>>() + self.str_bytes
    }
}

// ---- uniqExact / count(DISTINCT) ---------------------------------------------------------

#[derive(Clone)]
struct UniqExactAcc {
    v: Vec<HashSet<u64, ahash::RandomState>>,
    arg_is_bpchar: Vec<bool>,
    total_entries: usize,
}

impl Acc for UniqExactAcc {
    fn update(
        &mut self,
        gids: &[u32],
        ng: usize,
        args: &[ArrayRef],
        mask: Option<&BooleanArray>,
    ) -> R<()> {
        self.v
            .resize_with(ng, || HashSet::with_hasher(ahash::RandomState::new()));
        let h = row_hashes(args, &self.arg_is_bpchar, gids.len());
        for (r, &g) in gids.iter().enumerate() {
            if row_ok(r, args, mask) && self.v[g as usize].insert(h[r]) {
                self.total_entries += 1;
            }
        }
        Ok(())
    }
    fn merge(&mut self, other: Box<dyn Acc>, map: &[u32], ng: usize) -> R<()> {
        let o = downcast::<Self>(other)?;
        self.v
            .resize_with(ng, || HashSet::with_hasher(ahash::RandomState::new()));
        for (k, s) in o.v.into_iter().enumerate() {
            let g = map[k] as usize;
            if self.v[g].is_empty() {
                self.total_entries += s.len();
                self.v[g] = s;
            } else {
                let before = self.v[g].len();
                self.v[g].extend(s);
                self.total_entries += self.v[g].len() - before;
            }
        }
        Ok(())
    }
    fn finish(&mut self, ng: usize) -> R<ArrayRef> {
        self.v
            .resize_with(ng, || HashSet::with_hasher(ahash::RandomState::new()));
        Ok(Arc::new(Int64Array::from_iter_values(
            self.v.iter().map(|s| s.len() as i64),
        )))
    }
    fn clone_box(&self) -> Box<dyn Acc> {
        Box::new(self.clone())
    }
    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
    fn estimated_bytes(&self) -> usize {
        self.v.capacity() * std::mem::size_of::<HashSet<u64, ahash::RandomState>>()
            + self.total_entries * 16
    }
}

// ---- uniq (HyperLogLog) ---------------------------------------------------------------------

const HLL_P: u32 = 12;
const HLL_M: usize = 1 << HLL_P;
const HLL_SMALL: usize = 256;

#[derive(Clone)]
enum Hll {
    Small(Vec<u64>),
    Dense(Box<[u8]>),
}

impl Hll {
    fn extra_bytes(&self) -> usize {
        match self {
            Hll::Small(v) => v.capacity() * 8,
            Hll::Dense(_) => HLL_M,
        }
    }
    fn new() -> Self {
        Hll::Small(Vec::new())
    }
    #[inline]
    fn reg_add(r: &mut [u8], h: u64) {
        let idx = (h >> (64 - HLL_P)) as usize;
        let w = (h << HLL_P) | (1u64 << (HLL_P - 1));
        let rho = (w.leading_zeros() + 1) as u8;
        if rho > r[idx] {
            r[idx] = rho;
        }
    }
    fn add(&mut self, h: u64) {
        match self {
            Hll::Small(v) => {
                if !v.contains(&h) {
                    v.push(h);
                    if v.len() > HLL_SMALL {
                        let mut r = vec![0u8; HLL_M].into_boxed_slice();
                        for &x in v.iter() {
                            Self::reg_add(&mut r, x);
                        }
                        *self = Hll::Dense(r);
                    }
                }
            }
            Hll::Dense(r) => Self::reg_add(r, h),
        }
    }
    fn merge(&mut self, o: Hll) {
        match o {
            Hll::Small(v) => {
                for h in v {
                    self.add(h);
                }
            }
            Hll::Dense(or) => {
                if let Hll::Small(v) = self {
                    let mut r = vec![0u8; HLL_M].into_boxed_slice();
                    for &x in v.iter() {
                        Self::reg_add(&mut r, x);
                    }
                    *self = Hll::Dense(r);
                }
                if let Hll::Dense(r) = self {
                    for (a, b) in r.iter_mut().zip(or.iter()) {
                        if *b > *a {
                            *a = *b;
                        }
                    }
                }
            }
        }
    }
    fn estimate(&self) -> u64 {
        match self {
            Hll::Small(v) => v.len() as u64,
            Hll::Dense(r) => {
                let m = HLL_M as f64;
                let alpha = 0.7213 / (1.0 + 1.079 / m);
                let mut sum = 0.0;
                let mut zeros = 0usize;
                for &x in r.iter() {
                    sum += 2f64.powi(-(x as i32));
                    if x == 0 {
                        zeros += 1;
                    }
                }
                let e = alpha * m * m / sum;
                let est = if e <= 2.5 * m && zeros > 0 {
                    m * (m / zeros as f64).ln()
                } else {
                    e
                };
                est.round() as u64
            }
        }
    }
}

#[derive(Clone)]
struct HllAcc {
    v: Vec<Hll>,
    arg_is_bpchar: Vec<bool>,
    extra_bytes: usize,
}

impl Acc for HllAcc {
    fn update(
        &mut self,
        gids: &[u32],
        ng: usize,
        args: &[ArrayRef],
        mask: Option<&BooleanArray>,
    ) -> R<()> {
        self.v.resize_with(ng, Hll::new);
        let h = row_hashes(args, &self.arg_is_bpchar, gids.len());
        for (r, &g) in gids.iter().enumerate() {
            if row_ok(r, args, mask) {
                let slot = &mut self.v[g as usize];
                let before = slot.extra_bytes();
                slot.add(h[r]);
                let after = slot.extra_bytes();
                self.extra_bytes = self.extra_bytes + after - before;
            }
        }
        Ok(())
    }
    fn merge(&mut self, other: Box<dyn Acc>, map: &[u32], ng: usize) -> R<()> {
        let o = downcast::<Self>(other)?;
        self.v.resize_with(ng, Hll::new);
        for (k, s) in o.v.into_iter().enumerate() {
            let slot = &mut self.v[map[k] as usize];
            let before = slot.extra_bytes();
            slot.merge(s);
            let after = slot.extra_bytes();
            self.extra_bytes = self.extra_bytes + after - before;
        }
        Ok(())
    }
    fn finish(&mut self, ng: usize) -> R<ArrayRef> {
        self.v.resize_with(ng, Hll::new);
        Ok(Arc::new(UInt64Array::from_iter_values(
            self.v.iter().map(|s| s.estimate()),
        )))
    }
    fn clone_box(&self) -> Box<dyn Acc> {
        Box::new(self.clone())
    }
    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
    fn estimated_bytes(&self) -> usize {
        self.v.capacity() * std::mem::size_of::<Hll>() + self.extra_bytes
    }
}

// ---- quantiles ----------------------------------------------------------------------------

const RESERVOIR: usize = 8192;

#[derive(Clone)]
struct Reservoir {
    vals: Vec<f64>,
    seen: u64,
    rng: u64,
}

impl Reservoir {
    fn new() -> Self {
        Reservoir {
            vals: Vec::new(),
            seen: 0,
            rng: 0x2545_f491_4f6c_dd1d,
        }
    }
    #[inline]
    fn next(&mut self) -> u64 {
        // xorshift64* (deterministic for reproducible results)
        let mut x = self.rng;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.rng = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn add(&mut self, x: f64, exact: bool) {
        self.seen += 1;
        if exact || self.vals.len() < RESERVOIR {
            self.vals.push(x);
        } else {
            let j = self.next() % self.seen;
            if (j as usize) < RESERVOIR {
                self.vals[j as usize] = x;
            }
        }
    }
    fn merge(&mut self, mut o: Reservoir, exact: bool) {
        if exact || self.vals.len() + o.vals.len() <= RESERVOIR {
            self.vals.append(&mut o.vals);
            self.seen += o.seen;
            return;
        }
        let total = self.seen + o.seen;
        let take_self = ((RESERVOIR as f64) * self.seen as f64 / total as f64).round() as usize;
        let take_self = take_self.min(self.vals.len());
        let take_other = (RESERVOIR - take_self).min(o.vals.len());
        let pick = |v: &mut Vec<f64>, k: usize, rng: &mut Reservoir| {
            for i in 0..k {
                let j = i + (rng.next() % (v.len() - i) as u64) as usize;
                v.swap(i, j);
            }
            v.truncate(k);
        };
        let mut rng = Reservoir {
            vals: vec![],
            seen: 0,
            rng: self.rng ^ o.rng.rotate_left(17),
        };
        pick(&mut self.vals, take_self, &mut rng);
        pick(&mut o.vals, take_other, &mut rng);
        self.vals.append(&mut o.vals);
        self.seen = total;
    }
    fn quantile(&mut self, level: f64, kind: QuantileKind) -> Option<f64> {
        if self.vals.is_empty() {
            return None;
        }
        let n = self.vals.len();
        match kind {
            QuantileKind::ApproxInterp => {
                self.vals.sort_unstable_by(|a, b| pg_f64_cmp(*a, *b));
                let pos = level * (n - 1) as f64;
                let lo = (pos.floor() as usize).min(n - 1);
                let hi = (pos.ceil() as usize).min(n - 1);
                let frac = pos - lo as f64;
                if lo == hi || frac == 0.0 {
                    Some(self.vals[lo])
                } else {
                    Some(self.vals[lo] + (self.vals[hi] - self.vals[lo]) * frac)
                }
            }
            QuantileKind::ExactFloor => {
                self.vals.sort_unstable_by(|a, b| pg_f64_cmp(*a, *b));
                Some(self.vals[((level * n as f64) as usize).min(n - 1)])
            }
            QuantileKind::PercentileCont { desc } => {
                self.vals.sort_unstable_by(|a, b| {
                    let o = pg_f64_cmp(*a, *b);
                    if desc {
                        o.reverse()
                    } else {
                        o
                    }
                });
                let pos = level * (n - 1) as f64;
                let lo = (pos.floor() as usize).min(n - 1);
                let hi = (pos.ceil() as usize).min(n - 1);
                let frac = pos - lo as f64;
                if lo == hi || frac == 0.0 {
                    Some(self.vals[lo])
                } else {
                    Some(self.vals[lo] + (self.vals[hi] - self.vals[lo]) * frac)
                }
            }
            QuantileKind::PercentileDisc { desc } => {
                self.vals.sort_unstable_by(|a, b| {
                    let o = pg_f64_cmp(*a, *b);
                    if desc {
                        o.reverse()
                    } else {
                        o
                    }
                });
                let idx = if level == 0.0 {
                    0
                } else {
                    ((level * n as f64).ceil() as usize)
                        .saturating_sub(1)
                        .min(n - 1)
                };
                Some(self.vals[idx])
            }
        }
    }
}

#[derive(Clone)]
struct QuantileAcc {
    v: Vec<Reservoir>,
    level: Option<f64>,
    kind: QuantileKind,
    dt: DataType,
    total_vals: usize,
}

impl Acc for QuantileAcc {
    fn update(
        &mut self,
        gids: &[u32],
        ng: usize,
        args: &[ArrayRef],
        mask: Option<&BooleanArray>,
    ) -> R<()> {
        self.v.resize_with(ng, Reservoir::new);
        let src = match args[0].data_type() {
            DataType::Date32 => cast_arr(&args[0], &DataType::Int64)?,
            DataType::Timestamp(_, _) => {
                let p = args[0].as_primitive::<TimestampMicrosecondType>();
                Arc::new(p.reinterpret_cast::<Int64Type>()) as ArrayRef
            }
            d if is_str(d) => return Err("quantile() is not defined for String".into()),
            _ => args[0].clone(),
        };
        let a = cast_arr(&src, &DataType::Float64)?;
        if self.level.is_none() {
            return Ok(());
        }
        let p = a.as_primitive::<Float64Type>();
        let exact = self.kind.is_exact();
        let skip_nan = self.kind.skip_nan();
        for (r, &g) in gids.iter().enumerate() {
            if row_ok(r, args, mask) {
                let x = p.value(r);
                if !skip_nan || !x.is_nan() {
                    let slot = &mut self.v[g as usize];
                    let before = slot.vals.capacity();
                    slot.add(x, exact);
                    let after = slot.vals.capacity();
                    self.total_vals = self.total_vals + after - before;
                }
            }
        }
        Ok(())
    }
    fn merge(&mut self, other: Box<dyn Acc>, map: &[u32], ng: usize) -> R<()> {
        let o = downcast::<Self>(other)?;
        self.v.resize_with(ng, Reservoir::new);
        if self.level.is_none() {
            return Ok(());
        }
        let exact = self.kind.is_exact();
        for (k, s) in o.v.into_iter().enumerate() {
            let slot = &mut self.v[map[k] as usize];
            let before = slot.vals.capacity();
            slot.merge(s, exact);
            let after = slot.vals.capacity();
            self.total_vals = self.total_vals + after - before;
        }
        Ok(())
    }
    fn finish(&mut self, ng: usize) -> R<ArrayRef> {
        self.v.resize_with(ng, Reservoir::new);
        let kind = self.kind;
        let vals: Vec<Option<f64>> = match self.level {
            Some(level) => self.v.iter_mut().map(|r| r.quantile(level, kind)).collect(),
            None => vec![None; ng],
        };
        Ok(match self.dt {
            DataType::Date32 => Arc::new(Date32Array::from_iter(
                vals.into_iter().map(|v| v.map(|x| x.floor() as i32)),
            )),
            DataType::Timestamp(_, _) => Arc::new(TimestampMicrosecondArray::from_iter(
                vals.into_iter().map(|v| v.map(|x| x.floor() as i64)),
            )),
            _ => Arc::new(Float64Array::from(vals)),
        })
    }
    fn clone_box(&self) -> Box<dyn Acc> {
        Box::new(self.clone())
    }
    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
    fn estimated_bytes(&self) -> usize {
        self.v.capacity() * std::mem::size_of::<Reservoir>() + self.total_vals * 8
    }
}

// ---- bool_and / bool_or ------------------------------------------------------------------------

#[derive(Clone)]
struct BoolAcc {
    v: Vec<Option<bool>>,
    and: bool,
}

impl Acc for BoolAcc {
    fn update(
        &mut self,
        gids: &[u32],
        ng: usize,
        args: &[ArrayRef],
        mask: Option<&BooleanArray>,
    ) -> R<()> {
        self.v.resize(ng, None);
        let a = cast_arr(&args[0], &DataType::Boolean)?;
        let b = a.as_boolean();
        for (r, &g) in gids.iter().enumerate() {
            if row_ok(r, args, mask) {
                let x = b.value(r);
                let s = &mut self.v[g as usize];
                *s = Some(match *s {
                    None => x,
                    Some(c) => {
                        if self.and {
                            c && x
                        } else {
                            c || x
                        }
                    }
                });
            }
        }
        Ok(())
    }
    fn merge(&mut self, other: Box<dyn Acc>, map: &[u32], ng: usize) -> R<()> {
        let o = downcast::<Self>(other)?;
        self.v.resize(ng, None);
        for (k, x) in o.v.into_iter().enumerate() {
            if let Some(x) = x {
                let s = &mut self.v[map[k] as usize];
                *s = Some(match *s {
                    None => x,
                    Some(c) => {
                        if self.and {
                            c && x
                        } else {
                            c || x
                        }
                    }
                });
            }
        }
        Ok(())
    }
    fn finish(&mut self, ng: usize) -> R<ArrayRef> {
        self.v.resize(ng, None);
        Ok(Arc::new(BooleanArray::from(std::mem::take(&mut self.v))))
    }
    fn clone_box(&self) -> Box<dyn Acc> {
        Box::new(self.clone())
    }
    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
    fn estimated_bytes(&self) -> usize {
        self.v.capacity() * std::mem::size_of::<Option<bool>>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hll_accuracy() {
        let mut h = Hll::new();
        let rs = hasher();
        for i in 0..100_000u64 {
            h.add(mix64(rs.hash_one(i)));
        }
        let est = h.estimate() as f64;
        assert!((est - 100_000.0).abs() / 100_000.0 < 0.05, "estimate {est}");
        let mut small = Hll::new();
        for i in 0..200u64 {
            small.add(mix64(rs.hash_one(i)));
            small.add(mix64(rs.hash_one(i)));
        }
        assert_eq!(small.estimate(), 200);
    }

    #[test]
    fn reservoir_quantiles() {
        let mut r = Reservoir::new();
        for i in 0..=100 {
            r.add(i as f64, false);
        }
        assert_eq!(r.quantile(0.5, QuantileKind::ApproxInterp), Some(50.0));
        let mut big = Reservoir::new();
        for i in 0..1_000_000 {
            big.add(i as f64, false);
        }
        let q = big.quantile(0.9, QuantileKind::ApproxInterp).unwrap();
        assert!((q - 900_000.0).abs() < 20_000.0, "q90 {q}");
    }

    #[test]
    fn percentile_cont_and_disc_pg17_semantics() {
        // Out-of-bounds / non-finite / invalid syntax rejected by parse_agg.
        for bad_sql in [
            "SELECT percentile_cont(1.5) WITHIN GROUP (ORDER BY val) FROM t",
            "SELECT percentile_cont(1.01) WITHIN GROUP (ORDER BY val) FROM t",
            "SELECT percentile_disc(1.5) WITHIN GROUP (ORDER BY val) FROM t",
            "SELECT percentile_cont(-0.5) WITHIN GROUP (ORDER BY val) FROM t",
            "SELECT percentile_cont('NaN'::float8) WITHIN GROUP (ORDER BY val) FROM t",
            "SELECT percentile_cont('Infinity'::float8) WITHIN GROUP (ORDER BY val) FROM t",
            "SELECT percentile_cont('-Infinity'::float8) WITHIN GROUP (ORDER BY val) FROM t",
            "SELECT percentile_cont(val) WITHIN GROUP (ORDER BY val) FROM t",
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY val, val2) FROM t",
            "SELECT percentile_cont(0.5) FROM t",
            "SELECT percentile_contIf(0.5, true) WITHIN GROUP (ORDER BY val) FROM t",
            "SELECT percentile_cont(NULL::text) WITHIN GROUP (ORDER BY val) FROM t",
            "SELECT percentile_disc(NULL::text) WITHIN GROUP (ORDER BY val) FROM t",
            "SELECT percentile_cont(NULL) WITHIN GROUP (ORDER BY val, val2) FROM t",
            "SELECT percentile_cont(NULL) FROM t",
        ] {
            let q = crate::dialect::parse_query(bad_sql, SqlDialect::Postgres).unwrap();
            let sqlparser::ast::SetExpr::Select(s) = q.body.as_ref() else {
                unreachable!();
            };
            let sqlparser::ast::SelectItem::UnnamedExpr(Expr::Function(f)) = &s.projection[0]
            else {
                unreachable!();
            };
            assert!(
                parse_agg(f).is_err(),
                "expected parse_agg error for {bad_sql}"
            );
        }

        // ClickHouse quantile(NULL)(x) must still error.
        for bad_ch in [
            "SELECT quantile(NULL)(val) FROM t",
            "SELECT quantileExact(NULL)(val) FROM t",
            "SELECT quantileTDigest(NULL)(val) FROM t",
        ] {
            let q = crate::dialect::parse_query(bad_ch, SqlDialect::ClickHouse).unwrap();
            let sqlparser::ast::SetExpr::Select(s) = q.body.as_ref() else {
                unreachable!();
            };
            let sqlparser::ast::SelectItem::UnnamedExpr(Expr::Function(f)) = &s.projection[0]
            else {
                unreachable!();
            };
            assert!(
                parse_agg(f).is_err(),
                "expected ClickHouse parse_agg error for {bad_ch}"
            );
        }

        // NULL numeric levels produce Ok(AggFn::Quantile { level: None, .. }).
        for (sql, is_cont) in [
            (
                "SELECT percentile_cont(NULL) WITHIN GROUP (ORDER BY val) FROM t",
                true,
            ),
            (
                "SELECT percentile_disc(NULL) WITHIN GROUP (ORDER BY val) FROM t",
                false,
            ),
            (
                "SELECT percentile_cont(NULL::float8) WITHIN GROUP (ORDER BY val) FROM t",
                true,
            ),
            (
                "SELECT percentile_disc((NULL)::numeric) WITHIN GROUP (ORDER BY val) FROM t",
                false,
            ),
            (
                "SELECT percentile_cont(NULL::int) WITHIN GROUP (ORDER BY val) FROM t",
                true,
            ),
            (
                "SELECT percentile_disc(NULL::bigint) WITHIN GROUP (ORDER BY val) FROM t",
                false,
            ),
            (
                "SELECT percentile_cont(-NULL::float8) WITHIN GROUP (ORDER BY val) FROM t",
                true,
            ),
        ] {
            let q = crate::dialect::parse_query(sql, SqlDialect::Postgres).unwrap();
            let sqlparser::ast::SetExpr::Select(s) = q.body.as_ref() else {
                unreachable!();
            };
            let sqlparser::ast::SelectItem::UnnamedExpr(Expr::Function(f)) = &s.projection[0]
            else {
                unreachable!();
            };
            let spec = parse_agg(f).unwrap();
            match spec.func {
                AggFn::Quantile { level, kind } => {
                    assert_eq!(level, None, "for {sql}");
                    assert_eq!(matches!(kind, QuantileKind::PercentileCont { .. }), is_cont);
                }
                other => panic!("unexpected {other:?}"),
            }
        }

        // Valid +0.5 and 0.5::float8 accepted, DESC flag captured.
        for (sql, want_level, want_desc) in [
            (
                "SELECT percentile_cont(+0.5) WITHIN GROUP (ORDER BY val DESC) FROM t",
                0.5,
                true,
            ),
            (
                "SELECT percentile_disc(0.25::float8) WITHIN GROUP (ORDER BY val ASC) FROM t",
                0.25,
                false,
            ),
        ] {
            let q = crate::dialect::parse_query(sql, SqlDialect::Postgres).unwrap();
            let sqlparser::ast::SetExpr::Select(s) = q.body.as_ref() else {
                unreachable!();
            };
            let sqlparser::ast::SelectItem::UnnamedExpr(Expr::Function(f)) = &s.projection[0]
            else {
                unreachable!();
            };
            let spec = parse_agg(f).unwrap();
            match spec.func {
                AggFn::Quantile { level, kind } => {
                    assert_eq!(level, Some(want_level));
                    let desc = matches!(
                        kind,
                        QuantileKind::PercentileCont { desc: true }
                            | QuantileKind::PercentileDisc { desc: true }
                    );
                    assert_eq!(desc, want_desc);
                }
                other => panic!("unexpected {other:?}"),
            }
        }

        // percentile_disc formula (ceil(p*n) - 1) on {10, 20, 30, 40}, ASC and DESC.
        let mut r = Reservoir::new();
        for x in [30.0, 10.0, 40.0, 20.0] {
            r.add(x, true);
        }
        assert_eq!(
            r.quantile(0.0, QuantileKind::PercentileDisc { desc: false }),
            Some(10.0)
        );
        assert_eq!(
            r.quantile(0.25, QuantileKind::PercentileDisc { desc: false }),
            Some(10.0)
        );
        assert_eq!(
            r.quantile(0.5, QuantileKind::PercentileDisc { desc: false }),
            Some(20.0)
        );
        assert_eq!(
            r.quantile(0.75, QuantileKind::PercentileDisc { desc: false }),
            Some(30.0)
        );
        assert_eq!(
            r.quantile(1.0, QuantileKind::PercentileDisc { desc: false }),
            Some(40.0)
        );
        assert_eq!(
            r.quantile(0.25, QuantileKind::PercentileDisc { desc: true }),
            Some(40.0)
        );
        // ClickHouse quantileExact retains floor(p*n) semantics.
        assert_eq!(r.quantile(0.5, QuantileKind::ExactFloor), Some(30.0));

        // NaN, +/-Infinity, -0.0 ordering & non-interpolated exact endpoints.
        let mut r_nan = Reservoir::new();
        for x in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.0, 1.5, 2.5] {
            r_nan.add(x, true);
        }
        assert_eq!(
            r_nan.quantile(0.0, QuantileKind::PercentileCont { desc: false }),
            Some(f64::NEG_INFINITY)
        );
        assert_eq!(
            r_nan.quantile(0.25, QuantileKind::PercentileCont { desc: false }),
            Some(0.375)
        );
        assert_eq!(
            r_nan.quantile(0.5, QuantileKind::PercentileCont { desc: false }),
            Some(2.0)
        );
        assert_eq!(
            r_nan.quantile(0.75, QuantileKind::PercentileCont { desc: false }),
            Some(f64::INFINITY)
        );
        assert!(r_nan
            .quantile(1.0, QuantileKind::PercentileCont { desc: false })
            .unwrap()
            .is_nan());
        assert_eq!(
            r_nan.quantile(0.75, QuantileKind::PercentileCont { desc: true }),
            Some(0.375)
        );
        assert_eq!(
            r_nan.quantile(0.25, QuantileKind::PercentileDisc { desc: true }),
            Some(f64::INFINITY)
        );
    }

    #[test]
    fn float64_agg_nan_and_neg_zero_semantics() {
        use std::cmp::Ordering;
        let neg_nan = f64::from_bits(0xFFF8_0000_0000_0000);
        let pos_nan = f64::NAN;

        // Val::cmp_bpchar uses pg_f64_cmp.
        assert_eq!(
            Val::F(-0.0).cmp_bpchar(&Val::F(0.0), false),
            Ordering::Equal
        );
        assert_eq!(
            Val::F(neg_nan).cmp_bpchar(&Val::F(pos_nan), false),
            Ordering::Equal
        );
        assert_eq!(
            Val::F(neg_nan).cmp_bpchar(&Val::F(f64::INFINITY), false),
            Ordering::Greater
        );

        // row_hashes uses canonical_f64_bits.
        let arr: ArrayRef = Arc::new(Float64Array::from(vec![-0.0, 0.0, neg_nan, pos_nan]));
        let hashes = row_hashes(&[arr], &[false], 4);
        assert_eq!(hashes[0], hashes[1]);
        assert_eq!(hashes[2], hashes[3]);
        assert_ne!(hashes[0], hashes[2]);

        // VarAcc::finish propagates NaN rather than clamping to 0.0.
        let mut var = VarAcc {
            n: vec![],
            mean: vec![],
            m2: vec![],
            samp: false,
            sqrt: true,
        };
        let vals: ArrayRef = Arc::new(Float64Array::from(vec![1.0, f64::NAN]));
        var.update(&[0, 0], 1, &[vals], None).unwrap();
        let out = var.finish(1).unwrap();
        let out_f = out.as_primitive::<Float64Type>();
        assert!(out_f.value(0).is_nan());

        // Reservoir::quantile for ApproxInterp / ExactFloor uses pg_f64_cmp.
        let mut r = Reservoir::new();
        r.add(-0.0, true);
        r.add(1.0, true);
        assert_eq!(r.quantile(0.0, QuantileKind::ApproxInterp), Some(-0.0));
        assert_eq!(r.quantile(0.0, QuantileKind::ExactFloor), Some(-0.0));
    }

    #[test]
    fn sum_acc_i128_overflow_and_cancellation_semantics() {
        let make_sum = |null_if_empty: bool| SumAcc {
            float: false,
            i: vec![],
            f: vec![],
            seen: vec![],
            null_if_empty,
        };

        // 1. Direct update overflow fails on finish with `SUM overflowed i64`.
        let mut s_ov = make_sum(true);
        let arr: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(9_223_372_036_854_775_800),
            Some(100),
        ]));
        s_ov.update(&[0, 0], 1, &[arr], None).unwrap();
        let err = s_ov.finish(1).unwrap_err();
        assert!(err.contains("SUM overflowed i64"), "got: {err}");

        // 2. Intermediate i128 overflow cancelled by negative value succeeds if final sum fits in i64.
        let mut s_cancel = make_sum(true);
        let arr2: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(i64::MAX),
            Some(10),
            Some(-20),
            None,
        ]));
        s_cancel.update(&[0, 0, 0, 1], 2, &[arr2], None).unwrap();
        let out = s_cancel.finish(2).unwrap();
        let out_i = out.as_primitive::<Int64Type>();
        assert_eq!(out_i.value(0), i64::MAX - 10);
        assert!(out_i.is_null(1));

        // 3. Multi-worker merge: overflow fails cleanly, cancellation across workers succeeds.
        let mut w1 = make_sum(false);
        let a1: ArrayRef = Arc::new(Int64Array::from(vec![Some(i64::MAX), Some(10)]));
        w1.update(&[0, 0], 1, &[a1], None).unwrap();

        let mut w2_ov = make_sum(false);
        let a2_ov: ArrayRef = Arc::new(Int64Array::from(vec![Some(5)]));
        w2_ov.update(&[0], 1, &[a2_ov], None).unwrap();

        let mut w1_ov = w1.clone();
        w1_ov.merge(Box::new(w2_ov), &[0], 1).unwrap();
        let err_m = w1_ov.finish(1).unwrap_err();
        assert!(err_m.contains("SUM overflowed i64"), "got: {err_m}");

        let mut w2_ok = make_sum(false);
        let a2_ok: ArrayRef = Arc::new(Int64Array::from(vec![Some(-25)]));
        w2_ok.update(&[0], 1, &[a2_ok], None).unwrap();
        w1.merge(Box::new(w2_ok), &[0], 2).unwrap();
        let out_m = w1.finish(2).unwrap();
        let out_mi = out_m.as_primitive::<Int64Type>();
        assert_eq!(out_mi.value(0), i64::MAX - 15);
        assert_eq!(out_mi.value(1), 0); // null_if_empty=false emits 0 for unseen group
        assert!(w1.estimated_bytes() >= 2 * std::mem::size_of::<i128>());

        // 4. UInt64 values > i64::MAX fail with `SUM overflowed i64` instead of silently turning NULL.
        let mut s_u64 = make_sum(true);
        let u_arr: ArrayRef = Arc::new(UInt64Array::from(vec![u64::MAX]));
        s_u64.update(&[0], 1, &[u_arr], None).unwrap();
        let err_u = s_u64.finish(1).unwrap_err();
        assert!(err_u.contains("SUM overflowed i64"), "got: {err_u}");
    }
}
