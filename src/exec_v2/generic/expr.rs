//! Vectorized scalar expression evaluator over Arrow `RecordBatch`es.
//!
//! Implements SQL operators plus a broad ClickHouse-flavoured function library
//! (`toStartOf*`, `toYYYYMM`, `dateDiff`, `if`/`multiIf`, `positionCaseInsensitive`,
//! `replaceRegexpAll`, `domain`, ...). Expressions evaluate to [`CV`] values which are
//! either full columns or single-row scalars (constant-folded once per batch).

use std::{collections::HashMap, sync::Arc};

use arrow::{
    array::{
        Array, ArrayRef, AsArray, BooleanArray, BooleanBuilder, Date32Array, Float64Array,
        Int64Array, NullArray, PrimitiveArray, Scalar, StringArray, TimestampMicrosecondArray,
        UInt64Array,
    },
    compute::kernels::{self, cmp, numeric},
    datatypes::{
        DataType, Date32Type, Field, Float32Type, Float64Type, Int64Type, Schema, TimeUnit,
        TimestampMicrosecondType,
    },
    error::ArrowError,
    record_batch::RecordBatch,
    row::{RowConverter, SortField},
};
use sqlparser::ast::{
    BinaryOperator, CharacterLength, Expr, Function, Interval, Query, TrimWhereField,
    UnaryOperator, Value,
};

use super::{
    budget::{GenericTelemetry, MemoryBudget},
    time::{self, Unit, US_PER_DAY, US_PER_SEC},
};
use crate::{
    dialect::{func_name_lower, plain_args, SqlDialect},
    format_v2::index::{canonical_f64_bits, trim_bpchar_bytes},
};

pub(crate) type R<T> = Result<T, String>;

pub(crate) fn ae(e: ArrowError) -> String {
    e.to_string()
}

pub(crate) const STR_KIND_META_KEY: &str = "lamina.str_kind";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StrKind {
    Text,
    Varchar,
    Bpchar,
    UnknownLit,
}

impl StrKind {
    pub(crate) fn from_pg_oid(oid: u32) -> Self {
        match oid {
            1042 => StrKind::Bpchar,
            1043 => StrKind::Varchar,
            _ => StrKind::Text,
        }
    }

    pub(crate) fn to_meta(self) -> Option<&'static str> {
        match self {
            StrKind::Bpchar => Some("bpchar"),
            StrKind::Varchar => Some("varchar"),
            StrKind::Text | StrKind::UnknownLit => None,
        }
    }

    pub(crate) fn from_meta(s: &str) -> Self {
        match s {
            "bpchar" => StrKind::Bpchar,
            "varchar" => StrKind::Varchar,
            _ => StrKind::Text,
        }
    }
}

pub(crate) fn common_str_kind(a: StrKind, b: StrKind) -> StrKind {
    use StrKind::*;
    match (a, b) {
        (Bpchar, Bpchar | Varchar | UnknownLit) | (Varchar | UnknownLit, Bpchar) => Bpchar,
        (Bpchar, Text) | (Text, Bpchar) => Text,
        (Varchar, Varchar | UnknownLit) | (UnknownLit, Varchar) => Varchar,
        (UnknownLit, UnknownLit) => UnknownLit,
        _ => Text,
    }
}

fn resolve_in_list_str_kind(v: &CV, items: &[CV]) -> StrKind {
    if is_str(v.dt()) {
        match v.str_kind() {
            StrKind::Bpchar => return StrKind::Bpchar,
            StrKind::Varchar | StrKind::Text => return StrKind::Text,
            StrKind::UnknownLit => {}
        }
    }
    for i in items {
        if is_str(i.dt()) {
            match i.str_kind() {
                StrKind::Bpchar => return StrKind::Bpchar,
                StrKind::Varchar | StrKind::Text => return StrKind::Text,
                StrKind::UnknownLit => {}
            }
        }
    }
    StrKind::UnknownLit
}

pub(crate) fn field_with_str_kind(name: impl Into<String>, dt: DataType, sk: StrKind) -> Field {
    let mut f = Field::new(name, dt.clone(), true);
    if is_str(&dt) {
        if let Some(val) = sk.to_meta() {
            let mut meta = HashMap::new();
            meta.insert(STR_KIND_META_KEY.to_string(), val.to_string());
            f = f.with_metadata(meta);
        }
    }
    f
}

pub(crate) fn schema_str_kind(schema: &Schema, idx: usize) -> StrKind {
    let f = schema.field(idx);
    if !is_str(f.data_type()) {
        return StrKind::Text;
    }
    f.metadata()
        .get(STR_KIND_META_KEY)
        .map(|s| StrKind::from_meta(s))
        .unwrap_or(StrKind::Text)
}

pub(crate) fn trim_bpchar_array(arr: &ArrayRef) -> R<ArrayRef> {
    if *arr.data_type() == DataType::Null {
        return Ok(arr.clone());
    }
    let utf8 = if *arr.data_type() == DataType::Utf8 {
        arr.clone()
    } else {
        cast_arr(arr, &DataType::Utf8)?
    };
    let s = utf8.as_string::<i32>();
    let out: StringArray = s
        .iter()
        .map(|opt| {
            opt.map(|v| unsafe {
                // Trimming trailing ASCII 0x20 preserves valid UTF-8 boundaries.
                std::str::from_utf8_unchecked(trim_bpchar_bytes(v.as_bytes()))
            })
        })
        .collect();
    Ok(Arc::new(out))
}

pub(crate) fn canonicalize_float_array(arr: &ArrayRef) -> R<ArrayRef> {
    match arr.data_type() {
        DataType::Float64 => {
            let a = arr.as_primitive::<Float64Type>();
            if !a
                .values()
                .iter()
                .any(|&v| canonical_f64_bits(v) != v.to_bits())
            {
                return Ok(arr.clone());
            }
            let out: Float64Array = a.unary(|v| f64::from_bits(canonical_f64_bits(v)));
            Ok(Arc::new(out))
        }
        DataType::Float32 => {
            let a = arr.as_primitive::<arrow::datatypes::Float32Type>();
            if !a.values().iter().any(|&v| {
                (v == 0.0 && v.is_sign_negative()) || (v.is_nan() && v.to_bits() != 0x7FC0_0000u32)
            }) {
                return Ok(arr.clone());
            }
            let out: arrow::array::Float32Array = a.unary(|v| {
                if v.is_nan() {
                    f32::from_bits(0x7FC0_0000u32)
                } else if v == 0.0 {
                    0.0_f32
                } else {
                    v
                }
            });
            Ok(Arc::new(out))
        }
        _ => Ok(arr.clone()),
    }
}

/// Columnar value: a full array (one value per row) or a one-row scalar.
#[derive(Clone, Debug)]
pub(crate) enum CV {
    Array(ArrayRef, StrKind),
    Scalar(ArrayRef, StrKind),
}

impl CV {
    pub(crate) fn dt(&self) -> &DataType {
        match self {
            CV::Array(a, _) | CV::Scalar(a, _) => a.data_type(),
        }
    }
    pub(crate) fn str_kind(&self) -> StrKind {
        match self {
            CV::Array(_, sk) | CV::Scalar(_, sk) => *sk,
        }
    }
    pub(crate) fn is_scalar(&self) -> bool {
        matches!(self, CV::Scalar(_, _))
    }
    pub(crate) fn inner(&self) -> &ArrayRef {
        match self {
            CV::Array(a, _) | CV::Scalar(a, _) => a,
        }
    }
    pub(crate) fn to_array(&self, n: usize) -> R<ArrayRef> {
        match self {
            CV::Array(a, _) => Ok(a.clone()),
            CV::Scalar(s, _) => repeat(s, n),
        }
    }
    fn wrap(&self, a: ArrayRef) -> CV {
        self.wrap_with_kind(a, StrKind::Text)
    }
    fn wrap_with_kind(&self, a: ArrayRef, sk: StrKind) -> CV {
        let kind = if is_str(a.data_type()) || *a.data_type() == DataType::Null {
            sk
        } else {
            StrKind::Text
        };
        if self.is_scalar() {
            CV::Scalar(a, kind)
        } else {
            CV::Array(a, kind)
        }
    }
}

pub(crate) fn repeat(s: &ArrayRef, n: usize) -> R<ArrayRef> {
    if n == s.len() {
        return Ok(s.clone());
    }
    let idx = arrow::array::UInt32Array::from(vec![0u32; n]);
    kernels::take::take(s.as_ref(), &idx, None).map_err(ae)
}

/// Pre-computed uncorrelated subquery results (keyed by the subquery SQL text).
#[derive(Clone)]
pub(crate) enum SubqVal {
    Scalar(ArrayRef, StrKind),
    Set(Arc<InSet>),
}

pub(crate) struct InSet {
    pub(crate) dt: DataType,
    pub(crate) str_kind: StrKind,
    pub(crate) keys: hashbrown::HashSet<Vec<u8>>,
    pub(crate) trimmed_keys: Option<hashbrown::HashSet<Vec<u8>>>,
    pub(crate) has_null: bool,
}

impl InSet {
    pub(crate) fn from_array(arr: &ArrayRef) -> R<Self> {
        Self::from_array_with_kind(arr, StrKind::Text)
    }

    pub(crate) fn from_array_with_kind(arr: &ArrayRef, str_kind: StrKind) -> R<Self> {
        let dt = match arr.data_type() {
            DataType::Null => DataType::Int64,
            d => d.clone(),
        };
        let arr = canonicalize_float_array(&cast_arr(arr, &dt)?)?;
        let conv = RowConverter::new(vec![SortField::new(dt.clone())]).map_err(ae)?;
        let rows = conv.convert_columns(&[arr.clone()]).map_err(ae)?;
        let mut keys = hashbrown::HashSet::with_capacity(arr.len());
        let mut has_null = false;
        for i in 0..arr.len() {
            if arr.is_null(i) {
                has_null = true;
            } else {
                keys.insert(rows.row(i).as_ref().to_vec());
            }
        }
        let trimmed_keys = if is_str(&dt) {
            let trimmed = trim_bpchar_array(&arr)?;
            let trows = conv.convert_columns(&[trimmed]).map_err(ae)?;
            let mut tkeys = hashbrown::HashSet::with_capacity(arr.len());
            for i in 0..arr.len() {
                if !arr.is_null(i) {
                    tkeys.insert(trows.row(i).as_ref().to_vec());
                }
            }
            Some(tkeys)
        } else {
            None
        };
        Ok(InSet {
            dt,
            str_kind,
            keys,
            trimmed_keys,
            has_null,
        })
    }

    pub(crate) fn estimated_bytes(&self) -> usize {
        let keys_bytes: usize = self.keys.iter().map(|k| k.len()).sum::<usize>()
            + self.keys.capacity() * (std::mem::size_of::<Vec<u8>>() + 1);
        let trimmed_bytes: usize = self.trimmed_keys.as_ref().map_or(0, |tk| {
            tk.iter().map(|k| k.len()).sum::<usize>()
                + tk.capacity() * (std::mem::size_of::<Vec<u8>>() + 1)
        });
        keys_bytes + trimmed_bytes
    }
}

pub(crate) struct Ctx {
    pub(crate) dialect: SqlDialect,
    pub(crate) now_us: i64,
    pub(crate) subq: HashMap<(bool, Query), SubqVal>,
    pub(crate) budget: Arc<MemoryBudget>,
    pub(crate) telemetry: Arc<GenericTelemetry>,
    pub(crate) explain_only: bool,
}

impl Ctx {
    fn ch(&self) -> bool {
        self.dialect.is_clickhouse()
    }
}

// ---------------------------------------------------------------------------------------
// Type helpers
// ---------------------------------------------------------------------------------------

pub(crate) fn is_int(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
    )
}
pub(crate) fn is_uint(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
    )
}
pub(crate) fn is_float(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Float16 | DataType::Float32 | DataType::Float64 | DataType::Decimal128(_, _)
    )
}
pub(crate) fn is_numeric(dt: &DataType) -> bool {
    is_int(dt) || is_uint(dt) || is_float(dt) || *dt == DataType::Boolean
}
pub(crate) fn is_temporal(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
    )
}
pub(crate) fn is_str(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

const TS: DataType = DataType::Timestamp(TimeUnit::Microsecond, None);

pub(crate) fn common_type(a: &DataType, b: &DataType) -> Option<DataType> {
    if a == b {
        return Some(a.clone());
    }
    match (a, b) {
        (DataType::Null, x) | (x, DataType::Null) => Some(x.clone()),
        (x, y) if is_numeric(x) && is_numeric(y) => Some(if is_float(x) || is_float(y) {
            DataType::Float64
        } else if is_uint(x) && is_uint(y) {
            DataType::UInt64
        } else {
            DataType::Int64
        }),
        (x, y) if is_str(x) && is_str(y) => Some(DataType::Utf8),
        (s, t) | (t, s) if is_str(s) && is_temporal(t) => Some(match t {
            DataType::Date32 => DataType::Date32,
            _ => TS,
        }),
        (DataType::Date32, t) | (t, DataType::Date32) if is_temporal(t) => Some(TS),
        (DataType::Timestamp(_, _), DataType::Timestamp(_, _)) => Some(TS),
        (s, n) | (n, s) if is_str(s) && is_numeric(n) => Some(if is_float(n) {
            DataType::Float64
        } else if *n == DataType::Boolean {
            DataType::Boolean
        } else {
            DataType::Int64
        }),
        _ => None,
    }
}

fn pg_cast_type_name(dt: &DataType) -> &'static str {
    match dt {
        DataType::Int8 | DataType::Int16 => "smallint",
        DataType::Int32 => "integer",
        DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => "bigint",
        DataType::Float16 | DataType::Float32 => "real",
        DataType::Float64 => "double precision",
        DataType::Boolean => "boolean",
        DataType::Date32 => "date",
        DataType::Timestamp(_, _) => "timestamp",
        _ => "target type",
    }
}

fn is_explicit_nonfinite_float_literal(trimmed: &str) -> bool {
    matches!(
        trimmed.to_ascii_lowercase().as_str(),
        "inf" | "infinity" | "+inf" | "+infinity" | "-inf" | "-infinity" | "nan" | "+nan" | "-nan"
    )
}

fn strict_float_to_int_cast(a: &ArrayRef, dt: &DataType) -> R<ArrayRef> {
    use arrow::datatypes::{
        Int16Type, Int32Type, Int8Type, UInt16Type, UInt32Type, UInt64Type, UInt8Type,
    };
    let f64_arr: ArrayRef = match a.data_type() {
        DataType::Float64 => a.clone(),
        DataType::Float32 => {
            let f = a.as_primitive::<Float32Type>();
            let vals: Vec<Option<f64>> = f.iter().map(|opt| opt.map(|v| v as f64)).collect();
            Arc::new(Float64Array::from(vals))
        }
        DataType::Float16 => kernels::cast::cast(a, &DataType::Float64).map_err(ae)?,
        _ => return Err(format!("{} out of range", pg_cast_type_name(dt))),
    };
    let f = f64_arr.as_primitive::<Float64Type>();
    let err_msg = || format!("{} out of range", pg_cast_type_name(dt));

    macro_rules! build_int {
        ($ty:ty, $check:expr, $conv:expr) => {{
            let mut vals = Vec::with_capacity(f.len());
            for opt in f.iter() {
                match opt {
                    None => vals.push(None),
                    Some(v) => {
                        if !v.is_finite() {
                            return Err(err_msg());
                        }
                        let r = v.round_ties_even();
                        if !$check(r) {
                            return Err(err_msg());
                        }
                        vals.push(Some($conv(r)));
                    }
                }
            }
            Ok(Arc::new(PrimitiveArray::<$ty>::from(vals)) as ArrayRef)
        }};
    }

    match dt {
        DataType::Int8 => build_int!(
            Int8Type,
            |r: f64| r >= (i8::MIN as f64) && r <= (i8::MAX as f64),
            |r: f64| r as i8
        ),
        DataType::Int16 => build_int!(
            Int16Type,
            |r: f64| r >= (i16::MIN as f64) && r <= (i16::MAX as f64),
            |r: f64| r as i16
        ),
        DataType::Int32 => build_int!(
            Int32Type,
            |r: f64| r >= (i32::MIN as f64) && r <= (i32::MAX as f64),
            |r: f64| r as i32
        ),
        DataType::Int64 => build_int!(
            Int64Type,
            |r: f64| r >= (i64::MIN as f64) && r < (i64::MAX as f64),
            |r: f64| r as i64
        ),
        DataType::UInt8 => build_int!(
            UInt8Type,
            |r: f64| r >= 0.0 && r <= (u8::MAX as f64),
            |r: f64| r as u8
        ),
        DataType::UInt16 => build_int!(
            UInt16Type,
            |r: f64| r >= 0.0 && r <= (u16::MAX as f64),
            |r: f64| r as u16
        ),
        DataType::UInt32 => build_int!(
            UInt32Type,
            |r: f64| r >= 0.0 && r <= (u32::MAX as f64),
            |r: f64| r as u32
        ),
        DataType::UInt64 => build_int!(
            UInt64Type,
            |r: f64| r >= 0.0 && r < (u64::MAX as f64),
            |r: f64| r as u64
        ),
        _ => Err(err_msg()),
    }
}

fn kernel_cast_with_mode(a: &ArrayRef, dt: &DataType, strict: bool) -> R<ArrayRef> {
    if !strict {
        return kernels::cast::cast(a, dt).map_err(ae);
    }
    let src = a.data_type();
    if matches!(
        src,
        DataType::Float64 | DataType::Float32 | DataType::Float16
    ) && (is_int(dt) || is_uint(dt))
    {
        return strict_float_to_int_cast(a, dt);
    }
    if *src == DataType::Float64 && *dt == DataType::Float32 {
        let f = a.as_primitive::<Float64Type>();
        let mut vals: Vec<Option<f32>> = Vec::with_capacity(f.len());
        for opt in f.iter() {
            match opt {
                None => vals.push(None),
                Some(v) => {
                    let out = v as f32;
                    if v.is_finite() && !out.is_finite() {
                        return Err("value out of range: overflow".into());
                    }
                    vals.push(Some(out));
                }
            }
        }
        return Ok(Arc::new(arrow::array::Float32Array::from(vals)));
    }
    let opts = kernels::cast::CastOptions {
        safe: false,
        ..Default::default()
    };
    let out = kernels::cast::cast_with_options(a, dt, &opts).map_err(|err| {
        if (is_int(src) || is_uint(src) || is_float(src)) && (is_int(dt) || is_uint(dt)) {
            format!("{} out of range", pg_cast_type_name(dt))
        } else if is_str(src)
            && (is_int(dt) || is_uint(dt) || is_float(dt) || *dt == DataType::Boolean)
        {
            format!(
                "invalid input syntax for type {}: {err}",
                pg_cast_type_name(dt)
            )
        } else {
            ae(err)
        }
    })?;
    if is_str(src) && matches!(dt, DataType::Float32 | DataType::Float64) {
        let utf8 = if *src == DataType::Utf8 {
            a.clone()
        } else {
            kernels::cast::cast(a, &DataType::Utf8).map_err(ae)?
        };
        let s = utf8.as_string::<i32>();
        match dt {
            DataType::Float64 => {
                let f = out.as_primitive::<Float64Type>();
                for i in 0..f.len() {
                    if !f.is_null(i) && !f.value(i).is_finite() {
                        let trimmed = s.value(i).trim();
                        if !is_explicit_nonfinite_float_literal(trimmed) {
                            return Err(format!(
                                "\"{trimmed}\" is out of range for type {}",
                                pg_cast_type_name(dt)
                            ));
                        }
                    }
                }
            }
            DataType::Float32 => {
                let f = out.as_primitive::<Float32Type>();
                for i in 0..f.len() {
                    if !f.is_null(i) && !f.value(i).is_finite() {
                        let trimmed = s.value(i).trim();
                        if !is_explicit_nonfinite_float_literal(trimmed) {
                            return Err(format!(
                                "\"{trimmed}\" is out of range for type {}",
                                pg_cast_type_name(dt)
                            ));
                        }
                    }
                }
            }
            _ => {}
        }
    }
    Ok(out)
}

/// Cast with lamina semantics (lenient date/time string parsing -> NULL on failure).
pub(crate) fn cast_arr(a: &ArrayRef, dt: &DataType) -> R<ArrayRef> {
    cast_arr_mode(a, dt, false)
}

/// Cast with optional strict parsing/overflow checks (error on invalid/out-of-range non-null inputs).
pub(crate) fn cast_arr_mode(a: &ArrayRef, dt: &DataType, strict_temporal: bool) -> R<ArrayRef> {
    if a.data_type() == dt {
        return Ok(a.clone());
    }
    let src = a.data_type();
    if is_str(src) && matches!(dt, DataType::Date32 | DataType::Timestamp(_, _)) {
        let s = kernels::cast::cast(a, &DataType::Utf8).map_err(ae)?;
        let s = s.as_string::<i32>();
        return Ok(match dt {
            DataType::Date32 => {
                let mut vals = Vec::with_capacity(s.len());
                for v in s.iter() {
                    match v {
                        None => vals.push(None),
                        Some(raw) => {
                            let parsed = time::parse_date(raw)
                                .or_else(|| {
                                    time::parse_timestamp(raw)
                                        .map(|us| time::floor_div(us, US_PER_DAY))
                                })
                                .map(|d| d as i32);
                            if strict_temporal && parsed.is_none() {
                                return Err(format!(
                                    "invalid input syntax for type date: \"{raw}\""
                                ));
                            }
                            vals.push(parsed);
                        }
                    }
                }
                Arc::new(Date32Array::from(vals))
            }
            _ => {
                let mut vals = Vec::with_capacity(s.len());
                for v in s.iter() {
                    match v {
                        None => vals.push(None),
                        Some(raw) => {
                            let parsed = time::parse_timestamp(raw);
                            if strict_temporal && parsed.is_none() {
                                return Err(format!(
                                    "invalid input syntax for type timestamp: \"{raw}\""
                                ));
                            }
                            vals.push(parsed);
                        }
                    }
                }
                let ts = TimestampMicrosecondArray::from(vals);
                kernels::cast::cast(&(Arc::new(ts) as ArrayRef), dt).map_err(ae)?
            }
        });
    }
    if *src == DataType::Date32 && matches!(dt, DataType::Timestamp(TimeUnit::Microsecond, _)) {
        let d = a.as_primitive::<Date32Type>();
        let ts: TimestampMicrosecondArray = d.unary(|v| v as i64 * US_PER_DAY);
        return Ok(Arc::new(ts.with_timezone_opt(tz_of(dt))));
    }
    if matches!(src, DataType::Timestamp(TimeUnit::Microsecond, _)) && *dt == DataType::Date32 {
        let t = a.as_primitive::<TimestampMicrosecondType>();
        let d: Date32Array = t.unary(|v| time::floor_div(v, US_PER_DAY) as i32);
        return Ok(Arc::new(d));
    }
    if is_temporal(src) && is_numeric(dt) {
        // Days for Date, seconds for DateTime (ClickHouse semantics).
        let v = match src {
            DataType::Date32 => {
                let d = a.as_primitive::<Date32Type>();
                Arc::new(d.unary::<_, Int64Type>(|v| v as i64)) as ArrayRef
            }
            _ => {
                let us = us_of_array(a)?;
                Arc::new(us.unary::<_, Int64Type>(|v| time::floor_div(v, US_PER_SEC))) as ArrayRef
            }
        };
        return kernel_cast_with_mode(&v, dt, strict_temporal);
    }
    if is_numeric(src) && matches!(dt, DataType::Timestamp(_, _)) && *src != DataType::Boolean {
        let secs = kernel_cast_with_mode(a, &DataType::Int64, strict_temporal)?;
        let secs_arr = secs.as_primitive::<Int64Type>();
        if strict_temporal {
            for v in secs_arr.iter().flatten() {
                if v.checked_mul(US_PER_SEC).is_none() {
                    return Err("timestamp out of range".into());
                }
            }
        }
        let ts: TimestampMicrosecondArray = secs_arr.unary(|v| v.saturating_mul(US_PER_SEC));
        return Ok(Arc::new(ts));
    }
    if is_numeric(src) && *dt == DataType::Date32 && *src != DataType::Boolean {
        let days = kernel_cast_with_mode(a, &DataType::Int64, strict_temporal)?;
        let days_arr = days.as_primitive::<Int64Type>();
        if strict_temporal {
            for v in days_arr.iter().flatten() {
                if i32::try_from(v).is_err() {
                    return Err("date out of range".into());
                }
            }
        }
        let d: Date32Array = days_arr.unary(|v| v as i32);
        return Ok(Arc::new(d));
    }
    kernel_cast_with_mode(a, dt, strict_temporal)
}

fn tz_of(dt: &DataType) -> Option<Arc<str>> {
    match dt {
        DataType::Timestamp(_, tz) => tz.clone(),
        _ => None,
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct StrCastSpec {
    pub(crate) kind: StrKind,
    pub(crate) width: Option<usize>,
}

fn parse_width_len(cl: &CharacterLength, ty: &str) -> R<usize> {
    match cl {
        CharacterLength::IntegerLength { length, .. } => {
            if *length == 0 {
                Err(format!("length for type {ty} must be at least 1"))
            } else {
                Ok(*length as usize)
            }
        }
        CharacterLength::Max => Err(format!("unsupported {ty}(max) length")),
    }
}

pub(crate) fn parse_str_cast_ast(dt: &sqlparser::ast::DataType) -> R<Option<StrCastSpec>> {
    use sqlparser::ast::DataType as DT;
    match dt {
        DT::Nullable(inner) | DT::LowCardinality(inner) => parse_str_cast_ast(inner),
        DT::Text => Ok(Some(StrCastSpec {
            kind: StrKind::Text,
            width: None,
        })),
        DT::String(None) => Ok(Some(StrCastSpec {
            kind: StrKind::Text,
            width: None,
        })),
        DT::Custom(name, mods)
            if mods.is_empty()
                && name.0.len() == 1
                && name.0[0].as_ident().is_some_and(|i| {
                    (i.quote_style.is_none()
                        && (i.value.eq_ignore_ascii_case("text")
                            || i.value.eq_ignore_ascii_case("string")))
                        || (i.quote_style == Some('"') && i.value == "text")
                }) =>
        {
            Ok(Some(StrCastSpec {
                kind: StrKind::Text,
                width: None,
            }))
        }
        DT::Custom(name, mods)
            if name.0.len() == 1
                && name.0[0].as_ident().is_some_and(|i| {
                    (i.quote_style.is_none()
                        && (i.value.eq_ignore_ascii_case("varchar")
                            || i.value.eq_ignore_ascii_case("character varying")
                            || i.value.eq_ignore_ascii_case("char varying")))
                        || (i.quote_style == Some('"') && i.value == "varchar")
                }) =>
        {
            if mods.is_empty() {
                Ok(Some(StrCastSpec {
                    kind: StrKind::Varchar,
                    width: None,
                }))
            } else if mods.len() == 1 {
                let w: usize = mods[0]
                    .trim()
                    .parse()
                    .map_err(|_| format!("invalid varchar length {}", mods[0]))?;
                if w == 0 {
                    return Err("length for type varchar must be at least 1".into());
                }
                Ok(Some(StrCastSpec {
                    kind: StrKind::Varchar,
                    width: Some(w),
                }))
            } else {
                Err("invalid varchar type modifier".into())
            }
        }
        DT::Custom(name, mods)
            if name.0.last().and_then(|p| p.as_ident()).is_some_and(|i| {
                (i.quote_style.is_none() && i.value.eq_ignore_ascii_case("bpchar"))
                    || (i.quote_style == Some('"') && i.value == "bpchar")
            }) =>
        {
            if mods.is_empty() {
                Ok(Some(StrCastSpec {
                    kind: StrKind::Bpchar,
                    width: None,
                }))
            } else if mods.len() == 1 {
                let w: usize = mods[0]
                    .trim()
                    .parse()
                    .map_err(|_| format!("invalid bpchar length {}", mods[0]))?;
                if w == 0 {
                    return Err("length for type bpchar must be at least 1".into());
                }
                Ok(Some(StrCastSpec {
                    kind: StrKind::Bpchar,
                    width: Some(w),
                }))
            } else {
                Err("invalid bpchar type modifier".into())
            }
        }
        DT::Custom(name, mods)
            if name.0.len() == 1
                && name.0[0].as_ident().is_some_and(|i| {
                    i.quote_style.is_none()
                        && (i.value.eq_ignore_ascii_case("char")
                            || i.value.eq_ignore_ascii_case("character"))
                }) =>
        {
            if mods.is_empty() {
                Ok(Some(StrCastSpec {
                    kind: StrKind::Bpchar,
                    width: Some(1),
                }))
            } else if mods.len() == 1 {
                let w: usize = mods[0]
                    .trim()
                    .parse()
                    .map_err(|_| format!("invalid char length {}", mods[0]))?;
                if w == 0 {
                    return Err("length for type char must be at least 1".into());
                }
                Ok(Some(StrCastSpec {
                    kind: StrKind::Bpchar,
                    width: Some(w),
                }))
            } else {
                Err("invalid char type modifier".into())
            }
        }
        DT::Char(None) | DT::Character(None) => Ok(Some(StrCastSpec {
            kind: StrKind::Bpchar,
            width: Some(1),
        })),
        DT::Char(Some(cl)) | DT::Character(Some(cl)) => Ok(Some(StrCastSpec {
            kind: StrKind::Bpchar,
            width: Some(parse_width_len(cl, "char")?),
        })),
        DT::Varchar(None) | DT::CharacterVarying(None) | DT::CharVarying(None) => {
            Ok(Some(StrCastSpec {
                kind: StrKind::Varchar,
                width: None,
            }))
        }
        DT::Varchar(Some(cl)) | DT::CharacterVarying(Some(cl)) | DT::CharVarying(Some(cl)) => {
            Ok(Some(StrCastSpec {
                kind: StrKind::Varchar,
                width: Some(parse_width_len(cl, "varchar")?),
            }))
        }
        _ => Ok(None),
    }
}

fn strip_ch_type_wrapper(trimmed: &str) -> Option<&str> {
    let bytes = trimmed.as_bytes();
    let prefix_len = if bytes.len() >= 9 && bytes[..9].eq_ignore_ascii_case(b"nullable(") {
        9
    } else if bytes.len() >= 15 && bytes[..15].eq_ignore_ascii_case(b"lowcardinality(") {
        15
    } else {
        return None;
    };
    let rest = &trimmed[prefix_len..];
    let mut depth: usize = 1;
    let mut quote: Option<u8> = None;
    for (idx, &b) in rest.as_bytes().iter().enumerate() {
        if let Some(q) = quote {
            if b == q {
                quote = None;
            }
            continue;
        }
        match b {
            b'\'' | b'"' => quote = Some(b),
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return (idx + 1 == rest.len()).then_some(&rest[..idx]);
                }
            }
            _ => {}
        }
    }
    None
}

fn unquote_pg_typname_str(trimmed: &str) -> std::borrow::Cow<'_, str> {
    if let Some(rest) = trimmed.strip_prefix('"') {
        if let Some(end_quote) = rest.find('"') {
            let ident = &rest[..end_quote];
            let suffix = rest[end_quote + 1..].trim();
            if (suffix.is_empty() || (suffix.starts_with('(') && suffix.ends_with(')')))
                && super::is_pg_quoted_typname(ident)
            {
                return std::borrow::Cow::Owned(format!("{ident}{suffix}"));
            }
        }
    }
    std::borrow::Cow::Borrowed(trimmed)
}

pub(crate) fn parse_str_cast_name(name: &str) -> R<Option<StrCastSpec>> {
    let trimmed = name.trim();
    if let Some(inner) = strip_ch_type_wrapper(trimmed) {
        return parse_str_cast_name(inner);
    }
    let unquoted = unquote_pg_typname_str(trimmed);
    let s = unquoted.to_ascii_lowercase();
    let (base, rest) = match s.split_once('(') {
        Some((b, r)) => (b.trim(), Some(r)),
        None => (s.as_str(), None),
    };
    let kind = match base {
        "text" | "string" => {
            if rest.is_some() {
                return Ok(None);
            }
            return Ok(Some(StrCastSpec {
                kind: StrKind::Text,
                width: None,
            }));
        }
        "bpchar" | "char" | "character" => StrKind::Bpchar,
        "varchar" | "character varying" | "char varying" => StrKind::Varchar,
        _ => return Ok(None),
    };
    let width = if let Some(r) = rest {
        let num = r
            .strip_suffix(')')
            .ok_or_else(|| format!("invalid type modifier in {name}"))?
            .trim();
        let w: usize = num
            .parse()
            .map_err(|_| format!("invalid type length in {name}"))?;
        if w == 0 {
            return Err(format!("length for type {base} must be at least 1"));
        }
        Some(w)
    } else if matches!(base, "char" | "character") {
        Some(1)
    } else {
        None
    };
    Ok(Some(StrCastSpec { kind, width }))
}

pub(crate) fn apply_str_cast(
    arr: &ArrayRef,
    src_kind: StrKind,
    dst_kind: StrKind,
    width: Option<usize>,
) -> R<ArrayRef> {
    let utf8 = if *arr.data_type() == DataType::Utf8 {
        arr.clone()
    } else {
        cast_arr_mode(arr, &DataType::Utf8, false)?
    };
    let needs_trim =
        src_kind == StrKind::Bpchar && matches!(dst_kind, StrKind::Text | StrKind::Varchar);
    if !needs_trim && width.is_none() {
        return Ok(utf8);
    }
    let s = utf8.as_string::<i32>();
    let out: StringArray = s
        .iter()
        .map(|opt| {
            opt.map(|raw| {
                let base = if needs_trim {
                    unsafe { std::str::from_utf8_unchecked(trim_bpchar_bytes(raw.as_bytes())) }
                } else {
                    raw
                };
                match width {
                    None => base.to_string(),
                    Some(w) => {
                        let mut out = String::new();
                        let mut count = 0usize;
                        for ch in base.chars() {
                            if count == w {
                                break;
                            }
                            out.push(ch);
                            count += 1;
                        }
                        if dst_kind == StrKind::Bpchar && count < w {
                            for _ in count..w {
                                out.push(' ');
                            }
                        }
                        out
                    }
                }
            })
        })
        .collect();
    Ok(Arc::new(out))
}

fn cast_to_str_kind(v: &CV, target: StrKind, strict_temporal: bool) -> R<CV> {
    let utf8 = if *v.dt() == DataType::Utf8 {
        v.inner().clone()
    } else {
        cast_arr_mode(v.inner(), &DataType::Utf8, strict_temporal)?
    };
    let out = apply_str_cast(&utf8, v.str_kind(), target, None)?;
    Ok(v.wrap_with_kind(out, target))
}

pub(crate) fn cast_cv(v: &CV, dt: &DataType) -> R<CV> {
    cast_cv_mode(v, dt, false)
}

pub(crate) fn cast_cv_mode(v: &CV, dt: &DataType, strict_temporal: bool) -> R<CV> {
    if v.dt() == dt {
        return Ok(v.clone());
    }
    let out = cast_arr_mode(v.inner(), dt, strict_temporal)?;
    Ok(v.wrap_with_kind(out, StrKind::Text))
}

pub(crate) fn coerce_pair(l: &CV, r: &CV, strict_temporal: bool) -> R<(CV, CV)> {
    if strict_temporal {
        let bad_str_coerce = (is_str(l.dt())
            && l.str_kind() != StrKind::UnknownLit
            && !is_str(r.dt())
            && *r.dt() != DataType::Null)
            || (is_str(r.dt())
                && r.str_kind() != StrKind::UnknownLit
                && !is_str(l.dt())
                && *l.dt() != DataType::Null);
        if bad_str_coerce {
            return Err(format!(
                "incompatible types {} and {}",
                type_name(l.dt()),
                type_name(r.dt())
            ));
        }
    }
    let t = common_type(l.dt(), r.dt()).ok_or_else(|| {
        format!(
            "incompatible types {} and {}",
            type_name(l.dt()),
            type_name(r.dt())
        )
    })?;
    if is_str(&t) {
        let sk = match (is_str(l.dt()), is_str(r.dt())) {
            (true, true) => common_str_kind(l.str_kind(), r.str_kind()),
            (true, false) => l.str_kind(),
            (false, true) => r.str_kind(),
            (false, false) => StrKind::UnknownLit,
        };
        return Ok((
            cast_to_str_kind(l, sk, strict_temporal)?,
            cast_to_str_kind(r, sk, strict_temporal)?,
        ));
    }
    Ok((
        cast_cv_mode(l, &t, strict_temporal)?,
        cast_cv_mode(r, &t, strict_temporal)?,
    ))
}

/// Coerce two arrays for equality comparison (used by Hash JOIN equi-keys), matching
/// `binop` `=` semantics (`Bpchar` trailing-space trimming and `Float32`/`Float64`
/// `-0.0` / `NaN` canonicalization).
pub(crate) fn coerce_arrays_for_eq(
    l: &ArrayRef,
    l_sk: StrKind,
    r: &ArrayRef,
    r_sk: StrKind,
    strict_temporal: bool,
) -> R<(ArrayRef, ArrayRef, StrKind)> {
    let (cl, cr) = coerce_pair(
        &CV::Array(l.clone(), l_sk),
        &CV::Array(r.clone(), r_sk),
        strict_temporal,
    )?;
    if *cl.dt() == DataType::Null {
        return Ok((cl.inner().clone(), cr.inner().clone(), StrKind::Text));
    }
    if is_str(cl.dt()) {
        let sk = cl.str_kind();
        if sk == StrKind::Bpchar {
            return Ok((
                trim_bpchar_array(cl.inner())?,
                trim_bpchar_array(cr.inner())?,
                sk,
            ));
        }
        return Ok((cl.inner().clone(), cr.inner().clone(), sk));
    }
    if matches!(cl.dt(), DataType::Float64 | DataType::Float32) {
        return Ok((
            canonicalize_float_array(cl.inner())?,
            canonicalize_float_array(cr.inner())?,
            StrKind::Text,
        ));
    }
    Ok((cl.inner().clone(), cr.inner().clone(), StrKind::Text))
}

pub(crate) fn type_name(dt: &DataType) -> String {
    match dt {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "String".into(),
        DataType::Date32 => "Date".into(),
        DataType::Timestamp(_, _) => "DateTime".into(),
        DataType::Boolean => "Bool".into(),
        other => format!("{other}"),
    }
}

/// Microseconds since epoch from Date / DateTime / String / integer seconds.
pub(crate) fn us_of_array(a: &ArrayRef) -> R<Int64Array> {
    let ts = match a.data_type() {
        DataType::Timestamp(TimeUnit::Microsecond, _) => a.clone(),
        DataType::Timestamp(_, _) => kernels::cast::cast(a, &TS).map_err(ae)?,
        _ => cast_arr(a, &TS)?,
    };
    let p = ts.as_primitive::<TimestampMicrosecondType>();
    Ok(p.reinterpret_cast::<Int64Type>())
}

pub(crate) fn days_of_array(a: &ArrayRef) -> R<Int64Array> {
    match a.data_type() {
        DataType::Date32 => Ok(a.as_primitive::<Date32Type>().unary(|v| v as i64)),
        _ => Ok(us_of_array(a)?.unary(|us| time::floor_div(us, US_PER_DAY))),
    }
}

fn mk_ts(a: Int64Array) -> ArrayRef {
    Arc::new(a.reinterpret_cast::<TimestampMicrosecondType>())
}

fn mk_date(a: Int64Array) -> ArrayRef {
    Arc::new(a.unary::<_, Date32Type>(|d| d as i32))
}

fn f64_of(v: &CV, n: usize) -> R<Float64Array> {
    let a = cast_arr(&v.to_array(n)?, &DataType::Float64)?;
    Ok(a.as_primitive::<Float64Type>().clone())
}

fn i64_of(v: &CV, n: usize) -> R<Int64Array> {
    let a = cast_arr(&v.to_array(n)?, &DataType::Int64)?;
    Ok(a.as_primitive::<Int64Type>().clone())
}

fn raw_str_of(v: &CV, n: usize) -> R<StringArray> {
    let a = v.to_array(n)?;
    let a = if *a.data_type() == DataType::Utf8 {
        a
    } else {
        cast_arr(&a, &DataType::Utf8)?
    };
    Ok(a.as_string::<i32>().clone())
}

fn str_of(v: &CV, n: usize) -> R<StringArray> {
    let a = v.to_array(n)?;
    let a = if v.str_kind() == StrKind::Bpchar {
        trim_bpchar_array(&a)?
    } else if *a.data_type() == DataType::Utf8 {
        a
    } else {
        cast_arr(&a, &DataType::Utf8)?
    };
    Ok(a.as_string::<i32>().clone())
}

fn scalar_str(v: &CV) -> Option<String> {
    if !v.is_scalar() {
        return None;
    }
    let a = v.inner();
    if a.is_null(0) {
        return None;
    }
    if is_str(a.data_type()) {
        let s = kernels::cast::cast(a, &DataType::Utf8).ok()?;
        let raw = s.as_string::<i32>().value(0);
        if v.str_kind() == StrKind::Bpchar {
            return Some(
                unsafe { std::str::from_utf8_unchecked(trim_bpchar_bytes(raw.as_bytes())) }
                    .to_string(),
            );
        }
        return Some(raw.to_string());
    }
    None
}

fn scalar_i64(v: &CV) -> Option<i64> {
    if !v.is_scalar() || v.inner().is_null(0) {
        return None;
    }
    cast_arr(v.inner(), &DataType::Int64)
        .ok()
        .map(|a| a.as_primitive::<Int64Type>().value(0))
}

fn map_str(a: &StringArray, f: impl Fn(&str) -> Option<String>) -> ArrayRef {
    Arc::new(StringArray::from_iter(a.iter().map(|v| v.and_then(&f))))
}

fn map_str_i64(a: &StringArray, f: impl Fn(&str) -> i64) -> ArrayRef {
    Arc::new(Int64Array::from_iter(a.iter().map(|v| v.map(&f))))
}

fn map_str_bool(a: &StringArray, f: impl Fn(&str) -> bool) -> ArrayRef {
    Arc::new(BooleanArray::from_iter(a.iter().map(|v| v.map(&f))))
}

fn map_f64(a: &Float64Array, f: impl Fn(f64) -> f64) -> ArrayRef {
    Arc::new(a.unary::<_, Float64Type>(f))
}

/// Materialize a boolean column (NULL -> false) of length `n`.
pub(crate) fn bool_mask(v: &CV, n: usize) -> R<BooleanArray> {
    let b = to_bool(v)?.to_array(n)?;
    let b = b.as_boolean();
    Ok(if b.null_count() > 0 {
        kernels::filter::prep_null_mask_filter(b)
    } else {
        b.clone()
    })
}

fn to_bool(v: &CV) -> R<CV> {
    match v.dt() {
        DataType::Boolean => Ok(v.clone()),
        dt if is_numeric(dt) || *dt == DataType::Null => cast_cv(v, &DataType::Boolean),
        dt => Err(format!(
            "expected a boolean condition, got {}",
            type_name(dt)
        )),
    }
}

fn datum_op(
    l: &CV,
    r: &CV,
    f: impl Fn(&dyn arrow::array::Datum, &dyn arrow::array::Datum) -> Result<ArrayRef, ArrowError>,
) -> R<CV> {
    let ls;
    let rs;
    let ld: &dyn arrow::array::Datum = match l {
        CV::Array(a, _) => a,
        CV::Scalar(a, _) => {
            ls = Scalar::new(a.clone());
            &ls
        }
    };
    let rd: &dyn arrow::array::Datum = match r {
        CV::Array(a, _) => a,
        CV::Scalar(a, _) => {
            rs = Scalar::new(a.clone());
            &rs
        }
    };
    let out = f(ld, rd).map_err(ae)?;
    Ok(if l.is_scalar() && r.is_scalar() {
        CV::Scalar(out, StrKind::Text)
    } else {
        CV::Array(out, StrKind::Text)
    })
}

fn rows_for(args: &[&CV], n: usize) -> usize {
    if args.iter().all(|a| a.is_scalar()) {
        1
    } else {
        n
    }
}

fn wrap_out(args: &[&CV], a: ArrayRef) -> CV {
    wrap_out_kind(args, a, StrKind::Text)
}

fn wrap_out_kind(args: &[&CV], a: ArrayRef, sk: StrKind) -> CV {
    let kind = if is_str(a.data_type()) || *a.data_type() == DataType::Null {
        sk
    } else {
        StrKind::Text
    };
    if args.iter().all(|a| a.is_scalar()) {
        CV::Scalar(a, kind)
    } else {
        CV::Array(a, kind)
    }
}

// ---------------------------------------------------------------------------------------
// Column resolution
// ---------------------------------------------------------------------------------------

pub(crate) fn find_col(schema: &arrow::datatypes::Schema, name: &str) -> Option<usize> {
    schema.index_of(name).ok().or_else(|| {
        schema
            .fields()
            .iter()
            .position(|f| f.name().eq_ignore_ascii_case(name))
    })
}

pub(crate) fn ident_name(e: &Expr) -> Option<&str> {
    match e {
        Expr::Identifier(i) => Some(i.value.as_str()),
        Expr::CompoundIdentifier(v) => v.last().map(|i| i.value.as_str()),
        _ => None,
    }
}

// ---------------------------------------------------------------------------------------
// Evaluation
// ---------------------------------------------------------------------------------------

pub(crate) fn eval(e: &Expr, b: &RecordBatch, cx: &Ctx) -> R<CV> {
    let n = b.num_rows();
    match e {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
            let name = ident_name(e).unwrap_or_default();
            let idx =
                find_col(b.schema_ref(), name).ok_or_else(|| format!("unknown column '{name}'"))?;
            let sk = schema_str_kind(b.schema_ref(), idx);
            Ok(CV::Array(b.column(idx).clone(), sk))
        }
        Expr::Nested(x) => eval(x, b, cx),
        Expr::Value(v) => literal(&v.value),
        Expr::TypedString(ts) => {
            let s = ts
                .value
                .value
                .clone()
                .into_string()
                .ok_or("typed literal must be a string")?;
            if let Some(spec) = parse_str_cast_ast(&ts.data_type)? {
                let a: ArrayRef = Arc::new(StringArray::from(vec![s]));
                let out = apply_str_cast(&a, StrKind::UnknownLit, spec.kind, spec.width)?;
                return Ok(CV::Scalar(out, spec.kind));
            }
            let dt = sql_type_to_arrow(&ts.data_type.to_string(), cx)?;
            let a: ArrayRef = Arc::new(StringArray::from(vec![s]));
            let out = cast_arr(&a, &dt)?;
            if out.is_null(0) {
                return Err(format!(
                    "cannot parse '{}' as {}",
                    ts.value.value, ts.data_type
                ));
            }
            Ok(CV::Scalar(out, StrKind::Text))
        }
        Expr::BinaryOp { left, op, right } => {
            if matches!(op, BinaryOperator::Plus | BinaryOperator::Minus) {
                if let Expr::Interval(iv) = right.as_ref() {
                    let l = eval(left, b, cx)?;
                    let sign = if *op == BinaryOperator::Minus { -1 } else { 1 };
                    return apply_interval(&l, iv, sign, n, cx);
                }
                if let (Expr::Interval(iv), BinaryOperator::Plus) = (left.as_ref(), op) {
                    let r = eval(right, b, cx)?;
                    return apply_interval(&r, iv, 1, n, cx);
                }
            }
            let l = eval(left, b, cx)?;
            let r = eval(right, b, cx)?;
            binop(&l, op, &r, n, cx)
        }
        Expr::UnaryOp { op, expr } => {
            let v = eval(expr, b, cx)?;
            match op {
                UnaryOperator::Not => {
                    let bv = to_bool(&v)?;
                    let m = rows_for(&[&bv], n);
                    let arr = bv.to_array(m)?;
                    let out = kernels::boolean::not(arr.as_boolean()).map_err(ae)?;
                    Ok(bv.wrap(Arc::new(out)))
                }
                UnaryOperator::Minus => {
                    if !is_numeric(v.dt()) {
                        return Err(format!("cannot negate {}", type_name(v.dt())));
                    }
                    let a = if is_uint(v.dt())
                        || *v.dt() == DataType::Boolean
                        || (!cx.ch() && is_int(v.dt()))
                    {
                        cast_arr(v.inner(), &DataType::Int64)?
                    } else {
                        v.inner().clone()
                    };
                    if cx.ch() {
                        Ok(v.wrap(numeric::neg_wrapping(&a).map_err(ae)?))
                    } else {
                        let out = numeric::neg(&a).map_err(|e| {
                            let msg = e.to_string();
                            if msg.contains("Overflow") || msg.contains("overflow") {
                                "bigint out of range".to_string()
                            } else {
                                msg
                            }
                        })?;
                        Ok(v.wrap(out))
                    }
                }
                UnaryOperator::Plus => Ok(v),
                other => Err(format!("unsupported unary operator {other}")),
            }
        }
        Expr::IsNull(x) | Expr::IsNotNull(x) => {
            let v = eval(x, b, cx)?;
            let out = if matches!(e, Expr::IsNull(_)) {
                kernels::boolean::is_null(v.inner().as_ref())
            } else {
                kernels::boolean::is_not_null(v.inner().as_ref())
            }
            .map_err(ae)?;
            Ok(v.wrap(Arc::new(out)))
        }
        Expr::IsTrue(x) | Expr::IsFalse(x) | Expr::IsNotTrue(x) | Expr::IsNotFalse(x) => {
            let v = to_bool(&eval(x, b, cx)?)?;
            let m = rows_for(&[&v], n);
            let arr = v.to_array(m)?;
            let arr = arr.as_boolean();
            let want = matches!(e, Expr::IsTrue(_) | Expr::IsNotTrue(_));
            let neg = matches!(e, Expr::IsNotTrue(_) | Expr::IsNotFalse(_));
            let out = BooleanArray::from_iter(
                (0..arr.len()).map(|i| Some((arr.is_valid(i) && arr.value(i) == want) != neg)),
            );
            Ok(v.wrap(Arc::new(out)))
        }
        Expr::IsDistinctFrom(a, c) | Expr::IsNotDistinctFrom(a, c) => {
            let (l, r) = coerce_pair(&eval(a, b, cx)?, &eval(c, b, cx)?, !cx.ch())?;
            let (l, r) = if l.str_kind() == StrKind::Bpchar && is_str(l.dt()) {
                (
                    l.wrap_with_kind(trim_bpchar_array(l.inner())?, StrKind::Bpchar),
                    r.wrap_with_kind(trim_bpchar_array(r.inner())?, StrKind::Bpchar),
                )
            } else if matches!(l.dt(), DataType::Float64 | DataType::Float32) {
                (
                    l.wrap(canonicalize_float_array(l.inner())?),
                    r.wrap(canonicalize_float_array(r.inner())?),
                )
            } else {
                (l, r)
            };
            let distinct = matches!(e, Expr::IsDistinctFrom(_, _));
            datum_op(&l, &r, |x, y| {
                if distinct {
                    cmp::distinct(x, y)
                } else {
                    cmp::not_distinct(x, y)
                }
                .map(|v| Arc::new(v) as ArrayRef)
            })
        }
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let v = eval(expr, b, cx)?;
            let lo = binop(&v, &BinaryOperator::GtEq, &eval(low, b, cx)?, n, cx)?;
            let hi = binop(&v, &BinaryOperator::LtEq, &eval(high, b, cx)?, n, cx)?;
            let both = binop(&lo, &BinaryOperator::And, &hi, n, cx)?;
            if *negated {
                not_cv(&both, n)
            } else {
                Ok(both)
            }
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let v = eval(expr, b, cx)?;
            let out = if list.is_empty() {
                CV::Scalar(Arc::new(BooleanArray::from(vec![false])), StrKind::Text)
            } else if list.len() == 1 {
                let items: Vec<CV> = list.iter().map(|x| eval(x, b, cx)).collect::<R<_>>()?;
                in_list_or(&v, &items, n, cx)?
            } else {
                let items: Vec<CV> = list.iter().map(|x| eval(x, b, cx)).collect::<R<_>>()?;
                if items.iter().all(|i| i.is_scalar()) {
                    let mut t = items[0].dt().clone();
                    for i in &items[1..] {
                        t = common_type(&t, i.dt()).ok_or("incompatible IN list types")?;
                    }
                    if let Some(ct) = common_type(&t, v.dt()) {
                        t = ct;
                    }
                    if is_str(&t) {
                        let list_sk = resolve_in_list_str_kind(&v, &items);
                        let v_cast = cast_to_str_kind(&v, list_sk, !cx.ch())?;
                        let cast_items: Vec<CV> = items
                            .iter()
                            .map(|i| cast_to_str_kind(i, list_sk, !cx.ch()))
                            .collect::<R<_>>()?;
                        if list.len() > 8 {
                            let arrays: Vec<ArrayRef> =
                                cast_items.iter().map(|i| i.inner().clone()).collect();
                            let refs: Vec<&dyn Array> = arrays.iter().map(|a| a.as_ref()).collect();
                            let all = kernels::concat::concat(&refs).map_err(ae)?;
                            probe_set(&v_cast, &InSet::from_array_with_kind(&all, list_sk)?, n)?
                        } else {
                            in_list_or(&v_cast, &cast_items, n, cx)?
                        }
                    } else if list.len() > 8 {
                        if !cx.ch() {
                            if (is_str(v.dt())
                                && v.str_kind() != StrKind::UnknownLit
                                && *v.dt() != t)
                                || items.iter().any(|i| {
                                    is_str(i.dt())
                                        && i.str_kind() != StrKind::UnknownLit
                                        && *i.dt() != t
                                })
                            {
                                return Err(format!(
                                    "incompatible IN list types for {}",
                                    type_name(&t)
                                ));
                            }
                        }
                        let arrays: Vec<ArrayRef> = items
                            .iter()
                            .map(|i| cast_arr_mode(i.inner(), &t, !cx.ch()))
                            .collect::<R<_>>()?;
                        let refs: Vec<&dyn Array> = arrays.iter().map(|a| a.as_ref()).collect();
                        let all = kernels::concat::concat(&refs).map_err(ae)?;
                        probe_set(&v, &InSet::from_array(&all)?, n)?
                    } else {
                        in_list_or(&v, &items, n, cx)?
                    }
                } else {
                    in_list_or(&v, &items, n, cx)?
                }
            };
            if *negated {
                not_cv(&out, n)
            } else {
                Ok(out)
            }
        }
        Expr::InSubquery {
            expr,
            subquery,
            negated,
        } => {
            let v = eval(expr, b, cx)?;
            let key = (true, (**subquery).clone());
            let Some(SubqVal::Set(set)) = cx.subq.get(&key) else {
                return Err("IN subquery was not pre-computed".into());
            };
            let out = probe_set(&v, set, n)?;
            if *negated {
                not_cv(&out, n)
            } else {
                Ok(out)
            }
        }
        Expr::Subquery(q) => {
            let key = (false, (**q).clone());
            match cx.subq.get(&key) {
                Some(SubqVal::Scalar(a, sk)) => Ok(CV::Scalar(a.clone(), *sk)),
                _ => Err("scalar subquery was not pre-computed".into()),
            }
        }
        Expr::Like {
            negated,
            expr,
            pattern,
            escape_char,
            any,
        }
        | Expr::ILike {
            negated,
            expr,
            pattern,
            escape_char,
            any,
        } => {
            if *any {
                return Err("LIKE ANY is not supported".into());
            }
            if let Some(esc) = escape_char {
                let s = esc.value.clone().into_string().unwrap_or_default();
                if s != "\\" {
                    return Err("only the default '\\' LIKE escape character is supported".into());
                }
            }
            let pat = eval(pattern, b, cx)?;
            if escape_char.is_none()
                && !cx.ch()
                && scalar_str(&pat).is_some_and(|s| s.contains('\\'))
            {
                return Err(
                    "escaped LIKE patterns without ESCAPE clause are unsupported in postgres dialect"
                        .into(),
                );
            }
            let ci = matches!(e, Expr::ILike { .. });
            like_cv(&eval(expr, b, cx)?, &pat, ci, *negated, n)
        }
        Expr::RLike {
            negated,
            expr,
            pattern,
            ..
        } => {
            let out = regex_match(&eval(expr, b, cx)?, &eval(pattern, b, cx)?, false, n)?;
            if *negated {
                not_cv(&out, n)
            } else {
                Ok(out)
            }
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            let op = match operand {
                Some(o) => Some(eval(o, b, cx)?),
                None => None,
            };
            let mut conds = Vec::with_capacity(conditions.len());
            let mut results = Vec::with_capacity(conditions.len() + 1);
            for c in conditions {
                let cv = eval(&c.condition, b, cx)?;
                let cv = match &op {
                    Some(o) => binop(o, &BinaryOperator::Eq, &cv, n, cx)?,
                    None => cv,
                };
                conds.push(cv);
                results.push(eval(&c.result, b, cx)?);
            }
            let els = match else_result {
                Some(x) => eval(x, b, cx)?,
                None => CV::Scalar(Arc::new(NullArray::new(1)), StrKind::UnknownLit),
            };
            case_select(&conds, &results, els, n)
        }
        Expr::Cast {
            expr, data_type, ..
        } => {
            let v = eval(expr, b, cx)?;
            if let Some(spec) = parse_str_cast_ast(data_type)? {
                let out = apply_str_cast(v.inner(), v.str_kind(), spec.kind, spec.width)?;
                return Ok(v.wrap_with_kind(out, spec.kind));
            }
            let dt = sql_type_to_arrow(&data_type.to_string(), cx)?;
            cast_cv_mode(&v, &dt, !cx.ch())
        }
        Expr::Extract { field, expr, .. } => {
            let v = eval(expr, b, cx)?;
            let f = field.to_string().to_ascii_lowercase();
            extract_part(&v, &f, n, cx)
        }
        Expr::Ceil { expr, .. } | Expr::Floor { expr, .. } => {
            let v = eval(expr, b, cx)?;
            if is_int(v.dt()) || is_uint(v.dt()) {
                return Ok(v);
            }
            let m = rows_for(&[&v], n);
            let a = f64_of(&v, m)?;
            let up = matches!(e, Expr::Ceil { .. });
            Ok(v.wrap(map_f64(&a, |x| if up { x.ceil() } else { x.floor() })))
        }
        Expr::Position { expr, r#in } => {
            let needle = eval(expr, b, cx)?;
            let hay = eval(r#in, b, cx)?;
            string_position(&hay, &needle, false, true, n)
        }
        Expr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            let s = eval(expr, b, cx)?;
            let from = match substring_from {
                Some(x) => eval(x, b, cx)?,
                None => CV::Scalar(Arc::new(Int64Array::from(vec![1i64])), StrKind::Text),
            };
            let len = match substring_for {
                Some(x) => Some(eval(x, b, cx)?),
                None => None,
            };
            substring(&s, &from, len.as_ref(), n)
        }
        Expr::Trim {
            expr,
            trim_where,
            trim_what,
            ..
        } => {
            let s = eval(expr, b, cx)?;
            let what = match trim_what {
                Some(w) => {
                    Some(scalar_str(&eval(w, b, cx)?).ok_or("TRIM characters must be a constant")?)
                }
                None => None,
            };
            let side = match trim_where {
                Some(TrimWhereField::Leading) => 1,
                Some(TrimWhereField::Trailing) => 2,
                _ => 0,
            };
            trim(&s, side, what.as_deref(), n)
        }
        Expr::Function(f) => call_function(f, b, cx),
        Expr::Interval(_) => Err("INTERVAL is only supported in date/time arithmetic".into()),
        other => Err(format!("unsupported expression: {other}")),
    }
}

fn literal(v: &Value) -> R<CV> {
    let mut sk = StrKind::Text;
    let a: ArrayRef = match v {
        Value::Number(s, _) => {
            if let Ok(i) = s.parse::<i64>() {
                Arc::new(Int64Array::from(vec![i]))
            } else if let Ok(u) = s.parse::<u64>() {
                Arc::new(UInt64Array::from(vec![u]))
            } else {
                let f = s
                    .parse::<f64>()
                    .map_err(|_| format!("invalid numeric literal {s}"))?;
                Arc::new(Float64Array::from(vec![f]))
            }
        }
        Value::Boolean(b) => Arc::new(BooleanArray::from(vec![*b])),
        Value::Null => {
            sk = StrKind::UnknownLit;
            Arc::new(NullArray::new(1))
        }
        other => match other.clone().into_string() {
            Some(s) => {
                sk = StrKind::UnknownLit;
                Arc::new(StringArray::from(vec![s]))
            }
            None => return Err(format!("unsupported literal {other}")),
        },
    };
    Ok(CV::Scalar(a, sk))
}

fn not_cv(v: &CV, n: usize) -> R<CV> {
    let bv = to_bool(v)?;
    let m = rows_for(&[&bv], n);
    let arr = bv.to_array(m)?;
    Ok(bv.wrap(Arc::new(
        kernels::boolean::not(arr.as_boolean()).map_err(ae)?,
    )))
}

fn in_list_or(v: &CV, items: &[CV], n: usize, cx: &Ctx) -> R<CV> {
    let mut acc: Option<CV> = None;
    for it in items {
        let c = binop(v, &BinaryOperator::Eq, it, n, cx)?;
        acc = Some(match acc {
            None => c,
            Some(a) => binop(&a, &BinaryOperator::Or, &c, n, cx)?,
        });
    }
    Ok(acc.unwrap())
}

fn probe_set(v: &CV, set: &InSet, n: usize) -> R<CV> {
    let m = rows_for(&[v], n);
    let arr = cast_arr(&v.to_array(m)?, &set.dt)?;
    let (probe_arr, probe_keys) = if is_str(&set.dt) {
        let eff = if is_str(v.dt()) {
            common_str_kind(v.str_kind(), set.str_kind)
        } else {
            set.str_kind
        };
        let pa = if eff == StrKind::Bpchar || v.str_kind() == StrKind::Bpchar {
            trim_bpchar_array(&arr)?
        } else {
            arr.clone()
        };
        let pk = if eff == StrKind::Bpchar || set.str_kind == StrKind::Bpchar {
            set.trimmed_keys.as_ref().unwrap_or(&set.keys)
        } else {
            &set.keys
        };
        (pa, pk)
    } else {
        (canonicalize_float_array(&arr)?, &set.keys)
    };
    let conv = RowConverter::new(vec![SortField::new(set.dt.clone())]).map_err(ae)?;
    let rows = conv.convert_columns(&[probe_arr]).map_err(ae)?;
    let mut out = BooleanBuilder::with_capacity(arr.len());
    for i in 0..arr.len() {
        if arr.is_null(i) {
            out.append_null();
        } else if probe_keys.contains(rows.row(i).as_ref()) {
            out.append_value(true);
        } else if set.has_null {
            out.append_null();
        } else {
            out.append_value(false);
        }
    }
    Ok(v.wrap(Arc::new(out.finish())))
}

pub(crate) fn binop(l: &CV, op: &BinaryOperator, r: &CV, n: usize, cx: &Ctx) -> R<CV> {
    use BinaryOperator as B;
    match op {
        B::And | B::Or => {
            let (lb, rb) = (to_bool(l)?, to_bool(r)?);
            let m = rows_for(&[&lb, &rb], n);
            let (la, ra) = (lb.to_array(m)?, rb.to_array(m)?);
            let out = if *op == B::And {
                kernels::boolean::and_kleene(la.as_boolean(), ra.as_boolean())
            } else {
                kernels::boolean::or_kleene(la.as_boolean(), ra.as_boolean())
            }
            .map_err(ae)?;
            Ok(wrap_out(&[&lb, &rb], Arc::new(out)))
        }
        B::Eq | B::NotEq | B::Lt | B::LtEq | B::Gt | B::GtEq | B::Spaceship => {
            let (l, r) = coerce_pair(l, r, !cx.ch())?;
            if *l.dt() == DataType::Null {
                return Ok(CV::Scalar(
                    Arc::new(BooleanArray::from(vec![None::<bool>])),
                    StrKind::Text,
                ));
            }
            let (l, r) = if l.str_kind() == StrKind::Bpchar && is_str(l.dt()) {
                (
                    l.wrap_with_kind(trim_bpchar_array(l.inner())?, StrKind::Bpchar),
                    r.wrap_with_kind(trim_bpchar_array(r.inner())?, StrKind::Bpchar),
                )
            } else if matches!(l.dt(), DataType::Float64 | DataType::Float32) {
                (
                    l.wrap(canonicalize_float_array(l.inner())?),
                    r.wrap(canonicalize_float_array(r.inner())?),
                )
            } else {
                (l, r)
            };
            datum_op(&l, &r, |a, b| {
                match op {
                    B::Eq => cmp::eq(a, b),
                    B::NotEq => cmp::neq(a, b),
                    B::Lt => cmp::lt(a, b),
                    B::LtEq => cmp::lt_eq(a, b),
                    B::Gt => cmp::gt(a, b),
                    B::GtEq => cmp::gt_eq(a, b),
                    _ => cmp::not_distinct(a, b),
                }
                .map(|x| Arc::new(x) as ArrayRef)
            })
        }
        B::Plus | B::Minus | B::Multiply | B::Divide | B::Modulo => arith(l, op, r, n, cx),
        B::DuckIntegerDivide | B::MyIntegerDivide => int_div(l, r, n, false, !cx.ch()),
        B::StringConcat => concat_cvs(&[l.clone(), r.clone()], n, true, false),
        B::PGRegexMatch | B::PGRegexIMatch | B::PGRegexNotMatch | B::PGRegexNotIMatch => {
            let ci = matches!(op, B::PGRegexIMatch | B::PGRegexNotIMatch);
            let out = regex_match(l, r, ci, n)?;
            if matches!(op, B::PGRegexNotMatch | B::PGRegexNotIMatch) {
                not_cv(&out, n)
            } else {
                Ok(out)
            }
        }
        B::PGLikeMatch | B::PGILikeMatch | B::PGNotLikeMatch | B::PGNotILikeMatch => {
            let ci = matches!(op, B::PGILikeMatch | B::PGNotILikeMatch);
            let neg = matches!(op, B::PGNotLikeMatch | B::PGNotILikeMatch);
            like_cv(l, r, ci, neg, n)
        }
        B::BitwiseAnd | B::BitwiseOr | B::BitwiseXor => {
            let m = rows_for(&[l, r], n);
            let (a, c) = (i64_of(l, m)?, i64_of(r, m)?);
            let out: Int64Array = kernels::arity::binary(&a, &c, |x, y| match op {
                B::BitwiseAnd => x & y,
                B::BitwiseOr => x | y,
                _ => x ^ y,
            })
            .map_err(ae)?;
            Ok(wrap_out(&[l, r], Arc::new(out)))
        }
        other => Err(format!("unsupported operator {other}")),
    }
}

fn arith(l: &CV, op: &BinaryOperator, r: &CV, n: usize, cx: &Ctx) -> R<CV> {
    use BinaryOperator as B;
    let (ldt, rdt) = (l.dt().clone(), r.dt().clone());
    if ldt == DataType::Null || rdt == DataType::Null {
        return Ok(CV::Scalar(Arc::new(NullArray::new(1)), StrKind::UnknownLit));
    }
    if is_temporal(&ldt) || is_temporal(&rdt) {
        return temporal_arith(l, op, r, n);
    }
    if !is_numeric(&ldt) || !is_numeric(&rdt) {
        return Err(format!(
            "cannot apply operator {op} to {} and {}",
            type_name(&ldt),
            type_name(&rdt)
        ));
    }
    let float_div = *op == B::Divide && (cx.ch() || is_float(&ldt) || is_float(&rdt));
    let target = if float_div || is_float(&ldt) || is_float(&rdt) {
        DataType::Float64
    } else if is_uint(&ldt) && is_uint(&rdt) && !matches!(op, B::Minus) {
        DataType::UInt64
    } else {
        DataType::Int64
    };
    let (l, r) = (cast_cv(l, &target)?, cast_cv(r, &target)?);
    let res = datum_op(&l, &r, |a, b| match op {
        B::Plus => {
            if cx.ch() {
                numeric::add_wrapping(a, b)
            } else {
                numeric::add(a, b)
            }
        }
        B::Minus => {
            if cx.ch() {
                numeric::sub_wrapping(a, b)
            } else {
                numeric::sub(a, b)
            }
        }
        B::Multiply => {
            if cx.ch() {
                numeric::mul_wrapping(a, b)
            } else {
                numeric::mul(a, b)
            }
        }
        B::Divide => numeric::div(a, b),
        _ => numeric::rem(a, b),
    });
    res.map_err(|e| {
        if e.contains("Divide by zero") || e.contains("divide by zero") {
            "division by zero".to_string()
        } else if !cx.ch() && (e.contains("Overflow") || e.contains("overflow")) {
            "bigint out of range".to_string()
        } else {
            e
        }
    })
}

fn int_div(l: &CV, r: &CV, n: usize, or_zero: bool, checked: bool) -> R<CV> {
    let m = rows_for(&[l, r], n);
    let (a, c) = (f64_or_i64(l, m)?, f64_or_i64(r, m)?);
    let mut out = Vec::with_capacity(m);
    for i in 0..m {
        match (a[i], c[i]) {
            (Some(x), Some(y)) => {
                if y == 0 {
                    if or_zero {
                        out.push(Some(0));
                    } else {
                        return Err("division by zero".into());
                    }
                } else if checked {
                    out.push(Some(
                        x.checked_div(y)
                            .ok_or_else(|| "bigint out of range".to_string())?,
                    ));
                } else {
                    out.push(Some(x.wrapping_div(y)));
                }
            }
            _ => out.push(None),
        }
    }
    Ok(wrap_out(&[l, r], Arc::new(Int64Array::from(out))))
}

fn f64_or_i64(v: &CV, n: usize) -> R<Vec<Option<i64>>> {
    if is_float(v.dt()) {
        Ok(f64_of(v, n)?
            .iter()
            .map(|x| x.map(|f| f.trunc() as i64))
            .collect())
    } else {
        Ok(i64_of(v, n)?.iter().collect())
    }
}

fn temporal_arith(l: &CV, op: &BinaryOperator, r: &CV, n: usize) -> R<CV> {
    use BinaryOperator as B;
    let m = rows_for(&[l, r], n);
    let (ldt, rdt) = (l.dt().clone(), r.dt().clone());
    let out: ArrayRef = match (&ldt, &rdt, op) {
        (a, b, B::Minus) if is_temporal(a) && is_temporal(b) => {
            if *a == DataType::Date32 && *b == DataType::Date32 {
                let (x, y) = (
                    days_of_array(&l.to_array(m)?)?,
                    days_of_array(&r.to_array(m)?)?,
                );
                Arc::new(
                    kernels::arity::binary::<_, _, _, Int64Type>(&x, &y, |p, q| p - q)
                        .map_err(ae)?,
                )
            } else {
                let (x, y) = (us_of_array(&l.to_array(m)?)?, us_of_array(&r.to_array(m)?)?);
                Arc::new(
                    kernels::arity::binary::<_, _, _, Int64Type>(&x, &y, |p, q| {
                        time::floor_div(p - q, US_PER_SEC)
                    })
                    .map_err(ae)?,
                )
            }
        }
        (t, k, B::Plus | B::Minus) | (k, t, B::Plus)
            if is_temporal(t) && (is_numeric(k) || is_str(k)) =>
        {
            let (tv, kv) = if is_temporal(&ldt) { (l, r) } else { (r, l) };
            let sign = if *op == B::Minus { -1 } else { 1 };
            let k = f64_or_i64(kv, m)?;
            let tarr = tv.to_array(m)?;
            if *t == DataType::Date32 {
                let d = days_of_array(&tarr)?;
                let vals: Int64Array = d
                    .iter()
                    .zip(k.iter())
                    .map(|(d, k)| match (d, k) {
                        (Some(d), Some(k)) => Some(d + sign * k),
                        _ => None,
                    })
                    .collect();
                mk_date(vals)
            } else {
                let us = us_of_array(&tarr)?;
                let vals: Int64Array = us
                    .iter()
                    .zip(k.iter())
                    .map(|(u, k)| match (u, k) {
                        (Some(u), Some(k)) => Some(u + sign * k * US_PER_SEC),
                        _ => None,
                    })
                    .collect();
                mk_ts(vals)
            }
        }
        _ => {
            return Err(format!(
                "cannot apply operator {op} to {} and {}",
                type_name(&ldt),
                type_name(&rdt)
            ))
        }
    };
    Ok(wrap_out(&[l, r], out))
}

fn parse_interval_unit(s: &str) -> Option<Unit> {
    if let Some(u) = Unit::parse(s) {
        return Some(u);
    }
    let clean = s.trim().trim_matches('\'').to_ascii_lowercase();
    Some(match clean.trim_end_matches('s') {
        "mon" => Unit::Month,
        "yr" => Unit::Year,
        "hr" => Unit::Hour,
        "msec" => Unit::Millisecond,
        "usec" => Unit::Microsecond,
        _ => return None,
    })
}

fn parse_interval_hms_us(tok: &str) -> Option<i64> {
    let (sign, rest) = if let Some(r) = tok.strip_prefix('-') {
        (-1i64, r)
    } else if let Some(r) = tok.strip_prefix('+') {
        (1i64, r)
    } else {
        (1i64, tok)
    };
    let parts: Vec<&str> = rest.split(':').collect();
    if parts.len() != 2 && parts.len() != 3 {
        return None;
    }
    if parts[0].is_empty()
        || !parts[0].bytes().all(|b| b.is_ascii_digit())
        || parts[1].is_empty()
        || !parts[1].bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let hh: i64 = parts[0].parse().ok()?;
    let mm: i64 = parts[1].parse().ok()?;
    if mm >= 60 {
        return None;
    }
    let (ss, frac_us) = if parts.len() == 3 {
        let (sec_str, frac_str) = match parts[2].split_once('.') {
            Some((a, b)) => (a, Some(b)),
            None => (parts[2], None),
        };
        if sec_str.is_empty() || !sec_str.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let ss: i64 = sec_str.parse().ok()?;
        if ss >= 60 {
            return None;
        }
        let mut us = 0i64;
        if let Some(f) = frac_str {
            if f.is_empty() || !f.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            let fb = f.as_bytes();
            for i in 0..6 {
                let d = if i < fb.len() {
                    (fb[i] - b'0') as i64
                } else {
                    0
                };
                us = us * 10 + d;
            }
            if fb.len() > 6 && fb[6] >= b'5' {
                us += 1;
            }
        }
        (ss, us)
    } else {
        (0, 0)
    };
    let mag = hh
        .checked_mul(time::US_PER_HOUR)?
        .checked_add(mm.checked_mul(time::US_PER_MIN)?)?
        .checked_add(ss.checked_mul(US_PER_SEC)?)?
        .checked_add(frac_us)?;
    sign.checked_mul(mag)
}

fn add_interval_unit(total_months: &mut i64, total_us: &mut i64, qty: f64, unit: Unit) -> R<()> {
    if !qty.is_finite() {
        return Err("INTERVAL out of range".into());
    }
    match unit.months() {
        Some(mo) => {
            let mf = qty * (mo as f64);
            let whole = mf.trunc();
            if !whole.is_finite() || whole.abs() >= (i64::MAX as f64) / 2.0 {
                return Err("INTERVAL out of range".into());
            }
            let m = whole as i64;
            *total_months = total_months.checked_add(m).ok_or("INTERVAL out of range")?;
            let rem_frac = mf - whole;
            if rem_frac != 0.0 {
                let extra_us = (rem_frac * 30.0 * (US_PER_DAY as f64)).round();
                if !extra_us.is_finite() || extra_us.abs() >= (i64::MAX as f64) / 2.0 {
                    return Err("INTERVAL out of range".into());
                }
                *total_us = total_us
                    .checked_add(extra_us as i64)
                    .ok_or("INTERVAL out of range")?;
            }
        }
        None => {
            let uf = qty * (unit.fixed_us().unwrap() as f64);
            if !uf.is_finite() || uf.abs() >= (i64::MAX as f64) / 2.0 {
                return Err("INTERVAL out of range".into());
            }
            *total_us = total_us
                .checked_add(uf.round() as i64)
                .ok_or("INTERVAL out of range")?;
        }
    }
    Ok(())
}

/// `(months, microseconds)` represented by an `INTERVAL` literal.
pub(crate) fn interval_parts(iv: &Interval, cx: &Ctx) -> R<(i64, i64)> {
    let empty = RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::empty()));
    let v = eval(&iv.value, &empty, cx)?;
    let mut total_months = 0i64;
    let mut total_us = 0i64;
    match (&iv.leading_field, scalar_str(&v)) {
        (Some(f), Some(s)) => {
            let q = s
                .trim()
                .parse::<f64>()
                .map_err(|_| format!("invalid INTERVAL '{s}'"))?;
            let unit_txt = f.to_string();
            let unit = parse_interval_unit(&unit_txt)
                .ok_or_else(|| format!("unsupported INTERVAL unit {unit_txt}"))?;
            add_interval_unit(&mut total_months, &mut total_us, q, unit)?;
        }
        (Some(f), None) => {
            let q = f64_of(&v, 1)?
                .iter()
                .next()
                .flatten()
                .ok_or("invalid INTERVAL")?;
            let unit_txt = f.to_string();
            let unit = parse_interval_unit(&unit_txt)
                .ok_or_else(|| format!("unsupported INTERVAL unit {unit_txt}"))?;
            add_interval_unit(&mut total_months, &mut total_us, q, unit)?;
        }
        (None, Some(s)) => {
            let tokens: Vec<&str> = s.split_whitespace().collect();
            if tokens.is_empty() {
                return Err(format!("invalid INTERVAL '{s}'"));
            }
            if tokens.len() == 1 {
                if tokens[0].contains(':') {
                    total_us = parse_interval_hms_us(tokens[0])
                        .ok_or_else(|| format!("invalid INTERVAL '{s}'"))?;
                } else {
                    let q = tokens[0]
                        .parse::<f64>()
                        .map_err(|_| format!("invalid INTERVAL '{s}'"))?;
                    add_interval_unit(&mut total_months, &mut total_us, q, Unit::Second)?;
                }
            } else {
                let mut i = 0usize;
                while i < tokens.len() {
                    if tokens[i].contains(':') {
                        let u = parse_interval_hms_us(tokens[i])
                            .ok_or_else(|| format!("invalid INTERVAL '{s}'"))?;
                        total_us = total_us.checked_add(u).ok_or("INTERVAL out of range")?;
                        i += 1;
                    } else {
                        let q = tokens[i]
                            .parse::<f64>()
                            .map_err(|_| format!("invalid INTERVAL '{s}'"))?;
                        let unit_raw = tokens
                            .get(i + 1)
                            .ok_or_else(|| format!("invalid INTERVAL '{s}'"))?;
                        let unit_clean = unit_raw.strip_suffix(',').unwrap_or(unit_raw);
                        let unit = parse_interval_unit(unit_clean)
                            .ok_or_else(|| format!("unsupported INTERVAL unit {unit_clean}"))?;
                        add_interval_unit(&mut total_months, &mut total_us, q, unit)?;
                        i += 2;
                    }
                }
            }
        }
        (None, None) => return Err("INTERVAL requires a unit".into()),
    }
    Ok((total_months, total_us))
}

fn apply_interval(v: &CV, iv: &Interval, sign: i64, n: usize, cx: &Ctx) -> R<CV> {
    let (months, us) = interval_parts(iv, cx)?;
    let (months, us) = (months * sign, us * sign);
    let m = rows_for(&[v], n);
    let arr = v.to_array(m)?;
    let out = if *arr.data_type() == DataType::Date32 && us % US_PER_DAY == 0 {
        let d = days_of_array(&arr)?;
        mk_date(d.unary(|d| time::add_months_days(d, months) + us / US_PER_DAY))
    } else if is_temporal(arr.data_type()) || is_str(arr.data_type()) {
        let t = us_of_array(&arr)?;
        mk_ts(t.unary(|t| time::add_months_us(t, months) + us))
    } else {
        return Err(format!(
            "cannot add INTERVAL to {}",
            type_name(arr.data_type())
        ));
    };
    Ok(v.wrap(out))
}

fn like_cv(v: &CV, p: &CV, ci: bool, negated: bool, n: usize) -> R<CV> {
    let v = if *v.dt() == DataType::Utf8 {
        v.clone()
    } else {
        cast_cv(v, &DataType::Utf8)?
    };
    let p = cast_to_str_kind(p, StrKind::Text, false)?;
    let _ = n;
    use kernels::comparison as c;
    datum_op(&v, &p, |a, b| {
        match (ci, negated) {
            (false, false) => c::like(a, b),
            (true, false) => c::ilike(a, b),
            (false, true) => c::nlike(a, b),
            (true, true) => c::nilike(a, b),
        }
        .map(|x| Arc::new(x) as ArrayRef)
    })
}

fn compile_regex(pat: &str, ci: bool) -> R<regex::Regex> {
    regex::RegexBuilder::new(pat)
        .case_insensitive(ci)
        .build()
        .map_err(|e| format!("invalid regular expression '{pat}': {e}"))
}

fn regex_match(v: &CV, p: &CV, ci: bool, n: usize) -> R<CV> {
    let m = rows_for(&[v, p], n);
    let s = str_of(v, m)?;
    if let Some(pat) = scalar_str(p) {
        let re = compile_regex(&pat, ci)?;
        return Ok(wrap_out(&[v, p], map_str_bool(&s, |x| re.is_match(x))));
    }
    let pats = str_of(p, m)?;
    let mut out = BooleanBuilder::with_capacity(m);
    for i in 0..m {
        if s.is_null(i) || pats.is_null(i) {
            out.append_null();
        } else {
            out.append_value(compile_regex(pats.value(i), ci)?.is_match(s.value(i)));
        }
    }
    Ok(wrap_out(&[v, p], Arc::new(out.finish())))
}

fn case_select(conds: &[CV], results: &[CV], els: CV, n: usize) -> R<CV> {
    let mut t = els.dt().clone();
    for r in results {
        t = common_type(&t, r.dt()).ok_or_else(|| {
            format!(
                "CASE/if branches have incompatible types {} and {}",
                type_name(&t),
                type_name(r.dt())
            )
        })?;
    }
    if t == DataType::Null {
        return Ok(CV::Scalar(Arc::new(NullArray::new(1)), StrKind::UnknownLit));
    }
    let all: Vec<&CV> = conds.iter().chain(results.iter()).chain([&els]).collect();
    let m = rows_for(&all, n);
    if is_str(&t) {
        let mut out_sk: Option<StrKind> = is_str(els.dt()).then_some(els.str_kind());
        for r in results {
            if is_str(r.dt()) {
                out_sk = Some(match out_sk {
                    None => r.str_kind(),
                    Some(k) => common_str_kind(k, r.str_kind()),
                });
            }
        }
        let sk = out_sk.unwrap_or(StrKind::UnknownLit);
        let mut acc = apply_str_cast(&els.to_array(m)?, els.str_kind(), sk, None)?;
        for (c, r) in conds.iter().zip(results).rev() {
            let mask = bool_mask(c, m)?;
            let rv = apply_str_cast(&r.to_array(m)?, r.str_kind(), sk, None)?;
            acc = kernels::zip::zip(&mask, &rv, &acc).map_err(ae)?;
        }
        return Ok(wrap_out_kind(&all, acc, sk));
    }
    let mut acc = cast_arr(&els.to_array(m)?, &t)?;
    for (c, r) in conds.iter().zip(results).rev() {
        let mask = bool_mask(c, m)?;
        let rv = cast_arr(&r.to_array(m)?, &t)?;
        acc = kernels::zip::zip(&mask, &rv, &acc).map_err(ae)?;
    }
    Ok(wrap_out(&all, acc))
}

/// Map a SQL / ClickHouse type name to an Arrow type.
pub(crate) fn sql_type_to_arrow(name: &str, cx: &Ctx) -> R<DataType> {
    let trimmed = name.trim();
    if let Some(inner) = strip_ch_type_wrapper(trimmed) {
        return sql_type_to_arrow(inner, cx);
    }
    let unquoted = unquote_pg_typname_str(trimmed);
    let s = unquoted.to_ascii_lowercase();
    let base = s.split('(').next().unwrap_or("").trim();
    Ok(match base {
        "bool" | "boolean" => DataType::Boolean,
        "int8" if cx.ch() => DataType::Int8,
        "tinyint" => DataType::Int8,
        "int16" | "smallint" | "int2" => DataType::Int16,
        "int32" | "int" | "integer" | "int4" | "mediumint" => DataType::Int32,
        "int64" | "bigint" | "int8" | "long" => DataType::Int64,
        "uint8" => DataType::UInt8,
        "uint16" => DataType::UInt16,
        "uint32" => DataType::UInt32,
        "uint64" => DataType::UInt64,
        "float32" | "real" | "float4" => DataType::Float32,
        "float" => {
            if let Some((_, rest)) = s.split_once('(') {
                let p = rest
                    .trim()
                    .strip_suffix(')')
                    .map(str::trim)
                    .and_then(|num| num.parse::<u64>().ok())
                    .ok_or_else(|| format!("unsupported type {name}"))?;
                match p {
                    1..=24 => DataType::Float32,
                    25..=53 => DataType::Float64,
                    _ => return Err(format!("unsupported type {name}")),
                }
            } else {
                DataType::Float64
            }
        }
        "float64" | "double" | "double precision" | "float8" | "numeric" | "decimal" | "dec"
        | "decimal32" | "decimal64" | "decimal128" => DataType::Float64,
        "text" | "string" | "varchar" | "char" | "bpchar" | "character" | "character varying"
        | "char varying" | "fixedstring" | "nvarchar" | "uuid" => DataType::Utf8,
        "date" | "date32" => DataType::Date32,
        "datetime"
        | "datetime64"
        | "timestamp"
        | "timestamp without time zone"
        | "timestamptz"
        | "timestamp with time zone" => TS,
        _ => return Err(format!("unsupported type {name}")),
    })
}

fn extract_part(v: &CV, field: &str, n: usize, cx: &Ctx) -> R<CV> {
    let m = rows_for(&[v], n);
    let arr = v.to_array(m)?;
    let us = us_of_array(&arr)?;
    let f: Box<dyn Fn(i64) -> i64> = match field {
        "year" | "years" => Box::new(|u| time::civil_from_days(time::floor_div(u, US_PER_DAY)).0),
        "month" | "months" => {
            Box::new(|u| time::civil_from_days(time::floor_div(u, US_PER_DAY)).1 as i64)
        }
        "day" | "days" => {
            Box::new(|u| time::civil_from_days(time::floor_div(u, US_PER_DAY)).2 as i64)
        }
        "hour" | "hours" => Box::new(|u| u.rem_euclid(US_PER_DAY) / time::US_PER_HOUR),
        "minute" | "minutes" => Box::new(|u| u.rem_euclid(time::US_PER_HOUR) / time::US_PER_MIN),
        "second" | "seconds" => Box::new(|u| u.rem_euclid(time::US_PER_MIN) / US_PER_SEC),
        "millisecond" | "milliseconds" => Box::new(|u| u.rem_euclid(time::US_PER_MIN) / 1000),
        "microsecond" | "microseconds" => Box::new(|u| u.rem_euclid(time::US_PER_MIN)),
        "quarter" => Box::new(|u| {
            (time::civil_from_days(time::floor_div(u, US_PER_DAY)).1 as i64 - 1) / 3 + 1
        }),
        "dow" | "dayofweek" => {
            if cx.ch() {
                Box::new(|u| time::iso_weekday(time::floor_div(u, US_PER_DAY)))
            } else {
                Box::new(|u| time::iso_weekday(time::floor_div(u, US_PER_DAY)) % 7)
            }
        }
        "isodow" => Box::new(|u| time::iso_weekday(time::floor_div(u, US_PER_DAY))),
        "doy" | "dayofyear" => Box::new(|u| time::day_of_year(time::floor_div(u, US_PER_DAY))),
        "epoch" => Box::new(|u| time::floor_div(u, US_PER_SEC)),
        "week" | "weeks" => Box::new(|u| iso_week(time::floor_div(u, US_PER_DAY))),
        other => return Err(format!("unsupported EXTRACT field {other}")),
    };
    Ok(v.wrap(Arc::new(us.unary::<_, Int64Type>(f))))
}

fn iso_week(days: i64) -> i64 {
    // ISO-8601 week number: week with the year's first Thursday is week 1.
    let thursday = days - time::iso_weekday(days) + 4;
    let (y, _, _) = time::civil_from_days(thursday);
    (thursday - time::days_from_civil(y, 1, 1)) / 7 + 1
}

#[derive(Clone, Copy)]
enum ToCharCase {
    Upper,
    Title,
    Lower,
}

impl ToCharCase {
    fn from_token(tok: &str) -> Self {
        let mut chars = tok.chars();
        let first = chars.next().unwrap_or('a');
        if first.is_ascii_lowercase() {
            Self::Lower
        } else if chars.any(|c| c.is_ascii_lowercase()) {
            Self::Title
        } else {
            Self::Upper
        }
    }

    fn apply(self, title: &str) -> String {
        match self {
            Self::Upper => title.to_ascii_uppercase(),
            Self::Title => title.to_string(),
            Self::Lower => title.to_ascii_lowercase(),
        }
    }
}

enum ToCharItem {
    Lit(String),
    Year4 { fm: bool },
    IsoYear4 { fm: bool },
    Year2 { fm: bool },
    MonthNum { fm: bool },
    MonthName { case: ToCharCase, fm: bool },
    MonthAbbr { case: ToCharCase },
    DayOfMonth { fm: bool },
    DayOfYear { fm: bool },
    DayOfWeek,
    IsoDayOfWeek,
    DayName { case: ToCharCase, fm: bool },
    DayAbbr { case: ToCharCase },
    Hour24 { fm: bool },
    Hour12 { fm: bool },
    Minute { fm: bool },
    Second { fm: bool },
    Millisecond { fm: bool },
    Microsecond { fm: bool },
    Meridiem { upper: bool, dots: bool },
    Quarter,
    IsoWeek { fm: bool },
    WeekOfYear { fm: bool },
    WeekOfMonth,
}

fn parse_to_char_format(fmt: &str) -> R<Vec<ToCharItem>> {
    const UNSUPPORTED_TOKS: &[&str] = &[
        "Y,YYY", "SSSSS", "B.C.", "A.D.", "IDDD", "SSSS", "IYY", "YYY", "TZH", "TZM", "FF1", "FF2",
        "FF3", "FF4", "FF5", "FF6", "IY", "RM", "CC", "BC", "AD", "TZ", "OF", "TH", "SP", "TM",
        "FX", "Y", "I", "J",
    ];
    let mut items = Vec::new();
    let mut fm = false;
    let mut i = 0usize;
    let bytes = fmt.as_bytes();
    while i < bytes.len() {
        let rest = &fmt[i..];
        if bytes[i] == b'"' {
            fm = false;
            i += 1;
            let mut lit = String::new();
            let mut closed = false;
            while i < bytes.len() {
                let ch = fmt[i..].chars().next().unwrap();
                i += ch.len_utf8();
                if ch == '"' {
                    closed = true;
                    break;
                }
                if ch == '\\' && i < bytes.len() {
                    let esc = fmt[i..].chars().next().unwrap();
                    i += esc.len_utf8();
                    lit.push(esc);
                } else {
                    lit.push(ch);
                }
            }
            if !closed {
                return Err("to_char() unterminated quoted literal in format string".into());
            }
            if !lit.is_empty() {
                items.push(ToCharItem::Lit(lit));
            }
            continue;
        }

        let match_kw = |kw: &str| -> Option<&str> {
            (rest.len() >= kw.len()
                && rest.as_bytes()[..kw.len()].eq_ignore_ascii_case(kw.as_bytes()))
            .then(|| &rest[..kw.len()])
        };

        if let Some(tok) = match_kw("FM") {
            let _ = tok;
            fm = true;
            i += 2;
            continue;
        }

        // Check longer unsupported tokens before shorter supported prefixes where applicable
        // (e.g., Y,YYY, SSSSS, IDDD, TZH, TZM, FF1..6, IYY, YYY), and check supported tokens
        // longest-first.
        if let Some(tok) = match_kw("Y,YYY")
            .or_else(|| match_kw("SSSSS"))
            .or_else(|| match_kw("B.C."))
            .or_else(|| match_kw("A.D."))
            .or_else(|| match_kw("IDDD"))
            .or_else(|| match_kw("SSSS"))
        {
            return Err(format!("to_char() unsupported format token '{tok}'"));
        }

        if let Some(tok) = match_kw("MONTH") {
            items.push(ToCharItem::MonthName {
                case: ToCharCase::from_token(tok),
                fm,
            });
            i += tok.len();
            fm = false;
            continue;
        }
        if match_kw("YYYY").is_some() {
            items.push(ToCharItem::Year4 { fm });
            i += 4;
            fm = false;
            continue;
        }
        if match_kw("IYYY").is_some() {
            items.push(ToCharItem::IsoYear4 { fm });
            i += 4;
            fm = false;
            continue;
        }
        if match_kw("HH24").is_some() {
            items.push(ToCharItem::Hour24 { fm });
            i += 4;
            fm = false;
            continue;
        }
        if match_kw("HH12").is_some() {
            items.push(ToCharItem::Hour12 { fm });
            i += 4;
            fm = false;
            continue;
        }
        if let Some(tok) = match_kw("A.M.").or_else(|| match_kw("P.M.")) {
            items.push(ToCharItem::Meridiem {
                upper: tok.starts_with(|c: char| c.is_ascii_uppercase()),
                dots: true,
            });
            i += 4;
            fm = false;
            continue;
        }
        if let Some(tok) = match_kw("IYY")
            .or_else(|| match_kw("YYY"))
            .or_else(|| match_kw("TZH"))
            .or_else(|| match_kw("TZM"))
            .or_else(|| match_kw("FF1"))
            .or_else(|| match_kw("FF2"))
            .or_else(|| match_kw("FF3"))
            .or_else(|| match_kw("FF4"))
            .or_else(|| match_kw("FF5"))
            .or_else(|| match_kw("FF6"))
        {
            return Err(format!("to_char() unsupported format token '{tok}'"));
        }
        if let Some(tok) = match_kw("MON") {
            items.push(ToCharItem::MonthAbbr {
                case: ToCharCase::from_token(tok),
            });
            i += 3;
            fm = false;
            continue;
        }
        if let Some(tok) = match_kw("DAY") {
            items.push(ToCharItem::DayName {
                case: ToCharCase::from_token(tok),
                fm,
            });
            i += 3;
            fm = false;
            continue;
        }
        if match_kw("DDD").is_some() {
            items.push(ToCharItem::DayOfYear { fm });
            i += 3;
            fm = false;
            continue;
        }

        let two_char_handled = if match_kw("YY").is_some() {
            Some((ToCharItem::Year2 { fm }, 2))
        } else if match_kw("MM").is_some() {
            Some((ToCharItem::MonthNum { fm }, 2))
        } else if match_kw("DD").is_some() {
            Some((ToCharItem::DayOfMonth { fm }, 2))
        } else if let Some(tok) = match_kw("DY") {
            Some((
                ToCharItem::DayAbbr {
                    case: ToCharCase::from_token(tok),
                },
                2,
            ))
        } else if match_kw("HH").is_some() {
            Some((ToCharItem::Hour12 { fm }, 2))
        } else if match_kw("MI").is_some() {
            Some((ToCharItem::Minute { fm }, 2))
        } else if match_kw("SS").is_some() {
            Some((ToCharItem::Second { fm }, 2))
        } else if match_kw("MS").is_some() {
            Some((ToCharItem::Millisecond { fm }, 2))
        } else if match_kw("US").is_some() {
            Some((ToCharItem::Microsecond { fm }, 2))
        } else if let Some(tok) = match_kw("AM").or_else(|| match_kw("PM")) {
            Some((
                ToCharItem::Meridiem {
                    upper: tok.starts_with(|c: char| c.is_ascii_uppercase()),
                    dots: false,
                },
                2,
            ))
        } else if match_kw("IW").is_some() {
            Some((ToCharItem::IsoWeek { fm }, 2))
        } else if match_kw("WW").is_some() {
            Some((ToCharItem::WeekOfYear { fm }, 2))
        } else if match_kw("ID").is_some() {
            Some((ToCharItem::IsoDayOfWeek, 2))
        } else {
            None
        };
        if let Some((item, len)) = two_char_handled {
            items.push(item);
            i += len;
            fm = false;
            continue;
        }

        if let Some(&unsup) = UNSUPPORTED_TOKS.iter().find(|&&kw| match_kw(kw).is_some()) {
            let tok = &rest[..unsup.len()];
            return Err(format!("to_char() unsupported format token '{tok}'"));
        }

        if match_kw("Q").is_some() {
            items.push(ToCharItem::Quarter);
            i += 1;
            fm = false;
            continue;
        }
        if match_kw("D").is_some() {
            items.push(ToCharItem::DayOfWeek);
            i += 1;
            fm = false;
            continue;
        }
        if match_kw("W").is_some() {
            items.push(ToCharItem::WeekOfMonth);
            i += 1;
            fm = false;
            continue;
        }

        let ch = rest.chars().next().unwrap();
        i += ch.len_utf8();
        fm = false;
        if let Some(ToCharItem::Lit(prev)) = items.last_mut() {
            prev.push(ch);
        } else {
            items.push(ToCharItem::Lit(ch.to_string()));
        }
    }
    Ok(items)
}

fn format_to_char(us: i64, items: &[ToCharItem]) -> String {
    const MONTH_NAMES: [&str; 12] = [
        "January",
        "February",
        "March",
        "April",
        "May",
        "June",
        "July",
        "August",
        "September",
        "October",
        "November",
        "December",
    ];
    const MONTH_ABBRS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    const DAY_NAMES: [&str; 7] = [
        "Monday",
        "Tuesday",
        "Wednesday",
        "Thursday",
        "Friday",
        "Saturday",
        "Sunday",
    ];
    const DAY_ABBRS: [&str; 7] = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];

    let days = time::floor_div(us, US_PER_DAY);
    let rem_us = us - days * US_PER_DAY;
    let (year, month, day) = time::civil_from_days(days);
    let iso_dow = time::iso_weekday(days); // 1=Mon..7=Sun
    let pg_dow = (iso_dow % 7) + 1; // 1=Sun..7=Sat
    let doy = time::day_of_year(days);
    let hour24 = rem_us / time::US_PER_HOUR;
    let minute = (rem_us % time::US_PER_HOUR) / time::US_PER_MIN;
    let second = (rem_us % time::US_PER_MIN) / US_PER_SEC;
    let ms = (rem_us % US_PER_SEC) / 1_000;
    let us_frac = rem_us % US_PER_SEC;

    let mut out = String::new();
    for item in items {
        match *item {
            ToCharItem::Lit(ref s) => out.push_str(s),
            ToCharItem::Year4 { fm } => {
                if fm {
                    out.push_str(&year.to_string());
                } else if year >= 0 {
                    out.push_str(&format!("{year:04}"));
                } else {
                    out.push_str(&format!("-{:04}", year.unsigned_abs()));
                }
            }
            ToCharItem::IsoYear4 { fm } => {
                let thursday = days - iso_dow + 4;
                let (iy, _, _) = time::civil_from_days(thursday);
                if fm {
                    out.push_str(&iy.to_string());
                } else if iy >= 0 {
                    out.push_str(&format!("{iy:04}"));
                } else {
                    out.push_str(&format!("-{:04}", iy.unsigned_abs()));
                }
            }
            ToCharItem::Year2 { fm } => {
                let yy = year.rem_euclid(100);
                if fm {
                    out.push_str(&yy.to_string());
                } else {
                    out.push_str(&format!("{yy:02}"));
                }
            }
            ToCharItem::MonthNum { fm } => {
                if fm {
                    out.push_str(&month.to_string());
                } else {
                    out.push_str(&format!("{month:02}"));
                }
            }
            ToCharItem::MonthName { case, fm } => {
                let mut s = case.apply(MONTH_NAMES[(month - 1) as usize]);
                if !fm && s.len() < 9 {
                    s.extend(std::iter::repeat(' ').take(9 - s.len()));
                }
                out.push_str(&s);
            }
            ToCharItem::MonthAbbr { case } => {
                out.push_str(&case.apply(MONTH_ABBRS[(month - 1) as usize]));
            }
            ToCharItem::DayOfMonth { fm } => {
                if fm {
                    out.push_str(&day.to_string());
                } else {
                    out.push_str(&format!("{day:02}"));
                }
            }
            ToCharItem::DayOfYear { fm } => {
                if fm {
                    out.push_str(&doy.to_string());
                } else {
                    out.push_str(&format!("{doy:03}"));
                }
            }
            ToCharItem::DayOfWeek => out.push_str(&pg_dow.to_string()),
            ToCharItem::IsoDayOfWeek => out.push_str(&iso_dow.to_string()),
            ToCharItem::DayName { case, fm } => {
                let mut s = case.apply(DAY_NAMES[(iso_dow - 1) as usize]);
                if !fm && s.len() < 9 {
                    s.extend(std::iter::repeat(' ').take(9 - s.len()));
                }
                out.push_str(&s);
            }
            ToCharItem::DayAbbr { case } => {
                out.push_str(&case.apply(DAY_ABBRS[(iso_dow - 1) as usize]));
            }
            ToCharItem::Hour24 { fm } => {
                if fm {
                    out.push_str(&hour24.to_string());
                } else {
                    out.push_str(&format!("{hour24:02}"));
                }
            }
            ToCharItem::Hour12 { fm } => {
                let h12 = match hour24 % 12 {
                    0 => 12,
                    h => h,
                };
                if fm {
                    out.push_str(&h12.to_string());
                } else {
                    out.push_str(&format!("{h12:02}"));
                }
            }
            ToCharItem::Minute { fm } => {
                if fm {
                    out.push_str(&minute.to_string());
                } else {
                    out.push_str(&format!("{minute:02}"));
                }
            }
            ToCharItem::Second { fm } => {
                if fm {
                    out.push_str(&second.to_string());
                } else {
                    out.push_str(&format!("{second:02}"));
                }
            }
            ToCharItem::Millisecond { fm } => {
                if fm {
                    out.push_str(&ms.to_string());
                } else {
                    out.push_str(&format!("{ms:03}"));
                }
            }
            ToCharItem::Microsecond { fm } => {
                if fm {
                    out.push_str(&us_frac.to_string());
                } else {
                    out.push_str(&format!("{us_frac:06}"));
                }
            }
            ToCharItem::Meridiem { upper, dots } => {
                let is_pm = hour24 >= 12;
                let s = match (is_pm, upper, dots) {
                    (false, true, false) => "AM",
                    (true, true, false) => "PM",
                    (false, false, false) => "am",
                    (true, false, false) => "pm",
                    (false, true, true) => "A.M.",
                    (true, true, true) => "P.M.",
                    (false, false, true) => "a.m.",
                    (true, false, true) => "p.m.",
                };
                out.push_str(s);
            }
            ToCharItem::Quarter => {
                out.push_str(&((month - 1) / 3 + 1).to_string());
            }
            ToCharItem::IsoWeek { fm } => {
                let iw = iso_week(days);
                if fm {
                    out.push_str(&iw.to_string());
                } else {
                    out.push_str(&format!("{iw:02}"));
                }
            }
            ToCharItem::WeekOfYear { fm } => {
                let ww = (doy - 1) / 7 + 1;
                if fm {
                    out.push_str(&ww.to_string());
                } else {
                    out.push_str(&format!("{ww:02}"));
                }
            }
            ToCharItem::WeekOfMonth => {
                out.push_str(&((day - 1) / 7 + 1).to_string());
            }
        }
    }
    out
}

fn eval_to_char(val: &CV, fmt: &CV, refs: &[&CV], m: usize) -> R<CV> {
    if *val.dt() != DataType::Null
        && !matches!(
            val.dt(),
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
        )
    {
        return Err(format!(
            "to_char() unsupported input type {}; only date and timestamp are supported",
            type_name(val.dt())
        ));
    }
    if *fmt.dt() != DataType::Null && !is_str(fmt.dt()) {
        return Err(format!(
            "to_char() unsupported format type {}; expected text",
            type_name(fmt.dt())
        ));
    }
    let scalar_parsed = if let Some(s) = scalar_str(fmt) {
        Some(parse_to_char_format(&s)?)
    } else {
        None
    };
    if *val.dt() == DataType::Null || *fmt.dt() == DataType::Null {
        let out: StringArray = vec![None::<&str>; m].into();
        return Ok(wrap_out_kind(refs, Arc::new(out), StrKind::Text));
    }
    let us_arr = us_of_array(&val.to_array(m)?)?;
    if let Some(items) = scalar_parsed {
        let mut out = Vec::with_capacity(m);
        for i in 0..m {
            if us_arr.is_null(i) {
                out.push(None);
            } else {
                out.push(Some(format_to_char(us_arr.value(i), &items)));
            }
        }
        return Ok(wrap_out_kind(
            refs,
            Arc::new(StringArray::from(out)),
            StrKind::Text,
        ));
    }
    let fmt_arr = str_of(fmt, m)?;
    let mut out = Vec::with_capacity(m);
    for i in 0..m {
        if us_arr.is_null(i) || fmt_arr.is_null(i) {
            out.push(None);
        } else {
            let items = parse_to_char_format(fmt_arr.value(i))?;
            out.push(Some(format_to_char(us_arr.value(i), &items)));
        }
    }
    Ok(wrap_out_kind(
        refs,
        Arc::new(StringArray::from(out)),
        StrKind::Text,
    ))
}

fn char_len(s: &str) -> i64 {
    s.chars().count() as i64
}

fn substring(s: &CV, from: &CV, len: Option<&CV>, n: usize) -> R<CV> {
    let mut all = vec![s, from];
    if let Some(l) = len {
        all.push(l);
    }
    let m = rows_for(&all, n);
    let sa = str_of(s, m)?;
    let fa = i64_of(from, m)?;
    let la = match len {
        Some(l) => Some(i64_of(l, m)?),
        None => None,
    };
    let mut out = Vec::with_capacity(m);
    for i in 0..m {
        if sa.is_null(i) || fa.is_null(i) || la.as_ref().is_some_and(|l| l.is_null(i)) {
            out.push(None);
            continue;
        }
        let chars: Vec<char> = sa.value(i).chars().collect();
        let total = chars.len() as i64;
        let off = fa.value(i);
        // 1-based; negative offsets count from the end (ClickHouse); 0 behaves like 1 - 1.
        let start = if off > 0 {
            off - 1
        } else if off < 0 {
            (total + off).max(0)
        } else {
            -1
        };
        let mut end = match &la {
            Some(l) => start + l.value(i),
            None => total,
        };
        end = end.min(total);
        let start_c = start.max(0);
        if end <= start_c {
            out.push(Some(String::new()));
        } else {
            out.push(Some(chars[start_c as usize..end as usize].iter().collect()));
        }
    }
    Ok(wrap_out(&all, Arc::new(StringArray::from(out))))
}

fn trim(s: &CV, side: u8, what: Option<&str>, n: usize) -> R<CV> {
    let m = rows_for(&[s], n);
    let a = str_of(s, m)?;
    let set: Vec<char> = what
        .map(|w| w.chars().collect())
        .unwrap_or_else(|| vec![' ']);
    let f = |x: &str| -> Option<String> {
        let p = |c: char| set.contains(&c);
        Some(match side {
            1 => x.trim_start_matches(p).to_string(),
            2 => x.trim_end_matches(p).to_string(),
            _ => x.trim_matches(p).to_string(),
        })
    };
    Ok(s.wrap(map_str(&a, f)))
}

/// 1-based position of `needle` in `hay` (0 when absent).
fn string_position(hay: &CV, needle: &CV, ci: bool, chars: bool, n: usize) -> R<CV> {
    let m = rows_for(&[hay, needle], n);
    let h = str_of(hay, m)?;
    let nd = str_of(needle, m)?;
    let mut out = Vec::with_capacity(m);
    for i in 0..m {
        if h.is_null(i) || nd.is_null(i) {
            out.push(None);
            continue;
        }
        let (hs, ns) = if ci {
            (h.value(i).to_lowercase(), nd.value(i).to_lowercase())
        } else {
            (h.value(i).to_string(), nd.value(i).to_string())
        };
        let pos = match hs.find(&ns) {
            Some(bytepos) => {
                if chars {
                    hs[..bytepos].chars().count() as i64 + 1
                } else {
                    bytepos as i64 + 1
                }
            }
            None => 0,
        };
        out.push(Some(pos));
    }
    Ok(wrap_out(&[hay, needle], Arc::new(Int64Array::from(out))))
}

fn concat_cvs(args: &[CV], n: usize, null_propagates: bool, preserve_bpchar: bool) -> R<CV> {
    let refs: Vec<&CV> = args.iter().collect();
    let m = rows_for(&refs, n);
    let arrays: Vec<StringArray> = args
        .iter()
        .map(|a| {
            if preserve_bpchar {
                raw_str_of(a, m)
            } else {
                str_of(a, m)
            }
        })
        .collect::<R<_>>()?;
    let mut out = Vec::with_capacity(m);
    for i in 0..m {
        let mut s = String::new();
        let mut null = false;
        for a in &arrays {
            if a.is_null(i) {
                if null_propagates {
                    null = true;
                    break;
                }
            } else {
                s.push_str(a.value(i));
            }
        }
        out.push((!null).then_some(s));
    }
    Ok(wrap_out(&refs, Arc::new(StringArray::from(out))))
}

/// Convert `\1`-style back-references (ClickHouse / PostgreSQL) to Rust `${1}` syntax.
fn convert_replacement(rep: &str) -> String {
    let mut out = String::with_capacity(rep.len() + 4);
    let mut chars = rep.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\\' => match chars.peek() {
                Some(d) if d.is_ascii_digit() => {
                    out.push_str(&format!("${{{d}}}"));
                    chars.next();
                }
                Some('\\') => {
                    out.push('\\');
                    chars.next();
                }
                _ => out.push('\\'),
            },
            '$' => out.push_str("$$"),
            other => out.push(other),
        }
    }
    out
}

fn regex_replace(s: &CV, pat: &CV, rep: &CV, all: bool, n: usize) -> R<CV> {
    let m = rows_for(&[s], n);
    let pat = scalar_str(pat).ok_or("regular expression pattern must be a constant")?;
    let rep = scalar_str(rep).ok_or("replacement must be a constant")?;
    let re = compile_regex(&pat, false)?;
    let rep = convert_replacement(&rep);
    let a = str_of(s, m)?;
    Ok(s.wrap(map_str(&a, |x| {
        Some(if all {
            re.replace_all(x, rep.as_str()).into_owned()
        } else {
            re.replace(x, rep.as_str()).into_owned()
        })
    })))
}

fn url_parts(u: &str) -> (Option<&str>, &str) {
    // (protocol, rest-after-"//")
    match u.find("://") {
        Some(p) => (Some(&u[..p]), &u[p + 3..]),
        None => match u.strip_prefix("//") {
            Some(r) => (None, r),
            None => (None, u),
        },
    }
}

fn url_host(u: &str) -> String {
    let (proto, rest) = url_parts(u);
    if proto.is_none() && !u.starts_with("//") {
        // ClickHouse returns '' for strings that do not look like URLs with a scheme,
        // but accepts bare hosts like 'example.com/path'.
        if rest.contains(' ') {
            return String::new();
        }
    }
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let host_port = &rest[..end];
    let host_port = host_port.rsplit('@').next().unwrap_or(host_port);
    host_port.split(':').next().unwrap_or("").to_string()
}

fn url_path(u: &str) -> String {
    let (_, rest) = url_parts(u);
    match rest.find('/') {
        Some(p) => {
            let path = &rest[p..];
            let end = path.find(['?', '#']).unwrap_or(path.len());
            path[..end].to_string()
        }
        None => String::new(),
    }
}

fn round_half_even(x: f64, digits: i64) -> f64 {
    if digits == 0 {
        return x.round_ties_even();
    }
    let p = 10f64.powi(digits as i32);
    (x * p).round_ties_even() / p
}

fn time_trunc_fn(v: &CV, unit: Unit, step: i64, n: usize, as_date: bool) -> R<CV> {
    let m = rows_for(&[v], n);
    let arr = v.to_array(m)?;
    let out = if as_date {
        let d = days_of_array(&arr)?;
        mk_date(d.unary(|d| time::trunc_days(d, unit, step)))
    } else {
        let us = us_of_array(&arr)?;
        mk_ts(us.unary(|u| time::trunc_us(u, unit, step)))
    };
    Ok(v.wrap(out))
}

fn time_part_fn(v: &CV, n: usize, f: impl Fn(i64) -> i64) -> R<CV> {
    let m = rows_for(&[v], n);
    let us = us_of_array(&v.to_array(m)?)?;
    Ok(v.wrap(Arc::new(us.unary::<_, Int64Type>(f))))
}

fn add_time(v: &CV, k: &CV, unit: Unit, sign: i64, n: usize) -> R<CV> {
    let m = rows_for(&[v, k], n);
    let arr = v.to_array(m)?;
    let ks = f64_or_i64(k, m)?;
    let keep_date =
        *arr.data_type() == DataType::Date32 && unit.fixed_us().is_none_or(|u| u % US_PER_DAY == 0);
    let out = if keep_date {
        let d = days_of_array(&arr)?;
        let vals: Int64Array = d
            .iter()
            .zip(ks.iter())
            .map(|(d, k)| match (d, k) {
                (Some(d), Some(k)) => Some(match unit.months() {
                    Some(mo) => time::add_months_days(d, sign * k * mo),
                    None => d + sign * k * unit.fixed_us().unwrap() / US_PER_DAY,
                }),
                _ => None,
            })
            .collect();
        mk_date(vals)
    } else {
        let us = us_of_array(&arr)?;
        let vals: Int64Array = us
            .iter()
            .zip(ks.iter())
            .map(|(u, k)| match (u, k) {
                (Some(u), Some(k)) => Some(match unit.months() {
                    Some(mo) => time::add_months_us(u, sign * k * mo),
                    None => u + sign * k * unit.fixed_us().unwrap(),
                }),
                _ => None,
            })
            .collect();
        mk_ts(vals)
    };
    Ok(wrap_out(&[v, k], out))
}

fn null_scalar() -> CV {
    CV::Scalar(Arc::new(NullArray::new(1)), StrKind::UnknownLit)
}

fn coalesce(args: &[CV], n: usize) -> R<CV> {
    if args.is_empty() {
        return Ok(null_scalar());
    }
    let mut conds = Vec::new();
    for a in &args[..args.len() - 1] {
        let nn = kernels::boolean::is_not_null(a.inner().as_ref()).map_err(ae)?;
        conds.push(a.wrap(Arc::new(nn)));
    }
    case_select(
        &conds,
        &args[..args.len() - 1],
        args[args.len() - 1].clone(),
        n,
    )
}

fn greatest_least(args: &[CV], greatest: bool, n: usize, cx: &Ctx) -> R<CV> {
    let mut acc = args
        .first()
        .cloned()
        .ok_or("greatest/least need arguments")?;
    for a in &args[1..] {
        let (x, y) = coerce_pair(&acc, a, !cx.ch())?;
        let op = if greatest {
            BinaryOperator::Gt
        } else {
            BinaryOperator::Lt
        };
        let c = binop(&x, &op, &y, n, cx)?;
        // NULL handling: ClickHouse propagates NULL; PostgreSQL ignores NULL arguments.
        let pick_x = if cx.ch() {
            c
        } else {
            let xn = kernels::boolean::is_not_null(x.inner().as_ref()).map_err(ae)?;
            let yn = kernels::boolean::is_null(y.inner().as_ref()).map_err(ae)?;
            let either = binop(
                &x.wrap(Arc::new(xn)),
                &BinaryOperator::And,
                &y.wrap(Arc::new(yn)),
                n,
                cx,
            )?;
            binop(&c, &BinaryOperator::Or, &either, n, cx)?
        };
        acc = case_select(&[pick_x], &[x], y, n)?;
    }
    Ok(acc)
}

/// Names of functions handled by the grouped aggregate engine (`agg.rs`).
/// Window calls (`f.over.is_some()`) are handled by `window.rs`, not grouped aggregation.
pub(crate) fn is_aggregate_call(f: &Function) -> bool {
    f.over.is_none() && super::agg::parse_agg_name(&func_name_lower(f)).is_some()
}

fn call_function(f: &Function, b: &RecordBatch, cx: &Ctx) -> R<CV> {
    let name = func_name_lower(f);
    if f.over.is_some() {
        return Err(format!(
            "window function {name}() OVER (...) is not allowed in this context"
        ));
    }
    if is_aggregate_call(f) {
        return Err(format!(
            "aggregate function {name}() is not allowed in this context"
        ));
    }
    if name == "grouping" {
        return Err(
            "arguments to GROUPING must be grouping expressions of the associated query level"
                .into(),
        );
    }
    let raw = plain_args(f).ok_or_else(|| format!("unsupported argument syntax in {f}"))?;
    let n = b.num_rows();

    // Forms that need the raw AST.
    if name == "tostartofinterval" && raw.len() >= 2 {
        let v = eval(raw[0], b, cx)?;
        let Expr::Interval(iv) = raw[1] else {
            return Err("toStartOfInterval expects INTERVAL n unit as second argument".into());
        };
        let unit_txt = iv
            .leading_field
            .as_ref()
            .map(|f| f.to_string())
            .ok_or("toStartOfInterval requires an INTERVAL unit")?;
        let unit = Unit::parse(&unit_txt).ok_or_else(|| format!("unsupported unit {unit_txt}"))?;
        let empty = RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::empty()));
        let step = scalar_i64(&eval(&iv.value, &empty, cx)?)
            .or_else(|| {
                scalar_str(&eval(&iv.value, &empty, cx).ok()?)
                    .and_then(|s| s.trim().parse::<i64>().ok())
            })
            .ok_or("toStartOfInterval step must be a constant integer")?;
        let as_date = matches!(
            unit,
            Unit::Day | Unit::Week | Unit::Month | Unit::Quarter | Unit::Year
        );
        return time_trunc_fn(&v, unit, step, n, as_date);
    }

    let args: Vec<CV> = raw.iter().map(|a| eval(a, b, cx)).collect::<R<_>>()?;
    let refs: Vec<&CV> = args.iter().collect();
    let m = rows_for(&refs, n);
    let argc = args.len();
    let need = |k: usize| -> R<()> {
        if argc == k {
            Ok(())
        } else {
            Err(format!("{name}() expects {k} argument(s), got {argc}"))
        }
    };
    let a0 = || {
        args.first()
            .ok_or_else(|| format!("{name}() requires arguments"))
    };
    let ts_scalar = |us: i64| CV::Scalar(mk_ts(Int64Array::from(vec![us])), StrKind::Text);
    let date_scalar = |d: i64| CV::Scalar(mk_date(Int64Array::from(vec![d])), StrKind::Text);

    // Strip ClickHouse conversion suffixes (`toInt64OrZero`, `toDateOrNull`, ...).
    let mut or_null = false;
    let (base, or_zero) = if let Some(b) = name.strip_suffix("orzero") {
        (b.to_string(), true)
    } else if let Some(b) = name.strip_suffix("ornull") {
        or_null = true;
        (b.to_string(), false)
    } else if let Some(b) = name.strip_suffix("ordefault") {
        (b.to_string(), true)
    } else {
        (name.clone(), false)
    };
    let strict_temporal = !cx.ch() && !or_zero && !or_null;

    let out: CV = match base.as_str() {
        // ---- date / time ------------------------------------------------------------
        "now" | "current_timestamp" | "localtimestamp" | "now64" => ts_scalar(cx.now_us),
        "today" | "current_date" => date_scalar(time::floor_div(cx.now_us, US_PER_DAY)),
        "yesterday" => date_scalar(time::floor_div(cx.now_us, US_PER_DAY) - 1),
        "todate" | "todate32" | "date" => {
            let v = a0()?;
            let arr = v.to_array(rows_for(&[v], n))?;
            v.wrap(cast_arr_mode(&arr, &DataType::Date32, strict_temporal)?)
        }
        "todatetime" | "todatetime64" | "to_timestamp" | "fromunixtimestamp" | "timestamp" => {
            let v = a0()?;
            let arr = v.to_array(rows_for(&[v], n))?;
            v.wrap(cast_arr_mode(&arr, &TS, strict_temporal)?)
        }
        "tostartofsecond" => time_trunc_fn(a0()?, Unit::Second, 1, n, false)?,
        "tostartofminute" => time_trunc_fn(a0()?, Unit::Minute, 1, n, false)?,
        "tostartoffiveminute" | "tostartoffiveminutes" => {
            time_trunc_fn(a0()?, Unit::Minute, 5, n, false)?
        }
        "tostartoftenminutes" => time_trunc_fn(a0()?, Unit::Minute, 10, n, false)?,
        "tostartoffifteenminutes" => time_trunc_fn(a0()?, Unit::Minute, 15, n, false)?,
        "tostartofhour" => time_trunc_fn(a0()?, Unit::Hour, 1, n, false)?,
        "tostartofday" => time_trunc_fn(a0()?, Unit::Day, 1, n, false)?,
        "tomonday" => time_trunc_fn(a0()?, Unit::Week, 1, n, true)?,
        "tostartofweek" => {
            let mode = args.get(1).and_then(scalar_i64).unwrap_or(0);
            if mode % 2 == 1 {
                time_trunc_fn(a0()?, Unit::Week, 1, n, true)?
            } else {
                // Mode 0: weeks start on Sunday.
                let v = a0()?;
                let d = days_of_array(&v.to_array(rows_for(&[v], n))?)?;
                v.wrap(mk_date(d.unary(|d| d - (time::iso_weekday(d) % 7))))
            }
        }
        "tostartofmonth" => time_trunc_fn(a0()?, Unit::Month, 1, n, true)?,
        "tostartofquarter" => time_trunc_fn(a0()?, Unit::Quarter, 1, n, true)?,
        "tostartofyear" => time_trunc_fn(a0()?, Unit::Year, 1, n, true)?,
        "date_trunc" | "datetrunc" => {
            need(2)?;
            let unit_s = scalar_str(&args[0]).ok_or("date_trunc unit must be a constant string")?;
            let unit = Unit::parse(&unit_s)
                .ok_or_else(|| format!("unsupported date_trunc unit '{unit_s}'"))?;
            let as_date = cx.ch()
                && *args[1].dt() == DataType::Date32
                && matches!(
                    unit,
                    Unit::Day | Unit::Week | Unit::Month | Unit::Quarter | Unit::Year
                );
            time_trunc_fn(&args[1], unit, 1, n, as_date)?
        }
        "date_part" | "datepart" => {
            need(2)?;
            let f = scalar_str(&args[0]).ok_or("date_part field must be a constant string")?;
            extract_part(&args[1], &f.to_ascii_lowercase(), n, cx)?
        }
        "toyear" => time_part_fn(a0()?, n, |u| {
            time::civil_from_days(time::floor_div(u, US_PER_DAY)).0
        })?,
        "toquarter" => time_part_fn(a0()?, n, |u| {
            (time::civil_from_days(time::floor_div(u, US_PER_DAY)).1 as i64 - 1) / 3 + 1
        })?,
        "tomonth" => time_part_fn(a0()?, n, |u| {
            time::civil_from_days(time::floor_div(u, US_PER_DAY)).1 as i64
        })?,
        "todayofmonth" | "dayofmonth" => time_part_fn(a0()?, n, |u| {
            time::civil_from_days(time::floor_div(u, US_PER_DAY)).2 as i64
        })?,
        "todayofweek" | "dayofweek" => time_part_fn(a0()?, n, |u| {
            time::iso_weekday(time::floor_div(u, US_PER_DAY))
        })?,
        "todayofyear" | "dayofyear" => time_part_fn(a0()?, n, |u| {
            time::day_of_year(time::floor_div(u, US_PER_DAY))
        })?,
        "toisoweek" | "toweek" | "week" => {
            time_part_fn(a0()?, n, |u| iso_week(time::floor_div(u, US_PER_DAY)))?
        }
        "tohour" | "hour" => {
            time_part_fn(a0()?, n, |u| u.rem_euclid(US_PER_DAY) / time::US_PER_HOUR)?
        }
        "tominute" | "minute" => time_part_fn(a0()?, n, |u| {
            u.rem_euclid(time::US_PER_HOUR) / time::US_PER_MIN
        })?,
        "tosecond" | "second" => {
            time_part_fn(a0()?, n, |u| u.rem_euclid(time::US_PER_MIN) / US_PER_SEC)?
        }
        "toyyyymm" => time_part_fn(a0()?, n, |u| {
            let (y, mo, _) = time::civil_from_days(time::floor_div(u, US_PER_DAY));
            y * 100 + mo as i64
        })?,
        "toyyyymmdd" => time_part_fn(a0()?, n, |u| {
            let (y, mo, d) = time::civil_from_days(time::floor_div(u, US_PER_DAY));
            y * 10_000 + mo as i64 * 100 + d as i64
        })?,
        "toyyyymmddhhmmss" => time_part_fn(a0()?, n, |u| {
            let (y, mo, d) = time::civil_from_days(time::floor_div(u, US_PER_DAY));
            let s = u.rem_euclid(US_PER_DAY) / US_PER_SEC;
            ((y * 10_000 + mo as i64 * 100 + d as i64) * 1_000_000)
                + (s / 3600) * 10_000
                + ((s / 60) % 60) * 100
                + s % 60
        })?,
        "tounixtimestamp" | "unix_timestamp" => {
            time_part_fn(a0()?, n, |u| time::floor_div(u, US_PER_SEC))?
        }
        "torelativedaynum" => time_part_fn(a0()?, n, |u| time::floor_div(u, US_PER_DAY))?,
        "torelativehournum" => time_part_fn(a0()?, n, |u| time::floor_div(u, time::US_PER_HOUR))?,
        "torelativeminutenum" => time_part_fn(a0()?, n, |u| time::floor_div(u, time::US_PER_MIN))?,
        "datediff" | "date_diff" | "timestampdiff" | "age" => {
            if argc < 3 {
                return Err(format!("{name}() expects (unit, start, end)"));
            }
            let unit_s = scalar_str(&args[0]).ok_or("dateDiff unit must be a constant string")?;
            let unit = Unit::parse(&unit_s)
                .ok_or_else(|| format!("unsupported dateDiff unit '{unit_s}'"))?;
            let (x, y) = (
                us_of_array(&args[1].to_array(m)?)?,
                us_of_array(&args[2].to_array(m)?)?,
            );
            let out: Int64Array = kernels::arity::binary(&x, &y, |s, e| {
                if base == "age" {
                    // Full units elapsed.
                    match unit.fixed_us() {
                        Some(u) => (e - s) / u,
                        None => {
                            let mo = time::relative_num(e, Unit::Month)
                                - time::relative_num(s, Unit::Month);
                            let adj = if time::add_months_us(s, mo) > e {
                                mo - 1
                            } else {
                                mo
                            };
                            adj / unit.months().unwrap()
                        }
                    }
                } else {
                    time::relative_num(e, unit) - time::relative_num(s, unit)
                }
            })
            .map_err(ae)?;
            wrap_out(&refs[1..3], Arc::new(out))
        }
        "date_add" | "dateadd" | "timestamp_add" | "date_sub" | "datesub" | "timestamp_sub" => {
            need(3)?;
            let unit_s = scalar_str(&args[0]).ok_or("date_add unit must be a constant string")?;
            let unit =
                Unit::parse(&unit_s).ok_or_else(|| format!("unsupported unit '{unit_s}'"))?;
            let sign = if base.contains("sub") { -1 } else { 1 };
            add_time(&args[2], &args[1], unit, sign, n)?
        }
        x if (x.starts_with("add") || x.starts_with("subtract"))
            && Unit::parse(x.trim_start_matches("add").trim_start_matches("subtract"))
                .is_some() =>
        {
            need(2)?;
            let sign = if x.starts_with("subtract") { -1 } else { 1 };
            let unit =
                Unit::parse(x.trim_start_matches("add").trim_start_matches("subtract")).unwrap();
            add_time(&args[0], &args[1], unit, sign, n)?
        }

        // ---- strings ----------------------------------------------------------------
        "length" | "octet_length" | "lengthbytes" | "char_length" | "character_length"
        | "lengthutf8" => {
            let v = a0()?;
            let chars = match base.as_str() {
                "length" => !cx.ch(),
                "octet_length" | "lengthbytes" => false,
                _ => true,
            };
            let rows = rows_for(&[v], n);
            v.wrap(if chars {
                map_str_i64(&str_of(v, rows)?, char_len)
            } else {
                map_str_i64(&raw_str_of(v, rows)?, |x| x.len() as i64)
            })
        }
        "empty" | "notempty" => {
            let v = a0()?;
            let s = str_of(v, rows_for(&[v], n))?;
            let want_empty = base == "empty";
            v.wrap(map_str_bool(&s, |x| x.is_empty() == want_empty))
        }
        "lower" | "lcase" | "lowerutf8" => {
            let v = a0()?;
            v.wrap(map_str(&str_of(v, rows_for(&[v], n))?, |x| {
                Some(x.to_lowercase())
            }))
        }
        "upper" | "ucase" | "upperutf8" => {
            let v = a0()?;
            v.wrap(map_str(&str_of(v, rows_for(&[v], n))?, |x| {
                Some(x.to_uppercase())
            }))
        }
        "reverse" | "reverseutf8" => {
            let v = a0()?;
            v.wrap(map_str(&str_of(v, rows_for(&[v], n))?, |x| {
                Some(x.chars().rev().collect())
            }))
        }
        "substring" | "substr" | "substringutf8" | "mid" => {
            if !(2..=3).contains(&argc) {
                return Err(format!("{name}() expects 2 or 3 arguments"));
            }
            substring(&args[0], &args[1], args.get(2), n)?
        }
        "left" | "leftutf8" => {
            need(2)?;
            let one = CV::Scalar(Arc::new(Int64Array::from(vec![1i64])), StrKind::Text);
            substring(&args[0], &one, Some(&args[1]), n)?
        }
        "right" | "rightutf8" => {
            need(2)?;
            let s = str_of(&args[0], m)?;
            let k = i64_of(&args[1], m)?;
            let out: StringArray = (0..m)
                .map(|i| {
                    if s.is_null(i) || k.is_null(i) {
                        return None;
                    }
                    let chars: Vec<char> = s.value(i).chars().collect();
                    let k = (k.value(i).max(0) as usize).min(chars.len());
                    Some(chars[chars.len() - k..].iter().collect::<String>())
                })
                .collect();
            wrap_out(&refs, Arc::new(out))
        }
        "concat" => concat_cvs(&args, n, cx.ch(), !cx.ch())?,
        "concat_ws" | "concatwithseparator" => {
            if argc < 1 {
                return Err("concat_ws expects a separator".into());
            }
            if !cx.ch()
                && args[0].is_scalar()
                && (*args[0].dt() == DataType::Null || args[0].inner().is_null(0))
            {
                return Ok(wrap_out(
                    &refs,
                    Arc::new(StringArray::from(vec![None::<&str>; m])),
                ));
            }
            let sep = scalar_str(&args[0]).ok_or("concat_ws separator must be a constant")?;
            let parts: Vec<StringArray> = args[1..]
                .iter()
                .map(|a| {
                    if !cx.ch() {
                        raw_str_of(a, m)
                    } else {
                        str_of(a, m)
                    }
                })
                .collect::<R<_>>()?;
            let out: StringArray = (0..m)
                .map(|i| {
                    let vals: Vec<&str> = parts
                        .iter()
                        .filter(|p| !p.is_null(i))
                        .map(|p| p.value(i))
                        .collect();
                    Some(vals.join(&sep))
                })
                .collect();
            wrap_out(&refs, Arc::new(out))
        }
        "position" | "locate" | "positionutf8" | "strpos" | "instr" => {
            need(2)?;
            let chars = base == "positionutf8" || base == "strpos" || !cx.ch();
            string_position(&args[0], &args[1], false, chars, n)?
        }
        "positioncaseinsensitive" | "positioncaseinsensitiveutf8" => {
            need(2)?;
            string_position(&args[0], &args[1], true, base.ends_with("utf8"), n)?
        }
        "startswith" | "starts_with" | "endswith" | "ends_with" => {
            need(2)?;
            let (s, p) = (str_of(&args[0], m)?, str_of(&args[1], m)?);
            let starts = base.starts_with("start");
            let out: BooleanArray = (0..m)
                .map(|i| {
                    if s.is_null(i) || p.is_null(i) {
                        None
                    } else if starts {
                        Some(s.value(i).starts_with(p.value(i)))
                    } else {
                        Some(s.value(i).ends_with(p.value(i)))
                    }
                })
                .collect();
            wrap_out(&refs, Arc::new(out))
        }
        "trim" | "trimboth" | "btrim" => {
            trim(a0()?, 0, args.get(1).and_then(scalar_str).as_deref(), n)?
        }
        "ltrim" | "trimleft" => trim(a0()?, 1, args.get(1).and_then(scalar_str).as_deref(), n)?,
        "rtrim" | "trimright" => trim(a0()?, 2, args.get(1).and_then(scalar_str).as_deref(), n)?,
        "replace" | "replaceall" | "replaceone" => {
            need(3)?;
            let (s, from, to) = (
                str_of(&args[0], m)?,
                str_of(&args[1], m)?,
                str_of(&args[2], m)?,
            );
            let once = base == "replaceone";
            let out: StringArray = (0..m)
                .map(|i| {
                    if s.is_null(i) || from.is_null(i) || to.is_null(i) {
                        return None;
                    }
                    let (x, f, t) = (s.value(i), from.value(i), to.value(i));
                    if f.is_empty() {
                        return Some(x.to_string());
                    }
                    Some(if once {
                        x.replacen(f, t, 1)
                    } else {
                        x.replace(f, t)
                    })
                })
                .collect();
            wrap_out(&refs, Arc::new(out))
        }
        "replaceregexpall" | "regexp_replace" | "replaceregexpone" => {
            if !(3..=4).contains(&argc) {
                return Err(format!("{name}() expects (string, pattern, replacement)"));
            }
            let all = match base.as_str() {
                "replaceregexpall" => true,
                "replaceregexpone" => false,
                _ => {
                    cx.ch()
                        || args
                            .get(3)
                            .and_then(scalar_str)
                            .is_some_and(|f| f.contains('g'))
                }
            };
            regex_replace(&args[0], &args[1], &args[2], all, n)?
        }
        "match" | "regexp_like" | "rlike" => {
            need(2)?;
            regex_match(&args[0], &args[1], false, n)?
        }
        "extract" | "regexp_extract" | "regexp_substr" => {
            if !(2..=3).contains(&argc) {
                return Err(format!("{name}() expects (string, pattern)"));
            }
            let pat = scalar_str(&args[1]).ok_or("regular expression must be a constant")?;
            let re = compile_regex(&pat, false)?;
            let group = args.get(2).and_then(scalar_i64).map(|g| g as usize);
            let s = str_of(&args[0], rows_for(&refs[..1], n))?;
            args[0].wrap(map_str(&s, |x| {
                Some(match re.captures(x) {
                    Some(c) => {
                        let g = group.unwrap_or(if c.len() > 1 { 1 } else { 0 });
                        c.get(g).map(|m| m.as_str().to_string()).unwrap_or_default()
                    }
                    None => String::new(),
                })
            }))
        }
        "like" | "notlike" | "ilike" | "notilike" => {
            need(2)?;
            like_cv(
                &args[0],
                &args[1],
                base.ends_with("ilike"),
                base.starts_with("not"),
                n,
            )?
        }
        "repeat" => {
            need(2)?;
            let (s, k) = (str_of(&args[0], m)?, i64_of(&args[1], m)?);
            let out: StringArray = (0..m)
                .map(|i| {
                    (!s.is_null(i) && !k.is_null(i))
                        .then(|| s.value(i).repeat(k.value(i).clamp(0, 1 << 20) as usize))
                })
                .collect();
            wrap_out(&refs, Arc::new(out))
        }
        "lpad" | "leftpad" | "leftpadutf8" | "rpad" | "rightpad" | "rightpadutf8" => {
            if !(2..=3).contains(&argc) {
                return Err(format!("{name}() expects (string, length[, pad])"));
            }
            let left = base.starts_with('l');
            let (s, k) = (str_of(&args[0], m)?, i64_of(&args[1], m)?);
            let pad = args
                .get(2)
                .and_then(scalar_str)
                .unwrap_or_else(|| " ".into());
            let out: StringArray = (0..m)
                .map(|i| {
                    if s.is_null(i) || k.is_null(i) {
                        return None;
                    }
                    let chars: Vec<char> = s.value(i).chars().collect();
                    let target = k.value(i).max(0) as usize;
                    if chars.len() >= target {
                        return Some(chars[..target].iter().collect::<String>());
                    }
                    if pad.is_empty() {
                        return Some(s.value(i).to_string());
                    }
                    let fill: String = pad.chars().cycle().take(target - chars.len()).collect();
                    Some(if left {
                        format!("{fill}{}", s.value(i))
                    } else {
                        format!("{}{fill}", s.value(i))
                    })
                })
                .collect();
            wrap_out(&refs, Arc::new(out))
        }
        "tostring" | "string" => {
            let v = a0()?;
            let out = apply_str_cast(v.inner(), v.str_kind(), StrKind::Text, None)?;
            v.wrap_with_kind(out, StrKind::Text)
        }
        "to_char" => {
            need(2)?;
            eval_to_char(&args[0], &args[1], &refs, m)?
        }
        "domain" | "domainwithoutwww" | "protocol" | "path" | "querystring" | "topleveldomain"
        | "cutwww" | "cutquerystring" => {
            let v = a0()?;
            let s = str_of(v, rows_for(&[v], n))?;
            let kind = base.clone();
            v.wrap(map_str(&s, move |u| {
                Some(match kind.as_str() {
                    "domain" => url_host(u),
                    "domainwithoutwww" => {
                        let h = url_host(u);
                        h.strip_prefix("www.").map(str::to_string).unwrap_or(h)
                    }
                    "protocol" => url_parts(u).0.unwrap_or("").to_string(),
                    "path" => url_path(u),
                    "querystring" => match u.find('?') {
                        Some(p) => {
                            let q = &u[p + 1..];
                            q[..q.find('#').unwrap_or(q.len())].to_string()
                        }
                        None => String::new(),
                    },
                    "cutquerystring" => u[..u.find('?').unwrap_or(u.len())].to_string(),
                    "cutwww" => u.replacen("://www.", "://", 1),
                    _ => {
                        let h = url_host(u);
                        h.rsplit('.').next().unwrap_or("").to_string()
                    }
                })
            }))
        }

        // ---- math -------------------------------------------------------------------
        "abs" => {
            let v = a0()?;
            if is_uint(v.dt()) {
                v.clone()
            } else if is_int(v.dt()) {
                let a = i64_of(v, rows_for(&[v], n))?;
                if cx.ch() {
                    v.wrap(Arc::new(a.unary::<_, Int64Type>(|x| x.wrapping_abs())))
                } else {
                    let out: Int64Array = a
                        .try_unary(|x| {
                            x.checked_abs().ok_or_else(|| {
                                ArrowError::ComputeError("bigint out of range".into())
                            })
                        })
                        .map_err(|e| match e {
                            ArrowError::ComputeError(s) => s,
                            other => other.to_string(),
                        })?;
                    v.wrap(Arc::new(out))
                }
            } else {
                v.wrap(map_f64(&f64_of(v, rows_for(&[v], n))?, f64::abs))
            }
        }
        "sign" => {
            let v = a0()?;
            let a = f64_of(v, rows_for(&[v], n))?;
            v.wrap(Arc::new(a.unary::<_, Int64Type>(|x| {
                if x > 0.0 {
                    1
                } else if x < 0.0 {
                    -1
                } else {
                    0
                }
            })))
        }
        "sqrt" | "cbrt" | "exp" | "ln" | "log" | "log2" | "log10" | "exp2" | "exp10" | "sin"
        | "cos" | "tan" | "asin" | "acos" | "atan" | "degrees" | "radians" => {
            if base == "log" && argc == 2 {
                // PostgreSQL log(base, x).
                let (bs, x) = (f64_of(&args[0], m)?, f64_of(&args[1], m)?);
                let out: Float64Array =
                    kernels::arity::binary(&bs, &x, |b, v| v.ln() / b.ln()).map_err(ae)?;
                wrap_out(&refs, Arc::new(out))
            } else {
                let v = a0()?;
                let a = f64_of(v, rows_for(&[v], n))?;
                let f: fn(f64) -> f64 = match base.as_str() {
                    "sqrt" => f64::sqrt,
                    "cbrt" => f64::cbrt,
                    "exp" => f64::exp,
                    "ln" => f64::ln,
                    "log" => {
                        if cx.ch() {
                            f64::ln
                        } else {
                            f64::log10
                        }
                    }
                    "log2" => f64::log2,
                    "log10" => f64::log10,
                    "exp2" => f64::exp2,
                    "exp10" => |x: f64| 10f64.powf(x),
                    "sin" => f64::sin,
                    "cos" => f64::cos,
                    "tan" => f64::tan,
                    "asin" => f64::asin,
                    "acos" => f64::acos,
                    "atan" => f64::atan,
                    "degrees" => f64::to_degrees,
                    _ => f64::to_radians,
                };
                v.wrap(map_f64(&a, f))
            }
        }
        "pow" | "power" => {
            need(2)?;
            let (x, y) = (f64_of(&args[0], m)?, f64_of(&args[1], m)?);
            let out: Float64Array = kernels::arity::binary(&x, &y, f64::powf).map_err(ae)?;
            wrap_out(&refs, Arc::new(out))
        }
        "floor" | "ceil" | "ceiling" | "trunc" | "truncate" | "round" | "roundbankers" => {
            let v = a0()?;
            let digits = args.get(1).and_then(scalar_i64).unwrap_or(0);
            if (is_int(v.dt()) || is_uint(v.dt())) && digits >= 0 {
                v.clone()
            } else {
                let a = f64_of(v, rows_for(&[v], n))?;
                let p = 10f64.powi(digits as i32);
                let f = |x: f64| -> f64 {
                    match base.as_str() {
                        "floor" => (x * p).floor() / p,
                        "ceil" | "ceiling" => (x * p).ceil() / p,
                        "trunc" | "truncate" => (x * p).trunc() / p,
                        _ => round_half_even(x, digits),
                    }
                };
                v.wrap(map_f64(&a, f))
            }
        }
        "intdiv" => {
            need(2)?;
            int_div(&args[0], &args[1], n, or_zero, !cx.ch())?
        }
        "modulo" | "mod" => {
            need(2)?;
            arith(&args[0], &BinaryOperator::Modulo, &args[1], n, cx)?
        }
        "divide" => {
            need(2)?;
            let (x, y) = (
                cast_cv(&args[0], &DataType::Float64)?,
                cast_cv(&args[1], &DataType::Float64)?,
            );
            datum_op(&x, &y, numeric::div)?
        }
        "negate" => {
            let v = a0()?;
            let a = if is_float(v.dt()) {
                cast_arr(v.inner(), &DataType::Float64)?
            } else {
                cast_arr(v.inner(), &DataType::Int64)?
            };
            if cx.ch() {
                v.wrap(numeric::neg_wrapping(&a).map_err(ae)?)
            } else {
                v.wrap(numeric::neg(&a).map_err(|e| {
                    let msg = e.to_string();
                    if msg.contains("Overflow") || msg.contains("overflow") {
                        "bigint out of range".to_string()
                    } else {
                        msg
                    }
                })?)
            }
        }
        "greatest" => greatest_least(&args, true, n, cx)?,
        "least" => greatest_least(&args, false, n, cx)?,
        "pi" => CV::Scalar(
            Arc::new(Float64Array::from(vec![std::f64::consts::PI])),
            StrKind::Text,
        ),
        "e" => CV::Scalar(
            Arc::new(Float64Array::from(vec![std::f64::consts::E])),
            StrKind::Text,
        ),
        "isnan" | "isinfinite" | "isfinite" => {
            let v = a0()?;
            let a = f64_of(v, rows_for(&[v], n))?;
            let out: BooleanArray = a
                .iter()
                .map(|x| {
                    x.map(|x| match base.as_str() {
                        "isnan" => x.is_nan(),
                        "isinfinite" => x.is_infinite(),
                        _ => x.is_finite(),
                    })
                })
                .collect();
            v.wrap(Arc::new(out))
        }

        // ---- conditional / null handling -------------------------------------------------
        "if" => {
            need(3)?;
            case_select(&args[0..1], &args[1..2], args[2].clone(), n)?
        }
        "multiif" => {
            if argc < 3 || argc % 2 == 0 {
                return Err("multiIf expects (cond1, then1, ..., else)".into());
            }
            let conds: Vec<CV> = args[..argc - 1].iter().step_by(2).cloned().collect();
            let results: Vec<CV> = args[1..argc - 1].iter().step_by(2).cloned().collect();
            case_select(&conds, &results, args[argc - 1].clone(), n)?
        }
        "coalesce" | "ifnull" | "nvl" => coalesce(&args, n)?,
        "nullif" => {
            need(2)?;
            let eq = binop(&args[0], &BinaryOperator::Eq, &args[1], n, cx)?;
            let mask = bool_mask(&eq, m)?;
            let v = args[0].to_array(m)?;
            wrap_out_kind(
                &refs,
                kernels::nullif::nullif(&v, &mask).map_err(ae)?,
                args[0].str_kind(),
            )
        }
        "isnull" | "isnotnull" => {
            let v = a0()?;
            let out = if base == "isnull" {
                kernels::boolean::is_null(v.inner().as_ref())
            } else {
                kernels::boolean::is_not_null(v.inner().as_ref())
            }
            .map_err(ae)?;
            v.wrap(Arc::new(out))
        }
        "assumenotnull" | "tonullable" | "identity" | "materialize" => a0()?.clone(),

        // ---- conversions ----------------------------------------------------------------
        "cast" if argc == 2 => {
            let t = scalar_str(&args[1]).ok_or("CAST type must be a constant string")?;
            if let Some(spec) = parse_str_cast_name(&t)? {
                let out =
                    apply_str_cast(args[0].inner(), args[0].str_kind(), spec.kind, spec.width)?;
                args[0].wrap_with_kind(out, spec.kind)
            } else {
                cast_cv_mode(&args[0], &sql_type_to_arrow(&t, cx)?, strict_temporal)?
            }
        }
        x if x.starts_with("to")
            && matches!(
                &x[2..],
                "int8"
                    | "int16"
                    | "int32"
                    | "int64"
                    | "uint8"
                    | "uint16"
                    | "uint32"
                    | "uint64"
                    | "float32"
                    | "float64"
                    | "bool"
                    | "decimal32"
                    | "decimal64"
            ) =>
        {
            let dt = sql_type_to_arrow(&x[2..], cx)?;
            let v = a0()?;
            // ClickHouse parses numbers out of strings; floats truncate toward zero.
            let src = if is_str(v.dt()) && !is_float(&dt) && dt != DataType::Boolean {
                cast_cv(v, &DataType::Float64)?
            } else {
                v.clone()
            };
            let src = if is_float(src.dt()) && !is_float(&dt) && dt != DataType::Boolean {
                let a = f64_of(&src, rows_for(&[&src], n))?;
                src.wrap(map_f64(&a, f64::trunc))
            } else {
                src
            };
            cast_cv(&src, &dt)?
        }
        other => return Err(format!("unknown function {other}()")),
    };

    // `...OrZero` / `...OrDefault`: replace conversion failures with zero values.
    if or_zero && name != base {
        let arr = out.to_array(rows_for(&[&out], m))?;
        let zero: ArrayRef = match arr.data_type() {
            DataType::Date32 => mk_date(Int64Array::from(vec![0i64])),
            DataType::Timestamp(_, _) => mk_ts(Int64Array::from(vec![0i64])),
            DataType::Utf8 => Arc::new(StringArray::from(vec![""])),
            dt => cast_arr(&(Arc::new(Int64Array::from(vec![0i64])) as ArrayRef), dt)?,
        };
        let filled = coalesce(
            &[
                out.wrap_with_kind(arr, out.str_kind()),
                CV::Scalar(zero, StrKind::Text),
            ],
            n,
        )?;
        return Ok(filled);
    }
    Ok(out)
}

#[allow(dead_code)]
fn _assert_types() {
    let _: Option<PrimitiveArray<Int64Type>> = None;
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{Int16Type, Int32Type};

    #[test]
    fn strict_cast_mode_rejects_invalid_and_overflow_casts_while_preserving_nulls() {
        // 1. Float -> Int64/Int32/Int16: NaN, +/-Infinity, 1e25, 1e12, 100000 error in strict mode
        let bad_f64: ArrayRef = Arc::new(Float64Array::from(vec![Some(f64::NAN)]));
        assert!(cast_arr_mode(&bad_f64, &DataType::Int64, true)
            .unwrap_err()
            .contains("bigint out of range"));
        assert!(cast_arr_mode(&bad_f64, &DataType::Int64, false)
            .unwrap()
            .is_null(0));

        for val in [
            f64::INFINITY,
            f64::NEG_INFINITY,
            1e25,
            9223372036854775808.0,
        ] {
            let arr: ArrayRef = Arc::new(Float64Array::from(vec![Some(val)]));
            assert!(
                cast_arr_mode(&arr, &DataType::Int64, true)
                    .unwrap_err()
                    .contains("bigint out of range"),
                "expected bigint out of range for {val}"
            );
            assert!(cast_arr_mode(&arr, &DataType::Int64, false)
                .unwrap()
                .is_null(0));
        }

        let big_i32: ArrayRef = Arc::new(Float64Array::from(vec![Some(1e12)]));
        assert!(cast_arr_mode(&big_i32, &DataType::Int32, true)
            .unwrap_err()
            .contains("integer out of range"));

        let big_i16_from_i64: ArrayRef = Arc::new(Int64Array::from(vec![Some(100_000)]));
        assert!(cast_arr_mode(&big_i16_from_i64, &DataType::Int16, true)
            .unwrap_err()
            .contains("smallint out of range"));
        assert!(cast_arr_mode(&big_i16_from_i64, &DataType::Int16, false)
            .unwrap()
            .is_null(0));

        // 2. String -> Int/Float/Boolean errors in strict mode
        let bad_str: ArrayRef = Arc::new(StringArray::from(vec![Some("abc")]));
        assert!(cast_arr_mode(&bad_str, &DataType::Int64, true)
            .unwrap_err()
            .contains("invalid input syntax"));
        assert!(cast_arr_mode(&bad_str, &DataType::Boolean, true)
            .unwrap_err()
            .contains("invalid input syntax"));
        assert!(cast_arr_mode(&bad_str, &DataType::Float64, true)
            .unwrap_err()
            .contains("invalid input syntax"));
        assert!(cast_arr_mode(&bad_str, &DataType::Int64, false)
            .unwrap()
            .is_null(0));

        // 3. Valid casts + special float strings + NULLs succeed in strict mode
        let special_flt_strs: ArrayRef = Arc::new(StringArray::from(vec![
            Some("NaN"),
            Some("Infinity"),
            Some("-Infinity"),
            None,
        ]));
        let f64_out = cast_arr_mode(&special_flt_strs, &DataType::Float64, true)
            .expect("'NaN'/'Infinity'/'-Infinity' -> Float64 should succeed in strict mode");
        let f64_p = f64_out.as_primitive::<Float64Type>();
        assert!(f64_p.value(0).is_nan());
        assert!(f64_p.value(1).is_infinite() && f64_p.value(1).is_sign_positive());
        assert!(f64_p.value(2).is_infinite() && f64_p.value(2).is_sign_negative());
        assert!(f64_p.is_null(3));

        let mixed_f64: ArrayRef = Arc::new(Float64Array::from(vec![None, Some(42.0)]));
        let i64_out = cast_arr_mode(&mixed_f64, &DataType::Int64, true).unwrap();
        let i64_p = i64_out.as_primitive::<Int64Type>();
        assert!(i64_p.is_null(0));
        assert_eq!(i64_p.value(1), 42);

        let mixed_str: ArrayRef = Arc::new(StringArray::from(vec![None, Some("123"), Some("-7")]));
        let i32_out = cast_arr_mode(&mixed_str, &DataType::Int32, true).unwrap();
        let i32_p = i32_out.as_primitive::<Int32Type>();
        assert!(i32_p.is_null(0));
        assert_eq!(i32_p.value(1), 123);
        assert_eq!(i32_p.value(2), -7);

        let null_arr: ArrayRef = Arc::new(NullArray::new(2));
        let null_i64 = cast_arr_mode(&null_arr, &DataType::Int64, true).unwrap();
        assert_eq!(null_i64.len(), 2);
        assert!(null_i64.is_null(0) && null_i64.is_null(1));

        let valid_i16: ArrayRef = Arc::new(Int64Array::from(vec![Some(-32768), Some(32767), None]));
        let i16_out = cast_arr_mode(&valid_i16, &DataType::Int16, true).unwrap();
        let i16_p = i16_out.as_primitive::<Int16Type>();
        assert_eq!(i16_p.value(0), -32768);
        assert_eq!(i16_p.value(1), 32767);
        assert!(i16_p.is_null(2));
    }

    #[test]
    fn strict_cast_mode_float_rounding_and_float_overflow() {
        use arrow::datatypes::{Int16Type, Int32Type};

        // Float64 -> Int* rounds ties to even in strict mode, truncates in lenient mode
        let flts: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(2.6),
            Some(-2.6),
            Some(2.5),
            Some(3.5),
            Some(-2.5),
            Some(-3.5),
            None,
        ]));
        let i32_strict = cast_arr_mode(&flts, &DataType::Int32, true).unwrap();
        let i32_s = i32_strict.as_primitive::<Int32Type>();
        assert_eq!(i32_s.value(0), 3);
        assert_eq!(i32_s.value(1), -3);
        assert_eq!(i32_s.value(2), 2);
        assert_eq!(i32_s.value(3), 4);
        assert_eq!(i32_s.value(4), -2);
        assert_eq!(i32_s.value(5), -4);
        assert!(i32_s.is_null(6));

        let i32_lenient = cast_arr_mode(&flts, &DataType::Int32, false).unwrap();
        let i32_l = i32_lenient.as_primitive::<Int32Type>();
        assert_eq!(i32_l.value(0), 2);
        assert_eq!(i32_l.value(1), -2);

        // Rounding across exact Int16/Int32/Int64 boundaries
        for (val, dt, expected_err) in [
            (32767.6_f64, DataType::Int16, "smallint out of range"),
            (32767.5_f64, DataType::Int16, "smallint out of range"),
            (-32768.6_f64, DataType::Int16, "smallint out of range"),
            (2147483647.6_f64, DataType::Int32, "integer out of range"),
            (2147483647.5_f64, DataType::Int32, "integer out of range"),
            (-2147483648.6_f64, DataType::Int32, "integer out of range"),
        ] {
            let arr: ArrayRef = Arc::new(Float64Array::from(vec![Some(val)]));
            let err = cast_arr_mode(&arr, &dt, true).unwrap_err();
            assert!(err.contains(expected_err), "for {val} -> {dt:?}: {err}");
        }
        // Exactly at tie-even in-range boundary succeeds
        let ok_bounds_i16: ArrayRef =
            Arc::new(Float64Array::from(vec![Some(-32768.5), Some(32767.4)]));
        let i16_b = cast_arr_mode(&ok_bounds_i16, &DataType::Int16, true).unwrap();
        assert_eq!(i16_b.as_primitive::<Int16Type>().value(0), -32768);
        assert_eq!(i16_b.as_primitive::<Int16Type>().value(1), 32767);

        let ok_bounds_i32: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(-2147483648.5),
            Some(2147483647.4),
        ]));
        let i32_b = cast_arr_mode(&ok_bounds_i32, &DataType::Int32, true).unwrap();
        assert_eq!(i32_b.as_primitive::<Int32Type>().value(0), -2147483648);
        assert_eq!(i32_b.as_primitive::<Int32Type>().value(1), 2147483647);

        // Float64 -> Float32 overflow vs preserving Inf/NaN/underflow
        let f64_ov: ArrayRef = Arc::new(Float64Array::from(vec![Some(1e100)]));
        assert_eq!(
            cast_arr_mode(&f64_ov, &DataType::Float32, true).unwrap_err(),
            "value out of range: overflow"
        );
        let f64_neg_ov: ArrayRef = Arc::new(Float64Array::from(vec![Some(-1e100)]));
        assert_eq!(
            cast_arr_mode(&f64_neg_ov, &DataType::Float32, true).unwrap_err(),
            "value out of range: overflow"
        );
        assert!(cast_arr_mode(&f64_ov, &DataType::Float32, false)
            .unwrap()
            .as_primitive::<Float32Type>()
            .value(0)
            .is_infinite());

        let f64_special: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(f64::INFINITY),
            Some(f64::NEG_INFINITY),
            Some(f64::NAN),
            Some(1e-100),
            None,
        ]));
        let f32_ok = cast_arr_mode(&f64_special, &DataType::Float32, true).unwrap();
        let f32_p = f32_ok.as_primitive::<Float32Type>();
        assert!(f32_p.value(0).is_infinite() && f32_p.value(0).is_sign_positive());
        assert!(f32_p.value(1).is_infinite() && f32_p.value(1).is_sign_negative());
        assert!(f32_p.value(2).is_nan());
        assert_eq!(f32_p.value(3), 0.0_f32);
        assert!(f32_p.is_null(4));

        // Utf8 / LargeUtf8 -> Float64 / Float32 overflow vs explicit Inf/NaN literals
        for (txt, dt, expect_sub) in [
            (
                "1e400",
                DataType::Float64,
                "\"1e400\" is out of range for type double precision",
            ),
            (
                "-1e400",
                DataType::Float64,
                "\"-1e400\" is out of range for type double precision",
            ),
            (
                "1e50",
                DataType::Float32,
                "\"1e50\" is out of range for type real",
            ),
            (
                "-1e50",
                DataType::Float32,
                "\"-1e50\" is out of range for type real",
            ),
        ] {
            let s_arr: ArrayRef = Arc::new(StringArray::from(vec![Some(txt)]));
            let err = cast_arr_mode(&s_arr, &dt, true).unwrap_err();
            assert_eq!(err, expect_sub);

            let ls_arr: ArrayRef = Arc::new(arrow::array::LargeStringArray::from(vec![Some(txt)]));
            let err_l = cast_arr_mode(&ls_arr, &dt, true).unwrap_err();
            assert_eq!(err_l, expect_sub);
        }

        let explicit_lits: ArrayRef = Arc::new(StringArray::from(vec![
            Some("inf"),
            Some("Infinity"),
            Some("+inf"),
            Some("+INFINITY"),
            Some("-inf"),
            Some("-Infinity"),
            Some("NaN"),
            Some("  nan "),
            None,
        ]));
        for dt in [DataType::Float32, DataType::Float64] {
            let out = cast_arr_mode(&explicit_lits, &dt, true).unwrap();
            assert_eq!(out.len(), 9);
            assert!(out.is_null(8));
        }
    }

    #[test]
    fn to_char_formats_temporal_and_rejects_invalid_inputs() {
        let test_ctx = Ctx {
            dialect: SqlDialect::Postgres,
            now_us: 0,
            subq: HashMap::new(),
            budget: Arc::new(MemoryBudget::new(None)),
            telemetry: Arc::new(GenericTelemetry::default()),
            explain_only: false,
        };
        let d_2024_02_05 = time::days_from_civil(2024, 2, 5) as i32; // Monday
        let ts_us = time::days_from_civil(2024, 2, 5) * US_PER_DAY
            + 14 * time::US_PER_HOUR
            + 5 * time::US_PER_MIN
            + 9 * US_PER_SEC
            + 42_007;
        let ts_midnight = time::days_from_civil(2023, 1, 1) * US_PER_DAY; // Sunday, IYYY=2022 IW=52

        let schema = Arc::new(Schema::new(vec![
            Field::new("dt", DataType::Date32, true),
            Field::new("ts", TS, true),
            Field::new("num", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Date32Array::from(vec![Some(d_2024_02_05), None])),
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(ts_us),
                    Some(ts_midnight),
                ])),
                Arc::new(Int64Array::from(vec![Some(42), Some(7)])),
            ],
        )
        .unwrap();

        let eval_sql = |expr_sql: &str| -> R<CV> {
            let q = crate::dialect::parse_query(
                &format!("SELECT {expr_sql} AS r FROM t"),
                SqlDialect::Postgres,
            )?;
            let sqlparser::ast::SetExpr::Select(sel) = q.body.as_ref() else {
                unreachable!()
            };
            let sqlparser::ast::SelectItem::ExprWithAlias { expr, .. } = &sel.projection[0] else {
                unreachable!()
            };
            eval(expr, &batch, &test_ctx)
        };

        let run_str = |expr_sql: &str| -> Vec<Option<String>> {
            let cv = eval_sql(expr_sql).unwrap();
            let arr = cv.to_array(batch.num_rows()).unwrap();
            let s = arr.as_string::<i32>();
            s.iter().map(|o| o.map(str::to_string)).collect()
        };

        assert_eq!(
            run_str("to_char(dt, 'YYYYMM')"),
            vec![Some("202402".to_string()), None]
        );
        assert_eq!(
            run_str("to_char(ts, 'YYYY-MM-DD HH24:MI:SS.MS.US')"),
            vec![
                Some("2024-02-05 14:05:09.042.042007".to_string()),
                Some("2023-01-01 00:00:00.000.000000".to_string()),
            ]
        );
        assert_eq!(
            run_str("to_char(ts, 'HH12:MI am / HH:MI PM')"),
            vec![
                Some("02:05 pm / 02:05 PM".to_string()),
                Some("12:00 am / 12:00 AM".to_string()),
            ]
        );
        assert_eq!(
            run_str("to_char(ts, 'Month|FMMonth|MON|Day|FMDay|Dy|Q|D|DDD|IW|IYYY|WW|YY')"),
            vec![
                Some(
                    "February |February|FEB|Monday   |Monday|Mon|1|2|036|06|2024|06|24".to_string()
                ),
                Some(
                    "January  |January|JAN|Sunday   |Sunday|Sun|1|1|001|52|2022|01|23".to_string()
                ),
            ]
        );
        assert_eq!(
            run_str("to_char(ts, 'YYYY\"T\"MM\"-\"DD FMDD')"),
            vec![
                Some("2024T02-05 5".to_string()),
                Some("2023T01-01 1".to_string()),
            ]
        );
        assert_eq!(run_str("to_char(NULL, 'YYYYMM')"), vec![None, None]);

        // Error paths: wrong argc, unsupported type, unsupported format token
        assert!(eval_sql("to_char(dt)").is_err());
        assert!(eval_sql("to_char(num, '999')")
            .unwrap_err()
            .contains("unsupported"));
        assert!(eval_sql("to_char(ts, 'YYYY-MM-DD TZ')")
            .unwrap_err()
            .contains("unsupported format token"));
        assert!(eval_sql("to_char(ts, 'DDTH')")
            .unwrap_err()
            .contains("unsupported format token"));
    }
}
