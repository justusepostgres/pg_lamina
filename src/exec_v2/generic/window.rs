//! Window function planning and vectorized execution (`OVER (...)` & `WINDOW w AS (...)`).
//!
//! Runs strictly post-`FROM`/`JOIN`/`WHERE`/`GROUP BY`/`HAVING` and pre-`SELECT`
//! projection/`ORDER BY`/`DISTINCT`/`LIMIT ... BY`/`LIMIT`.
//!
//! Supports `row_number()`, `rank()`, `dense_rank()`, `lag()`, `lead()`,
//! `first_value()`, `last_value()`, and windowed `count`/`sum`/`avg`/`mean`/`min`/`max`/
//! `bool_and`/`bool_or`/`every` (including `-If` combinators and `FILTER (WHERE ...)`),
//! with `ROWS` and `RANGE` frames (including numeric and `INTERVAL` offsets) evaluated
//! in $O(N)$ using a Two-Stack Queue monoid.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use arrow::{
    array::{
        new_empty_array, Array, ArrayRef, AsArray, BooleanArray, Float64Array, Int64Array,
        NullArray, UInt32Array,
    },
    compute::kernels::{self, concat, sort},
    datatypes::{DataType, Float64Type, Int64Type, UInt64Type},
    record_batch::RecordBatch,
    row::{RowConverter, SortField},
};
use sqlparser::ast::{
    DuplicateTreatment, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, Ident,
    NamedWindowDefinition, NamedWindowExpr, NullTreatment, OrderByExpr, WindowFrame,
    WindowFrameBound, WindowFrameUnits, WindowSpec, WindowType,
};

use super::{
    agg::{self, canon, canon_type, val_at, AggFn, AggSpec, Val},
    budget::MemGuard,
    expr::{
        ae, bool_mask, canonicalize_float_array, cast_arr, coerce_pair, days_of_array, eval,
        field_with_str_kind, interval_parts, is_aggregate_call, is_float, is_int, is_str, is_uint,
        trim_bpchar_array, type_name, us_of_array, Ctx, StrKind, CV, R,
    },
    norm_expr_dialect,
    time::{self, US_PER_DAY},
    unquote_ident, CanonicalExpr,
};
use crate::dialect::{func_name_lower, visit_expr, walk_expr_pre_mut, SqlDialect};

// ---------------------------------------------------------------------------------------
// AST inspection, validation & named-window resolution
// ---------------------------------------------------------------------------------------

pub(crate) fn contains_window(e: &Expr) -> bool {
    let mut found = false;
    visit_expr(e, &mut |node| {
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

pub(crate) fn reject_windows_in_expr(e: &Expr, clause: &str) -> R<()> {
    if contains_window(e) {
        return Err(format!("window functions are not allowed in {clause}"));
    }
    Ok(())
}

pub(crate) fn validate_no_window_in_aggs(e: &Expr) -> R<()> {
    let mut err: Option<String> = None;
    visit_expr(e, &mut |node| {
        if err.is_some() {
            return false;
        }
        if let Expr::Function(f) = node {
            if f.over.is_none() && is_aggregate_call(f) {
                let mut has_win = false;
                if let FunctionArguments::List(l) = &f.args {
                    for a in &l.args {
                        match a {
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(arg_e))
                            | FunctionArg::Named {
                                arg: FunctionArgExpr::Expr(arg_e),
                                ..
                            }
                            | FunctionArg::ExprNamed {
                                arg: FunctionArgExpr::Expr(arg_e),
                                ..
                            } => {
                                if contains_window(arg_e) {
                                    has_win = true;
                                }
                            }
                            _ => {}
                        }
                    }
                }
                if f.filter.as_ref().is_some_and(|flt| contains_window(flt))
                    || f.within_group.iter().any(|o| contains_window(&o.expr))
                {
                    has_win = true;
                }
                if has_win {
                    err = Some(
                        "aggregate function calls cannot contain window function calls".into(),
                    );
                    return false;
                }
            }
        }
        true
    });
    if let Some(msg) = err {
        Err(msg)
    } else {
        Ok(())
    }
}

pub(crate) fn validate_named_windows(named: &HashMap<String, WindowSpec>) -> R<()> {
    for ws in named.values() {
        for e in &ws.partition_by {
            if contains_window(e) {
                return Err("window function calls cannot be nested".into());
            }
            validate_no_window_in_aggs(e)?;
        }
        for o in &ws.order_by {
            if contains_window(&o.expr) {
                return Err("window function calls cannot be nested".into());
            }
            validate_no_window_in_aggs(&o.expr)?;
        }
        if let Some(frame) = &ws.window_frame {
            for bound in [&frame.start_bound]
                .into_iter()
                .chain(frame.end_bound.iter())
            {
                if let WindowFrameBound::Preceding(Some(e)) | WindowFrameBound::Following(Some(e)) =
                    bound
                {
                    if contains_window(e) {
                        return Err("window function calls cannot be nested".into());
                    }
                    validate_no_window_in_aggs(e)?;
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn resolve_named_windows(
    defs: &[NamedWindowDefinition],
) -> R<HashMap<String, WindowSpec>> {
    let mut raw: HashMap<String, WindowSpec> = HashMap::with_capacity(defs.len());
    for NamedWindowDefinition(ident, wexpr) in defs {
        let name = unquote_ident(ident);
        if raw.contains_key(&name) {
            return Err(format!("window \"{name}\" is already defined"));
        }
        let spec = match wexpr {
            NamedWindowExpr::WindowSpec(ws) => ws.clone(),
            NamedWindowExpr::NamedWindow(ref_id) => WindowSpec {
                window_name: Some(ref_id.clone()),
                partition_by: vec![],
                order_by: vec![],
                window_frame: None,
            },
        };
        raw.insert(name, spec);
    }

    fn resolve_one(
        name: &str,
        raw: &HashMap<String, WindowSpec>,
        state: &mut HashMap<String, u8>,
        out: &mut HashMap<String, WindowSpec>,
    ) -> R<WindowSpec> {
        if let Some(resolved) = out.get(name) {
            return Ok(resolved.clone());
        }
        if state.get(name) == Some(&1) {
            return Err(format!("window reference cycle involving \"{name}\""));
        }
        state.insert(name.to_string(), 1);
        let ws = raw
            .get(name)
            .ok_or_else(|| format!("window \"{name}\" does not exist"))?;
        let merged = if let Some(parent_id) = &ws.window_name {
            let parent_name = unquote_ident(parent_id);
            if !raw.contains_key(&parent_name) {
                return Err(format!("window \"{parent_name}\" does not exist"));
            }
            let parent = resolve_one(&parent_name, raw, state, out)?;
            merge_window_spec(&parent_name, &parent, ws)?
        } else {
            ws.clone()
        };
        state.insert(name.to_string(), 2);
        out.insert(name.to_string(), merged.clone());
        Ok(merged)
    }

    let mut state = HashMap::new();
    let mut out = HashMap::new();
    let keys: Vec<String> = raw.keys().cloned().collect();
    for k in keys {
        resolve_one(&k, &raw, &mut state, &mut out)?;
    }
    Ok(out)
}

fn merge_window_spec(parent_name: &str, parent: &WindowSpec, child: &WindowSpec) -> R<WindowSpec> {
    if parent.window_frame.is_some() {
        return Err(format!(
            "cannot copy window \"{parent_name}\" because it has a frame clause"
        ));
    }
    if !child.partition_by.is_empty() {
        return Err(format!(
            "cannot override PARTITION BY clause of window \"{parent_name}\""
        ));
    }
    if !child.order_by.is_empty() && !parent.order_by.is_empty() {
        return Err(format!(
            "cannot override ORDER BY clause of window \"{parent_name}\""
        ));
    }
    Ok(WindowSpec {
        window_name: None,
        partition_by: parent.partition_by.clone(),
        order_by: if child.order_by.is_empty() {
            parent.order_by.clone()
        } else {
            child.order_by.clone()
        },
        window_frame: child.window_frame.clone(),
    })
}

pub(crate) fn resolve_window_type(
    over: &WindowType,
    named: &HashMap<String, WindowSpec>,
) -> R<WindowSpec> {
    match over {
        WindowType::NamedWindow(id) => {
            let name = unquote_ident(id);
            named
                .get(&name)
                .cloned()
                .ok_or_else(|| format!("window \"{name}\" does not exist"))
        }
        WindowType::WindowSpec(ws) => {
            if let Some(parent_id) = &ws.window_name {
                let parent_name = unquote_ident(parent_id);
                let parent = named
                    .get(&parent_name)
                    .ok_or_else(|| format!("window \"{parent_name}\" does not exist"))?;
                merge_window_spec(&parent_name, parent, ws)
            } else {
                Ok(ws.clone())
            }
        }
    }
}

pub(crate) fn inline_named_windows_in_expr(
    e: &mut Expr,
    named: &HashMap<String, WindowSpec>,
) -> R<()> {
    let mut err: Option<String> = None;
    walk_expr_pre_mut(e, &mut |node| {
        if err.is_some() {
            return false;
        }
        if let Expr::Function(f) = node {
            if let Some(over) = &f.over {
                match resolve_window_type(over, named) {
                    Ok(ws) => f.over = Some(WindowType::WindowSpec(ws)),
                    Err(msg) => {
                        err = Some(msg);
                        return false;
                    }
                }
            }
        }
        true
    });
    if let Some(msg) = err {
        Err(msg)
    } else {
        Ok(())
    }
}

pub(crate) fn subst_aliases_in_window_spec(ws: &mut WindowSpec, subst: &mut impl FnMut(&mut Expr)) {
    for e in &mut ws.partition_by {
        subst(e);
    }
    for o in &mut ws.order_by {
        subst(&mut o.expr);
    }
    if let Some(frame) = &mut ws.window_frame {
        for bound in [&mut frame.start_bound]
            .into_iter()
            .chain(frame.end_bound.iter_mut())
        {
            if let WindowFrameBound::Preceding(Some(e)) | WindowFrameBound::Following(Some(e)) =
                bound
            {
                subst(e);
            }
        }
    }
}

pub(crate) fn subst_aliases_in_window_calls(e: &mut Expr, subst: &mut impl FnMut(&mut Expr)) {
    walk_expr_pre_mut(e, &mut |node| {
        if let Expr::Function(f) = node {
            if f.over.is_some() {
                if let FunctionArguments::List(l) = &mut f.args {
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
                            } => subst(x),
                            _ => {}
                        }
                    }
                }
                if let Some(filter) = &mut f.filter {
                    subst(filter);
                }
                if let Some(WindowType::WindowSpec(ws)) = &mut f.over {
                    subst_aliases_in_window_spec(ws, subst);
                }
                return false;
            }
        }
        true
    });
}

// ---------------------------------------------------------------------------------------
// Window call extraction
// ---------------------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub(crate) enum WinFn {
    RowNumber,
    Rank,
    DenseRank,
    Lag {
        forward: bool,
        expr: Expr,
        offset: Option<Expr>,
        default: Option<Expr>,
    },
    FirstValue(Expr),
    LastValue(Expr),
    Agg(AggSpec),
}

#[derive(Debug, Clone)]
pub(crate) struct WindowCallSpec {
    pub(crate) func: WinFn,
    pub(crate) partition_by: Vec<Expr>,
    pub(crate) order_by: Vec<OrderByExpr>,
    pub(crate) window_frame: Option<WindowFrame>,
}

#[derive(Default)]
pub(crate) struct WindowExtract {
    pub(crate) specs: Vec<WindowCallSpec>,
    seen: HashMap<CanonicalExpr, usize>,
    is_ch: Option<bool>,
}

impl WindowExtract {
    pub(crate) fn with_dialect(is_ch: bool) -> Self {
        Self {
            specs: Vec::new(),
            seen: HashMap::new(),
            is_ch: Some(is_ch),
        }
    }

    pub(crate) fn extract_from_expr(&mut self, e: &mut Expr) -> R<()> {
        let mut err: Option<String> = None;
        walk_expr_pre_mut(e, &mut |node| {
            if err.is_some() {
                return false;
            }
            if let Expr::Function(f) = node {
                if f.over.is_some() {
                    let sig = norm_expr_dialect(&Expr::Function(f.clone()), self.is_ch);
                    let idx = if let Some(&existing) = self.seen.get(&sig) {
                        existing
                    } else {
                        match parse_window_call(f) {
                            Ok(spec) => {
                                let i = self.specs.len();
                                self.specs.push(spec);
                                self.seen.insert(sig, i);
                                i
                            }
                            Err(msg) => {
                                err = Some(msg);
                                return false;
                            }
                        }
                    };
                    *node = Expr::Identifier(Ident::new(format!("__win_{idx}")));
                    return false;
                }
            }
            true
        });
        if let Some(msg) = err {
            Err(msg)
        } else {
            Ok(())
        }
    }

    pub(crate) fn input_exprs(&self) -> Vec<&Expr> {
        let mut out = Vec::new();
        for sp in &self.specs {
            match &sp.func {
                WinFn::RowNumber | WinFn::Rank | WinFn::DenseRank => {}
                WinFn::Lag {
                    expr,
                    offset,
                    default,
                    ..
                } => {
                    out.push(expr);
                    if let Some(o) = offset {
                        out.push(o);
                    }
                    if let Some(d) = default {
                        out.push(d);
                    }
                }
                WinFn::FirstValue(e) | WinFn::LastValue(e) => out.push(e),
                WinFn::Agg(agg_spec) => {
                    out.extend(agg_spec.args.iter());
                    if let Some(c) = &agg_spec.cond {
                        out.push(c);
                    }
                }
            }
            out.extend(sp.partition_by.iter());
            for o in &sp.order_by {
                out.push(&o.expr);
            }
            if let Some(frame) = &sp.window_frame {
                for bound in [&frame.start_bound]
                    .into_iter()
                    .chain(frame.end_bound.iter())
                {
                    if let WindowFrameBound::Preceding(Some(e))
                    | WindowFrameBound::Following(Some(e)) = bound
                    {
                        out.push(e);
                    }
                }
            }
        }
        out
    }
}

fn check_no_nested_windows(f: &Function, ws: &WindowSpec) -> R<()> {
    if let FunctionArguments::List(l) = &f.args {
        for a in &l.args {
            match a {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
                | FunctionArg::Named {
                    arg: FunctionArgExpr::Expr(e),
                    ..
                }
                | FunctionArg::ExprNamed {
                    arg: FunctionArgExpr::Expr(e),
                    ..
                } => {
                    if contains_window(e) {
                        return Err("window function calls cannot be nested".into());
                    }
                }
                _ => {}
            }
        }
    }
    if f.filter.as_ref().is_some_and(|flt| contains_window(flt)) {
        return Err("window function calls cannot be nested".into());
    }
    for o in &f.within_group {
        if contains_window(&o.expr) {
            return Err("window function calls cannot be nested".into());
        }
    }
    for e in &ws.partition_by {
        if contains_window(e) {
            return Err("window function calls cannot be nested".into());
        }
    }
    for o in &ws.order_by {
        if contains_window(&o.expr) {
            return Err("window function calls cannot be nested".into());
        }
    }
    if let Some(frame) = &ws.window_frame {
        for bound in [&frame.start_bound]
            .into_iter()
            .chain(frame.end_bound.iter())
        {
            if let WindowFrameBound::Preceding(Some(e)) | WindowFrameBound::Following(Some(e)) =
                bound
            {
                if contains_window(e) {
                    return Err("window function calls cannot be nested".into());
                }
            }
        }
    }
    Ok(())
}

fn parse_window_call(f: &Function) -> R<WindowCallSpec> {
    let name = func_name_lower(f);
    let over = f
        .over
        .as_ref()
        .ok_or_else(|| format!("{name}() requires an OVER clause"))?;
    let ws = match over {
        WindowType::WindowSpec(ws) => {
            if let Some(wname) = &ws.window_name {
                return Err(format!(
                    "window \"{}\" does not exist",
                    unquote_ident(wname)
                ));
            }
            ws.clone()
        }
        WindowType::NamedWindow(id) => {
            return Err(format!("window \"{}\" does not exist", unquote_ident(id)));
        }
    };

    check_no_nested_windows(f, &ws)?;

    if matches!(f.null_treatment, Some(NullTreatment::IgnoreNulls)) {
        return Err("IGNORE NULLS is not supported for window functions".into());
    }
    if !f.within_group.is_empty() {
        return Err("WITHIN GROUP is not supported for window functions".into());
    }

    if let Some(frame) = &ws.window_frame {
        validate_frame_syntax(frame)?;
    }

    let mut star = false;
    let mut args: Vec<Expr> = Vec::new();
    match &f.args {
        FunctionArguments::None => {}
        FunctionArguments::Subquery(_) => {
            return Err(format!("unsupported arguments to window function {name}()"))
        }
        FunctionArguments::List(l) => {
            if !l.clauses.is_empty() {
                return Err(format!("unsupported clause inside {name}()"));
            }
            if matches!(l.duplicate_treatment, Some(DuplicateTreatment::Distinct)) {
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

    let func = match name.as_str() {
        "row_number" | "rank" | "dense_rank" => {
            if star || !args.is_empty() {
                return Err(format!("{name}() takes 0 arguments"));
            }
            if f.filter.is_some() {
                return Err(format!("FILTER is not supported for {name}()"));
            }
            if !matches!(f.parameters, FunctionArguments::None) {
                return Err(format!("{name}() does not accept parameters"));
            }
            match name.as_str() {
                "row_number" => WinFn::RowNumber,
                "rank" => WinFn::Rank,
                _ => WinFn::DenseRank,
            }
        }
        "lag" | "lead" => {
            if star || !(1..=3).contains(&args.len()) {
                return Err(format!(
                    "{name}() expects 1 to 3 arguments, got {}",
                    args.len()
                ));
            }
            if f.filter.is_some() {
                return Err(format!("FILTER is not supported for {name}()"));
            }
            if !matches!(f.parameters, FunctionArguments::None) {
                return Err(format!("{name}() does not accept parameters"));
            }
            let mut it = args.into_iter();
            WinFn::Lag {
                forward: name == "lead",
                expr: it.next().unwrap(),
                offset: it.next(),
                default: it.next(),
            }
        }
        "first_value" | "last_value" => {
            if star || args.len() != 1 {
                return Err(format!("{name}() expects 1 argument, got {}", args.len()));
            }
            if f.filter.is_some() {
                return Err(format!("FILTER is not supported for {name}()"));
            }
            if !matches!(f.parameters, FunctionArguments::None) {
                return Err(format!("{name}() does not accept parameters"));
            }
            let e = args.into_iter().next().unwrap();
            if name == "first_value" {
                WinFn::FirstValue(e)
            } else {
                WinFn::LastValue(e)
            }
        }
        _ => WinFn::Agg(agg::parse_window_agg(f)?),
    };

    Ok(WindowCallSpec {
        func,
        partition_by: ws.partition_by,
        order_by: ws.order_by,
        window_frame: ws.window_frame,
    })
}

fn validate_frame_syntax(frame: &WindowFrame) -> R<()> {
    if matches!(frame.units, WindowFrameUnits::Groups) {
        return Err("GROUPS window frame is not supported yet".into());
    }
    let end = frame
        .end_bound
        .as_ref()
        .unwrap_or(&WindowFrameBound::CurrentRow);
    if matches!(frame.start_bound, WindowFrameBound::Following(None)) {
        return Err("frame start cannot be UNBOUNDED FOLLOWING".into());
    }
    if matches!(end, WindowFrameBound::Preceding(None)) {
        return Err("frame end cannot be UNBOUNDED PRECEDING".into());
    }
    if matches!(frame.start_bound, WindowFrameBound::CurrentRow)
        && matches!(end, WindowFrameBound::Preceding(_))
    {
        return Err("frame starting from current row cannot have preceding rows".into());
    }
    if matches!(frame.start_bound, WindowFrameBound::Following(_))
        && matches!(
            end,
            WindowFrameBound::CurrentRow | WindowFrameBound::Preceding(_)
        )
    {
        return Err(
            "frame starting from following row cannot have preceding or current rows".into(),
        );
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------
// Window execution
// ---------------------------------------------------------------------------------------

fn order_nulls_first(o: &OrderByExpr, dialect: SqlDialect) -> bool {
    let desc = o.options.asc == Some(false);
    o.options
        .nulls_first
        .unwrap_or(if dialect.is_clickhouse() { false } else { desc })
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct WindowGroupKey {
    partition_by: Vec<CanonicalExpr>,
    order_by: Vec<(CanonicalExpr, bool, bool)>,
}

fn group_key_for_spec(sp: &WindowCallSpec, dialect: SqlDialect) -> WindowGroupKey {
    let is_ch = Some(dialect.is_clickhouse());
    let partition_by = sp
        .partition_by
        .iter()
        .map(|e| norm_expr_dialect(e, is_ch))
        .collect();
    let order_by = sp
        .order_by
        .iter()
        .map(|o| {
            let desc = o.options.asc == Some(false);
            let nf = order_nulls_first(o, dialect);
            (norm_expr_dialect(&o.expr, is_ch), desc, nf)
        })
        .collect();
    WindowGroupKey {
        partition_by,
        order_by,
    }
}

pub(crate) fn eval_windows(
    batch: &RecordBatch,
    specs: &[WindowCallSpec],
    cx: &Ctx,
) -> R<RecordBatch> {
    if specs.is_empty() {
        return Ok(batch.clone());
    }
    cx.budget.check_not_cancelled()?;
    let n = batch.num_rows();
    let mut out_cols: Vec<Option<(ArrayRef, StrKind)>> = vec![None; specs.len()];
    let mut out_guards: Vec<MemGuard<'_>> = Vec::with_capacity(specs.len());

    let mut groups: BTreeMap<WindowGroupKey, Vec<usize>> = BTreeMap::new();
    for (idx, sp) in specs.iter().enumerate() {
        let gk = group_key_for_spec(sp, cx.dialect);
        groups.entry(gk).or_default().push(idx);
    }

    for spec_indices in groups.into_values() {
        let rep = &specs[spec_indices[0]];
        eval_window_group(
            batch,
            n,
            rep,
            &spec_indices,
            specs,
            cx,
            &mut out_cols,
            &mut out_guards,
        )?;
    }

    let mut fields = batch.schema().fields().iter().cloned().collect::<Vec<_>>();
    let mut arrays = batch.columns().to_vec();
    for (i, item) in out_cols.into_iter().enumerate() {
        let (arr, sk) = item.expect("window output column populated");
        fields.push(Arc::new(field_with_str_kind(
            format!("__win_{i}"),
            arr.data_type().clone(),
            sk,
        )));
        arrays.push(arr);
    }
    RecordBatch::try_new(Arc::new(arrow::datatypes::Schema::new(fields)), arrays).map_err(ae)
}

fn normalize_key_array(cv: &CV, n: usize) -> R<(ArrayRef, ArrayRef)> {
    let raw = cv.to_array(n)?;
    let norm = if *raw.data_type() == DataType::Null {
        raw.clone()
    } else if cv.str_kind() == StrKind::Bpchar && is_str(raw.data_type()) {
        trim_bpchar_array(&raw)?
    } else {
        canonicalize_float_array(&raw)?
    };
    Ok((raw, norm))
}

#[allow(clippy::too_many_arguments)]
fn eval_window_group<'a>(
    batch: &RecordBatch,
    n: usize,
    rep: &WindowCallSpec,
    spec_indices: &[usize],
    specs: &[WindowCallSpec],
    cx: &'a Ctx,
    out_cols: &mut [Option<(ArrayRef, StrKind)>],
    out_guards: &mut Vec<MemGuard<'a>>,
) -> R<()> {
    cx.budget.check_not_cancelled()?;
    let mut grp_guard = MemGuard::empty(&cx.budget);

    // 1. Evaluate PARTITION BY and ORDER BY expressions (even when n == 0 to validate types/cols).
    let mut part_norm = Vec::with_capacity(rep.partition_by.len());
    for e in &rep.partition_by {
        let cv = eval(e, batch, cx)?;
        let (_, norm) = normalize_key_array(&cv, n)?;
        if *norm.data_type() != DataType::Null {
            grp_guard.add(norm.get_array_memory_size())?;
            part_norm.push(norm);
        }
    }

    let mut ord_raw = Vec::with_capacity(rep.order_by.len());
    let mut ord_norm = Vec::with_capacity(rep.order_by.len());
    let mut ord_opts = Vec::with_capacity(rep.order_by.len());
    for o in &rep.order_by {
        let cv = eval(&o.expr, batch, cx)?;
        let (raw, norm) = normalize_key_array(&cv, n)?;
        grp_guard.add(raw.get_array_memory_size())?;
        if *norm.data_type() != DataType::Null {
            if !Arc::ptr_eq(&raw, &norm) {
                grp_guard.add(norm.get_array_memory_size())?;
            }
            ord_norm.push(norm);
            ord_opts.push(sort::SortOptions {
                descending: o.options.asc == Some(false),
                nulls_first: order_nulls_first(o, cx.dialect),
            });
        }
        ord_raw.push(raw);
    }

    // 2. Compute deterministic sort permutation + inverse scatter permutation.
    let mut sort_cols: Vec<sort::SortColumn> = Vec::new();
    for arr in &part_norm {
        sort_cols.push(sort::SortColumn {
            values: arr.clone(),
            options: Some(sort::SortOptions {
                descending: false,
                nulls_first: false,
            }),
        });
    }
    for (arr, opts) in ord_norm.iter().zip(ord_opts.iter()) {
        sort_cols.push(sort::SortColumn {
            values: arr.clone(),
            options: Some(*opts),
        });
    }

    let (perm, inv_perm): (Option<UInt32Array>, Option<UInt32Array>) =
        if n > 1 && !sort_cols.is_empty() {
            let _sort_tmp = MemGuard::new(&cx.budget, n * 12)?;
            sort_cols.push(sort::SortColumn {
                values: Arc::new(UInt32Array::from_iter_values(0..n as u32)),
                options: Some(sort::SortOptions {
                    descending: false,
                    nulls_first: false,
                }),
            });
            let p = sort::lexsort_to_indices(&sort_cols, None).map_err(ae)?;
            let mut inv = vec![0u32; n];
            for (pos, &orig) in p.values().iter().enumerate() {
                inv[orig as usize] = pos as u32;
            }
            grp_guard.add(p.get_array_memory_size() + n * std::mem::size_of::<u32>())?;
            (Some(p), Some(UInt32Array::from(inv)))
        } else {
            (None, None)
        };

    // 3. Partition boundaries in sorted order `0..n`.
    let partitions: Vec<(usize, usize)> = if n == 0 {
        vec![]
    } else if part_norm.is_empty() {
        vec![(0, n)]
    } else {
        let fields: Vec<SortField> = part_norm
            .iter()
            .map(|c| SortField::new(c.data_type().clone()))
            .collect();
        let conv = RowConverter::new(fields).map_err(ae)?;
        let rows = conv.convert_columns(&part_norm).map_err(ae)?;
        let _rows_guard = MemGuard::new(&cx.budget, rows.size())?;
        let mut out = Vec::new();
        let mut start = 0usize;
        let idx_of =
            |pos: usize| -> usize { perm.as_ref().map(|p| p.value(pos) as usize).unwrap_or(pos) };
        for pos in 1..n {
            if rows.row(idx_of(pos)) != rows.row(idx_of(pos - 1)) {
                out.push((start, pos));
                start = pos;
            }
        }
        out.push((start, n));
        out
    };

    // 4. Peer boundaries within each partition (relative to partition start `0..P`).
    let peer_bounds: Vec<(Vec<usize>, Vec<usize>)> = if n == 0 {
        vec![]
    } else if ord_norm.is_empty() {
        partitions
            .iter()
            .map(|&(s, e)| {
                let p_len = e - s;
                (vec![0; p_len], vec![p_len; p_len])
            })
            .collect()
    } else {
        let fields: Vec<SortField> = ord_norm
            .iter()
            .map(|c| SortField::new(c.data_type().clone()))
            .collect();
        let conv = RowConverter::new(fields).map_err(ae)?;
        let rows = conv.convert_columns(&ord_norm).map_err(ae)?;
        let _rows_guard = MemGuard::new(&cx.budget, rows.size())?;
        let idx_of =
            |pos: usize| -> usize { perm.as_ref().map(|p| p.value(pos) as usize).unwrap_or(pos) };
        partitions
            .iter()
            .map(|&(p_start, p_end)| {
                let p_len = p_end - p_start;
                let mut ps = vec![0usize; p_len];
                let mut pe = vec![p_len; p_len];
                let mut run_start = 0usize;
                for i in 1..p_len {
                    if rows.row(idx_of(p_start + i)) != rows.row(idx_of(p_start + i - 1)) {
                        for j in run_start..i {
                            ps[j] = run_start;
                            pe[j] = i;
                        }
                        run_start = i;
                    }
                }
                for j in run_start..p_len {
                    ps[j] = run_start;
                    pe[j] = p_len;
                }
                (ps, pe)
            })
            .collect()
    };
    grp_guard.add(n * 2 * std::mem::size_of::<usize>())?;

    // 5. Evaluate each window call in this group.
    for &spec_idx in spec_indices {
        cx.budget.check_not_cancelled()?;
        let sp = &specs[spec_idx];
        let (sorted_arr, sk) = eval_single_window(
            batch,
            n,
            sp,
            &ord_raw,
            perm.as_ref(),
            &partitions,
            &peer_bounds,
            cx,
        )?;
        let _sorted_guard = MemGuard::new(&cx.budget, sorted_arr.get_array_memory_size())?;
        let final_arr = if n > 1 {
            if let Some(inv) = &inv_perm {
                kernels::take::take(sorted_arr.as_ref(), inv, None).map_err(ae)?
            } else {
                sorted_arr
            }
        } else {
            sorted_arr
        };
        let final_guard = MemGuard::new(&cx.budget, final_arr.get_array_memory_size())?;
        out_guards.push(final_guard);
        out_cols[spec_idx] = Some((final_arr, sk));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn eval_single_window(
    batch: &RecordBatch,
    n: usize,
    sp: &WindowCallSpec,
    ord_raw: &[ArrayRef],
    perm: Option<&UInt32Array>,
    partitions: &[(usize, usize)],
    peer_bounds: &[(Vec<usize>, Vec<usize>)],
    cx: &Ctx,
) -> R<(ArrayRef, StrKind)> {
    let frame = resolve_frame_plan(sp.window_frame.as_ref(), &sp.order_by, ord_raw, perm, cx)?;

    match &sp.func {
        WinFn::RowNumber => {
            if n == 0 {
                return Ok((new_empty_array(&DataType::Int64), StrKind::Text));
            }
            let mut vals = Vec::with_capacity(n);
            for &(p_start, p_end) in partitions {
                for i in 0..(p_end - p_start) {
                    vals.push((i as i64) + 1);
                }
            }
            Ok((Arc::new(Int64Array::from(vals)), StrKind::Text))
        }
        WinFn::Rank => {
            if n == 0 {
                return Ok((new_empty_array(&DataType::Int64), StrKind::Text));
            }
            let mut vals = Vec::with_capacity(n);
            for (&(p_start, p_end), (ps, _)) in partitions.iter().zip(peer_bounds.iter()) {
                let p_len = p_end - p_start;
                for i in 0..p_len {
                    vals.push((ps[i] as i64) + 1);
                }
            }
            Ok((Arc::new(Int64Array::from(vals)), StrKind::Text))
        }
        WinFn::DenseRank => {
            if n == 0 {
                return Ok((new_empty_array(&DataType::Int64), StrKind::Text));
            }
            let mut vals = Vec::with_capacity(n);
            for (&(p_start, p_end), (ps, _)) in partitions.iter().zip(peer_bounds.iter()) {
                let p_len = p_end - p_start;
                let mut d = 0i64;
                for i in 0..p_len {
                    if i == 0 || ps[i] != ps[i - 1] {
                        d += 1;
                    }
                    vals.push(d);
                }
            }
            Ok((Arc::new(Int64Array::from(vals)), StrKind::Text))
        }
        WinFn::Lag {
            forward,
            expr,
            offset,
            default,
        } => eval_lag_lead(
            batch,
            n,
            *forward,
            expr,
            offset.as_ref(),
            default.as_ref(),
            perm,
            partitions,
            cx,
        ),
        WinFn::FirstValue(expr) | WinFn::LastValue(expr) => {
            let is_first = matches!(sp.func, WinFn::FirstValue(_));
            let cv = eval(expr, batch, cx)?;
            let sk = cv.str_kind();
            let raw = cv.to_array(n)?;
            if n == 0 {
                return Ok((new_empty_array(raw.data_type()), sk));
            }
            let sorted = permute_array(&raw, perm)?;
            if *sorted.data_type() == DataType::Null {
                return Ok((Arc::new(NullArray::new(n)), sk));
            }
            let mut gather: Vec<Option<u32>> = Vec::with_capacity(n);
            for (part_idx, &(p_start, p_end)) in partitions.iter().enumerate() {
                let bounds = frame.compute_partition_bounds(
                    part_idx,
                    p_start,
                    p_end,
                    &peer_bounds[part_idx].0,
                    &peer_bounds[part_idx].1,
                );
                for (lo, hi) in bounds {
                    if lo >= hi {
                        gather.push(None);
                    } else if is_first {
                        gather.push(Some((p_start + lo) as u32));
                    } else {
                        gather.push(Some((p_start + hi - 1) as u32));
                    }
                }
            }
            let idx_arr = UInt32Array::from(gather);
            let res = kernels::take::take(sorted.as_ref(), &idx_arr, None).map_err(ae)?;
            Ok((res, sk))
        }
        WinFn::Agg(agg_spec) => eval_window_agg(
            batch,
            n,
            agg_spec,
            &frame,
            perm,
            partitions,
            peer_bounds,
            cx,
        ),
    }
}

fn permute_array(arr: &ArrayRef, perm: Option<&UInt32Array>) -> R<ArrayRef> {
    match perm {
        Some(p) if arr.len() > 1 && *arr.data_type() != DataType::Null => {
            kernels::take::take(arr.as_ref(), p, None).map_err(ae)
        }
        _ => Ok(arr.clone()),
    }
}

#[allow(clippy::too_many_arguments)]
fn eval_lag_lead(
    batch: &RecordBatch,
    n: usize,
    forward: bool,
    expr: &Expr,
    offset: Option<&Expr>,
    default: Option<&Expr>,
    perm: Option<&UInt32Array>,
    partitions: &[(usize, usize)],
    cx: &Ctx,
) -> R<(ArrayRef, StrKind)> {
    let fname = if forward { "lead" } else { "lag" };
    let expr_cv = eval(expr, batch, cx)?;
    let (expr_cv, def_cv_opt) = match default {
        Some(def_e) => {
            let def_cv = eval(def_e, batch, cx)?;
            let (l, r) = coerce_pair(&expr_cv, &def_cv, !cx.dialect.is_clickhouse())?;
            (l, Some(r))
        }
        None => (expr_cv, None),
    };
    let sk = expr_cv.str_kind();
    let out_dt = expr_cv.dt().clone();

    enum OffVal {
        AllNull,
        Const(i64),
        PerRow(Int64Array),
    }
    let off_val = match offset {
        None => OffVal::Const(1),
        Some(off_e) => {
            let ocv = eval(off_e, batch, cx)?;
            let odt = ocv.dt();
            if *odt == DataType::Null {
                OffVal::AllNull
            } else if !(is_int(odt) || is_uint(odt)) {
                return Err(format!(
                    "{fname}() offset must be an integer, got {}",
                    type_name(odt)
                ));
            } else {
                match ocv {
                    CV::Scalar(s, _) => {
                        if s.is_null(0) {
                            OffVal::AllNull
                        } else {
                            let cast = cast_arr(&s, &DataType::Int64)?;
                            let v = cast.as_primitive::<Int64Type>().value(0);
                            if v < 0 && cx.dialect.is_clickhouse() {
                                return Err(format!("{fname}() offset must be non-negative"));
                            }
                            OffVal::Const(v)
                        }
                    }
                    CV::Array(a, _) => {
                        let cast = cast_arr(&a, &DataType::Int64)?;
                        let sorted = permute_array(&cast, perm)?;
                        let arr = sorted.as_primitive::<Int64Type>().clone();
                        if cx.dialect.is_clickhouse() {
                            for i in 0..arr.len() {
                                if !arr.is_null(i) && arr.value(i) < 0 {
                                    return Err(format!("{fname}() offset must be non-negative"));
                                }
                            }
                        }
                        OffVal::PerRow(arr)
                    }
                }
            }
        }
    };

    if n == 0 {
        return Ok((new_empty_array(&out_dt), sk));
    }
    if out_dt == DataType::Null {
        return Ok((Arc::new(NullArray::new(n)), sk));
    }

    let expr_sorted = permute_array(&expr_cv.to_array(n)?, perm)?;
    let def_sorted_opt = match def_cv_opt {
        Some(dcv) => Some(permute_array(&dcv.to_array(n)?, perm)?),
        None => None,
    };

    let combined = match &def_sorted_opt {
        Some(darr) => concat::concat(&[expr_sorted.as_ref(), darr.as_ref()]).map_err(ae)?,
        None => expr_sorted,
    };

    let mut gather: Vec<Option<u32>> = Vec::with_capacity(n);
    for &(p_start, p_end) in partitions {
        let p_len = p_end - p_start;
        for pos in 0..p_len {
            let gpos = p_start + pos;
            let off_opt = match &off_val {
                OffVal::AllNull => None,
                OffVal::Const(v) => Some(*v),
                OffVal::PerRow(arr) => (!arr.is_null(gpos)).then(|| arr.value(gpos)),
            };
            let Some(off) = off_opt else {
                gather.push(None);
                continue;
            };
            let target: i128 = if forward {
                (pos as i128) + (off as i128)
            } else {
                (pos as i128) - (off as i128)
            };
            if target >= 0 && target < (p_len as i128) {
                gather.push(Some((p_start + target as usize) as u32));
            } else if def_sorted_opt.is_some() {
                gather.push(Some((n + gpos) as u32));
            } else {
                gather.push(None);
            }
        }
    }

    let idx_arr = UInt32Array::from(gather);
    let res = kernels::take::take(combined.as_ref(), &idx_arr, None).map_err(ae)?;
    Ok((res, sk))
}

// ---------------------------------------------------------------------------------------
// Frame validation & [lo, hi) computation
// ---------------------------------------------------------------------------------------

#[derive(Clone, Copy)]
enum ResolvedUnit {
    Rows,
    Range,
}

#[derive(Clone)]
enum ResolvedBound {
    UnboundedPreceding,
    UnboundedFollowing,
    CurrentRow,
    RowsOffset {
        preceding: bool,
        rows: usize,
    },
    RangeNumInt {
        preceding: bool,
        off: i128,
    },
    RangeNumF64 {
        preceding: bool,
        off: f64,
    },
    RangeTemporal {
        preceding: bool,
        months: i64,
        us: i64,
    },
}

enum RangeKeyData {
    None,
    Int(Vec<Option<i128>>),
    F64(Vec<Option<f64>>),
    TsUs(Vec<Option<i128>>),
}

struct FramePlan {
    unit: ResolvedUnit,
    start: ResolvedBound,
    end: ResolvedBound,
    range_asc: bool,
    range_keys: RangeKeyData,
}

fn eval_const_nonneg_rows(e: &Expr, cx: &Ctx) -> R<usize> {
    let empty = RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::empty()));
    let cv = eval(e, &empty, cx)
        .map_err(|_| "argument of ROWS must not contain variables".to_string())?;
    let dt = cv.dt();
    if *dt == DataType::Null {
        return Err("argument of ROWS must not be null".into());
    }
    if !(is_int(dt) || is_uint(dt)) {
        return Err(format!(
            "argument of ROWS must be an integer, got {}",
            type_name(dt)
        ));
    }
    let arr = cv.to_array(1)?;
    if arr.is_null(0) {
        return Err("argument of ROWS must not be null".into());
    }
    let cast = cast_arr(&arr, &DataType::Int64)?;
    let v = cast.as_primitive::<Int64Type>().value(0);
    usize::try_from(v).map_err(|_| "argument of ROWS must not be negative".to_string())
}

fn unwrap_interval_expr(e: &Expr) -> Option<&sqlparser::ast::Interval> {
    let mut cur = e;
    while let Expr::Nested(inner) = cur {
        cur = inner;
    }
    match cur {
        Expr::Interval(iv) => Some(iv),
        _ => None,
    }
}

fn resolve_frame_plan(
    frame_opt: Option<&WindowFrame>,
    order_by: &[OrderByExpr],
    ord_raw: &[ArrayRef],
    perm: Option<&UInt32Array>,
    cx: &Ctx,
) -> R<FramePlan> {
    let Some(frame) = frame_opt else {
        return Ok(if order_by.is_empty() {
            FramePlan {
                unit: ResolvedUnit::Range,
                start: ResolvedBound::UnboundedPreceding,
                end: ResolvedBound::UnboundedFollowing,
                range_asc: true,
                range_keys: RangeKeyData::None,
            }
        } else {
            FramePlan {
                unit: ResolvedUnit::Range,
                start: ResolvedBound::UnboundedPreceding,
                end: ResolvedBound::CurrentRow,
                range_asc: true,
                range_keys: RangeKeyData::None,
            }
        });
    };

    validate_frame_syntax(frame)?;
    let end_ast = frame
        .end_bound
        .as_ref()
        .unwrap_or(&WindowFrameBound::CurrentRow);

    match frame.units {
        WindowFrameUnits::Rows => {
            let resolve_b = |b: &WindowFrameBound| -> R<ResolvedBound> {
                Ok(match b {
                    WindowFrameBound::CurrentRow => ResolvedBound::CurrentRow,
                    WindowFrameBound::Preceding(None) => ResolvedBound::UnboundedPreceding,
                    WindowFrameBound::Following(None) => ResolvedBound::UnboundedFollowing,
                    WindowFrameBound::Preceding(Some(e)) => ResolvedBound::RowsOffset {
                        preceding: true,
                        rows: eval_const_nonneg_rows(e, cx)?,
                    },
                    WindowFrameBound::Following(Some(e)) => ResolvedBound::RowsOffset {
                        preceding: false,
                        rows: eval_const_nonneg_rows(e, cx)?,
                    },
                })
            };
            Ok(FramePlan {
                unit: ResolvedUnit::Rows,
                start: resolve_b(&frame.start_bound)?,
                end: resolve_b(end_ast)?,
                range_asc: true,
                range_keys: RangeKeyData::None,
            })
        }
        WindowFrameUnits::Range => {
            let has_offset = matches!(
                frame.start_bound,
                WindowFrameBound::Preceding(Some(_)) | WindowFrameBound::Following(Some(_))
            ) || matches!(
                end_ast,
                WindowFrameBound::Preceding(Some(_)) | WindowFrameBound::Following(Some(_))
            );
            if !has_offset {
                let resolve_b = |b: &WindowFrameBound| -> ResolvedBound {
                    match b {
                        WindowFrameBound::CurrentRow => ResolvedBound::CurrentRow,
                        WindowFrameBound::Preceding(None) => ResolvedBound::UnboundedPreceding,
                        WindowFrameBound::Following(None) => ResolvedBound::UnboundedFollowing,
                        _ => unreachable!(),
                    }
                };
                return Ok(FramePlan {
                    unit: ResolvedUnit::Range,
                    start: resolve_b(&frame.start_bound),
                    end: resolve_b(end_ast),
                    range_asc: true,
                    range_keys: RangeKeyData::None,
                });
            }

            if order_by.len() != 1 {
                return Err(
                    "RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column"
                        .into(),
                );
            }
            let ord_arr = &ord_raw[0];
            let ord_dt = ord_arr.data_type();
            let range_asc = order_by[0].options.asc != Some(false);
            let empty = RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::empty()));

            enum KeyMode {
                Int,
                Float,
                Temporal,
            }
            let mut key_mode = match ord_dt {
                d if is_int(d) || is_uint(d) => KeyMode::Int,
                d if is_float(d) || matches!(d, DataType::Decimal128(_, _)) => KeyMode::Float,
                DataType::Date32 | DataType::Timestamp(_, _) => KeyMode::Temporal,
                other => {
                    return Err(format!(
                        "RANGE with offset PRECEDING/FOLLOWING is not supported for column type {}",
                        type_name(other)
                    ));
                }
            };

            let mut bound_specs: Vec<(bool, &Expr)> = Vec::new();
            for b in [&frame.start_bound, end_ast] {
                match b {
                    WindowFrameBound::Preceding(Some(e)) => bound_specs.push((true, e)),
                    WindowFrameBound::Following(Some(e)) => bound_specs.push((false, e)),
                    _ => {}
                }
            }
            if matches!(key_mode, KeyMode::Int) {
                for &(_, e) in &bound_specs {
                    let cv = eval(e, &empty, cx)
                        .map_err(|_| "argument of RANGE must not contain variables".to_string())?;
                    if is_float(cv.dt()) || matches!(cv.dt(), DataType::Decimal128(_, _)) {
                        key_mode = KeyMode::Float;
                        break;
                    }
                }
            }

            let resolve_range_bound = |b: &WindowFrameBound| -> R<ResolvedBound> {
                match b {
                    WindowFrameBound::CurrentRow => Ok(ResolvedBound::CurrentRow),
                    WindowFrameBound::Preceding(None) => Ok(ResolvedBound::UnboundedPreceding),
                    WindowFrameBound::Following(None) => Ok(ResolvedBound::UnboundedFollowing),
                    WindowFrameBound::Preceding(Some(e)) | WindowFrameBound::Following(Some(e)) => {
                        let preceding = matches!(b, WindowFrameBound::Preceding(_));
                        match key_mode {
                            KeyMode::Temporal => {
                                let iv = unwrap_interval_expr(e).ok_or_else(|| {
                                    "RANGE with offset on date/timestamp requires an INTERVAL"
                                        .to_string()
                                })?;
                                let (months, us) = interval_parts(iv, cx)?;
                                if months < 0 || us < 0 {
                                    return Err(
                                        "invalid preceding or following size in window function: cannot be negative".into(),
                                    );
                                }
                                Ok(ResolvedBound::RangeTemporal {
                                    preceding,
                                    months,
                                    us,
                                })
                            }
                            KeyMode::Int => {
                                let cv = eval(e, &empty, cx).map_err(|_| {
                                    "argument of RANGE must not contain variables".to_string()
                                })?;
                                let dt = cv.dt();
                                if *dt == DataType::Null {
                                    return Err("argument of RANGE must not be null".into());
                                }
                                if !(is_int(dt) || is_uint(dt)) {
                                    return Err(format!(
                                        "RANGE offset type {} is incompatible with {}",
                                        type_name(dt),
                                        type_name(ord_dt)
                                    ));
                                }
                                let arr = cv.to_array(1)?;
                                if arr.is_null(0) {
                                    return Err("argument of RANGE must not be null".into());
                                }
                                let off = if *dt == DataType::UInt64 {
                                    arr.as_primitive::<UInt64Type>().value(0) as i128
                                } else {
                                    cast_arr(&arr, &DataType::Int64)?
                                        .as_primitive::<Int64Type>()
                                        .value(0) as i128
                                };
                                if off < 0 {
                                    return Err(
                                        "invalid preceding or following size in window function: cannot be negative".into(),
                                    );
                                }
                                Ok(ResolvedBound::RangeNumInt { preceding, off })
                            }
                            KeyMode::Float => {
                                let cv = eval(e, &empty, cx).map_err(|_| {
                                    "argument of RANGE must not contain variables".to_string()
                                })?;
                                let dt = cv.dt();
                                if *dt == DataType::Null {
                                    return Err("argument of RANGE must not be null".into());
                                }
                                if !(is_int(dt)
                                    || is_uint(dt)
                                    || is_float(dt)
                                    || matches!(dt, DataType::Decimal128(_, _)))
                                {
                                    return Err(format!(
                                        "RANGE offset type {} is incompatible with {}",
                                        type_name(dt),
                                        type_name(ord_dt)
                                    ));
                                }
                                let arr = cv.to_array(1)?;
                                if arr.is_null(0) {
                                    return Err("argument of RANGE must not be null".into());
                                }
                                let off = cast_arr(&arr, &DataType::Float64)?
                                    .as_primitive::<Float64Type>()
                                    .value(0);
                                if off.is_nan() || off < 0.0 {
                                    return Err(
                                        "invalid preceding or following size in window function"
                                            .into(),
                                    );
                                }
                                Ok(ResolvedBound::RangeNumF64 { preceding, off })
                            }
                        }
                    }
                }
            };

            let start = resolve_range_bound(&frame.start_bound)?;
            let end = resolve_range_bound(end_ast)?;

            let sorted_ord = permute_array(ord_arr, perm)?;
            let range_keys = match key_mode {
                KeyMode::Int => {
                    if *sorted_ord.data_type() == DataType::UInt64 {
                        let p = sorted_ord.as_primitive::<UInt64Type>();
                        RangeKeyData::Int(
                            (0..p.len())
                                .map(|i| (!p.is_null(i)).then(|| p.value(i) as i128))
                                .collect(),
                        )
                    } else {
                        let c = cast_arr(&sorted_ord, &DataType::Int64)?;
                        let p = c.as_primitive::<Int64Type>();
                        RangeKeyData::Int(
                            (0..p.len())
                                .map(|i| (!p.is_null(i)).then(|| p.value(i) as i128))
                                .collect(),
                        )
                    }
                }
                KeyMode::Float => {
                    let c = cast_arr(&sorted_ord, &DataType::Float64)?;
                    let p = c.as_primitive::<Float64Type>();
                    RangeKeyData::F64(
                        (0..p.len())
                            .map(|i| {
                                if p.is_null(i) {
                                    None
                                } else {
                                    let v = p.value(i);
                                    if v.is_nan() {
                                        None
                                    } else {
                                        Some(v)
                                    }
                                }
                            })
                            .collect(),
                    )
                }
                KeyMode::Temporal => {
                    if *sorted_ord.data_type() == DataType::Date32 {
                        let d = days_of_array(&sorted_ord)?;
                        RangeKeyData::TsUs(
                            (0..d.len())
                                .map(|i| {
                                    (!d.is_null(i))
                                        .then(|| (d.value(i) as i128) * (US_PER_DAY as i128))
                                })
                                .collect(),
                        )
                    } else {
                        let t = us_of_array(&sorted_ord)?;
                        RangeKeyData::TsUs(
                            (0..t.len())
                                .map(|i| (!t.is_null(i)).then(|| t.value(i) as i128))
                                .collect(),
                        )
                    }
                }
            };

            Ok(FramePlan {
                unit: ResolvedUnit::Range,
                start,
                end,
                range_asc,
                range_keys,
            })
        }
        WindowFrameUnits::Groups => Err("GROUPS window frame is not supported yet".into()),
    }
}

/// Exact model of PostgreSQL `in_range_float8_float8(val, base, off, sub, less)` for `off >= 0.0 && !off.is_nan()`.
#[inline]
fn pg_in_range_f64(val: f64, base: f64, off: f64, sub: bool, less: bool) -> bool {
    if base.is_nan() {
        return if less { true } else { val.is_nan() };
    }
    if val.is_nan() {
        return !less;
    }
    let bound = if sub { base - off } else { base + off };
    if bound.is_nan() {
        return true;
    }
    if less {
        val <= bound
    } else {
        val >= bound
    }
}

#[inline]
fn shift_ts_us(ts_us: i128, months: i64, us: i64) -> i128 {
    let day_us = US_PER_DAY as i128;
    let days = ts_us.div_euclid(day_us);
    let rem = ts_us - days * day_us;
    let shifted_days = time::add_months_days(days as i64, months) as i128;
    shifted_days * day_us + rem + (us as i128)
}

impl FramePlan {
    fn is_full_partition(&self) -> bool {
        matches!(self.start, ResolvedBound::UnboundedPreceding)
            && matches!(self.end, ResolvedBound::UnboundedFollowing)
    }

    fn compute_partition_bounds(
        &self,
        _part_idx: usize,
        p_start: usize,
        p_end: usize,
        peer_start: &[usize],
        peer_end: &[usize],
    ) -> Vec<(usize, usize)> {
        let p_len = p_end - p_start;
        let mut out = Vec::with_capacity(p_len);
        match self.unit {
            ResolvedUnit::Rows => {
                for pos in 0..p_len {
                    let lo = match &self.start {
                        ResolvedBound::UnboundedPreceding => 0,
                        ResolvedBound::CurrentRow => pos,
                        ResolvedBound::RowsOffset {
                            preceding: true,
                            rows,
                        } => pos.saturating_sub(*rows),
                        ResolvedBound::RowsOffset {
                            preceding: false,
                            rows,
                        } => pos.saturating_add(*rows).min(p_len),
                        _ => unreachable!(),
                    };
                    let hi = match &self.end {
                        ResolvedBound::UnboundedFollowing => p_len,
                        ResolvedBound::CurrentRow => pos + 1,
                        ResolvedBound::RowsOffset {
                            preceding: true,
                            rows,
                        } => (pos + 1).saturating_sub(*rows),
                        ResolvedBound::RowsOffset {
                            preceding: false,
                            rows,
                        } => (pos + 1).saturating_add(*rows).min(p_len),
                        _ => unreachable!(),
                    };
                    out.push((lo, hi));
                }
            }
            ResolvedUnit::Range => {
                let has_range_offset = !matches!(self.range_keys, RangeKeyData::None);
                if !has_range_offset {
                    for pos in 0..p_len {
                        let lo = match &self.start {
                            ResolvedBound::UnboundedPreceding => 0,
                            ResolvedBound::CurrentRow => peer_start[pos],
                            _ => unreachable!(),
                        };
                        let hi = match &self.end {
                            ResolvedBound::UnboundedFollowing => p_len,
                            ResolvedBound::CurrentRow => peer_end[pos],
                            _ => unreachable!(),
                        };
                        out.push((lo, hi));
                    }
                    return out;
                }

                // Locate contiguous non-null, non-NaN slice `[nn_start, nn_end)` within `0..p_len`.
                let is_valid = |i: usize| -> bool {
                    let g = p_start + i;
                    match &self.range_keys {
                        RangeKeyData::Int(v) => v[g].is_some(),
                        RangeKeyData::F64(v) => v[g].is_some(),
                        RangeKeyData::TsUs(v) => v[g].is_some(),
                        RangeKeyData::None => false,
                    }
                };
                let nn_start = (0..p_len).find(|&i| is_valid(i)).unwrap_or(p_len);
                let nn_end = (nn_start..p_len)
                    .rfind(|&i| is_valid(i))
                    .map(|i| i + 1)
                    .unwrap_or(nn_start);

                let mut lo_ptr = nn_start;
                let mut hi_ptr = nn_start;
                for pos in 0..p_len {
                    if pos < nn_start || pos >= nn_end {
                        let lo = match &self.start {
                            ResolvedBound::UnboundedPreceding => 0,
                            ResolvedBound::UnboundedFollowing => p_len,
                            _ => peer_start[pos],
                        };
                        let hi = match &self.end {
                            ResolvedBound::UnboundedFollowing => p_len,
                            ResolvedBound::UnboundedPreceding => 0,
                            _ => peer_end[pos],
                        };
                        out.push((lo, hi));
                        continue;
                    }

                    let lo = match &self.start {
                        ResolvedBound::UnboundedPreceding => 0,
                        ResolvedBound::CurrentRow => peer_start[pos],
                        ResolvedBound::RangeNumInt { preceding, off } => {
                            let RangeKeyData::Int(keys) = &self.range_keys else {
                                unreachable!()
                            };
                            let cur = keys[p_start + pos].unwrap();
                            let delta = if *preceding {
                                if self.range_asc {
                                    -*off
                                } else {
                                    *off
                                }
                            } else if self.range_asc {
                                *off
                            } else {
                                -*off
                            };
                            let bound = cur + delta;
                            while lo_ptr < nn_end {
                                let k = keys[p_start + lo_ptr].unwrap();
                                let ok = if self.range_asc {
                                    k >= bound
                                } else {
                                    k <= bound
                                };
                                if ok {
                                    break;
                                }
                                lo_ptr += 1;
                            }
                            lo_ptr
                        }
                        ResolvedBound::RangeNumF64 { preceding, off } => {
                            let RangeKeyData::F64(keys) = &self.range_keys else {
                                unreachable!()
                            };
                            let cur = keys[p_start + pos].unwrap();
                            let sub = self.range_asc == *preceding;
                            let less = !self.range_asc;
                            while lo_ptr < nn_end {
                                let k = keys[p_start + lo_ptr].unwrap();
                                if pg_in_range_f64(k, cur, *off, sub, less) {
                                    break;
                                }
                                lo_ptr += 1;
                            }
                            lo_ptr
                        }
                        ResolvedBound::RangeTemporal {
                            preceding,
                            months,
                            us,
                        } => {
                            let RangeKeyData::TsUs(keys) = &self.range_keys else {
                                unreachable!()
                            };
                            let cur = keys[p_start + pos].unwrap();
                            let (sm, su) = if *preceding {
                                if self.range_asc {
                                    (-*months, -*us)
                                } else {
                                    (*months, *us)
                                }
                            } else if self.range_asc {
                                (*months, *us)
                            } else {
                                (-*months, -*us)
                            };
                            let bound = shift_ts_us(cur, sm, su);
                            while lo_ptr < nn_end {
                                let k = keys[p_start + lo_ptr].unwrap();
                                let ok = if self.range_asc {
                                    k >= bound
                                } else {
                                    k <= bound
                                };
                                if ok {
                                    break;
                                }
                                lo_ptr += 1;
                            }
                            lo_ptr
                        }
                        _ => unreachable!(),
                    };

                    let hi = match &self.end {
                        ResolvedBound::UnboundedFollowing => p_len,
                        ResolvedBound::CurrentRow => peer_end[pos],
                        ResolvedBound::RangeNumInt { preceding, off } => {
                            let RangeKeyData::Int(keys) = &self.range_keys else {
                                unreachable!()
                            };
                            let cur = keys[p_start + pos].unwrap();
                            let delta = if *preceding {
                                if self.range_asc {
                                    -*off
                                } else {
                                    *off
                                }
                            } else if self.range_asc {
                                *off
                            } else {
                                -*off
                            };
                            let bound = cur + delta;
                            while hi_ptr < nn_end {
                                let k = keys[p_start + hi_ptr].unwrap();
                                let ok = if self.range_asc {
                                    k <= bound
                                } else {
                                    k >= bound
                                };
                                if !ok {
                                    break;
                                }
                                hi_ptr += 1;
                            }
                            hi_ptr
                        }
                        ResolvedBound::RangeNumF64 { preceding, off } => {
                            let RangeKeyData::F64(keys) = &self.range_keys else {
                                unreachable!()
                            };
                            let cur = keys[p_start + pos].unwrap();
                            let sub = self.range_asc == *preceding;
                            let less = self.range_asc;
                            while hi_ptr < nn_end {
                                let k = keys[p_start + hi_ptr].unwrap();
                                if !pg_in_range_f64(k, cur, *off, sub, less) {
                                    break;
                                }
                                hi_ptr += 1;
                            }
                            hi_ptr
                        }
                        ResolvedBound::RangeTemporal {
                            preceding,
                            months,
                            us,
                        } => {
                            let RangeKeyData::TsUs(keys) = &self.range_keys else {
                                unreachable!()
                            };
                            let cur = keys[p_start + pos].unwrap();
                            let (sm, su) = if *preceding {
                                if self.range_asc {
                                    (-*months, -*us)
                                } else {
                                    (*months, *us)
                                }
                            } else if self.range_asc {
                                (*months, *us)
                            } else {
                                (-*months, -*us)
                            };
                            let bound = shift_ts_us(cur, sm, su);
                            while hi_ptr < nn_end {
                                let k = keys[p_start + hi_ptr].unwrap();
                                let ok = if self.range_asc {
                                    k <= bound
                                } else {
                                    k >= bound
                                };
                                if !ok {
                                    break;
                                }
                                hi_ptr += 1;
                            }
                            hi_ptr
                        }
                        _ => unreachable!(),
                    };

                    out.push((lo, hi));
                }
            }
        }
        out
    }
}

// ---------------------------------------------------------------------------------------
// O(N) Two-Stack Queue Monoid for Windowed Aggregates
// ---------------------------------------------------------------------------------------

#[derive(Clone, Copy)]
enum WinAggKind {
    Count,
    SumI64,
    SumF64,
    Avg,
    Min { is_bpchar: bool },
    Max { is_bpchar: bool },
    BoolAnd,
    BoolOr,
}

#[derive(Clone)]
enum WinAggVal {
    Count(i64),
    SumI64 { sum: i128, seen: bool },
    SumF64 { sum: f64, seen: bool },
    Avg { sum: f64, count: u64 },
    OptVal(Option<Val>),
    OptBool(Option<bool>),
}

impl WinAggVal {
    fn identity(kind: WinAggKind) -> Self {
        match kind {
            WinAggKind::Count => WinAggVal::Count(0),
            WinAggKind::SumI64 => WinAggVal::SumI64 {
                sum: 0,
                seen: false,
            },
            WinAggKind::SumF64 => WinAggVal::SumF64 {
                sum: 0.0,
                seen: false,
            },
            WinAggKind::Avg => WinAggVal::Avg { sum: 0.0, count: 0 },
            WinAggKind::Min { .. } | WinAggKind::Max { .. } => WinAggVal::OptVal(None),
            WinAggKind::BoolAnd | WinAggKind::BoolOr => WinAggVal::OptBool(None),
        }
    }

    fn combine(kind: WinAggKind, a: &Self, b: &Self) -> R<Self> {
        Ok(match (kind, a, b) {
            (WinAggKind::Count, WinAggVal::Count(x), WinAggVal::Count(y)) => {
                WinAggVal::Count(x + y)
            }
            (
                WinAggKind::SumI64,
                WinAggVal::SumI64 { sum: s1, seen: k1 },
                WinAggVal::SumI64 { sum: s2, seen: k2 },
            ) => {
                if !k1 {
                    WinAggVal::SumI64 {
                        sum: *s2,
                        seen: *k2,
                    }
                } else if !k2 {
                    WinAggVal::SumI64 {
                        sum: *s1,
                        seen: *k1,
                    }
                } else {
                    let sum = s1
                        .checked_add(*s2)
                        .ok_or_else(|| "SUM overflowed i64".to_string())?;
                    WinAggVal::SumI64 { sum, seen: true }
                }
            }
            (
                WinAggKind::SumF64,
                WinAggVal::SumF64 { sum: s1, seen: k1 },
                WinAggVal::SumF64 { sum: s2, seen: k2 },
            ) => {
                if !k1 {
                    WinAggVal::SumF64 {
                        sum: *s2,
                        seen: *k2,
                    }
                } else if !k2 {
                    WinAggVal::SumF64 {
                        sum: *s1,
                        seen: *k1,
                    }
                } else {
                    WinAggVal::SumF64 {
                        sum: s1 + s2,
                        seen: true,
                    }
                }
            }
            (
                WinAggKind::Avg,
                WinAggVal::Avg { sum: s1, count: c1 },
                WinAggVal::Avg { sum: s2, count: c2 },
            ) => {
                if *c1 == 0 {
                    WinAggVal::Avg {
                        sum: *s2,
                        count: *c2,
                    }
                } else if *c2 == 0 {
                    WinAggVal::Avg {
                        sum: *s1,
                        count: *c1,
                    }
                } else {
                    WinAggVal::Avg {
                        sum: s1 + s2,
                        count: c1 + c2,
                    }
                }
            }
            (WinAggKind::Min { is_bpchar }, WinAggVal::OptVal(x), WinAggVal::OptVal(y)) => {
                match (x, y) {
                    (None, z) | (z, None) => WinAggVal::OptVal(z.clone()),
                    (Some(vx), Some(vy)) => {
                        if vx.cmp_bpchar(vy, is_bpchar).is_le() {
                            WinAggVal::OptVal(Some(vx.clone()))
                        } else {
                            WinAggVal::OptVal(Some(vy.clone()))
                        }
                    }
                }
            }
            (WinAggKind::Max { is_bpchar }, WinAggVal::OptVal(x), WinAggVal::OptVal(y)) => {
                match (x, y) {
                    (None, z) | (z, None) => WinAggVal::OptVal(z.clone()),
                    (Some(vx), Some(vy)) => {
                        if vx.cmp_bpchar(vy, is_bpchar).is_ge() {
                            WinAggVal::OptVal(Some(vx.clone()))
                        } else {
                            WinAggVal::OptVal(Some(vy.clone()))
                        }
                    }
                }
            }
            (WinAggKind::BoolAnd, WinAggVal::OptBool(x), WinAggVal::OptBool(y)) => match (x, y) {
                (None, z) | (z, None) => WinAggVal::OptBool(*z),
                (Some(a), Some(b)) => WinAggVal::OptBool(Some(*a && *b)),
            },
            (WinAggKind::BoolOr, WinAggVal::OptBool(x), WinAggVal::OptBool(y)) => match (x, y) {
                (None, z) | (z, None) => WinAggVal::OptBool(*z),
                (Some(a), Some(b)) => WinAggVal::OptBool(Some(*a || *b)),
            },
            _ => unreachable!("mismatched WinAggVal"),
        })
    }
}

#[allow(clippy::too_many_arguments)]
fn eval_window_agg(
    batch: &RecordBatch,
    n: usize,
    spec: &AggSpec,
    frame: &FramePlan,
    perm: Option<&UInt32Array>,
    partitions: &[(usize, usize)],
    peer_bounds: &[(Vec<usize>, Vec<usize>)],
    cx: &Ctx,
) -> R<(ArrayRef, StrKind)> {
    let ch = cx.dialect.is_clickhouse();
    let null_if_empty = !ch;

    let arg_cv = if spec.args.is_empty() {
        None
    } else {
        Some(eval(&spec.args[0], batch, cx)?)
    };
    let arg_sk = arg_cv
        .as_ref()
        .map(|c| c.str_kind())
        .unwrap_or(StrKind::Text);
    let is_bpchar = arg_sk == StrKind::Bpchar;
    let raw_arg = match &arg_cv {
        Some(c) => Some(canon(&c.to_array(n)?)?),
        None => None,
    };
    let mask_arr = match &spec.cond {
        Some(c) => Some(bool_mask(&eval(c, batch, cx)?, n)?),
        None => None,
    };

    let t0 = raw_arg
        .as_ref()
        .map(|a| canon_type(a.data_type()))
        .unwrap_or(DataType::Null);

    let (kind, out_dt, out_sk) = match spec.func {
        AggFn::CountStar | AggFn::Count => (WinAggKind::Count, DataType::Int64, StrKind::Text),
        AggFn::Sum => match &t0 {
            DataType::Float64 => (WinAggKind::SumF64, DataType::Float64, StrKind::Text),
            DataType::Int64 | DataType::UInt64 | DataType::Boolean | DataType::Null => {
                (WinAggKind::SumI64, DataType::Int64, StrKind::Text)
            }
            other => return Err(format!("sum() is not defined for {}", type_name(other))),
        },
        AggFn::Avg => {
            if !matches!(
                t0,
                DataType::Int64
                    | DataType::UInt64
                    | DataType::Float64
                    | DataType::Boolean
                    | DataType::Null
            ) {
                return Err(format!(
                    "numeric aggregate is not defined for {}",
                    type_name(&t0)
                ));
            }
            (WinAggKind::Avg, DataType::Float64, StrKind::Text)
        }
        AggFn::Min | AggFn::Max => {
            if !ch && t0 == DataType::Boolean {
                return Err(format!(
                    "function {}(boolean) does not exist",
                    if spec.func == AggFn::Min {
                        "min"
                    } else {
                        "max"
                    }
                ));
            }
            let k = if spec.func == AggFn::Min {
                WinAggKind::Min { is_bpchar }
            } else {
                WinAggKind::Max { is_bpchar }
            };
            let sk = if is_str(&t0) { arg_sk } else { StrKind::Text };
            (k, t0.clone(), sk)
        }
        AggFn::BoolAnd | AggFn::BoolOr => {
            let k = if spec.func == AggFn::BoolAnd {
                WinAggKind::BoolAnd
            } else {
                WinAggKind::BoolOr
            };
            (k, DataType::Boolean, StrKind::Text)
        }
        _ => return Err("unsupported window aggregate".into()),
    };

    // Prepare typed input array (cast + permute) even on `n == 0` so cast errors still surface.
    enum TypedCol {
        None,
        I64(Int64Array),
        F64(Float64Array),
        Val(ArrayRef),
        Bool(BooleanArray),
    }

    let sorted_mask: Option<BooleanArray> = match mask_arr {
        Some(m) => {
            let arr: ArrayRef = Arc::new(m);
            let permuted = permute_array(&arr, perm)?;
            Some(permuted.as_boolean().clone())
        }
        None => None,
    };

    let typed_col = match kind {
        WinAggKind::Count => match raw_arg {
            None => TypedCol::None,
            Some(a) => TypedCol::Val(permute_array(&a, perm)?),
        },
        WinAggKind::SumI64 => {
            let a = raw_arg.unwrap();
            let casted = cast_arr(&a, &DataType::Int64)?;
            let permuted = permute_array(&casted, perm)?;
            TypedCol::I64(permuted.as_primitive::<Int64Type>().clone())
        }
        WinAggKind::SumF64 | WinAggKind::Avg => {
            let a = raw_arg.unwrap();
            let casted = cast_arr(&a, &DataType::Float64)?;
            let permuted = permute_array(&casted, perm)?;
            TypedCol::F64(permuted.as_primitive::<Float64Type>().clone())
        }
        WinAggKind::Min { .. } | WinAggKind::Max { .. } => {
            TypedCol::Val(permute_array(&raw_arg.unwrap(), perm)?)
        }
        WinAggKind::BoolAnd | WinAggKind::BoolOr => {
            let a = raw_arg.unwrap();
            let casted = cast_arr(&a, &DataType::Boolean)?;
            let permuted = permute_array(&casted, perm)?;
            TypedCol::Bool(permuted.as_boolean().clone())
        }
    };

    if n == 0 {
        return Ok((new_empty_array(&out_dt), out_sk));
    }

    let row_val = |gpos: usize| -> WinAggVal {
        let mask_ok = sorted_mask
            .as_ref()
            .is_none_or(|m| !m.is_null(gpos) && m.value(gpos));
        if !mask_ok {
            return WinAggVal::identity(kind);
        }
        match (&kind, &typed_col) {
            (WinAggKind::Count, TypedCol::None) => WinAggVal::Count(1),
            (WinAggKind::Count, TypedCol::Val(a)) => {
                if *a.data_type() != DataType::Null && !a.is_null(gpos) {
                    WinAggVal::Count(1)
                } else {
                    WinAggVal::Count(0)
                }
            }
            (WinAggKind::SumI64, TypedCol::I64(a)) => {
                if !a.is_null(gpos) {
                    WinAggVal::SumI64 {
                        sum: a.value(gpos) as i128,
                        seen: true,
                    }
                } else {
                    WinAggVal::identity(kind)
                }
            }
            (WinAggKind::SumF64, TypedCol::F64(a)) => {
                if !a.is_null(gpos) {
                    WinAggVal::SumF64 {
                        sum: a.value(gpos),
                        seen: true,
                    }
                } else {
                    WinAggVal::identity(kind)
                }
            }
            (WinAggKind::Avg, TypedCol::F64(a)) => {
                if !a.is_null(gpos) {
                    WinAggVal::Avg {
                        sum: a.value(gpos),
                        count: 1,
                    }
                } else {
                    WinAggVal::identity(kind)
                }
            }
            (WinAggKind::Min { .. } | WinAggKind::Max { .. }, TypedCol::Val(a)) => {
                WinAggVal::OptVal(val_at(a, gpos))
            }
            (WinAggKind::BoolAnd | WinAggKind::BoolOr, TypedCol::Bool(a)) => {
                if !a.is_null(gpos) {
                    WinAggVal::OptBool(Some(a.value(gpos)))
                } else {
                    WinAggVal::OptBool(None)
                }
            }
            _ => unreachable!(),
        }
    };

    let mut results: Vec<WinAggVal> = Vec::with_capacity(n);
    let _res_guard = MemGuard::new(&cx.budget, n * std::mem::size_of::<WinAggVal>())?;
    let full_part = frame.is_full_partition();

    for (part_idx, &(p_start, p_end)) in partitions.iter().enumerate() {
        let p_len = p_end - p_start;
        if full_part {
            let mut acc = WinAggVal::identity(kind);
            for pos in 0..p_len {
                let rv = row_val(p_start + pos);
                acc = WinAggVal::combine(kind, &acc, &rv)?;
            }
            results.resize(results.len() + p_len, acc);
            continue;
        }

        let bounds = frame.compute_partition_bounds(
            part_idx,
            p_start,
            p_end,
            &peer_bounds[part_idx].0,
            &peer_bounds[part_idx].1,
        );

        // Two-stack queue sliding over `[cur_lo, cur_hi)` within `0..p_len`.
        let mut front: Vec<(WinAggVal, WinAggVal)> = Vec::new();
        let mut back: Vec<WinAggVal> = Vec::new();
        let mut back_agg = WinAggVal::identity(kind);
        let mut cur_lo = 0usize;
        let mut cur_hi = 0usize;

        for (lo, hi) in bounds {
            if lo >= hi {
                results.push(WinAggVal::identity(kind));
                continue;
            }
            if lo >= cur_hi {
                front.clear();
                back.clear();
                back_agg = WinAggVal::identity(kind);
                cur_lo = lo;
                cur_hi = lo;
            }
            while cur_hi < hi {
                let v = row_val(p_start + cur_hi);
                back_agg = WinAggVal::combine(kind, &back_agg, &v)?;
                back.push(v);
                cur_hi += 1;
            }
            while cur_lo < lo {
                if front.is_empty() {
                    while let Some(v) = back.pop() {
                        let s = match front.last() {
                            Some((_, prev)) => WinAggVal::combine(kind, &v, prev)?,
                            None => v.clone(),
                        };
                        front.push((v, s));
                    }
                    back_agg = WinAggVal::identity(kind);
                }
                front.pop();
                cur_lo += 1;
            }
            let agg = match front.last() {
                Some((_, f_agg)) => WinAggVal::combine(kind, f_agg, &back_agg)?,
                None => back_agg.clone(),
            };
            results.push(agg);
        }
    }

    let arr: ArrayRef = match kind {
        WinAggKind::Count => {
            Arc::new(Int64Array::from_iter_values(results.into_iter().map(
                |r| match r {
                    WinAggVal::Count(c) => c,
                    _ => unreachable!(),
                },
            )))
        }
        WinAggKind::SumI64 => {
            let mut out = Vec::with_capacity(results.len());
            for r in results {
                match r {
                    WinAggVal::SumI64 { sum, seen } => {
                        if !null_if_empty || seen {
                            let val =
                                i64::try_from(sum).map_err(|_| "SUM overflowed i64".to_string())?;
                            out.push(Some(val));
                        } else {
                            out.push(None);
                        }
                    }
                    _ => unreachable!(),
                }
            }
            Arc::new(Int64Array::from(out))
        }
        WinAggKind::SumF64 => Arc::new(Float64Array::from_iter(results.into_iter().map(
            |r| match r {
                WinAggVal::SumF64 { sum, seen } => (!null_if_empty || seen).then_some(sum),
                _ => unreachable!(),
            },
        ))),
        WinAggKind::Avg => Arc::new(Float64Array::from_iter(results.into_iter().map(
            |r| match r {
                WinAggVal::Avg { sum, count } => (count > 0).then(|| sum / count as f64),
                _ => unreachable!(),
            },
        ))),
        WinAggKind::Min { .. } | WinAggKind::Max { .. } => {
            let vals: Vec<Option<Val>> = results
                .into_iter()
                .map(|r| match r {
                    WinAggVal::OptVal(v) => v,
                    _ => unreachable!(),
                })
                .collect();
            agg::build_vals(&out_dt, vals)
        }
        WinAggKind::BoolAnd | WinAggKind::BoolOr => Arc::new(BooleanArray::from_iter(
            results.into_iter().map(|r| match r {
                WinAggVal::OptBool(b) => b,
                _ => unreachable!(),
            }),
        )),
    };
    Ok((arr, out_sk))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec_v2::generic::{GenericTelemetry, MemoryBudget};
    use arrow::datatypes::{Field, Schema};

    #[test]
    fn window_sum_i64_uses_i128_and_errors_on_overflow() {
        let a = WinAggVal::SumI64 {
            sum: 5_000_000_000_000_000_000,
            seen: true,
        };
        let b = WinAggVal::SumI64 {
            sum: 5_000_000_000_000_000_000,
            seen: true,
        };
        let c = WinAggVal::SumI64 {
            sum: -5_000_000_000_000_000_000,
            seen: true,
        };
        let mid = WinAggVal::combine(WinAggKind::SumI64, &a, &b).unwrap();
        assert!(matches!(
            mid,
            WinAggVal::SumI64 {
                sum: 10_000_000_000_000_000_000,
                seen: true
            }
        ));
        let back_in_range = WinAggVal::combine(WinAggKind::SumI64, &mid, &c).unwrap();
        assert!(matches!(
            back_in_range,
            WinAggVal::SumI64 {
                sum: 5_000_000_000_000_000_000,
                seen: true
            }
        ));

        // Full end-to-end eval_window_agg check: overflowing output fails cleanly; cancelling values succeed.
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let batch_ov = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(Int64Array::from(vec![
                    5_000_000_000_000_000_000,
                    5_000_000_000_000_000_000,
                ])),
            ],
        )
        .unwrap();
        let spec = AggSpec {
            func: AggFn::Sum,
            args: vec![Expr::Identifier(Ident::new("v"))],
            cond: None,
        };
        let frame_full = FramePlan {
            unit: ResolvedUnit::Rows,
            start: ResolvedBound::UnboundedPreceding,
            end: ResolvedBound::UnboundedFollowing,
            range_asc: true,
            range_keys: RangeKeyData::None,
        };
        let cx = Ctx {
            dialect: SqlDialect::Postgres,
            now_us: 0,
            subq: HashMap::new(),
            budget: Arc::new(MemoryBudget::new(None)),
            telemetry: Arc::new(GenericTelemetry::new()),
            explain_only: false,
        };
        let err = eval_window_agg(&batch_ov, 2, &spec, &frame_full, None, &[(0, 2)], &[], &cx)
            .unwrap_err();
        assert!(err.contains("SUM overflowed i64"), "{err}");

        let batch_ok = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(Int64Array::from(vec![
                    5_000_000_000_000_000_000,
                    5_000_000_000_000_000_000,
                    -5_000_000_000_000_000_000,
                ])),
            ],
        )
        .unwrap();
        let (arr, _) =
            eval_window_agg(&batch_ok, 3, &spec, &frame_full, None, &[(0, 3)], &[], &cx).unwrap();
        let i64a = arr.as_primitive::<Int64Type>();
        assert_eq!(i64a.value(0), 5_000_000_000_000_000_000);
    }
}
