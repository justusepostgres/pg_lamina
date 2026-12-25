//! General vectorized SQL query evaluator for Format v2 tables.
//!
//! Runs whenever the specialized SIMD fast-paths (`exec_v2::plan`) cannot lower a query.
//! Supports arbitrary expressions, ClickHouse aggregates (`countIf`, `uniq`, `argMax`,
//! `quantile`, ...), `GROUP BY [ALL]`, `HAVING`, `DISTINCT`, `ORDER BY`, `LIMIT ... BY`,
//! `LIMIT` / `OFFSET`, CTEs, subqueries, and `UNION [ALL]`.
//!
//! Execution is still columnar and parallel: granules are pruned with the existing
//! primary-key and zone-map indexes, only referenced columns are read, and work chunks
//! run in parallel on the persistent `rayon` worker pool before merging.

pub(crate) mod agg;
pub(crate) mod budget;
pub(crate) mod expr;
pub(crate) mod join;
pub(crate) mod time;
pub(crate) mod window;

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering as AtomOrd},
        Arc,
    },
    time::{SystemTime, UNIX_EPOCH},
};

use arrow::{
    array::{
        Array, ArrayRef, AsArray, BooleanArray, Int32Array, Int64Array, StringArray, UInt32Array,
    },
    compute::kernels::{self, sort},
    datatypes::{DataType, Field, Schema, SchemaRef},
    record_batch::{RecordBatch, RecordBatchOptions},
    row::{RowConverter, SortField},
};
use serde_json::Value;
use sqlparser::ast::{
    AccessExpr, ArrayElemTypeDef, BinaryOperator, CastKind, CharacterLength,
    DataType as SqlDataType, Distinct, ExactNumberInfo, Expr, Function, FunctionArg,
    FunctionArgExpr, FunctionArgumentClause, FunctionArguments, GroupByExpr, GroupByWithModifier,
    HavingBound, Ident, JoinConstraint, JoinOperator, JsonPathElem, LimitClause, ListAggOnOverflow,
    NamedWindowExpr, ObjectName, ObjectNamePart, OneOrManyWithParens, OrderByKind, Query, Select,
    SelectItem, SelectItemQualifiedWildcardKind, SetExpr, SetOperator, SetQuantifier, Subscript,
    TableFactor, TableWithJoins, TimezoneInfo, Value as SqlValue, WildcardAdditionalOptions,
    WindowFrameBound, WindowSpec, WindowType,
};

use self::{
    agg::{canon_args, make_acc, parse_agg, Acc, AggFn, AggSpec},
    budget::{batch_mem_bytes, GenericTelemetry, MemGuard, MemoryBudget},
    expr::{
        ae, apply_str_cast, bool_mask, canonicalize_float_array, cast_arr, common_str_kind,
        common_type, eval, field_with_str_kind, find_col, ident_name, is_aggregate_call, is_str,
        schema_str_kind, trim_bpchar_array, Ctx, InSet, StrKind, SubqVal, CV, R,
    },
};
use crate::{
    dialect::{visit_expr, walk_expr_pre_mut, SqlDialect},
    exec_v2::{
        filter::prune_granules_native,
        plan::{extract_prunable_filter, NativePred},
        pool::run_parallel,
        serialize_batch_to_json, CatalogMap, ExecStats,
    },
    format_v2::{ColType, ColTypeExt},
    provider_v2::V2TableDesc,
};

const GRANULES_PER_CHUNK: usize = 8;
const TOPK_SUBSLICE_ROWS: usize = 2048;

/// Execute a normalized `Query` against `catalog` (0, 1, or N tables), returning JSON rows
/// and execution telemetry (`ExecStats`).
pub(crate) fn execute_query_multi_with_stats(
    query: &Query,
    catalog: &CatalogMap,
    dialect: SqlDialect,
    workers: usize,
    max_memory_bytes: Option<usize>,
) -> R<(Vec<Value>, ExecStats)> {
    let now_us = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0);
    let budget = Arc::new(MemoryBudget::new(max_memory_bytes));
    let telemetry = Arc::new(GenericTelemetry::new());
    let cx = Ctx {
        dialect,
        now_us,
        subq: HashMap::new(),
        budget: Arc::clone(&budget),
        telemetry: Arc::clone(&telemetry),
        explain_only: false,
    };
    let ctes = HashMap::new();
    let batch = eval_query_inner(
        query,
        catalog,
        &ctes,
        &cx,
        workers.clamp(1, crate::MAX_QUERY_WORKERS),
        true,
    )?;
    if batch.num_rows() > crate::exec_v2::MAX_RESULT_ROWS {
        return Err(format!(
            "query returned {} rows, exceeding the {} row limit (add LIMIT or aggregate)",
            batch.num_rows(),
            crate::exec_v2::MAX_RESULT_ROWS
        ));
    }
    let rows = serialize_batch_to_json(&batch)?;
    let stats = telemetry.snapshot(budget.peak_bytes());
    Ok((rows, stats))
}

/// Dry-run plan + granule pruning telemetry for `EXPLAIN` (reads zero `.bin` data blocks).
pub(crate) fn explain_query_multi(
    query: &Query,
    catalog: &CatalogMap,
    dialect: SqlDialect,
) -> R<ExecStats> {
    let now_us = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0);
    let budget = Arc::new(MemoryBudget::new(None));
    let telemetry = Arc::new(GenericTelemetry::new());
    let cx = Ctx {
        dialect,
        now_us,
        subq: HashMap::new(),
        budget,
        telemetry: Arc::clone(&telemetry),
        explain_only: true,
    };
    let ctes = HashMap::new();
    let _ = eval_query_inner(query, catalog, &ctes, &cx, 1, false)?;
    Ok(telemetry.snapshot(0))
}

/// Internal batch execution entrypoint (used by projection materialization / incremental deltas).
pub(crate) fn execute_query_to_batch(
    query: &Query,
    catalog: &CatalogMap,
    dialect: SqlDialect,
    workers: usize,
) -> R<RecordBatch> {
    let now_us = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0);
    let budget = Arc::new(MemoryBudget::new(None));
    let telemetry = Arc::new(GenericTelemetry::new());
    let cx = Ctx {
        dialect,
        now_us,
        subq: HashMap::new(),
        budget,
        telemetry,
        explain_only: false,
    };
    let ctes = HashMap::new();
    eval_query_inner(
        query,
        catalog,
        &ctes,
        &cx,
        workers.clamp(1, crate::MAX_QUERY_WORKERS),
        false,
    )
}

/// Execute a normalized `Query` against `catalog` (0, 1, or N tables) and serialize output rows to JSON.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn execute_query_multi(
    query: &Query,
    catalog: &CatalogMap,
    dialect: SqlDialect,
    workers: usize,
) -> R<Vec<Value>> {
    execute_query_multi_with_stats(query, catalog, dialect, workers, None).map(|(rows, _)| rows)
}

/// Execute a normalized `Query` against a single `desc` and serialize the output rows to JSON.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn execute_query(
    query: &Query,
    desc: &V2TableDesc,
    dialect: SqlDialect,
    workers: usize,
) -> R<Vec<Value>> {
    let mut catalog = CatalogMap::new();
    if !desc.name.is_empty() {
        catalog.insert(desc.name.to_ascii_lowercase(), Arc::new(desc.clone()));
    }
    execute_query_multi(query, &catalog, dialect, workers)
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct LimitSpec {
    pub(super) limit: Option<usize>,
    pub(super) offset: usize,
    pub(super) has_limit_by: bool,
}

#[derive(Clone)]
pub(super) struct SelectOutput {
    pub(super) batch: RecordBatch,
    pub(super) extra: Option<RecordBatch>,
    pub(super) totals: Option<RecordBatch>,
    pub(super) already_sorted: bool,
}

#[derive(Clone)]
pub(super) struct GroupPlanSpec {
    pub(super) items: Vec<Expr>,
    pub(super) with_rollup: bool,
    pub(super) with_totals: bool,
    pub(super) from_all: bool,
}

#[derive(Clone)]
pub(super) enum Input<'a> {
    Table(&'a V2TableDesc),
    Batch(RecordBatch),
    Batches(Vec<RecordBatch>, SchemaRef),
}

impl Input<'_> {
    fn schema(&self) -> SchemaRef {
        match self {
            Input::Table(d) => tagged_table_schema(d),
            Input::Batch(b) => b.schema(),
            Input::Batches(_, s) => s.clone(),
        }
    }
}

pub(super) fn tagged_table_schema(desc: &V2TableDesc) -> SchemaRef {
    let pg_oids = desc.pg_oids_from_parts();
    if !pg_oids.iter().any(|&o| o == 1042 || o == 1043) {
        return desc.schema.clone();
    }
    let fields: Vec<Field> = desc
        .schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| {
            let oid = pg_oids.get(i).copied().unwrap_or(0);
            let mut nf =
                field_with_str_kind(f.name(), f.data_type().clone(), StrKind::from_pg_oid(oid));
            if !f.is_nullable() {
                nf = nf.with_nullable(false);
            }
            nf
        })
        .collect();
    Arc::new(Schema::new(fields))
}

fn tag_batch_pg_oids(batch: RecordBatch, col_indices: &[usize], pg_oids: &[u32]) -> R<RecordBatch> {
    if col_indices.is_empty() || !pg_oids.iter().any(|&o| o == 1042 || o == 1043) {
        return Ok(batch);
    }
    let fields: Vec<Field> = batch
        .schema()
        .fields()
        .iter()
        .enumerate()
        .map(|(pos, f)| {
            let orig_idx = col_indices[pos];
            let oid = pg_oids.get(orig_idx).copied().unwrap_or(0);
            let mut nf =
                field_with_str_kind(f.name(), f.data_type().clone(), StrKind::from_pg_oid(oid));
            if !f.is_nullable() {
                nf = nf.with_nullable(false);
            }
            nf
        })
        .collect();
    let schema = Arc::new(Schema::new(fields));
    RecordBatch::try_new_with_options(
        schema,
        batch.columns().to_vec(),
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(ae)
}

fn parse_limit_spec(query: &Query, cx: &Ctx) -> R<LimitSpec> {
    let Some(lc) = &query.limit_clause else {
        return Ok(LimitSpec::default());
    };
    match lc {
        LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        } => {
            let lim = match limit {
                Some(e) => match const_usize(e, cx) {
                    Ok(v) => Some(v),
                    Err(_) if cx.explain_only => None,
                    Err(err) => return Err(err),
                },
                None => None,
            };
            let off = match offset {
                Some(o) => match const_usize(&o.value, cx) {
                    Ok(v) => v,
                    Err(_) if cx.explain_only => 0,
                    Err(err) => return Err(err),
                },
                None => 0,
            };
            Ok(LimitSpec {
                limit: lim,
                offset: off,
                has_limit_by: !limit_by.is_empty(),
            })
        }
        LimitClause::OffsetCommaLimit { offset, limit } => {
            let off = match const_usize(offset, cx) {
                Ok(v) => v,
                Err(_) if cx.explain_only => 0,
                Err(err) => return Err(err),
            };
            let lim = match const_usize(limit, cx) {
                Ok(v) => Some(v),
                Err(_) if cx.explain_only => None,
                Err(err) => return Err(err),
            };
            Ok(LimitSpec {
                limit: lim,
                offset: off,
                has_limit_by: false,
            })
        }
    }
}

pub(super) fn eval_query(
    query: &Query,
    catalog: &CatalogMap,
    outer_ctes: &HashMap<String, RecordBatch>,
    cx: &Ctx,
    workers: usize,
) -> R<RecordBatch> {
    eval_query_inner(query, catalog, outer_ctes, cx, workers, false)
}

fn eval_query_inner(
    query: &Query,
    catalog: &CatalogMap,
    outer_ctes: &HashMap<String, RecordBatch>,
    cx: &Ctx,
    workers: usize,
    is_top_level: bool,
) -> R<RecordBatch> {
    if query.fetch.is_some() || !query.locks.is_empty() {
        return Err("FETCH / locking clauses are not supported".into());
    }
    cx.budget.check_not_cancelled()?;
    let mut ctes = outer_ctes.clone();
    let mut _cte_guards: Vec<MemGuard<'_>> = Vec::new();
    if let Some(with) = &query.with {
        if with.recursive {
            return Err("WITH RECURSIVE is not supported".into());
        }
        for cte in &with.cte_tables {
            let name = cte.alias.name.value.to_ascii_lowercase();
            let b = eval_query_inner(&cte.query, catalog, &ctes, cx, workers, false)?;
            _cte_guards.push(MemGuard::from_batch(&cx.budget, &b)?);
            ctes.insert(name, b);
        }
    }
    // Pre-compute uncorrelated subqueries appearing in expressions at this query level.
    let mut subq = HashMap::new();
    let mut _subq_guards: Vec<MemGuard<'_>> = Vec::new();
    collect_subqueries(
        query,
        catalog,
        &ctes,
        cx,
        workers,
        &mut subq,
        &mut _subq_guards,
    )?;
    let local_cx = Ctx {
        dialect: cx.dialect,
        now_us: cx.now_us,
        subq,
        budget: Arc::clone(&cx.budget),
        telemetry: Arc::clone(&cx.telemetry),
        explain_only: cx.explain_only,
    };

    let limit_spec = parse_limit_spec(query, &local_cx)?;

    let SelectOutput {
        mut batch,
        extra,
        totals,
        already_sorted,
    } = match query.body.as_ref() {
        SetExpr::Select(s) => eval_select(
            s,
            query,
            catalog,
            &ctes,
            &local_cx,
            workers,
            limit_spec,
            is_top_level,
        )?,
        SetExpr::Query(inner) => SelectOutput {
            batch: eval_query_inner(inner, catalog, &ctes, &local_cx, workers, false)?,
            extra: None,
            totals: None,
            already_sorted: false,
        },
        SetExpr::SetOperation {
            op,
            set_quantifier,
            left,
            right,
        } => {
            if !matches!(op, SetOperator::Union) {
                return Err(format!("set operator {op} is not supported yet"));
            }
            let l = eval_setexpr(left, catalog, &ctes, &local_cx, workers)?;
            let l_guard = MemGuard::from_batch(&local_cx.budget, &l)?;
            let r = eval_setexpr(right, catalog, &ctes, &local_cx, workers)?;
            let r_guard = MemGuard::from_batch(&local_cx.budget, &r)?;
            let mut combined = union_batches(l, r)?;
            drop(l_guard);
            drop(r_guard);
            let mut comb_guard = MemGuard::from_batch(&local_cx.budget, &combined)?;
            if !matches!(
                set_quantifier,
                SetQuantifier::All | SetQuantifier::AllByName
            ) {
                combined = distinct_batch(&combined, &local_cx)?;
                comb_guard.resize(batch_mem_bytes(&combined))?;
            }
            drop(comb_guard);
            SelectOutput {
                batch: combined,
                extra: None,
                totals: None,
                already_sorted: false,
            }
        }
        other => return Err(format!("unsupported query body: {other}")),
    };

    let mut _out_guard = MemGuard::from_batch(&local_cx.budget, &batch)?;
    let mut _extra_guard = extra
        .as_ref()
        .map(|eb| MemGuard::from_batch(&local_cx.budget, eb))
        .transpose()?;

    if local_cx.explain_only {
        // Validate ORDER BY / LIMIT BY expressions on the empty schema batch without materializing.
        if let Some(ob) = &query.order_by {
            let _ = sort_indices_limit(&batch, extra.as_ref(), ob, &local_cx, None)?;
        }
        if !limit_by_exprs(query).is_empty() {
            let per = limit_spec
                .limit
                .ok_or("LIMIT ... BY requires a numeric limit")?;
            let _ = apply_limit_by(
                &batch,
                extra.as_ref(),
                limit_by_exprs(query),
                per,
                limit_spec.offset,
                &local_cx,
            )?;
        }
        return Ok(batch);
    }

    // For non-SELECT bodies (or SELECTs without pre-sorted streaming Top-K), handle
    // ORDER BY / LIMIT BY / LIMIT / OFFSET here.
    let mut extra = extra;
    if let Some(ob) = &query.order_by {
        if !already_sorted {
            let top_k_lim = match (limit_spec.limit, limit_spec.has_limit_by) {
                (Some(l), false) => Some(l.saturating_add(limit_spec.offset)),
                _ => None,
            };
            let idx = sort_indices_limit(&batch, extra.as_ref(), ob, &local_cx, top_k_lim)?;
            let new_batch = take_batch(&batch, &idx)?;
            let new_guard = MemGuard::from_batch(&local_cx.budget, &new_batch)?;
            drop(_out_guard);
            batch = new_batch;
            _out_guard = new_guard;
            if let Some(eb) = extra {
                let new_eb = take_batch(&eb, &idx)?;
                let new_eg = MemGuard::from_batch(&local_cx.budget, &new_eb)?;
                drop(_extra_guard);
                extra = Some(new_eb);
                _extra_guard = Some(new_eg);
            }
        }
    }

    if let Some(lc) = &query.limit_clause {
        match lc {
            LimitClause::LimitOffset { limit_by, .. } => {
                if !limit_by.is_empty() {
                    let per = limit_spec
                        .limit
                        .ok_or("LIMIT ... BY requires a numeric limit")?;
                    let new_batch = apply_limit_by(
                        &batch,
                        extra.as_ref(),
                        limit_by,
                        per,
                        limit_spec.offset,
                        &local_cx,
                    )?;
                    let new_guard = MemGuard::from_batch(&local_cx.budget, &new_batch)?;
                    drop(_out_guard);
                    batch = new_batch;
                    _out_guard = new_guard;
                } else {
                    batch = slice_batch(&batch, limit_spec.offset, limit_spec.limit);
                }
            }
            LimitClause::OffsetCommaLimit { .. } => {
                batch = slice_batch(&batch, limit_spec.offset, limit_spec.limit);
            }
        }
    }

    if let Some(tot) = totals {
        batch = if batch.schema() == tot.schema() {
            concat_all(&[batch, tot])?
        } else {
            union_batches(batch, tot)?
        };
    }

    Ok(batch)
}

fn eval_setexpr(
    se: &SetExpr,
    catalog: &CatalogMap,
    ctes: &HashMap<String, RecordBatch>,
    cx: &Ctx,
    workers: usize,
) -> R<RecordBatch> {
    let q = Query {
        with: None,
        body: Box::new(se.clone()),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: vec![],
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: vec![],
    };
    eval_query(&q, catalog, ctes, cx, workers)
}

fn collect_expr_subqueries(e: &Expr, found: &mut Vec<(bool, Query)>) {
    visit_expr(e, &mut |node| {
        match node {
            Expr::InSubquery { subquery, .. } => found.push((true, (**subquery).clone())),
            Expr::Subquery(subquery) => found.push((false, (**subquery).clone())),
            _ => {}
        }
        true
    });
}

fn collect_tf_join_subqueries(tf: &TableFactor, found: &mut Vec<(bool, Query)>) {
    if let TableFactor::NestedJoin {
        table_with_joins, ..
    } = tf
    {
        collect_twj_join_subqueries(table_with_joins, found);
    }
}

fn collect_twj_join_subqueries(twj: &TableWithJoins, found: &mut Vec<(bool, Query)>) {
    collect_tf_join_subqueries(&twj.relation, found);
    for j in &twj.joins {
        collect_tf_join_subqueries(&j.relation, found);
        let constraint = match &j.join_operator {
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
                collect_expr_subqueries(match_condition, found);
                Some(constraint)
            }
            JoinOperator::CrossApply
            | JoinOperator::OuterApply
            | JoinOperator::ArrayJoin
            | JoinOperator::LeftArrayJoin
            | JoinOperator::InnerArrayJoin => None,
        };
        if let Some(JoinConstraint::On(e)) = constraint {
            collect_expr_subqueries(e, found);
        }
    }
}

fn collect_subqueries<'a>(
    query: &Query,
    catalog: &CatalogMap,
    ctes: &HashMap<String, RecordBatch>,
    cx: &'a Ctx,
    workers: usize,
    out: &mut HashMap<(bool, Query), SubqVal>,
    guards: &mut Vec<MemGuard<'a>>,
) -> R<()> {
    let mut found: Vec<(bool, Query)> = Vec::new();
    if let SetExpr::Select(s) = query.body.as_ref() {
        for item in &s.projection {
            match item {
                SelectItem::UnnamedExpr(e)
                | SelectItem::ExprWithAlias { expr: e, .. }
                | SelectItem::ExprWithAliases { expr: e, .. } => {
                    collect_expr_subqueries(e, &mut found);
                }
                _ => {}
            }
        }
        for twj in &s.from {
            collect_twj_join_subqueries(twj, &mut found);
        }
        if let Some(e) = &s.prewhere {
            collect_expr_subqueries(e, &mut found);
        }
        if let Some(e) = &s.selection {
            collect_expr_subqueries(e, &mut found);
        }
        match &s.group_by {
            GroupByExpr::Expressions(v, mods) => {
                for e in v {
                    collect_expr_subqueries(e, &mut found);
                }
                for m in mods {
                    if let GroupByWithModifier::GroupingSets(e) = m {
                        collect_expr_subqueries(e, &mut found);
                    }
                }
            }
            GroupByExpr::All(mods) => {
                for m in mods {
                    if let GroupByWithModifier::GroupingSets(e) = m {
                        collect_expr_subqueries(e, &mut found);
                    }
                }
            }
        }
        if let Some(e) = &s.having {
            collect_expr_subqueries(e, &mut found);
        }
        for nw in &s.named_window {
            if let NamedWindowExpr::WindowSpec(ws) = &nw.1 {
                for e in &ws.partition_by {
                    collect_expr_subqueries(e, &mut found);
                }
                for o in &ws.order_by {
                    collect_expr_subqueries(&o.expr, &mut found);
                }
                if let Some(frame) = &ws.window_frame {
                    for bound in [&frame.start_bound]
                        .into_iter()
                        .chain(frame.end_bound.iter())
                    {
                        if let WindowFrameBound::Preceding(Some(e))
                        | WindowFrameBound::Following(Some(e)) = bound
                        {
                            collect_expr_subqueries(e, &mut found);
                        }
                    }
                }
            }
        }
    }
    if let Some(ob) = &query.order_by {
        if let OrderByKind::Expressions(exprs) = &ob.kind {
            for o in exprs {
                collect_expr_subqueries(&o.expr, &mut found);
            }
        }
    }
    if let Some(lc) = &query.limit_clause {
        match lc {
            LimitClause::LimitOffset {
                limit,
                offset,
                limit_by,
            } => {
                if let Some(e) = limit {
                    collect_expr_subqueries(e, &mut found);
                }
                if let Some(o) = offset {
                    collect_expr_subqueries(&o.value, &mut found);
                }
                for e in limit_by {
                    collect_expr_subqueries(e, &mut found);
                }
            }
            LimitClause::OffsetCommaLimit { offset, limit } => {
                collect_expr_subqueries(offset, &mut found);
                collect_expr_subqueries(limit, &mut found);
            }
        }
    }
    for (is_set, sq) in found {
        let key = (is_set, sq);
        if out.contains_key(&key) {
            continue;
        }
        let b = eval_query_inner(&key.1, catalog, ctes, cx, workers, false)?;
        if b.num_columns() != 1 {
            return Err("subquery must return exactly one column".into());
        }
        let col = b.column(0).clone();
        let sk = schema_str_kind(b.schema_ref(), 0);
        if is_set {
            let inset = Arc::new(InSet::from_array_with_kind(&col, sk)?);
            guards.push(MemGuard::new(&cx.budget, inset.estimated_bytes())?);
            out.insert(key, SubqVal::Set(inset));
        } else {
            if b.num_rows() > 1 {
                return Err("scalar subquery returned more than one row".into());
            }
            let val = if b.num_rows() == 0 {
                arrow::array::new_null_array(col.data_type(), 1)
            } else {
                col.slice(0, 1)
            };
            guards.push(MemGuard::new(&cx.budget, val.get_array_memory_size())?);
            out.insert(key, SubqVal::Scalar(val, sk));
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------
// SELECT evaluation
// ---------------------------------------------------------------------------------------

pub(super) fn limit_by_exprs(query: &Query) -> &[Expr] {
    match &query.limit_clause {
        Some(LimitClause::LimitOffset { limit_by, .. }) => limit_by.as_slice(),
        _ => &[],
    }
}

pub(super) fn unquote_ident(ident: &Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_ascii_lowercase()
    }
}

struct QualScope {
    has_from: bool,
    is_cte: bool,
    from_schema: Option<String>,
    tbl_name: Option<String>,
    from_alias: Option<String>,
}

impl QualScope {
    fn check_parts(&self, parts: &[Ident]) -> R<()> {
        if !self.has_from {
            return Err(format!(
                "missing FROM-clause entry for '{}'",
                parts
                    .iter()
                    .map(|p| p.value.as_str())
                    .collect::<Vec<_>>()
                    .join(".")
            ));
        }
        let ok = match parts {
            [_col] => true,
            [qual, _col] => {
                let q = unquote_ident(qual);
                match &self.from_alias {
                    Some(a) => q == *a,
                    None => self.tbl_name.as_deref() == Some(q.as_str()),
                }
            }
            [sch, tbl, _col] => {
                if self.from_alias.is_some() || self.is_cte {
                    false
                } else {
                    let s = unquote_ident(sch);
                    let t = unquote_ident(tbl);
                    self.tbl_name.as_deref() == Some(t.as_str())
                        && self.from_schema.as_deref().unwrap_or("public") == s.as_str()
                }
            }
            _ => false,
        };
        if ok {
            Ok(())
        } else {
            Err(format!(
                "missing FROM-clause entry for qualifier in '{}'",
                parts
                    .iter()
                    .map(|p| p.value.as_str())
                    .collect::<Vec<_>>()
                    .join(".")
            ))
        }
    }

    fn validate_expr(&self, e: &Expr) -> R<()> {
        let mut err: Option<String> = None;
        visit_expr(e, &mut |node| {
            if err.is_some() {
                return false;
            }
            if let Expr::CompoundIdentifier(parts) = node {
                if let Err(msg) = self.check_parts(parts) {
                    err = Some(msg);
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
}

fn validate_select_qualifiers(select: &Select, query: &Query, scope: &QualScope) -> R<()> {
    for item in &select.projection {
        match item {
            SelectItem::UnnamedExpr(e)
            | SelectItem::ExprWithAlias { expr: e, .. }
            | SelectItem::ExprWithAliases { expr: e, .. } => scope.validate_expr(e)?,
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(obj), _) => {
                let mut parts: Vec<Ident> =
                    obj.0.iter().filter_map(|p| p.as_ident().cloned()).collect();
                parts.push(Ident::new("_"));
                scope.check_parts(&parts)?;
            }
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::Expr(e), _) => {
                scope.validate_expr(e)?;
            }
            SelectItem::Wildcard(_) => {}
        }
    }
    if let Some(e) = &select.prewhere {
        scope.validate_expr(e)?;
    }
    if let Some(e) = &select.selection {
        scope.validate_expr(e)?;
    }
    match &select.group_by {
        GroupByExpr::Expressions(v, mods) => {
            for e in v {
                scope.validate_expr(e)?;
            }
            for m in mods {
                if let GroupByWithModifier::GroupingSets(e) = m {
                    scope.validate_expr(e)?;
                }
            }
        }
        GroupByExpr::All(mods) => {
            for m in mods {
                if let GroupByWithModifier::GroupingSets(e) = m {
                    scope.validate_expr(e)?;
                }
            }
        }
    }
    if let Some(e) = &select.having {
        scope.validate_expr(e)?;
    }
    if let Some(ob) = &query.order_by {
        if let OrderByKind::Expressions(exprs) = &ob.kind {
            for oe in exprs {
                scope.validate_expr(&oe.expr)?;
            }
        }
    }
    if let Some(lc) = &query.limit_clause {
        match lc {
            LimitClause::LimitOffset {
                limit,
                offset,
                limit_by,
            } => {
                if let Some(e) = limit {
                    scope.validate_expr(e)?;
                }
                if let Some(o) = offset {
                    scope.validate_expr(&o.value)?;
                }
                for e in limit_by {
                    scope.validate_expr(e)?;
                }
            }
            LimitClause::OffsetCommaLimit { offset, limit } => {
                scope.validate_expr(offset)?;
                scope.validate_expr(limit)?;
            }
        }
    }
    for nw in &select.named_window {
        if let NamedWindowExpr::WindowSpec(ws) = &nw.1 {
            for e in &ws.partition_by {
                scope.validate_expr(e)?;
            }
            for o in &ws.order_by {
                scope.validate_expr(&o.expr)?;
            }
            if let Some(frame) = &ws.window_frame {
                for bound in [&frame.start_bound]
                    .into_iter()
                    .chain(frame.end_bound.iter())
                {
                    if let WindowFrameBound::Preceding(Some(e))
                    | WindowFrameBound::Following(Some(e)) = bound
                    {
                        scope.validate_expr(e)?;
                    }
                }
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn eval_select(
    select: &Select,
    query: &Query,
    catalog: &CatalogMap,
    ctes: &HashMap<String, RecordBatch>,
    cx: &Ctx,
    workers: usize,
    limit_spec: LimitSpec,
    is_top_level: bool,
) -> R<SelectOutput> {
    if select.top.is_some()
        || select.into.is_some()
        || select.qualify.is_some()
        || !select.lateral_views.is_empty()
    {
        return Err("TOP / INTO / QUALIFY / LATERAL VIEW are not supported".into());
    }

    let needs_join = select.from.len() > 1
        || select.from.first().is_some_and(|twj| {
            !twj.joins.is_empty() || matches!(twj.relation, TableFactor::NestedJoin { .. })
        });
    if needs_join {
        return join::eval_joined_select(
            select,
            query,
            catalog,
            ctes,
            cx,
            workers,
            limit_spec,
            is_top_level,
        );
    }

    // Resolve FROM source (optional -> 1 dummy row for `SELECT 1 + 1`).
    let mut _derived_guard: Option<MemGuard<'_>> = None;
    let (input, qual_scope) = if select.from.is_empty() {
        let b = RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(1)),
        )
        .map_err(ae)?;
        (
            Input::Batch(b),
            QualScope {
                has_from: false,
                is_cte: false,
                from_schema: None,
                tbl_name: None,
                from_alias: None,
            },
        )
    } else {
        match &select.from[0].relation {
            TableFactor::Table {
                name, alias, args, ..
            } => {
                if args.is_some() {
                    return Err("table functions are not supported".into());
                }
                if name.0.len() > 2 {
                    return Err(format!("invalid table name '{name}'"));
                }
                let from_schema = if name.0.len() == 2 {
                    Some(
                        name.0[0]
                            .as_ident()
                            .map(unquote_ident)
                            .ok_or_else(|| format!("invalid table name '{name}'"))?,
                    )
                } else {
                    None
                };
                let tbl_ident = name
                    .0
                    .last()
                    .and_then(|p| p.as_ident())
                    .ok_or_else(|| format!("invalid table name '{name}'"))?;
                let tbl_lc = tbl_ident.value.to_ascii_lowercase();
                let tbl_name = unquote_ident(tbl_ident);
                let from_alias = alias.as_ref().map(|a| unquote_ident(&a.name));
                let is_cte = from_schema.is_none() && ctes.contains_key(&tbl_lc);
                let input = if is_cte {
                    Input::Batch(ctes.get(&tbl_lc).unwrap().clone())
                } else if let Some(desc) = catalog.get(&tbl_lc) {
                    Input::Table(desc.as_ref())
                } else {
                    return Err(format!("unknown table '{tbl_lc}'"));
                };
                (
                    input,
                    QualScope {
                        has_from: true,
                        is_cte,
                        from_schema,
                        tbl_name: Some(tbl_name),
                        from_alias,
                    },
                )
            }
            TableFactor::Derived {
                subquery, alias, ..
            } => {
                let b = eval_query_inner(subquery, catalog, ctes, cx, workers, false)?;
                _derived_guard = Some(MemGuard::from_batch(&cx.budget, &b)?);
                (
                    Input::Batch(b),
                    QualScope {
                        has_from: true,
                        is_cte: true,
                        from_schema: None,
                        tbl_name: None,
                        from_alias: alias.as_ref().map(|a| unquote_ident(&a.name)),
                    },
                )
            }
            other => return Err(format!("unsupported FROM clause: {other}")),
        }
    };

    validate_select_qualifiers(select, query, &qual_scope)?;

    let schema = input.schema();
    let mut proj = expand_projection(&select.projection, &schema)?;
    let aliases = collect_alias_map(&proj);

    // ClickHouse allows SELECT aliases inside WHERE / GROUP BY / HAVING / ORDER BY.
    let mut filter_expr = select.selection.clone();
    if let Some(pre) = &select.prewhere {
        filter_expr = Some(match filter_expr {
            Some(w) => Expr::BinaryOp {
                left: Box::new(pre.clone()),
                op: BinaryOperator::And,
                right: Box::new(w),
            },
            None => pre.clone(),
        });
    }
    if let Some(fe) = &mut filter_expr {
        window::reject_windows_in_expr(fe, "WHERE")?;
        reject_grouping_in_expr(fe, "WHERE")?;
        if cx.dialect.is_clickhouse() {
            substitute_aliases(fe, &aliases, &schema);
        }
    }
    if let Some(h) = &select.having {
        window::reject_windows_in_expr(h, "HAVING")?;
    }
    if let Some(lc) = &query.limit_clause {
        match lc {
            LimitClause::LimitOffset { limit, offset, .. } => {
                if let Some(l) = limit {
                    window::reject_windows_in_expr(l, "LIMIT")?;
                    reject_grouping_in_expr(l, "LIMIT")?;
                }
                if let Some(o) = offset {
                    window::reject_windows_in_expr(&o.value, "OFFSET")?;
                    reject_grouping_in_expr(&o.value, "OFFSET")?;
                }
            }
            LimitClause::OffsetCommaLimit { offset, limit } => {
                window::reject_windows_in_expr(offset, "OFFSET")?;
                reject_grouping_in_expr(offset, "OFFSET")?;
                window::reject_windows_in_expr(limit, "LIMIT")?;
                reject_grouping_in_expr(limit, "LIMIT")?;
            }
        }
    }

    let is_distinct = match &select.distinct {
        Some(Distinct::Distinct) => true,
        Some(Distinct::All) | None => false,
        Some(Distinct::On(_)) => return Err("DISTINCT ON is not supported yet".into()),
    };

    let mut named_windows = window::resolve_named_windows(&select.named_window)?;
    window::validate_named_windows(&named_windows)?;
    validate_no_grouping_in_named_windows(&named_windows)?;
    if cx.dialect.is_clickhouse() {
        for ws in named_windows.values_mut() {
            window::subst_aliases_in_window_spec(ws, &mut |ex| {
                substitute_aliases(ex, &aliases, &schema)
            });
        }
        for (e, _) in &mut proj {
            window::subst_aliases_in_window_calls(e, &mut |ex| {
                substitute_aliases(ex, &aliases, &schema)
            });
        }
    }
    validate_named_window_cols(&named_windows, &schema)?;
    for (e, _) in &mut proj {
        window::inline_named_windows_in_expr(e, &named_windows)?;
        window::validate_no_window_in_aggs(e)?;
        validate_no_grouping_in_aggs(e)?;
    }
    let order_aliases = collect_alias_map(&proj);
    if let Some(h) = &select.having {
        window::validate_no_window_in_aggs(h)?;
        validate_no_grouping_in_aggs(h)?;
    }
    if let Some(ob) = &query.order_by {
        if let OrderByKind::Expressions(list) = &ob.kind {
            for o in list {
                window::validate_no_window_in_aggs(&o.expr)?;
                validate_no_grouping_in_aggs(&o.expr)?;
            }
        }
    }
    let limit_by = limit_by_exprs(query);
    for e in limit_by {
        window::validate_no_window_in_aggs(e)?;
        validate_no_grouping_in_aggs(e)?;
    }

    let has_agg = proj.iter().any(|(e, _)| contains_agg(e))
        || select.having.as_ref().is_some_and(contains_agg);
    let (group_spec, has_group) =
        parse_group_by_raw(&select.group_by, &proj, cx.dialect.is_clickhouse())?;

    let order_has_window = query.order_by.as_ref().is_some_and(|ob| match &ob.kind {
        OrderByKind::Expressions(list) => list.iter().any(|o| window::contains_window(&o.expr)),
        _ => false,
    });
    let has_window = proj.iter().any(|(e, _)| window::contains_window(e))
        || order_has_window
        || limit_by.iter().any(window::contains_window);

    if has_group || has_agg {
        exec_grouped(
            &input,
            filter_expr.as_ref(),
            &proj,
            &group_spec,
            has_group,
            select.having.as_ref(),
            query.order_by.as_ref(),
            limit_by,
            &aliases,
            &order_aliases,
            &named_windows,
            is_distinct,
            true,
            cx,
            workers,
        )
    } else {
        if let Some(h) = &select.having {
            reject_grouping_in_expr(h, "HAVING")?;
        }
        reject_grouping_in_named_windows(&named_windows)?;
        if has_window {
            exec_project_windowed(
                &input,
                filter_expr.as_ref(),
                &proj,
                query.order_by.as_ref(),
                limit_by,
                &order_aliases,
                &named_windows,
                is_distinct,
                true,
                cx,
                workers,
            )
        } else {
            exec_project(
                &input,
                filter_expr.as_ref(),
                &proj,
                query.order_by.as_ref(),
                limit_by,
                &order_aliases,
                is_distinct,
                true,
                limit_spec,
                is_top_level,
                cx,
                workers,
            )
        }
    }
}

fn expand_projection(items: &[SelectItem], schema: &Schema) -> R<Vec<(Expr, String)>> {
    let mut out = Vec::new();
    for item in items {
        match item {
            SelectItem::Wildcard(opts) | SelectItem::QualifiedWildcard(_, opts) => {
                let except = wildcard_except(opts);
                for f in schema.fields() {
                    if !except.contains(&f.name().to_ascii_lowercase()) {
                        out.push((Expr::Identifier(Ident::new(f.name())), f.name().clone()));
                    }
                }
            }
            SelectItem::UnnamedExpr(e) => out.push((e.clone(), default_col_name(e))),
            SelectItem::ExprWithAlias { expr, alias } => {
                out.push((expr.clone(), alias.value.clone()))
            }
            SelectItem::ExprWithAliases { expr, aliases } => {
                let name = aliases
                    .first()
                    .map(|a| a.value.clone())
                    .unwrap_or_else(|| default_col_name(expr));
                out.push((expr.clone(), name))
            }
        }
    }
    if out.is_empty() {
        return Err("SELECT list cannot be empty".into());
    }
    Ok(out)
}

pub(super) fn wildcard_except(opts: &WildcardAdditionalOptions) -> BTreeSet<String> {
    let mut s = BTreeSet::new();
    if let Some(ex) = &opts.opt_except {
        s.insert(ex.first_element.value.to_ascii_lowercase());
        for i in &ex.additional_elements {
            s.insert(i.value.to_ascii_lowercase());
        }
    }
    s
}

pub(super) fn default_col_name(e: &Expr) -> String {
    match e {
        Expr::Identifier(i) => i.value.clone(),
        Expr::CompoundIdentifier(v) => v.last().map(|i| i.value.clone()).unwrap_or_default(),
        other => other.to_string(),
    }
}

pub(super) fn collect_alias_map(proj: &[(Expr, String)]) -> HashMap<String, Expr> {
    let mut m = HashMap::new();
    for (e, name) in proj {
        m.entry(name.to_ascii_lowercase())
            .or_insert_with(|| e.clone());
    }
    m
}

pub(super) fn build_out_map(
    proj: &[(Expr, String)],
    source_schema: Option<&Schema>,
    is_ch: Option<bool>,
) -> HashMap<String, Option<usize>> {
    let mut m: HashMap<String, Option<usize>> = HashMap::new();
    for (idx, (e, name)) in proj.iter().enumerate() {
        let k = name.to_ascii_lowercase();
        match m.get_mut(&k) {
            Some(slot) => {
                if let Some(prev_idx) = *slot {
                    if norm_expr_for_dialect(&proj[prev_idx].0, source_schema, is_ch)
                        != norm_expr_for_dialect(e, source_schema, is_ch)
                    {
                        *slot = None;
                    }
                }
            }
            None => {
                m.insert(k, Some(idx));
            }
        }
    }
    m
}

pub(super) fn unwrap_nested(mut e: &Expr) -> &Expr {
    while let Expr::Nested(inner) = e {
        e = inner;
    }
    e
}

/// Structural AST key for expression equivalence matching (`Eq`/`Hash`/`Ord` on
/// `sqlparser::ast::Expr` ignore `Span` and `AttachedToken` while preserving full
/// tree structure and operator precedence).
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub(crate) struct CanonicalExpr(Expr);

pub(super) fn norm_expr_dialect(e: &Expr, is_ch: Option<bool>) -> CanonicalExpr {
    norm_expr_for_dialect(e, None, is_ch)
}

#[cfg_attr(not(test), allow(dead_code))]
pub(super) fn norm_expr(e: &Expr) -> CanonicalExpr {
    norm_expr_for_dialect(e, None, None)
}

pub(crate) fn norm_expr_for_dialect(
    e: &Expr,
    source_schema: Option<&Schema>,
    is_ch: Option<bool>,
) -> CanonicalExpr {
    let mut out = e.clone();
    normalize_expr_in_place(&mut out, source_schema, is_ch);
    CanonicalExpr(out)
}

fn normalize_single_table_qualifiers(node: &mut Expr, source_schema: Option<&Schema>) {
    if let Some(schema) = source_schema {
        if let Expr::CompoundIdentifier(parts) = node {
            if let Some(last) = parts.last() {
                let col = last.value.to_ascii_lowercase();
                if find_col(schema, &col).is_some() {
                    *node = Expr::Identifier(Ident::new(col));
                }
            }
        }
    }
}

pub(crate) fn is_pg_quoted_typname(s: &str) -> bool {
    matches!(
        s,
        "bool"
            | "int2"
            | "int4"
            | "int8"
            | "float4"
            | "float8"
            | "numeric"
            | "date"
            | "text"
            | "varchar"
            | "bpchar"
            | "timestamp"
            | "timestamptz"
    )
}

fn normalize_data_type_in_place(dt: &mut SqlDataType, is_ch: Option<bool>) {
    match dt {
        SqlDataType::Bool | SqlDataType::Boolean => {
            *dt = SqlDataType::Boolean;
        }
        SqlDataType::SmallInt(w) | SqlDataType::Int2(w) => {
            *dt = SqlDataType::SmallInt(*w);
        }
        SqlDataType::Int16 => {
            *dt = SqlDataType::SmallInt(None);
        }
        SqlDataType::Int(w)
        | SqlDataType::Integer(w)
        | SqlDataType::Int4(w)
        | SqlDataType::MediumInt(w) => {
            *dt = SqlDataType::Int(*w);
        }
        SqlDataType::Int32 => {
            *dt = SqlDataType::Int(None);
        }
        SqlDataType::BigInt(w) => {
            *dt = SqlDataType::BigInt(*w);
        }
        SqlDataType::Int64 => {
            *dt = SqlDataType::BigInt(None);
        }
        SqlDataType::Int8(None) => match is_ch {
            Some(false) => *dt = SqlDataType::BigInt(None),
            Some(true) => *dt = SqlDataType::TinyInt(None),
            None => {}
        },
        SqlDataType::Float32 | SqlDataType::Real | SqlDataType::Float4 => {
            *dt = SqlDataType::Float4;
        }
        SqlDataType::Float64 | SqlDataType::Float8 | SqlDataType::DoublePrecision => {
            *dt = SqlDataType::Float8;
        }
        SqlDataType::Double(ExactNumberInfo::None) | SqlDataType::Float(ExactNumberInfo::None) => {
            *dt = SqlDataType::Float8;
        }
        SqlDataType::Float(ExactNumberInfo::Precision(p)) if (1..=24).contains(p) => {
            *dt = SqlDataType::Float4;
        }
        SqlDataType::Float(ExactNumberInfo::Precision(p)) if (25..=53).contains(p) => {
            *dt = SqlDataType::Float8;
        }
        SqlDataType::Decimal(info) | SqlDataType::Dec(info) | SqlDataType::Numeric(info) => {
            let norm_info = match *info {
                ExactNumberInfo::Precision(p) => ExactNumberInfo::PrecisionAndScale(p, 0),
                other => other,
            };
            *dt = SqlDataType::Numeric(norm_info);
        }
        SqlDataType::Date | SqlDataType::Date32 => {
            *dt = SqlDataType::Date;
        }
        SqlDataType::Text | SqlDataType::String(None) => {
            *dt = SqlDataType::Text;
        }
        SqlDataType::Varchar(cl)
        | SqlDataType::CharacterVarying(cl)
        | SqlDataType::CharVarying(cl) => {
            *dt = SqlDataType::Varchar(*cl);
        }
        SqlDataType::Char(cl) | SqlDataType::Character(cl) => {
            *dt = match cl {
                None => SqlDataType::Char(Some(CharacterLength::IntegerLength {
                    length: 1,
                    unit: None,
                })),
                Some(c) => SqlDataType::Char(Some(*c)),
            };
        }
        SqlDataType::Timestamp(p, TimezoneInfo::WithoutTimeZone) => {
            *dt = SqlDataType::Timestamp(*p, TimezoneInfo::None);
        }
        SqlDataType::Timestamp(p, TimezoneInfo::Tz) => {
            *dt = SqlDataType::Timestamp(*p, TimezoneInfo::WithTimeZone);
        }
        SqlDataType::Time(p, TimezoneInfo::WithoutTimeZone) => {
            *dt = SqlDataType::Time(*p, TimezoneInfo::None);
        }
        SqlDataType::Time(p, TimezoneInfo::Tz) => {
            *dt = SqlDataType::Time(*p, TimezoneInfo::WithTimeZone);
        }
        SqlDataType::Custom(name, mods) => {
            for part in &mut name.0 {
                if let ObjectNamePart::Identifier(id) = part {
                    if id.quote_style.is_none() {
                        *id = Ident::new(id.value.to_ascii_lowercase());
                    }
                }
            }
            if name.0.len() == 1 {
                if let Some(id) = name.0[0].as_ident() {
                    let unquoted = id.quote_style.is_none();
                    // Quoted PostgreSQL catalog type names (e.g. `"int4"`, `"bpchar"`) match
                    // their unquoted equivalents, whereas quoted `"char"` (OID 18 internal char)
                    // and SQL keywords / uppercase quoted names stay distinct.
                    let allow_pg_quoted =
                        id.quote_style == Some('"') && is_pg_quoted_typname(id.value.as_str());
                    if (unquoted || allow_pg_quoted) && mods.is_empty() {
                        let mapped = match id.value.as_str() {
                            "bool" | "boolean" => Some(SqlDataType::Boolean),
                            "tinyint" => Some(SqlDataType::TinyInt(None)),
                            "smallint" | "int2" | "int16" => Some(SqlDataType::SmallInt(None)),
                            "int" | "integer" | "int4" | "int32" | "mediumint" => {
                                Some(SqlDataType::Int(None))
                            }
                            "bigint" | "int64" | "long" => Some(SqlDataType::BigInt(None)),
                            "int8" => match is_ch {
                                Some(false) => Some(SqlDataType::BigInt(None)),
                                Some(true) => Some(SqlDataType::TinyInt(None)),
                                None => Some(SqlDataType::Int8(None)),
                            },
                            "uint8" => Some(SqlDataType::UInt8),
                            "uint16" => Some(SqlDataType::UInt16),
                            "uint32" => Some(SqlDataType::UInt32),
                            "uint64" => Some(SqlDataType::UInt64),
                            "float32" | "real" | "float4" => Some(SqlDataType::Float4),
                            "float" | "float64" | "double" | "double precision" | "float8" => {
                                Some(SqlDataType::Float8)
                            }
                            "numeric" | "decimal" | "dec" => {
                                Some(SqlDataType::Numeric(ExactNumberInfo::None))
                            }
                            "date" | "date32" => Some(SqlDataType::Date),
                            "text" | "string" => Some(SqlDataType::Text),
                            "varchar" | "character varying" | "char varying" => {
                                Some(SqlDataType::Varchar(None))
                            }
                            "bpchar" => Some(SqlDataType::Custom(
                                ObjectName::from(vec![Ident::new("bpchar")]),
                                vec![],
                            )),
                            "char" | "character" => {
                                Some(SqlDataType::Char(Some(CharacterLength::IntegerLength {
                                    length: 1,
                                    unit: None,
                                })))
                            }
                            "uuid" => Some(SqlDataType::Uuid),
                            "timestamptz" | "timestamp with time zone" => {
                                Some(SqlDataType::Timestamp(None, TimezoneInfo::WithTimeZone))
                            }
                            "timestamp" | "timestamp without time zone" => {
                                Some(SqlDataType::Timestamp(None, TimezoneInfo::None))
                            }
                            "datetime" => Some(SqlDataType::Datetime(None)),
                            _ => None,
                        };
                        if let Some(new_dt) = mapped {
                            *dt = new_dt;
                        }
                    } else if (unquoted || allow_pg_quoted) && mods.len() == 1 {
                        let arg = mods[0].trim();
                        let mapped = match id.value.as_str() {
                            "timestamptz" | "timestamp with time zone" => {
                                arg.parse::<u64>().ok().map(|p| {
                                    SqlDataType::Timestamp(Some(p), TimezoneInfo::WithTimeZone)
                                })
                            }
                            "timestamp" | "timestamp without time zone" => arg
                                .parse::<u64>()
                                .ok()
                                .map(|p| SqlDataType::Timestamp(Some(p), TimezoneInfo::None)),
                            "float" => match arg.parse::<u64>() {
                                Ok(p) if (1..=24).contains(&p) => Some(SqlDataType::Float4),
                                Ok(p) if (25..=53).contains(&p) => Some(SqlDataType::Float8),
                                _ => None,
                            },
                            "numeric" | "decimal" | "dec" => arg.parse::<u64>().ok().map(|p| {
                                SqlDataType::Numeric(ExactNumberInfo::PrecisionAndScale(p, 0))
                            }),
                            "varchar" | "character varying" | "char varying" => {
                                arg.parse::<u64>().ok().filter(|&n| n >= 1).map(|n| {
                                    SqlDataType::Varchar(Some(CharacterLength::IntegerLength {
                                        length: n,
                                        unit: None,
                                    }))
                                })
                            }
                            "char" | "character" | "bpchar" => {
                                arg.parse::<u64>().ok().filter(|&n| n >= 1).map(|n| {
                                    SqlDataType::Char(Some(CharacterLength::IntegerLength {
                                        length: n,
                                        unit: None,
                                    }))
                                })
                            }
                            _ => None,
                        };
                        if let Some(new_dt) = mapped {
                            *dt = new_dt;
                        }
                    } else if (unquoted || allow_pg_quoted)
                        && mods.len() == 2
                        && matches!(id.value.as_str(), "numeric" | "decimal" | "dec")
                    {
                        if let (Ok(p), Ok(s)) =
                            (mods[0].trim().parse::<u64>(), mods[1].trim().parse::<i64>())
                        {
                            *dt = SqlDataType::Numeric(ExactNumberInfo::PrecisionAndScale(p, s));
                        }
                    }
                }
            }
        }
        SqlDataType::Nullable(inner) | SqlDataType::LowCardinality(inner) => {
            normalize_data_type_in_place(inner, is_ch);
        }
        SqlDataType::Array(elem) => match elem {
            ArrayElemTypeDef::None => {}
            ArrayElemTypeDef::AngleBracket(t)
            | ArrayElemTypeDef::SquareBracket(t, _)
            | ArrayElemTypeDef::Parenthesis(t) => normalize_data_type_in_place(t, is_ch),
        },
        SqlDataType::Map(k, v) => {
            normalize_data_type_in_place(k, is_ch);
            normalize_data_type_in_place(v, is_ch);
        }
        SqlDataType::Tuple(fields) | SqlDataType::Struct(fields, _) => {
            for f in fields {
                normalize_data_type_in_place(&mut f.field_type, is_ch);
            }
        }
        SqlDataType::Nested(cols) => {
            for c in cols {
                normalize_data_type_in_place(&mut c.data_type, is_ch);
            }
        }
        SqlDataType::Union(fields) => {
            for f in fields {
                normalize_data_type_in_place(&mut f.field_type, is_ch);
            }
        }
        _ => {}
    }
}

fn normalize_function_arg_expr_in_place(
    fae: &mut FunctionArgExpr,
    source_schema: Option<&Schema>,
    is_ch: Option<bool>,
) {
    match fae {
        FunctionArgExpr::Expr(x) => normalize_expr_in_place(x, source_schema, is_ch),
        FunctionArgExpr::QualifiedWildcard(_)
        | FunctionArgExpr::Wildcard
        | FunctionArgExpr::WildcardWithOptions(_) => {}
    }
}

fn normalize_function_arg_in_place(
    arg: &mut FunctionArg,
    source_schema: Option<&Schema>,
    is_ch: Option<bool>,
) {
    match arg {
        FunctionArg::Unnamed(fae) => {
            normalize_function_arg_expr_in_place(fae, source_schema, is_ch);
        }
        FunctionArg::Named { name, arg: fae, .. } => {
            *name = Ident::new(name.value.to_ascii_lowercase());
            normalize_function_arg_expr_in_place(fae, source_schema, is_ch);
        }
        FunctionArg::ExprNamed { name, arg: fae, .. } => {
            normalize_expr_in_place(name, source_schema, is_ch);
            normalize_function_arg_expr_in_place(fae, source_schema, is_ch);
        }
    }
}

fn normalize_function_arguments_in_place(
    args: &mut FunctionArguments,
    source_schema: Option<&Schema>,
    is_ch: Option<bool>,
) {
    match args {
        FunctionArguments::None => {}
        FunctionArguments::Subquery(q) => normalize_query_in_place(q, is_ch),
        FunctionArguments::List(l) => {
            for a in &mut l.args {
                normalize_function_arg_in_place(a, source_schema, is_ch);
            }
            for c in &mut l.clauses {
                match c {
                    FunctionArgumentClause::IgnoreOrRespectNulls(_)
                    | FunctionArgumentClause::Separator(_)
                    | FunctionArgumentClause::JsonNullClause(_)
                    | FunctionArgumentClause::JsonReturningClause(_) => {}
                    FunctionArgumentClause::OrderBy(obs) => {
                        for o in obs {
                            normalize_expr_in_place(&mut o.expr, source_schema, is_ch);
                        }
                    }
                    FunctionArgumentClause::Limit(e) => {
                        normalize_expr_in_place(e, source_schema, is_ch);
                    }
                    FunctionArgumentClause::OnOverflow(ListAggOnOverflow::Error) => {}
                    FunctionArgumentClause::OnOverflow(ListAggOnOverflow::Truncate {
                        filler,
                        with_count: _,
                    }) => {
                        if let Some(e) = filler {
                            normalize_expr_in_place(e, source_schema, is_ch);
                        }
                    }
                    FunctionArgumentClause::Having(HavingBound(_, e)) => {
                        normalize_expr_in_place(e, source_schema, is_ch);
                    }
                }
            }
        }
    }
}

fn normalize_window_spec_in_place(
    ws: &mut WindowSpec,
    source_schema: Option<&Schema>,
    is_ch: Option<bool>,
) {
    if let Some(wn) = &mut ws.window_name {
        *wn = Ident::new(unquote_ident(wn));
    }
    for e in &mut ws.partition_by {
        normalize_expr_in_place(e, source_schema, is_ch);
    }
    for o in &mut ws.order_by {
        normalize_expr_in_place(&mut o.expr, source_schema, is_ch);
    }
    if let Some(frame) = &mut ws.window_frame {
        for bound in [&mut frame.start_bound]
            .into_iter()
            .chain(frame.end_bound.iter_mut())
        {
            match bound {
                WindowFrameBound::CurrentRow
                | WindowFrameBound::Preceding(None)
                | WindowFrameBound::Following(None) => {}
                WindowFrameBound::Preceding(Some(e)) | WindowFrameBound::Following(Some(e)) => {
                    normalize_expr_in_place(e, source_schema, is_ch);
                }
            }
        }
    }
}

fn normalize_function_in_place(
    f: &mut Function,
    source_schema: Option<&Schema>,
    is_ch: Option<bool>,
) {
    for p in &mut f.name.0 {
        match p {
            ObjectNamePart::Identifier(id) => {
                *id = Ident::new(id.value.to_ascii_lowercase());
            }
            ObjectNamePart::Function(fp) => {
                fp.name = Ident::new(fp.name.value.to_ascii_lowercase());
                for a in &mut fp.args {
                    normalize_function_arg_in_place(a, source_schema, is_ch);
                }
            }
        }
    }
    normalize_function_arguments_in_place(&mut f.parameters, source_schema, is_ch);
    normalize_function_arguments_in_place(&mut f.args, source_schema, is_ch);
    if let Some(flt) = &mut f.filter {
        normalize_expr_in_place(flt, source_schema, is_ch);
    }
    for o in &mut f.within_group {
        normalize_expr_in_place(&mut o.expr, source_schema, is_ch);
    }
    if let Some(over) = &mut f.over {
        match over {
            WindowType::NamedWindow(id) => {
                *id = Ident::new(unquote_ident(id));
            }
            WindowType::WindowSpec(ws) => {
                normalize_window_spec_in_place(ws, source_schema, is_ch);
            }
        }
    }
}

fn normalize_tf_in_place(tf: &mut TableFactor, is_ch: Option<bool>) {
    match tf {
        TableFactor::Table {
            args, with_hints, ..
        } => {
            if let Some(a) = args {
                for fa in &mut a.args {
                    normalize_function_arg_in_place(fa, None, is_ch);
                }
            }
            for e in with_hints {
                normalize_expr_in_place(e, None, is_ch);
            }
        }
        TableFactor::Derived { subquery, .. } => normalize_query_in_place(subquery, is_ch),
        TableFactor::TableFunction { expr, .. } => normalize_expr_in_place(expr, None, is_ch),
        TableFactor::Function { args, .. } => {
            for a in args {
                normalize_function_arg_in_place(a, None, is_ch);
            }
        }
        TableFactor::UNNEST { array_exprs, .. } => {
            for e in array_exprs {
                normalize_expr_in_place(e, None, is_ch);
            }
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => normalize_twj_in_place(table_with_joins, is_ch),
        TableFactor::JsonTable { json_expr, .. } => normalize_expr_in_place(json_expr, None, is_ch),
        TableFactor::OpenJsonTable { json_expr, .. } => {
            normalize_expr_in_place(json_expr, None, is_ch);
        }
        TableFactor::Pivot { table, .. }
        | TableFactor::Unpivot { table, .. }
        | TableFactor::MatchRecognize { table, .. } => normalize_tf_in_place(table, is_ch),
        TableFactor::SemanticView {
            dimensions,
            metrics,
            facts,
            where_clause,
            ..
        } => {
            for e in dimensions {
                normalize_expr_in_place(e, None, is_ch);
            }
            for e in metrics {
                normalize_expr_in_place(e, None, is_ch);
            }
            for e in facts {
                normalize_expr_in_place(e, None, is_ch);
            }
            if let Some(e) = where_clause {
                normalize_expr_in_place(e, None, is_ch);
            }
        }
        TableFactor::XmlTable { .. } => {}
    }
}

fn normalize_twj_in_place(twj: &mut TableWithJoins, is_ch: Option<bool>) {
    normalize_tf_in_place(&mut twj.relation, is_ch);
    for j in &mut twj.joins {
        normalize_tf_in_place(&mut j.relation, is_ch);
        let constraint = match &mut j.join_operator {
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
                normalize_expr_in_place(match_condition, None, is_ch);
                Some(constraint)
            }
            JoinOperator::CrossApply
            | JoinOperator::OuterApply
            | JoinOperator::ArrayJoin
            | JoinOperator::LeftArrayJoin
            | JoinOperator::InnerArrayJoin => None,
        };
        if let Some(JoinConstraint::On(e)) = constraint {
            normalize_expr_in_place(e, None, is_ch);
        }
    }
}

fn normalize_set_expr_in_place(se: &mut SetExpr, is_ch: Option<bool>) {
    match se {
        SetExpr::Select(s) => {
            for item in &mut s.projection {
                match item {
                    SelectItem::UnnamedExpr(e)
                    | SelectItem::ExprWithAlias { expr: e, .. }
                    | SelectItem::ExprWithAliases { expr: e, .. } => {
                        normalize_expr_in_place(e, None, is_ch);
                    }
                    SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::Expr(e), _) => {
                        normalize_expr_in_place(e, None, is_ch);
                    }
                    SelectItem::QualifiedWildcard(
                        SelectItemQualifiedWildcardKind::ObjectName(_),
                        _,
                    )
                    | SelectItem::Wildcard(_) => {}
                }
            }
            for twj in &mut s.from {
                normalize_twj_in_place(twj, is_ch);
            }
            for lv in &mut s.lateral_views {
                normalize_expr_in_place(&mut lv.lateral_view, None, is_ch);
            }
            if let Some(e) = &mut s.prewhere {
                normalize_expr_in_place(e, None, is_ch);
            }
            if let Some(e) = &mut s.selection {
                normalize_expr_in_place(e, None, is_ch);
            }
            match &mut s.group_by {
                GroupByExpr::Expressions(v, mods) => {
                    for e in v {
                        normalize_expr_in_place(e, None, is_ch);
                    }
                    for m in mods {
                        if let GroupByWithModifier::GroupingSets(e) = m {
                            normalize_expr_in_place(e, None, is_ch);
                        }
                    }
                }
                GroupByExpr::All(mods) => {
                    for m in mods {
                        if let GroupByWithModifier::GroupingSets(e) = m {
                            normalize_expr_in_place(e, None, is_ch);
                        }
                    }
                }
            }
            for e in &mut s.cluster_by {
                normalize_expr_in_place(e, None, is_ch);
            }
            for e in &mut s.distribute_by {
                normalize_expr_in_place(e, None, is_ch);
            }
            for o in &mut s.sort_by {
                normalize_expr_in_place(&mut o.expr, None, is_ch);
            }
            if let Some(e) = &mut s.having {
                normalize_expr_in_place(e, None, is_ch);
            }
            for nw in &mut s.named_window {
                match &mut nw.1 {
                    NamedWindowExpr::WindowSpec(ws) => {
                        normalize_window_spec_in_place(ws, None, is_ch);
                    }
                    NamedWindowExpr::NamedWindow(id) => {
                        *id = Ident::new(unquote_ident(id));
                    }
                }
            }
            if let Some(e) = &mut s.qualify {
                normalize_expr_in_place(e, None, is_ch);
            }
        }
        SetExpr::Query(inner) => normalize_query_in_place(inner, is_ch),
        SetExpr::SetOperation { left, right, .. } => {
            normalize_set_expr_in_place(left, is_ch);
            normalize_set_expr_in_place(right, is_ch);
        }
        SetExpr::Values(vals) => {
            for row in &mut vals.rows {
                for e in &mut row.content {
                    normalize_expr_in_place(e, None, is_ch);
                }
            }
        }
        SetExpr::Insert(_)
        | SetExpr::Update(_)
        | SetExpr::Delete(_)
        | SetExpr::Merge(_)
        | SetExpr::Table(_) => {}
    }
}

fn normalize_query_in_place(q: &mut Query, is_ch: Option<bool>) {
    if let Some(with) = &mut q.with {
        for cte in &mut with.cte_tables {
            normalize_query_in_place(&mut cte.query, is_ch);
        }
    }
    normalize_set_expr_in_place(&mut q.body, is_ch);
    if let Some(ob) = &mut q.order_by {
        if let OrderByKind::Expressions(exprs) = &mut ob.kind {
            for o in exprs {
                normalize_expr_in_place(&mut o.expr, None, is_ch);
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
                    normalize_expr_in_place(e, None, is_ch);
                }
                if let Some(o) = offset {
                    normalize_expr_in_place(&mut o.value, None, is_ch);
                }
                for e in limit_by {
                    normalize_expr_in_place(e, None, is_ch);
                }
            }
            LimitClause::OffsetCommaLimit { offset, limit } => {
                normalize_expr_in_place(offset, None, is_ch);
                normalize_expr_in_place(limit, None, is_ch);
            }
        }
    }
}

/// Exhaustively canonicalize `node` in-place: strip all `Expr::Nested` wrappers at every depth,
/// collapse valid single-table column qualifiers when `source_schema` is `Some`, normalize
/// identifier/function-name casing, and canonicalize `CastKind` / equivalent SQL `DataType`
/// aliases. Intentionally omits any `_ =>` wildcard on `Expr`.
fn normalize_expr_in_place(node: &mut Expr, source_schema: Option<&Schema>, is_ch: Option<bool>) {
    while matches!(node, Expr::Nested(_)) {
        let Expr::Nested(inner) = std::mem::replace(node, Expr::Identifier(Ident::new(""))) else {
            unreachable!();
        };
        *node = *inner;
    }
    normalize_single_table_qualifiers(node, source_schema);
    match node {
        Expr::Identifier(id) => {
            *id = Ident::new(id.value.to_ascii_lowercase());
        }
        Expr::CompoundIdentifier(parts) => {
            if parts.len() == 1 {
                let col = parts[0].value.to_ascii_lowercase();
                *node = Expr::Identifier(Ident::new(col));
            } else if let Some((last, quals)) = parts.split_last_mut() {
                for q in quals {
                    *q = Ident::new(unquote_ident(q));
                }
                *last = Ident::new(last.value.to_ascii_lowercase());
            }
        }
        Expr::CompoundFieldAccess { root, access_chain } => {
            normalize_expr_in_place(root, source_schema, is_ch);
            for acc in access_chain {
                match acc {
                    AccessExpr::Dot(e) => normalize_expr_in_place(e, source_schema, is_ch),
                    AccessExpr::Subscript(sub) => match sub {
                        Subscript::Index { index } => {
                            normalize_expr_in_place(index, source_schema, is_ch);
                        }
                        Subscript::Slice {
                            lower_bound,
                            upper_bound,
                            stride,
                        } => {
                            if let Some(e) = lower_bound {
                                normalize_expr_in_place(e, source_schema, is_ch);
                            }
                            if let Some(e) = upper_bound {
                                normalize_expr_in_place(e, source_schema, is_ch);
                            }
                            if let Some(e) = stride {
                                normalize_expr_in_place(e, source_schema, is_ch);
                            }
                        }
                    },
                }
            }
        }
        Expr::JsonAccess { value, path } => {
            normalize_expr_in_place(value, source_schema, is_ch);
            for elem in &mut path.path {
                match elem {
                    JsonPathElem::Dot { .. } => {}
                    JsonPathElem::Bracket { key } | JsonPathElem::ColonBracket { key } => {
                        normalize_expr_in_place(key, source_schema, is_ch);
                    }
                }
            }
        }
        Expr::IsFalse(e)
        | Expr::IsNotFalse(e)
        | Expr::IsTrue(e)
        | Expr::IsNotTrue(e)
        | Expr::IsNull(e)
        | Expr::IsNotNull(e)
        | Expr::IsUnknown(e)
        | Expr::IsNotUnknown(e)
        | Expr::OuterJoin(e)
        | Expr::Prior(e) => {
            normalize_expr_in_place(e, source_schema, is_ch);
        }
        Expr::IsDistinctFrom(a, b)
        | Expr::IsNotDistinctFrom(a, b)
        | Expr::Position { expr: a, r#in: b } => {
            normalize_expr_in_place(a, source_schema, is_ch);
            normalize_expr_in_place(b, source_schema, is_ch);
        }
        Expr::IsNormalized { expr, .. } => {
            normalize_expr_in_place(expr, source_schema, is_ch);
        }
        Expr::InList { expr, list, .. } => {
            normalize_expr_in_place(expr, source_schema, is_ch);
            for e in list {
                normalize_expr_in_place(e, source_schema, is_ch);
            }
        }
        Expr::InSubquery { expr, subquery, .. } => {
            normalize_expr_in_place(expr, source_schema, is_ch);
            normalize_query_in_place(subquery, is_ch);
        }
        Expr::InUnnest {
            expr, array_expr, ..
        } => {
            normalize_expr_in_place(expr, source_schema, is_ch);
            normalize_expr_in_place(array_expr, source_schema, is_ch);
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            normalize_expr_in_place(expr, source_schema, is_ch);
            normalize_expr_in_place(low, source_schema, is_ch);
            normalize_expr_in_place(high, source_schema, is_ch);
        }
        Expr::BinaryOp { left, right, .. }
        | Expr::AnyOp { left, right, .. }
        | Expr::AllOp { left, right, .. } => {
            normalize_expr_in_place(left, source_schema, is_ch);
            normalize_expr_in_place(right, source_schema, is_ch);
        }
        Expr::Like { expr, pattern, .. }
        | Expr::ILike { expr, pattern, .. }
        | Expr::SimilarTo { expr, pattern, .. }
        | Expr::RLike { expr, pattern, .. } => {
            normalize_expr_in_place(expr, source_schema, is_ch);
            normalize_expr_in_place(pattern, source_schema, is_ch);
        }
        Expr::Cast {
            kind,
            expr,
            data_type,
            format,
            ..
        } => {
            if matches!(kind, CastKind::DoubleColon) && format.is_none() {
                *kind = CastKind::Cast;
            }
            normalize_data_type_in_place(data_type, is_ch);
            normalize_expr_in_place(expr, source_schema, is_ch);
        }
        Expr::UnaryOp { expr, .. }
        | Expr::Extract { expr, .. }
        | Expr::Ceil { expr, .. }
        | Expr::Floor { expr, .. }
        | Expr::Collate { expr, .. } => {
            normalize_expr_in_place(expr, source_schema, is_ch);
        }
        Expr::Convert {
            expr,
            data_type,
            styles,
            ..
        } => {
            if let Some(dt) = data_type {
                normalize_data_type_in_place(dt, is_ch);
            }
            normalize_expr_in_place(expr, source_schema, is_ch);
            for s in styles {
                normalize_expr_in_place(s, source_schema, is_ch);
            }
        }
        Expr::AtTimeZone {
            timestamp,
            time_zone,
        } => {
            normalize_expr_in_place(timestamp, source_schema, is_ch);
            normalize_expr_in_place(time_zone, source_schema, is_ch);
        }
        Expr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            normalize_expr_in_place(expr, source_schema, is_ch);
            if let Some(e) = substring_from {
                normalize_expr_in_place(e, source_schema, is_ch);
            }
            if let Some(e) = substring_for {
                normalize_expr_in_place(e, source_schema, is_ch);
            }
        }
        Expr::Trim {
            expr,
            trim_what,
            trim_characters,
            ..
        } => {
            normalize_expr_in_place(expr, source_schema, is_ch);
            if let Some(e) = trim_what {
                normalize_expr_in_place(e, source_schema, is_ch);
            }
            if let Some(chars) = trim_characters {
                for e in chars {
                    normalize_expr_in_place(e, source_schema, is_ch);
                }
            }
        }
        Expr::Overlay {
            expr,
            overlay_what,
            overlay_from,
            overlay_for,
        } => {
            normalize_expr_in_place(expr, source_schema, is_ch);
            normalize_expr_in_place(overlay_what, source_schema, is_ch);
            normalize_expr_in_place(overlay_from, source_schema, is_ch);
            if let Some(e) = overlay_for {
                normalize_expr_in_place(e, source_schema, is_ch);
            }
        }
        Expr::Nested(_) => {
            unreachable!("Expr::Nested already unwrapped above");
        }
        Expr::Prefixed { value, .. } => {
            normalize_expr_in_place(value, source_schema, is_ch);
        }
        Expr::Function(f) => {
            normalize_function_in_place(f, source_schema, is_ch);
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                normalize_expr_in_place(op, source_schema, is_ch);
            }
            for cw in conditions {
                normalize_expr_in_place(&mut cw.condition, source_schema, is_ch);
                normalize_expr_in_place(&mut cw.result, source_schema, is_ch);
            }
            if let Some(el) = else_result {
                normalize_expr_in_place(el, source_schema, is_ch);
            }
        }
        Expr::Exists { subquery, .. } | Expr::Subquery(subquery) => {
            normalize_query_in_place(subquery, is_ch);
        }
        Expr::GroupingSets(groups) | Expr::Cube(groups) | Expr::Rollup(groups) => {
            for g in groups {
                for e in g {
                    normalize_expr_in_place(e, source_schema, is_ch);
                }
            }
        }
        Expr::Tuple(elems) => {
            for e in elems {
                normalize_expr_in_place(e, source_schema, is_ch);
            }
        }
        Expr::Struct { values, .. } => {
            for e in values {
                normalize_expr_in_place(e, source_schema, is_ch);
            }
        }
        Expr::Named { expr, name } => {
            normalize_expr_in_place(expr, source_schema, is_ch);
            *name = Ident::new(name.value.to_ascii_lowercase());
        }
        Expr::Dictionary(fields) => {
            for df in fields {
                normalize_expr_in_place(&mut df.value, source_schema, is_ch);
            }
        }
        Expr::Map(m) => {
            for entry in &mut m.entries {
                normalize_expr_in_place(&mut entry.key, source_schema, is_ch);
                normalize_expr_in_place(&mut entry.value, source_schema, is_ch);
            }
        }
        Expr::Array(arr) => {
            for e in &mut arr.elem {
                normalize_expr_in_place(e, source_schema, is_ch);
            }
        }
        Expr::Interval(iv) => {
            normalize_expr_in_place(&mut iv.value, source_schema, is_ch);
        }
        Expr::Lambda(lam) => {
            match &mut lam.params {
                OneOrManyWithParens::One(p) => {
                    p.name = Ident::new(p.name.value.to_ascii_lowercase());
                    if let Some(dt) = &mut p.data_type {
                        normalize_data_type_in_place(dt, is_ch);
                    }
                }
                OneOrManyWithParens::Many(ps) => {
                    for p in ps {
                        p.name = Ident::new(p.name.value.to_ascii_lowercase());
                        if let Some(dt) = &mut p.data_type {
                            normalize_data_type_in_place(dt, is_ch);
                        }
                    }
                }
            }
            normalize_expr_in_place(&mut lam.body, source_schema, is_ch);
        }
        Expr::MemberOf(mo) => {
            normalize_expr_in_place(&mut mo.value, source_schema, is_ch);
            normalize_expr_in_place(&mut mo.array, source_schema, is_ch);
        }
        Expr::TypedString(ts) => {
            normalize_data_type_in_place(&mut ts.data_type, is_ch);
        }
        Expr::Value(_)
        | Expr::MatchAgainst { .. }
        | Expr::Wildcard(_)
        | Expr::QualifiedWildcard(_, _) => {}
    }
}

fn parse_positional_ordinal(e: &Expr, proj_len: usize, clause: &str) -> R<Option<usize>> {
    match unwrap_nested(e) {
        Expr::Value(v) => {
            if let SqlValue::Number(s, _) = &v.value {
                if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) {
                    let ord = s.parse::<usize>().ok().filter(|&n| n >= 1 && n <= proj_len);
                    return match ord {
                        Some(n) => Ok(Some(n)),
                        None => Err(format!(
                            "{clause} position {s} is not in select list (1..={proj_len})"
                        )),
                    };
                }
            }
            Ok(None)
        }
        Expr::UnaryOp {
            op: sqlparser::ast::UnaryOperator::Minus,
            expr: inner,
        } => {
            if let Expr::Value(v) = unwrap_nested(inner) {
                if let SqlValue::Number(s, _) = &v.value {
                    if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) {
                        return Err(format!(
                            "{clause} position -{s} is not in select list (1..={proj_len})"
                        ));
                    }
                }
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

pub(super) struct DistinctOrderPlan {
    extras: Vec<(Expr, String)>,
}

impl DistinctOrderPlan {
    pub(super) fn prepare(
        resolved_proj: &[(Expr, String)],
        resolved_order_by: &[Expr],
        resolved_limit_by: &[Expr],
        source_schema: Option<&Schema>,
        is_clickhouse: bool,
    ) -> R<Self> {
        let out_map = build_out_map(resolved_proj, source_schema, Some(is_clickhouse));
        let mut proj_by_norm: HashMap<CanonicalExpr, usize> =
            HashMap::with_capacity(resolved_proj.len());
        for (idx, (e, _)) in resolved_proj.iter().enumerate() {
            proj_by_norm
                .entry(norm_expr_for_dialect(e, source_schema, Some(is_clickhouse)))
                .or_insert(idx);
        }
        let mut extras = Vec::new();
        for (i, e) in resolved_order_by.iter().enumerate() {
            if let Some(rewritten) = rewrite_distinct_expr(
                e,
                "ORDER BY",
                true,
                resolved_proj.len(),
                &out_map,
                &proj_by_norm,
                source_schema,
                is_clickhouse,
            )? {
                extras.push((rewritten, format!("__ord_{i}")));
            }
        }
        for (i, e) in resolved_limit_by.iter().enumerate() {
            if let Some(rewritten) = rewrite_distinct_expr(
                e,
                "LIMIT BY",
                false,
                resolved_proj.len(),
                &out_map,
                &proj_by_norm,
                source_schema,
                is_clickhouse,
            )? {
                extras.push((rewritten, format!("__lby_{i}")));
            }
        }
        Ok(Self { extras })
    }

    pub(super) fn eval(&self, distinct_out: &RecordBatch, cx: &Ctx) -> R<Option<RecordBatch>> {
        if self.extras.is_empty() {
            return Ok(None);
        }
        let proj_fields: Vec<Field> = distinct_out
            .schema()
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| {
                let sk = schema_str_kind(distinct_out.schema_ref(), i);
                let mut nf = field_with_str_kind(format!("__proj_{i}"), f.data_type().clone(), sk);
                if !f.is_nullable() {
                    nf = nf.with_nullable(false);
                }
                nf
            })
            .collect();
        let proj_batch = RecordBatch::try_new_with_options(
            Arc::new(Schema::new(proj_fields)),
            distinct_out.columns().to_vec(),
            &RecordBatchOptions::new().with_row_count(Some(distinct_out.num_rows())),
        )
        .map_err(ae)?;
        let extra_batch = eval_projection_batch(&self.extras, &proj_batch, cx)?;
        Ok(Some(extra_batch))
    }
}

#[allow(clippy::too_many_arguments)]
fn rewrite_distinct_expr(
    e: &Expr,
    clause_label: &str,
    allow_positional: bool,
    proj_len: usize,
    out_map: &HashMap<String, Option<usize>>,
    proj_by_norm: &HashMap<CanonicalExpr, usize>,
    source_schema: Option<&Schema>,
    is_clickhouse: bool,
) -> R<Option<Expr>> {
    let distinct_err = || {
        if clause_label == "LIMIT BY" {
            "for SELECT DISTINCT, LIMIT BY expressions must appear in select list".to_string()
        } else {
            "for SELECT DISTINCT, ORDER BY expressions must appear in select list".to_string()
        }
    };
    if allow_positional && parse_positional_ordinal(e, proj_len, clause_label)?.is_some() {
        return Ok(None);
    }
    if let Expr::Identifier(id) = unwrap_nested(e) {
        let k = id.value.to_ascii_lowercase();
        if let Some(slot) = out_map.get(&k) {
            return match slot {
                Some(idx) => Ok(Some(Expr::Identifier(Ident::new(format!("__proj_{idx}"))))),
                None => Err(format!("{clause_label} \"{}\" is ambiguous", id.value)),
            };
        }
    }
    let mut cloned = e.clone();
    let mut err: Option<String> = None;
    walk_expr_pre_mut(&mut cloned, &mut |node| {
        if err.is_some() {
            return false;
        }
        if let Some(&idx) = proj_by_norm.get(&norm_expr_for_dialect(
            node,
            source_schema,
            Some(is_clickhouse),
        )) {
            *node = Expr::Identifier(Ident::new(format!("__proj_{idx}")));
            return false;
        }
        if let Expr::Identifier(id) = node {
            let k = id.value.to_ascii_lowercase();
            let allow_out_alias =
                is_clickhouse || source_schema.is_none_or(|s| find_col(s, &k).is_none());
            if allow_out_alias {
                if let Some(slot) = out_map.get(&k) {
                    match slot {
                        Some(idx) => {
                            *node = Expr::Identifier(Ident::new(format!("__proj_{idx}")));
                            return false;
                        }
                        None => {
                            err = Some(format!("{clause_label} \"{}\" is ambiguous", id.value));
                            return false;
                        }
                    }
                }
            }
        }
        true
    });
    if let Some(msg) = err {
        return Err(msg);
    }
    let mut bad = false;
    visit_expr(&cloned, &mut |node| {
        if bad {
            return false;
        }
        match node {
            Expr::Function(f) if f.over.is_some() || is_aggregate_call(f) => {
                bad = true;
                return false;
            }
            Expr::CompoundIdentifier(_) => {
                bad = true;
                return false;
            }
            Expr::Identifier(id) if !id.value.starts_with("__proj_") => {
                bad = true;
                return false;
            }
            _ => {}
        }
        true
    });
    if bad {
        return Err(distinct_err());
    }
    Ok(Some(cloned))
}

fn validate_named_window_cols(named: &HashMap<String, WindowSpec>, schema: &Schema) -> R<()> {
    let check_expr = |e: &Expr| -> R<()> {
        let mut err: Option<String> = None;
        visit_expr(e, &mut |node| {
            if err.is_some() {
                return false;
            }
            if let Some(name) = ident_name(node) {
                if find_col(schema, name).is_none() {
                    err = Some(format!("unknown column '{name}'"));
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
    };
    for ws in named.values() {
        for e in &ws.partition_by {
            check_expr(e)?;
        }
        for o in &ws.order_by {
            check_expr(&o.expr)?;
        }
        if let Some(frame) = &ws.window_frame {
            for bound in [&frame.start_bound]
                .into_iter()
                .chain(frame.end_bound.iter())
            {
                if let WindowFrameBound::Preceding(Some(e)) | WindowFrameBound::Following(Some(e)) =
                    bound
                {
                    check_expr(e)?;
                }
            }
        }
    }
    Ok(())
}

fn validate_grouped_named_windows(
    named: &HashMap<String, WindowSpec>,
    key_map: &HashMap<CanonicalExpr, usize>,
    schema: &Schema,
    source_schema: Option<&Schema>,
    aliases: &HashMap<String, Expr>,
    is_ch: bool,
) -> R<()> {
    let select_aliases = is_ch.then_some((aliases, schema));
    let check_expr = |e: &Expr| -> R<()> {
        let mut err: Option<String> = None;
        visit_expr(e, &mut |node| {
            if err.is_some() {
                return false;
            }
            if let Expr::Function(f) = node {
                if is_grouping_call(f) {
                    if let Err(msg) = validate_and_resolve_grouping(
                        f,
                        key_map,
                        source_schema,
                        select_aliases,
                        is_ch,
                    ) {
                        err = Some(msg);
                    }
                    return false;
                }
                if is_aggregate_call(f) {
                    if let Err(msg) = parse_agg(f) {
                        err = Some(msg);
                        return false;
                    }
                    // Verify columns inside aggregate args/filter/within_group exist in schema.
                    if let FunctionArguments::List(l) = &f.args {
                        for a in &l.args {
                            match a {
                                FunctionArg::Unnamed(FunctionArgExpr::Expr(x))
                                | FunctionArg::Named {
                                    arg: FunctionArgExpr::Expr(x),
                                    ..
                                }
                                | FunctionArg::ExprNamed {
                                    arg: FunctionArgExpr::Expr(x),
                                    ..
                                } => {
                                    visit_expr(x, &mut |inner| {
                                        if err.is_some() {
                                            return false;
                                        }
                                        if let Some(name) = ident_name(inner) {
                                            if find_col(schema, name).is_none() {
                                                err = Some(format!("unknown column '{name}'"));
                                                return false;
                                            }
                                        }
                                        true
                                    });
                                }
                                _ => {}
                            }
                        }
                    }
                    if let Some(flt) = &f.filter {
                        visit_expr(flt, &mut |inner| {
                            if err.is_some() {
                                return false;
                            }
                            if let Some(name) = ident_name(inner) {
                                if find_col(schema, name).is_none() {
                                    err = Some(format!("unknown column '{name}'"));
                                    return false;
                                }
                            }
                            true
                        });
                    }
                    for o in &f.within_group {
                        visit_expr(&o.expr, &mut |inner| {
                            if err.is_some() {
                                return false;
                            }
                            if let Some(name) = ident_name(inner) {
                                if find_col(schema, name).is_none() {
                                    err = Some(format!("unknown column '{name}'"));
                                    return false;
                                }
                            }
                            true
                        });
                    }
                    return false;
                }
            }
            if key_map.contains_key(&norm_expr_for_dialect(node, source_schema, Some(is_ch))) {
                return false;
            }
            if let Some(name) = ident_name(node) {
                err = Some(format!("unknown column '{name}'"));
                return false;
            }
            true
        });
        if let Some(msg) = err {
            Err(msg)
        } else {
            Ok(())
        }
    };
    for ws in named.values() {
        for e in &ws.partition_by {
            check_expr(e)?;
        }
        for o in &ws.order_by {
            check_expr(&o.expr)?;
        }
        if let Some(frame) = &ws.window_frame {
            for bound in [&frame.start_bound]
                .into_iter()
                .chain(frame.end_bound.iter())
            {
                if let WindowFrameBound::Preceding(Some(e)) | WindowFrameBound::Following(Some(e)) =
                    bound
                {
                    check_expr(e)?;
                }
            }
        }
    }
    Ok(())
}

/// Replace alias references (identifiers not present in `schema`) with their SELECT expressions.
fn substitute_aliases(e: &mut Expr, aliases: &HashMap<String, Expr>, schema: &Schema) {
    let mut visited = HashSet::new();
    substitute_aliases_rec(e, aliases, schema, &mut visited);
}

fn substitute_aliases_rec(
    e: &mut Expr,
    aliases: &HashMap<String, Expr>,
    schema: &Schema,
    visited: &mut HashSet<String>,
) {
    walk_expr_pre_mut(e, &mut |node| {
        if let Expr::Identifier(id) = node {
            let k = id.value.to_ascii_lowercase();
            if find_col(schema, &k).is_none() && !visited.contains(&k) {
                if let Some(rep) = aliases.get(&k) {
                    *node = rep.clone();
                    visited.insert(k.clone());
                    substitute_aliases_rec(node, aliases, schema, visited);
                    visited.remove(&k);
                    return false;
                }
            }
        }
        true
    });
}

fn substitute_aliases_order(
    e: &mut Expr,
    aliases: &HashMap<String, Expr>,
    out_map: &HashMap<String, Option<usize>>,
    schema: &Schema,
    is_clickhouse: bool,
    clause_label: &str,
) -> R<()> {
    let mut visited = HashSet::new();
    substitute_aliases_order_rec(
        e,
        aliases,
        out_map,
        schema,
        is_clickhouse,
        clause_label,
        &mut visited,
    )
}

fn substitute_aliases_order_rec(
    e: &mut Expr,
    aliases: &HashMap<String, Expr>,
    out_map: &HashMap<String, Option<usize>>,
    schema: &Schema,
    is_clickhouse: bool,
    clause_label: &str,
    visited: &mut HashSet<String>,
) -> R<()> {
    let mut err: Option<String> = None;
    walk_expr_pre_mut(e, &mut |node| {
        if err.is_some() {
            return false;
        }
        if let Expr::Function(f) = node {
            if is_grouping_call(f) {
                return false;
            }
            if f.over.is_some() {
                if is_clickhouse {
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
                                } => substitute_aliases(x, aliases, schema),
                                _ => {}
                            }
                        }
                    }
                    if let Some(filter) = &mut f.filter {
                        substitute_aliases(filter, aliases, schema);
                    }
                    if let Some(WindowType::WindowSpec(ws)) = &mut f.over {
                        window::subst_aliases_in_window_spec(ws, &mut |ex| {
                            substitute_aliases(ex, aliases, schema);
                        });
                    }
                }
                return false;
            }
            if is_aggregate_call(f) {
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
                            } => substitute_aliases(x, aliases, schema),
                            _ => {}
                        }
                    }
                }
                if let Some(filter) = &mut f.filter {
                    substitute_aliases(filter, aliases, schema);
                }
                for o in &mut f.within_group {
                    substitute_aliases(&mut o.expr, aliases, schema);
                }
                return false;
            }
        }
        if let Expr::Identifier(id) = node {
            let k = id.value.to_ascii_lowercase();
            if visited.contains(&k) {
                return false;
            }
            if is_clickhouse && !aliases.is_empty() {
                if let Some(slot) = out_map.get(&k) {
                    if slot.is_none() {
                        err = Some(format!("{clause_label} \"{}\" is ambiguous", id.value));
                        return false;
                    }
                    if let Some(rep) = aliases.get(&k) {
                        *node = rep.clone();
                        visited.insert(k.clone());
                        if let Err(msg) = substitute_aliases_order_rec(
                            node,
                            aliases,
                            out_map,
                            schema,
                            is_clickhouse,
                            clause_label,
                            visited,
                        ) {
                            err = Some(msg);
                        }
                        visited.remove(&k);
                        return false;
                    }
                }
            } else if find_col(schema, &k).is_none() {
                if !aliases.is_empty() && matches!(out_map.get(&k), Some(None)) {
                    err = Some(format!("{clause_label} \"{}\" is ambiguous", id.value));
                    return false;
                }
                if let Some(rep) = aliases.get(&k) {
                    *node = rep.clone();
                    visited.insert(k.clone());
                    if let Err(msg) = substitute_aliases_order_rec(
                        node,
                        aliases,
                        out_map,
                        schema,
                        is_clickhouse,
                        clause_label,
                        visited,
                    ) {
                        err = Some(msg);
                    }
                    visited.remove(&k);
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

pub(super) fn is_grouping_call(f: &Function) -> bool {
    f.over.is_none() && crate::dialect::func_name_lower(f) == "grouping"
}

pub(super) fn contains_grouping(e: &Expr) -> bool {
    let mut found = false;
    visit_expr(e, &mut |node| {
        if let Expr::Function(f) = node {
            if is_grouping_call(f) {
                found = true;
                return false;
            }
        }
        true
    });
    found
}

pub(super) fn reject_grouping_in_expr(e: &Expr, clause: &str) -> R<()> {
    if contains_grouping(e) {
        return Err(format!("GROUPING is not allowed in {clause}"));
    }
    Ok(())
}

pub(super) fn validate_no_grouping_in_aggs(e: &Expr) -> R<()> {
    let mut err: Option<String> = None;
    visit_expr(e, &mut |node| {
        if err.is_some() {
            return false;
        }
        if let Expr::Function(f) = node {
            if f.over.is_none() && is_aggregate_call(f) {
                let mut has_grp = false;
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
                                if contains_grouping(arg_e) {
                                    has_grp = true;
                                }
                            }
                            _ => {}
                        }
                    }
                }
                if f.filter.as_ref().is_some_and(|flt| contains_grouping(flt))
                    || f.within_group.iter().any(|o| contains_grouping(&o.expr))
                {
                    has_grp = true;
                }
                if has_grp {
                    err = Some("aggregate function calls cannot contain GROUPING calls".into());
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

pub(super) fn validate_no_grouping_in_named_windows(named: &HashMap<String, WindowSpec>) -> R<()> {
    for ws in named.values() {
        for e in &ws.partition_by {
            validate_no_grouping_in_aggs(e)?;
        }
        for o in &ws.order_by {
            validate_no_grouping_in_aggs(&o.expr)?;
        }
        if let Some(frame) = &ws.window_frame {
            for bound in [&frame.start_bound]
                .into_iter()
                .chain(frame.end_bound.iter())
            {
                if let WindowFrameBound::Preceding(Some(e)) | WindowFrameBound::Following(Some(e)) =
                    bound
                {
                    validate_no_grouping_in_aggs(e)?;
                }
            }
        }
    }
    Ok(())
}

pub(super) fn reject_grouping_in_named_windows(named: &HashMap<String, WindowSpec>) -> R<()> {
    for ws in named.values() {
        for e in &ws.partition_by {
            reject_grouping_in_expr(e, "WINDOW")?;
        }
        for o in &ws.order_by {
            reject_grouping_in_expr(&o.expr, "WINDOW")?;
        }
        if let Some(frame) = &ws.window_frame {
            for bound in [&frame.start_bound]
                .into_iter()
                .chain(frame.end_bound.iter())
            {
                if let WindowFrameBound::Preceding(Some(e)) | WindowFrameBound::Following(Some(e)) =
                    bound
                {
                    reject_grouping_in_expr(e, "WINDOW")?;
                }
            }
        }
    }
    Ok(())
}

fn check_unsupported_group_expr(e: &Expr) -> R<()> {
    let mut err: Option<String> = None;
    visit_expr(e, &mut |node| {
        if err.is_some() {
            return false;
        }
        match node {
            Expr::Cube(_) => {
                err = Some("GROUP BY CUBE is not supported yet".into());
                false
            }
            Expr::GroupingSets(_) => {
                err = Some("GROUP BY GROUPING SETS is not supported yet".into());
                false
            }
            _ => true,
        }
    });
    if let Some(msg) = err {
        Err(msg)
    } else {
        Ok(())
    }
}

pub(super) fn parse_group_by_raw(
    group_by: &GroupByExpr,
    proj: &[(Expr, String)],
    is_ch: bool,
) -> R<(GroupPlanSpec, bool)> {
    let mods = match group_by {
        GroupByExpr::Expressions(_, m) | GroupByExpr::All(m) => m.as_slice(),
    };
    if mods.iter().any(|m| matches!(m, GroupByWithModifier::Cube)) {
        return Err("GROUP BY WITH CUBE is not supported yet".into());
    }
    if mods
        .iter()
        .any(|m| matches!(m, GroupByWithModifier::GroupingSets(_)))
    {
        return Err("GROUP BY WITH GROUPING SETS is not supported yet".into());
    }
    let with_rollup = mods
        .iter()
        .any(|m| matches!(m, GroupByWithModifier::Rollup));
    let with_totals = mods
        .iter()
        .any(|m| matches!(m, GroupByWithModifier::Totals));
    if (with_rollup || with_totals) && !is_ch {
        return Err("WITH ROLLUP / WITH TOTALS is only supported in clickhouse dialect".into());
    }

    match group_by {
        GroupByExpr::Expressions(v, _) => {
            if !mods.is_empty() && v.is_empty() {
                return Err("GROUP BY modifier requires grouping expressions".into());
            }
            for g in v {
                check_unsupported_group_expr(g)?;
                window::reject_windows_in_expr(g, "GROUP BY")?;
                reject_grouping_in_expr(g, "GROUP BY")?;
            }
            if with_rollup
                && v.iter()
                    .any(|e| matches!(unwrap_nested(e), Expr::Rollup(_)))
            {
                return Err("cannot combine ROLLUP(...) with WITH ROLLUP".into());
            }
            Ok((
                GroupPlanSpec {
                    items: v.clone(),
                    with_rollup,
                    with_totals,
                    from_all: false,
                },
                !v.is_empty(),
            ))
        }
        GroupByExpr::All(_) => {
            let items: Vec<Expr> = proj
                .iter()
                .filter(|(e, _)| {
                    !contains_agg(e) && !window::contains_window(e) && !contains_grouping(e)
                })
                .map(|(e, _)| e.clone())
                .collect();
            Ok((
                GroupPlanSpec {
                    items,
                    with_rollup,
                    with_totals,
                    from_all: true,
                },
                true,
            ))
        }
    }
}

fn validate_and_resolve_grouping(
    f: &Function,
    key_map: &HashMap<CanonicalExpr, usize>,
    source_schema: Option<&Schema>,
    select_aliases: Option<(&HashMap<String, Expr>, &Schema)>,
    is_ch: bool,
) -> R<Vec<usize>> {
    if f.filter.is_some() {
        return Err("GROUPING does not support FILTER".into());
    }
    if !f.within_group.is_empty() {
        return Err("GROUPING does not support WITHIN GROUP".into());
    }
    if let FunctionArguments::List(l) = &f.args {
        if l.duplicate_treatment.is_some() {
            return Err("GROUPING does not support DISTINCT or ALL".into());
        }
    }
    let raw_args =
        crate::dialect::plain_args(f).ok_or_else(|| "invalid arguments to GROUPING".to_string())?;
    if raw_args.is_empty() {
        return Err("GROUPING requires at least 1 argument".into());
    }
    if !is_ch && raw_args.len() >= 32 {
        return Err("GROUPING must have fewer than 32 arguments".into());
    }
    if is_ch && raw_args.len() > 63 {
        return Err("GROUPING supports at most 63 arguments".into());
    }
    let mut out = Vec::with_capacity(raw_args.len());
    for arg in raw_args {
        if contains_grouping(arg) {
            return Err("GROUPING calls cannot be nested".into());
        }
        let direct = key_map
            .get(&norm_expr_for_dialect(arg, source_schema, Some(is_ch)))
            .copied();
        let idx = match direct {
            Some(ki) => ki,
            None => {
                if is_ch {
                    if let Some((aliases, schema)) = select_aliases {
                        let mut cloned = arg.clone();
                        substitute_aliases(&mut cloned, aliases, schema);
                        key_map
                            .get(&norm_expr_for_dialect(&cloned, source_schema, Some(is_ch)))
                            .copied()
                            .ok_or_else(|| {
                                "arguments to GROUPING must be grouping expressions of the associated query level".to_string()
                            })?
                    } else {
                        return Err(
                            "arguments to GROUPING must be grouping expressions of the associated query level"
                                .into(),
                        );
                    }
                } else {
                    return Err(
                        "arguments to GROUPING must be grouping expressions of the associated query level"
                            .into(),
                    );
                }
            }
        };
        out.push(idx);
    }
    Ok(out)
}

pub(super) fn contains_agg(e: &Expr) -> bool {
    let mut found = false;
    visit_expr(e, &mut |node| {
        if let Expr::Function(f) = node {
            if is_aggregate_call(f) {
                found = true;
                return false;
            }
        }
        true
    });
    found
}

// ---------------------------------------------------------------------------------------
// Parallel chunked scan + column pruning
// ---------------------------------------------------------------------------------------

pub(super) fn referenced_columns(exprs: &[&Expr], schema: &Schema) -> Vec<usize> {
    let mut set = BTreeSet::new();
    for e in exprs {
        visit_expr(e, &mut |node| {
            if let Some(name) = ident_name(node) {
                if let Some(idx) = find_col(schema, name) {
                    set.insert(idx);
                }
            }
            true
        });
    }
    set.into_iter().collect()
}

pub(super) fn try_prunable_pred(filter: Option<&Expr>, desc: &V2TableDesc) -> Option<NativePred> {
    let f = filter?;
    let col_types: Vec<ColType> = desc
        .schema
        .fields()
        .iter()
        .map(|f| ColType::from_arrow(f.data_type()).ok())
        .collect::<Option<Vec<_>>>()?;
    let pg_oids = desc.pg_oids_from_parts();
    extract_prunable_filter(f, &desc.schema, &col_types, &pg_oids)
}

/// Scan `input`, apply `filter`, and invoke `worker` on each filtered `RecordBatch`.
/// For `Input::Table`, work is split into granule chunks and run in parallel on `rayon`.
pub(super) fn scan_parallel<T: Send>(
    input: &Input<'_>,
    col_indices: &[usize],
    filter: Option<&Expr>,
    cx: &Ctx,
    workers: usize,
    make_state: impl Fn() -> T + Sync,
    step: impl Fn(&mut T, &RecordBatch) -> R<()> + Sync,
) -> R<Vec<T>> {
    scan_parallel_with_stop(
        input,
        col_indices,
        filter,
        None,
        cx,
        workers,
        make_state,
        step,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn scan_parallel_with_stop<T: Send>(
    input: &Input<'_>,
    col_indices: &[usize],
    filter: Option<&Expr>,
    stop: Option<&AtomicBool>,
    cx: &Ctx,
    workers: usize,
    make_state: impl Fn() -> T + Sync,
    step: impl Fn(&mut T, &RecordBatch) -> R<()> + Sync,
) -> R<Vec<T>> {
    match input {
        Input::Batch(b) => {
            cx.budget.check_not_cancelled()?;
            let mut st = make_state();
            let filtered = apply_filter(b, filter, cx)?;
            let _flt_guard = if filter.is_some() {
                Some(MemGuard::from_batch(&cx.budget, &filtered)?)
            } else {
                None
            };
            if filtered.num_rows() > 0 {
                step(&mut st, &filtered)?;
            }
            Ok(vec![st])
        }
        Input::Batches(batches, _) => {
            let mut st = make_state();
            for b in batches {
                if stop.is_some_and(|s| s.load(AtomOrd::Acquire)) {
                    break;
                }
                cx.budget.check_not_cancelled()?;
                let filtered = apply_filter(b, filter, cx)?;
                let _flt_guard = if filter.is_some() {
                    Some(MemGuard::from_batch(&cx.budget, &filtered)?)
                } else {
                    None
                };
                if filtered.num_rows() > 0 {
                    step(&mut st, &filtered)?;
                }
            }
            Ok(vec![st])
        }
        Input::Table(desc) => {
            let pred = try_prunable_pred(filter, desc);
            let p_total = desc.total_parts();
            let g_total = desc.total_granules();
            if cx.explain_only {
                let mut p_pruned = desc.pruned_parts;
                let mut g_scanned = 0usize;
                for part in &desc.parts {
                    let surviving = prune_granules_native(part, pred.as_ref())?.len();
                    if surviving == 0 {
                        p_pruned += 1;
                    } else {
                        g_scanned += surviving;
                    }
                }
                cx.telemetry
                    .record_scan(p_total, p_pruned, g_total, g_scanned, 0);
                return Ok(vec![make_state()]);
            }

            let pg_oids = desc.pg_oids_from_parts();
            let granules_per_chunk =
                if stop.is_some() || cx.budget.limit_bytes() <= 32 * 1024 * 1024 {
                    1
                } else {
                    GRANULES_PER_CHUNK
                };
            let mut chunks: Vec<(usize, Vec<usize>)> = Vec::new();
            for (p_idx, part) in desc.parts.iter().enumerate() {
                let granules = prune_granules_native(part, pred.as_ref())?;
                for ch in granules.chunks(granules_per_chunk) {
                    chunks.push((p_idx, ch.to_vec()));
                }
            }
            if chunks.is_empty() {
                cx.telemetry.record_scan(p_total, p_total, g_total, 0, 0);
                return Ok(vec![make_state()]);
            }
            let scanned_in_part: Vec<AtomicUsize> =
                (0..desc.parts.len()).map(|_| AtomicUsize::new(0)).collect();
            let rows_scanned_acc = AtomicU64::new(0);
            let n_workers = workers.min(chunks.len()).max(1);
            let next = AtomicUsize::new(0);
            let results: Vec<R<T>> = run_parallel(n_workers, |_| {
                let mut st = make_state();
                loop {
                    if cx.budget.is_cancelled() {
                        return Err(cx
                            .budget
                            .budget_exceeded_error(0, cx.budget.current_bytes()));
                    }
                    if stop.is_some_and(|s| s.load(AtomOrd::Acquire)) {
                        break;
                    }
                    let i = next.fetch_add(1, AtomOrd::Relaxed);
                    if i >= chunks.len() {
                        break;
                    }
                    let (p_idx, ref grans) = chunks[i];
                    let grans_rows: u64 = grans
                        .iter()
                        .map(|&g| desc.parts[p_idx].meta().granule_row_count(g) as u64)
                        .sum();
                    scanned_in_part[p_idx].fetch_add(grans.len(), AtomOrd::Relaxed);
                    rows_scanned_acc.fetch_add(grans_rows, AtomOrd::Relaxed);
                    let raw = desc.parts[p_idx].read_granules_batch(col_indices, grans)?;
                    let raw = tag_batch_pg_oids(raw, col_indices, &pg_oids)?;
                    let raw_guard = MemGuard::from_batch(&cx.budget, &raw)?;
                    if filter.is_some() {
                        let filtered = apply_filter(&raw, filter, cx)?;
                        drop(raw);
                        drop(raw_guard);
                        let _flt_guard = MemGuard::from_batch(&cx.budget, &filtered)?;
                        if filtered.num_rows() > 0 {
                            step(&mut st, &filtered)?;
                        }
                    } else if raw.num_rows() > 0 {
                        step(&mut st, &raw)?;
                    }
                }
                Ok(st)
            });
            let collected_res = results.into_iter().collect::<R<Vec<T>>>()?;
            let p_scanned = scanned_in_part
                .iter()
                .filter(|c| c.load(AtomOrd::Relaxed) > 0)
                .count();
            let p_pruned = p_total.saturating_sub(p_scanned);
            let g_scanned: usize = scanned_in_part
                .iter()
                .map(|c| c.load(AtomOrd::Relaxed))
                .sum();
            cx.telemetry.record_scan(
                p_total,
                p_pruned,
                g_total,
                g_scanned,
                rows_scanned_acc.load(AtomOrd::Relaxed),
            );
            Ok(collected_res)
        }
    }
}

pub(super) fn apply_filter(b: &RecordBatch, filter: Option<&Expr>, cx: &Ctx) -> R<RecordBatch> {
    let Some(f) = filter else {
        return Ok(b.clone());
    };
    if b.num_rows() == 0 {
        return Ok(b.clone());
    }
    let mask = bool_mask(&eval(f, b, cx)?, b.num_rows())?;
    kernels::filter::filter_record_batch(b, &mask).map_err(ae)
}

// ---------------------------------------------------------------------------------------
// Non-aggregated SELECT
// ---------------------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
enum OrderRoute {
    OutColumn,
    NeedsExtra,
}

fn classify_order_or_limit_item(
    expr: &Expr,
    clause_label: &str,
    allow_positional: bool,
    proj_len: usize,
    out_map: &HashMap<String, Option<usize>>,
) -> R<OrderRoute> {
    if allow_positional && parse_positional_ordinal(expr, proj_len, clause_label)?.is_some() {
        return Ok(OrderRoute::OutColumn);
    }
    if let Expr::Identifier(id) = unwrap_nested(expr) {
        let k = id.value.to_ascii_lowercase();
        if let Some(slot) = out_map.get(&k) {
            return match slot {
                Some(_) => Ok(OrderRoute::OutColumn),
                None => Err(format!("{clause_label} \"{}\" is ambiguous", id.value)),
            };
        }
    }
    Ok(OrderRoute::NeedsExtra)
}

struct TopKAcc<'a> {
    out: Vec<RecordBatch>,
    ext: Vec<RecordBatch>,
    total_rows: usize,
    guard: MemGuard<'a>,
}

impl<'a> TopKAcc<'a> {
    fn new(cx: &'a Ctx) -> Self {
        Self {
            out: Vec::new(),
            ext: Vec::new(),
            total_rows: 0,
            guard: MemGuard::empty(&cx.budget),
        }
    }

    fn push(&mut self, out_b: RecordBatch, ext_b: Option<RecordBatch>) -> R<()> {
        let bytes = batch_mem_bytes(&out_b) + ext_b.as_ref().map_or(0, batch_mem_bytes);
        self.guard.add(bytes)?;
        self.total_rows += out_b.num_rows();
        self.out.push(out_b);
        if let Some(eb) = ext_b {
            self.ext.push(eb);
        }
        Ok(())
    }

    fn compact(&mut self, ob: &sqlparser::ast::OrderBy, top_n: usize, cx: &Ctx) -> R<()> {
        if self.out.is_empty() {
            return Ok(());
        }
        let out_cat = concat_all(&self.out)?;
        let ext_cat = if self.ext.is_empty() {
            None
        } else {
            Some(concat_all(&self.ext)?)
        };
        self.out.clear();
        self.ext.clear();
        self.guard
            .resize(batch_mem_bytes(&out_cat) + ext_cat.as_ref().map_or(0, batch_mem_bytes))?;
        let idx = sort_indices_limit(&out_cat, ext_cat.as_ref(), ob, cx, Some(top_n))?;
        let out_top = take_batch(&out_cat, &idx)?;
        let ext_top = ext_cat
            .as_ref()
            .map(|eb| take_batch(eb, &idx))
            .transpose()?;
        drop(out_cat);
        drop(ext_cat);
        self.guard
            .resize(batch_mem_bytes(&out_top) + ext_top.as_ref().map_or(0, batch_mem_bytes))?;
        self.total_rows = out_top.num_rows();
        self.out.push(out_top);
        if let Some(et) = ext_top {
            self.ext.push(et);
        }
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn exec_project(
    input: &Input<'_>,
    filter: Option<&Expr>,
    proj: &[(Expr, String)],
    order_by: Option<&sqlparser::ast::OrderBy>,
    limit_by: &[Expr],
    aliases: &HashMap<String, Expr>,
    is_distinct: bool,
    single_table_scope: bool,
    limit_spec: LimitSpec,
    is_top_level: bool,
    cx: &Ctx,
    workers: usize,
) -> R<SelectOutput> {
    let schema = input.schema();
    let is_ch = cx.dialect.is_clickhouse();
    let source_schema = single_table_scope.then_some(schema.as_ref());
    let out_map = build_out_map(proj, source_schema, Some(is_ch));

    let mut resolved_order = Vec::new();
    let mut extra_exprs: Vec<(Expr, String)> = Vec::new();
    if let Some(ob) = order_by {
        if let OrderByKind::Expressions(list) = &ob.kind {
            for (i, o) in list.iter().enumerate() {
                if is_distinct {
                    if parse_positional_ordinal(&o.expr, proj.len(), "ORDER BY")?.is_some() {
                        resolved_order.push(o.expr.clone());
                    } else {
                        let mut ex = o.expr.clone();
                        substitute_aliases_order(
                            &mut ex, aliases, &out_map, &schema, is_ch, "ORDER BY",
                        )?;
                        resolved_order.push(ex);
                    }
                } else if matches!(
                    classify_order_or_limit_item(&o.expr, "ORDER BY", true, proj.len(), &out_map)?,
                    OrderRoute::NeedsExtra
                ) {
                    let mut ex = o.expr.clone();
                    substitute_aliases_order(
                        &mut ex, aliases, &out_map, &schema, is_ch, "ORDER BY",
                    )?;
                    extra_exprs.push((ex, format!("__ord_{i}")));
                }
            }
        }
    }
    let mut resolved_limit_by = Vec::new();
    for (i, e) in limit_by.iter().enumerate() {
        if is_distinct {
            let mut ex = e.clone();
            substitute_aliases_order(&mut ex, aliases, &out_map, &schema, is_ch, "LIMIT BY")?;
            resolved_limit_by.push(ex);
        } else if matches!(
            classify_order_or_limit_item(e, "LIMIT BY", false, proj.len(), &out_map)?,
            OrderRoute::NeedsExtra
        ) {
            let mut ex = e.clone();
            substitute_aliases_order(&mut ex, aliases, &out_map, &schema, is_ch, "LIMIT BY")?;
            extra_exprs.push((ex, format!("__lby_{i}")));
        }
    }

    let distinct_plan = if is_distinct {
        Some(DistinctOrderPlan::prepare(
            proj,
            &resolved_order,
            &resolved_limit_by,
            source_schema,
            is_ch,
        )?)
    } else {
        None
    };

    let mut all_exprs: Vec<&Expr> = proj.iter().map(|(e, _)| e).collect();
    all_exprs.extend(extra_exprs.iter().map(|(e, _)| e));
    if let Some(f) = filter {
        all_exprs.push(f);
    }
    let cols = referenced_columns(&all_exprs, &schema);
    let empty_in = || RecordBatch::new_empty(schema.clone());

    // Zero-scan LIMIT 0 fast path (still validates filter/proj/order expressions on empty batch).
    if !is_distinct && !limit_spec.has_limit_by && limit_spec.limit == Some(0) {
        if let Input::Table(desc) = input {
            let p_total = desc.total_parts();
            let g_total = desc.total_granules();
            cx.telemetry.record_scan(p_total, p_total, g_total, 0, 0);
        }
        let ei = empty_in();
        if let Some(f) = filter {
            let _ = apply_filter(&ei, Some(f), cx)?;
        }
        let out = eval_projection_batch(proj, &ei, cx)?;
        let ext = if extra_exprs.is_empty() {
            None
        } else {
            Some(eval_projection_batch(&extra_exprs, &ei, cx)?)
        };
        return Ok(SelectOutput {
            batch: out,
            extra: ext,
            totals: None,
            already_sorted: order_by.is_some(),
        });
    }

    // Streaming bounded Top-K when `!is_distinct && !has_limit_by && order_by.is_some() && limit.is_some()`.
    if !cx.explain_only && !is_distinct && !limit_spec.has_limit_by {
        if let (Some(ob), Some(lim)) = (order_by, limit_spec.limit) {
            let top_n = lim.saturating_add(limit_spec.offset);
            let compact_threshold = top_n.saturating_mul(2).max(512);
            let mut per_worker = scan_parallel_with_stop(
                input,
                &cols,
                filter,
                None,
                cx,
                workers,
                || TopKAcc::new(cx),
                |acc, b| {
                    let n = b.num_rows();
                    for off in (0..n).step_by(TOPK_SUBSLICE_ROWS) {
                        let len = (n - off).min(TOPK_SUBSLICE_ROWS);
                        let sub = b.slice(off, len);
                        let out_sub = eval_projection_batch(proj, &sub, cx)?;
                        let ext_sub = if extra_exprs.is_empty() {
                            None
                        } else {
                            Some(eval_projection_batch(&extra_exprs, &sub, cx)?)
                        };
                        let _sub_guard = MemGuard::new(
                            &cx.budget,
                            batch_mem_bytes(&out_sub) + ext_sub.as_ref().map_or(0, batch_mem_bytes),
                        )?;
                        let idx =
                            sort_indices_limit(&out_sub, ext_sub.as_ref(), ob, cx, Some(top_n))?;
                        let out_k = take_batch(&out_sub, &idx)?;
                        let ext_k = ext_sub
                            .as_ref()
                            .map(|eb| take_batch(eb, &idx))
                            .transpose()?;
                        drop(_sub_guard);
                        drop(out_sub);
                        drop(ext_sub);
                        acc.push(out_k, ext_k)?;
                        if acc.total_rows >= compact_threshold {
                            acc.compact(ob, top_n, cx)?;
                        }
                    }
                    Ok(())
                },
            )?;
            let mut merged_out = Vec::new();
            let mut merged_ext = Vec::new();
            let mut merged_guards = Vec::new();
            for acc in &mut per_worker {
                merged_out.append(&mut acc.out);
                merged_ext.append(&mut acc.ext);
                merged_guards.push(std::mem::replace(
                    &mut acc.guard,
                    MemGuard::empty(&cx.budget),
                ));
            }
            if merged_out.is_empty() {
                let ei = empty_in();
                let out = eval_projection_batch(proj, &ei, cx)?;
                let ext = if extra_exprs.is_empty() {
                    None
                } else {
                    Some(eval_projection_batch(&extra_exprs, &ei, cx)?)
                };
                return Ok(SelectOutput {
                    batch: out,
                    extra: ext,
                    totals: None,
                    already_sorted: true,
                });
            }
            let out_cat = concat_all(&merged_out)?;
            let ext_cat = if merged_ext.is_empty() {
                None
            } else {
                Some(concat_all(&merged_ext)?)
            };
            drop(merged_out);
            drop(merged_ext);
            drop(merged_guards);
            let _cat_guard = MemGuard::new(
                &cx.budget,
                batch_mem_bytes(&out_cat) + ext_cat.as_ref().map_or(0, batch_mem_bytes),
            )?;
            let idx = sort_indices_limit(&out_cat, ext_cat.as_ref(), ob, cx, Some(top_n))?;
            let out_top = take_batch(&out_cat, &idx)?;
            let ext_top = ext_cat
                .as_ref()
                .map(|eb| take_batch(eb, &idx))
                .transpose()?;
            return Ok(SelectOutput {
                batch: out_top,
                extra: ext_top,
                totals: None,
                already_sorted: true,
            });
        }
    }

    // Unordered early-stop LIMIT or top-level unbounded MAX_RESULT_ROWS early-abort.
    let early_stop_limit =
        if !cx.explain_only && !is_distinct && !limit_spec.has_limit_by && order_by.is_none() {
            limit_spec
                .limit
                .map(|l| l.saturating_add(limit_spec.offset))
        } else {
            None
        };
    let abort_above = if !cx.explain_only
        && is_top_level
        && !is_distinct
        && !limit_spec.has_limit_by
        && limit_spec.limit.is_none()
    {
        Some(crate::exec_v2::MAX_RESULT_ROWS.saturating_add(limit_spec.offset))
    } else {
        None
    };

    let collected = AtomicUsize::new(0);
    let stop_flag = AtomicBool::new(false);
    let stop_opt = (early_stop_limit.is_some() || abort_above.is_some()).then_some(&stop_flag);

    let per_worker: Vec<Vec<(RecordBatch, Option<RecordBatch>, MemGuard<'_>)>> =
        scan_parallel_with_stop(
            input,
            &cols,
            filter,
            stop_opt,
            cx,
            workers,
            Vec::new,
            |acc, b| {
                let mut take_n = b.num_rows();
                if let Some(needed) = early_stop_limit {
                    let prev = collected.load(AtomOrd::Acquire);
                    if prev >= needed {
                        stop_flag.store(true, AtomOrd::Release);
                        return Ok(());
                    }
                    take_n = take_n.min(needed - prev);
                }
                let b_sliced;
                let b_use = if take_n < b.num_rows() {
                    b_sliced = b.slice(0, take_n);
                    &b_sliced
                } else {
                    b
                };
                let mut out_b = eval_projection_batch(proj, b_use, cx)?;
                let mut ext_b = if extra_exprs.is_empty() {
                    None
                } else {
                    Some(eval_projection_batch(&extra_exprs, b_use, cx)?)
                };
                // Compact buffers if we sliced pass-through columns from a larger granule batch.
                if take_n < b.num_rows() {
                    let idx = UInt32Array::from_iter_values(0..take_n as u32);
                    out_b = take_batch(&out_b, &idx)?;
                    if let Some(eb) = ext_b {
                        ext_b = Some(take_batch(&eb, &idx)?);
                    }
                }
                let bytes = batch_mem_bytes(&out_b) + ext_b.as_ref().map_or(0, batch_mem_bytes);
                let g = MemGuard::new(&cx.budget, bytes)?;
                let new_total =
                    collected.fetch_add(out_b.num_rows(), AtomOrd::AcqRel) + out_b.num_rows();
                if let Some(needed) = early_stop_limit {
                    if new_total >= needed {
                        stop_flag.store(true, AtomOrd::Release);
                    }
                }
                if let Some(max_rows) = abort_above {
                    if new_total > max_rows {
                        stop_flag.store(true, AtomOrd::Release);
                        return Err(format!(
                            "query returned more than {} rows, exceeding the {} row limit (add LIMIT or aggregate)",
                            max_rows,
                            crate::exec_v2::MAX_RESULT_ROWS
                        ));
                    }
                }
                acc.push((out_b, ext_b, g));
                Ok(())
            },
        )?;

    let mut out_batches = Vec::new();
    let mut ext_batches = Vec::new();
    let mut batch_guards = Vec::new();
    for v in per_worker {
        for (o, e, g) in v {
            out_batches.push(o);
            if let Some(e) = e {
                ext_batches.push(e);
            }
            batch_guards.push(g);
        }
    }
    let out = if out_batches.is_empty() {
        eval_projection_batch(proj, &empty_in(), cx)?
    } else {
        concat_all(&out_batches)?
    };
    let out_guard = MemGuard::from_batch(&cx.budget, &out)?;
    drop(out_batches);
    if let Some(plan) = distinct_plan {
        drop(ext_batches);
        drop(batch_guards);
        let out = distinct_batch(&out, cx)?;
        drop(out_guard);
        let _distinct_guard = MemGuard::from_batch(&cx.budget, &out)?;
        let ext = plan.eval(&out, cx)?;
        return Ok(SelectOutput {
            batch: out,
            extra: ext,
            totals: None,
            already_sorted: false,
        });
    }
    let ext = if extra_exprs.is_empty() {
        None
    } else if ext_batches.is_empty() {
        Some(eval_projection_batch(&extra_exprs, &empty_in(), cx)?)
    } else {
        Some(concat_all(&ext_batches)?)
    };
    drop(ext_batches);
    drop(batch_guards);
    Ok(SelectOutput {
        batch: out,
        extra: ext,
        totals: None,
        already_sorted: false,
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn exec_project_windowed(
    input: &Input<'_>,
    filter: Option<&Expr>,
    raw_proj: &[(Expr, String)],
    order_by: Option<&sqlparser::ast::OrderBy>,
    limit_by: &[Expr],
    aliases: &HashMap<String, Expr>,
    named_windows: &HashMap<String, WindowSpec>,
    is_distinct: bool,
    single_table_scope: bool,
    cx: &Ctx,
    workers: usize,
) -> R<SelectOutput> {
    let schema = input.schema();
    let is_ch = cx.dialect.is_clickhouse();
    let source_schema = single_table_scope.then_some(schema.as_ref());

    let mut proj: Vec<(Expr, String)> = raw_proj.to_vec();
    for (e, _) in &mut proj {
        window::inline_named_windows_in_expr(e, named_windows)?;
    }
    let out_map = build_out_map(&proj, source_schema, Some(is_ch));

    let mut resolved_order = Vec::new();
    let mut extra_exprs: Vec<(Expr, String)> = Vec::new();
    if let Some(ob) = order_by {
        if let OrderByKind::Expressions(list) = &ob.kind {
            for (i, o) in list.iter().enumerate() {
                if is_distinct {
                    if parse_positional_ordinal(&o.expr, proj.len(), "ORDER BY")?.is_some() {
                        resolved_order.push(o.expr.clone());
                    } else {
                        let mut ex = o.expr.clone();
                        substitute_aliases_order(
                            &mut ex, aliases, &out_map, &schema, is_ch, "ORDER BY",
                        )?;
                        window::inline_named_windows_in_expr(&mut ex, named_windows)?;
                        resolved_order.push(ex);
                    }
                } else if matches!(
                    classify_order_or_limit_item(&o.expr, "ORDER BY", true, proj.len(), &out_map)?,
                    OrderRoute::NeedsExtra
                ) {
                    let mut ex = o.expr.clone();
                    substitute_aliases_order(
                        &mut ex, aliases, &out_map, &schema, is_ch, "ORDER BY",
                    )?;
                    window::inline_named_windows_in_expr(&mut ex, named_windows)?;
                    extra_exprs.push((ex, format!("__ord_{i}")));
                }
            }
        }
    }
    let mut resolved_limit_by = Vec::new();
    for (i, e) in limit_by.iter().enumerate() {
        if is_distinct {
            let mut ex = e.clone();
            substitute_aliases_order(&mut ex, aliases, &out_map, &schema, is_ch, "LIMIT BY")?;
            window::inline_named_windows_in_expr(&mut ex, named_windows)?;
            resolved_limit_by.push(ex);
        } else if matches!(
            classify_order_or_limit_item(e, "LIMIT BY", false, proj.len(), &out_map)?,
            OrderRoute::NeedsExtra
        ) {
            let mut ex = e.clone();
            substitute_aliases_order(&mut ex, aliases, &out_map, &schema, is_ch, "LIMIT BY")?;
            window::inline_named_windows_in_expr(&mut ex, named_windows)?;
            extra_exprs.push((ex, format!("__lby_{i}")));
        }
    }

    let distinct_plan = if is_distinct {
        Some(DistinctOrderPlan::prepare(
            &proj,
            &resolved_order,
            &resolved_limit_by,
            source_schema,
            is_ch,
        )?)
    } else {
        None
    };

    let mut win_extract = window::WindowExtract::with_dialect(is_ch);
    for (e, _) in &mut proj {
        win_extract.extract_from_expr(e)?;
    }
    for (e, _) in &mut extra_exprs {
        win_extract.extract_from_expr(e)?;
    }

    let mut all_exprs: Vec<&Expr> = proj.iter().map(|(e, _)| e).collect();
    all_exprs.extend(extra_exprs.iter().map(|(e, _)| e));
    if let Some(f) = filter {
        all_exprs.push(f);
    }
    all_exprs.extend(win_extract.input_exprs());
    let cols = referenced_columns(&all_exprs, &schema);

    let per_worker: Vec<Vec<(RecordBatch, MemGuard<'_>)>> =
        scan_parallel(input, &cols, filter, cx, workers, Vec::new, |acc, b| {
            let g = MemGuard::from_batch(&cx.budget, b)?;
            acc.push((b.clone(), g));
            Ok(())
        })?;
    let mut batches = Vec::new();
    let mut b_guards = Vec::new();
    for v in per_worker {
        for (b, g) in v {
            batches.push(b);
            b_guards.push(g);
        }
    }
    let work_batch = if batches.is_empty() {
        RecordBatch::new_empty(schema)
    } else {
        concat_all(&batches)?
    };
    let work_guard = MemGuard::from_batch(&cx.budget, &work_batch)?;
    drop(batches);
    drop(b_guards);

    let win_batch = window::eval_windows(&work_batch, &win_extract.specs, cx)?;
    let win_guard = MemGuard::from_batch(&cx.budget, &win_batch)?;
    drop(work_batch);
    drop(work_guard);

    let out = eval_projection_batch(&proj, &win_batch, cx)?;
    let out_guard = MemGuard::from_batch(&cx.budget, &out)?;
    if let Some(plan) = distinct_plan {
        drop(win_batch);
        drop(win_guard);
        let out = distinct_batch(&out, cx)?;
        drop(out_guard);
        let _d_guard = MemGuard::from_batch(&cx.budget, &out)?;
        let ext = plan.eval(&out, cx)?;
        return Ok(SelectOutput {
            batch: out,
            extra: ext,
            totals: None,
            already_sorted: false,
        });
    }
    let ext = if extra_exprs.is_empty() {
        None
    } else {
        Some(eval_projection_batch(&extra_exprs, &win_batch, cx)?)
    };
    Ok(SelectOutput {
        batch: out,
        extra: ext,
        totals: None,
        already_sorted: false,
    })
}

fn eval_projection_batch(proj: &[(Expr, String)], b: &RecordBatch, cx: &Ctx) -> R<RecordBatch> {
    let n = b.num_rows();
    let mut fields = Vec::with_capacity(proj.len());
    let mut arrays = Vec::with_capacity(proj.len());
    for (e, name) in proj {
        let cv = eval(e, b, cx)?;
        let sk = cv.str_kind();
        let a = cv.to_array(n)?;
        fields.push(field_with_str_kind(name, a.data_type().clone(), sk));
        arrays.push(a);
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(ae)
}

// ---------------------------------------------------------------------------------------
// Grouped / aggregated SELECT
// ---------------------------------------------------------------------------------------

struct GroupState<'a> {
    /// Serialized group key bytes -> group id.
    index: hashbrown::HashMap<Vec<u8>, u32>,
    /// Key bytes in group-id order.
    keys: Vec<Vec<u8>>,
    key_bytes: usize,
    /// Lazily-created `RowConverter` once the key data types are known from the first batch.
    key_types: Option<Vec<DataType>>,
    key_kinds: Option<Vec<StrKind>>,
    /// Longest untrimmed representative per group id for `Bpchar` group keys.
    key_reps: Vec<Vec<Option<String>>>,
    rep_bytes: usize,
    accs: Option<Vec<Box<dyn Acc>>>,
    guard: MemGuard<'a>,
}

impl<'a> GroupState<'a> {
    fn new(cx: &'a Ctx) -> Self {
        Self {
            index: hashbrown::HashMap::new(),
            keys: Vec::new(),
            key_bytes: 0,
            key_types: None,
            key_kinds: None,
            key_reps: Vec::new(),
            rep_bytes: 0,
            accs: None,
            guard: MemGuard::empty(&cx.budget),
        }
    }

    fn estimated_bytes(&self) -> usize {
        let acc_bytes: usize = self
            .accs
            .as_ref()
            .map_or(0, |a| a.iter().map(|x| x.estimated_bytes()).sum());
        self.key_bytes * 2
            + self.keys.capacity() * std::mem::size_of::<Vec<u8>>()
            + self.index.capacity() * (std::mem::size_of::<(Vec<u8>, u32)>() + 1)
            + self.rep_bytes
            + acc_bytes
    }
}

fn unwrap_parens(mut e: &Expr) -> &Expr {
    while let Expr::Nested(inner) = e {
        e = inner;
    }
    e
}

fn eval_grouping_mask(arg_key_indices: &[usize], gs: &BTreeSet<usize>) -> i64 {
    let mut mask = 0i64;
    for &ki in arg_key_indices {
        mask = (mask << 1) | i64::from(!gs.contains(&ki));
    }
    mask
}

fn grouping_mask_array(arg_key_indices: &[usize], gs: &BTreeSet<usize>, ng: usize) -> ArrayRef {
    let mask = eval_grouping_mask(arg_key_indices, gs);
    if arg_key_indices.len() <= 31 {
        Arc::new(Int32Array::from(vec![mask as i32; ng]))
    } else {
        Arc::new(Int64Array::from(vec![mask; ng]))
    }
}

fn make_empty_accs(
    agg_specs: &[AggSpec],
    empty_batch: &RecordBatch,
    cx: &Ctx,
) -> R<Vec<Box<dyn Acc>>> {
    let mut accs = Vec::with_capacity(agg_specs.len());
    for sp in agg_specs {
        let mut arg_types = Vec::with_capacity(sp.args.len());
        let mut arg_bpchar = Vec::with_capacity(sp.args.len());
        for a in &sp.args {
            let cv = eval(a, empty_batch, cx)?;
            arg_types.push(cv.dt().clone());
            arg_bpchar.push(cv.str_kind() == StrKind::Bpchar);
        }
        accs.push(make_acc(sp, &arg_types, &arg_bpchar, cx.dialect)?);
    }
    Ok(accs)
}

#[allow(clippy::too_many_arguments)]
fn build_grouping_set_batch(
    gs: &BTreeSet<usize>,
    ng_detail: usize,
    detail_key_arrays: &[ArrayRef],
    key_types: &[DataType],
    key_kinds: &[StrKind],
    agg_specs: &[AggSpec],
    agg_out_kinds: &[StrKind],
    grouping_calls: &[Vec<usize>],
    accs_for_level: Option<Vec<Box<dyn Acc>>>,
    empty_batch: &RecordBatch,
    cx: &Ctx,
) -> R<RecordBatch> {
    let mut post_fields: Vec<Field> = Vec::new();
    let mut post_arrays: Vec<ArrayRef> = Vec::new();

    let (ng_gs, key_arrays, mut accs) = if ng_detail == 0 {
        let ng = usize::from(gs.is_empty());
        let karrs: Vec<ArrayRef> = key_types
            .iter()
            .map(|t| {
                if ng == 0 {
                    arrow::array::new_empty_array(t)
                } else {
                    arrow::array::new_null_array(t, 1)
                }
            })
            .collect();
        let accs = make_empty_accs(agg_specs, empty_batch, cx)?;
        (ng, karrs, accs)
    } else if gs.len() == key_types.len() {
        let accs = match accs_for_level {
            Some(a) => a,
            None => make_empty_accs(agg_specs, empty_batch, cx)?,
        };
        (ng_detail, detail_key_arrays.to_vec(), accs)
    } else {
        let active_nn: Vec<usize> = gs
            .iter()
            .copied()
            .filter(|&i| key_types[i] != DataType::Null)
            .collect();
        let (ng, map, karrs) = if active_nn.is_empty() {
            let karrs = key_types
                .iter()
                .map(|t| arrow::array::new_null_array(t, 1))
                .collect();
            (1usize, vec![0u32; ng_detail], karrs)
        } else {
            let mut conv_cols = Vec::with_capacity(active_nn.len());
            let mut fields = Vec::with_capacity(active_nn.len());
            for &i in &active_nn {
                let c = &detail_key_arrays[i];
                let cc = if key_kinds[i] == StrKind::Bpchar {
                    trim_bpchar_array(c)?
                } else {
                    canonicalize_float_array(c)?
                };
                fields.push(SortField::new(cc.data_type().clone()));
                conv_cols.push(cc);
            }
            let conv = RowConverter::new(fields).map_err(ae)?;
            let rows = conv.convert_columns(&conv_cols).map_err(ae)?;

            let active_bpchar_cols: Vec<usize> = active_nn
                .iter()
                .copied()
                .filter(|&i| key_kinds[i] == StrKind::Bpchar)
                .collect();
            let mut bp_pos = vec![None; key_types.len()];
            for (pos, &ki) in active_bpchar_cols.iter().enumerate() {
                bp_pos[ki] = Some(pos);
            }
            let mut bpchar_reps: Vec<Vec<Option<String>>> = Vec::new();
            let mut index: hashbrown::HashMap<Vec<u8>, u32> =
                hashbrown::HashMap::with_capacity(ng_detail);
            let mut map = Vec::with_capacity(ng_detail);
            let mut pick = Vec::new();

            for r in 0..ng_detail {
                let row = rows.row(r);
                let bytes = row.as_ref();
                let gid = if let Some(&id) = index.get(bytes) {
                    if !active_bpchar_cols.is_empty() {
                        let rep = &mut bpchar_reps[id as usize];
                        for (pos, &ki) in active_bpchar_cols.iter().enumerate() {
                            let arr = &detail_key_arrays[ki];
                            if !arr.is_null(r) {
                                let val = arr.as_string::<i32>().value(r);
                                if rep[pos].as_ref().is_none_or(|cur| val.len() > cur.len()) {
                                    rep[pos] = Some(val.to_string());
                                }
                            }
                        }
                    }
                    id
                } else {
                    let id = pick.len() as u32;
                    index.insert(bytes.to_vec(), id);
                    pick.push(r as u32);
                    if !active_bpchar_cols.is_empty() {
                        let mut rep = vec![None; active_bpchar_cols.len()];
                        for (pos, &ki) in active_bpchar_cols.iter().enumerate() {
                            let arr = &detail_key_arrays[ki];
                            if !arr.is_null(r) {
                                rep[pos] = Some(arr.as_string::<i32>().value(r).to_string());
                            }
                        }
                        bpchar_reps.push(rep);
                    }
                    id
                };
                map.push(gid);
            }
            let ng = pick.len();
            let pick_arr = UInt32Array::from(pick);
            let mut karrs = Vec::with_capacity(key_types.len());
            for i in 0..key_types.len() {
                if !gs.contains(&i) || key_types[i] == DataType::Null {
                    karrs.push(arrow::array::new_null_array(&key_types[i], ng));
                } else if let Some(pos) = bp_pos[i] {
                    let reps: Vec<Option<String>> =
                        (0..ng).map(|g| bpchar_reps[g][pos].clone()).collect();
                    karrs.push(Arc::new(StringArray::from(reps)) as ArrayRef);
                } else {
                    karrs.push(
                        kernels::take::take(detail_key_arrays[i].as_ref(), &pick_arr, None)
                            .map_err(ae)?,
                    );
                }
            }
            (ng, map, karrs)
        };
        let mut level_accs = make_empty_accs(agg_specs, empty_batch, cx)?;
        if let Some(src_accs) = accs_for_level {
            for (dst, src) in level_accs.iter_mut().zip(src_accs.into_iter()) {
                dst.merge(src, &map, ng)?;
            }
        }
        (ng, karrs, level_accs)
    };

    for (i, arr) in key_arrays.into_iter().enumerate() {
        post_fields.push(field_with_str_kind(
            format!("__gk_{i}"),
            arr.data_type().clone(),
            key_kinds[i],
        ));
        post_arrays.push(arr);
    }
    for (i, a) in accs.iter_mut().enumerate() {
        let col = a.finish(ng_gs)?;
        post_fields.push(field_with_str_kind(
            format!("__agg_{i}"),
            col.data_type().clone(),
            agg_out_kinds[i],
        ));
        post_arrays.push(col);
    }
    for (i, arg_indices) in grouping_calls.iter().enumerate() {
        let col = grouping_mask_array(arg_indices, gs, ng_gs);
        post_fields.push(field_with_str_kind(
            format!("__grp_{i}"),
            col.data_type().clone(),
            StrKind::Text,
        ));
        post_arrays.push(col);
    }

    if post_fields.is_empty() {
        RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(ng_gs)),
        )
        .map_err(ae)
    } else {
        RecordBatch::try_new(Arc::new(Schema::new(post_fields)), post_arrays).map_err(ae)
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn exec_grouped(
    input: &Input<'_>,
    filter: Option<&Expr>,
    proj: &[(Expr, String)],
    group_spec: &GroupPlanSpec,
    has_group: bool,
    having: Option<&Expr>,
    order_by: Option<&sqlparser::ast::OrderBy>,
    limit_by: &[Expr],
    aliases: &HashMap<String, Expr>,
    order_aliases: &HashMap<String, Expr>,
    named_windows: &HashMap<String, WindowSpec>,
    is_distinct: bool,
    single_table_scope: bool,
    cx: &Ctx,
    workers: usize,
) -> R<SelectOutput> {
    let schema = input.schema();
    let is_ch = cx.dialect.is_clickhouse();
    let source_schema = single_table_scope.then_some(schema.as_ref());
    let out_map = build_out_map(proj, source_schema, Some(is_ch));

    // 1. Resolve GROUP BY expressions (ordinals, aliases, ROLLUP, WITH ROLLUP, ()).
    let mut group_keys: Vec<Expr> = Vec::new();
    let mut key_map: HashMap<CanonicalExpr, usize> = HashMap::new();

    let resolve_leaf = |g: &Expr| -> R<Expr> {
        let unwrapped = unwrap_parens(g);
        let resolved = match unwrapped {
            Expr::Value(v) if !group_spec.from_all => {
                if let SqlValue::Number(s, _) = &v.value {
                    if let Ok(ord) = s.parse::<usize>() {
                        if ord >= 1 && ord <= proj.len() {
                            proj[ord - 1].0.clone()
                        } else {
                            return Err(format!(
                                "GROUP BY position {s} is not in select list (1..={})",
                                proj.len()
                            ));
                        }
                    } else {
                        return Err(format!(
                            "GROUP BY position {s} is not in select list (1..={})",
                            proj.len()
                        ));
                    }
                } else {
                    let mut expr = unwrapped.clone();
                    substitute_aliases(&mut expr, aliases, &schema);
                    expr
                }
            }
            Expr::UnaryOp {
                op: sqlparser::ast::UnaryOperator::Minus,
                expr: inner,
            } if !group_spec.from_all => {
                if let Expr::Value(v) = unwrap_parens(inner) {
                    if let SqlValue::Number(s, _) = &v.value {
                        return Err(format!("GROUP BY position -{s} is not valid"));
                    }
                }
                let mut expr = unwrapped.clone();
                substitute_aliases(&mut expr, aliases, &schema);
                expr
            }
            _ => {
                let mut expr = unwrapped.clone();
                substitute_aliases(&mut expr, aliases, &schema);
                expr
            }
        };
        reject_grouping_in_expr(&resolved, "GROUP BY")?;
        window::reject_windows_in_expr(&resolved, "GROUP BY")?;
        if contains_agg(&resolved) {
            return Err("aggregate functions are not allowed in GROUP BY".into());
        }
        Ok(resolved)
    };

    let mut intern_key = |e: &Expr| -> R<usize> {
        let resolved = resolve_leaf(e)?;
        let norm = norm_expr_for_dialect(&resolved, source_schema, Some(is_ch));
        if let Some(&idx) = key_map.get(&norm) {
            Ok(idx)
        } else {
            let idx = group_keys.len();
            key_map.insert(norm, idx);
            group_keys.push(resolved);
            Ok(idx)
        }
    };

    fn collect_tuple_leaves<'a>(e: &'a Expr, out: &mut Vec<&'a Expr>) -> R<()> {
        match unwrap_parens(e) {
            Expr::Tuple(elems) => {
                for sub in elems {
                    collect_tuple_leaves(sub, out)?;
                }
                Ok(())
            }
            Expr::Cube(_) => Err("GROUP BY CUBE is not supported yet".into()),
            Expr::GroupingSets(_) => Err("GROUP BY GROUPING SETS is not supported yet".into()),
            Expr::Rollup(_) => Err("nested ROLLUP is not supported".into()),
            other => {
                out.push(other);
                Ok(())
            }
        }
    }

    let grouping_sets: Vec<BTreeSet<usize>> = if !has_group {
        vec![BTreeSet::new()]
    } else if group_spec.with_rollup {
        let mut item_sets = Vec::with_capacity(group_spec.items.len());
        for item in &group_spec.items {
            let mut s = BTreeSet::new();
            let mut leaves = Vec::new();
            collect_tuple_leaves(item, &mut leaves)?;
            for leaf in leaves {
                s.insert(intern_key(leaf)?);
            }
            item_sets.push(s);
        }
        (0..=item_sets.len())
            .rev()
            .map(|len| {
                let mut combined = BTreeSet::new();
                for s in &item_sets[..len] {
                    combined.extend(s.iter().copied());
                }
                combined
            })
            .collect()
    } else {
        let mut all_item_options: Vec<Vec<BTreeSet<usize>>> =
            Vec::with_capacity(group_spec.items.len());
        for item in &group_spec.items {
            match unwrap_parens(item) {
                Expr::Rollup(groups) => {
                    let mut elem_sets = Vec::with_capacity(groups.len());
                    for grp in groups {
                        let mut s = BTreeSet::new();
                        let mut leaves = Vec::new();
                        for e in grp {
                            collect_tuple_leaves(e, &mut leaves)?;
                        }
                        for leaf in leaves {
                            s.insert(intern_key(leaf)?);
                        }
                        elem_sets.push(s);
                    }
                    let opts: Vec<BTreeSet<usize>> = (0..=elem_sets.len())
                        .rev()
                        .map(|len| {
                            let mut combined = BTreeSet::new();
                            for s in &elem_sets[..len] {
                                combined.extend(s.iter().copied());
                            }
                            combined
                        })
                        .collect();
                    all_item_options.push(opts);
                }
                Expr::Tuple(elems) => {
                    let mut s = BTreeSet::new();
                    let mut leaves = Vec::new();
                    for e in elems {
                        collect_tuple_leaves(e, &mut leaves)?;
                    }
                    for leaf in leaves {
                        s.insert(intern_key(leaf)?);
                    }
                    all_item_options.push(vec![s]);
                }
                Expr::Cube(_) => return Err("GROUP BY CUBE is not supported yet".into()),
                Expr::GroupingSets(_) => {
                    return Err("GROUP BY GROUPING SETS is not supported yet".into())
                }
                other => {
                    let idx = intern_key(other)?;
                    all_item_options.push(vec![BTreeSet::from([idx])]);
                }
            }
        }
        let mut sets = vec![BTreeSet::new()];
        for opts in all_item_options {
            let mut next = Vec::with_capacity(sets.len() * opts.len());
            for prefix in &sets {
                for opt in &opts {
                    let mut combined = prefix.clone();
                    combined.extend(opt.iter().copied());
                    next.push(combined);
                }
            }
            sets = next;
        }
        sets
    };

    let with_totals = group_spec.with_totals;
    if with_totals && group_keys.is_empty() {
        return Err("WITH TOTALS requires at least one grouping key".into());
    }

    // 2. Collect every aggregate call and GROUPING(...) call, and rewrite post-agg expressions
    //    (SELECT, HAVING, ORDER BY, LIMIT BY) to reference synthetic `__gk_<i>`, `__agg_<j>`, `__grp_<k>`.
    let mut agg_specs: Vec<AggSpec> = Vec::new();
    let mut agg_map: HashMap<CanonicalExpr, usize> = HashMap::new();
    let mut grouping_calls: Vec<Vec<usize>> = Vec::new();
    let mut grouping_map: HashMap<Vec<usize>, usize> = HashMap::new();

    validate_grouped_named_windows(
        named_windows,
        &key_map,
        &schema,
        source_schema,
        aliases,
        is_ch,
    )?;

    let mut rewrite_post =
        |e: &Expr, alias_src: Option<&HashMap<String, Expr>>, clause_label: &str| -> R<Expr> {
            let mut out = e.clone();
            if let Some(amap) = alias_src {
                substitute_aliases_order(&mut out, amap, &out_map, &schema, is_ch, clause_label)?;
                validate_no_grouping_in_aggs(&out)?;
            }
            window::inline_named_windows_in_expr(&mut out, named_windows)?;
            let mut err: Option<String> = None;
            walk_expr_pre_mut(&mut out, &mut |node| {
                if err.is_some() {
                    return false;
                }
                if let Expr::Function(f) = node {
                    if is_grouping_call(f) {
                        let select_aliases = is_ch.then_some((aliases, schema.as_ref()));
                        match validate_and_resolve_grouping(
                            f,
                            &key_map,
                            source_schema,
                            select_aliases,
                            is_ch,
                        ) {
                            Ok(arg_indices) => {
                                let idx = if let Some(&i) = grouping_map.get(&arg_indices) {
                                    i
                                } else {
                                    let i = grouping_calls.len();
                                    grouping_calls.push(arg_indices.clone());
                                    grouping_map.insert(arg_indices, i);
                                    i
                                };
                                *node = Expr::Identifier(Ident::new(format!("__grp_{idx}")));
                                return false;
                            }
                            Err(msg) => {
                                err = Some(msg);
                                return false;
                            }
                        }
                    }
                    if is_aggregate_call(f) {
                        let sig = norm_expr_for_dialect(
                            &Expr::Function(f.clone()),
                            source_schema,
                            Some(is_ch),
                        );
                        let idx = if let Some(&i) = agg_map.get(&sig) {
                            i
                        } else {
                            match parse_agg(f) {
                                Ok(spec) => {
                                    let i = agg_specs.len();
                                    agg_specs.push(spec);
                                    agg_map.insert(sig, i);
                                    i
                                }
                                Err(msg) => {
                                    err = Some(msg);
                                    return false;
                                }
                            }
                        };
                        *node = Expr::Identifier(Ident::new(format!("__agg_{idx}")));
                        return false;
                    }
                }
                if let Some(&ki) =
                    key_map.get(&norm_expr_for_dialect(node, source_schema, Some(is_ch)))
                {
                    *node = Expr::Identifier(Ident::new(format!("__gk_{ki}")));
                    return false;
                }
                true
            });
            if let Some(msg) = err {
                return Err(msg);
            }
            Ok(out)
        };

    let mut post_proj = Vec::with_capacity(proj.len());
    for (e, name) in proj {
        post_proj.push((rewrite_post(e, None, "SELECT")?, name.clone()));
    }
    let post_having = match having {
        Some(h) => Some(rewrite_post(h, is_ch.then_some(aliases), "HAVING")?),
        None => None,
    };
    let mut resolved_order = Vec::new();
    let mut post_order_extras: Vec<(Expr, String)> = Vec::new();
    if let Some(ob) = order_by {
        if let OrderByKind::Expressions(list) = &ob.kind {
            for (i, o) in list.iter().enumerate() {
                let route =
                    classify_order_or_limit_item(&o.expr, "ORDER BY", true, proj.len(), &out_map)?;
                if is_distinct {
                    if parse_positional_ordinal(&o.expr, proj.len(), "ORDER BY")?.is_some() {
                        resolved_order.push(o.expr.clone());
                    } else {
                        resolved_order.push(rewrite_post(
                            &o.expr,
                            Some(order_aliases),
                            "ORDER BY",
                        )?);
                    }
                } else if matches!(route, OrderRoute::NeedsExtra) {
                    post_order_extras.push((
                        rewrite_post(&o.expr, Some(order_aliases), "ORDER BY")?,
                        format!("__ord_{i}"),
                    ));
                }
            }
        }
    }
    let mut resolved_limit_by = Vec::new();
    for (i, e) in limit_by.iter().enumerate() {
        let route = classify_order_or_limit_item(e, "LIMIT BY", false, proj.len(), &out_map)?;
        if is_distinct {
            resolved_limit_by.push(rewrite_post(e, Some(order_aliases), "LIMIT BY")?);
        } else if matches!(route, OrderRoute::NeedsExtra) {
            post_order_extras.push((
                rewrite_post(e, Some(order_aliases), "LIMIT BY")?,
                format!("__lby_{i}"),
            ));
        }
    }

    let distinct_plan = if is_distinct {
        Some(DistinctOrderPlan::prepare(
            &post_proj,
            &resolved_order,
            &resolved_limit_by,
            source_schema,
            is_ch,
        )?)
    } else {
        None
    };

    let mut win_extract = window::WindowExtract::with_dialect(is_ch);
    for (e, _) in &mut post_proj {
        win_extract.extract_from_expr(e)?;
    }
    for (e, _) in &mut post_order_extras {
        win_extract.extract_from_expr(e)?;
    }

    // 3. Determine columns needed from storage.
    let mut scan_exprs: Vec<&Expr> = group_keys.iter().collect();
    if let Some(f) = filter {
        scan_exprs.push(f);
    }
    for sp in &agg_specs {
        scan_exprs.extend(sp.args.iter());
        if let Some(c) = &sp.cond {
            scan_exprs.push(c);
        }
    }
    let cols = referenced_columns(&scan_exprs, &schema);

    // 4. Parallel scan + local hash aggregation per worker.
    let states: Vec<GroupState<'_>> = scan_parallel(
        input,
        &cols,
        filter,
        cx,
        workers,
        || GroupState::new(cx),
        |st, b| update_group_state(st, b, &group_keys, &agg_specs, cx),
    )?;

    // 5. Merge worker states.
    let mut merged = GroupState::new(cx);
    for st in states {
        if st.accs.is_none() {
            continue;
        }
        if merged.accs.is_none() {
            merged = st;
            continue;
        }
        let has_bpchar_keys = merged
            .key_kinds
            .as_ref()
            .is_some_and(|ks| ks.contains(&StrKind::Bpchar));
        let nk = group_keys.len();
        let mut map = Vec::with_capacity(st.keys.len());
        for (old_gid, k) in st.keys.into_iter().enumerate() {
            let next_id = merged.keys.len() as u32;
            let gid = *merged.index.entry(k.clone()).or_insert_with(|| {
                merged.key_bytes += k.len();
                merged.keys.push(k);
                if has_bpchar_keys {
                    merged.key_reps.push(vec![None; nk]);
                }
                next_id
            });
            if has_bpchar_keys {
                if let Some(src_rep) = st.key_reps.get(old_gid) {
                    let dst_rep = &mut merged.key_reps[gid as usize];
                    for (dst, src) in dst_rep.iter_mut().zip(src_rep.iter()) {
                        if let Some(s) = src {
                            if dst.as_ref().is_none_or(|cur| s.len() > cur.len()) {
                                let old_len = dst.as_ref().map_or(0, String::len);
                                merged.rep_bytes = merged.rep_bytes + s.len() - old_len;
                                *dst = Some(s.clone());
                            }
                        }
                    }
                }
            }
            map.push(gid);
        }
        let ng = merged.keys.len();
        let target_accs = merged.accs.as_mut().unwrap();
        for (a, o) in target_accs
            .iter_mut()
            .zip(st.accs.expect("accs checked").into_iter())
        {
            a.merge(o, &map, ng)?;
        }
        drop(st.guard);
        merged.guard.resize(merged.estimated_bytes())?;
    }

    // 6. Decode detail keys and compute metadata.
    let ng_detail = merged.keys.len();
    let empty_batch = RecordBatch::new_empty(schema.clone());

    let key_types = match merged.key_types {
        Some(t) => t,
        None => group_keys
            .iter()
            .map(|k| eval(k, &empty_batch, cx).map(|v| v.dt().clone()))
            .collect::<R<_>>()?,
    };
    let key_kinds = match merged.key_kinds {
        Some(k) => k,
        None => group_keys
            .iter()
            .map(|k| eval(k, &empty_batch, cx).map(|v| v.str_kind()))
            .collect::<R<_>>()?,
    };

    let mut agg_out_kinds = Vec::with_capacity(agg_specs.len());
    for sp in &agg_specs {
        let sk = if matches!(
            sp.func,
            AggFn::Min | AggFn::Max | AggFn::Any | AggFn::AnyLast | AggFn::ArgMin | AggFn::ArgMax
        ) && !sp.args.is_empty()
        {
            eval(&sp.args[0], &empty_batch, cx)?.str_kind()
        } else {
            StrKind::Text
        };
        agg_out_kinds.push(sk);
    }

    let detail_key_arrays: Vec<ArrayRef> = if group_keys.is_empty() {
        vec![]
    } else if ng_detail == 0 {
        key_types
            .iter()
            .map(|t| arrow::array::new_empty_array(t))
            .collect()
    } else {
        let non_null_fields: Vec<SortField> = key_types
            .iter()
            .filter(|t| **t != DataType::Null)
            .cloned()
            .map(SortField::new)
            .collect();
        let decoded_non_null: Vec<ArrayRef> = if non_null_fields.is_empty() {
            vec![]
        } else {
            let conv = RowConverter::new(non_null_fields).map_err(ae)?;
            let parser = conv.parser();
            let rows: Vec<_> = merged.keys.iter().map(|b| parser.parse(b)).collect();
            conv.convert_rows(rows).map_err(ae)?
        };
        let mut nn_iter = decoded_non_null.into_iter();
        let mut arrs = Vec::with_capacity(group_keys.len());
        for i in 0..group_keys.len() {
            if key_types[i] == DataType::Null {
                arrs.push(arrow::array::new_null_array(&DataType::Null, ng_detail));
            } else if key_kinds[i] == StrKind::Bpchar {
                let _ = nn_iter.next();
                let reps: Vec<Option<String>> = (0..ng_detail)
                    .map(|g| merged.key_reps[g][i].clone())
                    .collect();
                arrs.push(Arc::new(StringArray::from(reps)) as ArrayRef);
            } else {
                arrs.push(nn_iter.next().expect("decoded key column"));
            }
        }
        arrs
    };

    let is_fast_single =
        grouping_sets.len() == 1 && grouping_sets[0].len() == group_keys.len() && !with_totals;

    let mut base_accs = merged.accs;
    let totals_agg_batch = if with_totals && ng_detail > 0 {
        let cloned: Vec<Box<dyn Acc>> = base_accs
            .as_ref()
            .expect("base accs available when ng_detail > 0")
            .iter()
            .map(|a| a.clone_box())
            .collect();
        Some(build_grouping_set_batch(
            &BTreeSet::new(),
            ng_detail,
            &detail_key_arrays,
            &key_types,
            &key_kinds,
            &agg_specs,
            &agg_out_kinds,
            &grouping_calls,
            Some(cloned),
            &empty_batch,
            cx,
        )?)
    } else {
        None
    };

    let mut agg_batch = if is_fast_single {
        build_grouping_set_batch(
            &grouping_sets[0],
            ng_detail,
            &detail_key_arrays,
            &key_types,
            &key_kinds,
            &agg_specs,
            &agg_out_kinds,
            &grouping_calls,
            base_accs.take(),
            &empty_batch,
            cx,
        )?
    } else {
        let mut level_batches = Vec::with_capacity(grouping_sets.len());
        let last_non_empty_idx = if ng_detail > 0 {
            Some(grouping_sets.len() - 1)
        } else {
            None
        };
        for (idx, gs) in grouping_sets.iter().enumerate() {
            if ng_detail == 0 && !gs.is_empty() {
                continue;
            }
            let accs_for_level = if ng_detail > 0 {
                if Some(idx) == last_non_empty_idx {
                    base_accs.take()
                } else {
                    Some(
                        base_accs
                            .as_ref()
                            .expect("base accs available")
                            .iter()
                            .map(|a| a.clone_box())
                            .collect(),
                    )
                }
            } else {
                None
            };
            level_batches.push(build_grouping_set_batch(
                gs,
                ng_detail,
                &detail_key_arrays,
                &key_types,
                &key_kinds,
                &agg_specs,
                &agg_out_kinds,
                &grouping_calls,
                accs_for_level,
                &empty_batch,
                cx,
            )?);
        }
        if level_batches.is_empty() {
            // ng_detail == 0 and no empty grouping set `()`: emit 0-row batch with full schema.
            build_grouping_set_batch(
                &grouping_sets[0],
                0,
                &detail_key_arrays,
                &key_types,
                &key_kinds,
                &agg_specs,
                &agg_out_kinds,
                &grouping_calls,
                None,
                &empty_batch,
                cx,
            )?
        } else {
            concat_all(&level_batches)?
        }
    };

    // 7. HAVING filter, followed by window evaluation.
    let mut agg_guard = MemGuard::from_batch(&cx.budget, &agg_batch)?;
    drop(detail_key_arrays);
    drop(merged.guard);
    drop(merged.index);
    drop(merged.keys);
    drop(merged.key_reps);
    if let Some(h) = &post_having {
        agg_batch = apply_filter(&agg_batch, Some(h), cx)?;
        agg_guard.resize(batch_mem_bytes(&agg_batch))?;
    }
    let pre_win_cols = agg_batch.num_columns();
    if !win_extract.specs.is_empty() {
        agg_batch = window::eval_windows(&agg_batch, &win_extract.specs, cx)?;
        agg_guard.resize(batch_mem_bytes(&agg_batch))?;
    }

    // 8. Final SELECT projection (+ any extra ORDER BY expressions + WITH TOTALS projection).
    let out = eval_projection_batch(&post_proj, &agg_batch, cx)?;
    let out_guard = MemGuard::from_batch(&cx.budget, &out)?;
    let totals = if let Some(mut tot_agg) = totals_agg_batch {
        if !win_extract.specs.is_empty() {
            let mut fields = tot_agg.schema().fields().to_vec();
            let mut arrays = tot_agg.columns().to_vec();
            for col_idx in pre_win_cols..agg_batch.num_columns() {
                let wf = agg_batch.schema().field(col_idx).clone();
                let sk = schema_str_kind(agg_batch.schema_ref(), col_idx);
                fields.push(Arc::new(field_with_str_kind(
                    wf.name(),
                    wf.data_type().clone(),
                    sk,
                )));
                arrays.push(arrow::array::new_null_array(wf.data_type(), 1));
            }
            tot_agg = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(ae)?;
        }
        Some(eval_projection_batch(&post_proj, &tot_agg, cx)?)
    } else {
        None
    };

    if let Some(plan) = distinct_plan {
        drop(agg_batch);
        drop(agg_guard);
        let out = distinct_batch(&out, cx)?;
        drop(out_guard);
        let _d_guard = MemGuard::from_batch(&cx.budget, &out)?;
        let ext = plan.eval(&out, cx)?;
        return Ok(SelectOutput {
            batch: out,
            extra: ext,
            totals,
            already_sorted: false,
        });
    }
    let extra = if post_order_extras.is_empty() {
        None
    } else {
        Some(eval_projection_batch(&post_order_extras, &agg_batch, cx)?)
    };
    Ok(SelectOutput {
        batch: out,
        extra,
        totals,
        already_sorted: false,
    })
}

fn update_group_state(
    st: &mut GroupState<'_>,
    b: &RecordBatch,
    group_keys: &[Expr],
    agg_specs: &[AggSpec],
    cx: &Ctx,
) -> R<()> {
    cx.budget.check_not_cancelled()?;
    let n = b.num_rows();
    if n == 0 {
        return Ok(());
    }
    let gids: Vec<u32> = if group_keys.is_empty() {
        if st.keys.is_empty() {
            st.keys.push(Vec::new());
            st.index.insert(Vec::new(), 0);
        }
        vec![0u32; n]
    } else {
        let k_cvs: Vec<CV> = group_keys
            .iter()
            .map(|k| eval(k, b, cx))
            .collect::<R<_>>()?;
        let kinds = st
            .key_kinds
            .get_or_insert_with(|| k_cvs.iter().map(|c| c.str_kind()).collect())
            .clone();
        let has_bpchar = kinds.iter().any(|&k| k == StrKind::Bpchar);
        let cols: Vec<ArrayRef> = k_cvs.into_iter().map(|c| c.to_array(n)).collect::<R<_>>()?;
        let conv_cols: Vec<ArrayRef> = cols
            .iter()
            .zip(&kinds)
            .map(|(c, &k)| {
                if *c.data_type() == DataType::Null {
                    Ok(c.clone())
                } else if k == StrKind::Bpchar {
                    trim_bpchar_array(c)
                } else {
                    canonicalize_float_array(c)
                }
            })
            .collect::<R<_>>()?;
        let types = st
            .key_types
            .get_or_insert_with(|| conv_cols.iter().map(|c| c.data_type().clone()).collect())
            .clone();
        let active_conv_cols: Vec<ArrayRef> = conv_cols
            .into_iter()
            .filter(|c| *c.data_type() != DataType::Null)
            .collect();
        if active_conv_cols.is_empty() {
            if st.keys.is_empty() {
                st.keys.push(Vec::new());
                st.index.insert(Vec::new(), 0);
                if has_bpchar {
                    st.key_reps.push(vec![None; cols.len()]);
                }
            }
            vec![0u32; n]
        } else {
            let fields: Vec<SortField> = types
                .iter()
                .filter(|t| **t != DataType::Null)
                .cloned()
                .map(SortField::new)
                .collect();
            let conv = RowConverter::new(fields).map_err(ae)?;
            let rows = conv.convert_columns(&active_conv_cols).map_err(ae)?;
            let _rows_guard = MemGuard::new(&cx.budget, rows.size())?;
            let mut gids = Vec::with_capacity(n);
            for i in 0..n {
                let row = rows.row(i);
                let bytes = row.as_ref();
                let gid = if let Some(&id) = st.index.get(bytes) {
                    if has_bpchar {
                        let rep = &mut st.key_reps[id as usize];
                        for (ci, &k) in kinds.iter().enumerate() {
                            if k == StrKind::Bpchar && !cols[ci].is_null(i) {
                                let val = cols[ci].as_string::<i32>().value(i);
                                if rep[ci].as_ref().is_none_or(|cur| val.len() > cur.len()) {
                                    let old_len = rep[ci].as_ref().map_or(0, String::len);
                                    st.rep_bytes = st.rep_bytes + val.len() - old_len;
                                    rep[ci] = Some(val.to_string());
                                }
                            }
                        }
                    }
                    id
                } else {
                    let id = st.keys.len() as u32;
                    let owned = bytes.to_vec();
                    st.key_bytes += owned.len();
                    st.index.insert(owned.clone(), id);
                    st.keys.push(owned);
                    if has_bpchar {
                        let mut rep = vec![None; cols.len()];
                        for (ci, &k) in kinds.iter().enumerate() {
                            if k == StrKind::Bpchar && !cols[ci].is_null(i) {
                                let s = cols[ci].as_string::<i32>().value(i).to_string();
                                st.rep_bytes += s.len();
                                rep[ci] = Some(s);
                            }
                        }
                        st.key_reps.push(rep);
                    }
                    id
                };
                gids.push(gid);
            }
            gids
        }
    };
    let ng = st.keys.len();

    // Evaluate all aggregate inputs before mutating accumulators.
    let mut evaluated: Vec<(Vec<ArrayRef>, Vec<bool>, Option<BooleanArray>)> =
        Vec::with_capacity(agg_specs.len());
    let mut _eval_guard = MemGuard::empty(&cx.budget);
    for sp in agg_specs {
        let arg_cvs: Vec<CV> = sp.args.iter().map(|a| eval(a, b, cx)).collect::<R<_>>()?;
        let arg_bpchar: Vec<bool> = arg_cvs
            .iter()
            .map(|c| c.str_kind() == StrKind::Bpchar)
            .collect();
        let raw_args: Vec<ArrayRef> = arg_cvs
            .into_iter()
            .map(|c| c.to_array(n))
            .collect::<R<_>>()?;
        let args = canon_args(&raw_args)?;
        for a in &args {
            _eval_guard.add(a.get_array_memory_size())?;
        }
        let mask = match &sp.cond {
            Some(c) => Some(bool_mask(&eval(c, b, cx)?, n)?),
            None => None,
        };
        if let Some(m) = &mask {
            _eval_guard.add(m.get_array_memory_size())?;
        }
        evaluated.push((args, arg_bpchar, mask));
    }

    if st.accs.is_none() {
        let mut accs = Vec::with_capacity(agg_specs.len());
        for (sp, (args, arg_bpchar, _)) in agg_specs.iter().zip(&evaluated) {
            let dts: Vec<DataType> = args.iter().map(|a| a.data_type().clone()).collect();
            accs.push(make_acc(sp, &dts, arg_bpchar, cx.dialect)?);
        }
        st.accs = Some(accs);
    }

    for (acc, (args, _, mask)) in st.accs.as_mut().unwrap().iter_mut().zip(&evaluated) {
        acc.update(&gids, ng, args, mask.as_ref())?;
    }
    drop(_eval_guard);
    drop(evaluated);
    st.guard.resize(st.estimated_bytes())?;
    Ok(())
}

// ---------------------------------------------------------------------------------------
// ORDER BY, LIMIT BY, DISTINCT, UNION, slicing
// ---------------------------------------------------------------------------------------

fn sort_indices_limit(
    out: &RecordBatch,
    extra: Option<&RecordBatch>,
    ob: &sqlparser::ast::OrderBy,
    cx: &Ctx,
    limit: Option<usize>,
) -> R<UInt32Array> {
    cx.budget.check_not_cancelled()?;
    let mut cols = Vec::new();
    let mut _norm_guard = MemGuard::empty(&cx.budget);
    match &ob.kind {
        OrderByKind::All(opts) => {
            let descending = opts.asc == Some(false);
            let nulls_first = opts.nulls_first.unwrap_or(if cx.dialect.is_clickhouse() {
                false
            } else {
                descending
            });
            for (i, c) in out.columns().iter().enumerate() {
                let values = if schema_str_kind(out.schema_ref(), i) == StrKind::Bpchar {
                    trim_bpchar_array(c)?
                } else {
                    canonicalize_float_array(c)?
                };
                if !Arc::ptr_eq(&values, c) {
                    _norm_guard.add(values.get_array_memory_size())?;
                }
                cols.push(sort::SortColumn {
                    values,
                    options: Some(sort::SortOptions {
                        descending,
                        nulls_first,
                    }),
                });
            }
        }
        OrderByKind::Expressions(exprs) => {
            for (i, o) in exprs.iter().enumerate() {
                let (arr, sk, freshly_evaled) = if let Some(ord) =
                    parse_positional_ordinal(&o.expr, out.num_columns(), "ORDER BY")?
                {
                    (
                        out.column(ord - 1).clone(),
                        schema_str_kind(out.schema_ref(), ord - 1),
                        false,
                    )
                } else if let Some((eb, idx)) = extra.and_then(|eb| {
                    find_col(eb.schema_ref(), &format!("__ord_{i}")).map(|idx| (eb, idx))
                }) {
                    (
                        eb.column(idx).clone(),
                        schema_str_kind(eb.schema_ref(), idx),
                        false,
                    )
                } else {
                    let cv = eval(&o.expr, out, cx)?;
                    (cv.to_array(out.num_rows())?, cv.str_kind(), true)
                };
                if freshly_evaled {
                    _norm_guard.add(arr.get_array_memory_size())?;
                }
                let values = if sk == StrKind::Bpchar {
                    trim_bpchar_array(&arr)?
                } else {
                    canonicalize_float_array(&arr)?
                };
                if !Arc::ptr_eq(&values, &arr) {
                    _norm_guard.add(values.get_array_memory_size())?;
                }
                let descending = o.options.asc == Some(false);
                let nulls_first = o
                    .options
                    .nulls_first
                    .unwrap_or(if cx.dialect.is_clickhouse() {
                        false
                    } else {
                        descending
                    });
                cols.push(sort::SortColumn {
                    values,
                    options: Some(sort::SortOptions {
                        descending,
                        nulls_first,
                    }),
                });
            }
        }
    }
    if cols.is_empty() {
        let len = match limit {
            Some(l) => out.num_rows().min(l),
            None => out.num_rows(),
        };
        return Ok(UInt32Array::from_iter_values(0..len as u32));
    }
    let idx_len = limit.map_or(out.num_rows(), |l| l.min(out.num_rows()));
    let sort_overhead =
        idx_len * std::mem::size_of::<u32>() + out.num_rows() * std::mem::size_of::<u32>();
    _norm_guard.add(sort_overhead)?;
    sort::lexsort_to_indices(&cols, limit).map_err(ae)
}

pub(super) fn take_batch(b: &RecordBatch, idx: &UInt32Array) -> R<RecordBatch> {
    let cols: Vec<ArrayRef> = b
        .columns()
        .iter()
        .map(|c| kernels::take::take(c.as_ref(), idx, None).map_err(ae))
        .collect::<R<_>>()?;
    RecordBatch::try_new(b.schema(), cols).map_err(ae)
}

fn slice_batch(b: &RecordBatch, offset: usize, limit: Option<usize>) -> RecordBatch {
    let n = b.num_rows();
    if offset >= n {
        return b.slice(0, 0);
    }
    let len = limit.map(|l| l.min(n - offset)).unwrap_or(n - offset);
    b.slice(offset, len)
}

fn apply_limit_by(
    out: &RecordBatch,
    extra: Option<&RecordBatch>,
    by_exprs: &[Expr],
    per_group: usize,
    offset: usize,
    cx: &Ctx,
) -> R<RecordBatch> {
    let n = out.num_rows();
    if n == 0 {
        return Ok(out.clone());
    }
    let mut key_cols = Vec::with_capacity(by_exprs.len());
    let mut _lby_guard = MemGuard::empty(&cx.budget);
    for (i, e) in by_exprs.iter().enumerate() {
        let (arr, sk) = if let Some((eb, idx)) = extra
            .and_then(|eb| find_col(eb.schema_ref(), &format!("__lby_{i}")).map(|idx| (eb, idx)))
        {
            (
                eb.column(idx).clone(),
                schema_str_kind(eb.schema_ref(), idx),
            )
        } else {
            let cv = eval(e, out, cx)?;
            (cv.to_array(n)?, cv.str_kind())
        };
        let arr = if sk == StrKind::Bpchar {
            trim_bpchar_array(&arr)?
        } else {
            canonicalize_float_array(&arr)?
        };
        _lby_guard.add(arr.get_array_memory_size())?;
        key_cols.push(arr);
    }
    let fields: Vec<SortField> = key_cols
        .iter()
        .map(|c| SortField::new(c.data_type().clone()))
        .collect();
    let conv = RowConverter::new(fields).map_err(ae)?;
    let rows = conv.convert_columns(&key_cols).map_err(ae)?;
    _lby_guard.add(rows.size())?;
    let mut counts: hashbrown::HashMap<Vec<u8>, usize> = hashbrown::HashMap::new();
    let mut keep = Vec::new();
    let mut key_bytes = 0usize;
    let max_count = offset.saturating_add(per_group);
    for i in 0..n {
        let row = rows.row(i);
        let bytes = row.as_ref();
        let c = if let Some(c) = counts.get_mut(bytes) {
            c
        } else {
            key_bytes += bytes.len();
            counts.entry(bytes.to_vec()).or_insert(0)
        };
        *c += 1;
        if *c > offset && *c <= max_count {
            keep.push(i as u32);
        }
    }
    _lby_guard
        .add(key_bytes + counts.capacity() * (std::mem::size_of::<(Vec<u8>, usize)>() + 1))?;
    take_batch(out, &UInt32Array::from(keep))
}

pub(super) fn distinct_batch(b: &RecordBatch, cx: &Ctx) -> R<RecordBatch> {
    let n = b.num_rows();
    if n <= 1 || b.num_columns() == 0 {
        return Ok(b.clone());
    }
    let mut _dist_guard = MemGuard::empty(&cx.budget);
    let cols: Vec<ArrayRef> = b
        .columns()
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let norm = if schema_str_kind(b.schema_ref(), i) == StrKind::Bpchar {
                trim_bpchar_array(c)?
            } else {
                canonicalize_float_array(c)?
            };
            if !Arc::ptr_eq(&norm, c) {
                _dist_guard.add(norm.get_array_memory_size())?;
            }
            Ok(norm)
        })
        .collect::<R<_>>()?;
    let fields: Vec<SortField> = cols
        .iter()
        .map(|c| SortField::new(c.data_type().clone()))
        .collect();
    let conv = RowConverter::new(fields).map_err(ae)?;
    let rows = conv.convert_columns(&cols).map_err(ae)?;
    _dist_guard.add(rows.size())?;
    let mut seen: hashbrown::HashSet<Vec<u8>> = hashbrown::HashSet::with_capacity(n);
    _dist_guard.add(seen.capacity() * (std::mem::size_of::<Vec<u8>>() + 1))?;
    let mut keep = Vec::with_capacity(n);
    let mut key_bytes = 0usize;
    for i in 0..n {
        let row = rows.row(i);
        let kb = row.as_ref();
        if !seen.contains(kb) {
            key_bytes += kb.len();
            seen.insert(kb.to_vec());
            keep.push(i as u32);
        }
    }
    _dist_guard.add(key_bytes)?;
    take_batch(b, &UInt32Array::from(keep))
}

fn union_batches(l: RecordBatch, r: RecordBatch) -> R<RecordBatch> {
    if l.num_columns() != r.num_columns() {
        return Err("UNION queries must have the same number of columns".into());
    }
    let mut fields = Vec::with_capacity(l.num_columns());
    let mut lcols = Vec::with_capacity(l.num_columns());
    let mut rcols = Vec::with_capacity(r.num_columns());
    for i in 0..l.num_columns() {
        let lf = l.schema().field(i).clone();
        let rf = r.schema().field(i).clone();
        let dt = common_type(lf.data_type(), rf.data_type())
            .ok_or("incompatible column types in UNION")?;
        if is_str(&dt) {
            let l_kind = schema_str_kind(l.schema_ref(), i);
            let r_kind = schema_str_kind(r.schema_ref(), i);
            let out_kind = match (is_str(lf.data_type()), is_str(rf.data_type())) {
                (true, true) => common_str_kind(l_kind, r_kind),
                (true, false) => l_kind,
                (false, true) => r_kind,
                (false, false) => StrKind::Text,
            };
            lcols.push(apply_str_cast(l.column(i), l_kind, out_kind, None)?);
            rcols.push(apply_str_cast(r.column(i), r_kind, out_kind, None)?);
            fields.push(field_with_str_kind(lf.name(), dt, out_kind));
        } else {
            lcols.push(cast_arr(l.column(i), &dt)?);
            rcols.push(cast_arr(r.column(i), &dt)?);
            fields.push(Field::new(lf.name(), dt, true));
        }
    }
    let schema = Arc::new(Schema::new(fields));
    let lb = RecordBatch::try_new(schema.clone(), lcols).map_err(ae)?;
    let rb = RecordBatch::try_new(schema.clone(), rcols).map_err(ae)?;
    kernels::concat::concat_batches(&schema, &[lb, rb]).map_err(ae)
}

pub(super) fn concat_all(batches: &[RecordBatch]) -> R<RecordBatch> {
    if batches.len() == 1 {
        return Ok(batches[0].clone());
    }
    let schema = batches[0].schema();
    kernels::concat::concat_batches(&schema, batches).map_err(ae)
}

fn const_usize(e: &Expr, cx: &Ctx) -> R<usize> {
    let empty = RecordBatch::new_empty(Arc::new(Schema::empty()));
    let v = eval(e, &empty, cx)?;
    let CV::Scalar(a, _) = v else {
        return Err("LIMIT/OFFSET must be a constant integer".into());
    };
    if *a.data_type() == DataType::Null || a.is_null(0) {
        return Err("LIMIT/OFFSET cannot be NULL".into());
    }
    let a = cast_arr(&a, &DataType::Int64)?;
    if a.is_null(0) {
        return Err("LIMIT/OFFSET cannot be NULL".into());
    }
    let n = a.as_primitive::<arrow::datatypes::Int64Type>().value(0);
    usize::try_from(n).map_err(|_| "LIMIT/OFFSET must be non-negative".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        exec_v2::try_execute_native,
        format_v2::{
            reader::PartReader,
            writer::{
                finalize_part_dir, write_f64_column, write_i32_column, write_i64_column,
                write_utf8_column,
            },
            ColType, ColumnMeta, CompressionCodec, PartMetaExt,
        },
    };

    fn make_table(name: &str) -> (std::path::PathBuf, V2TableDesc) {
        let dir = std::env::temp_dir().join(format!(
            "pg_lamina_ch_compat_{}_{}",
            name,
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let n = 400usize;
        // Regions: 10, 20, 30, 40
        let region: Vec<i32> = (0..n).map(|i| ((i % 4) as i32 + 1) * 10).collect();
        // Users: 200 distinct
        let user_id: Vec<i64> = (0..n).map(|i| (i % 200) as i64 + 1).collect();
        // Amounts: 1.0 .. 400.0
        let amount: Vec<f64> = (0..n).map(|i| (i + 1) as f64).collect();
        // EventDate: 2024-01-01 .. 2024-01-20 (day 19723..)
        let base_day = time::days_from_civil(2024, 1, 1) as i32;
        let event_date: Vec<i32> = (0..n).map(|i| base_day + (i % 20) as i32).collect();
        // EventTime: 2024-01-01 00:00:00 + i * 15 min
        let base_us = (base_day as i64) * time::US_PER_DAY;
        let event_time: Vec<i64> = (0..n)
            .map(|i| base_us + (i as i64) * 15 * time::US_PER_MIN)
            .collect();
        let urls: Vec<Option<String>> = (0..n)
            .map(|i| {
                Some(match i % 3 {
                    0 => format!("https://www.google.com/search?q=item_{i}"),
                    1 => format!("https://docs.clickhouse.com/sql/{i}"),
                    _ => String::new(),
                })
            })
            .collect();

        let w0 = write_i32_column(&dir, 0, &region, None, CompressionCodec::Zstd).unwrap();
        let w1 = write_i64_column(&dir, 1, &user_id, None, CompressionCodec::Zstd).unwrap();
        let w2 = write_f64_column(&dir, 2, &amount, None, CompressionCodec::Zstd).unwrap();
        let w3 = write_i32_column(&dir, 3, &event_date, None, CompressionCodec::Zstd).unwrap();
        let w4 = write_i64_column(&dir, 4, &event_time, None, CompressionCodec::Zstd).unwrap();
        let w5 =
            write_utf8_column(&dir, 5, n, |r| urls[r].as_deref(), CompressionCodec::Zstd).unwrap();

        let meta =
            |name: &str, ct: ColType, w: crate::format_v2::writer::WrittenColumn| ColumnMeta {
                name: name.into(),
                col_type: ct,
                pg_oid: ct.default_pg_oid(),
                nullable: true,
                encoding: w.encoding,
                codec: w.codec,
                has_nulls: w.has_nulls,
                data_bytes: w.data_bytes,
            };
        let cols = vec![
            meta("region", ColType::I32, w0),
            meta("user_id", ColType::I64, w1),
            meta("amount", ColType::F64, w2),
            meta("event_date", ColType::Date32, w3),
            meta("event_time", ColType::TsMicro, w4),
            meta("url", ColType::Utf8, w5),
        ];
        finalize_part_dir(&dir, n as u64, vec![], cols, None).unwrap();
        let part = Arc::new(PartReader::open(&dir).unwrap());
        let desc = V2TableDesc {
            table_id: 1,
            name: "events".into(),
            schema: part.meta().arrow_schema(),
            sort_keys: vec![],
            row_count: n as u64,
            parts: vec![part],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };
        (dir, desc)
    }

    fn q_ch(sql: &str, desc: &V2TableDesc) -> Vec<Value> {
        try_execute_native(sql, desc, 4, SqlDialect::ClickHouse)
            .unwrap()
            .unwrap()
    }

    fn q_pg(sql: &str, desc: &V2TableDesc) -> Vec<Value> {
        try_execute_native(sql, desc, 4, SqlDialect::Postgres)
            .unwrap()
            .unwrap()
    }

    #[test]
    fn clickhouse_layer1_fast_path_rewrites() {
        let (dir, desc) = make_table("l1");
        // count(), PREWHERE, notEmpty(), toDate(), SETTINGS, FORMAT, LIMIT offset, count
        let r = q_ch(
            "SELECT count() AS c, uniqExact(user_id) AS u FROM events PREWHERE region = 10 WHERE notEmpty(url) AND event_date >= toDate('2024-01-01') SETTINGS max_threads = 4 FORMAT JSONEachRow",
            &desc,
        );
        assert_eq!(r.len(), 1);
        assert!(r[0]["c"].as_i64().unwrap() > 0);
        assert!(r[0]["u"].as_i64().unwrap() > 0);

        let r_lim = q_ch(
            "SELECT user_id FROM events ORDER BY user_id ASC LIMIT 2, 3",
            &desc,
        );
        assert_eq!(r_lim.len(), 3);
        assert_eq!(r_lim[0]["user_id"], 2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn clickhouse_layer2_aggregates_time_and_limit_by() {
        let (dir, desc) = make_table("l2");

        // countIf, sumIf, avgIf, uniq (HLL), any, argMax, argMin, quantile(0.5), quantileExact(0.9)
        let r = q_ch(
            "SELECT
                region,
                countIf(amount > 200) AS big_cnt,
                sumIf(amount, amount <= 100) AS small_sum,
                uniq(user_id) AS approx_u,
                uniqExact(user_id) AS exact_u,
                argMax(user_id, amount) AS top_user,
                argMin(user_id, amount) AS first_user,
                quantile(0.5)(amount) AS p50,
                quantileExact(0.9)(amount) AS p90
             FROM events
             GROUP BY region
             HAVING countIf(amount > 200) >= 50
             ORDER BY region ASC",
            &desc,
        );
        assert_eq!(r.len(), 4);
        assert_eq!(r[0]["region"], 10);
        assert_eq!(r[0]["big_cnt"], 50);
        // 200 distinct users spread across 4 regions -> 50 per region; exact <= 256 so HLL == exact.
        assert_eq!(r[0]["exact_u"], 50);
        assert_eq!(r[0]["approx_u"], 50);
        assert_eq!(r[0]["first_user"], 1);
        assert_eq!(r[0]["top_user"], 197); // row 396 (amount 397, region 10): 396 % 200 + 1 = 197
        assert!((r[0]["p50"].as_f64().unwrap() - 199.0).abs() < 3.0);

        // Time bucketing + GROUP BY ALL + alias reuse
        let rt = q_ch(
            "SELECT toStartOfDay(event_time) AS d, toYYYYMM(event_date) AS ym, toHour(event_time) AS h, count() AS c
             FROM events
             GROUP BY ALL
             ORDER BY d ASC, h ASC
             LIMIT 5",
            &desc,
        );
        assert_eq!(rt.len(), 5);
        assert_eq!(rt[0]["ym"], 202401);
        assert_eq!(rt[0]["h"], 0);
        assert_eq!(rt[0]["c"], 4);

        // LIMIT n BY
        let rlb = q_ch(
            "SELECT region, amount FROM events ORDER BY region ASC, amount DESC LIMIT 2 BY region",
            &desc,
        );
        assert_eq!(rlb.len(), 8);
        assert_eq!(rlb[0]["region"], 10);
        assert_eq!(rlb[0]["amount"], 397.0);
        assert_eq!(rlb[1]["amount"], 393.0);
        assert_eq!(rlb[2]["region"], 20);
        assert_eq!(rlb[2]["amount"], 398.0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn clickhouse_layer3_general_expressions_ctes_subqueries_and_dialects() {
        let (dir, desc) = make_table("l3");

        // Arbitrary expressions: URL functions, multiIf, arithmetic, dateDiff, string functions
        let re = q_ch(
            "SELECT
                domainWithoutWWW(url) AS host,
                multiIf(amount < 100, 'low', amount < 300, 'mid', 'high') AS tier,
                count() AS c,
                round(avg(amount) / 10, 2) AS avg_scaled
             FROM events
             WHERE notEmpty(url) AND positionCaseInsensitive(url, 'CLICKHOUSE') > 0
             GROUP BY host, tier
             ORDER BY tier ASC",
            &desc,
        );
        assert_eq!(re.len(), 3);
        assert_eq!(re[0]["host"], "docs.clickhouse.com");

        // CTE + subquery + UNION ALL
        let rcte = q_ch(
            "WITH top_regions AS (
                SELECT region, sum(amount) AS total FROM events GROUP BY region HAVING sum(amount) > 20000
             )
             SELECT region, total FROM top_regions
             UNION ALL
             SELECT 999 AS region, max(amount) AS total FROM events
             ORDER BY region ASC",
            &desc,
        );
        assert_eq!(rcte.len(), 3); // regions 30, 40 have sum > 20000 (region 20 is 20000) + synthetic 999
        assert_eq!(rcte.last().unwrap()["region"], 999);
        assert_eq!(rcte.last().unwrap()["total"], 400.0);

        // Scalar and IN subqueries
        let rsq = q_ch(
            "SELECT count() AS c FROM events WHERE amount > (SELECT avg(amount) FROM events)",
            &desc,
        );
        assert_eq!(rsq[0]["c"], 200);

        // Dialect difference: 5 / 2 is 2.5 in ClickHouse, 2 in PostgreSQL
        assert_eq!(q_ch("SELECT 5 / 2 AS v", &desc)[0]["v"], 2.5);
        assert_eq!(q_pg("SELECT 5 / 2 AS v", &desc)[0]["v"], 2);

        // Dialect difference: length('é') is 2 bytes in ClickHouse, 1 char in PostgreSQL
        assert_eq!(q_ch("SELECT length('é') AS v", &desc)[0]["v"], 2);
        assert_eq!(q_pg("SELECT length('é') AS v", &desc)[0]["v"], 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn postgres_parity_ordinals_dates_count_null_and_percentile() {
        let (dir, desc) = make_table("pg_parity");

        // Invalid GROUP BY ordinals error; parenthesized valid ordinal (1) works.
        for bad in [
            "SELECT -1 AS k, count(*) AS c FROM events GROUP BY -1",
            "SELECT -1 AS k, count(*) AS c FROM events GROUP BY (-1)",
            "SELECT -1 AS k, count(*) AS c FROM events GROUP BY -(1)",
            "SELECT 0 AS k, count(*) AS c FROM events GROUP BY 0",
            "SELECT 0 AS k, count(*) AS c FROM events GROUP BY (0)",
            "SELECT 99 AS k, count(*) AS c FROM events GROUP BY (99)",
        ] {
            assert!(
                try_execute_native(bad, &desc, 2, SqlDialect::Postgres).is_err(),
                "expected error for {bad}"
            );
        }
        let ord1 = q_pg(
            "SELECT region + 0 AS r, count(*) AS c FROM events GROUP BY (1) ORDER BY r",
            &desc,
        );
        assert_eq!(ord1.len(), 4);

        // count(NULL) alongside generic aggregate returns 0 (not row count).
        let cn = q_pg(
            "SELECT count(NULL) AS cn, percentile_cont(0.5) WITHIN GROUP (ORDER BY amount) AS p50 FROM events",
            &desc,
        );
        assert_eq!(cn[0]["cn"], 0);
        let cn_ch = q_ch(
            "SELECT count(NULL) AS cn, quantile(0.5)(amount) AS p50 FROM events",
            &desc,
        );
        assert_eq!(cn_ch[0]["cn"], 0);

        // percentile_cont / percentile_disc WITHIN GROUP works, while mode() WITHIN GROUP errors.
        let pc = q_pg(
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY amount) AS p50 FROM events",
            &desc,
        );
        assert!((pc[0]["p50"].as_f64().unwrap() - 200.5).abs() < 1e-6);
        assert!(try_execute_native(
            "SELECT mode() WITHIN GROUP (ORDER BY region) FROM events",
            &desc,
            2,
            SqlDialect::Postgres,
        )
        .is_err());

        // Invalid date/timestamp literals error in Postgres mode, while ClickHouse toDateOrZero returns epoch.
        for bad_dt in [
            "SELECT count(*) FROM events WHERE event_date = '2024-02-31'",
            "SELECT count(*) FROM events WHERE event_date = '1900-02-29'",
            "SELECT count(*) FROM events WHERE event_time = '2024-01-01 25:00:00'",
            "SELECT count(*) FROM events WHERE event_time = '2024-02-29 24:00:60'",
            "SELECT count(*) FROM events WHERE event_time = '2024-02-29 23:59:60.5'",
        ] {
            assert!(
                try_execute_native(bad_dt, &desc, 2, SqlDialect::Postgres).is_err(),
                "expected temporal error for {bad_dt}"
            );
        }
        let ch_or_zero = q_ch("SELECT toDateOrZero('2024-02-31') AS d", &desc);
        assert_eq!(ch_or_zero[0]["d"], "1970-01-01");

        // min(boolean) / max(boolean) error in Postgres mode, allowed in ClickHouse mode.
        assert!(try_execute_native(
            "SELECT min(region > 10) AS v FROM events",
            &desc,
            2,
            SqlDialect::Postgres,
        )
        .is_err());
        assert_eq!(
            q_ch("SELECT min(region > 10) AS v FROM events", &desc)[0]["v"],
            false
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn finding4_derived_inner_cte_and_subqueries() {
        let (dir, desc) = make_table("f4_cte");
        for dialect in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            let r = try_execute_native(
                "SELECT region FROM (
                    WITH inner_c AS (SELECT DISTINCT region FROM events)
                    SELECT region FROM inner_c WHERE region IN (SELECT region FROM inner_c WHERE region >= 20)
                 ) s ORDER BY region ASC",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(
                r,
                vec![
                    serde_json::json!({"region": 20}),
                    serde_json::json!({"region": 30}),
                    serde_json::json!({"region": 40}),
                ]
            );

            // Inner CTE shadowing outer CTE with identical subquery text must not leak outer cache.
            let shadowed = try_execute_native(
                "WITH c AS (SELECT 10 AS r)
                 SELECT r FROM (
                    WITH c AS (SELECT 30 AS r)
                    SELECT r FROM c WHERE r = (SELECT max(r) FROM c)
                 ) s",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(shadowed, vec![serde_json::json!({"r": 30})]);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn finding3_bpchar_and_varchar_in_generic() {
        let dir = std::env::temp_dir().join(format!("pg_lamina_f3_bpchar_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let ids: Vec<i32> = vec![1, 2, 3, 4, 5, 6];
        let bps: Vec<Option<&str>> = vec![
            Some("ab"),
            Some("ab  "),
            Some("cd"),
            Some("efgh"),
            Some("a\x1f"),
            None,
        ];
        let vcs: Vec<Option<&str>> = vec![
            Some("ab"),
            Some("ab  "),
            Some("cd "),
            Some("efgh"),
            Some("a\x1f"),
            None,
        ];
        let txts: Vec<Option<&str>> = vec![
            Some("ab"),
            Some("ab  "),
            Some("cd "),
            Some("efgh"),
            Some("a\x1f"),
            None,
        ];
        let n = ids.len();
        let w0 = write_i32_column(&dir, 0, &ids, None, CompressionCodec::Zstd).unwrap();
        let w1 = write_utf8_column(&dir, 1, n, |i| bps[i], CompressionCodec::Zstd).unwrap();
        let w2 = write_utf8_column(&dir, 2, n, |i| vcs[i], CompressionCodec::Zstd).unwrap();
        let w3 = write_utf8_column(&dir, 3, n, |i| txts[i], CompressionCodec::Zstd).unwrap();

        let cols = vec![
            ColumnMeta {
                name: "id".into(),
                col_type: ColType::I32,
                pg_oid: 23,
                nullable: false,
                encoding: w0.encoding,
                codec: w0.codec,
                has_nulls: w0.has_nulls,
                data_bytes: w0.data_bytes,
            },
            ColumnMeta {
                name: "bp".into(),
                col_type: ColType::Utf8,
                pg_oid: 1042,
                nullable: true,
                encoding: w1.encoding,
                codec: w1.codec,
                has_nulls: w1.has_nulls,
                data_bytes: w1.data_bytes,
            },
            ColumnMeta {
                name: "vc".into(),
                col_type: ColType::Utf8,
                pg_oid: 1043,
                nullable: true,
                encoding: w2.encoding,
                codec: w2.codec,
                has_nulls: w2.has_nulls,
                data_bytes: w2.data_bytes,
            },
            ColumnMeta {
                name: "txt".into(),
                col_type: ColType::Utf8,
                pg_oid: 25,
                nullable: true,
                encoding: w3.encoding,
                codec: w3.codec,
                has_nulls: w3.has_nulls,
                data_bytes: w3.data_bytes,
            },
        ];
        finalize_part_dir(&dir, n as u64, vec![], cols, None).unwrap();
        let part = Arc::new(PartReader::open(&dir).unwrap());
        let desc = V2TableDesc {
            table_id: 2,
            name: "bp_tbl".into(),
            schema: part.meta().arrow_schema(),
            sort_keys: vec![],
            row_count: n as u64,
            parts: vec![part],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };

        for dialect in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            // Force generic via `id + 0`
            let eq_lit = try_execute_native(
                "SELECT id, id + 0 AS x FROM bp_tbl WHERE bp = 'ab' ORDER BY id",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(
                eq_lit
                    .iter()
                    .map(|r| r["id"].as_i64().unwrap())
                    .collect::<Vec<_>>(),
                vec![1, 2]
            );

            let eq_char4 = try_execute_native(
                "SELECT id, id + 0 AS x FROM bp_tbl WHERE bp = 'ab'::char(4) ORDER BY id",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(
                eq_char4
                    .iter()
                    .map(|r| r["id"].as_i64().unwrap())
                    .collect::<Vec<_>>(),
                vec![1, 2]
            );

            let neq_lit = try_execute_native(
                "SELECT id, id + 0 AS x FROM bp_tbl WHERE bp != 'ab' ORDER BY id",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(
                neq_lit
                    .iter()
                    .map(|r| r["id"].as_i64().unwrap())
                    .collect::<Vec<_>>(),
                vec![3, 4, 5]
            );

            let in_short = try_execute_native(
                "SELECT id, id + 0 AS x FROM bp_tbl WHERE bp IN ('ab') ORDER BY id",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(
                in_short
                    .iter()
                    .map(|r| r["id"].as_i64().unwrap())
                    .collect::<Vec<_>>(),
                vec![1, 2]
            );

            let in_long = try_execute_native(
                "SELECT id, id + 0 AS x FROM bp_tbl WHERE bp IN ('ab', 'x1', 'x2', 'x3', 'x4', 'x5', 'x6', 'x7', 'x8', NULL) ORDER BY id",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(
                in_long
                    .iter()
                    .map(|r| r["id"].as_i64().unwrap())
                    .collect::<Vec<_>>(),
                vec![1, 2]
            );

            let in_subq = try_execute_native(
                "SELECT id, id + 0 AS x FROM bp_tbl WHERE bp IN (SELECT 'ab'::char(4)) ORDER BY id",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(
                in_subq
                    .iter()
                    .map(|r| r["id"].as_i64().unwrap())
                    .collect::<Vec<_>>(),
                vec![1, 2]
            );

            let vc_vs_char4 = try_execute_native(
                "SELECT id, id + 0 AS x FROM bp_tbl WHERE vc = 'ab'::char(4) ORDER BY id",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(
                vc_vs_char4
                    .iter()
                    .map(|r| r["id"].as_i64().unwrap())
                    .collect::<Vec<_>>(),
                vec![1, 2]
            );

            let txt_vs_char4 = try_execute_native(
                "SELECT id, id + 0 AS x FROM bp_tbl WHERE txt = 'ab'::char(4) ORDER BY id",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(
                txt_vs_char4
                    .iter()
                    .map(|r| r["id"].as_i64().unwrap())
                    .collect::<Vec<_>>(),
                vec![1]
            );

            let bp_vs_text = try_execute_native(
                "SELECT id, id + 0 AS x FROM bp_tbl WHERE bp = 'ab '::text ORDER BY id",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert!(bp_vs_text.is_empty());

            let vc_like_char4 = try_execute_native(
                "SELECT id, id + 0 AS x FROM bp_tbl WHERE vc LIKE 'ab'::char(4) ORDER BY id",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(
                vc_like_char4
                    .iter()
                    .map(|r| r["id"].as_i64().unwrap())
                    .collect::<Vec<_>>(),
                vec![1]
            );

            // GROUP BY merges 'ab' and 'ab  ', keeps longest representative 'ab  '.
            let gb = try_execute_native(
                "SELECT bp, count(*) + 0 AS c FROM bp_tbl WHERE bp IS NOT NULL GROUP BY bp ORDER BY bp ASC",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            // Order: 'a\x1f' (0x1f > ' ' so wait: trimmed 'a\x1f' > trimmed 'ab'? No: 'a\x1f' < 'ab' because 0x1f < 'b'!)
            assert_eq!(gb.len(), 4);
            assert_eq!(gb[0]["bp"], "a\x1f");
            assert_eq!(gb[1]["bp"], "ab  ");
            assert_eq!(gb[1]["c"], 2);
            assert_eq!(gb[2]["bp"], "cd");
            assert_eq!(gb[3]["bp"], "efgh");

            // DISTINCT bp
            let dist = try_execute_native(
                "SELECT DISTINCT bp FROM bp_tbl WHERE bp IS NOT NULL ORDER BY bp ASC",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(dist.len(), 4);

            // min/max/count(distinct)
            let agg = try_execute_native(
                "SELECT min(bp) AS mn, max(bp) AS mx, count(DISTINCT bp) + 0 AS d FROM bp_tbl",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(agg[0]["mn"], "a\x1f");
            assert_eq!(agg[0]["mx"], "efgh");
            assert_eq!(agg[0]["d"], 4);

            // Cast literal formatting
            let cast_res = try_execute_native(
                "SELECT 'ab'::char(4) AS c4, char_length(bp) + 0 AS cl, octet_length(bp) + 0 AS ol FROM bp_tbl WHERE id = 2",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(cast_res[0]["c4"], "ab  ");
            assert_eq!(cast_res[0]["cl"], 2);
            assert_eq!(cast_res[0]["ol"], 4);

            if dialect.is_clickhouse() {
                // LIMIT ... BY on Bpchar merges 'ab' and 'ab  '.
                let lby_bp = try_execute_native(
                    "SELECT id FROM bp_tbl WHERE bp IS NOT NULL ORDER BY id ASC LIMIT 1 BY bp",
                    &desc,
                    2,
                    dialect,
                )
                .unwrap()
                .unwrap();
                assert_eq!(
                    lby_bp
                        .iter()
                        .map(|r| r["id"].as_i64().unwrap())
                        .collect::<Vec<_>>(),
                    vec![1, 3, 4, 5]
                );
            }
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn limit_by_unprojected_and_null_and_bpchar() {
        let (dir, desc) = make_table("lby_edge");

        // Unprojected limit_by column in non-grouped SELECT.
        let r1 = q_ch(
            "SELECT amount FROM events ORDER BY region ASC, amount DESC LIMIT 1 BY region",
            &desc,
        );
        assert_eq!(r1.len(), 4);
        assert_eq!(
            r1.iter()
                .map(|r| r["amount"].as_f64().unwrap())
                .collect::<Vec<_>>(),
            vec![397.0, 398.0, 399.0, 400.0]
        );

        // Unprojected limit_by column & aggregate in GROUP BY SELECT.
        let r2 = q_ch(
            "SELECT user_id FROM events GROUP BY user_id, region ORDER BY region ASC, user_id DESC LIMIT 1 BY region",
            &desc,
        );
        assert_eq!(r2.len(), 4);

        let r3 = q_ch(
            "SELECT user_id FROM events GROUP BY user_id, region ORDER BY user_id ASC LIMIT 1 BY count(*)",
            &desc,
        );
        assert_eq!(r3.len(), 1);

        // LIMIT NULL must error cleanly rather than silently behaving as LIMIT 0.
        assert!(try_execute_native(
            "SELECT user_id FROM events LIMIT NULL",
            &desc,
            2,
            SqlDialect::Postgres,
        )
        .is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn challenger_r2_concat_null_and_mixed_in_list() {
        let dir =
            std::env::temp_dir().join(format!("pg_lamina_r2_concat_in_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let ids: Vec<i32> = vec![1, 2, 3, 4, 5, 6];
        let bps: Vec<Option<&str>> = vec![
            Some("ab"),
            Some("ab  "),
            Some("cd"),
            Some("efgh"),
            Some("a\x1f"),
            None,
        ];
        let vcs: Vec<Option<&str>> = vec![
            Some("ab"),
            Some("ab  "),
            Some("cd "),
            Some("efgh"),
            Some("a\x1f"),
            None,
        ];
        let txts: Vec<Option<&str>> = vec![
            Some("ab"),
            Some("ab  "),
            Some("cd "),
            Some("efgh"),
            Some("a\x1f"),
            None,
        ];
        let n = ids.len();
        let w0 = write_i32_column(&dir, 0, &ids, None, CompressionCodec::Zstd).unwrap();
        let w1 = write_utf8_column(&dir, 1, n, |i| bps[i], CompressionCodec::Zstd).unwrap();
        let w2 = write_utf8_column(&dir, 2, n, |i| vcs[i], CompressionCodec::Zstd).unwrap();
        let w3 = write_utf8_column(&dir, 3, n, |i| txts[i], CompressionCodec::Zstd).unwrap();

        let cols = vec![
            ColumnMeta {
                name: "id".into(),
                col_type: ColType::I32,
                pg_oid: 23,
                nullable: false,
                encoding: w0.encoding,
                codec: w0.codec,
                has_nulls: w0.has_nulls,
                data_bytes: w0.data_bytes,
            },
            ColumnMeta {
                name: "bp".into(),
                col_type: ColType::Utf8,
                pg_oid: 1042,
                nullable: true,
                encoding: w1.encoding,
                codec: w1.codec,
                has_nulls: w1.has_nulls,
                data_bytes: w1.data_bytes,
            },
            ColumnMeta {
                name: "vc".into(),
                col_type: ColType::Utf8,
                pg_oid: 1043,
                nullable: true,
                encoding: w2.encoding,
                codec: w2.codec,
                has_nulls: w2.has_nulls,
                data_bytes: w2.data_bytes,
            },
            ColumnMeta {
                name: "txt".into(),
                col_type: ColType::Utf8,
                pg_oid: 25,
                nullable: true,
                encoding: w3.encoding,
                codec: w3.codec,
                has_nulls: w3.has_nulls,
                data_bytes: w3.data_bytes,
            },
        ];
        finalize_part_dir(&dir, n as u64, vec![], cols, None).unwrap();
        let part = Arc::new(PartReader::open(&dir).unwrap());
        let desc = V2TableDesc {
            table_id: 2,
            name: "str_tbl".into(),
            schema: part.meta().arrow_schema(),
            sort_keys: vec![],
            row_count: n as u64,
            parts: vec![part],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };

        let run_ids = |sql: &str, dialect: SqlDialect| -> Vec<i64> {
            try_execute_native(sql, &desc, 2, dialect)
                .unwrap()
                .unwrap()
                .iter()
                .map(|r| r["id"].as_i64().unwrap())
                .collect()
        };

        // Finding A: || propagates NULL in both dialects, while concat() keeps dialect semantics.
        for dialect in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            let rows = try_execute_native(
                "SELECT id, txt || 'z' AS tc, bp || 'z' AS bc FROM str_tbl ORDER BY id",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(rows.len(), 6);
            assert_eq!(rows[0]["tc"], "abz");
            assert_eq!(rows[1]["tc"], "ab  z");
            assert_eq!(rows[1]["bc"], "abz");
            assert_eq!(rows[5]["tc"], serde_json::Value::Null);
            assert_eq!(rows[5]["bc"], serde_json::Value::Null);

            let scalar_null = try_execute_native(
                "SELECT NULL::text || 'z' AS c FROM str_tbl WHERE id = 1",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(scalar_null[0]["c"], serde_json::Value::Null);
        }

        let concat_pg = try_execute_native(
            "SELECT concat(txt, 'z') AS c FROM str_tbl WHERE id = 6",
            &desc,
            2,
            SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(concat_pg[0]["c"], "z");

        let concat_ch = try_execute_native(
            "SELECT concat(txt, 'z') AS c FROM str_tbl WHERE id = 6",
            &desc,
            2,
            SqlDialect::ClickHouse,
        )
        .unwrap()
        .unwrap();
        assert_eq!(concat_ch[0]["c"], serde_json::Value::Null);

        // Finding B: mixed-type multi-element IN / NOT IN matches PostgreSQL ScalarArrayOpExpr.
        for dialect in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            // vc IN ('ab'::char(4), ...) -> Text (does not match 'ab  ')
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM str_tbl WHERE vc IN ('ab'::char(4), 'x1') ORDER BY id",
                    dialect
                ),
                vec![1]
            );
            assert_eq!(
                run_ids(
                    "SELECT id FROM str_tbl WHERE vc IN ('ab'::char(4), 'x1') ORDER BY id",
                    dialect
                ),
                vec![1]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM str_tbl WHERE vc IN ('ab'::char(4), 'x1', 'x2', 'x3', 'x4', 'x5', 'x6', 'x7', 'x8') ORDER BY id",
                    dialect
                ),
                vec![1]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM str_tbl WHERE vc IN ('ab'::char(4), 'x1'::varchar) ORDER BY id",
                    dialect
                ),
                vec![1]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM str_tbl WHERE vc IN ('ab'::char(4), 'cd'::char(4)) ORDER BY id",
                    dialect
                ),
                vec![1]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM str_tbl WHERE vc NOT IN ('ab'::char(4), 'x1') ORDER BY id",
                    dialect
                ),
                vec![2, 3, 4, 5]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM str_tbl WHERE vc NOT IN ('ab'::char(4), 'x1', 'x2', 'x3', 'x4', 'x5', 'x6', 'x7', 'x8') ORDER BY id",
                    dialect
                ),
                vec![2, 3, 4, 5]
            );

            // bp IN ('ab '::text, ...) -> Bpchar (matches both 'ab' and 'ab  ')
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM str_tbl WHERE bp IN ('ab '::text, 'x1') ORDER BY id",
                    dialect
                ),
                vec![1, 2]
            );
            assert_eq!(
                run_ids(
                    "SELECT id FROM str_tbl WHERE bp IN ('ab '::text, 'x1') ORDER BY id",
                    dialect
                ),
                vec![1, 2]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM str_tbl WHERE bp IN ('ab '::text, 'x1', 'x2', 'x3', 'x4', 'x5', 'x6', 'x7', 'x8') ORDER BY id",
                    dialect
                ),
                vec![1, 2]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM str_tbl WHERE bp IN ('ab '::varchar, 'x1') ORDER BY id",
                    dialect
                ),
                vec![1, 2]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM str_tbl WHERE bp IN ('ab '::char(4), 'x1') ORDER BY id",
                    dialect
                ),
                vec![1, 2]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM str_tbl WHERE bp IN ('ab '::text, NULL) ORDER BY id",
                    dialect
                ),
                vec![1, 2]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM str_tbl WHERE bp NOT IN ('ab '::text, 'x1') ORDER BY id",
                    dialect
                ),
                vec![3, 4, 5]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM str_tbl WHERE bp NOT IN ('ab '::text, 'x1', 'x2', 'x3', 'x4', 'x5', 'x6', 'x7', 'x8') ORDER BY id",
                    dialect
                ),
                vec![3, 4, 5]
            );

            // txt IN ('ab'::char(4), ...) -> Text
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM str_tbl WHERE txt IN ('ab'::char(4), 'x1') ORDER BY id",
                    dialect
                ),
                vec![1]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM str_tbl WHERE txt IN ('ab '::char(4), 'x1') ORDER BY id",
                    dialect
                ),
                vec![1]
            );

            // Non-constant RHS retains pairwise OR semantics.
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM str_tbl WHERE vc IN ('ab'::char(4), bp) ORDER BY id",
                    dialect
                ),
                vec![1, 2, 3, 4, 5]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM str_tbl WHERE bp IN ('ab '::text, txt) ORDER BY id",
                    dialect
                ),
                vec![1, 4, 5]
            );

            // Single-element IN retains binary '=' semantics.
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM str_tbl WHERE vc IN ('ab'::char(4)) ORDER BY id",
                    dialect
                ),
                vec![1, 2]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM str_tbl WHERE bp IN ('ab '::text) ORDER BY id",
                    dialect
                ),
                Vec::<i64>::new()
            );
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn pg_typed_string_mismatch_and_qualifier_validation() {
        let (dir, desc) = make_table("qual_typed");

        // Ill-typed TypedString comparisons must fail in Postgres dialect (both plan.rs and generic).
        for bad_q in [
            "SELECT user_id FROM events WHERE url = INTEGER '123'",
            "SELECT user_id + 0 FROM events WHERE url = INTEGER '123'",
            "SELECT user_id FROM events WHERE url = DATE '2024-01-01'",
            "SELECT user_id + 0 FROM events WHERE url = DATE '2024-01-01'",
            "SELECT user_id FROM events WHERE event_date = TEXT '2024-01-01'",
            "SELECT user_id + 0 FROM events WHERE event_date = TEXT '2024-01-01'",
            "SELECT user_id FROM events WHERE event_time = TEXT '2024-01-01 00:00:00'",
            "SELECT user_id + 0 FROM events WHERE event_time = TEXT '2024-01-01 00:00:00'",
        ] {
            assert!(
                try_execute_native(bad_q, &desc, 2, SqlDialect::Postgres).is_err(),
                "expected error for {bad_q}"
            );
        }

        // Valid TypedString & untyped literals must succeed.
        for ok_q in [
            "SELECT user_id FROM events WHERE event_date = DATE '2024-01-01' LIMIT 1",
            "SELECT user_id + 0 FROM events WHERE event_date = DATE '2024-01-01' LIMIT 1",
            "SELECT user_id FROM events WHERE event_date = '2024-01-01' LIMIT 1",
            "SELECT user_id + 0 FROM events WHERE event_date = '2024-01-01' LIMIT 1",
            "SELECT user_id FROM events WHERE event_time = TIMESTAMP '2024-01-01 00:00:00' LIMIT 1",
            "SELECT user_id + 0 FROM events WHERE event_time = TIMESTAMP '2024-01-01 00:00:00' LIMIT 1",
            "SELECT user_id FROM events WHERE url = TEXT '123' LIMIT 1",
            "SELECT user_id + 0 FROM events WHERE url = TEXT '123' LIMIT 1",
        ] {
            assert!(
                try_execute_native(ok_q, &desc, 2, SqlDialect::Postgres).is_ok(),
                "expected success for {ok_q}"
            );
        }

        // Invalid / shadowed qualifiers must fail in generic execution (e.g. with + 0).
        for bad_q in [
            "SELECT bogus.region + 0 FROM events",
            "SELECT events.region + 0 FROM events AS u",
            "SELECT public.events.region + 0 FROM events AS u",
            "SELECT bogus_schema.events.region + 0 FROM events",
            "SELECT a.b.events.region + 0 FROM events",
            "SELECT \"U\".region + 0 FROM events AS u",
            "SELECT u.region + 0 FROM events AS \"U\"",
            "SELECT \"u\".region, COUNT(*) FROM events AS u GROUP BY \"u\".region ORDER BY \"U\".region",
            "SELECT u.region FROM (SELECT region FROM events) AS v",
            "SELECT REGEXP_REPLACE(url, 'a', 'x') AS r, COUNT(*) FROM events GROUP BY 1 ORDER BY REGEXP_REPLACE(url, 'A', 'X')",
        ] {
            assert!(
                try_execute_native(bad_q, &desc, 2, SqlDialect::Postgres).is_err(),
                "expected error for {bad_q}"
            );
        }

        // Case-sensitive string literals in aggregates must not collide via norm_expr.
        let agg_case = q_pg(
            "SELECT COUNT(*) FILTER (WHERE url LIKE '%google%') AS c1, COUNT(*) FILTER (WHERE url LIKE '%GOOGLE%') AS c2 FROM events",
            &desc,
        );
        assert_ne!(agg_case[0]["c1"], agg_case[0]["c2"]);
        assert_eq!(agg_case[0]["c2"], 0);

        // Valid qualifiers (including CTEs and derived tables) must succeed.
        for ok_q in [
            "SELECT events.region + 0 AS r FROM events LIMIT 1",
            "SELECT public.events.region + 0 AS r FROM events LIMIT 1",
            "SELECT u.region + 0 AS r FROM events AS u LIMIT 1",
            "SELECT \"U\".region + 0 AS r FROM events AS \"U\" LIMIT 1",
            "WITH c AS (SELECT region FROM events) SELECT c.region + 0 AS r FROM c LIMIT 1",
            "SELECT v.region + 0 AS r FROM (SELECT region FROM events) AS v LIMIT 1",
        ] {
            assert!(
                try_execute_native(ok_q, &desc, 2, SqlDialect::Postgres).is_ok(),
                "expected success for {ok_q}"
            );
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn challenger_r4_bug1_float64_neg_zero_and_nan_in_generic() {
        let dir =
            std::env::temp_dir().join(format!("pg_lamina_r4_bug1_f64_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let neg_nan = f64::from_bits(0xFFF8_0000_0000_0000);
        let pos_nan = f64::from_bits(0x7FF8_0000_0000_0000);
        let payload_nan = f64::from_bits(0x7FF8_0000_0000_0042);

        // 1: 0.0, 2: -0.0, 3: -NaN, 4: +NaN, 5: payload NaN, 6: 1.0, 7: -Inf, 8: +Inf, 9: NULL
        let ids: Vec<i32> = vec![1, 2, 3, 4, 5, 6, 7, 8, 9];
        let fs: Vec<f64> = vec![
            0.0,
            -0.0,
            neg_nan,
            pos_nan,
            payload_nan,
            1.0,
            f64::NEG_INFINITY,
            f64::INFINITY,
            0.0,
        ];
        let f_valid: Vec<bool> = vec![true, true, true, true, true, true, true, true, false];
        let n = ids.len();
        let w0 = write_i32_column(&dir, 0, &ids, None, CompressionCodec::Zstd).unwrap();
        let w1 = write_f64_column(&dir, 1, &fs, Some(&f_valid), CompressionCodec::Zstd).unwrap();

        let cols = vec![
            ColumnMeta {
                name: "id".into(),
                col_type: ColType::I32,
                pg_oid: 23,
                nullable: false,
                encoding: w0.encoding,
                codec: w0.codec,
                has_nulls: w0.has_nulls,
                data_bytes: w0.data_bytes,
            },
            ColumnMeta {
                name: "f".into(),
                col_type: ColType::F64,
                pg_oid: 701,
                nullable: true,
                encoding: w1.encoding,
                codec: w1.codec,
                has_nulls: w1.has_nulls,
                data_bytes: w1.data_bytes,
            },
        ];
        finalize_part_dir(&dir, n as u64, vec![], cols, None).unwrap();
        let part = Arc::new(PartReader::open(&dir).unwrap());
        let desc = V2TableDesc {
            table_id: 3,
            name: "f_tbl".into(),
            schema: part.meta().arrow_schema(),
            sort_keys: vec![],
            row_count: n as u64,
            parts: vec![part],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };

        let run_ids = |sql: &str, dialect: SqlDialect| -> Vec<i64> {
            try_execute_native(sql, &desc, 2, dialect)
                .unwrap()
                .unwrap()
                .iter()
                .map(|r| r["id"].as_i64().unwrap())
                .collect()
        };

        for dialect in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            // Force generic via coalesce(id, 0) / + 0.
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM f_tbl WHERE f = -0.0 ORDER BY id",
                    dialect
                ),
                vec![1, 2]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM f_tbl WHERE f = 0.0 ORDER BY id",
                    dialect
                ),
                vec![1, 2]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM f_tbl WHERE f <> 0.0 ORDER BY id",
                    dialect
                ),
                vec![3, 4, 5, 6, 7, 8]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM f_tbl WHERE f <> -0.0 ORDER BY id",
                    dialect
                ),
                vec![3, 4, 5, 6, 7, 8]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM f_tbl WHERE f < 0.0 ORDER BY id",
                    dialect
                ),
                vec![7]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM f_tbl WHERE f > 0.0 ORDER BY id",
                    dialect
                ),
                vec![3, 4, 5, 6, 8]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM f_tbl WHERE f > 'Infinity'::float8 ORDER BY id",
                    dialect
                ),
                vec![3, 4, 5]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM f_tbl WHERE f = '-NaN'::float8 ORDER BY id",
                    dialect
                ),
                vec![3, 4, 5]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM f_tbl WHERE f IS NOT DISTINCT FROM '-NaN'::float8 ORDER BY id",
                    dialect
                ),
                vec![3, 4, 5]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM f_tbl WHERE f IS DISTINCT FROM 0.0 ORDER BY id",
                    dialect
                ),
                vec![3, 4, 5, 6, 7, 8, 9]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM f_tbl WHERE f BETWEEN -0.0 AND 1.0 ORDER BY id",
                    dialect
                ),
                vec![1, 2, 6]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM f_tbl WHERE f BETWEEN 0.0 AND 'NaN'::float8 ORDER BY id",
                    dialect
                ),
                vec![1, 2, 3, 4, 5, 6, 8]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM f_tbl WHERE f IN (-0.0, 2.0) ORDER BY id",
                    dialect
                ),
                vec![1, 2]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM f_tbl WHERE f IN (-0.0, 'NaN'::float8, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0) ORDER BY id",
                    dialect
                ),
                vec![1, 2, 3, 4, 5]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM f_tbl WHERE f NOT IN (-0.0, 'NaN'::float8, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0) ORDER BY id",
                    dialect
                ),
                vec![6, 7, 8]
            );
            assert_eq!(
                run_ids(
                    "SELECT id, id + 0 AS x FROM f_tbl WHERE f IN (SELECT f FROM f_tbl WHERE id IN (2, 3)) ORDER BY id",
                    dialect
                ),
                vec![1, 2, 3, 4, 5]
            );

            // CASE, nullif, greatest, least
            let case_r = try_execute_native(
                "SELECT id, CASE f WHEN 0.0 THEN 1 WHEN 'NaN'::float8 THEN 2 ELSE 0 END AS k FROM f_tbl WHERE id <= 6 ORDER BY id",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            let ks: Vec<i64> = case_r.iter().map(|r| r["k"].as_i64().unwrap()).collect();
            assert_eq!(ks, vec![1, 1, 2, 2, 2, 0]);

            let ni = try_execute_native(
                "SELECT id, nullif(f, 0.0) AS nf, nullif(f, 'NaN'::float8) AS nnan FROM f_tbl WHERE id IN (2, 3, 6) ORDER BY id",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(ni[0]["nf"], serde_json::Value::Null);
            assert_eq!(ni[1]["nnan"], serde_json::Value::Null);
            assert_eq!(ni[2]["nf"], 1.0);

            let gl = try_execute_native(
                "SELECT greatest(f, 'Infinity'::float8) AS g, least(f, 0.0) AS l FROM f_tbl WHERE id = 3",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(gl[0]["g"], "NaN");
            assert_eq!(gl[0]["l"], 0.0);

            // DISTINCT and GROUP BY
            let dist = try_execute_native(
                "SELECT DISTINCT f FROM f_tbl ORDER BY f ASC NULLS LAST",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(dist.len(), 6); // -Inf, 0.0, 1.0, +Inf, NaN, NULL

            let gb = try_execute_native(
                "SELECT f, count(*) + 0 AS c FROM f_tbl GROUP BY f ORDER BY f ASC NULLS LAST",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(gb.len(), 6);
            assert_eq!(gb[0]["f"], "-Infinity");
            assert_eq!(gb[0]["c"], 1);
            assert_eq!(gb[1]["c"], 2); // -0.0 and 0.0 grouped together
            assert_eq!(gb[4]["f"], "NaN");
            assert_eq!(gb[4]["c"], 3); // -NaN, +NaN, payload NaN grouped together
            assert_eq!(gb[5]["f"], serde_json::Value::Null);

            // ORDER BY ASC and DESC
            assert_eq!(
                run_ids(
                    "SELECT id FROM f_tbl ORDER BY f ASC NULLS LAST, id ASC",
                    dialect
                ),
                vec![7, 1, 2, 6, 8, 3, 4, 5, 9]
            );
            assert_eq!(
                run_ids(
                    "SELECT id FROM f_tbl ORDER BY f DESC NULLS FIRST, id ASC",
                    dialect
                ),
                vec![9, 3, 4, 5, 8, 6, 1, 2, 7]
            );

            // Aggregates: min, max, argMin, argMax, count(DISTINCT f), stddev_pop
            let ag = try_execute_native(
                "SELECT min(f) + 0 AS mn, max(f) + 0 AS mx, argMin(id, f) AS ami, argMax(id, f) AS amx, count(DISTINCT f) + 0 AS cd, stddev_pop(f) AS sd FROM f_tbl",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(ag[0]["mn"], "-Infinity");
            assert_eq!(ag[0]["mx"], "NaN");
            assert_eq!(ag[0]["ami"], 7);
            assert_eq!(ag[0]["amx"], 3);
            assert_eq!(ag[0]["cd"], 5);
            assert_eq!(ag[0]["sd"], "NaN");
        }

        // ClickHouse LIMIT 1 BY f collapses -0.0/+0.0 and -NaN/+NaN.
        assert_eq!(
            run_ids(
                "SELECT id, f FROM f_tbl ORDER BY id ASC LIMIT 1 BY f",
                SqlDialect::ClickHouse
            ),
            vec![1, 3, 6, 7, 8, 9]
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn challenger_r4_bug2_concat_bpchar_and_ws() {
        let dir =
            std::env::temp_dir().join(format!("pg_lamina_r4_bug2_concat_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let ids: Vec<i32> = vec![1, 2, 3, 4];
        let txts: Vec<Option<&str>> = vec![Some("hello"), None, Some("x"), Some("x")];
        let vcs: Vec<Option<&str>> = vec![Some("world"), Some("vc "), None, Some("y")];
        let bps: Vec<Option<&str>> = vec![Some("xy  "), Some("a   "), Some("    "), None];
        let n = ids.len();
        let w0 = write_i32_column(&dir, 0, &ids, None, CompressionCodec::Zstd).unwrap();
        let w1 = write_utf8_column(&dir, 1, n, |i| txts[i], CompressionCodec::Zstd).unwrap();
        let w2 = write_utf8_column(&dir, 2, n, |i| vcs[i], CompressionCodec::Zstd).unwrap();
        let w3 = write_utf8_column(&dir, 3, n, |i| bps[i], CompressionCodec::Zstd).unwrap();

        let cols = vec![
            ColumnMeta {
                name: "id".into(),
                col_type: ColType::I32,
                pg_oid: 23,
                nullable: false,
                encoding: w0.encoding,
                codec: w0.codec,
                has_nulls: w0.has_nulls,
                data_bytes: w0.data_bytes,
            },
            ColumnMeta {
                name: "txt".into(),
                col_type: ColType::Utf8,
                pg_oid: 25,
                nullable: true,
                encoding: w1.encoding,
                codec: w1.codec,
                has_nulls: w1.has_nulls,
                data_bytes: w1.data_bytes,
            },
            ColumnMeta {
                name: "vc".into(),
                col_type: ColType::Utf8,
                pg_oid: 1043,
                nullable: true,
                encoding: w2.encoding,
                codec: w2.codec,
                has_nulls: w2.has_nulls,
                data_bytes: w2.data_bytes,
            },
            ColumnMeta {
                name: "bp".into(),
                col_type: ColType::Utf8,
                pg_oid: 1042,
                nullable: true,
                encoding: w3.encoding,
                codec: w3.codec,
                has_nulls: w3.has_nulls,
                data_bytes: w3.data_bytes,
            },
        ];
        finalize_part_dir(&dir, n as u64, vec![], cols, None).unwrap();
        let part = Arc::new(PartReader::open(&dir).unwrap());
        let desc = V2TableDesc {
            table_id: 4,
            name: "t_str".into(),
            schema: part.meta().arrow_schema(),
            sort_keys: vec![],
            row_count: n as u64,
            parts: vec![part],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };

        let pg = q_pg(
            "SELECT
                id,
                concat(txt, bp) AS c1,
                concat(bp, vc) AS c2,
                concat(bp) AS c3,
                txt || bp AS cat1,
                bp || vc AS cat2,
                concat_ws(',', txt, bp, vc) AS ws1,
                concat_ws(' | '::char(3), txt, bp, vc) AS ws2,
                concat_ws(NULL, txt, bp) AS ws_null,
                concat_ws(NULL::text, txt, bp) AS ws_null_txt
             FROM t_str ORDER BY id",
            &desc,
        );
        assert_eq!(pg[0]["c1"], "helloxy  ");
        assert_eq!(pg[1]["c1"], "a   ");
        assert_eq!(pg[2]["c1"], "x    ");
        assert_eq!(pg[3]["c1"], "x");

        assert_eq!(pg[0]["c2"], "xy  world");
        assert_eq!(pg[1]["c2"], "a   vc ");
        assert_eq!(pg[2]["c2"], "    ");
        assert_eq!(pg[3]["c2"], "y");

        assert_eq!(pg[0]["c3"], "xy  ");
        assert_eq!(pg[1]["c3"], "a   ");
        assert_eq!(pg[2]["c3"], "    ");
        assert_eq!(pg[3]["c3"], "");

        // || still trims bpchar.
        assert_eq!(pg[0]["cat1"], "helloxy");
        assert_eq!(pg[1]["cat1"], serde_json::Value::Null);
        assert_eq!(pg[0]["cat2"], "xyworld");
        assert_eq!(pg[1]["cat2"], "avc ");

        // concat_ws preserves bpchar value args and trims bpchar separator.
        assert_eq!(pg[0]["ws1"], "hello,xy  ,world");
        assert_eq!(pg[1]["ws1"], "a   ,vc ");
        assert_eq!(pg[2]["ws1"], "x,    ");
        assert_eq!(pg[3]["ws1"], "x,y");
        assert_eq!(pg[0]["ws2"], "hello |xy   |world");
        assert_eq!(pg[0]["ws_null"], serde_json::Value::Null);
        assert_eq!(pg[0]["ws_null_txt"], serde_json::Value::Null);

        // ClickHouse dialect preserves NULL propagation and trimmed bpchar.
        let ch = q_ch(
            "SELECT id, concat(txt, bp) AS c1, concat_ws(',', txt, bp) AS ws1 FROM t_str ORDER BY id",
            &desc,
        );
        assert_eq!(ch[0]["c1"], "helloxy");
        assert_eq!(ch[1]["c1"], serde_json::Value::Null);
        assert_eq!(ch[0]["ws1"], "hello,xy");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn challenger_r4_bug3_percentile_null_level() {
        let (dir, desc) = make_table("r4_bug3_pct");

        // Non-empty ungrouped.
        let r = q_pg(
            "SELECT
                percentile_cont(NULL) WITHIN GROUP (ORDER BY amount) AS pc_null,
                percentile_disc(NULL::float8) WITHIN GROUP (ORDER BY amount) AS pd_null,
                percentile_cont((NULL)::numeric) WITHIN GROUP (ORDER BY amount) AS pc_num,
                percentile_disc(NULL::int) WITHIN GROUP (ORDER BY amount) AS pd_int,
                percentile_cont(NULL::bigint) WITHIN GROUP (ORDER BY amount) AS pc_big
             FROM events",
            &desc,
        );
        assert_eq!(r.len(), 1);
        assert_eq!(r[0]["pc_null"], serde_json::Value::Null);
        assert_eq!(r[0]["pd_null"], serde_json::Value::Null);
        assert_eq!(r[0]["pc_num"], serde_json::Value::Null);
        assert_eq!(r[0]["pd_int"], serde_json::Value::Null);
        assert_eq!(r[0]["pc_big"], serde_json::Value::Null);

        // Filtered-empty ungrouped -> 1 row with NULL.
        let empty_r = q_pg(
            "SELECT
                percentile_cont(NULL) WITHIN GROUP (ORDER BY amount) AS pc,
                percentile_disc(NULL::float8) WITHIN GROUP (ORDER BY amount) AS pd
             FROM events WHERE amount < 0",
            &desc,
        );
        assert_eq!(empty_r.len(), 1);
        assert_eq!(empty_r[0]["pc"], serde_json::Value::Null);
        assert_eq!(empty_r[0]["pd"], serde_json::Value::Null);

        // GROUP BY -> 1 NULL per group.
        let grp_r = q_pg(
            "SELECT
                region,
                percentile_cont(NULL) WITHIN GROUP (ORDER BY amount) AS pc,
                percentile_disc(NULL::float8) WITHIN GROUP (ORDER BY amount) AS pd
             FROM events GROUP BY region ORDER BY region",
            &desc,
        );
        assert_eq!(grp_r.len(), 4);
        for row in &grp_r {
            assert_eq!(row["pc"], serde_json::Value::Null);
            assert_eq!(row["pd"], serde_json::Value::Null);
        }

        // NULL::text level and string ORDER BY target still error; ClickHouse quantile(NULL) errors.
        for bad in [
            "SELECT percentile_cont(NULL::text) WITHIN GROUP (ORDER BY amount) FROM events",
            "SELECT percentile_cont(NULL) WITHIN GROUP (ORDER BY url) FROM events",
        ] {
            assert!(try_execute_native(bad, &desc, 2, SqlDialect::Postgres).is_err());
        }
        assert!(try_execute_native(
            "SELECT quantile(NULL)(amount) FROM events",
            &desc,
            2,
            SqlDialect::ClickHouse
        )
        .is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn challenger_r5_float32_json_serialization() {
        let dir =
            std::env::temp_dir().join(format!("pg_lamina_r5_float32_json_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let neg_nan = f64::from_bits(0xFFF8_0000_0000_0000);
        let ids: Vec<i32> = vec![1, 2, 3, 4, 5, 6, 7, 8];
        let fs: Vec<f64> = vec![
            0.0,
            -0.0,
            neg_nan,
            f64::NAN,
            0.0,
            1.0,
            f64::NEG_INFINITY,
            f64::INFINITY,
        ];
        let f_valid: Vec<bool> = vec![true, true, true, true, false, true, true, true];
        let n = ids.len();
        let w0 = write_i32_column(&dir, 0, &ids, None, CompressionCodec::Zstd).unwrap();
        let w1 = write_f64_column(&dir, 1, &fs, Some(&f_valid), CompressionCodec::Zstd).unwrap();

        let cols = vec![
            ColumnMeta {
                name: "id".into(),
                col_type: ColType::I32,
                pg_oid: 23,
                nullable: false,
                encoding: w0.encoding,
                codec: w0.codec,
                has_nulls: w0.has_nulls,
                data_bytes: w0.data_bytes,
            },
            ColumnMeta {
                name: "f".into(),
                col_type: ColType::F64,
                pg_oid: 701,
                nullable: true,
                encoding: w1.encoding,
                codec: w1.codec,
                has_nulls: w1.has_nulls,
                data_bytes: w1.data_bytes,
            },
        ];
        finalize_part_dir(&dir, n as u64, vec![], cols, None).unwrap();
        let part = Arc::new(PartReader::open(&dir).unwrap());
        let desc = V2TableDesc {
            table_id: 30,
            name: "f_ord_lam".into(),
            schema: part.meta().arrow_schema(),
            sort_keys: vec![],
            row_count: n as u64,
            parts: vec![part],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };

        for dialect in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            let proj = try_execute_native(
                "SELECT id, f::float4 AS fr FROM f_ord_lam ORDER BY id",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(proj.len(), 8);
            assert_eq!(proj[0]["fr"].as_f64(), Some(0.0));
            assert_eq!(proj[1]["fr"].as_f64(), Some(0.0));
            assert_eq!(proj[2]["fr"], "NaN");
            assert_eq!(proj[3]["fr"], "NaN");
            assert_eq!(proj[4]["fr"], serde_json::Value::Null);
            assert_eq!(proj[5]["fr"].as_f64(), Some(1.0));
            assert_eq!(proj[6]["fr"], "-Infinity");
            assert_eq!(proj[7]["fr"], "Infinity");

            let dist = try_execute_native(
                "SELECT DISTINCT f::float4 AS fr FROM f_ord_lam ORDER BY fr ASC NULLS LAST",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(dist.len(), 6);
            assert_eq!(dist[0]["fr"], "-Infinity");
            assert_eq!(dist[1]["fr"].as_f64(), Some(0.0));
            assert_eq!(dist[2]["fr"].as_f64(), Some(1.0));
            assert_eq!(dist[3]["fr"], "Infinity");
            assert_eq!(dist[4]["fr"], "NaN");
            assert_eq!(dist[5]["fr"], serde_json::Value::Null);

            let gb = try_execute_native(
                "SELECT f::float4 AS fr, count(*) AS c FROM f_ord_lam GROUP BY f::float4 ORDER BY fr ASC NULLS LAST",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(gb.len(), 6);
            assert_eq!(gb[0]["fr"], "-Infinity");
            assert_eq!(gb[0]["c"], 1);
            assert_eq!(gb[1]["fr"].as_f64(), Some(0.0));
            assert_eq!(gb[1]["c"], 2);
            assert_eq!(gb[2]["fr"].as_f64(), Some(1.0));
            assert_eq!(gb[2]["c"], 1);
            assert_eq!(gb[3]["fr"], "Infinity");
            assert_eq!(gb[3]["c"], 1);
            assert_eq!(gb[4]["fr"], "NaN");
            assert_eq!(gb[4]["c"], 2);
            assert_eq!(gb[5]["fr"], serde_json::Value::Null);
            assert_eq!(gb[5]["c"], 1);

            let ni = try_execute_native(
                "SELECT id, nullif(f::float4, 0.0::float4) AS nf, nullif(f::float4, 'NaN'::float4) AS nnan FROM f_ord_lam ORDER BY id",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(ni[0]["nf"], serde_json::Value::Null);
            assert_eq!(ni[0]["nnan"].as_f64(), Some(0.0));
            assert_eq!(ni[1]["nf"], serde_json::Value::Null);
            assert_eq!(ni[2]["nf"], "NaN");
            assert_eq!(ni[2]["nnan"], serde_json::Value::Null);
            assert_eq!(ni[3]["nf"], "NaN");
            assert_eq!(ni[3]["nnan"], serde_json::Value::Null);
            assert_eq!(ni[4]["nf"], serde_json::Value::Null);
            assert_eq!(ni[4]["nnan"], serde_json::Value::Null);
            assert_eq!(ni[5]["nf"].as_f64(), Some(1.0));
            assert_eq!(ni[5]["nnan"].as_f64(), Some(1.0));
            assert_eq!(ni[6]["nf"], "-Infinity");
            assert_eq!(ni[6]["nnan"], "-Infinity");
            assert_eq!(ni[7]["nf"], "Infinity");
            assert_eq!(ni[7]["nnan"], "Infinity");

            let gl = try_execute_native(
                "SELECT id, greatest(f::float4, 'Infinity'::float4) AS g, least(f::float4, (-0.0)::float4) AS l FROM f_ord_lam ORDER BY id",
                &desc,
                2,
                dialect,
            )
            .unwrap()
            .unwrap();
            assert_eq!(gl[0]["g"], "Infinity");
            assert_eq!(gl[0]["l"].as_f64(), Some(0.0));
            assert_eq!(gl[2]["g"], "NaN");
            assert_eq!(gl[2]["l"].as_f64(), Some(0.0));
            assert_eq!(gl[4]["g"], "Infinity");
            assert_eq!(gl[4]["l"].as_f64(), Some(0.0));
            assert_eq!(gl[6]["g"], "Infinity");
            assert_eq!(gl[6]["l"], "-Infinity");
            assert_eq!(gl[7]["g"], "Infinity");
            assert_eq!(gl[7]["l"].as_f64(), Some(0.0));
        }

        let ch_to = try_execute_native(
            "SELECT id, toFloat32(f) AS fr FROM f_ord_lam ORDER BY id",
            &desc,
            2,
            SqlDialect::ClickHouse,
        )
        .unwrap()
        .unwrap();
        assert_eq!(ch_to[0]["fr"].as_f64(), Some(0.0));
        assert_eq!(ch_to[1]["fr"].as_f64(), Some(0.0));
        assert_eq!(ch_to[2]["fr"], "NaN");
        assert_eq!(ch_to[3]["fr"], "NaN");
        assert_eq!(ch_to[4]["fr"], serde_json::Value::Null);
        assert_eq!(ch_to[5]["fr"].as_f64(), Some(1.0));
        assert_eq!(ch_to[6]["fr"], "-Infinity");
        assert_eq!(ch_to[7]["fr"], "Infinity");

        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod join_tests {
    use std::{
        collections::HashMap,
        path::PathBuf,
        sync::{
            atomic::{AtomicU64, Ordering},
            Arc,
        },
    };

    use serde_json::Value;

    use crate::{
        dialect::SqlDialect,
        exec_v2::{generic::join::split_pushdown_for_test, try_execute_native_multi, CatalogMap},
        format_v2::{
            reader::PartReader,
            writer::{
                finalize_part_dir, write_bool_column, write_f64_column, write_i32_column,
                write_utf8_column_typed,
            },
            ColType, ColumnMeta, CompressionCodec,
        },
        provider_v2::V2TableDesc,
    };

    static SEQ: AtomicU64 = AtomicU64::new(0);

    struct JoinTestDir(PathBuf);

    impl JoinTestDir {
        fn new(label: &str) -> Self {
            let seq = SEQ.fetch_add(1, Ordering::Relaxed);
            let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join(".local")
                .join(format!("unit_join_{label}_{}_{}", std::process::id(), seq));
            let _ = std::fs::remove_dir_all(&p);
            std::fs::create_dir_all(&p).unwrap();
            Self(p)
        }
    }

    impl Drop for JoinTestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    enum ColData {
        I32(Vec<Option<i32>>),
        F64(Vec<Option<f64>>),
        Bool(Vec<Option<bool>>),
        Str(Vec<Option<&'static str>>, u32), // pg_oid: 25 text, 1043 varchar, 1042 bpchar
    }

    fn build_table(
        root: &std::path::Path,
        table_id: i64,
        name: &str,
        cols: Vec<(&str, ColData)>,
        sort_cols: Vec<usize>,
    ) -> Arc<V2TableDesc> {
        let dir = root.join(name);
        std::fs::create_dir_all(&dir).unwrap();
        let n = cols
            .first()
            .map(|(_, d)| match d {
                ColData::I32(v) => v.len(),
                ColData::F64(v) => v.len(),
                ColData::Bool(v) => v.len(),
                ColData::Str(v, _) => v.len(),
            })
            .unwrap_or(0);

        let mut metas = Vec::with_capacity(cols.len());
        for (idx, (cname, data)) in cols.into_iter().enumerate() {
            match data {
                ColData::I32(vals) => {
                    let raw: Vec<i32> = vals.iter().map(|v| v.unwrap_or(0)).collect();
                    let valid: Vec<bool> = vals.iter().map(|v| v.is_some()).collect();
                    let has_null = valid.iter().any(|&v| !v);
                    let w = write_i32_column(
                        &dir,
                        idx,
                        &raw,
                        has_null.then_some(valid.as_slice()),
                        CompressionCodec::Zstd,
                    )
                    .unwrap();
                    metas.push(ColumnMeta {
                        name: cname.into(),
                        col_type: ColType::I32,
                        pg_oid: 23,
                        nullable: true,
                        encoding: w.encoding,
                        codec: w.codec,
                        has_nulls: w.has_nulls,
                        data_bytes: w.data_bytes,
                    });
                }
                ColData::F64(vals) => {
                    let raw: Vec<f64> = vals.iter().map(|v| v.unwrap_or(0.0)).collect();
                    let valid: Vec<bool> = vals.iter().map(|v| v.is_some()).collect();
                    let has_null = valid.iter().any(|&v| !v);
                    let w = write_f64_column(
                        &dir,
                        idx,
                        &raw,
                        has_null.then_some(valid.as_slice()),
                        CompressionCodec::Zstd,
                    )
                    .unwrap();
                    metas.push(ColumnMeta {
                        name: cname.into(),
                        col_type: ColType::F64,
                        pg_oid: 701,
                        nullable: true,
                        encoding: w.encoding,
                        codec: w.codec,
                        has_nulls: w.has_nulls,
                        data_bytes: w.data_bytes,
                    });
                }
                ColData::Bool(vals) => {
                    let raw: Vec<bool> = vals.iter().map(|v| v.unwrap_or(false)).collect();
                    let valid: Vec<bool> = vals.iter().map(|v| v.is_some()).collect();
                    let has_null = valid.iter().any(|&v| !v);
                    let w = write_bool_column(
                        &dir,
                        idx,
                        &raw,
                        has_null.then_some(valid.as_slice()),
                        CompressionCodec::Zstd,
                    )
                    .unwrap();
                    metas.push(ColumnMeta {
                        name: cname.into(),
                        col_type: ColType::Bool,
                        pg_oid: 16,
                        nullable: true,
                        encoding: w.encoding,
                        codec: w.codec,
                        has_nulls: w.has_nulls,
                        data_bytes: w.data_bytes,
                    });
                }
                ColData::Str(vals, oid) => {
                    let w = write_utf8_column_typed(
                        &dir,
                        idx,
                        n,
                        |i| vals[i],
                        CompressionCodec::Zstd,
                        oid == 1042,
                    )
                    .unwrap();
                    metas.push(ColumnMeta {
                        name: cname.into(),
                        col_type: ColType::Utf8,
                        pg_oid: oid,
                        nullable: true,
                        encoding: w.encoding,
                        codec: w.codec,
                        has_nulls: w.has_nulls,
                        data_bytes: w.data_bytes,
                    });
                }
            }
        }
        finalize_part_dir(&dir, n as u64, sort_cols.clone(), metas, None).unwrap();
        let part = Arc::new(PartReader::open(&dir).unwrap());
        Arc::new(V2TableDesc {
            table_id,
            name: name.into(),
            schema: part.arrow_schema(),
            sort_keys: part.meta().sort_keys.clone(),
            row_count: n as u64,
            parts: vec![part],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        })
    }

    fn run(sql: &str, catalog: &CatalogMap, dialect: SqlDialect) -> Vec<Value> {
        try_execute_native_multi(sql, catalog, 2, dialect)
            .unwrap()
            .unwrap()
    }

    fn run_err(sql: &str, catalog: &CatalogMap, dialect: SqlDialect) -> String {
        try_execute_native_multi(sql, catalog, 2, dialect).unwrap_err()
    }

    fn make_empty_desc(
        table_id: i64,
        name: &str,
        cols: &[(&str, arrow::datatypes::DataType)],
    ) -> Arc<V2TableDesc> {
        let fields: Vec<arrow::datatypes::Field> = cols
            .iter()
            .map(|(n, dt)| arrow::datatypes::Field::new(*n, dt.clone(), true))
            .collect();
        Arc::new(V2TableDesc {
            table_id,
            name: name.into(),
            schema: Arc::new(arrow::datatypes::Schema::new(fields)),
            sort_keys: vec![],
            row_count: 0,
            parts: vec![],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        })
    }

    fn make_basic_catalog(root: &std::path::Path) -> CatalogMap {
        // Table a: id, k, aval
        // rows: (1, 10, "a1"), (2, 10, "a2"), (3, 20, "a3"), (4, NULL, "a4"), (5, 99, "a5")
        let a = build_table(
            root,
            1,
            "a",
            vec![
                (
                    "id",
                    ColData::I32(vec![Some(1), Some(2), Some(3), Some(4), Some(5)]),
                ),
                (
                    "k",
                    ColData::I32(vec![Some(10), Some(10), Some(20), None, Some(99)]),
                ),
                (
                    "aval",
                    ColData::Str(
                        vec![Some("a1"), Some("a2"), Some("a3"), Some("a4"), Some("a5")],
                        25,
                    ),
                ),
            ],
            vec![0],
        );
        // Table b: id, k, bval, flag
        // rows: (101, 10, 100, true), (102, 10, 200, false), (103, 10, 300, true), (104, 20, 400, false), (105, NULL, 500, true), (106, 77, 600, true)
        let b = build_table(
            root,
            2,
            "b",
            vec![
                (
                    "id",
                    ColData::I32(vec![
                        Some(101),
                        Some(102),
                        Some(103),
                        Some(104),
                        Some(105),
                        Some(106),
                    ]),
                ),
                (
                    "k",
                    ColData::I32(vec![Some(10), Some(10), Some(10), Some(20), None, Some(77)]),
                ),
                (
                    "bval",
                    ColData::I32(vec![
                        Some(100),
                        Some(200),
                        Some(300),
                        Some(400),
                        Some(500),
                        Some(600),
                    ]),
                ),
                (
                    "flag",
                    ColData::Bool(vec![
                        Some(true),
                        Some(false),
                        Some(true),
                        Some(false),
                        Some(true),
                        Some(true),
                    ]),
                ),
            ],
            vec![0],
        );
        // Table c: k, cname
        let c = build_table(
            root,
            3,
            "c",
            vec![
                ("k", ColData::I32(vec![Some(10), Some(99), None])),
                (
                    "cname",
                    ColData::Str(vec![Some("ten"), Some("ninety_nine"), Some("nil")], 25),
                ),
            ],
            vec![0],
        );
        HashMap::from([
            ("a".to_string(), a),
            ("b".to_string(), b),
            ("c".to_string(), c),
        ])
    }

    #[test]
    fn multi_table_0_1_and_inner_left_cartesian_nulls() {
        let dir = JoinTestDir::new("basic");
        let cat = make_basic_catalog(&dir.0);

        for dialect in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            // 0-table query through try_execute_native_multi
            let r0 = run("SELECT 1 + 2 AS s", &CatalogMap::new(), dialect);
            assert_eq!(r0.len(), 1);
            assert_eq!(r0[0]["s"], 3);

            // 1-table fast-path compatibility via 1-entry CatalogMap
            let mut one = CatalogMap::new();
            one.insert("a".into(), cat["a"].clone());
            let r1 = run("SELECT count(*) AS n FROM a WHERE id >= 2", &one, dialect);
            assert_eq!(r1[0]["n"], 4);

            // INNER JOIN: k=10 has 2x3=6 pairs, k=20 has 1x1=1 pair, NULL!=NULL -> 7 rows
            let inner = run(
                "SELECT a.id AS aid, b.id AS bid FROM a INNER JOIN b ON a.k = b.k ORDER BY aid, bid",
                &cat,
                dialect,
            );
            assert_eq!(inner.len(), 7);
            assert_eq!(inner[0]["aid"], 1);
            assert_eq!(inner[0]["bid"], 101);
            assert_eq!(inner[5]["aid"], 2);
            assert_eq!(inner[5]["bid"], 103);
            assert_eq!(inner[6]["aid"], 3);
            assert_eq!(inner[6]["bid"], 104);

            // LEFT JOIN: 7 matched + a.id=4 (k=NULL) + a.id=5 (k=99) -> 9 rows
            let left = run(
                "SELECT a.id AS aid, b.id AS bid, b.bval FROM a LEFT JOIN b ON a.k = b.k ORDER BY aid, bid",
                &cat,
                dialect,
            );
            assert_eq!(left.len(), 9);
            let r4 = left.iter().find(|r| r["aid"] == 4).unwrap();
            assert_eq!(r4["bid"], Value::Null);
            assert_eq!(r4["bval"], Value::Null);
            let r5 = left.iter().find(|r| r["aid"] == 5).unwrap();
            assert_eq!(r5["bid"], Value::Null);

            // Anti-join via WHERE b.id IS NULL (must NOT push into b!)
            let anti = run(
                "SELECT a.id AS aid FROM a LEFT OUTER JOIN b ON a.k = b.k WHERE b.id IS NULL ORDER BY aid",
                &cat,
                dialect,
            );
            assert_eq!(anti.len(), 2);
            assert_eq!(anti[0]["aid"], 4);
            assert_eq!(anti[1]["aid"], 5);

            // Strict WHERE on nullable right column eliminates NULL-padded rows
            let filtered_right = run(
                "SELECT a.id AS aid, b.bval FROM a LEFT JOIN b ON a.k = b.k WHERE b.bval = 400",
                &cat,
                dialect,
            );
            assert_eq!(filtered_right.len(), 1);
            assert_eq!(filtered_right[0]["aid"], 3);

            // Cross-table OR in WHERE must NOT be pushed
            let or_where = run(
                "SELECT a.id AS aid, b.id AS bid FROM a LEFT JOIN b ON a.k = b.k WHERE a.id = 5 OR b.bval = 400 ORDER BY aid",
                &cat,
                dialect,
            );
            assert_eq!(or_where.len(), 2);
            assert_eq!(or_where[0]["aid"], 3);
            assert_eq!(or_where[1]["aid"], 5);
            assert_eq!(or_where[1]["bid"], Value::Null);
        }
    }

    #[test]
    fn residual_on_empty_tables_chained_and_nested_joins() {
        let dir = JoinTestDir::new("res_chain");
        let mut cat = make_basic_catalog(&dir.0);
        cat.insert(
            "empty_t".into(),
            make_empty_desc(
                99,
                "empty_t",
                &[
                    ("id", arrow::datatypes::DataType::Int32),
                    ("k", arrow::datatypes::DataType::Int32),
                ],
            ),
        );

        for dialect in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            // Residual RightOnly ON in LEFT JOIN: b.flag = true filters b, unmatched left rows remain
            let r_right_on = run(
                "SELECT a.id AS aid, b.id AS bid FROM a LEFT JOIN b ON a.k = b.k AND b.flag = true ORDER BY aid, bid",
                &cat,
                dialect,
            );
            // k=10 with flag=true has 2 rows in b (101, 103) -> 2*2=4; a.id=3 (k=20, flag=false in b) -> unmatched (3, NULL); a.id=4 -> (4, NULL); a.id=5 -> (5, NULL)
            assert_eq!(r_right_on.len(), 7);
            assert_eq!(
                r_right_on.iter().find(|r| r["aid"] == 3).unwrap()["bid"],
                Value::Null
            );

            // Residual LeftOnly ON in LEFT JOIN: must NEVER push into left scan!
            let r_left_on = run(
                "SELECT a.id AS aid, b.id AS bid FROM a LEFT JOIN b ON a.k = b.k AND a.id = 1 ORDER BY aid, bid",
                &cat,
                dialect,
            );
            // Only a.id=1 matches b (3 rows); a.id=2,3,4,5 all preserved with NULL bid!
            assert_eq!(r_left_on.len(), 7);
            for aid in [2, 3, 4, 5] {
                assert_eq!(
                    r_left_on.iter().find(|r| r["aid"] == aid).unwrap()["bid"],
                    Value::Null
                );
            }

            // Pure non-equi LEFT JOIN (ON a.k < b.bval AND a.id = 4 -> FALSE for NULL k)
            let non_equi = run(
                "SELECT a.id AS aid, count(b.id) AS cnt FROM a LEFT JOIN b ON a.id = 3 AND b.bval >= 500 GROUP BY a.id ORDER BY aid",
                &cat,
                dialect,
            );
            assert_eq!(non_equi.len(), 5);
            assert_eq!(non_equi[2]["aid"], 3);
            assert_eq!(non_equi[2]["cnt"], 2);
            assert_eq!(non_equi[0]["cnt"], 0);

            // Empty right table: INNER -> 0 rows; LEFT -> all left rows with NULL right
            assert_eq!(
                run(
                    "SELECT a.id FROM a INNER JOIN empty_t e ON a.k = e.k",
                    &cat,
                    dialect
                )
                .len(),
                0
            );
            let left_empty = run(
                "SELECT a.id AS aid, e.id AS eid FROM a LEFT JOIN empty_t e ON a.k = e.k ORDER BY aid",
                &cat,
                dialect,
            );
            assert_eq!(left_empty.len(), 5);
            assert!(left_empty.iter().all(|r| r["eid"] == Value::Null));

            // Empty left table: INNER and LEFT -> 0 rows
            assert_eq!(
                run(
                    "SELECT e.id FROM empty_t e LEFT JOIN a ON e.k = a.k",
                    &cat,
                    dialect
                )
                .len(),
                0
            );

            // Chained 3-way join: (a INNER JOIN b) LEFT JOIN c
            let chained = run(
                "SELECT a.id AS aid, b.id AS bid, c.cname FROM a INNER JOIN b ON a.k = b.k LEFT JOIN c ON b.k = c.k ORDER BY aid, bid",
                &cat,
                dialect,
            );
            assert_eq!(chained.len(), 7);
            assert_eq!(chained[0]["cname"], "ten");
            assert_eq!(chained[6]["aid"], 3);
            assert_eq!(chained[6]["cname"], Value::Null);

            // NestedJoin: a LEFT JOIN (b INNER JOIN c ON b.k = c.k) ON a.k = b.k
            let nested = run(
                "SELECT a.id AS aid, c.cname FROM a LEFT JOIN (b INNER JOIN c ON b.k = c.k) ON a.k = b.k ORDER BY aid",
                &cat,
                dialect,
            );
            // a.id=1,2 match 3 rows of (b JOIN c) each (6 rows); a.id=3,4,5 unmatched (3 rows) -> 9 rows
            assert_eq!(nested.len(), 9);
            assert_eq!(
                nested.iter().find(|r| r["aid"] == 3).unwrap()["cname"],
                Value::Null
            );
        }
    }

    #[test]
    fn ctes_derived_union_subqueries_and_clickhouse_normalization() {
        let dir = JoinTestDir::new("complex");
        let cat = make_basic_catalog(&dir.0);

        for dialect in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            // CTE joining two base tables, then joined to third base table
            let cte_q = run(
                "WITH j AS (SELECT a.id AS aid, a.k, b.bval FROM a JOIN b ON a.k = b.k)
                 SELECT j.aid, j.bval, c.cname FROM j LEFT JOIN c ON j.k = c.k ORDER BY j.aid, j.bval",
                &cat,
                dialect,
            );
            assert_eq!(cte_q.len(), 7);
            assert_eq!(cte_q[0]["cname"], "ten");

            // Derived subqueries in JOIN
            let der_q = run(
                "SELECT x.id AS aid, y.bval FROM (SELECT id, k FROM a WHERE id >= 3) x LEFT JOIN (SELECT k, bval FROM b WHERE bval >= 400) y ON x.k = y.k ORDER BY aid",
                &cat,
                dialect,
            );
            assert_eq!(der_q.len(), 3);
            assert_eq!(der_q[0]["bval"], 400);
            assert_eq!(der_q[1]["bval"], Value::Null);

            // UNION ALL combining joined and unjoined branches
            let union_q = run(
                "SELECT a.id AS id FROM a JOIN c ON a.k = c.k
                 UNION ALL
                 SELECT id FROM b WHERE id = 106
                 ORDER BY id",
                &cat,
                dialect,
            );
            assert_eq!(
                union_q
                    .iter()
                    .map(|r| r["id"].as_i64().unwrap())
                    .collect::<Vec<_>>(),
                vec![1, 2, 5, 106]
            );

            // Uncorrelated IN and scalar subqueries inside JOIN ... ON and WHERE
            let subq_on = run(
                "SELECT a.id AS aid, b.id AS bid FROM a JOIN b ON a.k = b.k AND b.k IN (SELECT k FROM c WHERE cname = 'ten') WHERE a.id <= (SELECT min(id) FROM a) ORDER BY bid",
                &cat,
                dialect,
            );
            assert_eq!(subq_on.len(), 3);
            assert!(subq_on.iter().all(|r| r["aid"] == 1));
        }

        // ClickHouse-specific normalization inside JOIN derived subquery & expression subquery
        let ch_der = run(
            "SELECT a.id AS aid, s.bval FROM a INNER JOIN (SELECT k, bval FROM b PREWHERE flag = true ORDER BY bval DESC LIMIT 1, 2 SETTINGS max_threads = 2) s ON a.k = s.k ORDER BY aid, s.bval",
            &cat,
            SqlDialect::ClickHouse,
        );
        // b with flag=true ordered by bval DESC: 600, 500, 300, 100. LIMIT 1, 2 -> (NULL, 500), (10, 300). Only k=10 matches a.id=1,2.
        assert_eq!(ch_der.len(), 2);
        assert_eq!(ch_der[0]["aid"], 1);
        assert_eq!(ch_der[0]["bval"], 300);

        // ClickHouse LIMIT ... BY over joined result
        let ch_lby = run(
            "SELECT a.id AS aid, b.bval FROM a JOIN b ON a.k = b.k ORDER BY aid ASC, b.bval DESC LIMIT 1 BY a.id",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_lby.len(), 3);
        assert_eq!(ch_lby[0]["bval"], 300);
        assert_eq!(ch_lby[1]["bval"], 300);
        assert_eq!(ch_lby[2]["bval"], 400);
    }

    #[test]
    fn qualifiers_using_wildcards_order_by_and_ambiguity() {
        let dir = JoinTestDir::new("qual");
        let cat = make_basic_catalog(&dir.0);

        for dialect in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            // Regression test for expr_uses_only qualifier bug: SELECT a.id ... ORDER BY b.id
            let ord_b = run(
                "SELECT a.id FROM a JOIN b ON a.k = b.k WHERE a.id = 1 ORDER BY b.id DESC",
                &cat,
                dialect,
            );
            assert_eq!(ord_b.len(), 3);

            // Even clearer: SELECT a.id AS id FROM a JOIN b ... ORDER BY b.id DESC (must sort by b.id, not output `id`!)
            let ord_alias_clash = run(
                "SELECT a.id AS id, b.bval FROM a JOIN b ON a.k = b.k WHERE a.id = 1 ORDER BY b.id DESC",
                &cat,
                dialect,
            );
            assert_eq!(
                ord_alias_clash
                    .iter()
                    .map(|r| r["bval"].as_i64().unwrap())
                    .collect::<Vec<_>>(),
                vec![300, 200, 100]
            );

            // Self-join with aliases
            let self_j = run(
                "SELECT a1.id AS id1, a2.id AS id2 FROM a a1 JOIN a a2 ON a1.k = a2.k AND a1.id < a2.id",
                &cat,
                dialect,
            );
            assert_eq!(self_j.len(), 1);
            assert_eq!(self_j[0]["id1"], 1);
            assert_eq!(self_j[0]["id2"], 2);

            // Quoted case-sensitive alias & schema.table.col
            let q_ok = run(
                "SELECT \"U\".id AS uid, public.b.bval FROM a AS \"U\" JOIN public.b ON \"U\".k = public.b.k WHERE \"U\".id = 3",
                &cat,
                dialect,
            );
            assert_eq!(q_ok.len(), 1);
            assert_eq!(q_ok[0]["bval"], 400);

            // USING(k) with LEFT JOIN: coalesced k keeps left value even when right is NULL; b.k is NULL; SELECT * and t.* work!
            let using_q = run(
                "SELECT k, a.k AS ak, b.k AS bk, aval, bval FROM a LEFT JOIN b USING (k) WHERE a.id IN (3, 4, 5) ORDER BY a.id",
                &cat,
                dialect,
            );
            assert_eq!(using_q.len(), 3);
            assert_eq!(using_q[0]["k"], 20);
            assert_eq!(using_q[0]["bk"], 20);
            assert_eq!(using_q[1]["k"], Value::Null);
            assert_eq!(using_q[1]["ak"], Value::Null);
            assert_eq!(using_q[1]["bk"], Value::Null);
            assert_eq!(using_q[2]["k"], 99);
            assert_eq!(using_q[2]["ak"], 99);
            assert_eq!(using_q[2]["bk"], Value::Null);

            // Chained USING: (a JOIN b USING (k)) LEFT JOIN c USING (k)
            let chained_using = run(
                "SELECT k, a.id AS aid, b.id AS bid, c.cname FROM a INNER JOIN b USING (k) LEFT JOIN c USING (k) ORDER BY aid, bid",
                &cat,
                dialect,
            );
            assert_eq!(chained_using.len(), 7);
            assert_eq!(chained_using[0]["k"], 10);
            assert_eq!(chained_using[0]["cname"], "ten");
            assert_eq!(chained_using[6]["k"], 20);
            assert_eq!(chained_using[6]["cname"], Value::Null);

            // SELECT a.*, b.* across joined tables
            let star_q = run(
                "SELECT a.*, b.bval FROM a JOIN b ON a.k = b.k WHERE a.id = 3",
                &cat,
                dialect,
            );
            assert_eq!(star_q.len(), 1);
            assert_eq!(star_q[0]["id"], 3);
            assert_eq!(star_q[0]["aval"], "a3");
            assert_eq!(star_q[0]["bval"], 400);

            // GROUP BY + HAVING + DISTINCT over joined result
            let grp = run(
                "SELECT a.id AS aid, sum(b.bval) AS tot FROM a JOIN b ON a.k = b.k GROUP BY a.id HAVING sum(b.bval) > 400 ORDER BY aid",
                &cat,
                dialect,
            );
            assert_eq!(grp.len(), 2);
            assert_eq!(grp[0]["tot"], 600);
            assert_eq!(grp[1]["tot"], 600);

            let dist = run(
                "SELECT DISTINCT a.k FROM a JOIN b ON a.k = b.k ORDER BY a.k",
                &cat,
                dialect,
            );
            assert_eq!(dist.len(), 2);

            // Error cases: ambiguous column, duplicate alias, shadowed table name, ambiguous ORDER BY, unsupported joins
            for bad in [
                "SELECT id FROM a JOIN b ON a.k = b.k",
                "SELECT a.id FROM a JOIN b ON id = b.id",
                "SELECT a.id FROM a JOIN b ON a.k = b.k WHERE id = 1",
                "SELECT a.id, count(*) FROM a JOIN b ON a.k = b.k GROUP BY id",
                "SELECT a.id, b.id FROM a JOIN b ON a.k = b.k ORDER BY id",
                "SELECT a.id AS id FROM a JOIN b ON a.k = b.k WHERE id = 1",
                "SELECT a.id FROM a JOIN a ON a.id = a.id",
                "SELECT x.id FROM a x JOIN b x ON x.id = x.id",
                "SELECT a.id FROM a AS u JOIN b ON u.k = b.k",
                "SELECT a.id FROM a RIGHT JOIN b ON a.k = b.k",
                "SELECT a.id FROM a FULL JOIN b ON a.k = b.k",
                "SELECT a.id FROM a NATURAL JOIN b",
            ] {
                let err = run_err(bad, &cat, dialect);
                assert!(!err.is_empty(), "expected error for {bad}");
            }
        }

        // ClickHouse EXCEPT wildcard exclusion across joined tables
        let star_except = run(
            "SELECT a.*, b.* EXCEPT (id, k, flag) FROM a JOIN b ON a.k = b.k WHERE a.id = 3",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(star_except.len(), 1);
        assert_eq!(star_except[0]["id"], 3);
        assert_eq!(star_except[0]["aval"], "a3");
        assert_eq!(star_except[0]["bval"], 400);
        assert!(star_except[0].get("flag").is_none());

        // ClickHouse GLOBAL / ASOF / ARRAY JOIN must fail explicitly rather than silently ignoring.
        for bad_ch in [
            "SELECT a.id FROM a GLOBAL JOIN b ON a.k = b.k",
            "SELECT a.id FROM a ASOF JOIN b ON a.k = b.k AND a.id >= b.id",
            "SELECT a.id FROM a ARRAY JOIN b",
        ] {
            let err = run_err(bad_ch, &cat, SqlDialect::ClickHouse);
            assert!(!err.is_empty(), "expected error for {bad_ch}");
        }
    }

    #[test]
    fn bpchar_and_float64_edge_cases_in_join_keys() {
        let dir = JoinTestDir::new("types");
        let l = build_table(
            &dir.0,
            10,
            "ltbl",
            vec![
                ("id", ColData::I32(vec![Some(1), Some(2), Some(3), Some(4)])),
                (
                    "bp",
                    ColData::Str(vec![Some("ab  "), Some("xy"), None, Some("cd ")], 1042),
                ),
                (
                    "txt",
                    ColData::Str(vec![Some("ab "), Some("xy"), None, Some("cd ")], 25),
                ),
                (
                    "f",
                    ColData::F64(vec![Some(-0.0), Some(f64::NAN), Some(1.5), None]),
                ),
            ],
            vec![0],
        );
        let r = build_table(
            &dir.0,
            11,
            "rtbl",
            vec![
                (
                    "id",
                    ColData::I32(vec![Some(10), Some(20), Some(30), Some(40)]),
                ),
                (
                    "bp",
                    ColData::Str(vec![Some("ab"), Some("xy  "), None, Some("cd")], 1042),
                ),
                (
                    "vc",
                    ColData::Str(vec![Some("ab"), Some("xy"), None, Some("cd")], 1043),
                ),
                (
                    "f",
                    ColData::F64(vec![
                        Some(0.0),
                        Some(f64::from_bits(0xFFF8_0000_0000_0042)),
                        Some(2.5),
                        None,
                    ]),
                ),
            ],
            vec![0],
        );
        let cat = HashMap::from([("ltbl".into(), l), ("rtbl".into(), r)]);

        for dialect in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            // bpchar = bpchar: 'ab  ' == 'ab', 'xy' == 'xy  ', 'cd ' == 'cd', NULL != NULL -> 3 rows
            let bp_bp = run(
                "SELECT ltbl.id AS lid, rtbl.id AS rid FROM ltbl JOIN rtbl ON ltbl.bp = rtbl.bp ORDER BY lid",
                &cat,
                dialect,
            );
            assert_eq!(
                bp_bp
                    .iter()
                    .map(|r| r["lid"].as_i64().unwrap())
                    .collect::<Vec<_>>(),
                vec![1, 2, 4]
            );

            // bpchar = varchar: common_str_kind(Bpchar, Varchar) = Bpchar -> 'ab  ' == 'ab'
            let bp_vc = run(
                "SELECT ltbl.id AS lid FROM ltbl JOIN rtbl ON ltbl.bp = rtbl.vc ORDER BY lid",
                &cat,
                dialect,
            );
            assert_eq!(
                bp_vc
                    .iter()
                    .map(|r| r["lid"].as_i64().unwrap())
                    .collect::<Vec<_>>(),
                vec![1, 2, 4]
            );

            // text = bpchar: common_str_kind(Text, Bpchar) = Text -> 'ab ' != 'ab', only 'xy' matches!
            let txt_bp = run(
                "SELECT ltbl.id AS lid FROM ltbl JOIN rtbl ON ltbl.txt = rtbl.bp ORDER BY lid",
                &cat,
                dialect,
            );
            assert_eq!(
                txt_bp
                    .iter()
                    .map(|r| r["lid"].as_i64().unwrap())
                    .collect::<Vec<_>>(),
                vec![2]
            );

            // Float64: -0.0 == +0.0, NaN == -NaN(payload), NULL != NULL -> rows 1 & 2 match!
            let flt = run(
                "SELECT ltbl.id AS lid, rtbl.id AS rid FROM ltbl JOIN rtbl ON ltbl.f = rtbl.f ORDER BY lid",
                &cat,
                dialect,
            );
            assert_eq!(
                flt.iter()
                    .map(|r| (r["lid"].as_i64().unwrap(), r["rid"].as_i64().unwrap()))
                    .collect::<Vec<_>>(),
                vec![(1, 10), (2, 20)]
            );
        }
    }

    #[test]
    fn predicate_pushdown_safety_and_multi_granule_pruning() {
        let dir = JoinTestDir::new("pushdown");
        // Build multi-granule sorted tables (20_000 rows -> 3 granules of 8192/8192/3616)
        let n = 20_000usize;
        let ids: Vec<Option<i32>> = (0..n as i32).map(Some).collect();
        let tags: Vec<Option<i32>> = (0..n as i32).map(|i| Some(i % 10)).collect();
        let a = build_table(
            &dir.0,
            20,
            "a",
            vec![
                ("id", ColData::I32(ids.clone())),
                ("tag", ColData::I32(tags)),
            ],
            vec![0],
        );
        let b = build_table(
            &dir.0,
            21,
            "b",
            vec![
                ("id", ColData::I32(ids)),
                (
                    "bval",
                    ColData::I32((0..n as i32).map(|i| Some(i * 2)).collect()),
                ),
            ],
            vec![0],
        );
        let cat = HashMap::from([("a".into(), a), ("b".into(), b)]);

        // 1. Verify pushdown placement directly
        let (lf1, rw1) = split_pushdown_for_test(
            "SELECT a.id FROM a LEFT JOIN b ON a.id = b.id AND b.bval > 10 AND a.tag = 1 WHERE a.id >= 19000 AND b.id IS NULL AND (a.id = 1 OR b.id = 2)",
            &cat,
            SqlDialect::Postgres,
        )
        .unwrap();
        // Leaf 0 (a): gets WHERE a.id >= 19000; does NOT get LEFT's ON a.tag = 1 or cross-table OR
        assert_eq!(lf1[&0], vec!["id >= 19000"]);
        // Leaf 1 (b): gets LEFT's RightOnly ON b.bval > 10; does NOT get WHERE b.id IS NULL or cross-table OR
        assert_eq!(lf1[&1], vec!["bval > 10"]);
        // Residual WHERE keeps b.id IS NULL AND (a.id = 1 OR b.id = 2)
        let rw1 = rw1.unwrap();
        assert!(rw1.contains("IS NULL"), "{rw1}");
        assert!(rw1.contains("OR"), "{rw1}");

        // 2. Verify WHERE on b IS pushed for INNER JOIN
        let (lf2, rw2) = split_pushdown_for_test(
            "SELECT a.id FROM a INNER JOIN b ON a.id = b.id AND a.tag = 2 WHERE b.bval = 100",
            &cat,
            SqlDialect::Postgres,
        )
        .unwrap();
        assert_eq!(lf2[&0], vec!["tag = 2"]);
        assert_eq!(lf2[&1], vec!["bval = 100"]);
        assert!(rw2.is_none());

        // 3. Execute multi-granule join with selective WHERE & ON pruning
        let res = run(
            "SELECT a.id AS aid, b.bval FROM a LEFT JOIN b ON a.id = b.id AND b.id >= 19998 WHERE a.id >= 19996 ORDER BY aid",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(res.len(), 4);
        assert_eq!(res[0]["aid"], 19996);
        assert_eq!(res[0]["bval"], Value::Null);
        assert_eq!(res[1]["aid"], 19997);
        assert_eq!(res[1]["bval"], Value::Null);
        assert_eq!(res[2]["aid"], 19998);
        assert_eq!(res[2]["bval"], 39996);
        assert_eq!(res[3]["aid"], 19999);
        assert_eq!(res[3]["bval"], 39998);
    }

    #[test]
    fn using_filter_pushdown_ambiguous_compound_order_and_empty_key_types() {
        let dir = JoinTestDir::new("gate1_regressions");
        let mut cat = make_basic_catalog(&dir.0);
        cat.insert(
            "empty_str".into(),
            make_empty_desc(
                100,
                "empty_str",
                &[
                    ("id", arrow::datatypes::DataType::Int32),
                    ("s", arrow::datatypes::DataType::Utf8),
                ],
            ),
        );

        for dialect in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            // Bug 1a: INNER JOIN ... USING (k) with WHERE on coalesced USING column k
            let u_eq = run(
                "SELECT k, a.id AS aid, b.id AS bid FROM a JOIN b USING (k) WHERE k = 10 ORDER BY a.id, b.id",
                &cat,
                dialect,
            );
            assert_eq!(u_eq.len(), 6);
            assert!(u_eq.iter().all(|r| r["k"] == 10));
            assert_eq!(u_eq[0]["aid"], 1);
            assert_eq!(u_eq[0]["bid"], 101);
            assert_eq!(u_eq[5]["aid"], 2);
            assert_eq!(u_eq[5]["bid"], 103);

            // Bug 1b: LEFT JOIN ... USING (k) with WHERE k IS NULL
            let u_null = run(
                "SELECT a.id FROM a LEFT JOIN b USING (k) WHERE k IS NULL ORDER BY a.id",
                &cat,
                dialect,
            );
            assert_eq!(u_null.len(), 1);
            assert_eq!(u_null[0]["id"], 4);

            // Bug 1c: INNER JOIN ... USING (k) with cross-side OR referencing coalesced k
            let u_or = run(
                "SELECT k, a.id AS aid, b.id AS bid FROM a INNER JOIN b USING (k) WHERE k = 10 OR b.bval = 400 ORDER BY a.id, b.id",
                &cat,
                dialect,
            );
            assert_eq!(u_or.len(), 7);
            assert_eq!(u_or[6]["k"], 20);
            assert_eq!(u_or[6]["aid"], 3);
            assert_eq!(u_or[6]["bid"], 104);

            // Bug 1d: Chained (a LEFT JOIN b USING (k)) INNER JOIN c2 ON k = c2.ck WHERE k = 10
            let u_chain = run(
                "SELECT a.id AS aid, c2.cname FROM (a LEFT JOIN b USING (k)) INNER JOIN (SELECT k AS ck, cname FROM c) c2 ON k = c2.ck WHERE k = 10 ORDER BY a.id, b.id",
                &cat,
                dialect,
            );
            assert_eq!(u_chain.len(), 6);
            assert!(u_chain.iter().all(|r| r["cname"] == "ten"));

            // Chained (a LEFT JOIN b USING (k)) INNER JOIN c2 ON k = c2.ck with OR in WHERE
            let u_chain_or = run(
                "SELECT DISTINCT a.id AS aid FROM (a LEFT JOIN b USING (k)) INNER JOIN (SELECT k AS ck, cname FROM c) c2 ON k = c2.ck WHERE k = 10 OR c2.cname = 'ninety_nine' ORDER BY aid",
                &cat,
                dialect,
            );
            assert_eq!(
                u_chain_or
                    .iter()
                    .map(|r| r["aid"].as_i64().unwrap())
                    .collect::<Vec<_>>(),
                vec![1, 2, 5]
            );

            // Chained (a LEFT JOIN b USING (k)) INNER JOIN c USING (k) WHERE k = 10
            let u_chain_using = run(
                "SELECT k, a.id AS aid, c.cname FROM (a LEFT JOIN b USING (k)) INNER JOIN c USING (k) WHERE k = 10 ORDER BY a.id, b.id",
                &cat,
                dialect,
            );
            assert_eq!(u_chain_using.len(), 6);
            assert!(u_chain_using
                .iter()
                .all(|r| r["k"] == 10 && r["cname"] == "ten"));

            // Unqualified `k` when `c` also has `k` must still be rejected as ambiguous
            let u_ambig = run_err(
                "SELECT a.id FROM (a LEFT JOIN b USING (k)) INNER JOIN c ON k = c.k WHERE k = 10",
                &cat,
                dialect,
            );
            assert!(
                u_ambig.contains("ambiguous"),
                "expected ambiguity error, got: {u_ambig}"
            );

            // Verify pushdown placement: `b.bval = 100` pushes to leaf `b`, while `k = 10` does NOT
            // push `__jcol_*` into either leaf.
            let (lf, rw) = split_pushdown_for_test(
                "SELECT k, a.id FROM a JOIN b USING (k) WHERE k = 10 AND b.bval = 100",
                &cat,
                dialect,
            )
            .unwrap();
            assert!(
                lf[&0].is_empty(),
                "leaf 0 got unexpected filter: {:?}",
                lf[&0]
            );
            assert_eq!(lf[&1], vec!["bval = 100"]);
            assert!(rw.is_none());

            // Bug 2: Compound ORDER BY over duplicate output alias must error explicitly
            for bad_order in [
                "SELECT a.id AS x, b.id AS x FROM a JOIN b ON a.k = b.k ORDER BY x + 1",
                "SELECT a.id AS x, b.id AS x FROM a JOIN b ON a.k = b.k ORDER BY -x",
                "SELECT a.id AS x, b.id AS x FROM a JOIN b ON a.k = b.k ORDER BY (x)",
                "SELECT count(*) AS x, sum(b.bval) AS x FROM a JOIN b ON a.k = b.k ORDER BY x + 1",
            ] {
                let err = run_err(bad_order, &cat, dialect);
                assert!(
                    err.contains("ambiguous"),
                    "expected ambiguity error for `{bad_order}`, got: {err}"
                );
            }

            // Unique output alias in compound ORDER BY and qualified CompoundIdentifier remain valid
            let ok_order = run(
                "SELECT a.id AS x, b.id AS y FROM a JOIN b ON a.k = b.k WHERE a.id = 1 ORDER BY x + y DESC",
                &cat,
                dialect,
            );
            assert_eq!(ok_order.len(), 3);
            assert_eq!(ok_order[0]["y"], 103);

            // Reviewer Note 1: Single-table exec_grouped with qualified ORDER BY clashing with output alias
            let mut one = CatalogMap::new();
            one.insert("a".into(), cat["a"].clone());
            let grp_qual = run(
                "SELECT -a.id AS id, count(*) AS cnt FROM a GROUP BY a.id ORDER BY a.id ASC",
                &one,
                dialect,
            );
            assert_eq!(
                grp_qual
                    .iter()
                    .map(|r| r["id"].as_i64().unwrap())
                    .collect::<Vec<_>>(),
                vec![-1, -2, -3, -4, -5]
            );
        }

        // ClickHouse PREWHERE on USING column k
        let ch_pre = run(
            "SELECT k, a.id AS aid FROM a INNER JOIN b USING (k) PREWHERE k = 10 ORDER BY a.id, b.id",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_pre.len(), 6);

        // Bug 2 (ClickHouse): LIMIT ... BY compound expression over duplicate output alias
        let ch_lby_err = run_err(
            "SELECT a.id AS x, b.id AS x FROM a JOIN b ON a.k = b.k ORDER BY a.id, b.id LIMIT 1 BY x + 1",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert!(
            ch_lby_err.contains("ambiguous"),
            "expected ambiguity error for LIMIT BY, got: {ch_lby_err}"
        );

        // Reviewer Note 2: Empty table incompatible join key type (Text = Int32) in Postgres mode
        for bad_empty in [
            "SELECT a.id FROM a INNER JOIN empty_str e ON a.k = e.s",
            "SELECT a.id FROM a LEFT JOIN empty_str e ON a.k = e.s",
            "SELECT e.id FROM empty_str e LEFT JOIN a ON e.s = a.k",
        ] {
            let err = run_err(bad_empty, &cat, SqlDialect::Postgres);
            assert!(
                err.contains("incompatible types"),
                "expected type error for `{bad_empty}`, got: {err}"
            );
        }
    }
}

#[cfg(test)]
mod window_tests {
    use super::*;
    use crate::{
        dialect::parse_query,
        format_v2::{
            reader::PartReader,
            writer::{
                finalize_part_dir, write_bool_column, write_f64_column, write_i32_column,
                write_i64_column, write_utf8_column,
            },
            ColType, ColumnMeta, CompressionCodec, PartMetaExt, GRANULE_ROWS,
        },
    };

    fn meta(
        name: &str,
        ct: ColType,
        pg_oid: u32,
        w: crate::format_v2::writer::WrittenColumn,
    ) -> ColumnMeta {
        ColumnMeta {
            name: name.into(),
            col_type: ct,
            pg_oid,
            nullable: true,
            encoding: w.encoding,
            codec: w.codec,
            has_nulls: w.has_nulls,
            data_bytes: w.data_bytes,
        }
    }

    fn make_win_catalog(tag: &str) -> (std::path::PathBuf, CatalogMap) {
        let base = std::env::temp_dir().join(format!(
            "pg_lamina_win_tests_{}_{}",
            tag,
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();

        // Table `w`: rich edge cases (NULLs, ties, -0.0, NaN, Inf, Bpchar trailing spaces, Date32, TsMicro)
        let d_w = base.join("w");
        std::fs::create_dir_all(&d_w).unwrap();
        let n = 10usize;
        let id: Vec<i32> = (1..=10).collect();
        let grp: Vec<Option<String>> = vec![
            Some("a  ".into()),
            Some("a".into()),
            Some("a ".into()),
            Some("b".into()),
            Some("b  ".into()),
            Some("b".into()),
            None,
            None,
            Some("c".into()),
            Some("c".into()),
        ];
        let ord: Vec<Option<i32>> = vec![
            Some(10),
            Some(20),
            Some(20),
            Some(5),
            None,
            Some(15),
            Some(2),
            Some(2),
            Some(1),
            Some(3),
        ];
        let val: Vec<Option<f64>> = vec![
            Some(10.0),
            Some(-0.0),
            Some(0.0),
            None,
            Some(4.0),
            Some(6.0),
            Some(f64::NAN),
            Some(f64::INFINITY),
            Some(f64::NEG_INFINITY),
            Some(2.0),
        ];
        let amt: Vec<Option<i64>> = vec![
            Some(100),
            Some(200),
            None,
            Some(50),
            Some(50),
            Some(150),
            None,
            None,
            Some(10),
            Some(20),
        ];
        let flag: Vec<Option<bool>> = vec![
            Some(true),
            Some(false),
            Some(true),
            None,
            Some(true),
            Some(true),
            Some(false),
            Some(false),
            Some(true),
            None,
        ];
        let base_day = time::days_from_civil(2024, 1, 1) as i32;
        let dt_days: Vec<Option<i32>> = vec![
            Some(base_day),
            Some(base_day + 1),
            Some(base_day + 5),
            Some(base_day + 10),
            None,
            Some(base_day + 12),
            Some(base_day),
            Some(base_day + 2),
            Some(base_day + 3),
            Some(base_day + 31),
        ];
        let ts_us: Vec<Option<i64>> = dt_days
            .iter()
            .enumerate()
            .map(|(i, d)| {
                d.map(|dd| (dd as i64) * time::US_PER_DAY + (i as i64) * time::US_PER_HOUR)
            })
            .collect();

        let id_opt: Vec<Option<i32>> = id.iter().copied().map(Some).collect();
        let w0 = write_i32_column(&d_w, 0, &id, None, CompressionCodec::Zstd).unwrap();
        let w1 =
            write_utf8_column(&d_w, 1, n, |r| grp[r].as_deref(), CompressionCodec::Zstd).unwrap();
        let w2 = write_i32_column(
            &d_w,
            2,
            &ord.iter().map(|v| v.unwrap_or(0)).collect::<Vec<_>>(),
            Some(&ord.iter().map(|v| v.is_some()).collect::<Vec<_>>()),
            CompressionCodec::Zstd,
        )
        .unwrap();
        let w3 = write_f64_column(
            &d_w,
            3,
            &val.iter().map(|v| v.unwrap_or(0.0)).collect::<Vec<_>>(),
            Some(&val.iter().map(|v| v.is_some()).collect::<Vec<_>>()),
            CompressionCodec::Zstd,
        )
        .unwrap();
        let w4 = write_i64_column(
            &d_w,
            4,
            &amt.iter().map(|v| v.unwrap_or(0)).collect::<Vec<_>>(),
            Some(&amt.iter().map(|v| v.is_some()).collect::<Vec<_>>()),
            CompressionCodec::Zstd,
        )
        .unwrap();
        let w5 = write_bool_column(
            &d_w,
            5,
            &flag.iter().map(|v| v.unwrap_or(false)).collect::<Vec<_>>(),
            Some(&flag.iter().map(|v| v.is_some()).collect::<Vec<_>>()),
            CompressionCodec::Zstd,
        )
        .unwrap();
        let w6 = write_i32_column(
            &d_w,
            6,
            &dt_days.iter().map(|v| v.unwrap_or(0)).collect::<Vec<_>>(),
            Some(&dt_days.iter().map(|v| v.is_some()).collect::<Vec<_>>()),
            CompressionCodec::Zstd,
        )
        .unwrap();
        let w7 = write_i64_column(
            &d_w,
            7,
            &ts_us.iter().map(|v| v.unwrap_or(0)).collect::<Vec<_>>(),
            Some(&ts_us.iter().map(|v| v.is_some()).collect::<Vec<_>>()),
            CompressionCodec::Zstd,
        )
        .unwrap();
        let _ = id_opt;

        let cols_w = vec![
            meta("id", ColType::I32, ColType::I32.default_pg_oid(), w0),
            meta("grp", ColType::Utf8, 1042, w1), // Bpchar!
            meta("ord", ColType::I32, ColType::I32.default_pg_oid(), w2),
            meta("val", ColType::F64, ColType::F64.default_pg_oid(), w3),
            meta("amt", ColType::I64, ColType::I64.default_pg_oid(), w4),
            meta("flag", ColType::Bool, ColType::Bool.default_pg_oid(), w5),
            meta("dt", ColType::Date32, ColType::Date32.default_pg_oid(), w6),
            meta(
                "ts",
                ColType::TsMicro,
                ColType::TsMicro.default_pg_oid(),
                w7,
            ),
        ];
        finalize_part_dir(&d_w, n as u64, vec![], cols_w, None).unwrap();
        let p_w = Arc::new(PartReader::open(&d_w).unwrap());

        // Dimension table `dim` for JOIN + window tests
        let d_dim = base.join("dim");
        std::fs::create_dir_all(&d_dim).unwrap();
        let dk: Vec<i32> = vec![10, 20, 5];
        let dname: Vec<Option<String>> = vec![
            Some("north".into()),
            Some("south".into()),
            Some("west".into()),
        ];
        let d0 = write_i32_column(&d_dim, 0, &dk, None, CompressionCodec::Zstd).unwrap();
        let d1 = write_utf8_column(
            &d_dim,
            1,
            3,
            |r| dname[r].as_deref(),
            CompressionCodec::Zstd,
        )
        .unwrap();
        finalize_part_dir(
            &d_dim,
            3,
            vec![],
            vec![
                meta("ord", ColType::I32, ColType::I32.default_pg_oid(), d0),
                meta("region_name", ColType::Utf8, 25, d1),
            ],
            None,
        )
        .unwrap();
        let p_dim = Arc::new(PartReader::open(&d_dim).unwrap());

        // Multi-granule table `big` (> 2 * GRANULE_ROWS)
        let d_big = base.join("big");
        std::fs::create_dir_all(&d_big).unwrap();
        let bn = GRANULE_ROWS * 2 + 37;
        let bid: Vec<i32> = (0..bn as i32).collect();
        let bpart: Vec<i32> = (0..bn as i32).map(|i| i % 5).collect();
        let bval: Vec<i64> = (0..bn as i64).map(|i| i + 1).collect();
        let b0 = write_i32_column(&d_big, 0, &bid, None, CompressionCodec::Zstd).unwrap();
        let b1 = write_i32_column(&d_big, 1, &bpart, None, CompressionCodec::Zstd).unwrap();
        let b2 = write_i64_column(&d_big, 2, &bval, None, CompressionCodec::Zstd).unwrap();
        finalize_part_dir(
            &d_big,
            bn as u64,
            vec![],
            vec![
                meta("id", ColType::I32, ColType::I32.default_pg_oid(), b0),
                meta("k", ColType::I32, ColType::I32.default_pg_oid(), b1),
                meta("v", ColType::I64, ColType::I64.default_pg_oid(), b2),
            ],
            None,
        )
        .unwrap();
        let p_big = Arc::new(PartReader::open(&d_big).unwrap());

        let mut cat = CatalogMap::new();
        for (name, id_num, part, rc) in [
            ("w", 1, p_w, n as u64),
            ("dim", 2, p_dim, 3),
            ("big", 3, p_big, bn as u64),
        ] {
            cat.insert(
                name.into(),
                Arc::new(V2TableDesc {
                    table_id: id_num,
                    name: name.into(),
                    schema: part.meta().arrow_schema(),
                    sort_keys: vec![],
                    row_count: rc,
                    parts: vec![part],
                    pg_oids: Vec::new(),
                    pruned_parts: 0,
                    pruned_granules: 0,
                }),
            );
        }
        (base, cat)
    }

    fn run(sql: &str, cat: &CatalogMap, d: SqlDialect) -> Vec<Value> {
        let q = parse_query(sql, d).unwrap_or_else(|e| panic!("parse failed `{sql}`: {e}"));
        execute_query_multi(&q, cat, d, 4).unwrap_or_else(|e| panic!("exec failed `{sql}`: {e}"))
    }

    fn run_err(sql: &str, cat: &CatalogMap, d: SqlDialect) -> String {
        let q = match parse_query(sql, d) {
            Ok(q) => q,
            Err(e) => return e,
        };
        execute_query_multi(&q, cat, d, 4).unwrap_err()
    }

    #[test]
    fn window_ranking_navigation_and_alignment() {
        let (dir, cat) = make_win_catalog("rank_nav");

        // 1. row_number, rank, dense_rank with ties, Bpchar partition parity, NULL == NULL partition
        for d in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            let rows = run(
                "SELECT id, grp, \
                 Row_Number() OVER (PARTITION BY grp ORDER BY ord ASC NULLS LAST, id ASC) AS rn, \
                 RANK() OVER (PARTITION BY grp ORDER BY ord ASC NULLS LAST) AS rnk, \
                 DENSE_RANK() OVER (PARTITION BY grp ORDER BY ord ASC NULLS LAST) AS drnk \
                 FROM w ORDER BY id",
                &cat,
                d,
            );
            assert_eq!(rows.len(), 10);
            // grp 'a  ', 'a', 'a ' are equal Bpchar -> id=1(ord=10), id=2(ord=20), id=3(ord=20)
            assert_eq!(rows[0]["rn"], 1);
            assert_eq!(rows[0]["rnk"], 1);
            assert_eq!(rows[0]["drnk"], 1);
            assert_eq!(rows[1]["rn"], 2);
            assert_eq!(rows[1]["rnk"], 2);
            assert_eq!(rows[1]["drnk"], 2);
            assert_eq!(rows[2]["rn"], 3);
            assert_eq!(rows[2]["rnk"], 2);
            assert_eq!(rows[2]["drnk"], 2);
            // grp NULL -> id=7(ord=2), id=8(ord=2) are peers in same partition
            assert_eq!(rows[6]["rnk"], 1);
            assert_eq!(rows[7]["rnk"], 1);
            assert_eq!(rows[7]["drnk"], 1);

            // Without ORDER BY: all rows in partition are peers (rank=1, dense_rank=1)
            let no_ord = run(
                "SELECT id, rank() OVER (PARTITION BY grp) AS rnk, dense_rank() OVER (PARTITION BY grp) AS drnk FROM w WHERE id <= 3 ORDER BY id",
                &cat,
                d,
            );
            assert!(no_ord.iter().all(|r| r["rnk"] == 1 && r["drnk"] == 1));
        }

        // 2. Opposing OVER specs in one SELECT preserve original row alignment
        let multi_over = run(
            "SELECT id, \
             row_number() OVER (ORDER BY id ASC) AS asc_rn, \
             row_number() OVER (ORDER BY id DESC) AS desc_rn, \
             sum(amt) OVER (PARTITION BY grp) AS grp_sum \
             FROM w ORDER BY id ASC",
            &cat,
            SqlDialect::Postgres,
        );
        for (i, r) in multi_over.iter().enumerate() {
            assert_eq!(r["id"], (i + 1) as i64);
            assert_eq!(r["asc_rn"], (i + 1) as i64);
            assert_eq!(r["desc_rn"], (10 - i) as i64);
        }
        assert_eq!(multi_over[0]["grp_sum"], 300); // grp 'a': 100+200+NULL = 300
        assert_eq!(multi_over[3]["grp_sum"], 250); // grp 'b': 50+50+150 = 250
        assert!(multi_over[6]["grp_sum"].is_null()); // grp NULL: NULL+NULL = NULL in PG

        // 3. lag / lead edge cases: 1/2/3 args, offset=0, NULL offset, target is NULL (does NOT use default),
        //    type coercion (Int64 + Float64), negative offset in PG vs error in CH
        let lag_pg = run(
            "SELECT id, \
             lag(amt) OVER (ORDER BY id) AS lag1, \
             lag(amt, 1, -1.5) OVER (ORDER BY id) AS lag_f, \
             lag(amt, 0, -99) OVER (ORDER BY id) AS lag0, \
             lag(amt, NULL, -99) OVER (ORDER BY id) AS lag_null_off, \
             lag(amt, -1, -7) OVER (ORDER BY id) AS lag_neg, \
             lead(amt, 1, -5) OVER (ORDER BY id) AS lead1 \
             FROM w WHERE id <= 4 ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        // id=1(100), id=2(200), id=3(NULL), id=4(50)
        assert!(lag_pg[0]["lag1"].is_null());
        assert_eq!(lag_pg[0]["lag_f"], -1.5);
        assert_eq!(lag_pg[1]["lag1"], 100);
        // id=4: lag(amt, 1, -5) sees id=3's NULL, must return NULL NOT default!
        let lag_def_on_null = run(
            "SELECT id, lag(amt, 1, -5) OVER (ORDER BY id) AS l FROM w WHERE id <= 4 ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        assert!(lag_def_on_null[3]["l"].is_null());
        // offset = 0 -> current row (NULL for id=3)
        assert_eq!(lag_pg[0]["lag0"], 100);
        assert!(lag_pg[2]["lag0"].is_null());
        // NULL offset -> NULL even when default = -99
        assert!(lag_pg[0]["lag_null_off"].is_null());
        assert!(lag_pg[1]["lag_null_off"].is_null());
        // negative lag(-1) in PG = lead(1)
        assert_eq!(lag_pg[0]["lag_neg"], 200);
        assert_eq!(lag_pg[3]["lag_neg"], -7);
        assert_eq!(lag_pg[0]["lead1"], 200);
        assert_eq!(lag_pg[3]["lead1"], -5);

        let lag_ch_neg = run_err(
            "SELECT lag(amt, -1) OVER (ORDER BY id) FROM w",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert!(lag_ch_neg.contains("non-negative"), "{lag_ch_neg}");

        // Bpchar + UnknownLit coercion in lag default
        let bp_lag = run(
            "SELECT id, lag(grp, 1, 'none') OVER (ORDER BY id) AS g FROM w WHERE id <= 2 ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(bp_lag[0]["g"], "none");

        // 4. first_value / last_value with ROWS vs default RANGE peer-end
        let fv_lv = run(
            "SELECT id, \
             first_value(amt) OVER (ORDER BY ord ASC NULLS LAST ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS fv, \
             last_value(amt) OVER (ORDER BY ord ASC NULLS LAST) AS lv_def, \
             last_value(amt) OVER (ORDER BY ord ASC NULLS LAST ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS lv_prev \
             FROM w WHERE id <= 3 ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        // ord: id=1(10, amt=100), id=2(20, amt=200), id=3(20, amt=NULL)
        assert_eq!(fv_lv[0]["fv"], 100);
        assert_eq!(fv_lv[0]["lv_def"], 100);
        assert!(fv_lv[0]["lv_prev"].is_null()); // empty frame at row 0
                                                // For id=2 and id=3, ord=20 is peer with id=3 whose amt is NULL -> default RANGE peer-end is id=3 (NULL)
        assert!(fv_lv[1]["lv_def"].is_null());
        assert!(fv_lv[2]["lv_def"].is_null());
        assert_eq!(fv_lv[2]["lv_prev"], 200);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn window_aggregates_frames_and_dialects() {
        let (dir, cat) = make_win_catalog("agg_frames");

        // 1. Dialect parity: empty-frame sum() -> NULL in PG, 0 in CH; DESC default NULLS -> FIRST in PG, LAST in CH
        let pg_empty = run(
            "SELECT id, \
             sum(amt) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS s, \
             avg(amt) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS a, \
             count(amt) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS c, \
             min(amt) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS mn \
             FROM w WHERE id <= 3 ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        assert!(pg_empty[0]["s"].is_null());
        assert!(pg_empty[0]["a"].is_null());
        assert_eq!(pg_empty[0]["c"], 0);
        assert!(pg_empty[0]["mn"].is_null());

        let ch_empty = run(
            "SELECT id, \
             sum(amt) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS s \
             FROM w WHERE id <= 3 ORDER BY id",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_empty[0]["s"], 0);

        // DESC NULLS default parity
        let pg_desc = run(
            "SELECT id, row_number() OVER (ORDER BY ord DESC) AS rn FROM w WHERE id IN (4, 5, 6) ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        // id=4(5), id=5(NULL), id=6(15): PG DESC -> NULL FIRST => id=5(1), id=6(2), id=4(3)
        assert_eq!(pg_desc[1]["rn"], 1);
        assert_eq!(pg_desc[2]["rn"], 2);
        assert_eq!(pg_desc[0]["rn"], 3);

        let ch_desc = run(
            "SELECT id, row_number() OVER (ORDER BY ord DESC) AS rn FROM w WHERE id IN (4, 5, 6) ORDER BY id",
            &cat,
            SqlDialect::ClickHouse,
        );
        // CH DESC -> NULL LAST => id=6(1), id=4(2), id=5(3)
        assert_eq!(ch_desc[2]["rn"], 1);
        assert_eq!(ch_desc[0]["rn"], 2);
        assert_eq!(ch_desc[1]["rn"], 3);

        // 2. count(), count(*), count(col), count(NULL), FILTER (WHERE ...), -If, bool_and/bool_or/every
        let cnt_flt = run(
            "SELECT id, \
             count(*) OVER () AS cstar, \
             count(amt) OVER () AS camt, \
             count(NULL) OVER () AS cnull, \
             sum(amt) FILTER (WHERE id <= 2) OVER () AS sflt, \
             bool_and(flag) OVER (PARTITION BY grp) AS band, \
             bool_or(flag) OVER (PARTITION BY grp) AS bor \
             FROM w ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(cnt_flt[0]["cstar"], 10);
        assert_eq!(cnt_flt[0]["camt"], 7);
        assert_eq!(cnt_flt[0]["cnull"], 0);
        assert_eq!(cnt_flt[0]["sflt"], 300);
        assert_eq!(cnt_flt[0]["band"], false); // grp 'a': true, false, true
        assert_eq!(cnt_flt[0]["bor"], true);
        assert_eq!(cnt_flt[3]["band"], true); // grp 'b': NULL, true, true -> true

        let ch_if = run(
            "SELECT id, count() OVER () AS c0, sumIf(amt, id <= 2) OVER () AS sif, min(flag) OVER () AS mbool \
             FROM w WHERE id <= 3 ORDER BY id",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_if[0]["c0"], 3);
        assert_eq!(ch_if[0]["sif"], 300);
        assert_eq!(ch_if[0]["mbool"], false);

        let pg_min_bool = run_err(
            "SELECT min(flag) OVER () FROM w",
            &cat,
            SqlDialect::Postgres,
        );
        assert!(pg_min_bool.contains("does not exist"), "{pg_min_bool}");

        // 3. Float64 -0.0 / NaN / Inf in PARTITION BY, min/max, and RANGE offset
        let f64_win = run(
            "SELECT id, \
             count(*) OVER (PARTITION BY val) AS pcnt, \
             min(val) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS vmin, \
             max(val) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS vmax \
             FROM w WHERE id IN (2, 3, 7, 8, 9) ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        // id=2 (-0.0) and id=3 (0.0) are in the SAME partition (-0.0 == +0.0)
        assert_eq!(f64_win[0]["pcnt"], 2);
        assert_eq!(f64_win[1]["pcnt"], 2);
        // At id=7 (NaN): max is NaN (> +Inf in pg_f64_cmp), at id=9 (-Inf): min is -Inf
        assert_eq!(f64_win[2]["vmax"], "NaN");
        assert_eq!(f64_win[4]["vmin"], "-Infinity");

        // 4. Shorthand ROWS 1 PRECEDING & empty frames
        let short_rows = run(
            "SELECT id, \
             sum(id) OVER (ORDER BY id ROWS 1 PRECEDING) AS s1, \
             sum(id) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS sf, \
             sum(id) OVER (ORDER BY id ROWS BETWEEN 3 FOLLOWING AND 1 FOLLOWING) AS sempty \
             FROM w WHERE id <= 4 ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(short_rows[0]["s1"], 1);
        assert_eq!(short_rows[1]["s1"], 3);
        assert_eq!(short_rows[2]["s1"], 5);
        assert_eq!(short_rows[0]["sf"], 5); // 2 + 3
        assert_eq!(short_rows[2]["sf"], 4); // 4
        assert!(short_rows[3]["sf"].is_null());
        assert!(short_rows.iter().all(|r| r["sempty"].is_null()));

        // 5. RANGE numeric offsets (ASC & DESC + NULLs) and RANGE INTERVAL on Date32 & Timestamp
        let range_num = run(
            "SELECT id, ord, \
             sum(id) OVER (ORDER BY ord ASC NULLS LAST RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING) AS r_asc, \
             sum(id) OVER (ORDER BY ord DESC NULLS LAST RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING) AS r_desc \
             FROM w WHERE id IN (1, 2, 4, 5, 6) ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        // ord values: id=4(5), id=1(10), id=6(15), id=2(20), id=5(NULL)
        // id=4 (ord=5): [0..10] -> {4, 1} = 5
        // id=1 (ord=10): [5..15] -> {4, 1, 6} = 11
        // id=5 (NULL): only NULL peer -> {5} = 5
        assert_eq!(range_num[2]["r_asc"], 5);
        assert_eq!(range_num[0]["r_asc"], 11);
        assert_eq!(range_num[3]["r_asc"], 5);
        assert_eq!(range_num[0]["r_desc"], 11);
        assert_eq!(range_num[3]["r_desc"], 5);

        let range_temporal = run(
            "SELECT id, \
             count(*) OVER (ORDER BY dt ASC RANGE BETWEEN INTERVAL '2 days' PRECEDING AND INTERVAL '2 days' FOLLOWING) AS dc, \
             count(*) OVER (ORDER BY ts DESC RANGE BETWEEN INTERVAL '1 month' PRECEDING AND CURRENT ROW) AS tc \
             FROM w WHERE id IN (1, 2, 3, 4, 5, 10) ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        // dt: id=1(Jan1), id=2(Jan2), id=3(Jan6), id=4(Jan11), id=5(NULL), id=10(Feb1)
        assert_eq!(range_temporal[0]["dc"], 2); // Jan1 sees Jan1, Jan2
        assert_eq!(range_temporal[2]["dc"], 1); // Jan6 sees only Jan6
        assert_eq!(range_temporal[4]["dc"], 1); // NULL sees only NULL

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn window_pipeline_joins_groupby_named_scale_and_errors() {
        let (dir, cat) = make_win_catalog("pipeline");

        // 1. Named windows + inheritance + expressions + ORDER BY window when col is in SELECT + DISTINCT + LIMIT BY
        let named_res = run(
            "SELECT id, sum(amt) OVER w2 + 1 AS s1 \
             FROM w \
             WHERE id <= 3 \
             WINDOW w1 AS (PARTITION BY grp), w2 AS (w1 ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) \
             ORDER BY row_number() OVER (ORDER BY id DESC)",
            &cat,
            SqlDialect::Postgres,
        );
        // Ordered by id DESC => id=3(amt=NULL, sum=300, +1=301), id=2(301), id=1(101)
        assert_eq!(named_res[0]["id"], 3);
        assert_eq!(named_res[0]["s1"], 301);
        assert_eq!(named_res[2]["id"], 1);
        assert_eq!(named_res[2]["s1"], 101);

        let ord_same_col = run(
            "SELECT amt FROM w WHERE id <= 3 ORDER BY row_number() OVER (ORDER BY id DESC)",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(ord_same_col.len(), 3);
        assert!(ord_same_col[0]["amt"].is_null()); // id=3

        let dist_res = run(
            "SELECT DISTINCT sum(amt) OVER (PARTITION BY grp) AS s FROM w WHERE grp IS NOT NULL ORDER BY s",
            &cat,
            SqlDialect::Postgres,
        );
        // grp a: 300, b: 250, c: 30 => 3 distinct sums
        assert_eq!(dist_res.len(), 3);
        assert_eq!(dist_res[0]["s"], 30);

        let lby_res = run(
            "SELECT grp, id FROM w WHERE grp IS NOT NULL ORDER BY grp, id LIMIT 1 BY row_number() OVER (PARTITION BY grp ORDER BY id)",
            &cat,
            SqlDialect::ClickHouse,
        );
        // Each partition's rn=1 -> 1 row, rn=2 -> 1 row, rn=3 -> 1 row => 3 rows total!
        assert_eq!(lby_res.len(), 3);

        // 2. GROUP BY + HAVING + window over aggregate + GROUP BY ALL + named window with aggregate
        let grp_win = run(
            "SELECT grp, sum(amt) AS s, \
             rank() OVER (ORDER BY sum(amt) DESC) AS rnk, \
             sum(sum(amt)) OVER w AS running_s \
             FROM w \
             WHERE grp IS NOT NULL \
             GROUP BY grp \
             HAVING count(*) >= 2 \
             WINDOW w AS (ORDER BY grp ASC) \
             ORDER BY grp ASC",
            &cat,
            SqlDialect::Postgres,
        );
        // grp 'a' (300), 'b' (250), 'c' (30)
        assert_eq!(grp_win.len(), 3);
        assert_eq!(grp_win[0]["rnk"], 1);
        assert_eq!(grp_win[0]["running_s"], 300);
        assert_eq!(grp_win[1]["rnk"], 2);
        assert_eq!(grp_win[1]["running_s"], 550);
        assert_eq!(grp_win[2]["rnk"], 3);
        assert_eq!(grp_win[2]["running_s"], 580);

        let grp_all = run(
            "SELECT grp, sum(amt) AS tot, rank() OVER (ORDER BY sum(amt) DESC) AS rnk FROM w WHERE grp IS NOT NULL GROUP BY ALL ORDER BY grp",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(grp_all.len(), 3);
        assert_eq!(grp_all[0]["tot"], 300);
        assert_eq!(grp_all[0]["rnk"], 1);
        assert_eq!(grp_all[1]["tot"], 250);
        assert_eq!(grp_all[1]["rnk"], 2);
        let grp_all_ungrouped_col = run_err(
            "SELECT grp, sum(amt) OVER (PARTITION BY grp) AS s FROM w WHERE grp IS NOT NULL GROUP BY ALL",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert!(
            grp_all_ungrouped_col.contains("unknown column 'amt'"),
            "{grp_all_ungrouped_col}"
        );

        // 3. ClickHouse vs Postgres SELECT alias inside OVER / WINDOW
        let ch_alias = run(
            "SELECT id, amt * 2 AS doubled, sum(doubled) OVER (ORDER BY id) AS s FROM w WHERE id <= 2 ORDER BY id",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_alias[1]["s"], 600);
        let pg_alias_err = run_err(
            "SELECT id, amt * 2 AS doubled, sum(doubled) OVER (ORDER BY id) AS s FROM w WHERE id <= 2",
            &cat,
            SqlDialect::Postgres,
        );
        assert!(pg_alias_err.contains("unknown column"), "{pg_alias_err}");

        // 4. JOIN + USING + unprojected col inside OVER/WINDOW (mark_needed_cols!) + ambiguous reject
        let join_win = run(
            "SELECT w.id, d.region_name \
             FROM w LEFT JOIN dim d USING (ord) \
             WHERE w.id <= 4 \
             WINDOW jw AS (PARTITION BY d.region_name ORDER BY w.amt DESC NULLS LAST) \
             ORDER BY row_number() OVER jw, w.id",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(join_win.len(), 4);

        let join_unproj = run(
            "SELECT w.id, sum(w.amt) OVER (PARTITION BY d.region_name) AS rs \
             FROM w INNER JOIN dim d ON w.ord = d.ord \
             ORDER BY w.id",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(join_unproj.len(), 4);
        assert_eq!(join_unproj[0]["rs"], 100); // ord=10 -> north -> id=1(100)
        assert_eq!(join_unproj[1]["rs"], 200); // ord=20 -> south -> id=2(200)+id=3(NULL)

        let join_ambig = run_err(
            "SELECT w.id, row_number() OVER (ORDER BY ord) FROM w JOIN dim d ON w.ord = d.ord",
            &cat,
            SqlDialect::Postgres,
        );
        assert!(join_ambig.contains("ambiguous"), "{join_ambig}");

        // 5. CTEs + derived subqueries + UNION ALL + scalar subquery in WINDOW + 0-row input
        let cte_res = run(
            "WITH c AS (SELECT id, grp, row_number() OVER (PARTITION BY grp ORDER BY id) AS rn FROM w WHERE grp IS NOT NULL) \
             SELECT id, rn FROM c WHERE rn = 1 ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(cte_res.len(), 3);

        let union_res = run(
            "SELECT id, row_number() OVER (ORDER BY id) AS rn FROM w WHERE id = 1 \
             UNION ALL \
             SELECT id, row_number() OVER (ORDER BY id) AS rn FROM w WHERE id = 2",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(union_res.len(), 2);

        let subq_win = run(
            "SELECT id, sum(id) OVER w AS s FROM w WHERE id <= 2 WINDOW w AS (ORDER BY (SELECT max(ord) FROM dim), id) ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(subq_win[1]["s"], 3);

        let empty_res = run(
            "SELECT id, row_number() OVER (ORDER BY id) AS rn, sum(amt) OVER () AS s FROM w WHERE 1 = 0",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(empty_res.len(), 0);

        // 6. Multi-granule scale (> 8,192 rows)
        let big_res = run(
            "SELECT id, row_number() OVER (PARTITION BY k ORDER BY id) AS rn, \
             sum(v) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS win_s \
             FROM big WHERE id < 15 ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(big_res.len(), 15);
        assert_eq!(big_res[0]["rn"], 1);
        assert_eq!(big_res[5]["rn"], 2);
        // Full multi-granule scan without WHERE
        let big_full = run(
            "SELECT max(rn) AS mx FROM (SELECT row_number() OVER (PARTITION BY k ORDER BY id) AS rn FROM big) t",
            &cat,
            SqlDialect::Postgres,
        );
        let expected_part_len = ((GRANULE_ROWS * 2 + 37) / 5 + 1) as i64;
        assert!(big_full[0]["mx"].as_i64().unwrap() >= expected_part_len - 1);

        // 7. Comprehensive error paths
        for bad_sql in [
            "SELECT count(DISTINCT ord) OVER () FROM w",
            "SELECT first_value(ord) IGNORE NULLS OVER (ORDER BY id) FROM w",
            "SELECT sum(amt) OVER (ORDER BY id GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM w",
            "SELECT row_number() FILTER (WHERE id > 1) OVER () FROM w",
            "SELECT lag(amt) FILTER (WHERE id > 1) OVER () FROM w",
            "SELECT sum(amt) OVER (ORDER BY id ROWS -1 PRECEDING) FROM w",
            "SELECT sum(amt) OVER (ORDER BY id ROWS 1.5 PRECEDING) FROM w",
            "SELECT sum(amt) OVER (ORDER BY id ROWS id PRECEDING) FROM w",
            "SELECT sum(amt) OVER (RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM w",
            "SELECT sum(amt) OVER (ORDER BY id, ord RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM w",
            "SELECT sum(amt) OVER (ORDER BY grp RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM w",
            "SELECT sum(amt) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED FOLLOWING AND UNBOUNDED FOLLOWING) FROM w",
            "SELECT sum(amt) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED PRECEDING) FROM w",
            "SELECT sum(amt) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 PRECEDING) FROM w",
            "SELECT sum(amt) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND CURRENT ROW) FROM w",
            "SELECT id FROM w WHERE row_number() OVER () = 1",
            "SELECT id FROM w GROUP BY row_number() OVER ()",
            "SELECT grp FROM w GROUP BY grp HAVING row_number() OVER () = 1",
            "SELECT w.id FROM w JOIN dim d ON row_number() OVER () = d.ord",
            "SELECT id FROM w LIMIT row_number() OVER ()",
            "SELECT sum(row_number() OVER ()) FROM w",
            "SELECT sum(row_number() OVER ()) OVER () FROM w",
            "SELECT row_number() OVER (ORDER BY row_number() OVER ()) FROM w",
            "SELECT ntile(4) OVER (ORDER BY id) FROM w",
            "SELECT uniq(ord) OVER () FROM w",
            "SELECT id FROM w WINDOW w1 AS (ORDER BY id), w1 AS (ORDER BY ord)",
            "SELECT row_number() OVER w1 FROM w WINDOW w1 AS (w2), w2 AS (w1)",
            "SELECT row_number() OVER missing_w FROM w",
            "SELECT row_number() OVER (w1 ORDER BY ord) FROM w WINDOW w1 AS (ORDER BY id)",
            "SELECT row_number() OVER (w1 PARTITION BY grp) FROM w WINDOW w1 AS (ORDER BY id)",
            "SELECT sum(amt) OVER (w1) FROM w WINDOW w1 AS (ORDER BY id ROWS 1 PRECEDING)",
            "SELECT id FROM w WINDOW w1 AS (ORDER BY bogus.col)",
        ] {
            let err = run_err(bad_sql, &cat, SqlDialect::Postgres);
            assert!(!err.is_empty(), "expected error for: {bad_sql}");
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn window_r2_regression_tests() {
        let (dir, cat) = make_win_catalog("r2_reg");

        // --- Bug 1: SELECT DISTINCT + ORDER BY <window_expr> ---
        for d in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            // 1a. Single-table window in SELECT & ORDER BY
            let d1 = run(
                "SELECT DISTINCT grp, sum(amt) OVER (PARTITION BY grp) AS s \
                 FROM w WHERE grp IS NOT NULL \
                 ORDER BY sum(amt) OVER (PARTITION BY grp)",
                &cat,
                d,
            );
            assert_eq!(d1.len(), 3);
            assert_eq!(d1[0]["s"], 30);
            assert_eq!(d1[1]["s"], 250);
            assert_eq!(d1[2]["s"], 300);

            // 1b. Compound expression (+ 1) in both SELECT & ORDER BY
            let d2 = run(
                "SELECT DISTINCT grp, sum(amt) OVER (PARTITION BY grp) + 1 AS s \
                 FROM w WHERE grp IS NOT NULL \
                 ORDER BY sum(amt) OVER (PARTITION BY grp) + 1",
                &cat,
                d,
            );
            assert_eq!(d2.len(), 3);
            assert_eq!(d2[0]["s"], 31);
            assert_eq!(d2[1]["s"], 251);
            assert_eq!(d2[2]["s"], 301);

            // 1c. Compound expression in ORDER BY referencing projected window subexpr
            let d2b = run(
                "SELECT DISTINCT grp, sum(amt) OVER (PARTITION BY grp) AS s \
                 FROM w WHERE grp IS NOT NULL \
                 ORDER BY -sum(amt) OVER (PARTITION BY grp) + 1",
                &cat,
                d,
            );
            assert_eq!(d2b[0]["s"], 300);
            assert_eq!(d2b[2]["s"], 30);

            // 1d. Named WINDOW w1
            let d3 = run(
                "SELECT DISTINCT grp, sum(amt) OVER w1 AS s \
                 FROM w WHERE grp IS NOT NULL \
                 WINDOW w1 AS (PARTITION BY grp) \
                 ORDER BY sum(amt) OVER w1",
                &cat,
                d,
            );
            assert_eq!(d3[0]["s"], 30);
            assert_eq!(d3[2]["s"], 300);

            // 1e. GROUP BY + DISTINCT + ORDER BY <window_expr>
            let d4 = run(
                "SELECT DISTINCT sum(amt) OVER (PARTITION BY grp) AS s \
                 FROM w WHERE grp IS NOT NULL \
                 GROUP BY grp, amt \
                 ORDER BY sum(amt) OVER (PARTITION BY grp)",
                &cat,
                d,
            );
            assert_eq!(d4.len(), 3);
            assert_eq!(d4[0]["s"], 30);
            assert_eq!(d4[1]["s"], 200);
            assert_eq!(d4[2]["s"], 300);

            // 1f. JOIN + DISTINCT + ORDER BY <window_expr>
            let d5 = run(
                "SELECT DISTINCT w.grp, sum(w.amt) OVER (PARTITION BY w.grp) AS s \
                 FROM w JOIN dim d ON w.ord = d.ord \
                 ORDER BY sum(w.amt) OVER (PARTITION BY w.grp)",
                &cat,
                d,
            );
            assert_eq!(d5.len(), 2);
            assert_eq!(d5[0]["s"], 50); // grp='b', id=4 (amt=50)
            assert_eq!(d5[1]["s"], 300); // grp='a', id=1,2,3 (100+200+NULL=300)

            // 1g. Duplicate output column names: match by expression AST resolves unambiguously
            let dup_name = run(
                "SELECT DISTINCT grp AS s, sum(amt) OVER (PARTITION BY grp) AS s \
                 FROM w WHERE grp IS NOT NULL \
                 ORDER BY sum(amt) OVER (PARTITION BY grp)",
                &cat,
                d,
            );
            assert_eq!(dup_name.len(), 3);
            assert_eq!(dup_name[0]["s"], 30);
            assert_eq!(dup_name[2]["s"], 300);

            // 1h. Unprojected window/column in SELECT DISTINCT ORDER BY must error cleanly
            for bad_dist in [
                "SELECT DISTINCT grp FROM w ORDER BY row_number() OVER ()",
                "SELECT DISTINCT grp FROM w ORDER BY amt",
                "SELECT DISTINCT grp FROM w ORDER BY sum(amt) OVER (PARTITION BY grp)",
                "SELECT DISTINCT w.grp FROM w JOIN dim d ON w.ord = d.ord ORDER BY row_number() OVER ()",
            ] {
                let err = run_err(bad_dist, &cat, d);
                assert!(
                    err.contains("for SELECT DISTINCT, ORDER BY expressions must appear in select list"),
                    "unexpected error for `{bad_dist}` ({d:?}): {err}"
                );
            }
        }
        // Postgres rejects compound alias shadowing table column in DISTINCT ORDER BY; CH resolves alias
        let dist_shadow_pg = run_err(
            "SELECT DISTINCT id AS ord FROM w ORDER BY ord + 1",
            &cat,
            SqlDialect::Postgres,
        );
        assert!(
            dist_shadow_pg.contains("must appear in select list"),
            "{dist_shadow_pg}"
        );
        let dist_shadow_ch = run(
            "SELECT DISTINCT id AS ord FROM w WHERE id <= 3 ORDER BY ord + 1",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(dist_shadow_ch.len(), 3);
        assert_eq!(dist_shadow_ch[0]["ord"], 1);

        // --- Bug 2: Multi-component INTERVAL in RANGE & date/time arithmetic ---
        // In `w`: id=1 is base_day + 0h, id=7 is base_day + 6h, id=2 is base_day + 25h (1d 1h), id=8 is base_day + 55h
        // With INTERVAL '1 day 2 hours' (26h): id=1 (0h) sees {0h, 6h, 25h} = 3 rows!
        let iv_hm = run(
            "SELECT id, count(*) OVER (ORDER BY ts ASC NULLS LAST \
             RANGE BETWEEN INTERVAL '1 day 2 hours' PRECEDING AND INTERVAL '1 day 2 hours' FOLLOWING) AS c \
             FROM w WHERE id IN (1, 2, 7, 8) ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(iv_hm[0]["c"], 3); // id=1 sees 1, 7, 2
        assert_eq!(iv_hm[1]["c"], 3); // id=2 (25h) sees 1(0h), 7(6h), 2(25h)
        assert_eq!(iv_hm[2]["c"], 3); // id=7 (6h) sees 1(0h), 7(6h), 2(25h)
        assert_eq!(iv_hm[3]["c"], 1); // id=8 (55h) sees only itself (55 - 25 = 30h > 26h)

        // Multi-component year + month interval and HMS arithmetic
        let iv_ym = run(
            "SELECT ('2023-01-01'::date + INTERVAL '1 year 6 months')::text AS d1, \
                    ('2024-01-01 00:00:00'::timestamp + INTERVAL '2 days 3 hours 4 minutes 5 seconds')::text AS t1, \
                    ('2024-01-01 00:00:00'::timestamp + INTERVAL '1 day 02:30:00')::text AS t2 \
             FROM w WHERE id = 1",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(iv_ym[0]["d1"], "2024-07-01");
        assert_eq!(iv_ym[0]["t1"], "2024-01-03T03:04:05");
        assert_eq!(iv_ym[0]["t2"], "2024-01-02T02:30:00");

        for bad_iv in [
            "SELECT ('2024-01-01'::date + INTERVAL '1 day bogus') FROM w WHERE id = 1",
            "SELECT ('2024-01-01'::date + INTERVAL '1 day 2 hours bogus') FROM w WHERE id = 1",
            "SELECT ('2024-01-01'::date + INTERVAL '1 day 2') FROM w WHERE id = 1",
            "SELECT ('2024-01-01'::date + INTERVAL '') FROM w WHERE id = 1",
        ] {
            let err = run_err(bad_iv, &cat, SqlDialect::Postgres);
            assert!(!err.is_empty(), "expected error for `{bad_iv}`");
        }

        // --- Bug 3: ClickHouse SELECT alias shadowing table column in ORDER BY ---
        // 3a. Single-table window + shadowed alias in ORDER BY
        let ch_ord_ref = run(
            "SELECT id, sum(amt) OVER (PARTITION BY grp) AS ord FROM w ORDER BY ord + 1, id",
            &cat,
            SqlDialect::ClickHouse,
        );
        let ch_ord_win = run(
            "SELECT id, sum(amt) OVER (PARTITION BY grp) AS ord \
             FROM w ORDER BY ord + row_number() OVER (ORDER BY id)",
            &cat,
            SqlDialect::ClickHouse,
        );
        // grp NULL -> ord=0 in CH (id=7,8), grp 'c' -> ord=30 (id=9,10), grp 'b' -> 250, grp 'a' -> 300
        assert_eq!(ch_ord_ref[0]["id"], 7);
        assert_eq!(ch_ord_ref[1]["id"], 8);
        assert_eq!(ch_ord_ref[2]["id"], 9);
        assert_eq!(ch_ord_win[0]["id"], 7);
        assert_eq!(ch_ord_win[1]["id"], 8);
        assert_eq!(ch_ord_win[2]["id"], 9);
        assert_eq!(ch_ord_win[3]["id"], 10);
        assert_eq!(ch_ord_win[4]["id"], 4);

        // In Postgres, `ord` in `ord + row_number()` resolves to table column `w.ord` (id=4: 5+4=9, id=7: 2+7=9, id=8: 2+8=10, id=9: 1+9=10)
        let pg_ord_win = run(
            "SELECT id, sum(amt) OVER (PARTITION BY grp) AS ord \
             FROM w ORDER BY ord + row_number() OVER (ORDER BY id) NULLS LAST, id",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(pg_ord_win[0]["id"], 4);
        assert_eq!(pg_ord_win[1]["id"], 7);
        assert_eq!(pg_ord_win[2]["id"], 8);
        assert_eq!(pg_ord_win[3]["id"], 9);

        // 3b. GROUP BY + shadowed alias + window in ORDER BY
        let ch_grp_ord = run(
            "SELECT grp, sum(amt) AS ord FROM w WHERE grp IS NOT NULL \
             GROUP BY grp ORDER BY ord + row_number() OVER (ORDER BY grp)",
            &cat,
            SqlDialect::ClickHouse,
        );
        // 'c': 30+3=33, 'b': 250+2=252, 'a': 300+1=301
        assert_eq!(ch_grp_ord[0]["ord"], 30);
        assert_eq!(ch_grp_ord[1]["ord"], 250);
        assert_eq!(ch_grp_ord[2]["ord"], 300);
        let pg_grp_err = run_err(
            "SELECT grp, sum(amt) AS ord FROM w WHERE grp IS NOT NULL \
             GROUP BY grp ORDER BY ord + row_number() OVER (ORDER BY grp)",
            &cat,
            SqlDialect::Postgres,
        );
        assert!(pg_grp_err.contains("unknown column 'ord'"), "{pg_grp_err}");

        // Aggregate call inner column is NOT falsely shadowed by output alias with same name
        let ch_agg_self = run(
            "SELECT grp, sum(amt) AS amt FROM w WHERE grp IS NOT NULL \
             GROUP BY grp ORDER BY sum(amt) + row_number() OVER (ORDER BY grp)",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_agg_self[0]["amt"], 30);

        // 3c. JOIN + shadowed alias in ORDER BY (both non-window and with window)
        let ch_join_1 = run(
            "SELECT w.id, sum(w.amt) OVER (PARTITION BY d.region_name) AS ord \
             FROM w JOIN dim d ON w.ord = d.ord ORDER BY ord + 1, w.id",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_join_1[0]["ord"], 50);
        let ch_join_2 = run(
            "SELECT w.id, sum(w.amt) OVER (PARTITION BY d.region_name) AS ord \
             FROM w JOIN dim d ON w.ord = d.ord ORDER BY ord + row_number() OVER (ORDER BY w.id)",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_join_2[0]["ord"], 50);
        let pg_join_ambig = run_err(
            "SELECT w.id, sum(w.amt) OVER (PARTITION BY d.region_name) AS ord \
             FROM w JOIN dim d ON w.ord = d.ord ORDER BY ord + 1, w.id",
            &cat,
            SqlDialect::Postgres,
        );
        assert!(pg_join_ambig.contains("ambiguous"), "{pg_join_ambig}");
        let ch_join_dup_alias = run_err(
            "SELECT w.id AS ord, d.ord AS ord FROM w JOIN dim d ON w.ord = d.ord ORDER BY ord + 1",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert!(
            ch_join_dup_alias.contains("ambiguous"),
            "{ch_join_dup_alias}"
        );

        // --- Minor Finding 4: Unused WINDOW clause column validation ---
        for bad_unused_win in [
            "SELECT id FROM w WINDOW w1 AS (ORDER BY bogus_col)",
            "SELECT id, row_number() OVER () FROM w WINDOW w1 AS (PARTITION BY bogus_col)",
            "SELECT grp, sum(amt) FROM w GROUP BY grp WINDOW w1 AS (ORDER BY amt)",
            "SELECT w.grp, sum(w.amt) FROM w JOIN dim d ON w.ord = d.ord GROUP BY w.grp WINDOW w1 AS (ORDER BY w.amt)",
        ] {
            for d in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
                let err = run_err(bad_unused_win, &cat, d);
                assert!(
                    err.contains("unknown column"),
                    "expected unknown column for `{bad_unused_win}` ({d:?}), got: {err}"
                );
            }
        }
        // Valid unused WINDOW referencing grouped key or aggregate succeeds
        let ok_unused_win = run(
            "SELECT grp, sum(amt) AS s FROM w WHERE grp IS NOT NULL GROUP BY grp WINDOW w1 AS (PARTITION BY grp ORDER BY sum(amt)) ORDER BY grp",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(ok_unused_win.len(), 3);

        // --- Reviewer Caveat: Infinite f64 offset in RANGE ---
        // In `w`, `val` has: id=9 (-Inf), id=2 (-0.0), id=3 (0.0), id=10 (2.0), id=5 (4.0), id=6 (6.0), id=1 (10.0), id=8 (+Inf), id=4 (NULL), id=7 (NaN)
        let inf_range = run(
            "SELECT id, \
             count(*) OVER (ORDER BY val ASC NULLS LAST RANGE BETWEEN CAST('Infinity' AS float8) FOLLOWING AND UNBOUNDED FOLLOWING) AS c_fol_asc, \
             count(*) OVER (ORDER BY val ASC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND CAST('Infinity' AS float8) PRECEDING) AS c_pre_asc, \
             count(*) OVER (ORDER BY val ASC NULLS LAST RANGE BETWEEN CAST('Infinity' AS float8) PRECEDING AND CURRENT ROW) AS c_prec_cur, \
             count(*) OVER (ORDER BY val DESC NULLS LAST RANGE BETWEEN CAST('Infinity' AS float8) FOLLOWING AND UNBOUNDED FOLLOWING) AS c_fol_desc \
             FROM w ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        // c_fol_asc: finite rows & +Inf start at +Inf (idx 7) through UNBOUNDED FOLLOWING (idx 10: +Inf, NULL, NaN => 3);
        // -Inf + (+Inf) is indeterminate -> matches all 10 rows per PG17 `in_range_float8_float8`.
        assert_eq!(inf_range[0]["c_fol_asc"], 3); // id=1 (10.0)
        assert_eq!(inf_range[8]["c_fol_asc"], 10); // id=9 (-Inf)
        assert_eq!(inf_range[7]["c_fol_asc"], 3); // id=8 (+Inf)
                                                  // c_pre_asc: finite rows & -Inf see ONLY -Inf (1); +Inf - (+Inf) is indeterminate -> all 8 non-NaN/non-NULL rows (8)
        assert_eq!(inf_range[0]["c_pre_asc"], 1); // id=1 (10.0)
        assert_eq!(inf_range[8]["c_pre_asc"], 1); // id=9 (-Inf)
        assert_eq!(inf_range[7]["c_pre_asc"], 8); // id=8 (+Inf)
                                                  // c_prec_cur: all 8 non-null/non-NaN rows up to current peer
        assert_eq!(inf_range[7]["c_prec_cur"], 8); // id=8 (+Inf)
        assert_eq!(inf_range[8]["c_prec_cur"], 1); // id=9 (-Inf)
                                                   // c_fol_desc: in DESC NULLS LAST, NaN is at idx 0, +Inf..=-Inf are idx 1..9, NULL is at idx 9;
                                                   // finite & -Inf start at -Inf (idx 8) through UNBOUNDED FOLLOWING (idx 10 => 2); +Inf - (+Inf) indeterminate -> idx 1..10 => 9
        assert_eq!(inf_range[0]["c_fol_desc"], 2);
        assert_eq!(inf_range[7]["c_fol_desc"], 9);
        assert_eq!(inf_range[8]["c_fol_desc"], 2);

        // Without NULL/NaN: finite rows & +Inf see ONLY +Inf (1); -Inf + (+Inf) indeterminate -> all 4 rows (4)
        let inf_clean = run(
            "SELECT id, count(*) OVER (ORDER BY val ASC RANGE BETWEEN CAST('Infinity' AS float8) FOLLOWING AND UNBOUNDED FOLLOWING) AS c \
             FROM w WHERE id IN (1, 2, 8, 9) ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(inf_clean[0]["c"], 1); // id=1 (10.0) -> +Inf only
        assert_eq!(inf_clean[1]["c"], 1); // id=2 (-0.0) -> +Inf only
        assert_eq!(inf_clean[2]["c"], 1); // id=8 (+Inf) -> +Inf only
        assert_eq!(inf_clean[3]["c"], 4); // id=9 (-Inf) -> (-Inf)+(+Inf) matches all 4

        // When there is NO +Inf in the partition, UNBOUNDED FOLLOWING still extends to p_len (including trailing NULL id=4 -> 1)
        let inf_no_pinf = run(
            "SELECT id, count(*) OVER (ORDER BY val ASC NULLS LAST RANGE BETWEEN CAST('Infinity' AS float8) FOLLOWING AND UNBOUNDED FOLLOWING) AS c \
             FROM w WHERE id IN (1, 2, 4, 5) ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(inf_no_pinf[0]["c"], 1); // id=1 (10.0) -> trailing NULL
        assert_eq!(inf_no_pinf[1]["c"], 1); // id=2 (-0.0) -> trailing NULL
        assert_eq!(inf_no_pinf[2]["c"], 1); // id=4 (NULL) sees itself
        assert_eq!(inf_no_pinf[3]["c"], 1); // id=5 (4.0) -> trailing NULL

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn window_r3_regression_tests() {
        let (dir, cat) = make_win_catalog("r3_reg");

        // --- Bug 1: Compound ORDER BY `ord + 1` in Postgres must NOT shadow table column `w.ord` ---
        // In `w` for id <= 6: ord is id=4(5), id=1(10), id=6(15), id=2(20), id=3(20), id=5(NULL).
        // 1a. exec_project_windowed
        let pg_win_ord = run(
            "SELECT id, sum(amt) OVER (PARTITION BY grp) AS ord FROM w WHERE id <= 6 ORDER BY ord + 1 NULLS LAST, id",
            &cat,
            SqlDialect::Postgres,
        );
        let pg_win_ids: Vec<i64> = pg_win_ord
            .iter()
            .map(|r| r["id"].as_i64().unwrap())
            .collect();
        assert_eq!(pg_win_ids, vec![4, 1, 6, 2, 3, 5]);
        let ch_win_ord = run(
            "SELECT id, sum(amt) OVER (PARTITION BY grp) AS ord FROM w WHERE id <= 6 ORDER BY ord + 1 NULLS LAST, id",
            &cat,
            SqlDialect::ClickHouse,
        );
        let ch_win_ids: Vec<i64> = ch_win_ord
            .iter()
            .map(|r| r["id"].as_i64().unwrap())
            .collect();
        assert_eq!(ch_win_ids, vec![4, 5, 6, 1, 2, 3]); // grp 'b'(250) < grp 'a'(300)

        // 1b. exec_project
        let pg_proj_ord = run(
            "SELECT id, amt * 10 AS ord FROM w WHERE id <= 6 ORDER BY ord + 1 NULLS LAST, id",
            &cat,
            SqlDialect::Postgres,
        );
        let pg_proj_ids: Vec<i64> = pg_proj_ord
            .iter()
            .map(|r| r["id"].as_i64().unwrap())
            .collect();
        assert_eq!(pg_proj_ids, vec![4, 1, 6, 2, 3, 5]);
        let ch_proj_ord = run(
            "SELECT id, amt * 10 AS ord FROM w WHERE id <= 6 ORDER BY ord + 1 NULLS LAST, id",
            &cat,
            SqlDialect::ClickHouse,
        );
        let ch_proj_ids: Vec<i64> = ch_proj_ord
            .iter()
            .map(|r| r["id"].as_i64().unwrap())
            .collect();
        assert_eq!(ch_proj_ids, vec![4, 5, 1, 6, 2, 3]); // amt*10: 500, 500, 1000, 1500, 2000, NULL

        // 1c. exec_project with 0-row filtered input still validates ORDER BY extra_exprs
        let empty_ok = run(
            "SELECT id, amt * 10 AS ord FROM w WHERE 1 = 0 ORDER BY ord + 1",
            &cat,
            SqlDialect::Postgres,
        );
        assert!(empty_ok.is_empty());
        let empty_err = run_err(
            "SELECT id, amt * 10 AS ord FROM w WHERE 1 = 0 ORDER BY bogus_col + 1",
            &cat,
            SqlDialect::Postgres,
        );
        assert!(
            empty_err.contains("unknown column 'bogus_col'"),
            "{empty_err}"
        );

        // 1d. exec_grouped: PG rejects `ord + 1` (w.ord not grouped), allows bare `ord`; CH resolves alias `ord`
        let pg_grp_compound_err = run_err(
            "SELECT grp, sum(amt) AS ord FROM w WHERE grp IS NOT NULL GROUP BY grp ORDER BY ord + 1",
            &cat,
            SqlDialect::Postgres,
        );
        assert!(
            pg_grp_compound_err.contains("unknown column 'ord'"),
            "{pg_grp_compound_err}"
        );
        for d in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            let bare_ord = run(
                "SELECT grp, sum(amt) AS ord FROM w WHERE grp IS NOT NULL GROUP BY grp ORDER BY ord",
                &cat,
                d,
            );
            assert_eq!(bare_ord[0]["ord"], 30);
            assert_eq!(bare_ord[1]["ord"], 250);
            assert_eq!(bare_ord[2]["ord"], 300);
        }
        let ch_grp_compound = run(
            "SELECT grp, sum(amt) AS ord FROM w WHERE grp IS NOT NULL GROUP BY grp ORDER BY ord + 1",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_grp_compound[0]["ord"], 30);
        assert_eq!(ch_grp_compound[2]["ord"], 300);

        // 1e. Non-table-column aliases in JOIN still work in Postgres mode, and parenthesized `(ord)` resolves cleanly
        let pg_join_alias = run(
            "SELECT w.id AS x, d.ord AS y FROM w JOIN dim d ON w.ord = d.ord WHERE w.id <= 4 ORDER BY x + y DESC",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(pg_join_alias.len(), 4);
        assert_eq!(pg_join_alias[0]["x"], 3); // 3 + 20 = 23
        let pg_join_paren = run(
            "SELECT w.id, d.ord AS y FROM w JOIN dim d ON w.ord = d.ord WHERE w.id <= 4 ORDER BY (y) ASC, w.id ASC",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(pg_join_paren[0]["id"], 4); // y = 5

        // --- Bug 2: Duplicate output alias ambiguity across DISTINCT & non-DISTINCT + join.rs (ord) + within_group ---
        for bad_ambig in [
            "SELECT DISTINCT grp AS s, sum(amt) OVER (PARTITION BY grp) AS s FROM w WHERE grp IS NOT NULL ORDER BY s",
            "SELECT DISTINCT grp AS s, sum(amt) AS s FROM w WHERE grp IS NOT NULL GROUP BY grp ORDER BY s",
            "SELECT grp AS s, sum(amt) OVER (PARTITION BY grp) AS s FROM w WHERE grp IS NOT NULL ORDER BY s",
            "SELECT id AS x, amt AS x FROM w ORDER BY x",
            "SELECT id AS ord, amt AS ord FROM w ORDER BY ord",
            "SELECT DISTINCT id AS ord, amt AS ord FROM w ORDER BY ord",
            "SELECT DISTINCT ord AS ord, sum(amt) AS ord FROM w GROUP BY ord ORDER BY ord",
            "SELECT id AS x, amt AS x FROM w ORDER BY x + 1",
            "SELECT w.id AS ord, d.ord AS ord FROM w JOIN dim d ON w.ord = d.ord ORDER BY ord",
            "SELECT w.id AS ord, d.ord AS ord FROM w JOIN dim d ON w.ord = d.ord ORDER BY (ord)",
        ] {
            for d in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
                let err = run_err(bad_ambig, &cat, d);
                assert!(
                    err.contains("ambiguous"),
                    "expected ambiguous error for `{bad_ambig}` ({d:?}), got: {err}"
                );
            }
        }
        let ch_lby_ambig = run_err(
            "SELECT w.id AS ord, d.ord AS ord FROM w JOIN dim d ON w.ord = d.ord LIMIT 1 BY ord",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert!(
            ch_lby_ambig.contains("LIMIT BY") && ch_lby_ambig.contains("ambiguous"),
            "{ch_lby_ambig}"
        );
        // Identical expressions with the same alias/name remain valid (PG17 parity)
        let same_expr_ok = run(
            "SELECT id, w.id FROM w WHERE id <= 3 ORDER BY id DESC",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(same_expr_ok[0]["id"], 3);
        let same_join_ok = run(
            "SELECT w.id, w.id FROM w JOIN dim d ON w.ord = d.ord ORDER BY id DESC LIMIT 1",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(same_join_ok[0]["id"], 4);

        // Unused WINDOW clause with `WITHIN GROUP (ORDER BY bogus_col)` in GROUP BY
        for d in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            let err = run_err(
                "SELECT grp, sum(amt) FROM w GROUP BY grp WINDOW w1 AS (ORDER BY percentile_cont(0.5) WITHIN GROUP (ORDER BY bogus_col))",
                &cat,
                d,
            );
            assert!(err.contains("unknown column 'bogus_col'"), "{d:?}: {err}");
        }
        // Valid unused WINDOW referencing single-table qualified group key `w.grp`
        let qual_unused_win = run(
            "SELECT grp, sum(amt) AS s FROM w WHERE grp IS NOT NULL GROUP BY grp WINDOW w1 AS (PARTITION BY w.grp ORDER BY sum(amt)) ORDER BY grp",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(qual_unused_win.len(), 3);

        // --- Bug 3: RANGE `lo == nn_end` clamp removal across Int, Timestamp, Float64 (`ASC`/`DESC` x `NULLS FIRST`/`LAST`) ---
        // 3a. Int (`ord`: 1,2,2,3,5,10,15,20,20,NULL): 10 FOLLOWING AND UNBOUNDED FOLLOWING
        let int_range = run(
            "SELECT id, \
             count(*) OVER (ORDER BY ord ASC NULLS LAST RANGE BETWEEN 10 FOLLOWING AND UNBOUNDED FOLLOWING) AS c_nl, \
             count(*) OVER (ORDER BY ord ASC NULLS FIRST RANGE BETWEEN 10 FOLLOWING AND UNBOUNDED FOLLOWING) AS c_nf \
             FROM w ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(int_range[8]["c_nl"], 4); // id=9 (ord=1 >= 11): 15,20,20,NULL
        assert_eq!(int_range[5]["c_nl"], 1); // id=6 (ord=15 >= 25, lo==nn_end): trailing NULL (1)
        assert_eq!(int_range[1]["c_nl"], 1); // id=2 (ord=20 >= 30, lo==nn_end): trailing NULL (1)
        assert_eq!(int_range[4]["c_nl"], 1); // id=5 (NULL): itself (1)
        assert_eq!(int_range[4]["c_nf"], 10); // id=5 (NULL FIRST): all 10 rows
        assert_eq!(int_range[5]["c_nf"], 0); // id=6 (ord=15 >= 25): empty (0)

        // 3b. Timestamp (`ts`, id=5 is NULL): 40 days FOLLOWING AND UNBOUNDED FOLLOWING
        let ts_range = run(
            "SELECT id, \
             count(*) OVER (ORDER BY ts ASC NULLS LAST RANGE BETWEEN INTERVAL '40 days' FOLLOWING AND UNBOUNDED FOLLOWING) AS c_nl, \
             count(*) OVER (ORDER BY ts DESC NULLS LAST RANGE BETWEEN INTERVAL '40 days' FOLLOWING AND UNBOUNDED FOLLOWING) AS c_dnl \
             FROM w ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(ts_range[0]["c_nl"], 1); // id=1: lo==nn_end -> trailing NULL
        assert_eq!(ts_range[9]["c_nl"], 1); // id=10: lo==nn_end -> trailing NULL
        assert_eq!(ts_range[4]["c_nl"], 1); // id=5 (NULL) -> 1
        assert_eq!(ts_range[9]["c_dnl"], 1); // id=10 (max ts): DESC lo==nn_end -> trailing NULL

        // 3c. Float64 with trailing NaN + NULL (`val`: -0.0, 4.0, 10.0, NaN, NULL)
        let f_nan_null = run(
            "SELECT id, \
             count(*) OVER (ORDER BY val ASC NULLS LAST RANGE BETWEEN 20.0 FOLLOWING AND UNBOUNDED FOLLOWING) AS c_anl, \
             count(*) OVER (ORDER BY val DESC NULLS FIRST RANGE BETWEEN 20.0 FOLLOWING AND UNBOUNDED FOLLOWING) AS c_dnf \
             FROM w WHERE id IN (1, 2, 4, 5, 7) ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        // id order: [1(10.0), 2(-0.0), 4(NULL), 5(4.0), 7(NaN)]
        assert_eq!(f_nan_null[0]["c_anl"], 2); // id=1 -> {NaN, NULL}
        assert_eq!(f_nan_null[1]["c_anl"], 2); // id=2 -> {NaN, NULL}
        assert_eq!(f_nan_null[2]["c_anl"], 1); // id=4 (NULL) -> {NULL}
        assert_eq!(f_nan_null[3]["c_anl"], 2); // id=5 -> {NaN, NULL}
        assert_eq!(f_nan_null[4]["c_anl"], 2); // id=7 (NaN) -> {NaN, NULL}
        assert_eq!(f_nan_null[0]["c_dnf"], 0); // DESC NULLS FIRST: finite -> empty
        assert_eq!(f_nan_null[2]["c_dnf"], 5); // id=4 (NULL) -> all 5
        assert_eq!(f_nan_null[4]["c_dnf"], 4); // id=7 (NaN) -> NaN..end (4)

        // 3d. Bounded 'Infinity' FOLLOWING AND 'Infinity' FOLLOWING on -Inf / +Inf
        let f_inf_bounded = run(
            "SELECT id, count(*) OVER (ORDER BY val ASC RANGE BETWEEN CAST('Infinity' AS float8) FOLLOWING AND CAST('Infinity' AS float8) FOLLOWING) AS c \
             FROM w WHERE id IN (1, 8, 9) ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(f_inf_bounded[0]["c"], 1); // id=1 (10.0) -> +Inf
        assert_eq!(f_inf_bounded[1]["c"], 1); // id=8 (+Inf) -> +Inf
        assert_eq!(f_inf_bounded[2]["c"], 3); // id=9 (-Inf) -> (-Inf)+(+Inf)=NaN matches all 3

        // --- Minor 4: DistinctOrderPlan single-table qualifiers & out-of-range positional ordinals ---
        for d in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            let q_ok1 = run(
                "SELECT DISTINCT id FROM w WHERE id <= 3 ORDER BY w.id DESC",
                &cat,
                d,
            );
            assert_eq!(q_ok1[0]["id"], 3);
            let q_ok2 = run(
                "SELECT DISTINCT w.id FROM w WHERE id <= 3 ORDER BY id DESC",
                &cat,
                d,
            );
            assert_eq!(q_ok2[0]["id"], 3);

            let q_alias_err = run_err("SELECT DISTINCT amt AS id FROM w ORDER BY w.id", &cat, d);
            assert!(
                q_alias_err.contains("must appear in select list"),
                "{d:?}: {q_alias_err}"
            );
            let q_bogus_err = run_err("SELECT DISTINCT grp FROM w ORDER BY bogus.grp", &cat, d);
            assert!(
                q_bogus_err.contains("missing FROM-clause entry"),
                "{d:?}: {q_bogus_err}"
            );

            for bad_pos in [
                "SELECT id FROM w ORDER BY 0",
                "SELECT id FROM w ORDER BY -1",
                "SELECT id FROM w ORDER BY 99",
                "SELECT id FROM w ORDER BY (99)",
                "SELECT DISTINCT grp FROM w ORDER BY 0",
                "SELECT DISTINCT grp FROM w ORDER BY -1",
                "SELECT DISTINCT grp FROM w ORDER BY 99",
                "SELECT grp, sum(amt) FROM w GROUP BY grp ORDER BY 99",
                "SELECT id, row_number() OVER (ORDER BY id) FROM w ORDER BY 0",
            ] {
                let err = run_err(bad_pos, &cat, d);
                assert!(
                    err.contains("is not in select list"),
                    "expected ordinal error for `{bad_pos}` ({d:?}), got: {err}"
                );
            }
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rollup_totals_tests() {
        let (dir, cat) = make_win_catalog("m2_3_rollup_totals");

        // 1. ROLLUP(grp), ROLLUP(grp, flag), 3-key ROLLUP(grp, flag, ord) in PG & CH
        for d in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            let r1 = run(
                "SELECT grp, GROUPING(grp) AS g, count(*) AS cnt, sum(amt) AS s \
                 FROM w GROUP BY ROLLUP(grp) ORDER BY g ASC, grp ASC NULLS LAST",
                &cat,
                d,
            );
            // 4 detail groups ('a  ', 'b  ', 'c', NULL) + 1 grand total (g=1, grp=NULL) = 5 rows
            assert_eq!(r1.len(), 5, "{d:?}: {r1:?}");
            // Real NULL group vs rolled-up NULL row are distinct
            assert_eq!(r1[0]["grp"], "a  ");
            assert_eq!(r1[0]["g"], 0);
            assert_eq!(r1[0]["cnt"], 3);
            assert_eq!(r1[0]["s"], 300);
            assert_eq!(r1[3]["grp"], serde_json::Value::Null);
            assert_eq!(r1[3]["g"], 0);
            assert_eq!(r1[3]["cnt"], 2);
            assert_eq!(r1[4]["grp"], serde_json::Value::Null);
            assert_eq!(r1[4]["g"], 1);
            assert_eq!(r1[4]["cnt"], 10);
            assert_eq!(r1[4]["s"], 580);

            // 3-key ROLLUP(grp, flag, ord) with GROUPING(grp, flag, ord)
            let r3 = run(
                "SELECT grp, flag, ord, GROUPING(grp, flag, ord) AS mask, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY ROLLUP(grp, flag, ord) \
                 ORDER BY mask ASC, grp ASC NULLS LAST, flag ASC NULLS LAST, ord ASC NULLS LAST",
                &cat,
                d,
            );
            // id <= 6: ('a',T,10), ('a',F,20), ('a',T,20), ('b',NULL,5), ('b',T,NULL), ('b',T,15)
            // Detail (mask=0): 6, (grp,flag) (mask=1): 4, (grp) (mask=3): 2, () (mask=7): 1 -> 13 rows
            assert_eq!(r3.len(), 13, "{d:?}: {r3:?}");
            assert_eq!(r3.last().unwrap()["mask"], 7);
            assert_eq!(r3.last().unwrap()["cnt"], 6);
            assert!(r3
                .iter()
                .any(|x| x["mask"] == 3 && x["grp"] == "a  " && x["cnt"] == 3));
            assert!(r3.iter().any(|x| x["mask"] == 1
                && x["grp"] == "b  "
                && x["flag"] == true
                && x["cnt"] == 2));

            // Partial rollup: GROUP BY grp, ROLLUP(flag, ord) -> NO grand total (GROUPING(grp) == 0 always)
            let partial = run(
                "SELECT grp, flag, ord, GROUPING(grp, flag, ord) AS mask, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY grp, ROLLUP(flag, ord)",
                &cat,
                d,
            );
            assert_eq!(partial.len(), 12); // 6 + 4 + 2 (no mask=7 grand total)
            assert!(partial.iter().all(|r| r["mask"].as_i64().unwrap() < 4));

            // Trailing fixed key: GROUP BY ROLLUP(grp), flag -> (grp, flag) and (NULL, flag)
            let trail = run(
                "SELECT grp, flag, GROUPING(grp, flag) AS mask, count(*) AS cnt \
                 FROM w WHERE id <= 3 GROUP BY ROLLUP(grp), flag ORDER BY mask, flag",
                &cat,
                d,
            );
            assert_eq!(trail.len(), 4); // ('a',F), ('a',T), (NULL,F), (NULL,T)
            assert!(trail.iter().all(|r| r["mask"] == 0 || r["mask"] == 2));

            // Composite atomic rollup: ROLLUP((grp, flag), ord) -> masks 0, 1, 7 (no mask=3)
            let comp = run(
                "SELECT grp, flag, ord, GROUPING(grp, flag, ord) AS mask, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY ROLLUP((grp, flag), ord)",
                &cat,
                d,
            );
            assert_eq!(comp.len(), 11); // 6 + 4 + 1
            assert!(!comp.iter().any(|r| r["mask"] == 3));

            // Cartesian product: ROLLUP(grp), ROLLUP(flag) -> 4 sets (masks 0, 1, 2, 3)
            let cart = run(
                "SELECT grp, flag, GROUPING(grp, flag) AS mask, count(*) AS cnt \
                 FROM w WHERE id <= 3 GROUP BY ROLLUP(grp), ROLLUP(flag)",
                &cat,
                d,
            );
            // ('a',T), ('a',F) [2] + ('a',NULL) [1] + (NULL,T), (NULL,F) [2] + (NULL,NULL) [1] = 6
            assert_eq!(cart.len(), 6);

            // Duplicate keys in ROLLUP(grp, grp) preserve duplicate grouping sets
            let dup = run(
                "SELECT grp, GROUPING(grp) AS g, count(*) AS cnt \
                 FROM w WHERE id <= 4 GROUP BY ROLLUP(grp, grp)",
                &cat,
                d,
            );
            // 2 distinct grp ('a', 'b') -> 2 + 2 + 1 = 5 rows
            assert_eq!(dup.len(), 5);

            // GROUP BY () on non-empty & empty inputs
            let empty_gb = run(
                "SELECT count(*) AS cnt, sum(amt) AS s FROM w GROUP BY ()",
                &cat,
                d,
            );
            assert_eq!(empty_gb.len(), 1);
            assert_eq!(empty_gb[0]["cnt"], 10);
            assert_eq!(empty_gb[0]["s"], 580);

            let empty_gb_noagg = run("SELECT 42 AS k FROM w WHERE id < 0 GROUP BY ()", &cat, d);
            assert_eq!(empty_gb_noagg.len(), 1);
            assert_eq!(empty_gb_noagg[0]["k"], 42);

            // Positional ordinals inside ROLLUP(1, 2) and GROUP BY (1)
            let ord_r = run(
                "SELECT grp, flag, GROUPING(grp, flag) AS mask, count(*) AS cnt \
                 FROM w WHERE id <= 3 GROUP BY ROLLUP(1, 2)",
                &cat,
                d,
            );
            assert_eq!(ord_r.len(), 4);
            let ord_p = run(
                "SELECT grp, count(*) AS cnt FROM w WHERE id <= 3 GROUP BY (1)",
                &cat,
                d,
            );
            assert_eq!(ord_p.len(), 1);

            // GROUPING(...) in CASE, HAVING, ORDER BY, DISTINCT, OVER (...), WINDOW w, LIMIT ... BY
            let grp_clauses = run(
                "SELECT grp, flag, GROUPING(grp, flag) AS m, \
                 CASE WHEN GROUPING(grp, flag) = 3 THEN 'TOTAL' ELSE 'ROW' END AS kind, \
                 count(*) AS cnt, \
                 sum(count(*)) OVER (PARTITION BY GROUPING(grp, flag)) AS lvl_tot \
                 FROM w WHERE id <= 6 \
                 GROUP BY ROLLUP(grp, flag) \
                 HAVING GROUPING(grp, flag) >= 1 \
                 ORDER BY GROUPING(grp, flag) DESC, grp ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(grp_clauses.len(), 3); // mask=3 (1 row) + mask=1 (2 rows)
            assert_eq!(grp_clauses[0]["kind"], "TOTAL");
            assert_eq!(grp_clauses[0]["lvl_tot"], 6);
            assert_eq!(grp_clauses[1]["kind"], "ROW");
            assert_eq!(grp_clauses[1]["lvl_tot"], 6);

            let grp_named_win = run(
                "SELECT grp, count(*) AS cnt, rank() OVER w1 AS rnk \
                 FROM w WHERE id <= 6 \
                 GROUP BY ROLLUP(grp) \
                 WINDOW w1 AS (PARTITION BY GROUPING(grp) ORDER BY count(*) DESC) \
                 ORDER BY GROUPING(grp), grp ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(grp_named_win.len(), 3);
            assert_eq!(grp_named_win[0]["rnk"], 1);
            assert_eq!(grp_named_win[2]["rnk"], 1);

            let grp_distinct = run(
                "SELECT DISTINCT GROUPING(grp) AS g, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY ROLLUP(grp) ORDER BY GROUPING(grp)",
                &cat,
                d,
            );
            assert_eq!(grp_distinct.len(), 2);

            // Plain single-set GROUP BY with GROUPING(grp) returns 0
            let plain_grp = run(
                "SELECT grp, GROUPING(grp) AS g, count(*) AS cnt FROM w WHERE id <= 6 GROUP BY grp ORDER BY grp",
                &cat,
                d,
            );
            assert_eq!(plain_grp.len(), 2);
            assert!(plain_grp.iter().all(|r| r["g"] == 0));

            // Empty table ROLLUP vs partial ROLLUP
            let empty_rollup = run(
                "SELECT grp, flag, GROUPING(grp, flag) AS m, count(*) AS cnt, sum(amt) AS s \
                 FROM w WHERE id < 0 GROUP BY ROLLUP(grp, flag)",
                &cat,
                d,
            );
            assert_eq!(empty_rollup.len(), 1);
            assert_eq!(empty_rollup[0]["m"], 3);
            assert_eq!(empty_rollup[0]["cnt"], 0);
            assert!(empty_rollup[0]["grp"].is_null());
            if d.is_clickhouse() {
                assert_eq!(empty_rollup[0]["s"], 0);
            } else {
                assert!(empty_rollup[0]["s"].is_null());
            }

            let empty_partial = run(
                "SELECT grp, flag, count(*) AS cnt FROM w WHERE id < 0 GROUP BY grp, ROLLUP(flag)",
                &cat,
                d,
            );
            assert_eq!(empty_partial.len(), 0);

            // DataType::Null literal key in GROUP BY / ROLLUP
            let null_lit_key = run(
                "SELECT NULL AS k, grp, GROUPING(NULL, grp) AS m, count(*) AS cnt \
                 FROM w WHERE id <= 4 GROUP BY ROLLUP(NULL, grp) ORDER BY m, grp NULLS LAST",
                &cat,
                d,
            );
            // 2 groups ('a', 'b') -> (NULL, 'a') [0], (NULL, 'b') [0], (NULL, NULL) [1], (NULL, NULL) [3] = 4 rows
            assert_eq!(null_lit_key.len(), 4);
            assert_eq!(null_lit_key[3]["m"], 3);
            assert_eq!(null_lit_key[3]["cnt"], 4);

            // Float NaN and -0.0 canonicalization in ROLLUP
            let float_rollup = run(
                "SELECT val, GROUPING(val) AS g, count(*) AS cnt \
                 FROM w WHERE id IN (2, 3, 7) GROUP BY ROLLUP(val) ORDER BY g, val NULLS LAST",
                &cat,
                d,
            );
            // id=2 (-0.0) and id=3 (0.0) collapse to 1 group (cnt=2), id=7 (NaN) -> 1 group (cnt=1), rollup -> 1 row (cnt=3)
            assert_eq!(float_rollup.len(), 3);
            assert_eq!(float_rollup[2]["g"], 1);
            assert_eq!(float_rollup[2]["cnt"], 3);

            // Diverse aggregates across ROLLUP: COUNT(DISTINCT), avg, stddev_samp, var_samp, bool_and/or, argMin/argMax
            let aggs = run(
                "SELECT grp, GROUPING(grp) AS g, \
                 count(DISTINCT ord) AS du, avg(amt) AS av, \
                 stddev_samp(amt) AS sd, var_samp(amt) AS vr, \
                 bool_and(flag) AS ba, bool_or(flag) AS bo \
                 FROM w WHERE id <= 6 GROUP BY ROLLUP(grp) ORDER BY g, grp",
                &cat,
                d,
            );
            assert_eq!(aggs.len(), 3);
            assert_eq!(aggs[2]["g"], 1);
            assert_eq!(aggs[2]["du"], 4); // ord in id<=6: 10, 20, 5, 15 -> 4 distinct
            assert_eq!(aggs[2]["ba"], false);
            assert_eq!(aggs[2]["bo"], true);
            assert!(aggs[2]["sd"].as_f64().unwrap().is_finite());
            assert!(aggs[2]["vr"].as_f64().unwrap().is_finite());
        }

        // 2. Multi-granule (> 2 * GRANULE_ROWS) ROLLUP + HLL + Quantiles + VarAcc single-group merge
        let big_rollup = run(
            "SELECT k, GROUPING(k) AS g, count() AS cnt, sum(v) AS sv, \
             uniqExact(id) AS ue, uniq(id) AS hu, quantileExact(0.5)(v) AS q50, \
             argMax(id, v) AS top_id, stddev_samp(v) AS sd \
             FROM big GROUP BY k WITH ROLLUP ORDER BY g ASC, k ASC",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(big_rollup.len(), 6); // 5 k values + 1 grand total
        assert_eq!(big_rollup[5]["g"], 1);
        let bn = (GRANULE_ROWS * 2 + 37) as i64;
        assert_eq!(big_rollup[5]["cnt"], bn);
        assert_eq!(big_rollup[5]["sv"], bn * (bn + 1) / 2);
        assert_eq!(big_rollup[5]["ue"], bn);
        assert_eq!(big_rollup[5]["top_id"], bn - 1);

        // 3. ClickHouse WITH ROLLUP, WITH TOTALS, LIMIT ... BY, HAVING, ORDER BY, LIMIT, OVER
        let ch_tot1 = run(
            "SELECT grp, count() AS cnt, sum(amt) AS s \
             FROM w WHERE id <= 6 GROUP BY grp WITH TOTALS ORDER BY cnt DESC LIMIT 1",
            &cat,
            SqlDialect::ClickHouse,
        );
        // Top 1 detail row (grp='b  ', cnt=3, s=250 OR 'a  ', cnt=3, s=300) + 1 totals row at end!
        assert_eq!(ch_tot1.len(), 2);
        assert!(ch_tot1[1]["grp"].is_null());
        assert_eq!(ch_tot1[1]["cnt"], 6);
        assert_eq!(ch_tot1[1]["s"], 550);

        // ClickHouse WITH TOTALS pre-HAVING (`totals_mode = 'before_having'`) even when HAVING filters all detail rows
        let ch_tot_hav = run(
            "SELECT grp, count() AS cnt, sum(amt) AS s \
             FROM w WHERE id <= 6 GROUP BY grp WITH TOTALS HAVING cnt > 100",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_tot_hav.len(), 1);
        assert!(ch_tot_hav[0]["grp"].is_null());
        assert_eq!(ch_tot_hav[0]["cnt"], 6);
        assert_eq!(ch_tot_hav[0]["s"], 550);

        // ClickHouse WITH ROLLUP WITH TOTALS (both modifier orders) + LIMIT BY
        let ch_rt1 = run(
            "SELECT grp, flag, count() AS cnt FROM w WHERE id <= 6 \
             GROUP BY grp, flag WITH ROLLUP WITH TOTALS",
            &cat,
            SqlDialect::ClickHouse,
        );
        let ch_rt2 = run(
            "SELECT grp, flag, count() AS cnt FROM w WHERE id <= 6 \
             GROUP BY grp, flag WITH TOTALS WITH ROLLUP",
            &cat,
            SqlDialect::ClickHouse,
        );
        // 4 detail + 2 grp subtotals + 1 rollup grand total + 1 WITH TOTALS row = 8 rows
        assert_eq!(ch_rt1.len(), 8);
        assert_eq!(ch_rt2.len(), 8);
        assert_eq!(ch_rt1.last().unwrap()["cnt"], 6);

        let ch_lby = run(
            "SELECT grp, flag, count() AS cnt FROM w WHERE id <= 6 \
             GROUP BY grp, flag WITH TOTALS ORDER BY grp ASC, cnt DESC LIMIT 1 BY grp",
            &cat,
            SqlDialect::ClickHouse,
        );
        // 1 row per grp ('a  ', 'b  ') + 1 totals row = 3 rows
        assert_eq!(ch_lby.len(), 3);
        assert!(ch_lby[2]["grp"].is_null());
        assert_eq!(ch_lby[2]["cnt"], 6);

        // ClickHouse GROUP BY ALL WITH ROLLUP / WITH TOTALS + empty-table WITH TOTALS
        let ch_all_tot = run(
            "SELECT grp, count() AS cnt, sumIf(amt, flag = true) AS sf \
             FROM w WHERE id <= 6 GROUP BY ALL WITH TOTALS ORDER BY grp ASC",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_all_tot.len(), 3);
        assert_eq!(ch_all_tot[2]["cnt"], 6);
        assert_eq!(ch_all_tot[2]["sf"], 300); // id=1(100)+id=3(NULL)+id=5(50)+id=6(150)=300

        let ch_empty_tot = run(
            "SELECT grp, count() AS cnt FROM w WHERE id < 0 GROUP BY grp WITH TOTALS",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_empty_tot.len(), 0);

        // ClickHouse WITH TOTALS + OVER (...) window
        let ch_tot_win = run(
            "SELECT grp, count() AS cnt, rank() OVER (ORDER BY grp ASC) AS rnk \
             FROM w WHERE id <= 6 GROUP BY grp WITH TOTALS ORDER BY grp ASC",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_tot_win.len(), 3);
        assert_eq!(ch_tot_win[0]["rnk"], 1);
        assert_eq!(ch_tot_win[1]["rnk"], 2);
        assert!(ch_tot_win[2]["rnk"].is_null());
        assert_eq!(ch_tot_win[2]["cnt"], 6);

        // ClickHouse LIMIT ... BY with GROUPING(...)
        let ch_grp_lby = run(
            "SELECT grp, flag, GROUPING(grp, flag) AS m, count() AS cnt \
             FROM w WHERE id <= 6 GROUP BY ROLLUP(grp, flag) \
             ORDER BY m ASC, cnt DESC LIMIT 1 BY GROUPING(grp, flag)",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_grp_lby.len(), 3); // 1 per mask (0, 1, 3)

        // 4. JOIN (INNER & LEFT) + ROLLUP + GROUPING + OVER + WITH TOTALS + CTE + UNION ALL
        for d in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            let join_rollup = run(
                "SELECT d.region_name, w.flag, GROUPING(d.region_name, w.flag) AS m, \
                 count(*) AS cnt, sum(w.amt) AS s, \
                 sum(count(*)) OVER (PARTITION BY GROUPING(d.region_name, w.flag)) AS lvl_cnt \
                 FROM w LEFT JOIN dim d ON w.ord = d.ord \
                 WHERE w.id <= 6 \
                 GROUP BY ROLLUP(d.region_name, w.flag) \
                 ORDER BY m ASC, d.region_name ASC NULLS LAST, w.flag ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(join_rollup.last().unwrap()["m"], 3);
            assert_eq!(join_rollup.last().unwrap()["cnt"], 6);
            assert_eq!(join_rollup.last().unwrap()["s"], 550);
            assert_eq!(join_rollup.last().unwrap()["lvl_cnt"], 6);
        }

        let join_totals_union = run(
            "WITH sub AS ( \
                SELECT d.region_name AS reg, count() AS cnt, sum(w.amt) AS s \
                FROM w INNER JOIN dim d ON w.ord = d.ord \
                GROUP BY d.region_name WITH TOTALS \
                ORDER BY cnt DESC LIMIT 1 \
             ) \
             SELECT reg, cnt, s FROM sub \
             UNION ALL \
             SELECT 'extra' AS reg, 1 AS cnt, 0 AS s",
            &cat,
            SqlDialect::ClickHouse,
        );
        // sub returns 1 top region + 1 totals row = 2 rows, UNION ALL 1 row = 3 rows
        assert_eq!(join_totals_union.len(), 3);
        assert!(join_totals_union[1]["reg"].is_null());
        assert_eq!(join_totals_union[2]["reg"], "extra");

        // 5. Alias behavior inside GROUPING(...): ClickHouse allows, Postgres rejects
        let ch_alias_grp = run(
            "SELECT grp AS g_alias, GROUPING(g_alias) AS m, count() AS cnt \
             FROM w WHERE id <= 6 GROUP BY g_alias WITH ROLLUP ORDER BY m",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_alias_grp.len(), 3);
        assert_eq!(ch_alias_grp[2]["m"], 1);

        let ch_join_alias_grp = run(
            "SELECT d.region_name AS reg, GROUPING(reg) AS m, count() AS cnt \
             FROM w JOIN dim d ON w.ord = d.ord GROUP BY reg WITH ROLLUP",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_join_alias_grp.len(), 4);

        for pg_alias_bad in [
            "SELECT grp AS g_alias, GROUPING(g_alias) FROM w GROUP BY ROLLUP(grp)",
            "SELECT grp AS g_alias, count(*) FROM w GROUP BY ROLLUP(grp) HAVING GROUPING(g_alias) = 0",
            "SELECT grp AS g_alias, count(*) FROM w GROUP BY ROLLUP(grp) ORDER BY GROUPING(g_alias)",
            "SELECT d.region_name AS reg, GROUPING(reg) FROM w JOIN dim d ON w.ord = d.ord GROUP BY ROLLUP(d.region_name)",
            "SELECT d.region_name AS reg, count(*) FROM w JOIN dim d ON w.ord = d.ord GROUP BY ROLLUP(d.region_name) HAVING GROUPING(reg) = 0",
            "SELECT d.region_name AS reg, count(*) FROM w JOIN dim d ON w.ord = d.ord GROUP BY ROLLUP(d.region_name) ORDER BY GROUPING(reg)",
        ] {
            let _ = run_err(pg_alias_bad, &cat, SqlDialect::Postgres);
        }

        // 6. GROUPING arg limits (PG 31 ok / 32 err; CH 32 ok / 64 err)
        let args31 = vec!["grp"; 31];
        let args32 = vec!["grp"; 32];
        let args64 = vec!["grp"; 64];
        let pg_31 = run(
            &format!(
                "SELECT GROUPING({}) AS m FROM w WHERE id <= 3 GROUP BY ROLLUP(grp) ORDER BY m",
                args31.join(", ")
            ),
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(pg_31[0]["m"], 0);
        assert_eq!(pg_31[1]["m"], i32::MAX as i64);
        assert!(run_err(
            &format!(
                "SELECT GROUPING({}) FROM w GROUP BY ROLLUP(grp)",
                args32.join(", ")
            ),
            &cat,
            SqlDialect::Postgres,
        )
        .contains("fewer than 32"));

        let ch_32 = run(
            &format!(
                "SELECT GROUPING({}) AS m FROM w WHERE id <= 3 GROUP BY ROLLUP(grp) ORDER BY m",
                args32.join(", ")
            ),
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_32[0]["m"], 0);
        assert_eq!(ch_32[1]["m"], (1i64 << 32) - 1);
        assert!(run_err(
            &format!(
                "SELECT GROUPING({}) FROM w GROUP BY ROLLUP(grp)",
                args64.join(", ")
            ),
            &cat,
            SqlDialect::ClickHouse,
        )
        .contains("at most 63"));

        // 7. All error cases (Postgres & ClickHouse)
        for bad_both in [
            "SELECT GROUPING(grp) FROM w",
            "SELECT GROUPING(grp) FROM w WHERE id < 0",
            "SELECT id FROM w HAVING GROUPING(grp) = 0",
            "SELECT w.id FROM w JOIN dim d ON w.ord = d.ord HAVING GROUPING(w.grp) = 0",
            "SELECT grp, count(*) FROM w WHERE GROUPING(grp) = 0 GROUP BY grp",
            "SELECT grp, count(*) FROM w WHERE id < 0 AND GROUPING(grp) = 0 GROUP BY grp",
            "SELECT w.id FROM w JOIN dim d ON GROUPING(w.ord) = 0 GROUP BY w.ord",
            "SELECT grp, count(*) FROM w GROUP BY GROUPING(grp)",
            "SELECT GROUPING(grp) AS g, count(*) FROM w GROUP BY 1",
            "SELECT grp, count(*) FROM w GROUP BY grp LIMIT GROUPING(grp)",
            "SELECT grp, count(*) FROM w GROUP BY grp OFFSET GROUPING(grp)",
            "SELECT grp, sum(GROUPING(grp)) FROM w GROUP BY ROLLUP(grp)",
            "SELECT grp, count(*) FROM w GROUP BY ROLLUP(grp) HAVING max(GROUPING(grp)) > 0",
            "SELECT grp, sum(amt) FILTER (WHERE GROUPING(grp) = 0) FROM w GROUP BY ROLLUP(grp)",
            "SELECT grp, GROUPING(ord) FROM w GROUP BY ROLLUP(grp)",
            "SELECT grp, GROUPING() FROM w GROUP BY ROLLUP(grp)",
            "SELECT grp, GROUPING(*) FROM w GROUP BY ROLLUP(grp)",
            "SELECT grp, GROUPING(DISTINCT grp) FROM w GROUP BY ROLLUP(grp)",
            "SELECT grp, GROUPING(grp) FILTER (WHERE id > 0) FROM w GROUP BY ROLLUP(grp)",
            "SELECT grp, count(*) FROM w GROUP BY CUBE(grp)",
            "SELECT grp, count(*) FROM w GROUP BY GROUPING SETS ((grp), ())",
            "SELECT 1 FROM w WINDOW w1 AS (PARTITION BY GROUPING(grp))",
            "SELECT grp, count(*) FROM w GROUP BY grp WINDOW w1 AS (PARTITION BY GROUPING(ord))",
        ] {
            for d in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
                let err = run_err(bad_both, &cat, d);
                assert!(!err.is_empty(), "expected error for `{bad_both}` ({d:?})");
            }
        }

        for bad_ch in [
            "SELECT count() FROM w GROUP BY () WITH TOTALS",
            "SELECT count() FROM w GROUP BY ALL WITH TOTALS",
            "SELECT grp, count() FROM w GROUP BY ROLLUP(grp) WITH ROLLUP",
            "SELECT grp, count() FROM w GROUP BY grp WITH CUBE",
            "SELECT grp, count() FROM w GROUP BY ALL WITH CUBE",
        ] {
            let err = run_err(bad_ch, &cat, SqlDialect::ClickHouse);
            assert!(!err.is_empty(), "expected CH error for `{bad_ch}`");
        }

        for bad_pg in [
            "SELECT grp, count(*) FROM w GROUP BY grp WITH ROLLUP",
            "SELECT grp, count(*) FROM w GROUP BY grp WITH TOTALS",
        ] {
            let err = run_err(bad_pg, &cat, SqlDialect::Postgres);
            assert!(!err.is_empty(), "expected PG error for `{bad_pg}`");
        }

        // 8. Iteration 2 regressions: Expr::Nested in GROUP BY/ROLLUP/GROUPING & CH GROUPING(alias) in HAVING/ORDER BY/DISTINCT/LIMIT BY
        for d in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            let p_col = run(
                "SELECT grp, GROUPING(grp) AS g, count(*) AS cnt FROM w WHERE id <= 6 GROUP BY (grp) ORDER BY grp",
                &cat,
                d,
            );
            assert_eq!(p_col.len(), 2);
            assert!(p_col.iter().all(|r| r["g"] == 0));

            let p_join = run(
                "SELECT d.region_name, GROUPING(d.region_name) AS g, count(*) AS cnt \
                 FROM w LEFT JOIN dim d ON w.ord = d.ord WHERE w.id <= 6 GROUP BY (d.region_name)",
                &cat,
                d,
            );
            assert_eq!(p_join.len(), 4);
            assert!(p_join.iter().all(|r| r["g"] == 0));

            let p_expr_grp = run(
                "SELECT amt + 1 AS a1, GROUPING(amt + 1) AS g, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY (amt + 1)",
                &cat,
                d,
            );
            assert_eq!(p_expr_grp.len(), 5);
            assert!(p_expr_grp.iter().all(|r| r["g"] == 0));

            let p_expr_hav = run(
                "SELECT amt + 1 AS a1, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY (amt + 1) HAVING amt + 1 > 0",
                &cat,
                d,
            );
            assert_eq!(p_expr_hav.len(), 4);

            let p_grp_parens = run(
                "SELECT grp, GROUPING((grp)) AS g, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY ROLLUP(grp)",
                &cat,
                d,
            );
            assert_eq!(p_grp_parens.len(), 3);

            let p_rollup_parens = run(
                "SELECT grp, GROUPING(grp) AS g, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY ROLLUP((grp))",
                &cat,
                d,
            );
            assert_eq!(p_rollup_parens.len(), 3);

            let p_expr_rollup_parens = run(
                "SELECT amt + 1 AS a1, GROUPING((amt + 1)) AS g \
                 FROM w WHERE id <= 6 GROUP BY ROLLUP(amt + 1)",
                &cat,
                d,
            );
            assert_eq!(p_expr_rollup_parens.len(), 6);

            let p_nested_tuple = run(
                "SELECT grp, flag, ord, GROUPING(grp, flag, ord) AS mask, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY ROLLUP(((grp, flag)), ord)",
                &cat,
                d,
            );
            assert_eq!(p_nested_tuple.len(), 11);
            assert!(!p_nested_tuple.iter().any(|r| r["mask"] == 3));

            let p_join_nested_tuple = run(
                "SELECT d.region_name, w.flag, w.ord, GROUPING(d.region_name, w.flag, w.ord) AS mask, count(*) AS cnt \
                 FROM w LEFT JOIN dim d ON w.ord = d.ord WHERE w.id <= 6 \
                 GROUP BY ROLLUP(((d.region_name, w.flag)), w.ord)",
                &cat,
                d,
            );
            assert!(!p_join_nested_tuple.iter().any(|r| r["mask"] == 3));
            assert!(p_join_nested_tuple.iter().any(|r| r["mask"] == 7));

            // Precedence preservation when unwrapping Expr::Nested
            let prec_ok = run(
                "SELECT (amt + 1) * 2 AS x, GROUPING((amt + 1) * 2) AS g \
                 FROM w WHERE id <= 3 GROUP BY ((amt + 1)) * 2",
                &cat,
                d,
            );
            assert_eq!(prec_ok.len(), 3);
            let prec_err = run_err(
                "SELECT (amt + 1) * 2 AS x, GROUPING(amt + 1 * 2) AS g \
                 FROM w WHERE id <= 3 GROUP BY (amt + 1) * 2",
                &cat,
                d,
            );
            assert!(prec_err.contains("grouping expressions"));
        }

        // ClickHouse SELECT alias of GROUPING(select_alias) in HAVING, ORDER BY expr, DISTINCT ORDER BY, LIMIT BY
        let ch_alias_hav = run(
            "SELECT grp AS g_alias, GROUPING(g_alias) AS gm, count() AS cnt \
             FROM w WHERE id <= 6 GROUP BY g_alias WITH ROLLUP HAVING gm = 1",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_alias_hav.len(), 1);
        assert_eq!(ch_alias_hav[0]["gm"], 1);
        assert_eq!(ch_alias_hav[0]["cnt"], 6);

        let ch_alias_ord = run(
            "SELECT grp AS g_alias, GROUPING(g_alias) AS gm, count() AS cnt \
             FROM w WHERE id <= 6 GROUP BY g_alias WITH ROLLUP ORDER BY gm + 1 DESC, g_alias ASC",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_alias_ord.len(), 3);
        assert_eq!(ch_alias_ord[0]["gm"], 1);

        let ch_alias_dist = run(
            "SELECT DISTINCT grp AS g_alias, GROUPING(g_alias) AS gm, count() AS cnt \
             FROM w WHERE id <= 6 GROUP BY g_alias WITH ROLLUP ORDER BY gm ASC, g_alias ASC",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_alias_dist.len(), 3);
        assert_eq!(ch_alias_dist[2]["gm"], 1);

        let ch_alias_lby = run(
            "SELECT grp AS g_alias, GROUPING(g_alias) AS gm, count() AS cnt \
             FROM w WHERE id <= 6 GROUP BY g_alias WITH ROLLUP ORDER BY gm ASC, cnt DESC LIMIT 1 BY gm",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_alias_lby.len(), 2);

        let ch_join_alias_hav = run(
            "SELECT d.region_name AS reg, GROUPING(reg) AS gm, count() AS cnt \
             FROM w LEFT JOIN dim d ON w.ord = d.ord WHERE w.id <= 6 \
             GROUP BY reg WITH ROLLUP HAVING gm = 1",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_join_alias_hav.len(), 1);
        assert_eq!(ch_join_alias_hav[0]["gm"], 1);
        assert_eq!(ch_join_alias_hav[0]["cnt"], 6);

        let ch_join_alias_ord = run(
            "SELECT d.region_name AS reg, GROUPING(reg) AS gm, count() AS cnt \
             FROM w LEFT JOIN dim d ON w.ord = d.ord WHERE w.id <= 6 \
             GROUP BY reg WITH ROLLUP ORDER BY gm + 1 DESC, reg ASC",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_join_alias_ord.len(), 5);
        assert_eq!(ch_join_alias_ord[0]["gm"], 1);

        let ch_join_alias_dist = run(
            "SELECT DISTINCT d.region_name AS reg, GROUPING(reg) AS gm, count() AS cnt \
             FROM w LEFT JOIN dim d ON w.ord = d.ord WHERE w.id <= 6 \
             GROUP BY reg WITH ROLLUP ORDER BY gm ASC",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_join_alias_dist.len(), 5);
        assert_eq!(ch_join_alias_dist[4]["gm"], 1);

        // Self-referential / cyclic alias guard (must not infinite-loop)
        let ch_shadow_ok = run(
            "SELECT amt + 1 AS amt, GROUPING(amt) AS gm, count() AS cnt \
             FROM w WHERE id <= 6 GROUP BY amt WITH ROLLUP HAVING gm = 1",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_shadow_ok.len(), 1);
        assert_eq!(ch_shadow_ok[0]["gm"], 1);
        let ch_cyc_err = run_err(
            "SELECT a_cyc + 1 AS a_cyc FROM w ORDER BY a_cyc",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert!(!ch_cyc_err.is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn canonical_expr_ast_key_suite() {
        let (dir, cat) = make_win_catalog("canon");
        let run = |sql: &str, c: &CatalogMap, d: SqlDialect| -> Vec<Value> {
            let q = crate::dialect::parse_query(sql, d).unwrap();
            execute_query_multi(&q, c, d, 2).unwrap()
        };
        let run_err = |sql: &str, c: &CatalogMap, d: SqlDialect| -> String {
            let q = crate::dialect::parse_query(sql, d).unwrap();
            execute_query_multi(&q, c, d, 2).unwrap_err()
        };

        // 1. Challenger r2 & non-BinaryOp/UnaryOp/Cast precedence collisions across GROUP BY / SELECT / HAVING /
        //    GROUPING(...) / ORDER BY / WINDOW / SELECT DISTINCT ... ORDER BY (single-table & joined, PG & CH).
        for d in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            // Matching parenthesized forms must succeed with exact results.
            let ok_isnull = run(
                "SELECT (flag = true) IS NULL AS grp_key, ((flag = true) IS NULL) AS same_key, \
                 GROUPING(((flag = true) IS NULL)) AS g, count(*) AS cnt \
                 FROM w WHERE id <= 4 \
                 GROUP BY (flag = true) IS NULL \
                 HAVING ((flag = true) IS NULL) = false OR ((flag = true) IS NULL) = true \
                 ORDER BY ((flag = true) IS NULL) ASC",
                &cat,
                d,
            );
            assert_eq!(ok_isnull.len(), 2);
            assert_eq!(ok_isnull[0]["grp_key"], false);
            assert_eq!(ok_isnull[0]["same_key"], false);
            assert_eq!(ok_isnull[0]["g"], 0);
            assert_eq!(ok_isnull[0]["cnt"], 3);
            assert_eq!(ok_isnull[1]["grp_key"], true);
            assert_eq!(ok_isnull[1]["same_key"], true);
            assert_eq!(ok_isnull[1]["g"], 0);
            assert_eq!(ok_isnull[1]["cnt"], 1);

            let ok_join_isnull = run(
                "SELECT (w.flag = true) IS NULL AS grp_key, GROUPING(((w.flag = true) IS NULL)) AS g, count(*) AS cnt \
                 FROM w LEFT JOIN dim d ON w.ord = d.ord WHERE w.id <= 4 \
                 GROUP BY (w.flag = true) IS NULL \
                 ORDER BY ((w.flag = true) IS NULL) ASC",
                &cat,
                d,
            );
            assert_eq!(ok_join_isnull.len(), 2);
            assert_eq!(ok_join_isnull[0]["cnt"], 3);
            assert_eq!(ok_join_isnull[1]["cnt"], 1);

            let ok_between = run(
                "SELECT (amt BETWEEN 10 AND 100) = true AS b, GROUPING(((amt BETWEEN 10 AND 100) = true)) AS g, count(*) AS cnt \
                 FROM w WHERE id <= 4 \
                 GROUP BY (amt BETWEEN 10 AND 100) = true \
                 ORDER BY b ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(ok_between.len(), 3);

            let ok_inlist = run(
                "SELECT (amt IN (50, 100)) = true AS k, GROUPING(((amt IN (50, 100)) = true)) AS g, count(*) AS cnt \
                 FROM w WHERE id <= 4 \
                 GROUP BY (amt IN (50, 100)) = true \
                 ORDER BY k ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(ok_inlist.len(), 3);

            // Mismatched AST trees must reject cleanly (never collide or substitute __gk_0).
            for bad_group_match in [
                "SELECT (flag = true) IS NULL AS grp_key, flag = (true IS NULL) AS wrong, count(*) AS cnt FROM w GROUP BY (flag = true) IS NULL",
                "SELECT (flag = true) IS NULL AS grp_key, GROUPING(flag = (true IS NULL)) AS g, count(*) AS cnt FROM w GROUP BY (flag = true) IS NULL",
                "SELECT (flag = true) IS NULL AS grp_key, count(*) AS cnt FROM w GROUP BY (flag = true) IS NULL HAVING flag = (true IS NULL)",
                "SELECT (flag = true) IS NULL AS grp_key, count(*) AS cnt FROM w GROUP BY (flag = true) IS NULL ORDER BY flag = (true IS NULL)",
                "SELECT (flag = true) IS NULL AS grp_key, sum(count(*)) OVER (PARTITION BY flag = (true IS NULL)) AS s FROM w GROUP BY (flag = true) IS NULL",
                "SELECT (flag = true) IS NULL AS grp_key, count(*) AS cnt FROM w GROUP BY (flag = true) IS NULL WINDOW w1 AS (PARTITION BY flag = (true IS NULL))",
                "SELECT (flag = true) IS TRUE AS grp_key, GROUPING(flag = (true IS TRUE)) AS g, count(*) AS cnt FROM w GROUP BY (flag = true) IS TRUE",
                "SELECT (flag = true) IS TRUE AS grp_key, count(*) AS cnt FROM w GROUP BY (flag = true) IS TRUE HAVING flag = (true IS TRUE)",
                "SELECT (amt BETWEEN 1 AND 5) = true AS b, GROUPING(amt BETWEEN 1 AND (5 = true)) AS g, count(*) AS cnt FROM w GROUP BY (amt BETWEEN 1 AND 5) = true",
                "SELECT (amt IN (1, 2)) = true AS k, GROUPING(amt IN (1, 2 = true)) AS g, count(*) AS cnt FROM w GROUP BY (amt IN (1, 2)) = true",
                "SELECT (w.flag = true) IS NULL AS grp_key, w.flag = (true IS NULL) AS wrong, count(*) AS cnt FROM w LEFT JOIN dim d ON w.ord = d.ord GROUP BY (w.flag = true) IS NULL",
                "SELECT (w.flag = true) IS NULL AS grp_key, GROUPING(w.flag = (true IS NULL)) AS g, count(*) AS cnt FROM w LEFT JOIN dim d ON w.ord = d.ord GROUP BY (w.flag = true) IS NULL",
                "SELECT (w.flag = true) IS NULL AS grp_key, count(*) AS cnt FROM w LEFT JOIN dim d ON w.ord = d.ord GROUP BY (w.flag = true) IS NULL HAVING w.flag = (true IS NULL)",
                "SELECT (w.flag = true) IS NULL AS grp_key, count(*) AS cnt FROM w LEFT JOIN dim d ON w.ord = d.ord GROUP BY (w.flag = true) IS NULL ORDER BY w.flag = (true IS NULL)",
                "SELECT (w.flag = true) IS NULL AS grp_key, count(*) AS cnt FROM w LEFT JOIN dim d ON w.ord = d.ord GROUP BY (w.flag = true) IS NULL WINDOW w1 AS (PARTITION BY w.flag = (true IS NULL))",
                "SELECT (w.flag = true) IS TRUE AS grp_key, GROUPING(w.flag = (true IS TRUE)) AS g, count(*) AS cnt FROM w LEFT JOIN dim d ON w.ord = d.ord GROUP BY (w.flag = true) IS TRUE",
            ] {
                let err = run_err(bad_group_match, &cat, d);
                assert!(
                    !err.is_empty(),
                    "expected grouping error for `{bad_group_match}` ({d:?})"
                );
            }

            // 2. DistinctOrderPlan & build_out_map collisions (single-table & joined).
            for bad_distinct in [
                "SELECT DISTINCT (amt + 1) * 2 AS v FROM w ORDER BY amt + 1 * 2",
                "SELECT DISTINCT (flag = true) IS NULL AS v FROM w ORDER BY flag = (true IS NULL)",
                "SELECT DISTINCT (amt BETWEEN 1 AND 5) = true AS v FROM w ORDER BY amt BETWEEN 1 AND (5 = true)",
                "SELECT DISTINCT (w.amt + 1) * 2 AS v FROM w JOIN dim d ON w.ord = d.ord ORDER BY w.amt + 1 * 2",
                "SELECT DISTINCT (w.flag = true) IS NULL AS v FROM w JOIN dim d ON w.ord = d.ord ORDER BY w.flag = (true IS NULL)",
            ] {
                let err = run_err(bad_distinct, &cat, d);
                assert!(
                    err.contains("for SELECT DISTINCT, ORDER BY expressions must appear in select list"),
                    "unexpected DISTINCT error for `{bad_distinct}` ({d:?}): {err}"
                );
            }

            let ok_dist_1 = run(
                "SELECT DISTINCT (amt + 1) * 2 AS v FROM w WHERE id <= 3 ORDER BY ((amt + 1) * 2) ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(ok_dist_1.len(), 3);
            assert_eq!(ok_dist_1[0]["v"], 202);
            assert_eq!(ok_dist_1[1]["v"], 402);

            let ok_dist_2 = run(
                "SELECT DISTINCT (flag = true) IS NULL AS v FROM w WHERE id <= 4 ORDER BY ((flag = true) IS NULL) ASC",
                &cat,
                d,
            );
            assert_eq!(ok_dist_2.len(), 2);

            let ok_dist_join = run(
                "SELECT DISTINCT (w.amt + 1) * 2 AS v FROM w JOIN dim d ON w.ord = d.ord ORDER BY ((w.amt + 1) * 2) ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(ok_dist_join.len(), 4);

            for ambig in [
                "SELECT (amt + 1) * 2 AS v, amt + 1 * 2 AS v FROM w ORDER BY v",
                "SELECT (flag = true) IS NULL AS v, flag = (true IS NULL) AS v FROM w ORDER BY v",
                "SELECT (w.amt + 1) * 2 AS v, w.amt + 1 * 2 AS v FROM w JOIN dim d ON w.ord = d.ord ORDER BY v",
                "SELECT (w.flag = true) IS NULL AS v, w.flag = (true IS NULL) AS v FROM w JOIN dim d ON w.ord = d.ord ORDER BY v",
            ] {
                let err = run_err(ambig, &cat, d);
                assert!(
                    err.contains("ambiguous"),
                    "expected ambiguity error for `{ambig}` ({d:?}), got: {err}"
                );
            }
        }

        // 3. window.rs WindowExtract & group_key_for_spec collisions via ClickHouse aliases AND equals(...) rewrite.
        let win_alias_extract = run(
            "SELECT id, flag = true AS p1, true IS NULL AS p2, \
             sum(id) OVER (PARTITION BY p1 IS NULL) AS w1, \
             sum(id) OVER (PARTITION BY flag = p2) AS w2 \
             FROM w WHERE id <= 4 ORDER BY id",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(win_alias_extract[0]["w1"], 6);
        assert_eq!(win_alias_extract[0]["w2"], 4);
        assert_eq!(win_alias_extract[1]["w1"], 6);
        assert_eq!(win_alias_extract[1]["w2"], 2);

        let win_alias_group = run(
            "SELECT id, flag = true AS p1, true IS NULL AS p2, \
             row_number() OVER (PARTITION BY p1 IS NULL ORDER BY id) AS r1, \
             rank() OVER (PARTITION BY flag = p2 ORDER BY id) AS r2 \
             FROM w WHERE id <= 4 ORDER BY id",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(win_alias_group[0]["r1"], 1);
        assert_eq!(win_alias_group[0]["r2"], 1);
        assert_eq!(win_alias_group[1]["r1"], 2);
        assert_eq!(win_alias_group[1]["r2"], 1);
        assert_eq!(win_alias_group[2]["r1"], 3);
        assert_eq!(win_alias_group[2]["r2"], 2);
        assert_eq!(win_alias_group[3]["r1"], 1);
        assert_eq!(win_alias_group[3]["r2"], 1);

        let win_extract = run(
            "SELECT id, \
             sum(id) OVER (PARTITION BY equals(flag, true) IS NULL) AS w1, \
             sum(id) OVER (PARTITION BY equals(flag, true IS NULL)) AS w2 \
             FROM w WHERE id <= 4 ORDER BY id",
            &cat,
            SqlDialect::ClickHouse,
        );
        // equals(flag, true) IS NULL: {1,2,3} -> sum=6, {4} -> sum=4
        // equals(flag, true IS NULL) (i.e. flag = false): {1,3} -> sum=4, {2} -> sum=2, {4} -> sum=4
        assert_eq!(win_extract[0]["w1"], 6);
        assert_eq!(win_extract[0]["w2"], 4);
        assert_eq!(win_extract[1]["w1"], 6);
        assert_eq!(win_extract[1]["w2"], 2);

        let win_group = run(
            "SELECT id, \
             row_number() OVER (PARTITION BY equals(flag, true) IS NULL ORDER BY id) AS r1, \
             rank() OVER (PARTITION BY equals(flag, true IS NULL) ORDER BY id) AS r2 \
             FROM w WHERE id <= 4 ORDER BY id",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(win_group[0]["r1"], 1);
        assert_eq!(win_group[0]["r2"], 1);
        assert_eq!(win_group[1]["r1"], 2);
        assert_eq!(win_group[1]["r2"], 1);
        assert_eq!(win_group[2]["r1"], 3);
        assert_eq!(win_group[2]["r2"], 2);
        assert_eq!(win_group[3]["r1"], 1);
        assert_eq!(win_group[3]["r2"], 1);

        let win_nested_dedup = run(
            "SELECT id, \
             sum(id) OVER (PARTITION BY (grp)) AS w1, \
             sum(id) OVER (PARTITION BY grp) AS w2 \
             FROM w WHERE id <= 4 ORDER BY id",
            &cat,
            SqlDialect::Postgres,
        );
        for row in &win_nested_dedup {
            assert_eq!(row["w1"], row["w2"]);
        }

        // 4. agg_map collision test via ClickHouse equals(...) rewrite & parenthesized FILTERs.
        let agg_coll = run(
            "SELECT \
             count(*) FILTER (WHERE equals(flag, true) IS NULL) AS c1, \
             count(*) FILTER (WHERE equals(flag, true IS NULL)) AS c2, \
             count(*) FILTER (WHERE (flag = true) IS NULL) AS c3, \
             count(*) FILTER (WHERE flag = (true IS NULL)) AS c4 \
             FROM w",
            &cat,
            SqlDialect::ClickHouse,
        );
        // flag IS NULL: id=4, 10 -> 2; flag = false: id=2, 7, 8 -> 3
        assert_eq!(agg_coll[0]["c1"], 2);
        assert_eq!(agg_coll[0]["c2"], 3);
        assert_eq!(agg_coll[0]["c3"], 2);
        assert_eq!(agg_coll[0]["c4"], 3);

        // 5. Span-offset independence across repeated expressions at different SQL positions.
        let span_indep = run(
            "SELECT (amt + 1) AS a1, count(*) AS cnt \
             FROM w WHERE id <= 6 \
             GROUP BY amt + 1 \
             HAVING (amt + 1) > 0 \
             ORDER BY amt + 1",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(span_indep.len(), 4);

        // 6. Ctx.subq structural Query key: no Display collision on equals(...) IS NULL or scalar vs IN.
        let subq_coll = run(
            "SELECT id, \
             (SELECT count() FROM w WHERE equals(flag, true) IS NULL) AS s1, \
             (SELECT count() FROM w WHERE equals(flag, true IS NULL)) AS s2 \
             FROM w WHERE id IN (SELECT id FROM w WHERE id = 1)",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(subq_coll.len(), 1);
        assert_eq!(subq_coll[0]["id"], 1);
        assert_eq!(subq_coll[0]["s1"], 2);
        assert_eq!(subq_coll[0]["s2"], 3);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn group_by_all_and_cast_canon_tests() {
        let (dir, cat) = make_win_catalog("gball_cast");
        let run = |sql: &str, c: &CatalogMap, d: SqlDialect| -> Vec<Value> {
            let q = crate::dialect::parse_query(sql, d).unwrap();
            execute_query_multi(&q, c, d, 2).unwrap()
        };
        let run_err = |sql: &str, c: &CatalogMap, d: SqlDialect| -> String {
            let q = crate::dialect::parse_query(sql, d).unwrap();
            execute_query_multi(&q, c, d, 2).unwrap_err()
        };

        // Bug 1: GROUP BY ALL integer constants in SELECT must NOT be interpreted as positional ordinals.
        // 1a. Constant integer as only grouping key
        let ch_const_only = run(
            "SELECT 2 AS c, count() AS cnt FROM w GROUP BY ALL",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_const_only.len(), 1);
        assert_eq!(ch_const_only[0]["c"], 2);
        assert_eq!(ch_const_only[0]["cnt"], 10);

        // 1b. Out-of-range positive and negative integer constants in SELECT with GROUP BY ALL
        let ch_const_99 = run(
            "SELECT 99 AS c, grp, count() AS cnt FROM w GROUP BY ALL ORDER BY grp ASC NULLS LAST",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_const_99.len(), 4);
        assert!(ch_const_99.iter().all(|r| r["c"] == 99));

        let ch_const_neg = run(
            "SELECT -1 AS c, grp, count() AS cnt FROM w GROUP BY ALL ORDER BY grp ASC NULLS LAST",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_const_neg.len(), 4);
        assert!(ch_const_neg.iter().all(|r| r["c"] == -1));

        let ch_const_parens = run(
            "SELECT (1) AS c, (-2) AS d, grp, count() AS cnt FROM w GROUP BY ALL ORDER BY grp ASC NULLS LAST",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_const_parens.len(), 4);
        assert!(ch_const_parens.iter().all(|r| r["c"] == 1 && r["d"] == -2));

        // 1c. GROUP BY ALL WITH ROLLUP with integer constant in SELECT:
        // `SELECT grp, 1 AS c, GROUPING(grp) AS g, count() AS cnt FROM w GROUP BY ALL WITH ROLLUP`
        // produces 4 detail rows (c=1, g=0) + 4 (grp, NULL) rows (c=NULL, g=0) + 1 grand total (NULL, NULL, g=1) = 9 rows,
        // matching explicit `GROUP BY grp, 1 WITH ROLLUP`? Wait: explicit `GROUP BY grp, 1` treats `1` as ordinal,
        // so compare against `GROUP BY grp, (1 + 0) WITH ROLLUP` or PG `ROLLUP(grp, (1))`!
        let ch_all_rollup_1 = run(
            "SELECT grp, 1 AS c, GROUPING(grp) AS g, count() AS cnt \
             FROM w GROUP BY ALL WITH ROLLUP \
             ORDER BY g ASC, c ASC NULLS LAST, grp ASC NULLS LAST",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_all_rollup_1.len(), 9);
        // 4 detail rows (c=1, g=0)
        assert_eq!(
            ch_all_rollup_1
                .iter()
                .filter(|r| r["c"] == 1 && r["g"] == 0)
                .count(),
            4
        );
        // 4 (grp, NULL) rollup rows (c=NULL, g=0)
        assert_eq!(
            ch_all_rollup_1
                .iter()
                .filter(|r| r["c"].is_null() && r["g"] == 0)
                .count(),
            4
        );
        // 1 grand total row (grp=NULL, c=NULL, g=1, cnt=10)
        let gt_1: Vec<_> = ch_all_rollup_1.iter().filter(|r| r["g"] == 1).collect();
        assert_eq!(gt_1.len(), 1);
        assert!(gt_1[0]["grp"].is_null());
        assert!(gt_1[0]["c"].is_null());
        assert_eq!(gt_1[0]["cnt"], 10);

        // `SELECT 2 AS c, grp, GROUPING(grp) AS g, count() AS cnt FROM w GROUP BY ALL WITH ROLLUP`:
        // 4 (2, grp, g=0) + 1 (2, NULL, g=1) + 1 (NULL, NULL, g=1) = 6 rows
        let ch_all_rollup_2 = run(
            "SELECT 2 AS c, grp, GROUPING(grp) AS g, count() AS cnt \
             FROM w GROUP BY ALL WITH ROLLUP \
             ORDER BY g ASC, c ASC NULLS LAST, grp ASC NULLS LAST",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_all_rollup_2.len(), 6);
        assert_eq!(
            ch_all_rollup_2
                .iter()
                .filter(|r| r["c"] == 2 && r["g"] == 0)
                .count(),
            4
        );
        assert_eq!(
            ch_all_rollup_2
                .iter()
                .filter(|r| r["c"] == 2 && r["g"] == 1 && r["grp"].is_null() && r["cnt"] == 10)
                .count(),
            1
        );
        assert_eq!(
            ch_all_rollup_2
                .iter()
                .filter(|r| r["c"].is_null() && r["g"] == 1 && r["grp"].is_null() && r["cnt"] == 10)
                .count(),
            1
        );

        // 1d. GROUP BY ALL WITH TOTALS and joined GROUP BY ALL with integer constant
        let ch_all_tot = run(
            "SELECT 1 AS c, count() AS cnt FROM w GROUP BY ALL WITH TOTALS",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_all_tot.len(), 2);
        assert_eq!(ch_all_tot[0]["c"], 1);
        assert_eq!(ch_all_tot[0]["cnt"], 10);
        assert!(ch_all_tot[1]["c"].is_null());
        assert_eq!(ch_all_tot[1]["cnt"], 10);

        let ch_join_all = run(
            "SELECT d.region_name, 2 AS c, count() AS cnt \
             FROM w LEFT JOIN dim d ON w.ord = d.ord \
             GROUP BY ALL ORDER BY d.region_name ASC NULLS LAST",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_join_all.len(), 4);
        assert!(ch_join_all.iter().all(|r| r["c"] == 2));

        // Explicit positional GROUP BY ordinals still work / reject invalid positions
        let ord_ok = run(
            "SELECT grp, count() AS cnt FROM w GROUP BY 1 ORDER BY grp ASC NULLS LAST",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(ord_ok.len(), 4);
        assert!(run_err(
            "SELECT grp, count() AS cnt FROM w GROUP BY 99",
            &cat,
            SqlDialect::Postgres,
        )
        .contains("GROUP BY position 99"));
        assert!(run_err(
            "SELECT grp, count() AS cnt FROM w GROUP BY -1",
            &cat,
            SqlDialect::Postgres,
        )
        .contains("GROUP BY position -1"));

        // Bug 2: CanonicalExpr CastKind & DataType alias normalization across Postgres and ClickHouse
        for d in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            let c1 = run(
                "SELECT CAST(amt AS int) AS v, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY amt::int ORDER BY v ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(c1.len(), 5);

            let c2 = run(
                "SELECT CAST(amt AS int) AS v, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY CAST(amt AS integer) ORDER BY v ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(c2, c1);

            let c3 = run(
                "SELECT CAST(amt AS int4) AS v, GROUPING(amt::int32) AS g, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY ROLLUP(CAST(amt AS integer)) \
                 ORDER BY g ASC, v ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(c3.len(), 6);
            assert_eq!(c3.last().unwrap()["g"], 1);

            let c_f8 = run(
                "SELECT amt::float8 AS v, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY CAST(amt AS double precision) ORDER BY v ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(c_f8.len(), 5);

            let c_f4 = run(
                "SELECT CAST(amt AS real) AS v, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY amt::float4 ORDER BY v ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(c_f4.len(), 5);

            let c_bool = run(
                "SELECT CAST(flag AS bool) AS v, count(*) AS cnt \
                 FROM w GROUP BY flag::boolean ORDER BY v ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(c_bool.len(), 3);

            let c_vc = run(
                "SELECT CAST(grp AS varchar) AS v, count(*) AS cnt \
                 FROM w GROUP BY grp::character varying ORDER BY v ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(c_vc.len(), 4);

            // 5 Challenger r4 DataType alias / cast-eval fixes:
            // 1) DEC evaluation & equivalence with NUMERIC / DECIMAL
            let c_dec = run(
                "SELECT CAST(amt AS dec) AS v, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY amt::numeric ORDER BY v ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(c_dec.len(), 5);
            let c_dec_gb = run(
                "SELECT CAST(amt AS decimal) AS v, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY CAST(amt AS dec) ORDER BY v ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(c_dec_gb, c_dec);

            // 2) CHAR / CHARACTER vs CHAR(1), keeping CHAR(2) and BPCHAR/TEXT/VARCHAR distinct
            let c_char1 = run(
                "SELECT CAST(grp AS char) AS v, count(*) AS cnt \
                 FROM w GROUP BY CAST(grp AS char(1)) ORDER BY v ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(c_char1.len(), 4);
            let c_character = run(
                "SELECT CAST(grp AS character) AS v, count(*) AS cnt \
                 FROM w GROUP BY grp::char(1) ORDER BY v ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(c_character, c_char1);

            // 3) TIMESTAMPTZ[(p)] vs TIMESTAMP[(p)] WITH TIME ZONE
            let c_tstz = run(
                "SELECT CAST(ts AS timestamptz) AS v, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY CAST(ts AS timestamp with time zone) \
                 ORDER BY v ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(c_tstz.len(), 6);
            let c_tstz6 = run(
                "SELECT CAST(ts AS timestamptz(6)) AS v, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY CAST(ts AS timestamp(6) with time zone) \
                 ORDER BY v ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(c_tstz6, c_tstz);

            // 4) FLOAT(24) vs REAL/FLOAT4 and FLOAT(53) vs DOUBLE PRECISION/FLOAT8
            let c_f24 = run(
                "SELECT CAST(amt AS float(24)) AS v, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY amt::real ORDER BY v ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(c_f24, c_f4);
            let c_f53 = run(
                "SELECT CAST(amt AS float(53)) AS v, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY CAST(amt AS double precision) ORDER BY v ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(c_f53, c_f8);

            // Runtime width check: float(24) must actually cast to Float32 (24-bit precision, matching real/float4)
            let f24_val = run(
                "SELECT CAST(16777217.0 AS float(24)) AS f24, CAST(16777217.0 AS real) AS f4, \
                 CAST(16777217.0 AS float(53)) AS f53, CAST(16777217.0 AS float8) AS f8 \
                 FROM w WHERE id = 1",
                &cat,
                d,
            );
            assert_eq!(f24_val[0]["f24"], f24_val[0]["f4"]);
            assert_eq!(f24_val[0]["f53"], f24_val[0]["f8"]);
            assert_eq!(f24_val[0]["f24"], 16777216.0);
            assert_eq!(f24_val[0]["f53"], 16777217.0);

            // 5) NUMERIC(p) / DECIMAL(p) / DEC(p) vs NUMERIC(p, 0)
            let c_num10 = run(
                "SELECT CAST(amt AS numeric(10)) AS v, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY amt::numeric(10, 0) ORDER BY v ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(c_num10.len(), 5);
            let c_dec10 = run(
                "SELECT CAST(amt AS decimal(10)) AS v, GROUPING(amt::dec(10)) AS g, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY ROLLUP(CAST(amt AS numeric(10, 0))) \
                 ORDER BY g ASC, v ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(c_dec10.len(), 6);
            assert_eq!(c_dec10.last().unwrap()["g"], 1);

            // Distinct CastKind / distinct types / distinct StrKind / distinct modifiers must NOT collide
            for bad in [
                "SELECT TRY_CAST(amt AS int) AS v, count(*) AS cnt FROM w GROUP BY CAST(amt AS int)",
                "SELECT CAST(amt AS int) AS v, count(*) AS cnt FROM w GROUP BY CAST(amt AS bigint)",
                "SELECT CAST(amt AS float4) AS v, count(*) AS cnt FROM w GROUP BY CAST(amt AS float8)",
                "SELECT CAST(amt AS float(24)) AS v, count(*) AS cnt FROM w GROUP BY CAST(amt AS float8)",
                "SELECT CAST(amt AS float(53)) AS v, count(*) AS cnt FROM w GROUP BY CAST(amt AS float4)",
                "SELECT CAST(amt AS numeric(10)) AS v, count(*) AS cnt FROM w GROUP BY CAST(amt AS numeric(10, 2))",
                "SELECT CAST(amt AS numeric) AS v, count(*) AS cnt FROM w GROUP BY CAST(amt AS numeric(10))",
                "SELECT CAST(grp AS text) AS v, count(*) AS cnt FROM w GROUP BY CAST(grp AS varchar)",
                "SELECT CAST(grp AS char) AS v, count(*) AS cnt FROM w GROUP BY CAST(grp AS char(2))",
                "SELECT CAST(grp AS char) AS v, count(*) AS cnt FROM w GROUP BY CAST(grp AS bpchar)",
                "SELECT CAST(grp AS char) AS v, count(*) AS cnt FROM w GROUP BY CAST(grp AS text)",
                "SELECT CAST(ts AS timestamp) AS v, count(*) AS cnt FROM w GROUP BY CAST(ts AS timestamptz)",
                "SELECT CAST(ts AS timestamp(6)) AS v, count(*) AS cnt FROM w GROUP BY CAST(ts AS timestamp(6) with time zone)",
                "SELECT CAST(amt AS float(0)) AS v FROM w WHERE id = 1",
                "SELECT CAST(amt AS float(54)) AS v FROM w WHERE id = 1",
                "SELECT CAST(amt AS float(24, 2)) AS v FROM w WHERE id = 1",
            ] {
                assert!(
                    !run_err(bad, &cat, d).is_empty(),
                    "expected error for distinct/invalid cast `{bad}` ({d:?})"
                );
            }
        }

        // Dialect-specific Int8: Postgres int8 == bigint (64-bit), ClickHouse Int8 == TinyInt (8-bit != bigint)
        let pg_int8 = run(
            "SELECT CAST(amt AS bigint) AS v, count(*) AS cnt \
             FROM w WHERE id <= 6 GROUP BY amt::int8 ORDER BY v ASC NULLS LAST",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(pg_int8.len(), 5);
        assert!(
            !run_err(
                "SELECT CAST(amt AS int8) AS v, count() AS cnt FROM w GROUP BY CAST(amt AS bigint)",
                &cat,
                SqlDialect::ClickHouse,
            )
            .is_empty(),
            "ClickHouse 8-bit Int8 must stay distinct from BigInt"
        );

        // Challenger r5 primary bug: parse_str_cast_ast must unwrap Nullable(...) and LowCardinality(...)
        let ch_wrap_str = run(
            "SELECT CAST('alpha' AS Nullable(char)) AS nc, \
             CAST('' AS LowCardinality(char(1))) AS lcc1, \
             CAST('alpha' AS Nullable(varchar(2))) AS nvc2, \
             CAST('alpha' AS LowCardinality(Nullable(char(1)))) AS lncc1, \
             CAST('alpha' AS Nullable(bpchar(2))) AS nbp2, \
             CAST('a  '::char(3) AS Nullable(text)) AS nt, \
             CAST('alpha', 'Nullable(char)') AS fn_nc, \
             CAST('', 'LowCardinality(char(1))') AS fn_lcc1, \
             CAST('alpha', 'Nullable(varchar(2))') AS fn_nvc2 \
             FROM w WHERE id = 1",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_wrap_str[0]["nc"], "a");
        assert_eq!(ch_wrap_str[0]["lcc1"], " ");
        assert_eq!(ch_wrap_str[0]["nvc2"], "al");
        assert_eq!(ch_wrap_str[0]["lncc1"], "a");
        assert_eq!(ch_wrap_str[0]["nbp2"], "al");
        assert_eq!(ch_wrap_str[0]["nt"], "a");
        assert_eq!(ch_wrap_str[0]["nc"], ch_wrap_str[0]["fn_nc"]);
        assert_eq!(ch_wrap_str[0]["lcc1"], ch_wrap_str[0]["fn_lcc1"]);
        assert_eq!(ch_wrap_str[0]["nvc2"], ch_wrap_str[0]["fn_nvc2"]);

        // Grouping by wrapped string width cast must truncate & match SELECT wrapper alias
        let ch_lc_grp = run(
            "SELECT CAST('alpha' || grp AS LowCardinality(char)) AS v, count() AS cnt \
             FROM w GROUP BY CAST('alpha' || grp AS LowCardinality(char(1))) \
             ORDER BY v ASC NULLS LAST",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_lc_grp.len(), 2);
        assert_eq!(ch_lc_grp[0]["v"], "a");
        assert_eq!(ch_lc_grp[0]["cnt"], 8);
        assert!(ch_lc_grp[1]["v"].is_null());
        assert_eq!(ch_lc_grp[1]["cnt"], 2);

        let ch_nvc_grp = run(
            "SELECT CAST('alpha' || grp AS Nullable(varchar(2))) AS v, count() AS cnt \
             FROM w GROUP BY CAST('alpha' || grp AS Nullable(varchar(2))) \
             ORDER BY v ASC NULLS LAST",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_nvc_grp.len(), 2);
        assert_eq!(ch_nvc_grp[0]["v"], "al");
        assert_eq!(ch_nvc_grp[0]["cnt"], 8);

        // Optional Challenger r5 notes: bpchar(1) == char(1) (while bare bpchar != char(1)),
        // quoted `"char"` != `char`, and quoted `"int4"` == `int` (while `"INT4"` != `int`).
        for d in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            let bp1 = run(
                "SELECT CAST(grp AS char(1)) AS v, count(*) AS cnt \
                 FROM w GROUP BY CAST(grp AS bpchar(1)) ORDER BY v ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(bp1.len(), 4);
            let bp1_val = run(
                "SELECT CAST('alpha' AS bpchar(1)) AS a, CAST('' AS bpchar(1)) AS b FROM w WHERE id = 1",
                &cat,
                d,
            );
            assert_eq!(bp1_val[0]["a"], "a");
            assert_eq!(bp1_val[0]["b"], " ");

            assert!(
                !run_err(
                    "SELECT CAST(grp AS \"char\") AS v, count(*) AS cnt FROM w GROUP BY CAST(grp AS char)",
                    &cat,
                    d,
                )
                .is_empty(),
                "quoted \"char\" must NOT collide with char/bpchar ({d:?})"
            );
            assert!(
                !run_err(
                    "SELECT CAST(amt AS \"INT4\") AS v, count(*) AS cnt FROM w GROUP BY CAST(amt AS int)",
                    &cat,
                    d,
                )
                .is_empty(),
                "quoted uppercase \"INT4\" must NOT collide with int ({d:?})"
            );
            let q_int4 = run(
                "SELECT CAST(amt AS \"int4\") AS v, count(*) AS cnt \
                 FROM w WHERE id <= 6 GROUP BY CAST(amt AS int) ORDER BY v ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(q_int4.len(), 5);

            // M2.3 Iteration 7: full symmetry between CanonicalExpr & expr::eval for all 13
            // is_pg_quoted_typname entries (direct SELECT, GROUP BY, symmetric SELECT/GROUP BY,
            // string width truncation/trimming, percentile_cont, and strict negative rejections).
            let direct_quoted = run(
                "SELECT \
                 CAST(flag AS \"bool\") AS b, \
                 CAST(amt AS \"int2\") AS i2, \
                 CAST(amt AS \"int4\") AS i4, \
                 CAST(amt AS \"int8\") AS i8, \
                 CAST(amt AS \"float4\") AS f4, \
                 CAST(amt AS \"float8\") AS f8, \
                 CAST(amt AS \"numeric\") AS num, \
                 CAST(amt AS \"numeric\"(10)) AS num10, \
                 CAST(amt AS \"numeric\"(10, 2)) AS num10_2, \
                 CAST('2024-01-15' AS \"date\") AS dt, \
                 CAST('a  '::char(3) AS \"text\") AS txt, \
                 CAST('a  '::char(3) AS \"varchar\") AS vc, \
                 CAST('alpha' AS \"varchar\"(2)) AS vc2, \
                 CAST(grp AS \"bpchar\") AS bp, \
                 CAST('' AS \"bpchar\"(2)) AS bp2, \
                 CAST(ts AS \"timestamp\") AS tsn, \
                 CAST(ts AS \"timestamp\"(6)) AS tsn6, \
                 CAST(ts AS \"timestamptz\") AS tstz, \
                 CAST(ts AS \"timestamptz\"(6)) AS tstz6 \
                 FROM w WHERE id = 1",
                &cat,
                d,
            );
            assert_eq!(direct_quoted.len(), 1);
            assert_eq!(direct_quoted[0]["txt"], "a");
            assert_eq!(direct_quoted[0]["vc"], "a");
            assert_eq!(direct_quoted[0]["vc2"], "al");
            assert_eq!(direct_quoted[0]["bp2"], "  ");
            assert_eq!(direct_quoted[0]["dt"], "2024-01-15");

            // Direct GROUP BY with quoted PG catalog type names
            for (gb_sql, expected_len) in [
                (
                    "SELECT CAST(flag AS \"bool\") AS v, count(*) AS cnt FROM w GROUP BY CAST(flag AS \"bool\")",
                    3usize,
                ),
                (
                    "SELECT CAST(amt AS \"int2\") AS v, count(*) AS cnt FROM w WHERE id <= 6 GROUP BY CAST(amt AS \"int2\")",
                    5,
                ),
                (
                    "SELECT CAST(amt AS \"int4\") AS v, count(*) AS cnt FROM w WHERE id <= 6 GROUP BY CAST(amt AS \"int4\")",
                    5,
                ),
                (
                    "SELECT CAST(id AS \"int8\") AS v, count(*) AS cnt FROM w WHERE id <= 6 GROUP BY CAST(id AS \"int8\")",
                    6,
                ),
                (
                    "SELECT CAST(amt AS \"float4\") AS v, count(*) AS cnt FROM w WHERE id <= 6 GROUP BY CAST(amt AS \"float4\")",
                    5,
                ),
                (
                    "SELECT CAST(amt AS \"float8\") AS v, count(*) AS cnt FROM w WHERE id <= 6 GROUP BY CAST(amt AS \"float8\")",
                    5,
                ),
                (
                    "SELECT CAST(amt AS \"numeric\") AS v, count(*) AS cnt FROM w WHERE id <= 6 GROUP BY CAST(amt AS \"numeric\")",
                    5,
                ),
                (
                    "SELECT CAST(amt AS \"numeric\"(10, 2)) AS v, count(*) AS cnt FROM w WHERE id <= 6 GROUP BY CAST(amt AS \"numeric\"(10, 2))",
                    5,
                ),
                (
                    "SELECT CAST(ts AS \"date\") AS v, count(*) AS cnt FROM w WHERE id <= 6 GROUP BY CAST(ts AS \"date\")",
                    6,
                ),
                (
                    "SELECT CAST(grp AS \"text\") AS v, count(*) AS cnt FROM w GROUP BY CAST(grp AS \"text\")",
                    4,
                ),
                (
                    "SELECT CAST(grp AS \"varchar\") AS v, count(*) AS cnt FROM w GROUP BY CAST(grp AS \"varchar\")",
                    4,
                ),
                (
                    "SELECT CAST('alpha' || grp AS \"varchar\"(2)) AS v, count(*) AS cnt FROM w GROUP BY CAST('alpha' || grp AS \"varchar\"(2))",
                    2,
                ),
                (
                    "SELECT CAST(grp AS \"bpchar\") AS v, count(*) AS cnt FROM w GROUP BY CAST(grp AS \"bpchar\")",
                    4,
                ),
                (
                    "SELECT CAST(ts AS \"timestamp\") AS v, count(*) AS cnt FROM w WHERE id <= 6 GROUP BY CAST(ts AS \"timestamp\")",
                    6,
                ),
                (
                    "SELECT CAST(ts AS \"timestamptz\") AS v, count(*) AS cnt FROM w WHERE id <= 6 GROUP BY CAST(ts AS \"timestamptz\")",
                    6,
                ),
            ] {
                let rows = run(gb_sql, &cat, d);
                assert_eq!(rows.len(), expected_len, "failed direct quoted GROUP BY `{gb_sql}` ({d:?})");
            }

            // Symmetric SELECT/GROUP BY across unquoted <-> quoted PG catalog names
            for (sym_sql, expected_len) in [
                (
                    "SELECT CAST(amt AS int) AS v, count(*) AS cnt FROM w WHERE id <= 6 GROUP BY CAST(amt AS \"int4\")",
                    5usize,
                ),
                (
                    "SELECT CAST(flag AS boolean) AS v, count(*) AS cnt FROM w GROUP BY CAST(flag AS \"bool\")",
                    3,
                ),
                (
                    "SELECT CAST(amt AS smallint) AS v, count(*) AS cnt FROM w WHERE id <= 6 GROUP BY CAST(amt AS \"int2\")",
                    5,
                ),
                (
                    "SELECT CAST(amt AS real) AS v, count(*) AS cnt FROM w WHERE id <= 6 GROUP BY CAST(amt AS \"float4\")",
                    5,
                ),
                (
                    "SELECT CAST(amt AS double precision) AS v, count(*) AS cnt FROM w WHERE id <= 6 GROUP BY CAST(amt AS \"float8\")",
                    5,
                ),
                (
                    "SELECT CAST(amt AS decimal(10, 2)) AS v, count(*) AS cnt FROM w WHERE id <= 6 GROUP BY CAST(amt AS \"numeric\"(10, 2))",
                    5,
                ),
                (
                    "SELECT CAST(amt AS \"numeric\"(10)) AS v, count(*) AS cnt FROM w WHERE id <= 6 GROUP BY CAST(amt AS numeric(10, 0))",
                    5,
                ),
                (
                    "SELECT CAST(grp AS \"bpchar\") AS v, count(*) AS cnt FROM w GROUP BY CAST(grp AS bpchar)",
                    4,
                ),
                (
                    "SELECT CAST(grp AS bpchar) AS v, count(*) AS cnt FROM w GROUP BY CAST(grp AS \"bpchar\")",
                    4,
                ),
                (
                    "SELECT CAST(grp AS \"varchar\"(2)) AS v, count(*) AS cnt FROM w GROUP BY CAST(grp AS varchar(2)) ORDER BY v ASC NULLS LAST",
                    4,
                ),
                (
                    "SELECT CAST(grp AS varchar(2)) AS v, count(*) AS cnt FROM w GROUP BY CAST(grp AS \"varchar\"(2)) ORDER BY v ASC NULLS LAST",
                    4,
                ),
                (
                    "SELECT CAST(grp AS \"text\") AS v, count(*) AS cnt FROM w GROUP BY CAST(grp AS text)",
                    4,
                ),
                (
                    "SELECT CAST(ts AS \"timestamptz\"(6)) AS v, count(*) AS cnt FROM w WHERE id <= 6 GROUP BY CAST(ts AS timestamp(6) with time zone)",
                    6,
                ),
                (
                    "SELECT CAST(ts AS timestamp(6) without time zone) AS v, count(*) AS cnt FROM w WHERE id <= 6 GROUP BY CAST(ts AS \"timestamp\"(6))",
                    6,
                ),
            ] {
                let rows = run(sym_sql, &cat, d);
                assert_eq!(rows.len(), expected_len, "failed symmetric quoted GROUP BY `{sym_sql}` ({d:?})");
            }

            // Truncation parity for "varchar"(2) in GROUP BY
            let q_vc2 = run(
                "SELECT CAST('alpha' || grp AS varchar(2)) AS v, count(*) AS cnt \
                 FROM w GROUP BY CAST('alpha' || grp AS \"varchar\"(2)) ORDER BY v ASC NULLS LAST",
                &cat,
                d,
            );
            assert_eq!(q_vc2.len(), 2);
            assert_eq!(q_vc2[0]["v"], "al");
            assert_eq!(q_vc2[0]["cnt"], 8);

            // percentile_cont with quoted PG catalog type casts
            let q_pct = run(
                "SELECT percentile_cont(0.5::\"float8\") WITHIN GROUP (ORDER BY id) AS p1, \
                 percentile_cont(0.5::\"numeric\"(10, 2)) WITHIN GROUP (ORDER BY id) AS p2, \
                 percentile_cont(NULL::\"int4\") WITHIN GROUP (ORDER BY id) AS p3 \
                 FROM w",
                &cat,
                d,
            );
            assert_eq!(q_pct[0]["p1"], 5.5);
            assert_eq!(q_pct[0]["p2"], 5.5);
            assert!(q_pct[0]["p3"].is_null());

            // Negative assertions: quoted "char", uppercase "INT4"/"VARCHAR"/"BPCHAR", and SQL keywords must error cleanly
            for bad_q in [
                "SELECT CAST(grp AS \"char\") AS v FROM w WHERE id = 1",
                "SELECT CAST(amt AS \"INT4\") AS v FROM w WHERE id = 1",
                "SELECT CAST(grp AS \"VARCHAR\"(2)) AS v FROM w WHERE id = 1",
                "SELECT CAST(grp AS \"BPCHAR\") AS v FROM w WHERE id = 1",
                "SELECT CAST(amt AS \"int\") AS v FROM w WHERE id = 1",
                "SELECT CAST(grp AS \"character\") AS v FROM w WHERE id = 1",
                "SELECT CAST(grp AS \"character varying\"(2)) AS v FROM w WHERE id = 1",
                "SELECT CAST(amt AS \"INT4\") AS v, count(*) AS cnt FROM w GROUP BY CAST(amt AS \"INT4\")",
                "SELECT CAST(grp AS \"varchar\"(0)) AS v FROM w WHERE id = 1",
                "SELECT CAST(grp AS \"bpchar\"(0)) AS v FROM w WHERE id = 1",
                "SELECT percentile_cont(0.5::\"INT4\") WITHIN GROUP (ORDER BY id) FROM w",
            ] {
                assert!(
                    !run_err(bad_q, &cat, d).is_empty(),
                    "expected error for disallowed quoted type `{bad_q}` ({d:?})"
                );
            }
        }

        // ClickHouse Nullable/LowCardinality + 2-arg CAST with quoted PG catalog types
        let ch_q_wrap = run(
            "SELECT CAST('alpha' AS Nullable(\"varchar\"(2))) AS nvc2, \
             CAST(1.6 AS LowCardinality(\"int4\")) AS lci4, \
             CAST('alpha', '\"varchar\"(2)') AS fn_vc2, \
             CAST(1.6, '\"int4\"') AS fn_i4 \
             FROM w WHERE id = 1",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_q_wrap[0]["nvc2"], "al");
        assert_eq!(ch_q_wrap[0]["fn_vc2"], "al");
        assert_eq!(ch_q_wrap[0]["lci4"], 1);
        assert_eq!(ch_q_wrap[0]["fn_i4"], 1);
        assert!(
            !run_err(
                "SELECT CAST(amt AS Nullable(\"INT4\")) AS v FROM w WHERE id = 1",
                &cat,
                SqlDialect::ClickHouse,
            )
            .is_empty(),
            "Nullable(\"INT4\") must reject uppercase quoted typname"
        );
        assert!(
            !run_err(
                "SELECT CAST(amt, 'Nullable(\"INT4\")') AS v FROM w WHERE id = 1",
                &cat,
                SqlDialect::ClickHouse,
            )
            .is_empty(),
            "2-arg Nullable(\"INT4\") must reject uppercase quoted typname"
        );

        // M2.3 Iteration 8: 2-arg ClickHouse CAST parity for parameterized non-string types,
        // continued string width rejections, and unclosed wrapper rejection.
        let ch_2arg_parity = run(
            "SELECT \
             CAST(amt AS \"numeric\"(10, 2)) AS a_qnum, \
             CAST(amt, '\"numeric\"(10, 2)') AS b_qnum, \
             CAST(amt AS Nullable(\"numeric\"(10, 2))) AS a_nqnum, \
             CAST(amt, 'Nullable(\"numeric\"(10, 2))') AS b_nqnum, \
             CAST(amt AS LowCardinality(\"numeric\"(10, 2))) AS a_lcqnum, \
             CAST(amt, 'LowCardinality(\"numeric\"(10, 2))') AS b_lcqnum, \
             CAST(amt AS numeric(10, 2)) AS a_num, \
             CAST(amt, 'numeric(10, 2)') AS b_num, \
             CAST(amt AS Decimal(10, 2)) AS a_dec, \
             CAST(amt, 'Decimal(10, 2)') AS b_dec, \
             CAST(ts AS DateTime64(3, 'UTC')) AS a_dt64, \
             CAST(ts, 'DateTime64(3, ''UTC'')') AS b_dt64, \
             CAST(amt AS \"numeric\"(0)) AS a_qnum0, \
             CAST(amt, '\"numeric\"(0)') AS b_qnum0 \
             FROM w WHERE id = 1",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(ch_2arg_parity.len(), 1);
        assert_eq!(ch_2arg_parity[0]["a_qnum"], ch_2arg_parity[0]["b_qnum"]);
        assert_eq!(ch_2arg_parity[0]["a_nqnum"], ch_2arg_parity[0]["b_nqnum"]);
        assert_eq!(ch_2arg_parity[0]["a_lcqnum"], ch_2arg_parity[0]["b_lcqnum"]);
        assert_eq!(ch_2arg_parity[0]["a_num"], ch_2arg_parity[0]["b_num"]);
        assert_eq!(ch_2arg_parity[0]["a_dec"], ch_2arg_parity[0]["b_dec"]);
        assert_eq!(ch_2arg_parity[0]["a_dt64"], ch_2arg_parity[0]["b_dt64"]);
        assert_eq!(ch_2arg_parity[0]["a_qnum0"], ch_2arg_parity[0]["b_qnum0"]);

        for bad_2arg in [
            "SELECT CAST(grp, '\"varchar\"(0)') AS v FROM w WHERE id = 1",
            "SELECT CAST(grp, '\"bpchar\"(0)') AS v FROM w WHERE id = 1",
            "SELECT CAST(grp, 'Nullable(\"varchar\"(0))') AS v FROM w WHERE id = 1",
            "SELECT CAST(amt, 'Nullable(\"int4\"') AS v FROM w WHERE id = 1",
            "SELECT CAST(amt, 'Nullable(\"numeric\"(10, 2)') AS v FROM w WHERE id = 1",
            "SELECT CAST(amt, 'LowCardinality(\"int4\"') AS v FROM w WHERE id = 1",
            "SELECT CAST(grp, 'Nullable(varchar(2)') AS v FROM w WHERE id = 1",
        ] {
            assert!(
                !run_err(bad_2arg, &cat, SqlDialect::ClickHouse).is_empty(),
                "expected error for `{bad_2arg}`"
            );
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn m3_budget_streaming_topk_early_limit_and_max_result_rows() {
        let (dir, cat) = make_win_catalog("m3_budget_topk");
        let exec_with_mem = |sql: &str, d: SqlDialect, mem: Option<usize>| {
            let q = parse_query(sql, d).unwrap_or_else(|e| panic!("parse `{sql}`: {e}"));
            execute_query_multi_with_stats(&q, &cat, d, 2, mem)
        };

        // 1. LIMIT 0: 0 granules scanned in both explain and execution.
        let q0 = parse_query(
            "SELECT id, v + 1 AS vp FROM big LIMIT 0",
            SqlDialect::ClickHouse,
        )
        .unwrap();
        let ex0 = explain_query_multi(&q0, &cat, SqlDialect::ClickHouse).unwrap();
        assert_eq!(ex0.granules_scanned, 0);
        assert_eq!(ex0.granules_pruned, ex0.granules_total);
        let (rows0, st0) =
            execute_query_multi_with_stats(&q0, &cat, SqlDialect::ClickHouse, 2, Some(64 * 1024))
                .unwrap();
        assert!(rows0.is_empty());
        assert_eq!(st0.granules_scanned, 0);
        assert_eq!(st0.rows_scanned, 0);

        // 2. Early-stop LIMIT (unordered) scans fewer than total granules (3).
        let (rows_early, st_early) = exec_with_mem(
            "SELECT id, v + 1 AS vp FROM big LIMIT 5",
            SqlDialect::ClickHouse,
            Some(64 * 1024 * 1024),
        )
        .unwrap();
        assert_eq!(rows_early.len(), 5);
        assert!(
            st_early.granules_scanned < st_early.granules_total,
            "expected early stop (< {}), got {}",
            st_early.granules_total,
            st_early.granules_scanned
        );
        assert_eq!(
            st_early.granules_scanned + st_early.granules_pruned,
            st_early.granules_total
        );

        // 3. OFFSET > total_rows returns empty cleanly.
        let (rows_off, _) = exec_with_mem(
            "SELECT id, v + 1 AS vp FROM big LIMIT 5 OFFSET 50000",
            SqlDialect::ClickHouse,
            Some(64 * 1024 * 1024),
        )
        .unwrap();
        assert!(rows_off.is_empty());

        // 4. Streaming Top-K matches full sort + slice and tracks peak_memory_bytes.
        let (topk_rows, topk_st) = exec_with_mem(
            "SELECT id, v + 1 AS vp FROM big ORDER BY v DESC LIMIT 5 OFFSET 2",
            SqlDialect::ClickHouse,
            Some(8 * 1024 * 1024),
        )
        .unwrap();
        assert_eq!(topk_rows.len(), 5);
        assert!(topk_st.peak_memory_bytes > 0);
        // `big` has `bn = GRANULE_ROWS * 2 + 37` rows where `v = id + 1`.
        let bn = (crate::format_v2::GRANULE_ROWS * 2 + 37) as i64;
        assert_eq!(topk_rows[0]["id"], bn - 3);
        assert_eq!(topk_rows[4]["id"], bn - 7);

        // 5. NaN / -0.0 / NULL Top-K parity, DISTINCT + LIMIT, WITH TOTALS / ROLLUP, LIMIT BY.
        let topk_w = run(
            "SELECT id, val FROM w ORDER BY val DESC NULLS LAST, id ASC LIMIT 5",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(topk_w.len(), 5);
        let distinct_k = run(
            "SELECT DISTINCT k FROM big ORDER BY k LIMIT 3",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(distinct_k.len(), 3);
        let totals = run(
            "SELECT k, count(*) AS cnt FROM big GROUP BY k WITH TOTALS ORDER BY k LIMIT 3",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(totals.len(), 4); // 3 groups + 1 totals row
        let rollup = run(
            "SELECT k, count(*) AS cnt FROM big GROUP BY ROLLUP(k) ORDER BY k NULLS LAST LIMIT 3",
            &cat,
            SqlDialect::Postgres,
        );
        assert_eq!(rollup.len(), 3);
        let limit_by = run(
            "SELECT id, k, v FROM big ORDER BY k ASC, id DESC LIMIT 2 BY k",
            &cat,
            SqlDialect::ClickHouse,
        );
        assert_eq!(limit_by.len(), 10); // 5 distinct k values * 2

        // 6. MAX_RESULT_ROWS rejected on unbounded >10k top-level query, allowed in CTE with LIMIT 50.
        let err_max = exec_with_mem(
            "SELECT id, v + 1 AS vp FROM big",
            SqlDialect::ClickHouse,
            Some(64 * 1024 * 1024),
        )
        .unwrap_err();
        assert!(
            err_max.contains("10000") || err_max.contains("LIMIT"),
            "unexpected MAX_RESULT_ROWS error: {err_max}"
        );

        let (cte_rows, _) = exec_with_mem(
            "WITH c AS (SELECT id, v + 1 AS vp FROM big) SELECT id, vp FROM c ORDER BY id DESC LIMIT 50",
            SqlDialect::ClickHouse,
            Some(64 * 1024 * 1024),
        )
        .unwrap();
        assert_eq!(cte_rows.len(), 50);
        assert_eq!(cte_rows[0]["id"], bn - 1);

        // 7. Memory budget exceedance returns actionable error naming lamina.generic_max_memory_mb.
        let err_gb = exec_with_mem(
            "SELECT id, count(*) AS cnt FROM big GROUP BY id",
            SqlDialect::ClickHouse,
            Some(256 * 1024), // 256 KiB < 16k distinct group states
        )
        .unwrap_err();
        assert!(
            err_gb.contains("lamina.generic_max_memory_mb") && err_gb.contains("memory budget"),
            "unexpected budget error for GROUP BY: {err_gb}"
        );

        let err_win = exec_with_mem(
            "SELECT id, row_number() OVER (ORDER BY v DESC) AS rn FROM big LIMIT 5",
            SqlDialect::ClickHouse,
            Some(64 * 1024), // 64 KiB < 16k-row window buffer
        )
        .unwrap_err();
        assert!(
            err_win.contains("lamina.generic_max_memory_mb"),
            "unexpected budget error for WINDOW: {err_win}"
        );

        let err_join = exec_with_mem(
            "SELECT b.id, d.region_name FROM big AS b JOIN dim AS d ON b.k = d.ord LIMIT 5",
            SqlDialect::ClickHouse,
            Some(64 * 1024), // 64 KiB < scanned join build/probe batch
        )
        .unwrap_err();
        assert!(
            err_join.contains("lamina.generic_max_memory_mb"),
            "unexpected budget error for JOIN: {err_join}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn postgres_dialect_alias_gates_i64_overflow_and_window_sum_overflow() {
        let (dir, cat) = make_win_catalog("pg_alias_ov");
        let run = |sql: &str, c: &CatalogMap, d: SqlDialect| -> Vec<Value> {
            let q = crate::dialect::parse_query(sql, d).unwrap();
            execute_query_multi(&q, c, d, 1).unwrap()
        };
        let run_err = |sql: &str, c: &CatalogMap, d: SqlDialect| -> String {
            let q = crate::dialect::parse_query(sql, d).unwrap();
            execute_query_multi(&q, c, d, 1).unwrap_err()
        };

        // 1. Postgres rejects SELECT aliases in WHERE and HAVING (single-table & joined),
        //    while allowing ORDER BY alias & GROUP BY alias; ClickHouse allows WHERE/HAVING aliases.
        for bad_pg in [
            "SELECT id + 1 AS x FROM w WHERE x > 2",
            "SELECT grp, count(*) AS cnt FROM w GROUP BY grp HAVING cnt > 1",
            "SELECT w.id + 1 AS x FROM w JOIN dim d ON w.ord = d.ord WHERE x > 2",
            "SELECT d.region_name AS reg, count(*) AS cnt FROM w JOIN dim d ON w.ord = d.ord GROUP BY d.region_name HAVING cnt > 1",
            "SELECT d.region_name AS reg, count(*) AS cnt FROM w JOIN dim d ON w.ord = d.ord GROUP BY d.region_name HAVING reg = 'North'",
        ] {
            let err = run_err(bad_pg, &cat, SqlDialect::Postgres);
            assert!(!err.is_empty(), "expected PG alias error for `{bad_pg}`");
        }

        assert!(!run(
            "SELECT grp, count(*) AS cnt FROM w GROUP BY grp HAVING cnt > 1 ORDER BY grp",
            &cat,
            SqlDialect::ClickHouse,
        )
        .is_empty());
        assert!(!run(
            "SELECT id + 1 AS x FROM w WHERE x > 2 ORDER BY x",
            &cat,
            SqlDialect::ClickHouse,
        )
        .is_empty());
        assert!(
            !run(
                "SELECT d.region_name AS reg, count(*) AS cnt FROM w JOIN dim d ON w.ord = d.ord GROUP BY d.region_name HAVING cnt > 1",
                &cat,
                SqlDialect::ClickHouse,
            )
            .is_empty()
        );
        assert!(!run(
            "SELECT grp AS g, count(*) AS cnt FROM w GROUP BY g ORDER BY cnt DESC, g ASC",
            &cat,
            SqlDialect::Postgres,
        )
        .is_empty());

        // 2. Postgres raises `bigint out of range` on i64 arithmetic / unary minus / abs overflow
        let schema_ov = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("grp", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let part_dir = dir.join("ov_part");
        std::fs::create_dir_all(&part_dir).unwrap();
        let ov_ids: Vec<i64> = vec![1, 2, 3, 4];
        let ov_grps: [&str; 4] = ["g1", "g1", "g2", "g2"];
        let ov_vals: Vec<i64> = vec![
            i64::MIN,
            i64::MAX,
            5_000_000_000_000_000_000,
            5_000_000_000_000_000_000,
        ];
        let c0 = write_i64_column(&part_dir, 0, &ov_ids, None, CompressionCodec::Zstd).unwrap();
        let c1 = write_utf8_column(
            &part_dir,
            1,
            4,
            |r| Some(ov_grps[r]),
            CompressionCodec::Zstd,
        )
        .unwrap();
        let c2 = write_i64_column(&part_dir, 2, &ov_vals, None, CompressionCodec::Zstd).unwrap();
        finalize_part_dir(
            &part_dir,
            4,
            vec![0],
            vec![
                meta("id", ColType::I64, ColType::I64.default_pg_oid(), c0),
                meta("grp", ColType::Utf8, 25, c1),
                meta("v", ColType::I64, ColType::I64.default_pg_oid(), c2),
            ],
            None,
        )
        .unwrap();
        let reader = Arc::new(PartReader::open(&part_dir).unwrap());
        let mut ov_cat = CatalogMap::new();
        ov_cat.insert(
            "ov".into(),
            Arc::new(V2TableDesc {
                table_id: 99,
                name: "ov".into(),
                schema: schema_ov,
                sort_keys: vec![0],
                row_count: 4,
                parts: vec![reader],
                pg_oids: vec![20, 25, 20],
                pruned_parts: 0,
                pruned_granules: 0,
            }),
        );

        for ov_sql in [
            "SELECT v + 1 AS x FROM ov WHERE id = 2",
            "SELECT v - 1 AS x FROM ov WHERE id = 1",
            "SELECT v * -1 AS x FROM ov WHERE id = 1",
            "SELECT -v AS x FROM ov WHERE id = 1",
            "SELECT abs(v) AS x FROM ov WHERE id = 1",
        ] {
            let err = run_err(ov_sql, &ov_cat, SqlDialect::Postgres);
            assert!(
                err.contains("bigint out of range"),
                "expected bigint out of range for `{ov_sql}`, got: {err}"
            );
            // ClickHouse keeps wrapping behavior
            assert_eq!(run(ov_sql, &ov_cat, SqlDialect::ClickHouse).len(), 1);
        }

        // 3. Window SUM(bigint) overflow errors with `SUM overflowed i64` instead of wrapping
        for win_ov_sql in [
            "SELECT id, sum(v) OVER (PARTITION BY grp ORDER BY id) AS ws FROM ov WHERE grp = 'g2'",
            "SELECT id, sum(v) OVER (PARTITION BY grp) AS ws FROM ov WHERE grp = 'g2'",
        ] {
            for d in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
                let err = run_err(win_ov_sql, &ov_cat, d);
                assert!(
                    err.contains("SUM overflowed i64"),
                    "expected SUM overflowed i64 for `{win_ov_sql}` ({d:?}), got: {err}"
                );
            }
        }

        // 4. Generic SumAcc (JOIN + GROUP BY, ungrouped JOIN, FILTER, WITH ROLLUP) rejects i64 overflow
        //    instead of silently wrapping, while allowing intermediate i128 cancellation.
        let cancel_part_dir = dir.join("cancel_part");
        std::fs::create_dir_all(&cancel_part_dir).unwrap();
        let c_ids: Vec<i64> = vec![1, 2, 3, 4];
        let c_grps: [&str; 4] = ["g2", "g2", "g2", "g1"];
        let c_vals: Vec<i64> = vec![i64::MAX, 10, -20, 5];
        let cc0 =
            write_i64_column(&cancel_part_dir, 0, &c_ids, None, CompressionCodec::Zstd).unwrap();
        let cc1 = write_utf8_column(
            &cancel_part_dir,
            1,
            4,
            |r| Some(c_grps[r]),
            CompressionCodec::Zstd,
        )
        .unwrap();
        let cc2 =
            write_i64_column(&cancel_part_dir, 2, &c_vals, None, CompressionCodec::Zstd).unwrap();
        finalize_part_dir(
            &cancel_part_dir,
            4,
            vec![0],
            vec![
                meta("id", ColType::I64, ColType::I64.default_pg_oid(), cc0),
                meta("grp", ColType::Utf8, 25, cc1),
                meta("v", ColType::I64, ColType::I64.default_pg_oid(), cc2),
            ],
            None,
        )
        .unwrap();
        let c_reader = Arc::new(PartReader::open(&cancel_part_dir).unwrap());
        ov_cat.insert(
            "ov_cancel".into(),
            Arc::new(V2TableDesc {
                table_id: 100,
                name: "ov_cancel".into(),
                schema: Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("grp", DataType::Utf8, false),
                    Field::new("v", DataType::Int64, false),
                ])),
                sort_keys: vec![0],
                row_count: 4,
                parts: vec![c_reader],
                pg_oids: vec![20, 25, 20],
                pruned_parts: 0,
                pruned_granules: 0,
            }),
        );

        let dim_part_dir = dir.join("dim_ov_part");
        std::fs::create_dir_all(&dim_part_dir).unwrap();
        let d_grps = ["g1", "g2"];
        let dc0 = write_utf8_column(
            &dim_part_dir,
            0,
            2,
            |r| Some(d_grps[r]),
            CompressionCodec::Zstd,
        )
        .unwrap();
        finalize_part_dir(
            &dim_part_dir,
            2,
            vec![0],
            vec![meta("grp", ColType::Utf8, 25, dc0)],
            None,
        )
        .unwrap();
        let d_reader = Arc::new(PartReader::open(&dim_part_dir).unwrap());
        ov_cat.insert(
            "ov_dim".into(),
            Arc::new(V2TableDesc {
                table_id: 101,
                name: "ov_dim".into(),
                schema: Arc::new(Schema::new(vec![Field::new("grp", DataType::Utf8, false)])),
                sort_keys: vec![0],
                row_count: 2,
                parts: vec![d_reader],
                pg_oids: vec![25],
                pruned_parts: 0,
                pruned_granules: 0,
            }),
        );

        for ov_agg_sql in [
            "SELECT ov.grp AS grp, sum(ov.v) AS s FROM ov JOIN ov_dim d ON ov.grp = d.grp GROUP BY ov.grp",
            "SELECT sum(ov.v) AS s FROM ov JOIN ov_dim d ON ov.grp = d.grp WHERE ov.grp = 'g2'",
            "SELECT grp, sum(v) FILTER (WHERE v > 0) AS s FROM ov GROUP BY grp",
            "SELECT grp, sum(v) AS s FROM ov GROUP BY ROLLUP(grp)",
        ] {
            for d in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
                let err = run_err(ov_agg_sql, &ov_cat, d);
                assert!(
                    err.contains("SUM overflowed i64"),
                    "expected SUM overflowed i64 for `{ov_agg_sql}` ({d:?}), got: {err}"
                );
            }
        }
        let err_rollup_ch = run_err(
            "SELECT grp, sum(v) AS s FROM ov GROUP BY grp WITH ROLLUP",
            &ov_cat,
            SqlDialect::ClickHouse,
        );
        assert!(
            err_rollup_ch.contains("SUM overflowed i64"),
            "expected SUM overflowed i64 for WITH ROLLUP, got: {err_rollup_ch}"
        );

        // Intermediate overflow cancelled to fit in i64 succeeds on JOIN + GROUP BY and ROLLUP.
        for d in [SqlDialect::Postgres, SqlDialect::ClickHouse] {
            let cancel_rows = run(
                "SELECT c.grp AS grp, sum(c.v) AS s FROM ov_cancel c JOIN ov_dim d ON c.grp = d.grp GROUP BY c.grp ORDER BY c.grp",
                &ov_cat,
                d,
            );
            assert_eq!(cancel_rows[0]["s"], i64::from(5));
            assert_eq!(cancel_rows[1]["s"], i64::MAX - 10);

            let rollup_cancel = run(
                "SELECT grp, sum(v) AS s FROM ov_cancel GROUP BY ROLLUP(grp) ORDER BY grp NULLS LAST",
                &ov_cat,
                d,
            );
            assert_eq!(rollup_cancel[0]["s"], i64::from(5));
            assert_eq!(rollup_cancel[1]["s"], i64::MAX - 10);
            assert_eq!(rollup_cancel[2]["s"], i64::MAX - 5);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }
}
