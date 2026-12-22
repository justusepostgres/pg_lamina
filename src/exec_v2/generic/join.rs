//! Multi-table `FROM` / `ColScope` binding and Hash `JOIN` (`INNER` / `LEFT`) execution.
//!
//! Binds table/CTE/derived qualifiers into unique internal `__jcol_<idx>` columns, validates
//! column & qualifier ambiguity, pushes safe single-leaf `WHERE` / `ON` predicates into
//! `scan_parallel` (preserving Format v2 PK/zone-map/Bloom pruning), and executes chunked
//! parallel Hash `INNER` / `LEFT` joins before handing off to `exec_project` / `exec_grouped`.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering as AtomOrd},
        Arc,
    },
};

use arrow::{
    array::{Array, ArrayRef, BooleanArray, RecordBatch, UInt32Array},
    compute::kernels,
    datatypes::{DataType, Field, Schema, SchemaRef},
    record_batch::RecordBatchOptions,
    row::{RowConverter, SortField},
};
use hashbrown::HashMap as HbHashMap;
use sqlparser::ast::{
    BinaryOperator, Distinct, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr,
    Ident, JoinConstraint, JoinOperator, OrderByKind, Query, Select, SelectItem,
    SelectItemQualifiedWildcardKind, TableFactor, TableWithJoins, Value as SqlValue, WindowType,
};

use super::{
    apply_filter,
    budget::{batch_mem_bytes, MemGuard},
    collect_alias_map, concat_all, contains_agg, default_col_name, eval_query, exec_grouped,
    exec_project, exec_project_windowed,
    expr::{
        ae, apply_str_cast, bool_mask, cast_arr_mode, coerce_arrays_for_eq, common_str_kind,
        common_type, eval, field_with_str_kind, is_aggregate_call, is_str, schema_str_kind,
        type_name, Ctx, StrKind, R,
    },
    limit_by_exprs, referenced_columns, scan_parallel, tagged_table_schema, try_prunable_pred,
    unquote_ident, wildcard_except, window, DistinctOrderPlan, Input, LimitSpec, SelectOutput,
};
use crate::{
    dialect::{expr_children_mut, visit_expr, walk_expr_pre_mut},
    exec_v2::{filter::prune_granules_native, pool::run_parallel, CatalogMap},
    provider_v2::V2TableDesc,
};

const PROBE_CHUNK_ROWS: usize = 4096;
const RESIDUAL_FLUSH_PAIRS: usize = 16_384;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum JoinKind {
    Inner,
    Left,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RelQualifier {
    pub(crate) schema: Option<String>,
    pub(crate) table: Option<String>,
    pub(crate) alias: Option<String>,
    pub(crate) is_base_table: bool,
}

impl RelQualifier {
    fn eff_key(&self) -> Option<&str> {
        self.alias.as_deref().or(self.table.as_deref())
    }

    fn matches_parts(&self, prefix: &[Ident]) -> bool {
        match prefix {
            [qual] => {
                let q = unquote_ident(qual);
                match &self.alias {
                    Some(a) => q == *a,
                    None => self.table.as_deref() == Some(q.as_str()),
                }
            }
            [sch, tbl] => {
                if !self.is_base_table || self.alias.is_some() {
                    return false;
                }
                let s = unquote_ident(sch);
                let t = unquote_ident(tbl);
                self.table.as_deref() == Some(t.as_str())
                    && self.schema.as_deref().unwrap_or("public") == s.as_str()
            }
            _ => false,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ColBinding {
    pub(crate) internal_name: String,
    pub(crate) display_name: String,
    pub(crate) data_type: DataType,
    pub(crate) str_kind: StrKind,
    pub(crate) qualifiers: Vec<RelQualifier>,
    pub(crate) wildcard_aliases: Vec<RelQualifier>,
    pub(crate) in_unqualified_lookup: bool,
    pub(crate) in_star_wildcard: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct ColScope {
    pub(crate) bindings: Vec<ColBinding>,
    pub(crate) rel_keys: Vec<String>,
    pub(crate) all_rels: Vec<RelQualifier>,
    pub(crate) by_jcol: HashMap<String, usize>,
}

impl ColScope {
    fn from_leaf(schema: &Schema, rel: RelQualifier, col_offset: usize) -> Self {
        let mut bindings = Vec::with_capacity(schema.fields().len());
        let mut by_jcol = HashMap::with_capacity(schema.fields().len());
        for (i, f) in schema.fields().iter().enumerate() {
            let jname = format!("__jcol_{}", col_offset + i);
            by_jcol.insert(jname.clone(), i);
            bindings.push(ColBinding {
                internal_name: jname,
                display_name: f.name().clone(),
                data_type: f.data_type().clone(),
                str_kind: schema_str_kind(schema, i),
                qualifiers: vec![rel.clone()],
                wildcard_aliases: vec![rel.clone()],
                in_unqualified_lookup: true,
                in_star_wildcard: true,
            });
        }
        let rel_keys = rel
            .eff_key()
            .map(|k| vec![k.to_string()])
            .unwrap_or_default();
        Self {
            bindings,
            rel_keys,
            all_rels: vec![rel],
            by_jcol,
        }
    }

    fn merge_raw(left: &Self, right: &Self) -> Self {
        let mut bindings = Vec::with_capacity(left.bindings.len() + right.bindings.len());
        bindings.extend(left.bindings.iter().cloned());
        bindings.extend(right.bindings.iter().cloned());
        let mut rel_keys = left.rel_keys.clone();
        rel_keys.extend(right.rel_keys.iter().cloned());
        let mut all_rels = left.all_rels.clone();
        all_rels.extend(right.all_rels.iter().cloned());
        let by_jcol = bindings
            .iter()
            .enumerate()
            .map(|(i, b)| (b.internal_name.clone(), i))
            .collect();
        Self {
            bindings,
            rel_keys,
            all_rels,
            by_jcol,
        }
    }

    fn has_matching_rel(&self, prefix: &[Ident]) -> bool {
        self.all_rels.iter().any(|r| r.matches_parts(prefix))
    }

    fn has_unqualified(&self, col_name: &str) -> bool {
        self.bindings
            .iter()
            .any(|b| b.in_unqualified_lookup && b.display_name.eq_ignore_ascii_case(col_name))
    }

    fn resolve_unqualified(&self, ident: &Ident) -> R<&ColBinding> {
        let target = ident.value.as_str();
        let candidates: Vec<&ColBinding> = if ident.quote_style.is_some() {
            let exact: Vec<&ColBinding> = self
                .bindings
                .iter()
                .filter(|b| b.in_unqualified_lookup && b.display_name == target)
                .collect();
            if !exact.is_empty() {
                exact
            } else {
                self.bindings
                    .iter()
                    .filter(|b| {
                        b.in_unqualified_lookup && b.display_name.eq_ignore_ascii_case(target)
                    })
                    .collect()
            }
        } else {
            self.bindings
                .iter()
                .filter(|b| b.in_unqualified_lookup && b.display_name.eq_ignore_ascii_case(target))
                .collect()
        };
        match candidates.len() {
            0 => Err(format!("unknown column '{target}'")),
            1 => Ok(candidates[0]),
            _ => Err(format!("column reference \"{target}\" is ambiguous")),
        }
    }

    fn resolve_parts(&self, parts: &[Ident]) -> R<&ColBinding> {
        match parts {
            [col] => self.resolve_unqualified(col),
            [prefix @ .., col] if !prefix.is_empty() => {
                if !self.has_matching_rel(prefix) {
                    return Err(format!(
                        "missing FROM-clause entry for qualifier in '{}'",
                        parts
                            .iter()
                            .map(|p| p.value.as_str())
                            .collect::<Vec<_>>()
                            .join(".")
                    ));
                }
                let target = col.value.as_str();
                let in_rel = |b: &&ColBinding| b.qualifiers.iter().any(|r| r.matches_parts(prefix));
                let candidates: Vec<&ColBinding> = if col.quote_style.is_some() {
                    let exact: Vec<&ColBinding> = self
                        .bindings
                        .iter()
                        .filter(in_rel)
                        .filter(|b| b.display_name == target)
                        .collect();
                    if !exact.is_empty() {
                        exact
                    } else {
                        self.bindings
                            .iter()
                            .filter(in_rel)
                            .filter(|b| b.display_name.eq_ignore_ascii_case(target))
                            .collect()
                    }
                } else {
                    self.bindings
                        .iter()
                        .filter(in_rel)
                        .filter(|b| b.display_name.eq_ignore_ascii_case(target))
                        .collect()
                };
                match candidates.len() {
                    0 => Err(format!("unknown column '{target}'")),
                    1 => Ok(candidates[0]),
                    _ => Err(format!(
                        "column reference \"{}\" is ambiguous",
                        parts
                            .iter()
                            .map(|p| p.value.as_str())
                            .collect::<Vec<_>>()
                            .join(".")
                    )),
                }
            }
            _ => Err("empty column reference".into()),
        }
    }
}

#[derive(Clone)]
pub(crate) enum LeafSource {
    Table(Arc<V2TableDesc>),
    Batch(RecordBatch),
}

#[derive(Clone, Debug)]
pub(crate) struct UsingColSpec {
    pub(crate) l_internal: String,
    pub(crate) r_internal: String,
    pub(crate) out_internal: String,
    pub(crate) out_dt: DataType,
    pub(crate) out_sk: StrKind,
}

#[derive(Clone, Debug)]
pub(crate) enum JoinOutSource {
    Left(String),
    Right(String),
    CoalesceLeft {
        l_internal: String,
        dt: DataType,
        sk: StrKind,
    },
}

#[derive(Clone, Debug)]
pub(crate) struct JoinOutCol {
    pub(crate) internal_name: String,
    pub(crate) source: JoinOutSource,
}

pub(crate) enum FromPlan {
    Leaf {
        leaf_id: usize,
        source: LeafSource,
        schema: SchemaRef,
        col_offset: usize,
        pushed_filters: Vec<Expr>,
        needed_local_cols: Vec<usize>,
    },
    Join {
        kind: JoinKind,
        left: Box<FromPlan>,
        right: Box<FromPlan>,
        equi_keys: Vec<(Expr, Expr)>,
        residual_on: Vec<Expr>,
        post_filters: Vec<Expr>,
        using_cols: Vec<UsingColSpec>,
        out_cols: Vec<JoinOutCol>,
        needed_out_jcols: BTreeSet<String>,
    },
}

impl FromPlan {
    fn collect_output_jcols(&self, out: &mut BTreeSet<String>) {
        match self {
            FromPlan::Leaf {
                schema, col_offset, ..
            } => {
                for i in 0..schema.fields().len() {
                    out.insert(format!("__jcol_{}", col_offset + i));
                }
            }
            FromPlan::Join { out_cols, .. } => {
                for oc in out_cols {
                    out.insert(oc.internal_name.clone());
                }
            }
        }
    }
}

/// Evaluate a `SELECT` whose `FROM` clause contains joins, multi-table `FROM`, or `NestedJoin`.
pub(super) fn eval_joined_select(
    select: &Select,
    query: &Query,
    catalog: &CatalogMap,
    ctes: &HashMap<String, RecordBatch>,
    cx: &Ctx,
    workers: usize,
    limit_spec: LimitSpec,
    is_top_level: bool,
) -> R<SelectOutput> {
    let mut next_leaf_id = 0usize;
    let mut next_col_id = 0usize;

    let (mut root_plan, scope) = build_from_list(
        &select.from,
        catalog,
        ctes,
        cx,
        workers,
        &mut next_leaf_id,
        &mut next_col_id,
    )?;

    // 1. Expand projection (`*`, `t.*`, `EXCEPT`) capturing output names BEFORE __jcol rewrite.
    let raw_proj = expand_joined_projection(&select.projection, &scope)?;
    let aliases = collect_alias_map(&raw_proj);

    // 1b. Resolve & validate WINDOW definitions, rejecting windows inside aggregates/clauses.
    let mut named_windows = window::resolve_named_windows(&select.named_window)?;
    window::validate_named_windows(&named_windows)?;
    super::validate_no_grouping_in_named_windows(&named_windows)?;
    for ws in named_windows.values_mut() {
        if cx.dialect.is_clickhouse() {
            window::subst_aliases_in_window_spec(ws, &mut |ex| {
                subst_aliases_joined(ex, &aliases, &scope)
            });
        }
        for e in &mut ws.partition_by {
            rewrite_expr_jcols(e, &scope)?;
        }
        for o in &mut ws.order_by {
            rewrite_expr_jcols(&mut o.expr, &scope)?;
        }
        if let Some(frame) = &mut ws.window_frame {
            for bound in [&mut frame.start_bound]
                .into_iter()
                .chain(frame.end_bound.iter_mut())
            {
                if let sqlparser::ast::WindowFrameBound::Preceding(Some(e))
                | sqlparser::ast::WindowFrameBound::Following(Some(e)) = bound
                {
                    rewrite_expr_jcols(e, &scope)?;
                }
            }
        }
    }

    // 2. Rewrite SELECT expressions to __jcol_* and inline named windows.
    let mut proj = Vec::with_capacity(raw_proj.len());
    for (e, out_name) in &raw_proj {
        let mut re = e.clone();
        if cx.dialect.is_clickhouse() {
            window::subst_aliases_in_window_calls(&mut re, &mut |ex| {
                subst_aliases_joined(ex, &aliases, &scope)
            });
            subst_aliases_in_grouping_calls(&mut re, &aliases, &scope);
        }
        rewrite_expr_jcols(&mut re, &scope)?;
        window::inline_named_windows_in_expr(&mut re, &named_windows)?;
        window::validate_no_window_in_aggs(&re)?;
        super::validate_no_grouping_in_aggs(&re)?;
        proj.push((re, out_name.clone()));
    }

    // 3. Build WHERE expression (`prewhere AND selection`), substitute aliases (only non-column
    //    identifiers), and rewrite to __jcol_*.
    let mut where_expr = select.selection.clone();
    if let Some(pre) = &select.prewhere {
        where_expr = Some(match where_expr {
            Some(w) => Expr::BinaryOp {
                left: Box::new(pre.clone()),
                op: BinaryOperator::And,
                right: Box::new(w),
            },
            None => pre.clone(),
        });
    }
    if let Some(we) = &mut where_expr {
        if contains_agg(we) {
            return Err("aggregate functions are not allowed in WHERE".into());
        }
        window::reject_windows_in_expr(we, "WHERE")?;
        super::reject_grouping_in_expr(we, "WHERE")?;
        subst_aliases_joined(we, &aliases, &scope);
        rewrite_expr_jcols(we, &scope)?;
    }

    if let Some(lc) = &query.limit_clause {
        match lc {
            sqlparser::ast::LimitClause::LimitOffset { limit, offset, .. } => {
                if let Some(l) = limit {
                    window::reject_windows_in_expr(l, "LIMIT")?;
                    super::reject_grouping_in_expr(l, "LIMIT")?;
                }
                if let Some(o) = offset {
                    window::reject_windows_in_expr(&o.value, "OFFSET")?;
                    super::reject_grouping_in_expr(&o.value, "OFFSET")?;
                }
            }
            sqlparser::ast::LimitClause::OffsetCommaLimit { offset, limit } => {
                window::reject_windows_in_expr(offset, "OFFSET")?;
                super::reject_grouping_in_expr(offset, "OFFSET")?;
                window::reject_windows_in_expr(limit, "LIMIT")?;
                super::reject_grouping_in_expr(limit, "LIMIT")?;
            }
        }
    }

    // 4. Push safe WHERE conjuncts into FromPlan (non-nullable leaves / INNER joins),
    //    leaving the rest as residual_where.
    let mut residual_where = Vec::new();
    if let Some(we) = where_expr {
        let mut conjuncts = Vec::new();
        split_and_conjuncts(&we, &mut conjuncts);
        for c in conjuncts {
            if let Some(rem) =
                push_filter_into_plan(&mut root_plan, c, !cx.dialect.is_clickhouse())?
            {
                residual_where.push(rem);
            }
        }
    }
    let residual_where_expr = combine_and(residual_where);

    // 5. Resolve GROUP BY (handling positional ordinals, aliases, ROLLUP, WITH ROLLUP/TOTALS, and __jcol rewrite).
    let has_agg = proj.iter().any(|(e, _)| contains_agg(e))
        || select.having.as_ref().is_some_and(contains_agg);
    let (mut group_spec, has_group) =
        super::parse_group_by_raw(&select.group_by, &proj, cx.dialect.is_clickhouse())?;
    if matches!(&select.group_by, GroupByExpr::Expressions(_, _)) {
        for item in &mut group_spec.items {
            rewrite_group_item_joined(item, &aliases, &scope)?;
        }
    }

    // 6. Resolve HAVING.
    let having_expr = match &select.having {
        Some(h) => {
            window::reject_windows_in_expr(h, "HAVING")?;
            window::validate_no_window_in_aggs(h)?;
            super::validate_no_grouping_in_aggs(h)?;
            if !has_group && !has_agg {
                super::reject_grouping_in_expr(h, "HAVING")?;
            }
            let mut he = h.clone();
            if cx.dialect.is_clickhouse() {
                subst_aliases_joined(&mut he, &aliases, &scope);
            } else {
                subst_aliases_joined_except_grouping(&mut he, &aliases, &scope);
            }
            super::validate_no_grouping_in_aggs(&he)?;
            rewrite_expr_jcols(&mut he, &scope)?;
            Some(he)
        }
        None => None,
    };

    // 7. Resolve ORDER BY and LIMIT ... BY against output columns (`out_map`) + `ColScope`.
    //    Bare `Identifier` matching a unique output column binds to that output column;
    //    ambiguous output names fail explicitly; qualified `b.id` or non-output refs rewrite
    //    to `__jcol_*` (never colliding with output column names!).
    let out_map = super::build_out_map(&proj, None, Some(cx.dialect.is_clickhouse()));

    let is_distinct = match &select.distinct {
        Some(Distinct::Distinct) => true,
        Some(Distinct::All) | None => false,
        Some(Distinct::On(_)) => return Err("DISTINCT ON is not supported yet".into()),
    };

    let is_ch = cx.dialect.is_clickhouse();
    let rewritten_order_by = match &query.order_by {
        Some(ob) => {
            let mut cloned = ob.clone();
            if let OrderByKind::Expressions(exprs) = &mut cloned.kind {
                for o in exprs.iter_mut() {
                    window::validate_no_window_in_aggs(&o.expr)?;
                    super::validate_no_grouping_in_aggs(&o.expr)?;
                    o.expr = rewrite_order_or_limit_by_expr(
                        &o.expr, &proj, &out_map, &aliases, &scope, is_ch, "ORDER BY",
                    )?;
                    window::inline_named_windows_in_expr(&mut o.expr, &named_windows)?;
                }
            }
            Some(cloned)
        }
        None => None,
    };

    let raw_limit_by = limit_by_exprs(query);
    let mut rewritten_limit_by = Vec::with_capacity(raw_limit_by.len());
    for e in raw_limit_by {
        window::validate_no_window_in_aggs(e)?;
        super::validate_no_grouping_in_aggs(e)?;
        let mut re = rewrite_order_or_limit_by_expr(
            e, &proj, &out_map, &aliases, &scope, is_ch, "LIMIT BY",
        )?;
        window::inline_named_windows_in_expr(&mut re, &named_windows)?;
        rewritten_limit_by.push(re);
    }

    if is_distinct && !has_group && !has_agg {
        let ord_exprs: Vec<Expr> = match &rewritten_order_by {
            Some(ob) => match &ob.kind {
                OrderByKind::Expressions(list) => list.iter().map(|o| o.expr.clone()).collect(),
                _ => vec![],
            },
            None => vec![],
        };
        DistinctOrderPlan::prepare(&proj, &ord_exprs, &rewritten_limit_by, None, is_ch)?;
    }

    // 8. Prune unneeded columns top-down across `FromPlan`.
    let mut top_needed = BTreeSet::new();
    for (e, _) in &proj {
        collect_jcol_refs(e, &mut top_needed);
    }
    if let Some(f) = &residual_where_expr {
        collect_jcol_refs(f, &mut top_needed);
    }
    for g in &group_spec.items {
        collect_jcol_refs(g, &mut top_needed);
    }
    if let Some(h) = &having_expr {
        collect_jcol_refs(h, &mut top_needed);
    }
    if !is_distinct {
        if let Some(ob) = &rewritten_order_by {
            if let OrderByKind::Expressions(exprs) = &ob.kind {
                for o in exprs {
                    collect_jcol_refs(&o.expr, &mut top_needed);
                }
            }
        }
        for e in &rewritten_limit_by {
            collect_jcol_refs(e, &mut top_needed);
        }
    }
    mark_needed_cols(&mut root_plan, &top_needed);

    // 9. Execute the FromPlan tree (or dry-run explain) and step 10 projection/agg/window.
    let empty_aliases = HashMap::new();
    let empty_named = HashMap::new();
    let order_has_window = rewritten_order_by
        .as_ref()
        .is_some_and(|ob| match &ob.kind {
            OrderByKind::Expressions(list) => list.iter().any(|o| window::contains_window(&o.expr)),
            _ => false,
        });
    let has_window = proj.iter().any(|(e, _)| window::contains_window(e))
        || (!is_distinct
            && (order_has_window || rewritten_limit_by.iter().any(window::contains_window)));
    let plain_project =
        !has_group && !has_agg && !has_window && !is_distinct && !limit_spec.has_limit_by;

    let mut _joined_guard: Option<MemGuard<'_>> = None;
    let mut _joined_guards: Vec<MemGuard<'_>> = Vec::new();
    let input = if cx.explain_only {
        let joined_batch = if plain_project && limit_spec.limit == Some(0) {
            record_zero_scan_for_plan(&root_plan, cx);
            explain_from_plan(&root_plan, false, cx)?
        } else {
            explain_from_plan(&root_plan, true, cx)?
        };
        Input::Batch(joined_batch)
    } else if plain_project && limit_spec.limit == Some(0) {
        record_zero_scan_for_plan(&root_plan, cx);
        let empty_batch = explain_from_plan(&root_plan, false, cx)?;
        Input::Batch(empty_batch)
    } else if plain_project {
        let early_cap = if rewritten_order_by.is_none() && residual_where_expr.is_none() {
            if let Some(lim) = limit_spec.limit {
                Some(lim.saturating_add(limit_spec.offset))
            } else if is_top_level {
                Some(crate::exec_v2::MAX_RESULT_ROWS.saturating_add(limit_spec.offset) + 1)
            } else {
                None
            }
        } else {
            None
        };
        let (batches, schema, guards) = eval_from_plan_batches(&root_plan, early_cap, cx, workers)?;
        _joined_guards = guards;
        Input::Batches(batches, schema)
    } else {
        let (joined_batch, guard) = eval_from_plan(&root_plan, None, cx, workers)?;
        _joined_guard = Some(guard);
        Input::Batch(joined_batch)
    };

    if has_group || has_agg {
        exec_grouped(
            &input,
            residual_where_expr.as_ref(),
            &proj,
            &group_spec,
            has_group,
            having_expr.as_ref(),
            rewritten_order_by.as_ref(),
            &rewritten_limit_by,
            &empty_aliases,
            &empty_aliases,
            &named_windows,
            is_distinct,
            false,
            cx,
            workers,
        )
    } else {
        if let Some(h) = &having_expr {
            super::reject_grouping_in_expr(h, "HAVING")?;
        }
        super::reject_grouping_in_named_windows(&named_windows)?;
        if has_window {
            exec_project_windowed(
                &input,
                residual_where_expr.as_ref(),
                &proj,
                rewritten_order_by.as_ref(),
                &rewritten_limit_by,
                &empty_aliases,
                &empty_named,
                is_distinct,
                false,
                cx,
                workers,
            )
        } else {
            exec_project(
                &input,
                residual_where_expr.as_ref(),
                &proj,
                rewritten_order_by.as_ref(),
                &rewritten_limit_by,
                &empty_aliases,
                is_distinct,
                false,
                limit_spec,
                is_top_level,
                cx,
                workers,
            )
        }
    }
}

// ---------------------------------------------------------------------------------------
// FromPlan construction
// ---------------------------------------------------------------------------------------

fn build_from_list(
    from: &[TableWithJoins],
    catalog: &CatalogMap,
    ctes: &HashMap<String, RecordBatch>,
    cx: &Ctx,
    workers: usize,
    next_leaf_id: &mut usize,
    next_col_id: &mut usize,
) -> R<(FromPlan, ColScope)> {
    let mut iter = from.iter();
    let first = iter
        .next()
        .ok_or_else(|| "FROM clause cannot be empty in join evaluator".to_string())?;
    let (mut plan, mut scope) =
        build_table_with_joins(first, catalog, ctes, cx, workers, next_leaf_id, next_col_id)?;

    for twj in iter {
        let (r_plan, r_scope) =
            build_table_with_joins(twj, catalog, ctes, cx, workers, next_leaf_id, next_col_id)?;
        check_duplicate_rels(&scope, &r_scope)?;
        let out_scope = ColScope::merge_raw(&scope, &r_scope);
        let out_cols = out_scope
            .bindings
            .iter()
            .map(|b| {
                let is_left = scope.by_jcol.contains_key(&b.internal_name);
                JoinOutCol {
                    internal_name: b.internal_name.clone(),
                    source: if is_left {
                        JoinOutSource::Left(b.internal_name.clone())
                    } else {
                        JoinOutSource::Right(b.internal_name.clone())
                    },
                }
            })
            .collect();
        plan = FromPlan::Join {
            kind: JoinKind::Inner,
            left: Box::new(plan),
            right: Box::new(r_plan),
            equi_keys: vec![],
            residual_on: vec![],
            post_filters: vec![],
            using_cols: vec![],
            out_cols,
            needed_out_jcols: BTreeSet::new(),
        };
        scope = out_scope;
    }

    Ok((plan, scope))
}

fn build_table_with_joins(
    twj: &TableWithJoins,
    catalog: &CatalogMap,
    ctes: &HashMap<String, RecordBatch>,
    cx: &Ctx,
    workers: usize,
    next_leaf_id: &mut usize,
    next_col_id: &mut usize,
) -> R<(FromPlan, ColScope)> {
    let (mut plan, mut scope) = build_table_factor(
        &twj.relation,
        catalog,
        ctes,
        cx,
        workers,
        next_leaf_id,
        next_col_id,
    )?;

    for j in &twj.joins {
        if j.global {
            return Err("GLOBAL JOIN is not supported".into());
        }
        let (kind, constraint, is_cross) = match &j.join_operator {
            JoinOperator::Join(c) | JoinOperator::Inner(c) => (JoinKind::Inner, c, false),
            JoinOperator::Left(c) | JoinOperator::LeftOuter(c) => (JoinKind::Left, c, false),
            JoinOperator::CrossJoin(c) => (JoinKind::Inner, c, true),
            other => return Err(format!("unsupported join operator: {other:?}")),
        };

        let (mut r_plan, r_scope) = build_table_factor(
            &j.relation,
            catalog,
            ctes,
            cx,
            workers,
            next_leaf_id,
            next_col_id,
        )?;
        check_duplicate_rels(&scope, &r_scope)?;

        match constraint {
            JoinConstraint::None => {
                if !is_cross {
                    return Err("JOIN requires an ON or USING clause".into());
                }
                let out_scope = ColScope::merge_raw(&scope, &r_scope);
                let out_cols = passthrough_out_cols(&scope, &r_scope);
                plan = FromPlan::Join {
                    kind: JoinKind::Inner,
                    left: Box::new(plan),
                    right: Box::new(r_plan),
                    equi_keys: vec![],
                    residual_on: vec![],
                    post_filters: vec![],
                    using_cols: vec![],
                    out_cols,
                    needed_out_jcols: BTreeSet::new(),
                };
                scope = out_scope;
            }
            JoinConstraint::Natural => {
                return Err("NATURAL JOIN is not supported".into());
            }
            JoinConstraint::On(on_expr) => {
                if is_cross {
                    return Err("CROSS JOIN cannot have an ON clause".into());
                }
                if contains_agg(on_expr) {
                    return Err("aggregate functions are not allowed in JOIN ON".into());
                }
                window::reject_windows_in_expr(on_expr, "JOIN ON")?;
                super::reject_grouping_in_expr(on_expr, "JOIN ON")?;
                let combined_scope = ColScope::merge_raw(&scope, &r_scope);
                let mut re_on = on_expr.clone();
                rewrite_expr_jcols(&mut re_on, &combined_scope)?;

                let mut left_jcols = BTreeSet::new();
                plan.collect_output_jcols(&mut left_jcols);
                let mut right_jcols = BTreeSet::new();
                r_plan.collect_output_jcols(&mut right_jcols);

                let mut equi_keys = Vec::new();
                let mut residual_on = Vec::new();
                let mut conjuncts = Vec::new();
                split_and_conjuncts(&re_on, &mut conjuncts);

                for c in conjuncts {
                    match classify_expr_side_jcols(&c, &left_jcols, &right_jcols) {
                        Side::RightOnly => {
                            // RightOnly ON conjuncts are safe to push into R for BOTH INNER & LEFT.
                            if let Some(rem) =
                                push_filter_into_plan(&mut r_plan, c, !cx.dialect.is_clickhouse())?
                            {
                                residual_on.push(rem);
                            }
                        }
                        Side::LeftOnly => {
                            if kind == JoinKind::Inner {
                                if let Some(rem) = push_filter_into_plan(
                                    &mut plan,
                                    c,
                                    !cx.dialect.is_clickhouse(),
                                )? {
                                    residual_on.push(rem);
                                }
                            } else {
                                // LEFT JOIN: NEVER push LeftOnly ON predicates into L!
                                residual_on.push(c);
                            }
                        }
                        Side::Const | Side::OwnOrUnknown => {
                            residual_on.push(c);
                        }
                        Side::Both => {
                            if let Some((l_k, r_k)) =
                                try_split_equi_key(&c, &left_jcols, &right_jcols)
                            {
                                equi_keys.push((l_k, r_k));
                            } else {
                                residual_on.push(c);
                            }
                        }
                    }
                }

                let out_cols = passthrough_out_cols(&scope, &r_scope);
                plan = FromPlan::Join {
                    kind,
                    left: Box::new(plan),
                    right: Box::new(r_plan),
                    equi_keys,
                    residual_on,
                    post_filters: vec![],
                    using_cols: vec![],
                    out_cols,
                    needed_out_jcols: BTreeSet::new(),
                };
                scope = combined_scope;
            }
            JoinConstraint::Using(cols) => {
                if is_cross {
                    return Err("CROSS JOIN cannot have a USING clause".into());
                }
                if cols.is_empty() {
                    return Err("JOIN USING column list cannot be empty".into());
                }
                let mut seen_using = BTreeSet::new();
                let mut equi_keys = Vec::with_capacity(cols.len());
                let mut using_specs = Vec::with_capacity(cols.len());
                let mut l_used_jcols = BTreeSet::new();
                let mut r_used_jcols = BTreeSet::new();

                for obj in cols {
                    if obj.0.len() != 1 {
                        return Err(format!("invalid USING column '{obj}'"));
                    }
                    let col_ident = obj.0[0]
                        .as_ident()
                        .ok_or_else(|| format!("invalid USING column '{obj}'"))?;
                    let key_lc = col_ident.value.to_ascii_lowercase();
                    if !seen_using.insert(key_lc.clone()) {
                        return Err(format!(
                            "column name \"{}\" appears more than once in USING clause",
                            col_ident.value
                        ));
                    }
                    let l_col = scope.resolve_unqualified(col_ident)?.clone();
                    let r_col = r_scope.resolve_unqualified(col_ident)?.clone();

                    if !cx.dialect.is_clickhouse() {
                        let bad_str = (is_str(&l_col.data_type)
                            && !is_str(&r_col.data_type)
                            && r_col.data_type != DataType::Null)
                            || (is_str(&r_col.data_type)
                                && !is_str(&l_col.data_type)
                                && l_col.data_type != DataType::Null);
                        if bad_str {
                            return Err(format!(
                                "incompatible types {} and {} in USING",
                                type_name(&l_col.data_type),
                                type_name(&r_col.data_type)
                            ));
                        }
                    }
                    let out_dt =
                        common_type(&l_col.data_type, &r_col.data_type).ok_or_else(|| {
                            format!(
                                "incompatible types {} and {} in USING",
                                type_name(&l_col.data_type),
                                type_name(&r_col.data_type)
                            )
                        })?;
                    let out_sk = if is_str(&out_dt) {
                        match (is_str(&l_col.data_type), is_str(&r_col.data_type)) {
                            (true, true) => common_str_kind(l_col.str_kind, r_col.str_kind),
                            (true, false) => l_col.str_kind,
                            (false, true) => r_col.str_kind,
                            (false, false) => StrKind::Text,
                        }
                    } else {
                        StrKind::Text
                    };

                    let out_internal = format!("__jcol_{}", *next_col_id);
                    *next_col_id += 1;

                    equi_keys.push((
                        Expr::Identifier(Ident::new(&l_col.internal_name)),
                        Expr::Identifier(Ident::new(&r_col.internal_name)),
                    ));
                    l_used_jcols.insert(l_col.internal_name.clone());
                    r_used_jcols.insert(r_col.internal_name.clone());
                    using_specs.push((l_col, r_col, out_internal, out_dt, out_sk));
                }

                // Assemble 5-part SQL USING output scope & column mapping:
                // 1. Coalesced USING columns (in_unqualified_lookup=true, in_star_wildcard=true, no qualifiers)
                // 2. Non-USING columns of L
                // 3. Hidden USING columns of L (in_unqualified_lookup=false, in_star_wildcard=false, keeps qualifiers & wildcard_aliases)
                // 4. Non-USING columns of R
                // 5. Hidden USING columns of R
                let mut new_bindings = Vec::with_capacity(
                    using_specs.len() + scope.bindings.len() + r_scope.bindings.len(),
                );
                let mut out_cols = Vec::with_capacity(new_bindings.capacity());
                let mut using_cols = Vec::with_capacity(using_specs.len());

                for (l_col, r_col, out_internal, out_dt, out_sk) in &using_specs {
                    new_bindings.push(ColBinding {
                        internal_name: out_internal.clone(),
                        display_name: l_col.display_name.clone(),
                        data_type: out_dt.clone(),
                        str_kind: *out_sk,
                        qualifiers: vec![],
                        wildcard_aliases: vec![],
                        in_unqualified_lookup: true,
                        in_star_wildcard: true,
                    });
                    out_cols.push(JoinOutCol {
                        internal_name: out_internal.clone(),
                        source: JoinOutSource::CoalesceLeft {
                            l_internal: l_col.internal_name.clone(),
                            dt: out_dt.clone(),
                            sk: *out_sk,
                        },
                    });
                    using_cols.push(UsingColSpec {
                        l_internal: l_col.internal_name.clone(),
                        r_internal: r_col.internal_name.clone(),
                        out_internal: out_internal.clone(),
                        out_dt: out_dt.clone(),
                        out_sk: *out_sk,
                    });
                }

                for b in &scope.bindings {
                    if !l_used_jcols.contains(&b.internal_name) {
                        new_bindings.push(b.clone());
                        out_cols.push(JoinOutCol {
                            internal_name: b.internal_name.clone(),
                            source: JoinOutSource::Left(b.internal_name.clone()),
                        });
                    }
                }
                for (l_col, _, _, _, _) in &using_specs {
                    let mut hidden = l_col.clone();
                    hidden.in_unqualified_lookup = false;
                    hidden.in_star_wildcard = false;
                    new_bindings.push(hidden);
                    out_cols.push(JoinOutCol {
                        internal_name: l_col.internal_name.clone(),
                        source: JoinOutSource::Left(l_col.internal_name.clone()),
                    });
                }
                for b in &r_scope.bindings {
                    if !r_used_jcols.contains(&b.internal_name) {
                        new_bindings.push(b.clone());
                        out_cols.push(JoinOutCol {
                            internal_name: b.internal_name.clone(),
                            source: JoinOutSource::Right(b.internal_name.clone()),
                        });
                    }
                }
                for (_, r_col, _, _, _) in &using_specs {
                    let mut hidden = r_col.clone();
                    hidden.in_unqualified_lookup = false;
                    hidden.in_star_wildcard = false;
                    new_bindings.push(hidden);
                    out_cols.push(JoinOutCol {
                        internal_name: r_col.internal_name.clone(),
                        source: JoinOutSource::Right(r_col.internal_name.clone()),
                    });
                }

                let mut rel_keys = scope.rel_keys.clone();
                rel_keys.extend(r_scope.rel_keys.iter().cloned());
                let mut all_rels = scope.all_rels.clone();
                all_rels.extend(r_scope.all_rels.iter().cloned());
                let by_jcol = new_bindings
                    .iter()
                    .enumerate()
                    .map(|(i, b)| (b.internal_name.clone(), i))
                    .collect();
                scope = ColScope {
                    bindings: new_bindings,
                    rel_keys,
                    all_rels,
                    by_jcol,
                };
                plan = FromPlan::Join {
                    kind,
                    left: Box::new(plan),
                    right: Box::new(r_plan),
                    equi_keys,
                    residual_on: vec![],
                    post_filters: vec![],
                    using_cols,
                    out_cols,
                    needed_out_jcols: BTreeSet::new(),
                };
            }
        }
    }

    Ok((plan, scope))
}

fn passthrough_out_cols(scope: &ColScope, r_scope: &ColScope) -> Vec<JoinOutCol> {
    let mut out_cols = Vec::with_capacity(scope.bindings.len() + r_scope.bindings.len());
    for b in &scope.bindings {
        out_cols.push(JoinOutCol {
            internal_name: b.internal_name.clone(),
            source: JoinOutSource::Left(b.internal_name.clone()),
        });
    }
    for b in &r_scope.bindings {
        out_cols.push(JoinOutCol {
            internal_name: b.internal_name.clone(),
            source: JoinOutSource::Right(b.internal_name.clone()),
        });
    }
    out_cols
}

fn check_duplicate_rels(left: &ColScope, right: &ColScope) -> R<()> {
    for k in &right.rel_keys {
        if left.rel_keys.contains(k) {
            return Err(format!("table name \"{k}\" specified more than once"));
        }
    }
    Ok(())
}

fn build_table_factor(
    tf: &TableFactor,
    catalog: &CatalogMap,
    ctes: &HashMap<String, RecordBatch>,
    cx: &Ctx,
    workers: usize,
    next_leaf_id: &mut usize,
    next_col_id: &mut usize,
) -> R<(FromPlan, ColScope)> {
    match tf {
        TableFactor::Table {
            name, alias, args, ..
        } => {
            if args.is_some() {
                return Err("table functions are not supported".into());
            }
            if let Some(a) = alias {
                if !a.columns.is_empty() {
                    return Err("table column aliases are not supported".into());
                }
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

            let (source, schema, is_base_table) = if is_cte {
                let b = ctes.get(&tbl_lc).unwrap().clone();
                let s = b.schema();
                (LeafSource::Batch(b), s, false)
            } else if let Some(desc) = catalog.get(&tbl_lc) {
                let s = tagged_table_schema(desc);
                (LeafSource::Table(Arc::clone(desc)), s, true)
            } else {
                return Err(format!("unknown table '{tbl_lc}'"));
            };

            let rel = RelQualifier {
                schema: from_schema,
                table: Some(tbl_name),
                alias: from_alias,
                is_base_table,
            };
            let leaf_id = *next_leaf_id;
            *next_leaf_id += 1;
            let col_offset = *next_col_id;
            *next_col_id += schema.fields().len();
            let scope = ColScope::from_leaf(&schema, rel, col_offset);
            let plan = FromPlan::Leaf {
                leaf_id,
                source,
                schema,
                col_offset,
                pushed_filters: vec![],
                needed_local_cols: vec![],
            };
            Ok((plan, scope))
        }
        TableFactor::Derived {
            subquery, alias, ..
        } => {
            if let Some(a) = alias {
                if !a.columns.is_empty() {
                    return Err("table column aliases are not supported".into());
                }
            }
            let b = eval_query(subquery, catalog, ctes, cx, workers)?;
            let schema = b.schema();
            let rel = RelQualifier {
                schema: None,
                table: None,
                alias: alias.as_ref().map(|a| unquote_ident(&a.name)),
                is_base_table: false,
            };
            let leaf_id = *next_leaf_id;
            *next_leaf_id += 1;
            let col_offset = *next_col_id;
            *next_col_id += schema.fields().len();
            let scope = ColScope::from_leaf(&schema, rel, col_offset);
            let plan = FromPlan::Leaf {
                leaf_id,
                source: LeafSource::Batch(b),
                schema,
                col_offset,
                pushed_filters: vec![],
                needed_local_cols: vec![],
            };
            Ok((plan, scope))
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => build_table_with_joins(
            table_with_joins,
            catalog,
            ctes,
            cx,
            workers,
            next_leaf_id,
            next_col_id,
        ),
        other => Err(format!("unsupported FROM clause: {other}")),
    }
}

// ---------------------------------------------------------------------------------------
// Projection expansion, alias substitution & __jcol_* rewriting
// ---------------------------------------------------------------------------------------

fn expand_joined_projection(items: &[SelectItem], scope: &ColScope) -> R<Vec<(Expr, String)>> {
    let mut out = Vec::new();
    for item in items {
        match item {
            SelectItem::Wildcard(opts) => {
                let except = wildcard_except(opts);
                for b in &scope.bindings {
                    if b.in_star_wildcard && !except.contains(&b.display_name.to_ascii_lowercase())
                    {
                        out.push((
                            Expr::Identifier(Ident::new(&b.internal_name)),
                            b.display_name.clone(),
                        ));
                    }
                }
            }
            SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::ObjectName(obj),
                opts,
            ) => {
                let parts: Vec<Ident> =
                    obj.0.iter().filter_map(|p| p.as_ident().cloned()).collect();
                if parts.is_empty() || !scope.has_matching_rel(&parts) {
                    return Err(format!("missing FROM-clause entry for qualifier '{obj}'"));
                }
                let except = wildcard_except(opts);
                for b in &scope.bindings {
                    if b.wildcard_aliases.iter().any(|r| r.matches_parts(&parts))
                        && !except.contains(&b.display_name.to_ascii_lowercase())
                    {
                        out.push((
                            Expr::Identifier(Ident::new(&b.internal_name)),
                            b.display_name.clone(),
                        ));
                    }
                }
            }
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::Expr(_), _) => {
                return Err("qualified wildcard expression is not supported".into());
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
                out.push((expr.clone(), name));
            }
        }
    }
    if out.is_empty() {
        return Err("SELECT list cannot be empty".into());
    }
    Ok(out)
}

fn subst_aliases_joined(e: &mut Expr, aliases: &HashMap<String, Expr>, scope: &ColScope) {
    let mut visited = HashSet::new();
    subst_aliases_joined_rec(e, aliases, scope, &mut visited);
}

fn subst_aliases_joined_rec(
    e: &mut Expr,
    aliases: &HashMap<String, Expr>,
    scope: &ColScope,
    visited: &mut HashSet<String>,
) {
    walk_expr_pre_mut(e, &mut |node| {
        if let Expr::Identifier(id) = node {
            let k = id.value.to_ascii_lowercase();
            if !scope.has_unqualified(&k) && !visited.contains(&k) {
                if let Some(rep) = aliases.get(&k) {
                    *node = rep.clone();
                    visited.insert(k.clone());
                    subst_aliases_joined_rec(node, aliases, scope, visited);
                    visited.remove(&k);
                    return false;
                }
            }
        }
        true
    });
}

fn subst_aliases_joined_except_grouping(
    e: &mut Expr,
    aliases: &HashMap<String, Expr>,
    scope: &ColScope,
) {
    let mut visited = HashSet::new();
    subst_aliases_joined_except_grouping_rec(e, aliases, scope, &mut visited);
}

fn subst_aliases_joined_except_grouping_rec(
    e: &mut Expr,
    aliases: &HashMap<String, Expr>,
    scope: &ColScope,
    visited: &mut HashSet<String>,
) {
    walk_expr_pre_mut(e, &mut |node| {
        if let Expr::Function(f) = node {
            if super::is_grouping_call(f) {
                return false;
            }
        }
        if let Expr::Identifier(id) = node {
            let k = id.value.to_ascii_lowercase();
            if !scope.has_unqualified(&k) && !visited.contains(&k) {
                if let Some(rep) = aliases.get(&k) {
                    *node = rep.clone();
                    visited.insert(k.clone());
                    subst_aliases_joined_except_grouping_rec(node, aliases, scope, visited);
                    visited.remove(&k);
                    return false;
                }
            }
        }
        true
    });
}

fn subst_aliases_in_grouping_calls(
    e: &mut Expr,
    aliases: &HashMap<String, Expr>,
    scope: &ColScope,
) {
    walk_expr_pre_mut(e, &mut |node| {
        if let Expr::Function(f) = node {
            if super::is_grouping_call(f) {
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
                            } => subst_aliases_joined(x, aliases, scope),
                            _ => {}
                        }
                    }
                }
                return false;
            }
        }
        true
    });
}

fn rewrite_group_item_joined(
    item: &mut Expr,
    aliases: &HashMap<String, Expr>,
    scope: &ColScope,
) -> R<()> {
    while let Expr::Nested(inner) = item {
        *item = (**inner).clone();
    }
    match item {
        Expr::Rollup(groups) => {
            for grp in groups {
                for leaf in grp {
                    rewrite_group_item_joined(leaf, aliases, scope)?;
                }
            }
            Ok(())
        }
        Expr::Tuple(elems) => {
            for leaf in elems {
                rewrite_group_item_joined(leaf, aliases, scope)?;
            }
            Ok(())
        }
        _ => {
            if !is_positional_int(item) {
                subst_aliases_joined(item, aliases, scope);
                rewrite_expr_jcols(item, scope)?;
            }
            Ok(())
        }
    }
}

fn rewrite_order_expr_aliases(
    e: &mut Expr,
    proj: &[(Expr, String)],
    out_map: &HashMap<String, Option<usize>>,
    aliases: &HashMap<String, Expr>,
    scope: &ColScope,
    is_clickhouse: bool,
    clause_label: &str,
) -> R<()> {
    match e {
        Expr::Function(f) => {
            if super::is_grouping_call(f) {
                if is_clickhouse {
                    subst_aliases_in_grouping_calls(e, aliases, scope);
                }
                return Ok(());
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
                                } => subst_aliases_joined(x, aliases, scope),
                                _ => {}
                            }
                        }
                    }
                    if let Some(filter) = &mut f.filter {
                        subst_aliases_joined(filter, aliases, scope);
                    }
                    if let Some(WindowType::WindowSpec(ws)) = &mut f.over {
                        window::subst_aliases_in_window_spec(ws, &mut |ex| {
                            subst_aliases_joined(ex, aliases, scope);
                        });
                    }
                }
                return Ok(());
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
                            } => subst_aliases_joined(x, aliases, scope),
                            _ => {}
                        }
                    }
                }
                if let Some(filter) = &mut f.filter {
                    subst_aliases_joined(filter, aliases, scope);
                }
                for o in &mut f.within_group {
                    subst_aliases_joined(&mut o.expr, aliases, scope);
                }
                return Ok(());
            }
        }
        Expr::Identifier(id) => {
            let k = id.value.to_ascii_lowercase();
            if is_clickhouse {
                if let Some(slot) = out_map.get(&k) {
                    return match slot {
                        Some(idx) => {
                            *e = proj[*idx].0.clone();
                            Ok(())
                        }
                        None => Err(format!("{clause_label} \"{}\" is ambiguous", id.value)),
                    };
                }
            } else if !scope.has_unqualified(&k) {
                if matches!(out_map.get(&k), Some(None)) {
                    return Err(format!("{clause_label} \"{}\" is ambiguous", id.value));
                }
                if let Some(rep) = aliases.get(&k) {
                    *e = rep.clone();
                    return Ok(());
                }
            }
            return Ok(());
        }
        _ => {}
    }
    for child in expr_children_mut(e) {
        rewrite_order_expr_aliases(
            child,
            proj,
            out_map,
            aliases,
            scope,
            is_clickhouse,
            clause_label,
        )?;
    }
    Ok(())
}

fn rewrite_expr_jcols(e: &mut Expr, scope: &ColScope) -> R<()> {
    let mut err: Option<String> = None;
    walk_expr_pre_mut(e, &mut |node| {
        if err.is_some() {
            return false;
        }
        match node {
            Expr::Identifier(id) => {
                // Skip already-rewritten internal names (e.g. from `*` expansion).
                if scope.by_jcol.contains_key(&id.value) {
                    return false;
                }
                match scope.resolve_unqualified(id) {
                    Ok(b) => {
                        *node = Expr::Identifier(Ident::new(&b.internal_name));
                    }
                    Err(msg) => {
                        err = Some(msg);
                    }
                }
                false
            }
            Expr::CompoundIdentifier(parts) => {
                match scope.resolve_parts(parts) {
                    Ok(b) => {
                        *node = Expr::Identifier(Ident::new(&b.internal_name));
                    }
                    Err(msg) => {
                        err = Some(msg);
                    }
                }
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

fn is_positional_int(e: &Expr) -> bool {
    let mut cur = e;
    while let Expr::Nested(inner) = cur {
        cur = inner;
    }
    match cur {
        Expr::Value(v) => matches!(&v.value, SqlValue::Number(s, _) if s.parse::<usize>().is_ok()),
        Expr::UnaryOp {
            op: sqlparser::ast::UnaryOperator::Minus,
            expr,
        } => {
            let mut inner = expr.as_ref();
            while let Expr::Nested(n) = inner {
                inner = n;
            }
            matches!(inner, Expr::Value(v) if matches!(&v.value, SqlValue::Number(_, _)))
        }
        _ => false,
    }
}

fn rewrite_order_or_limit_by_expr(
    expr: &Expr,
    proj: &[(Expr, String)],
    out_map: &HashMap<String, Option<usize>>,
    aliases: &HashMap<String, Expr>,
    scope: &ColScope,
    is_clickhouse: bool,
    clause_label: &str,
) -> R<Expr> {
    if is_positional_int(expr) {
        return Ok(expr.clone());
    }
    if let Expr::Identifier(id) = super::unwrap_nested(expr) {
        let k = id.value.to_ascii_lowercase();
        if let Some(slot) = out_map.get(&k) {
            return match slot {
                Some(_) => Ok(expr.clone()),
                None => Err(format!("{clause_label} \"{}\" is ambiguous", id.value)),
            };
        }
    }
    let mut cloned = expr.clone();
    rewrite_order_expr_aliases(
        &mut cloned,
        proj,
        out_map,
        aliases,
        scope,
        is_clickhouse,
        clause_label,
    )?;
    rewrite_expr_jcols(&mut cloned, scope)?;
    Ok(cloned)
}

// ---------------------------------------------------------------------------------------
// Predicate splitting, pushdown & column pruning
// ---------------------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum Side {
    Const,
    LeftOnly,
    RightOnly,
    Both,
    OwnOrUnknown,
}

fn split_and_conjuncts(e: &Expr, out: &mut Vec<Expr>) {
    match e {
        Expr::Nested(inner) => split_and_conjuncts(inner, out),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            split_and_conjuncts(left, out);
            split_and_conjuncts(right, out);
        }
        other => out.push(other.clone()),
    }
}

fn combine_and(mut exprs: Vec<Expr>) -> Option<Expr> {
    if exprs.is_empty() {
        return None;
    }
    let first = exprs.remove(0);
    Some(exprs.into_iter().fold(first, |acc, r| Expr::BinaryOp {
        left: Box::new(acc),
        op: BinaryOperator::And,
        right: Box::new(r),
    }))
}

fn classify_expr_side_jcols(
    e: &Expr,
    left_jcols: &BTreeSet<String>,
    right_jcols: &BTreeSet<String>,
) -> Side {
    let mut refs = BTreeSet::new();
    collect_jcol_refs(e, &mut refs);
    if refs.is_empty() {
        return Side::Const;
    }
    let mut in_l = false;
    let mut in_r = false;
    for r in &refs {
        if left_jcols.contains(r) {
            in_l = true;
        } else if right_jcols.contains(r) {
            in_r = true;
        } else {
            return Side::OwnOrUnknown;
        }
    }
    match (in_l, in_r) {
        (true, false) => Side::LeftOnly,
        (false, true) => Side::RightOnly,
        (false, false) => Side::Const,
        (true, true) => Side::Both,
    }
}

fn try_split_equi_key(
    e: &Expr,
    left_jcols: &BTreeSet<String>,
    right_jcols: &BTreeSet<String>,
) -> Option<(Expr, Expr)> {
    let mut cur = e;
    while let Expr::Nested(inner) = cur {
        cur = inner;
    }
    let Expr::BinaryOp {
        left,
        op: BinaryOperator::Eq,
        right,
    } = cur
    else {
        return None;
    };
    let ls = classify_expr_side_jcols(left, left_jcols, right_jcols);
    let rs = classify_expr_side_jcols(right, left_jcols, right_jcols);
    match (ls, rs) {
        (Side::LeftOnly, Side::RightOnly | Side::Const) | (Side::Const, Side::RightOnly) => {
            Some(((**left).clone(), (**right).clone()))
        }
        (Side::RightOnly, Side::LeftOnly | Side::Const) | (Side::Const, Side::LeftOnly) => {
            Some(((**right).clone(), (**left).clone()))
        }
        _ => None,
    }
}

fn push_filter_into_plan(
    plan: &mut FromPlan,
    expr: Expr,
    _strict_temporal: bool,
) -> R<Option<Expr>> {
    match plan {
        FromPlan::Leaf {
            schema,
            col_offset,
            pushed_filters,
            ..
        } => {
            let mut refs = BTreeSet::new();
            collect_jcol_refs(&expr, &mut refs);
            let n_cols = schema.fields().len();
            let all_in_leaf = refs.iter().all(|r| {
                r.strip_prefix("__jcol_")
                    .and_then(|rest| rest.parse::<usize>().ok())
                    .and_then(|idx| idx.checked_sub(*col_offset))
                    .is_some_and(|local_idx| local_idx < n_cols)
            });
            if all_in_leaf {
                pushed_filters.push(expr);
                Ok(None)
            } else {
                Ok(Some(expr))
            }
        }
        FromPlan::Join {
            kind,
            left,
            right,
            equi_keys,
            residual_on,
            post_filters,
            using_cols,
            ..
        } => {
            let mut left_jcols = BTreeSet::new();
            left.collect_output_jcols(&mut left_jcols);
            let mut right_jcols = BTreeSet::new();
            right.collect_output_jcols(&mut right_jcols);

            match classify_expr_side_jcols(&expr, &left_jcols, &right_jcols) {
                Side::OwnOrUnknown => {
                    // References at least one `__jcol_*` not in `left` or `right` (typically this
                    // join's own `using_cols[*].out_internal`). Never push into `Leaf` or
                    // `residual_on`; keep in `post_filters` only if all refs belong to this join's
                    // materialized output.
                    let mut refs = BTreeSet::new();
                    collect_jcol_refs(&expr, &mut refs);
                    let own_using: BTreeSet<&str> =
                        using_cols.iter().map(|u| u.out_internal.as_str()).collect();
                    let all_in_this_join = refs.iter().all(|r| {
                        left_jcols.contains(r)
                            || right_jcols.contains(r)
                            || own_using.contains(r.as_str())
                    });
                    if all_in_this_join {
                        post_filters.push(expr);
                        Ok(None)
                    } else {
                        Ok(Some(expr))
                    }
                }
                Side::LeftOnly => {
                    if let Some(rem) = push_filter_into_plan(left, expr, _strict_temporal)? {
                        post_filters.push(rem);
                    }
                    Ok(None)
                }
                Side::RightOnly => {
                    if *kind == JoinKind::Inner {
                        if let Some(rem) = push_filter_into_plan(right, expr, _strict_temporal)? {
                            post_filters.push(rem);
                        }
                        Ok(None)
                    } else {
                        // Never push WHERE / outer filter below the nullable right side of a LEFT JOIN.
                        Ok(Some(expr))
                    }
                }
                Side::Const => {
                    // Const filter (e.g. WHERE false) stays out of LEFT's ON, runs post-join.
                    Ok(Some(expr))
                }
                Side::Both => {
                    if *kind == JoinKind::Inner {
                        if let Some((l_k, r_k)) =
                            try_split_equi_key(&expr, &left_jcols, &right_jcols)
                        {
                            equi_keys.push((l_k, r_k));
                        } else {
                            residual_on.push(expr);
                        }
                        Ok(None)
                    } else {
                        Ok(Some(expr))
                    }
                }
            }
        }
    }
}

fn collect_jcol_refs(e: &Expr, out: &mut BTreeSet<String>) {
    visit_expr(e, &mut |node| {
        if let Expr::Identifier(id) = node {
            if id.value.starts_with("__jcol_") {
                out.insert(id.value.clone());
            }
        }
        true
    });
}

fn mark_needed_cols(plan: &mut FromPlan, parent_needed: &BTreeSet<String>) {
    match plan {
        FromPlan::Leaf {
            schema,
            col_offset,
            needed_local_cols,
            ..
        } => {
            let mut local = Vec::new();
            for i in 0..schema.fields().len() {
                let jname = format!("__jcol_{}", *col_offset + i);
                if parent_needed.contains(&jname) {
                    local.push(i);
                }
            }
            *needed_local_cols = local;
        }
        FromPlan::Join {
            left,
            right,
            equi_keys,
            residual_on,
            post_filters,
            using_cols,
            out_cols,
            needed_out_jcols,
            ..
        } => {
            let mut out_set = parent_needed.clone();
            for f in post_filters.iter() {
                collect_jcol_refs(f, &mut out_set);
            }
            *needed_out_jcols = out_set.clone();

            let mut child_needed = BTreeSet::new();
            for (l_e, r_e) in equi_keys.iter() {
                collect_jcol_refs(l_e, &mut child_needed);
                collect_jcol_refs(r_e, &mut child_needed);
            }
            for e in residual_on.iter() {
                collect_jcol_refs(e, &mut child_needed);
            }
            for oc in out_cols.iter() {
                if out_set.contains(&oc.internal_name) {
                    match &oc.source {
                        JoinOutSource::Left(j) | JoinOutSource::Right(j) => {
                            child_needed.insert(j.clone());
                        }
                        JoinOutSource::CoalesceLeft { l_internal, .. } => {
                            child_needed.insert(l_internal.clone());
                        }
                    }
                }
            }
            // Note: using_cols' l_internal/r_internal are already in equi_keys, and
            // CoalesceLeft inserts l_internal above when out_internal is needed.
            let _ = using_cols;

            mark_needed_cols(left, &child_needed);
            mark_needed_cols(right, &child_needed);
        }
    }
}

// ---------------------------------------------------------------------------------------
// Plan Execution
// ---------------------------------------------------------------------------------------

fn record_zero_scan_for_plan(plan: &FromPlan, cx: &Ctx) {
    match plan {
        FromPlan::Leaf { source, .. } => {
            if let LeafSource::Table(desc) = source {
                let p_total = desc.parts.len();
                let g_total: usize = desc
                    .parts
                    .iter()
                    .map(|p| p.meta().granule_count as usize)
                    .sum();
                cx.telemetry.record_scan(p_total, p_total, g_total, 0, 0);
            }
        }
        FromPlan::Join { left, right, .. } => {
            record_zero_scan_for_plan(left, cx);
            record_zero_scan_for_plan(right, cx);
        }
    }
}

fn leaf_out_schema(
    schema: &SchemaRef,
    col_offset: usize,
    needed_local_cols: &[usize],
) -> SchemaRef {
    let out_fields: Vec<Field> = needed_local_cols
        .iter()
        .map(|&local_idx| {
            let f = schema.field(local_idx);
            let sk = schema_str_kind(schema, local_idx);
            field_with_str_kind(
                format!("__jcol_{}", col_offset + local_idx),
                f.data_type().clone(),
                sk,
            )
        })
        .collect();
    Arc::new(Schema::new(out_fields))
}

fn explain_from_plan(plan: &FromPlan, record_scans: bool, cx: &Ctx) -> R<RecordBatch> {
    match plan {
        FromPlan::Leaf {
            source,
            schema,
            col_offset,
            pushed_filters,
            needed_local_cols,
            ..
        } => {
            let out_schema = leaf_out_schema(schema, *col_offset, needed_local_cols);
            if record_scans {
                if let LeafSource::Table(desc) = source {
                    let real_filter = combine_and(pushed_filters.to_vec())
                        .map(|f| rewrite_jcols_to_real(&f, *col_offset, schema));
                    let pred = try_prunable_pred(real_filter.as_ref(), desc);
                    let p_total = desc.parts.len();
                    let mut p_pruned = 0usize;
                    let mut g_total = 0usize;
                    let mut g_scanned = 0usize;
                    for part in &desc.parts {
                        let gc = part.meta().granule_count as usize;
                        g_total += gc;
                        let surviving = prune_granules_native(part, pred.as_ref())?.len();
                        if surviving == 0 {
                            p_pruned += 1;
                        } else {
                            g_scanned += surviving;
                        }
                    }
                    cx.telemetry
                        .record_scan(p_total, p_pruned, g_total, g_scanned, 0);
                }
            }
            Ok(RecordBatch::new_empty(out_schema))
        }
        FromPlan::Join {
            kind: _,
            left,
            right,
            equi_keys,
            out_cols,
            needed_out_jcols,
            ..
        } => {
            let left_batch = explain_from_plan(left, record_scans, cx)?;
            let right_batch = explain_from_plan(right, record_scans, cx)?;
            let kept_out_cols: Vec<JoinOutCol> = out_cols
                .iter()
                .filter(|oc| needed_out_jcols.contains(&oc.internal_name))
                .cloned()
                .collect();
            let out_schema = build_out_schema(&left_batch, &right_batch, &kept_out_cols)?;
            for (l_expr, r_expr) in equi_keys {
                let l_cv = eval(l_expr, &left_batch, cx)?;
                let r_cv = eval(r_expr, &right_batch, cx)?;
                let l_arr = l_cv.to_array(0)?;
                let r_arr = r_cv.to_array(0)?;
                coerce_arrays_for_eq(
                    &l_arr,
                    l_cv.str_kind(),
                    &r_arr,
                    r_cv.str_kind(),
                    !cx.dialect.is_clickhouse(),
                )?;
            }
            Ok(RecordBatch::new_empty(out_schema))
        }
    }
}

fn eval_from_plan<'a>(
    plan: &FromPlan,
    early_stop_cap: Option<usize>,
    cx: &'a Ctx,
    workers: usize,
) -> R<(RecordBatch, MemGuard<'a>)> {
    match plan {
        FromPlan::Leaf {
            source,
            schema,
            col_offset,
            pushed_filters,
            needed_local_cols,
            ..
        } => scan_leaf_batch(
            source,
            schema,
            *col_offset,
            pushed_filters,
            needed_local_cols,
            cx,
            workers,
        ),
        FromPlan::Join {
            kind,
            left,
            right,
            equi_keys,
            residual_on,
            post_filters,
            out_cols,
            needed_out_jcols,
            ..
        } => {
            let (left_batch, left_guard) = eval_from_plan(left, None, cx, workers)?;
            let (right_batch, right_guard) = eval_from_plan(right, None, cx, workers)?;

            let kept_out_cols: Vec<JoinOutCol> = out_cols
                .iter()
                .filter(|oc| needed_out_jcols.contains(&oc.internal_name))
                .cloned()
                .collect();

            let cap = if post_filters.is_empty() {
                early_stop_cap
            } else {
                None
            };
            let (batches, out_schema, out_guards) = join_batches_vec(
                *kind,
                &left_batch,
                &right_batch,
                equi_keys,
                residual_on,
                &kept_out_cols,
                cap,
                cx,
                workers,
            )?;
            drop(left_batch);
            drop(left_guard);
            drop(right_batch);
            drop(right_guard);

            let mut joined = if batches.is_empty() {
                RecordBatch::new_empty(out_schema)
            } else {
                concat_all(&batches)?
            };
            let mut joined_guard = MemGuard::from_batch(&cx.budget, &joined)?;
            drop(batches);
            drop(out_guards);

            if let Some(pf) = combine_and(post_filters.clone()) {
                joined = apply_filter(&joined, Some(&pf), cx)?;
                joined_guard.resize(batch_mem_bytes(&joined))?;
            }
            Ok((joined, joined_guard))
        }
    }
}

fn eval_from_plan_batches<'a>(
    plan: &FromPlan,
    early_stop_cap: Option<usize>,
    cx: &'a Ctx,
    workers: usize,
) -> R<(Vec<RecordBatch>, SchemaRef, Vec<MemGuard<'a>>)> {
    match plan {
        FromPlan::Leaf { .. } => {
            let (b, g) = eval_from_plan(plan, early_stop_cap, cx, workers)?;
            let s = b.schema();
            if b.num_rows() == 0 {
                Ok((Vec::new(), s, Vec::new()))
            } else {
                Ok((vec![b], s, vec![g]))
            }
        }
        FromPlan::Join {
            kind,
            left,
            right,
            equi_keys,
            residual_on,
            post_filters,
            out_cols,
            needed_out_jcols,
            ..
        } => {
            let (left_batch, left_guard) = eval_from_plan(left, None, cx, workers)?;
            let (right_batch, right_guard) = eval_from_plan(right, None, cx, workers)?;

            let kept_out_cols: Vec<JoinOutCol> = out_cols
                .iter()
                .filter(|oc| needed_out_jcols.contains(&oc.internal_name))
                .cloned()
                .collect();

            let cap = if post_filters.is_empty() {
                early_stop_cap
            } else {
                None
            };
            let (batches, out_schema, out_guards) = join_batches_vec(
                *kind,
                &left_batch,
                &right_batch,
                equi_keys,
                residual_on,
                &kept_out_cols,
                cap,
                cx,
                workers,
            )?;
            drop(left_batch);
            drop(left_guard);
            drop(right_batch);
            drop(right_guard);

            if let Some(pf) = combine_and(post_filters.clone()) {
                let mut filtered_batches = Vec::with_capacity(batches.len());
                let mut filtered_guards = Vec::with_capacity(batches.len());
                for (b, g) in batches.into_iter().zip(out_guards) {
                    let fb = apply_filter(&b, Some(&pf), cx)?;
                    drop(b);
                    drop(g);
                    if fb.num_rows() > 0 {
                        filtered_guards.push(MemGuard::from_batch(&cx.budget, &fb)?);
                        filtered_batches.push(fb);
                    }
                }
                Ok((filtered_batches, out_schema, filtered_guards))
            } else {
                Ok((batches, out_schema, out_guards))
            }
        }
    }
}

fn rewrite_jcols_to_real(expr: &Expr, col_offset: usize, schema: &Schema) -> Expr {
    let mut out = expr.clone();
    walk_expr_pre_mut(&mut out, &mut |node| {
        if let Expr::Identifier(id) = node {
            if let Some(rest) = id.value.strip_prefix("__jcol_") {
                if let Ok(global_idx) = rest.parse::<usize>() {
                    if let Some(local_idx) = global_idx.checked_sub(col_offset) {
                        if let Some(f) = schema.fields().get(local_idx) {
                            *node = Expr::Identifier(Ident::new(f.name()));
                            return false;
                        }
                    }
                }
            }
        }
        true
    });
    out
}

fn scan_leaf_batch<'a>(
    source: &LeafSource,
    schema: &SchemaRef,
    col_offset: usize,
    pushed_filters: &[Expr],
    needed_local_cols: &[usize],
    cx: &'a Ctx,
    workers: usize,
) -> R<(RecordBatch, MemGuard<'a>)> {
    let out_schema = leaf_out_schema(schema, col_offset, needed_local_cols);

    match source {
        LeafSource::Batch(b) => {
            let mut cur = b.clone();
            if let Some(f) = combine_and(pushed_filters.to_vec()) {
                let real_f = rewrite_jcols_to_real(&f, col_offset, schema);
                cur = apply_filter(&cur, Some(&real_f), cx)?;
            }
            let n = cur.num_rows();
            let out = if out_schema.fields().is_empty() {
                RecordBatch::try_new_with_options(
                    out_schema,
                    vec![],
                    &RecordBatchOptions::new().with_row_count(Some(n)),
                )
                .map_err(ae)?
            } else {
                let cols: Vec<ArrayRef> = needed_local_cols
                    .iter()
                    .map(|&c| cur.column(c).clone())
                    .collect();
                RecordBatch::try_new(out_schema, cols).map_err(ae)?
            };
            let g = MemGuard::from_batch(&cx.budget, &out)?;
            Ok((out, g))
        }
        LeafSource::Table(desc) => {
            let real_filter = combine_and(pushed_filters.to_vec())
                .map(|f| rewrite_jcols_to_real(&f, col_offset, schema));
            let mut scan_set: BTreeSet<usize> = needed_local_cols.iter().copied().collect();
            if let Some(rf) = &real_filter {
                for c in referenced_columns(&[rf], schema) {
                    scan_set.insert(c);
                }
            }
            let scan_cols: Vec<usize> = scan_set.into_iter().collect();
            let needed_positions: Vec<usize> = needed_local_cols
                .iter()
                .map(|c| scan_cols.iter().position(|sc| sc == c).unwrap())
                .collect();

            let input = Input::Table(desc.as_ref());
            let per_worker: Vec<Vec<(RecordBatch, MemGuard<'a>)>> = scan_parallel(
                &input,
                &scan_cols,
                real_filter.as_ref(),
                cx,
                workers,
                Vec::new,
                |acc, b| {
                    let n = b.num_rows();
                    let projected = if out_schema.fields().is_empty() {
                        RecordBatch::try_new_with_options(
                            out_schema.clone(),
                            vec![],
                            &RecordBatchOptions::new().with_row_count(Some(n)),
                        )
                        .map_err(ae)?
                    } else {
                        let arrays: Vec<ArrayRef> = needed_positions
                            .iter()
                            .map(|&pos| b.column(pos).clone())
                            .collect();
                        RecordBatch::try_new(out_schema.clone(), arrays).map_err(ae)?
                    };
                    let g = MemGuard::from_batch(&cx.budget, &projected)?;
                    acc.push((projected, g));
                    Ok(())
                },
            )?;
            let mut all = Vec::new();
            let mut all_guards = Vec::new();
            for v in per_worker {
                for (b, g) in v {
                    all.push(b);
                    all_guards.push(g);
                }
            }
            if all.is_empty() {
                Ok((
                    RecordBatch::new_empty(out_schema),
                    MemGuard::empty(&cx.budget),
                ))
            } else {
                let cat = concat_all(&all)?;
                let cat_guard = MemGuard::from_batch(&cx.budget, &cat)?;
                drop(all);
                drop(all_guards);
                Ok((cat, cat_guard))
            }
        }
    }
}

// ---------------------------------------------------------------------------------------
// Hash Join Kernel
// ---------------------------------------------------------------------------------------

fn build_out_schema(
    left_batch: &RecordBatch,
    right_batch: &RecordBatch,
    out_cols: &[JoinOutCol],
) -> R<SchemaRef> {
    let l_schema = left_batch.schema();
    let r_schema = right_batch.schema();
    let mut fields = Vec::with_capacity(out_cols.len());
    for oc in out_cols {
        let f = match &oc.source {
            JoinOutSource::Left(name) => {
                let idx = l_schema
                    .index_of(name)
                    .map_err(|_| format!("missing left join column {name}"))?;
                let lf = l_schema.field(idx);
                field_with_str_kind(
                    &oc.internal_name,
                    lf.data_type().clone(),
                    schema_str_kind(&l_schema, idx),
                )
            }
            JoinOutSource::Right(name) => {
                let idx = r_schema
                    .index_of(name)
                    .map_err(|_| format!("missing right join column {name}"))?;
                let rf = r_schema.field(idx);
                field_with_str_kind(
                    &oc.internal_name,
                    rf.data_type().clone(),
                    schema_str_kind(&r_schema, idx),
                )
            }
            JoinOutSource::CoalesceLeft { dt, sk, .. } => {
                field_with_str_kind(&oc.internal_name, dt.clone(), *sk)
            }
        };
        fields.push(f);
    }
    Ok(Arc::new(Schema::new(fields)))
}

#[allow(clippy::too_many_arguments)]
fn join_batches_vec<'a>(
    kind: JoinKind,
    left_batch: &RecordBatch,
    right_batch: &RecordBatch,
    equi_keys: &[(Expr, Expr)],
    residual_on: &[Expr],
    out_cols: &[JoinOutCol],
    early_stop_cap: Option<usize>,
    cx: &'a Ctx,
    workers: usize,
) -> R<(Vec<RecordBatch>, SchemaRef, Vec<MemGuard<'a>>)> {
    cx.budget.check_not_cancelled()?;
    let n_l = left_batch.num_rows();
    let n_r = right_batch.num_rows();
    let out_schema = build_out_schema(left_batch, right_batch, out_cols)?;

    // Validate equi-join key types even when one side is empty so type mismatches
    // (e.g. Text = Int32 in Postgres mode) error cleanly while keeping the empty fast-path.
    if (n_l == 0 || n_r == 0) && !equi_keys.is_empty() {
        let empty_l = left_batch.slice(0, 0);
        let empty_r = right_batch.slice(0, 0);
        for (l_expr, r_expr) in equi_keys {
            let l_cv = eval(l_expr, &empty_l, cx)?;
            let r_cv = eval(r_expr, &empty_r, cx)?;
            let l_arr = l_cv.to_array(0)?;
            let r_arr = r_cv.to_array(0)?;
            coerce_arrays_for_eq(
                &l_arr,
                l_cv.str_kind(),
                &r_arr,
                r_cv.str_kind(),
                !cx.dialect.is_clickhouse(),
            )?;
        }
    }

    // Fast path: empty left or cap == 0.
    if n_l == 0 || early_stop_cap == Some(0) {
        return Ok((Vec::new(), out_schema, Vec::new()));
    }

    // Fast path: empty right.
    if n_r == 0 {
        return match kind {
            JoinKind::Inner => Ok((Vec::new(), out_schema, Vec::new())),
            JoinKind::Left => {
                let take_n = early_stop_cap.map_or(n_l, |cap| n_l.min(cap));
                let l_slice = if take_n < n_l {
                    let idx = UInt32Array::from_iter_values(0..take_n as u32);
                    super::take_batch(left_batch, &idx)?
                } else {
                    left_batch.clone()
                };
                let l_schema = l_slice.schema();
                let mut arrays = Vec::with_capacity(out_cols.len());
                for (pos, oc) in out_cols.iter().enumerate() {
                    let arr = match &oc.source {
                        JoinOutSource::Left(name) => {
                            let idx = l_schema.index_of(name).map_err(ae)?;
                            l_slice.column(idx).clone()
                        }
                        JoinOutSource::Right(_) => {
                            arrow::array::new_null_array(out_schema.field(pos).data_type(), take_n)
                        }
                        JoinOutSource::CoalesceLeft { l_internal, dt, sk } => {
                            let idx = l_schema.index_of(l_internal).map_err(ae)?;
                            let src_arr = l_slice.column(idx);
                            let src_sk = schema_str_kind(&l_schema, idx);
                            cast_coalesce_array(
                                src_arr,
                                src_sk,
                                dt,
                                *sk,
                                !cx.dialect.is_clickhouse(),
                            )?
                        }
                    };
                    arrays.push(arr);
                }
                let batch = if arrays.is_empty() {
                    RecordBatch::try_new_with_options(
                        out_schema.clone(),
                        vec![],
                        &RecordBatchOptions::new().with_row_count(Some(take_n)),
                    )
                    .map_err(ae)?
                } else {
                    RecordBatch::try_new(out_schema.clone(), arrays).map_err(ae)?
                };
                let g = MemGuard::from_batch(&cx.budget, &batch)?;
                Ok((vec![batch], out_schema, vec![g]))
            }
        };
    }

    // Evaluate and coerce equi-join keys.
    let mut l_keys = Vec::with_capacity(equi_keys.len());
    let mut r_keys = Vec::with_capacity(equi_keys.len());
    let mut key_types = Vec::with_capacity(equi_keys.len());
    let mut any_null_typed_key = false;
    let mut _keys_guard = MemGuard::empty(&cx.budget);

    for (l_expr, r_expr) in equi_keys {
        let l_cv = eval(l_expr, left_batch, cx)?;
        let r_cv = eval(r_expr, right_batch, cx)?;
        let l_arr = l_cv.to_array(n_l)?;
        let r_arr = r_cv.to_array(n_r)?;
        let (ln, rn, _) = coerce_arrays_for_eq(
            &l_arr,
            l_cv.str_kind(),
            &r_arr,
            r_cv.str_kind(),
            !cx.dialect.is_clickhouse(),
        )?;
        _keys_guard.add(ln.get_array_memory_size() + rn.get_array_memory_size())?;
        if *ln.data_type() == DataType::Null || *rn.data_type() == DataType::Null {
            any_null_typed_key = true;
        }
        key_types.push(ln.data_type().clone());
        l_keys.push(ln);
        r_keys.push(rn);
    }

    // If any key column has DataType::Null, all rows are NULL on that key so NULL = NULL never matches.
    if any_null_typed_key {
        return match kind {
            JoinKind::Inner => Ok((Vec::new(), out_schema, Vec::new())),
            JoinKind::Left => {
                drop(_keys_guard);
                let empty_right = RecordBatch::new_empty(right_batch.schema());
                join_batches_vec(
                    JoinKind::Left,
                    left_batch,
                    &empty_right,
                    &[],
                    &[],
                    out_cols,
                    early_stop_cap,
                    cx,
                    workers,
                )
            }
        };
    }

    // Decide build vs probe side.
    let swapped = kind == JoinKind::Inner && !equi_keys.is_empty() && n_l < n_r;
    let (build_keys, probe_keys, n_build, n_probe) = if swapped {
        (&l_keys, &r_keys, n_l, n_r)
    } else {
        (&r_keys, &l_keys, n_r, n_l)
    };

    // Build hash table if we have equi_keys.
    struct HashIndex {
        conv: RowConverter,
        head: HbHashMap<Vec<u8>, u32>,
        next: Vec<u32>,
    }

    let mut _hash_guard = MemGuard::empty(&cx.budget);
    let hash_index = if !equi_keys.is_empty() {
        let sort_fields: Vec<SortField> = key_types.iter().cloned().map(SortField::new).collect();
        let conv = RowConverter::new(sort_fields).map_err(ae)?;
        let build_rows = conv.convert_columns(build_keys).map_err(ae)?;
        let _build_rows_guard = MemGuard::new(&cx.budget, build_rows.size())?;
        let build_nulls = compute_row_nulls(build_keys, n_build);

        let mut next = vec![u32::MAX; n_build];
        let mut head: HbHashMap<Vec<u8>, u32> = HbHashMap::with_capacity(n_build);
        let mut key_bytes = 0usize;
        _hash_guard.add(
            next.capacity() * std::mem::size_of::<u32>()
                + head.capacity() * (std::mem::size_of::<(Vec<u8>, u32)>() + 1),
        )?;
        for r in (0..n_build).rev() {
            if build_nulls[r] {
                continue;
            }
            let key = build_rows.row(r);
            let kb = key.as_ref();
            if let Some(slot) = head.get_mut(kb) {
                next[r] = *slot;
                *slot = r as u32;
            } else {
                key_bytes += kb.len();
                head.insert(kb.to_vec(), r as u32);
            }
        }
        _hash_guard.add(key_bytes)?;
        Some(HashIndex { conv, head, next })
    } else {
        None
    };

    // Pre-resolve columns needed for `residual_on` evaluation.
    let res_spec = build_residual_spec(residual_on, left_batch, right_batch)?;

    // Build chunk ranges over `0..n_probe`.
    let ranges: Vec<(usize, usize)> = (0..n_probe)
        .step_by(PROBE_CHUNK_ROWS)
        .map(|s| (s, (s + PROBE_CHUNK_ROWS).min(n_probe)))
        .collect();

    let n_workers = workers.min(ranges.len()).max(1);
    let next_chunk = AtomicUsize::new(0);
    let collected = AtomicUsize::new(0);
    let stop_flag = AtomicBool::new(false);

    let per_worker: Vec<R<Vec<(RecordBatch, MemGuard<'a>)>>> = run_parallel(n_workers, |_| {
        let mut batches = Vec::new();
        loop {
            if cx.budget.is_cancelled() {
                return Err(cx
                    .budget
                    .budget_exceeded_error(0, cx.budget.current_bytes()));
            }
            if early_stop_cap.is_some() && stop_flag.load(AtomOrd::Acquire) {
                break;
            }
            let idx = next_chunk.fetch_add(1, AtomOrd::Relaxed);
            if idx >= ranges.len() {
                break;
            }
            let (p_start, p_end) = ranges[idx];
            let chunk_len = p_end - p_start;

            let mut out_l: Vec<u32> = Vec::new();
            let mut out_r: Vec<Option<u32>> = Vec::new();
            let mut left_matched = if kind == JoinKind::Left {
                vec![false; chunk_len]
            } else {
                Vec::new()
            };
            let mut cand_l: Vec<u32> = Vec::new();
            let mut cand_r: Vec<u32> = Vec::new();

            if let Some(ref hi) = hash_index {
                let probe_slice: Vec<ArrayRef> = probe_keys
                    .iter()
                    .map(|c| c.slice(p_start, chunk_len))
                    .collect();
                let probe_rows = hi.conv.convert_columns(&probe_slice).map_err(ae)?;
                let _probe_guard = MemGuard::new(&cx.budget, probe_rows.size())?;
                let probe_nulls = compute_row_nulls(&probe_slice, chunk_len);

                for local_p in 0..chunk_len {
                    if probe_nulls[local_p] {
                        continue;
                    }
                    let p = (p_start + local_p) as u32;
                    if let Some(&first_b) = hi.head.get(probe_rows.row(local_p).as_ref()) {
                        let mut cur = first_b;
                        while cur != u32::MAX {
                            let (l, r) = if swapped { (cur, p) } else { (p, cur) };
                            cand_l.push(l);
                            cand_r.push(r);
                            if cand_l.len() >= RESIDUAL_FLUSH_PAIRS {
                                flush_candidates(
                                    kind,
                                    p_start,
                                    &mut cand_l,
                                    &mut cand_r,
                                    &mut out_l,
                                    &mut out_r,
                                    &mut left_matched,
                                    residual_on,
                                    &res_spec,
                                    left_batch,
                                    right_batch,
                                    cx,
                                )?;
                            }
                            cur = hi.next[cur as usize];
                        }
                    }
                }
            } else {
                // Non-equi / cross join: probe left chunk against all right rows.
                for p in p_start..p_end {
                    for r in 0..n_r {
                        cand_l.push(p as u32);
                        cand_r.push(r as u32);
                        if cand_l.len() >= RESIDUAL_FLUSH_PAIRS {
                            flush_candidates(
                                kind,
                                p_start,
                                &mut cand_l,
                                &mut cand_r,
                                &mut out_l,
                                &mut out_r,
                                &mut left_matched,
                                residual_on,
                                &res_spec,
                                left_batch,
                                right_batch,
                                cx,
                            )?;
                        }
                    }
                }
            }

            flush_candidates(
                kind,
                p_start,
                &mut cand_l,
                &mut cand_r,
                &mut out_l,
                &mut out_r,
                &mut left_matched,
                residual_on,
                &res_spec,
                left_batch,
                right_batch,
                cx,
            )?;

            if kind == JoinKind::Left {
                for local_p in 0..chunk_len {
                    if !left_matched[local_p] {
                        out_l.push((p_start + local_p) as u32);
                        out_r.push(None);
                    }
                }
            }

            if !out_l.is_empty() {
                if let Some(cap) = early_stop_cap {
                    let prev = collected.load(AtomOrd::Acquire);
                    if prev >= cap {
                        stop_flag.store(true, AtomOrd::Release);
                        break;
                    }
                    let rem = cap - prev;
                    if out_l.len() > rem {
                        out_l.truncate(rem);
                        out_r.truncate(rem);
                    }
                    let new_tot = collected.fetch_add(out_l.len(), AtomOrd::AcqRel) + out_l.len();
                    if new_tot >= cap {
                        stop_flag.store(true, AtomOrd::Release);
                    }
                }
                let _idx_guard = MemGuard::new(
                    &cx.budget,
                    out_l.len() * (std::mem::size_of::<u32>() + std::mem::size_of::<Option<u32>>()),
                )?;
                let out_b = materialize_join_output(
                    left_batch,
                    right_batch,
                    out_cols,
                    &out_schema,
                    &out_l,
                    &out_r,
                    cx,
                )?;
                let bg = MemGuard::from_batch(&cx.budget, &out_b)?;
                batches.push((out_b, bg));
            }
        }
        Ok(batches)
    });

    let mut all_batches = Vec::new();
    let mut all_guards = Vec::new();
    for res in per_worker {
        for (b, g) in res? {
            all_batches.push(b);
            all_guards.push(g);
        }
    }
    Ok((all_batches, out_schema, all_guards))
}

fn compute_row_nulls(cols: &[ArrayRef], n: usize) -> Vec<bool> {
    let mut nulls = vec![false; n];
    for c in cols {
        if *c.data_type() == DataType::Null {
            nulls.fill(true);
            break;
        }
        if c.null_count() > 0 {
            for (i, flag) in nulls.iter_mut().enumerate() {
                if !*flag && c.is_null(i) {
                    *flag = true;
                }
            }
        }
    }
    nulls
}

struct ResidualColSpec {
    from_left: bool,
    col_idx: usize,
    name: String,
    dt: DataType,
    sk: StrKind,
}

struct ResidualSpec {
    cols: Vec<ResidualColSpec>,
    schema: SchemaRef,
}

fn build_residual_spec(
    residual_on: &[Expr],
    left_batch: &RecordBatch,
    right_batch: &RecordBatch,
) -> R<ResidualSpec> {
    if residual_on.is_empty() {
        return Ok(ResidualSpec {
            cols: vec![],
            schema: Arc::new(Schema::empty()),
        });
    }
    let mut needed = BTreeSet::new();
    for e in residual_on {
        collect_jcol_refs(e, &mut needed);
    }
    let l_schema = left_batch.schema();
    let r_schema = right_batch.schema();
    let mut cols = Vec::with_capacity(needed.len());
    let mut fields = Vec::with_capacity(needed.len());
    for jname in needed {
        if let Ok(idx) = l_schema.index_of(&jname) {
            let f = l_schema.field(idx);
            let sk = schema_str_kind(&l_schema, idx);
            fields.push(field_with_str_kind(&jname, f.data_type().clone(), sk));
            cols.push(ResidualColSpec {
                from_left: true,
                col_idx: idx,
                name: jname,
                dt: f.data_type().clone(),
                sk,
            });
        } else if let Ok(idx) = r_schema.index_of(&jname) {
            let f = r_schema.field(idx);
            let sk = schema_str_kind(&r_schema, idx);
            fields.push(field_with_str_kind(&jname, f.data_type().clone(), sk));
            cols.push(ResidualColSpec {
                from_left: false,
                col_idx: idx,
                name: jname,
                dt: f.data_type().clone(),
                sk,
            });
        } else {
            return Err(format!("unknown residual ON column '{jname}'"));
        }
    }
    let _ = cols.iter().map(|c| (&c.name, &c.dt, c.sk));
    Ok(ResidualSpec {
        cols,
        schema: Arc::new(Schema::new(fields)),
    })
}

#[allow(clippy::too_many_arguments)]
fn flush_candidates(
    kind: JoinKind,
    p_start: usize,
    cand_l: &mut Vec<u32>,
    cand_r: &mut Vec<u32>,
    out_l: &mut Vec<u32>,
    out_r: &mut Vec<Option<u32>>,
    left_matched: &mut [bool],
    residual_on: &[Expr],
    res_spec: &ResidualSpec,
    left_batch: &RecordBatch,
    right_batch: &RecordBatch,
    cx: &Ctx,
) -> R<()> {
    if cand_l.is_empty() {
        return Ok(());
    }
    let n = cand_l.len();
    if residual_on.is_empty() {
        for (&l, &r) in cand_l.iter().zip(cand_r.iter()) {
            out_l.push(l);
            out_r.push(Some(r));
            if kind == JoinKind::Left {
                left_matched[(l as usize) - p_start] = true;
            }
        }
    } else {
        let cand_batch = if res_spec.cols.is_empty() {
            RecordBatch::try_new_with_options(
                res_spec.schema.clone(),
                vec![],
                &RecordBatchOptions::new().with_row_count(Some(n)),
            )
            .map_err(ae)?
        } else {
            let l_idx = UInt32Array::from_iter_values(cand_l.iter().copied());
            let r_idx = UInt32Array::from_iter_values(cand_r.iter().copied());
            let mut arrays = Vec::with_capacity(res_spec.cols.len());
            for rc in &res_spec.cols {
                let arr = if rc.from_left {
                    kernels::take::take(left_batch.column(rc.col_idx).as_ref(), &l_idx, None)
                        .map_err(ae)?
                } else {
                    kernels::take::take(right_batch.column(rc.col_idx).as_ref(), &r_idx, None)
                        .map_err(ae)?
                };
                arrays.push(arr);
            }
            RecordBatch::try_new(res_spec.schema.clone(), arrays).map_err(ae)?
        };

        let mut combined_mask: Option<BooleanArray> = None;
        for expr in residual_on {
            let m = bool_mask(&eval(expr, &cand_batch, cx)?, n)?;
            combined_mask = Some(match combined_mask {
                None => m,
                Some(prev) => kernels::boolean::and(&prev, &m).map_err(ae)?,
            });
        }
        let mask = combined_mask.unwrap();
        for k in 0..n {
            if mask.is_valid(k) && mask.value(k) {
                let l = cand_l[k];
                let r = cand_r[k];
                out_l.push(l);
                out_r.push(Some(r));
                if kind == JoinKind::Left {
                    left_matched[(l as usize) - p_start] = true;
                }
            }
        }
    }
    cand_l.clear();
    cand_r.clear();
    Ok(())
}

fn cast_coalesce_array(
    arr: &ArrayRef,
    src_sk: StrKind,
    dt: &DataType,
    dst_sk: StrKind,
    strict_temporal: bool,
) -> R<ArrayRef> {
    if is_str(dt) {
        if *arr.data_type() == DataType::Utf8 && src_sk == dst_sk {
            return Ok(arr.clone());
        }
        return apply_str_cast(arr, src_sk, dst_sk, None);
    }
    cast_arr_mode(arr, dt, strict_temporal)
}

fn materialize_join_output(
    left_batch: &RecordBatch,
    right_batch: &RecordBatch,
    out_cols: &[JoinOutCol],
    out_schema: &SchemaRef,
    out_l: &[u32],
    out_r: &[Option<u32>],
    cx: &Ctx,
) -> R<RecordBatch> {
    let n = out_l.len();
    if out_cols.is_empty() {
        return RecordBatch::try_new_with_options(
            out_schema.clone(),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(n)),
        )
        .map_err(ae);
    }
    let l_schema = left_batch.schema();
    let r_schema = right_batch.schema();
    let l_take = UInt32Array::from_iter_values(out_l.iter().copied());
    let r_take = UInt32Array::from(out_r.to_vec());

    let mut arrays = Vec::with_capacity(out_cols.len());
    for oc in out_cols {
        let arr = match &oc.source {
            JoinOutSource::Left(name) => {
                let idx = l_schema.index_of(name).map_err(ae)?;
                kernels::take::take(left_batch.column(idx).as_ref(), &l_take, None).map_err(ae)?
            }
            JoinOutSource::Right(name) => {
                let idx = r_schema.index_of(name).map_err(ae)?;
                kernels::take::take(right_batch.column(idx).as_ref(), &r_take, None).map_err(ae)?
            }
            JoinOutSource::CoalesceLeft { l_internal, dt, sk } => {
                let idx = l_schema.index_of(l_internal).map_err(ae)?;
                let taken = kernels::take::take(left_batch.column(idx).as_ref(), &l_take, None)
                    .map_err(ae)?;
                let src_sk = schema_str_kind(&l_schema, idx);
                cast_coalesce_array(&taken, src_sk, dt, *sk, !cx.dialect.is_clickhouse())?
            }
        };
        arrays.push(arr);
    }
    RecordBatch::try_new(out_schema.clone(), arrays).map_err(ae)
}

#[cfg(test)]
pub(crate) fn split_pushdown_for_test(
    sql: &str,
    catalog: &CatalogMap,
    dialect: crate::dialect::SqlDialect,
) -> R<(
    std::collections::BTreeMap<usize, Vec<String>>,
    Option<String>,
)> {
    let query = crate::dialect::parse_query(sql, dialect)?;
    let sqlparser::ast::SetExpr::Select(select) = query.body.as_ref() else {
        return Err("expected SELECT".into());
    };
    let cx = Ctx {
        dialect,
        now_us: 0,
        subq: HashMap::new(),
        budget: Arc::new(super::budget::MemoryBudget::new(None)),
        telemetry: Arc::new(super::budget::GenericTelemetry::new()),
        explain_only: false,
    };
    let ctes = HashMap::new();
    let mut next_leaf = 0;
    let mut next_col = 0;
    let (mut root_plan, scope) = build_from_list(
        &select.from,
        catalog,
        &ctes,
        &cx,
        1,
        &mut next_leaf,
        &mut next_col,
    )?;
    let raw_proj = expand_joined_projection(&select.projection, &scope)?;
    let aliases = collect_alias_map(&raw_proj);
    let mut where_expr = select.selection.clone();
    if let Some(pre) = &select.prewhere {
        where_expr = Some(match where_expr {
            Some(w) => Expr::BinaryOp {
                left: Box::new(pre.clone()),
                op: BinaryOperator::And,
                right: Box::new(w),
            },
            None => pre.clone(),
        });
    }
    if let Some(we) = &mut where_expr {
        subst_aliases_joined(we, &aliases, &scope);
        rewrite_expr_jcols(we, &scope)?;
    }
    let mut residual_where = Vec::new();
    if let Some(we) = where_expr {
        let mut conjuncts = Vec::new();
        split_and_conjuncts(&we, &mut conjuncts);
        for c in conjuncts {
            if let Some(rem) = push_filter_into_plan(&mut root_plan, c, !dialect.is_clickhouse())? {
                residual_where.push(rem);
            }
        }
    }
    use std::collections::BTreeMap;
    fn collect_leaf_filters(plan: &FromPlan, out: &mut BTreeMap<usize, Vec<String>>) {
        match plan {
            FromPlan::Leaf {
                leaf_id,
                schema,
                col_offset,
                pushed_filters,
                ..
            } => {
                let fs = pushed_filters
                    .iter()
                    .map(|f| rewrite_jcols_to_real(f, *col_offset, schema).to_string())
                    .collect();
                out.insert(*leaf_id, fs);
            }
            FromPlan::Join { left, right, .. } => {
                collect_leaf_filters(left, out);
                collect_leaf_filters(right, out);
            }
        }
    }
    let mut leaf_filters = BTreeMap::new();
    collect_leaf_filters(&root_plan, &mut leaf_filters);
    let res_str = combine_and(residual_where).map(|e| e.to_string());
    Ok((leaf_filters, res_str))
}
