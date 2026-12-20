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
pub(crate) mod expr;
pub(crate) mod time;

use std::{
    collections::{BTreeSet, HashMap},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use arrow::{
    array::{Array, ArrayRef, AsArray, BooleanArray, StringArray, UInt32Array},
    compute::kernels::{self, sort},
    datatypes::{DataType, Field, Schema, SchemaRef},
    record_batch::{RecordBatch, RecordBatchOptions},
    row::{RowConverter, SortField},
};
use serde_json::Value;
use sqlparser::ast::{
    BinaryOperator, Distinct, Expr, GroupByExpr, Ident, LimitClause, OrderByKind, Query, Select,
    SelectItem, SelectItemQualifiedWildcardKind, SetExpr, SetOperator, SetQuantifier, TableFactor,
    Value as SqlValue, WildcardAdditionalOptions,
};

use self::{
    agg::{canon_args, make_acc, parse_agg, Acc, AggFn, AggSpec},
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
        serialize_batch_to_json,
    },
    format_v2::{ColType, ColTypeExt},
    provider_v2::V2TableDesc,
};

const GRANULES_PER_CHUNK: usize = 8;

/// Execute a normalized `Query` against `desc` and serialize the output rows to JSON.
pub(crate) fn execute_query(
    query: &Query,
    desc: &V2TableDesc,
    dialect: SqlDialect,
    workers: usize,
) -> R<Vec<Value>> {
    let now_us = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0);
    let cx = Ctx {
        dialect,
        now_us,
        subq: HashMap::new(),
    };
    let ctes = HashMap::new();
    let batch = eval_query(
        query,
        desc,
        &ctes,
        &cx,
        workers.clamp(1, crate::MAX_QUERY_WORKERS),
    )?;
    if batch.num_rows() > crate::exec_v2::MAX_RESULT_ROWS {
        return Err(format!(
            "query returned {} rows, exceeding the {} row limit (add LIMIT or aggregate)",
            batch.num_rows(),
            crate::exec_v2::MAX_RESULT_ROWS
        ));
    }
    serialize_batch_to_json(&batch)
}

#[derive(Clone)]
enum Input<'a> {
    Table(&'a V2TableDesc),
    Batch(RecordBatch),
}

impl Input<'_> {
    fn schema(&self) -> SchemaRef {
        match self {
            Input::Table(d) => tagged_table_schema(d),
            Input::Batch(b) => b.schema(),
        }
    }
}

fn tagged_table_schema(desc: &V2TableDesc) -> SchemaRef {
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

fn eval_query(
    query: &Query,
    desc: &V2TableDesc,
    outer_ctes: &HashMap<String, RecordBatch>,
    cx: &Ctx,
    workers: usize,
) -> R<RecordBatch> {
    if query.fetch.is_some() || !query.locks.is_empty() {
        return Err("FETCH / locking clauses are not supported".into());
    }
    let mut ctes = outer_ctes.clone();
    if let Some(with) = &query.with {
        if with.recursive {
            return Err("WITH RECURSIVE is not supported".into());
        }
        for cte in &with.cte_tables {
            let name = cte.alias.name.value.to_ascii_lowercase();
            let b = eval_query(&cte.query, desc, &ctes, cx, workers)?;
            ctes.insert(name, b);
        }
    }
    // Pre-compute uncorrelated subqueries appearing in expressions at this query level.
    let mut subq = HashMap::new();
    collect_subqueries(query, desc, &ctes, cx, workers, &mut subq)?;
    let local_cx = Ctx {
        dialect: cx.dialect,
        now_us: cx.now_us,
        subq,
    };

    let (mut batch, extra) = match query.body.as_ref() {
        SetExpr::Select(s) => eval_select(s, query, desc, &ctes, &local_cx, workers)?,
        SetExpr::Query(inner) => (eval_query(inner, desc, &ctes, &local_cx, workers)?, None),
        SetExpr::SetOperation {
            op,
            set_quantifier,
            left,
            right,
        } => {
            if !matches!(op, SetOperator::Union) {
                return Err(format!("set operator {op} is not supported yet"));
            }
            let l = eval_setexpr(left, desc, &ctes, &local_cx, workers)?;
            let r = eval_setexpr(right, desc, &ctes, &local_cx, workers)?;
            let mut combined = union_batches(l, r)?;
            if !matches!(
                set_quantifier,
                SetQuantifier::All | SetQuantifier::AllByName
            ) {
                combined = distinct_batch(&combined)?;
            }
            (combined, None)
        }
        other => return Err(format!("unsupported query body: {other}")),
    };

    // For non-SELECT bodies (or SELECTs without pre-evaluated ORDER BY extras), handle
    // ORDER BY / LIMIT BY / LIMIT / OFFSET here.
    let mut order_src = extra.unwrap_or_else(|| batch.clone());
    if let Some(ob) = &query.order_by {
        let idx = sort_indices(&order_src, &batch, ob, &local_cx)?;
        batch = take_batch(&batch, &idx)?;
        order_src = take_batch(&order_src, &idx)?;
    }

    if let Some(lc) = &query.limit_clause {
        match lc {
            LimitClause::LimitOffset {
                limit,
                offset,
                limit_by,
            } => {
                let lim = match limit {
                    Some(e) => Some(const_usize(e, &local_cx)?),
                    None => None,
                };
                let off = match offset {
                    Some(o) => const_usize(&o.value, &local_cx)?,
                    None => 0,
                };
                if !limit_by.is_empty() {
                    let per = lim.ok_or("LIMIT ... BY requires a numeric limit")?;
                    batch = apply_limit_by(&batch, &order_src, limit_by, per, off, &local_cx)?;
                } else {
                    batch = slice_batch(&batch, off, lim);
                }
            }
            LimitClause::OffsetCommaLimit { offset, limit } => {
                let off = const_usize(offset, &local_cx)?;
                let lim = const_usize(limit, &local_cx)?;
                batch = slice_batch(&batch, off, Some(lim));
            }
        }
    }

    Ok(batch)
}

fn eval_setexpr(
    se: &SetExpr,
    desc: &V2TableDesc,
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
    eval_query(&q, desc, ctes, cx, workers)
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

fn collect_subqueries(
    query: &Query,
    desc: &V2TableDesc,
    ctes: &HashMap<String, RecordBatch>,
    cx: &Ctx,
    workers: usize,
    out: &mut HashMap<String, SubqVal>,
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
        if let Some(e) = &s.prewhere {
            collect_expr_subqueries(e, &mut found);
        }
        if let Some(e) = &s.selection {
            collect_expr_subqueries(e, &mut found);
        }
        if let GroupByExpr::Expressions(v, _) = &s.group_by {
            for e in v {
                collect_expr_subqueries(e, &mut found);
            }
        }
        if let Some(e) = &s.having {
            collect_expr_subqueries(e, &mut found);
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
        let key = sq.to_string();
        if out.contains_key(&key) {
            continue;
        }
        let b = eval_query(&sq, desc, ctes, cx, workers)?;
        if b.num_columns() != 1 {
            return Err("subquery must return exactly one column".into());
        }
        let col = b.column(0).clone();
        let sk = schema_str_kind(b.schema_ref(), 0);
        if is_set {
            out.insert(
                key,
                SubqVal::Set(Arc::new(InSet::from_array_with_kind(&col, sk)?)),
            );
        } else {
            if b.num_rows() > 1 {
                return Err("scalar subquery returned more than one row".into());
            }
            let val = if b.num_rows() == 0 {
                arrow::array::new_null_array(col.data_type(), 1)
            } else {
                col.slice(0, 1)
            };
            out.insert(key, SubqVal::Scalar(val, sk));
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------
// SELECT evaluation
// ---------------------------------------------------------------------------------------

fn limit_by_exprs(query: &Query) -> &[Expr] {
    match &query.limit_clause {
        Some(LimitClause::LimitOffset { limit_by, .. }) => limit_by.as_slice(),
        _ => &[],
    }
}

fn unquote_ident(ident: &Ident) -> String {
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
    if let GroupByExpr::Expressions(v, _) = &select.group_by {
        for e in v {
            scope.validate_expr(e)?;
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
    Ok(())
}

fn eval_select(
    select: &Select,
    query: &Query,
    desc: &V2TableDesc,
    ctes: &HashMap<String, RecordBatch>,
    cx: &Ctx,
    workers: usize,
) -> R<(RecordBatch, Option<RecordBatch>)> {
    if select.top.is_some()
        || select.into.is_some()
        || select.qualify.is_some()
        || !select.lateral_views.is_empty()
    {
        return Err("TOP / INTO / QUALIFY / LATERAL VIEW are not supported".into());
    }

    // Resolve FROM source (optional -> 1 dummy row for `SELECT 1 + 1`).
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
        if select.from.len() != 1 || !select.from[0].joins.is_empty() {
            return Err("JOINs and multi-table FROM are not supported yet".into());
        }
        match &select.from[0].relation {
            TableFactor::Table { name, alias, .. } => {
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
                } else if tbl_lc.eq_ignore_ascii_case(&desc.name) {
                    Input::Table(desc)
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
            } => (
                Input::Batch(eval_query(subquery, desc, ctes, cx, workers)?),
                QualScope {
                    has_from: true,
                    is_cte: true,
                    from_schema: None,
                    tbl_name: None,
                    from_alias: alias.as_ref().map(|a| unquote_ident(&a.name)),
                },
            ),
            other => return Err(format!("unsupported FROM clause: {other}")),
        }
    };

    validate_select_qualifiers(select, query, &qual_scope)?;

    let schema = input.schema();
    let proj = expand_projection(&select.projection, &schema)?;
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
        substitute_aliases(fe, &aliases, &schema);
    }

    let has_agg = proj.iter().any(|(e, _)| contains_agg(e))
        || select.having.as_ref().is_some_and(contains_agg);
    let (group_exprs, has_group) = match &select.group_by {
        GroupByExpr::Expressions(v, mods) => {
            if !mods.is_empty() {
                return Err("GROUP BY WITH ROLLUP/CUBE/TOTALS is not supported yet".into());
            }
            (v.clone(), !v.is_empty())
        }
        GroupByExpr::All(mods) => {
            if !mods.is_empty() {
                return Err("GROUP BY ALL WITH modifiers is not supported yet".into());
            }
            let keys: Vec<Expr> = proj
                .iter()
                .filter(|(e, _)| !contains_agg(e))
                .map(|(e, _)| e.clone())
                .collect();
            (keys, true)
        }
    };

    let limit_by = limit_by_exprs(query);
    let (mut batch, extra) = if has_group || has_agg {
        exec_grouped(
            &input,
            filter_expr.as_ref(),
            &proj,
            &group_exprs,
            select.having.as_ref(),
            query.order_by.as_ref(),
            limit_by,
            &aliases,
            cx,
            workers,
        )?
    } else {
        exec_project(
            &input,
            filter_expr.as_ref(),
            &proj,
            query.order_by.as_ref(),
            limit_by,
            &aliases,
            cx,
            workers,
        )?
    };

    if let Some(d) = &select.distinct {
        match d {
            Distinct::Distinct => {
                batch = distinct_batch(&batch)?;
                return Ok((batch, None));
            }
            Distinct::All => {}
            Distinct::On(_) => return Err("DISTINCT ON is not supported yet".into()),
        }
    }

    Ok((batch, extra))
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

fn wildcard_except(opts: &WildcardAdditionalOptions) -> BTreeSet<String> {
    let mut s = BTreeSet::new();
    if let Some(ex) = &opts.opt_except {
        s.insert(ex.first_element.value.to_ascii_lowercase());
        for i in &ex.additional_elements {
            s.insert(i.value.to_ascii_lowercase());
        }
    }
    s
}

fn default_col_name(e: &Expr) -> String {
    match e {
        Expr::Identifier(i) => i.value.clone(),
        Expr::CompoundIdentifier(v) => v.last().map(|i| i.value.clone()).unwrap_or_default(),
        other => other.to_string(),
    }
}

fn collect_alias_map(proj: &[(Expr, String)]) -> HashMap<String, Expr> {
    let mut m = HashMap::new();
    for (e, name) in proj {
        m.entry(name.to_ascii_lowercase())
            .or_insert_with(|| e.clone());
    }
    m
}

/// Replace alias references (identifiers not present in `schema`) with their SELECT expressions.
fn substitute_aliases(e: &mut Expr, aliases: &HashMap<String, Expr>, schema: &Schema) {
    walk_expr_pre_mut(e, &mut |node| {
        if let Expr::Identifier(id) = node {
            let k = id.value.to_ascii_lowercase();
            if find_col(schema, &k).is_none() {
                if let Some(rep) = aliases.get(&k) {
                    *node = rep.clone();
                    return false;
                }
            }
        }
        true
    });
}

fn contains_agg(e: &Expr) -> bool {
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

fn referenced_columns(exprs: &[&Expr], schema: &Schema) -> Vec<usize> {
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

fn try_prunable_pred(filter: Option<&Expr>, desc: &V2TableDesc) -> Option<NativePred> {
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
fn scan_parallel<T: Send>(
    input: &Input<'_>,
    col_indices: &[usize],
    filter: Option<&Expr>,
    cx: &Ctx,
    workers: usize,
    make_state: impl Fn() -> T + Sync,
    step: impl Fn(&mut T, &RecordBatch) -> R<()> + Sync,
) -> R<Vec<T>> {
    match input {
        Input::Batch(b) => {
            let mut st = make_state();
            let filtered = apply_filter(b, filter, cx)?;
            if filtered.num_rows() > 0 {
                step(&mut st, &filtered)?;
            }
            Ok(vec![st])
        }
        Input::Table(desc) => {
            let pred = try_prunable_pred(filter, desc);
            let pg_oids = desc.pg_oids_from_parts();
            let mut chunks: Vec<(usize, Vec<usize>)> = Vec::new();
            for (p_idx, part) in desc.parts.iter().enumerate() {
                let granules = prune_granules_native(part, pred.as_ref())?;
                for ch in granules.chunks(GRANULES_PER_CHUNK) {
                    chunks.push((p_idx, ch.to_vec()));
                }
            }
            if chunks.is_empty() {
                return Ok(vec![make_state()]);
            }
            let n_workers = workers.min(chunks.len()).max(1);
            let next = std::sync::atomic::AtomicUsize::new(0);
            let results: Vec<R<T>> = run_parallel(n_workers, |_| {
                let mut st = make_state();
                loop {
                    let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if i >= chunks.len() {
                        break;
                    }
                    let (p_idx, ref grans) = chunks[i];
                    let raw = desc.parts[p_idx].read_granules_batch(col_indices, grans)?;
                    let raw = tag_batch_pg_oids(raw, col_indices, &pg_oids)?;
                    let filtered = apply_filter(&raw, filter, cx)?;
                    if filtered.num_rows() > 0 {
                        step(&mut st, &filtered)?;
                    }
                }
                Ok(st)
            });
            results.into_iter().collect()
        }
    }
}

fn apply_filter(b: &RecordBatch, filter: Option<&Expr>, cx: &Ctx) -> R<RecordBatch> {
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
fn exec_project(
    input: &Input<'_>,
    filter: Option<&Expr>,
    proj: &[(Expr, String)],
    order_by: Option<&sqlparser::ast::OrderBy>,
    limit_by: &[Expr],
    aliases: &HashMap<String, Expr>,
    cx: &Ctx,
    workers: usize,
) -> R<(RecordBatch, Option<RecordBatch>)> {
    let schema = input.schema();
    // Collect any extra ORDER BY / LIMIT BY expressions that reference source columns (not output aliases).
    let out_names: BTreeSet<String> = proj.iter().map(|(_, n)| n.to_ascii_lowercase()).collect();
    let mut extra_exprs: Vec<(Expr, String)> = Vec::new();
    if let Some(ob) = order_by {
        if let OrderByKind::Expressions(list) = &ob.kind {
            for (i, o) in list.iter().enumerate() {
                if !expr_uses_only(&o.expr, &out_names) {
                    let mut ex = o.expr.clone();
                    substitute_aliases(&mut ex, aliases, &schema);
                    extra_exprs.push((ex, format!("__ord_{i}")));
                }
            }
        }
    }
    for (i, e) in limit_by.iter().enumerate() {
        if !expr_uses_only(e, &out_names) {
            let mut ex = e.clone();
            substitute_aliases(&mut ex, aliases, &schema);
            extra_exprs.push((ex, format!("__lby_{i}")));
        }
    }

    let mut all_exprs: Vec<&Expr> = proj.iter().map(|(e, _)| e).collect();
    all_exprs.extend(extra_exprs.iter().map(|(e, _)| e));
    if let Some(f) = filter {
        all_exprs.push(f);
    }
    let cols = referenced_columns(&all_exprs, &schema);

    let per_worker: Vec<Vec<(RecordBatch, Option<RecordBatch>)>> =
        scan_parallel(input, &cols, filter, cx, workers, Vec::new, |acc, b| {
            let out_b = eval_projection_batch(proj, b, cx)?;
            let ext_b = if extra_exprs.is_empty() {
                None
            } else {
                let mut combined = proj.to_vec();
                combined.extend(extra_exprs.iter().cloned());
                Some(eval_projection_batch(&combined, b, cx)?)
            };
            acc.push((out_b, ext_b));
            Ok(())
        })?;

    let mut out_batches = Vec::new();
    let mut ext_batches = Vec::new();
    for v in per_worker {
        for (o, e) in v {
            out_batches.push(o);
            if let Some(e) = e {
                ext_batches.push(e);
            }
        }
    }
    let out = if out_batches.is_empty() {
        let empty_in = RecordBatch::new_empty(schema);
        eval_projection_batch(proj, &empty_in, cx)?
    } else {
        concat_all(&out_batches)?
    };
    let ext = if ext_batches.is_empty() {
        None
    } else {
        Some(concat_all(&ext_batches)?)
    };
    Ok((out, ext))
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

fn expr_uses_only(e: &Expr, names: &BTreeSet<String>) -> bool {
    let mut ok = true;
    visit_expr(e, &mut |node| {
        if let Some(id) = ident_name(node) {
            if !names.contains(&id.to_ascii_lowercase()) {
                ok = false;
                return false;
            }
        }
        true
    });
    ok
}

// ---------------------------------------------------------------------------------------
// Grouped / aggregated SELECT
// ---------------------------------------------------------------------------------------

struct GroupState {
    /// Serialized group key bytes -> group id.
    index: hashbrown::HashMap<Vec<u8>, u32>,
    /// Key bytes in group-id order.
    keys: Vec<Vec<u8>>,
    /// Lazily-created `RowConverter` once the key data types are known from the first batch.
    key_types: Option<Vec<DataType>>,
    key_kinds: Option<Vec<StrKind>>,
    /// Longest untrimmed representative per group id for `Bpchar` group keys.
    key_reps: Vec<Vec<Option<String>>>,
    accs: Option<Vec<Box<dyn Acc>>>,
}

impl GroupState {
    fn new() -> Self {
        Self {
            index: hashbrown::HashMap::new(),
            keys: Vec::new(),
            key_types: None,
            key_kinds: None,
            key_reps: Vec::new(),
            accs: None,
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn exec_grouped(
    input: &Input<'_>,
    filter: Option<&Expr>,
    proj: &[(Expr, String)],
    raw_group_keys: &[Expr],
    having: Option<&Expr>,
    order_by: Option<&sqlparser::ast::OrderBy>,
    limit_by: &[Expr],
    aliases: &HashMap<String, Expr>,
    cx: &Ctx,
    workers: usize,
) -> R<(RecordBatch, Option<RecordBatch>)> {
    let schema = input.schema();

    // 1. Resolve GROUP BY expressions (ordinals `GROUP BY 1` / `(1)` and SELECT aliases).
    fn unwrap_parens(mut e: &Expr) -> &Expr {
        while let Expr::Nested(inner) = e {
            e = inner;
        }
        e
    }
    let mut group_keys = Vec::with_capacity(raw_group_keys.len());
    for g in raw_group_keys {
        match unwrap_parens(g) {
            Expr::Value(v) => {
                if let SqlValue::Number(s, _) = &v.value {
                    if let Ok(ord) = s.parse::<usize>() {
                        if ord >= 1 && ord <= proj.len() {
                            group_keys.push(proj[ord - 1].0.clone());
                            continue;
                        }
                    }
                    return Err(format!(
                        "GROUP BY position {s} is not in select list (1..={})",
                        proj.len()
                    ));
                }
            }
            Expr::UnaryOp {
                op: sqlparser::ast::UnaryOperator::Minus,
                expr: inner,
            } => {
                if let Expr::Value(v) = unwrap_parens(inner) {
                    if let SqlValue::Number(s, _) = &v.value {
                        return Err(format!("GROUP BY position -{s} is not valid"));
                    }
                }
            }
            _ => {}
        }
        let mut expr = g.clone();
        substitute_aliases(&mut expr, aliases, &schema);
        group_keys.push(expr);
    }

    // 2. Collect every aggregate call and rewrite post-agg expressions (SELECT, HAVING,
    //    ORDER BY) to reference synthetic `__gk_<i>` and `__agg_<j>` columns.
    let mut agg_specs: Vec<AggSpec> = Vec::new();
    let mut agg_map: HashMap<String, usize> = HashMap::new();
    let key_strs: HashMap<String, usize> = group_keys
        .iter()
        .enumerate()
        .map(|(i, k)| (norm_key(k), i))
        .collect();

    let mut rewrite_post = |e: &Expr, allow_aliases: bool| -> R<Expr> {
        let mut out = e.clone();
        if allow_aliases {
            substitute_aliases(&mut out, aliases, &schema);
        }
        let mut err: Option<String> = None;
        walk_expr_pre_mut(&mut out, &mut |node| {
            if err.is_some() {
                return false;
            }
            if let Expr::Function(f) = node {
                if is_aggregate_call(f) {
                    let sig = norm_key(&Expr::Function(f.clone()));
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
            if let Some(&ki) = key_strs.get(&norm_key(node)) {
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
        post_proj.push((rewrite_post(e, false)?, name.clone()));
    }
    let post_having = match having {
        Some(h) => Some(rewrite_post(h, true)?),
        None => None,
    };
    let mut post_order_extras: Vec<(Expr, String)> = Vec::new();
    let out_names: BTreeSet<String> = proj.iter().map(|(_, n)| n.to_ascii_lowercase()).collect();
    if let Some(ob) = order_by {
        if let OrderByKind::Expressions(list) = &ob.kind {
            for (i, o) in list.iter().enumerate() {
                if !expr_uses_only(&o.expr, &out_names) || contains_agg(&o.expr) {
                    post_order_extras.push((rewrite_post(&o.expr, true)?, format!("__ord_{i}")));
                }
            }
        }
    }
    for (i, e) in limit_by.iter().enumerate() {
        if !expr_uses_only(e, &out_names) || contains_agg(e) {
            post_order_extras.push((rewrite_post(e, true)?, format!("__lby_{i}")));
        }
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
    let states: Vec<GroupState> = scan_parallel(
        input,
        &cols,
        filter,
        cx,
        workers,
        GroupState::new,
        |st, b| update_group_state(st, b, &group_keys, &agg_specs, cx),
    )?;

    // 5. Merge worker states.
    let mut merged = GroupState::new();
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
        for (a, o) in target_accs.iter_mut().zip(st.accs.unwrap().into_iter()) {
            a.merge(o, &map, ng)?;
        }
    }

    // 6. Build the post-aggregate RecordBatch (`__gk_0..`, `__agg_0..`).
    let mut ng = merged.keys.len();
    let empty_batch = RecordBatch::new_empty(schema.clone());

    let mut post_fields: Vec<Field> = Vec::new();
    let mut post_arrays: Vec<ArrayRef> = Vec::new();

    if ng == 0 && group_keys.is_empty() {
        // Ungrouped aggregate over 0 rows produces 1 row (COUNT = 0, SUM/MIN/... = 0 or NULL).
        ng = 1;
        let mut accs = Vec::with_capacity(agg_specs.len());
        for sp in &agg_specs {
            let mut arg_types = Vec::with_capacity(sp.args.len());
            let mut arg_bpchar = Vec::with_capacity(sp.args.len());
            for a in &sp.args {
                let cv = eval(a, &empty_batch, cx)?;
                arg_types.push(cv.dt().clone());
                arg_bpchar.push(cv.str_kind() == StrKind::Bpchar);
            }
            accs.push(make_acc(sp, &arg_types, &arg_bpchar, cx.dialect)?);
        }
        merged.accs = Some(accs);
    }

    if !group_keys.is_empty() {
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
        let key_arrays = if ng == 0 {
            key_types
                .iter()
                .map(|t| arrow::array::new_empty_array(t))
                .collect()
        } else {
            let fields: Vec<SortField> = key_types.iter().cloned().map(SortField::new).collect();
            let conv = RowConverter::new(fields).map_err(ae)?;
            let parser = conv.parser();
            let rows: Vec<_> = merged.keys.iter().map(|b| parser.parse(b)).collect();
            conv.convert_rows(rows).map_err(ae)?
        };
        for (i, a) in key_arrays.into_iter().enumerate() {
            let sk = key_kinds[i];
            let arr = if sk == StrKind::Bpchar && ng > 0 {
                let reps: Vec<Option<String>> =
                    (0..ng).map(|g| merged.key_reps[g][i].clone()).collect();
                Arc::new(StringArray::from(reps)) as ArrayRef
            } else {
                a
            };
            post_fields.push(field_with_str_kind(
                format!("__gk_{i}"),
                arr.data_type().clone(),
                sk,
            ));
            post_arrays.push(arr);
        }
    }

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

    let mut accs = match merged.accs {
        Some(a) => a,
        None => {
            let mut v = Vec::with_capacity(agg_specs.len());
            for sp in &agg_specs {
                let mut arg_types = Vec::with_capacity(sp.args.len());
                let mut arg_bpchar = Vec::with_capacity(sp.args.len());
                for a in &sp.args {
                    let cv = eval(a, &empty_batch, cx)?;
                    arg_types.push(cv.dt().clone());
                    arg_bpchar.push(cv.str_kind() == StrKind::Bpchar);
                }
                v.push(make_acc(sp, &arg_types, &arg_bpchar, cx.dialect)?);
            }
            v
        }
    };
    for (i, a) in accs.iter_mut().enumerate() {
        let col = a.finish(ng)?;
        let sk = agg_out_kinds[i];
        post_fields.push(field_with_str_kind(
            format!("__agg_{i}"),
            col.data_type().clone(),
            sk,
        ));
        post_arrays.push(col);
    }

    let mut agg_batch = if post_fields.is_empty() {
        RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(ng)),
        )
        .map_err(ae)?
    } else {
        RecordBatch::try_new(Arc::new(Schema::new(post_fields)), post_arrays).map_err(ae)?
    };

    // 7. HAVING filter.
    if let Some(h) = &post_having {
        agg_batch = apply_filter(&agg_batch, Some(h), cx)?;
    }

    // 8. Final SELECT projection (+ any extra ORDER BY expressions).
    let out = eval_projection_batch(&post_proj, &agg_batch, cx)?;
    let extra = if post_order_extras.is_empty() {
        None
    } else {
        let mut combined = post_proj;
        combined.extend(post_order_extras);
        Some(eval_projection_batch(&combined, &agg_batch, cx)?)
    };
    Ok((out, extra))
}

fn update_group_state(
    st: &mut GroupState,
    b: &RecordBatch,
    group_keys: &[Expr],
    agg_specs: &[AggSpec],
    cx: &Ctx,
) -> R<()> {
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
                if k == StrKind::Bpchar {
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
        let fields: Vec<SortField> = types.into_iter().map(SortField::new).collect();
        let conv = RowConverter::new(fields).map_err(ae)?;
        let rows = conv.convert_columns(&conv_cols).map_err(ae)?;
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
                                rep[ci] = Some(val.to_string());
                            }
                        }
                    }
                }
                id
            } else {
                let id = st.keys.len() as u32;
                let owned = bytes.to_vec();
                st.index.insert(owned.clone(), id);
                st.keys.push(owned);
                if has_bpchar {
                    let mut rep = vec![None; cols.len()];
                    for (ci, &k) in kinds.iter().enumerate() {
                        if k == StrKind::Bpchar && !cols[ci].is_null(i) {
                            rep[ci] = Some(cols[ci].as_string::<i32>().value(i).to_string());
                        }
                    }
                    st.key_reps.push(rep);
                }
                id
            };
            gids.push(gid);
        }
        gids
    };
    let ng = st.keys.len();

    // Evaluate all aggregate inputs before mutating accumulators.
    let mut evaluated: Vec<(Vec<ArrayRef>, Vec<bool>, Option<BooleanArray>)> =
        Vec::with_capacity(agg_specs.len());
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
        let mask = match &sp.cond {
            Some(c) => Some(bool_mask(&eval(c, b, cx)?, n)?),
            None => None,
        };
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
    Ok(())
}

fn norm_key(e: &Expr) -> String {
    let mut cloned = e.clone();
    walk_expr_pre_mut(&mut cloned, &mut |node| {
        match node {
            Expr::Identifier(id) => {
                *id = Ident::new(id.value.to_ascii_lowercase());
            }
            Expr::CompoundIdentifier(parts) => {
                if let Some((last, quals)) = parts.split_last_mut() {
                    for q in quals {
                        *q = Ident::new(unquote_ident(q));
                    }
                    *last = Ident::new(last.value.to_ascii_lowercase());
                }
            }
            Expr::Function(f) => {
                for p in &mut f.name.0 {
                    if let sqlparser::ast::ObjectNamePart::Identifier(id) = p {
                        *id = Ident::new(id.value.to_ascii_lowercase());
                    }
                }
            }
            _ => {}
        }
        true
    });
    cloned.to_string()
}

// ---------------------------------------------------------------------------------------
// ORDER BY, LIMIT BY, DISTINCT, UNION, slicing
// ---------------------------------------------------------------------------------------

fn sort_indices(
    src: &RecordBatch,
    out: &RecordBatch,
    ob: &sqlparser::ast::OrderBy,
    cx: &Ctx,
) -> R<UInt32Array> {
    let mut cols = Vec::new();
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
            let out_names: BTreeSet<String> = out
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().to_ascii_lowercase())
                .collect();
            for (i, o) in exprs.iter().enumerate() {
                let (arr, sk) = if let Expr::Value(v) = &o.expr {
                    if let SqlValue::Number(s, _) = &v.value {
                        if let Ok(ord) = s.parse::<usize>() {
                            if ord >= 1 && ord <= out.num_columns() {
                                (
                                    out.column(ord - 1).clone(),
                                    schema_str_kind(out.schema_ref(), ord - 1),
                                )
                            } else {
                                let cv = eval(&o.expr, src, cx)?;
                                (cv.to_array(src.num_rows())?, cv.str_kind())
                            }
                        } else {
                            let cv = eval(&o.expr, src, cx)?;
                            (cv.to_array(src.num_rows())?, cv.str_kind())
                        }
                    } else {
                        let cv = eval(&o.expr, src, cx)?;
                        (cv.to_array(src.num_rows())?, cv.str_kind())
                    }
                } else if (!expr_uses_only(&o.expr, &out_names) || contains_agg(&o.expr))
                    && find_col(src.schema_ref(), &format!("__ord_{i}")).is_some()
                {
                    let idx = find_col(src.schema_ref(), &format!("__ord_{i}")).unwrap();
                    (
                        src.column(idx).clone(),
                        schema_str_kind(src.schema_ref(), idx),
                    )
                } else {
                    let cv = eval(&o.expr, src, cx)?;
                    (cv.to_array(src.num_rows())?, cv.str_kind())
                };
                let values = if sk == StrKind::Bpchar {
                    trim_bpchar_array(&arr)?
                } else {
                    canonicalize_float_array(&arr)?
                };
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
        return Ok(UInt32Array::from_iter_values(0..out.num_rows() as u32));
    }
    sort::lexsort_to_indices(&cols, None).map_err(ae)
}

fn take_batch(b: &RecordBatch, idx: &UInt32Array) -> R<RecordBatch> {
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
    src: &RecordBatch,
    by_exprs: &[Expr],
    per_group: usize,
    offset: usize,
    cx: &Ctx,
) -> R<RecordBatch> {
    let n = out.num_rows();
    if n == 0 {
        return Ok(out.clone());
    }
    let out_names: BTreeSet<String> = out
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().to_ascii_lowercase())
        .collect();
    let mut key_cols = Vec::with_capacity(by_exprs.len());
    for (i, e) in by_exprs.iter().enumerate() {
        let (arr, sk) = if (!expr_uses_only(e, &out_names) || contains_agg(e))
            && find_col(src.schema_ref(), &format!("__lby_{i}")).is_some()
        {
            let idx = find_col(src.schema_ref(), &format!("__lby_{i}")).unwrap();
            (
                src.column(idx).clone(),
                schema_str_kind(src.schema_ref(), idx),
            )
        } else {
            let cv = eval(e, src, cx)?;
            (cv.to_array(n)?, cv.str_kind())
        };
        let arr = if sk == StrKind::Bpchar {
            trim_bpchar_array(&arr)?
        } else {
            canonicalize_float_array(&arr)?
        };
        key_cols.push(arr);
    }
    let fields: Vec<SortField> = key_cols
        .iter()
        .map(|c| SortField::new(c.data_type().clone()))
        .collect();
    let conv = RowConverter::new(fields).map_err(ae)?;
    let rows = conv.convert_columns(&key_cols).map_err(ae)?;
    let mut counts: hashbrown::HashMap<Vec<u8>, usize> = hashbrown::HashMap::new();
    let mut keep = Vec::new();
    let max_count = offset.saturating_add(per_group);
    for i in 0..n {
        let c = counts.entry(rows.row(i).as_ref().to_vec()).or_insert(0);
        *c += 1;
        if *c > offset && *c <= max_count {
            keep.push(i as u32);
        }
    }
    take_batch(out, &UInt32Array::from(keep))
}

fn distinct_batch(b: &RecordBatch) -> R<RecordBatch> {
    let n = b.num_rows();
    if n <= 1 || b.num_columns() == 0 {
        return Ok(b.clone());
    }
    let cols: Vec<ArrayRef> = b
        .columns()
        .iter()
        .enumerate()
        .map(|(i, c)| {
            if schema_str_kind(b.schema_ref(), i) == StrKind::Bpchar {
                trim_bpchar_array(c)
            } else {
                canonicalize_float_array(c)
            }
        })
        .collect::<R<_>>()?;
    let fields: Vec<SortField> = cols
        .iter()
        .map(|c| SortField::new(c.data_type().clone()))
        .collect();
    let conv = RowConverter::new(fields).map_err(ae)?;
    let rows = conv.convert_columns(&cols).map_err(ae)?;
    let mut seen: hashbrown::HashSet<Vec<u8>> = hashbrown::HashSet::with_capacity(n);
    let mut keep = Vec::with_capacity(n);
    for i in 0..n {
        if seen.insert(rows.row(i).as_ref().to_vec()) {
            keep.push(i as u32);
        }
    }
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

fn concat_all(batches: &[RecordBatch]) -> R<RecordBatch> {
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

        // Case-sensitive string literals in aggregates must not collide via norm_key.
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
