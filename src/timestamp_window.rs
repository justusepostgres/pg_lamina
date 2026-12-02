//! Bound a wide chronological top K with a narrow scan of the same filtered
//! input. Keeping nulls and every timestamp tied at the cutoff preserves the
//! full ordering, including when fewer than K non-null timestamps exist.
use crate::plan_cache::Sources;
use datafusion::common::ExprSchema;
use datafusion::{
    arrow::datatypes::DataType,
    common::{
        tree_node::{Transformed, TreeNode},
        Result,
    },
    datasource::source_as_provider,
    functions_aggregate::expr_fn::max,
    logical_expr::{
        expr_fn::scalar_subquery, Expr, FetchType, LogicalPlan, LogicalPlanBuilder, SkipType,
    },
    prelude::col,
};
use std::sync::Arc;

fn column(expr: &Expr) -> bool {
    matches!(expr, Expr::Column(_))
        || matches!(expr, Expr::Alias(a) if matches!(&*a.expr, Expr::Column(_)))
}

fn filtered_source(mut input: &LogicalPlan, sources: &Sources) -> Result<bool> {
    let mut filtered = false;
    loop {
        match input {
            LogicalPlan::Projection(p) if p.expr.iter().all(column) => input = &p.input,
            LogicalPlan::SubqueryAlias(a) => input = &a.input,
            LogicalPlan::Filter(f)
                if matches!(&f.predicate, Expr::Like(p) if
                matches!(p.expr.as_ref(), Expr::Column(_)) && matches!(p.pattern.as_ref(), Expr::Literal(_, _))) =>
            {
                input = &f.input;
                filtered = true;
            }
            LogicalPlan::TableScan(s) if filtered && s.fetch.is_none() && s.filters.is_empty() => {
                let Some(source) = sources.get(s.table_name.table()) else {
                    return Ok(false);
                };
                return Ok(Arc::ptr_eq(
                    &source_as_provider(source)?,
                    &source_as_provider(&s.source)?,
                ));
            }
            _ => return Ok(false),
        }
    }
}

pub fn rewrite(plan: &LogicalPlan, sources: &Sources) -> Result<Option<LogicalPlan>> {
    let mut node = plan;
    let mut limit = usize::MAX;
    let sort = loop {
        match node {
            LogicalPlan::Limit(l) if matches!(l.get_skip_type()?, SkipType::Literal(0)) => {
                let FetchType::Literal(Some(n)) = l.get_fetch_type()? else {
                    return Ok(None);
                };
                limit = limit.min(n);
                node = &l.input;
            }
            LogicalPlan::Projection(p) if p.expr.iter().all(column) => node = &p.input,
            LogicalPlan::SubqueryAlias(a) => node = &a.input,
            LogicalPlan::Sort(s) => break s,
            _ => return Ok(None),
        }
    };
    limit = limit.min(sort.fetch.unwrap_or(usize::MAX));
    if !(1..=64).contains(&limit)
        || plan.schema().fields().len() < 16
        || !sort.expr.iter().all(|s| matches!(s.expr, Expr::Column(_)))
    {
        return Ok(None);
    }
    let Some(first) = sort.expr.first() else {
        return Ok(None);
    };
    let Expr::Column(key) = &first.expr else {
        return Ok(None);
    };
    if !first.asc
        || first.nulls_first
        || !matches!(
            sort.input.schema().field_from_column(key)?.data_type(),
            DataType::Timestamp(_, _)
        )
        || !filtered_source(&sort.input, sources)?
    {
        return Ok(None);
    }

    let key = first.expr.clone();
    let narrow = col("__lamina_window_time");
    let threshold = LogicalPlanBuilder::from(sort.input.as_ref().clone())
        .filter(key.clone().is_not_null())?
        .project([key.clone().alias("__lamina_window_time")])?
        .sort([narrow.clone().sort(true, false)])?
        .limit(0, Some(limit))?
        .aggregate(Vec::<Expr>::new(), [max(narrow)])?
        .build()?;
    let guard = key
        .clone()
        .is_null()
        .or(key.lt_eq(scalar_subquery(Arc::new(threshold))));
    let filtered = Arc::new(
        LogicalPlanBuilder::from(sort.input.as_ref().clone())
            .filter(guard)?
            .build()?,
    );
    Ok(Some(
        plan.clone()
            .transform_up(|node| {
                if let LogicalPlan::Sort(mut s) = node {
                    s.input = filtered.clone();
                    Ok(Transformed::yes(LogicalPlan::Sort(s)))
                } else {
                    Ok(Transformed::no(node))
                }
            })?
            .data,
    ))
}
