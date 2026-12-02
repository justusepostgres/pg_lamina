//! DataFusion lowers a single COUNT(DISTINCT value) into two aggregates.
//! Its distinct count per group cannot exceed the group's unfiltered row count.
use super::{bounded, format, plan, Error, Outcome};
use datafusion::{
    common::tree_node::{Transformed, TreeNode},
    execution::memory_pool::MemoryReservation,
    functions_aggregate::{count::Count, expr_fn::count},
    logical_expr::{logical_plan::Aggregate, Expr, LogicalPlan, LogicalPlanBuilder},
    prelude::{lit, SessionContext},
};

fn column(expr: &Expr) -> Option<&datafusion::common::Column> {
    match expr {
        Expr::Column(c) => Some(c),
        Expr::Alias(a) => column(&a.expr),
        _ => None,
    }
}

/// Make a count-plan shape for the existing top-K recognizer only. The
/// actual query always uses its original distinct grouping and output schema.
pub(super) fn count_shape(outer: &Aggregate) -> Option<(Aggregate, String)> {
    let LogicalPlan::Aggregate(inner) = outer.input.as_ref() else {
        return None;
    };
    let [first, second] = inner.group_expr.as_slice() else {
        return None;
    };
    let [key] = outer.group_expr.as_slice() else {
        return None;
    };
    let [Expr::AggregateFunction(func)] = outer.aggr_expr.as_slice() else {
        return None;
    };
    let p = &func.params;
    let [value] = p.args.as_slice() else {
        return None;
    };
    if !inner.aggr_expr.is_empty()
        || func.func.inner().downcast_ref::<Count>().is_none()
        || p.distinct
        || p.filter.is_some()
        || p.null_treatment.is_some()
        || !p.order_by.is_empty()
        || outer.input.schema().index_of_column(column(key)?).ok()? != 0
        || outer.input.schema().index_of_column(column(value)?).ok()? != 1
        || !matches!(first, Expr::Column(_))
        || column(second).is_none()
    {
        return None;
    }
    let mut shape = outer.clone();
    shape.input = inner.input.clone();
    shape.group_expr = vec![first.clone()];
    shape.aggr_expr = vec![count(lit(1i64))];
    Some((shape, column(second)?.name.clone()))
}

pub(super) async fn execute(
    ctx: &SessionContext,
    original: &LogicalPlan,
    c: &plan::Candidate,
    totals: &format::Totals,
    key: &str,
    excluded: &str,
    hit: bool,
    memory: &mut MemoryReservation,
) -> Result<Option<Outcome>, Error> {
    let Some(count_column) = c.output.iter().position(|o| *o == plan::Output::Count) else {
        return Ok(None);
    };
    let Some((words, upper)) = totals.distinct_candidates(excluded, c.limit) else {
        return Ok(None);
    };
    let predicate = Expr::Column(datafusion::common::Column::from_name(key))
        .in_list(words.iter().map(|w| lit(*w)).collect(), false);
    let filtered = original
        .clone()
        .transform_up(|node| {
            if matches!(&node, LogicalPlan::TableScan(_)) {
                let filtered = LogicalPlanBuilder::from(node)
                    .filter(predicate.clone())?
                    .build()?;
                Ok(Transformed::yes(filtered))
            } else {
                Ok(Transformed::no(node))
            }
        })?
        .data;
    let Some(rows) = bounded::rows(ctx, filtered, count_column, c.limit, upper, memory).await?
    else {
        return Ok(None);
    };
    Ok(Some(Outcome {
        rows: Some(rows),
        profile: serde_json::json!({"used":true,"strategy":"text_frequency_distinct","residual_upper_bound":upper,
            "candidate_groups":words.len(),"summary_cache_hit":hit}),
    }))
}
