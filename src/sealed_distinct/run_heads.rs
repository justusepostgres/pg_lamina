//! Skip adjacent duplicates before an ordinary bigint distinct aggregate.
//! Only meaningful directly under a single unfiltered exact COUNT(DISTINCT value).
use datafusion::{
    arrow::{
        array::{Array, BooleanArray, Int64Array},
        datatypes::DataType,
    },
    common::DataFusionError,
    logical_expr::{create_udf, ColumnarValue, ScalarUDF, Volatility},
};
use std::sync::Arc;

fn predicate() -> ScalarUDF {
    create_udf(
        "__lamina_distinct_run_head",
        vec![DataType::Int64],
        DataType::Boolean,
        Volatility::Volatile,
        Arc::new(|args| {
            let [ColumnarValue::Array(array)] = args else {
                return Ok(ColumnarValue::Scalar(true.into()));
            };
            let ids = array
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| DataFusionError::Internal("expected bigint array".into()))?;
            // The aggregate handles nulls. Passing every row of nullable batches
            // also avoids comparing an invalid slot against a valid neighbour.
            let values = ids.values();
            let sample = &values[..values.len().min(256)];
            if ids.null_count() != 0
                || sample.windows(2).filter(|p| p[0] == p[1]).count() <= sample.len() / 8
            {
                return Ok(ColumnarValue::Scalar(true.into()));
            }
            let mask = BooleanArray::from_iter(
                (0..values.len()).map(|i| Some(i == 0 || values[i] != values[i - 1])),
            );
            Ok(ColumnarValue::Array(Arc::new(mask)))
        }),
    )
}

pub fn rewrite(
    plan: &datafusion::logical_expr::LogicalPlan,
    sources: &crate::plan_cache::Sources,
) -> datafusion::common::Result<Option<datafusion::logical_expr::LogicalPlan>> {
    use datafusion::common::tree_node::{Transformed, TreeNode};
    use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder};
    let Some((agg, table, name, column, _)) = super::candidate(plan, sources) else {
        return Ok(None);
    };
    if sources[&table].schema().field(column).data_type() != &DataType::Int64 {
        return Ok(None);
    }
    let filtered = LogicalPlanBuilder::from(agg.input.as_ref().clone())
        .filter(
            predicate().call(vec![Expr::Column(datafusion::common::Column::from_name(
                name,
            ))]),
        )?
        .build()?;
    let mut replacement = agg.clone();
    replacement.input = Arc::new(filtered);
    Ok(Some(
        plan.clone()
            .transform_up(|node| {
                Ok(if matches!(&node, LogicalPlan::Aggregate(a) if a == agg) {
                    Transformed::yes(LogicalPlan::Aggregate(replacement.clone()))
                } else {
                    Transformed::no(node)
                })
            })?
            .data,
    ))
}
