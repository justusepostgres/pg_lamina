//! Add positions to the actual optimized scan, without reconstructing SQL.
//! Eligibility for predicate caching remains the caller's responsibility.
use datafusion::{
    common::{DFSchema, DataFusionError, Result},
    functions::core::expr_fn::file_row_index,
    logical_expr::execution_props::ExecutionProps,
    physical_expr::{
        create_physical_expr,
        expressions::Column,
        projection::{ProjectionExpr, ProjectionExprs},
    },
    physical_plan::ExecutionPlan,
};
use datafusion_datasource::{
    file_scan_config::FileScanConfig,
    source::{DataSource, DataSourceExec},
};
use std::sync::Arc;
pub fn positioned(scan: &DataSourceExec) -> Result<DataSourceExec> {
    let err = |s: &str| DataFusionError::Plan(s.into());
    let config = scan
        .data_source()
        .downcast_ref::<FileScanConfig>()
        .ok_or_else(|| err("file scan required"))?;
    if config.limit.is_some()
        || scan.properties().output_ordering().is_some()
        || scan.schema().index_of("__position").is_ok()
    {
        return Err(err(
            "unordered unlimited scan without reserved position name required",
        ));
    }
    let schema = scan.schema();
    let mut expressions = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, f)| {
            ProjectionExpr::new(Arc::new(Column::new(f.name(), index)), f.name().clone())
        })
        .collect::<Vec<_>>();
    let index = create_physical_expr(
        &file_row_index(),
        &DFSchema::try_from(schema.as_ref().clone())?,
        &ExecutionProps::new(),
        &Default::default(),
    )?;
    expressions.push(ProjectionExpr::new(index, "__position"));
    let source = config
        .try_swapping_with_projection(&ProjectionExprs::new(expressions))?
        .ok_or_else(|| err("row position projection refused"))?;
    let positioned = scan.clone().with_data_source(source);
    if positioned.schema().fields().len() != schema.fields().len() + 1 {
        return Err(err("position projection schema mismatch"));
    }
    Ok(positioned)
}
