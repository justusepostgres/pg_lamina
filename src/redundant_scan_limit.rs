//! Opt-in: retain the outer bound while removing a duplicate scan
//! hint, allowing fully exhausted file ranges to be observed by the filter cache.
use datafusion::{
    common::{
        tree_node::{Transformed, TreeNode},
        Result,
    },
    datasource::physical_plan::ParquetSource,
    physical_plan::{coalesce_partitions::CoalescePartitionsExec, ExecutionPlan},
};
use datafusion_datasource::{
    file::FileSource, file_scan_config::FileScanConfig, source::DataSourceExec,
};
use std::sync::Arc;

pub fn rewrite(plan: Arc<dyn ExecutionPlan>) -> Result<(Arc<dyn ExecutionPlan>, usize)> {
    let mut removed = 0;
    let plan = plan
        .transform_up(|node| {
            // Deliberately require direct adjacency. An intervening join, filter,
            // offset, or other operator may give the two limits different meanings.
            let Some(outer) = node.downcast_ref::<CoalescePartitionsExec>() else {
                return Ok(Transformed::no(node));
            };
            let Some(fetch) = outer.fetch().filter(|n| *n > 0) else {
                return Ok(Transformed::no(node));
            };
            let Some(scan) = outer.input().downcast_ref::<DataSourceExec>() else {
                return Ok(Transformed::no(node));
            };
            let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
                return Ok(Transformed::no(node));
            };
            let Some(source) = config.file_source.downcast_ref::<ParquetSource>() else {
                return Ok(Transformed::no(node));
            };
            if config.limit != Some(fetch) || source.filter().is_none() {
                return Ok(Transformed::no(node));
            }
            let mut config = config.clone();
            config.limit = None;
            let scan = Arc::new(scan.clone().with_data_source(Arc::new(config)));
            // Recreate the parent explicitly with the same output bound. The cache
            // still poisons unfinished leases when this parent cancels its input.
            let replacement = CoalescePartitionsExec::new(scan).with_fetch(Some(fetch));
            removed += 1;
            Ok(Transformed::yes(
                Arc::new(replacement) as Arc<dyn ExecutionPlan>
            ))
        })?
        .data;
    Ok((plan, removed))
}
