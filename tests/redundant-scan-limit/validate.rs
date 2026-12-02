#[path = "../../src/redundant_scan_limit.rs"]
mod redundant_scan_limit;

use datafusion::{
    arrow::datatypes::{DataType, Field, Schema},
    datasource::physical_plan::ParquetSource,
    execution::object_store::ObjectStoreUrl,
    physical_expr::expressions::lit,
    physical_plan::{
        ExecutionPlan, coalesce_partitions::CoalescePartitionsExec, limit::GlobalLimitExec,
    },
};
use datafusion_datasource::{
    PartitionedFile,
    file_groups::FileGroup,
    file_scan_config::{FileScanConfig, FileScanConfigBuilder},
    source::DataSourceExec,
};
use std::sync::Arc;

fn scan(limit: Option<usize>, filtered: bool) -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let source = ParquetSource::new(schema);
    let source = if filtered {
        source.with_predicate(lit(true))
    } else {
        source
    };
    let config = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
        .with_file_groups(vec![
            FileGroup::new(vec![PartitionedFile::new("a.parquet", 100)]),
            FileGroup::new(vec![PartitionedFile::new("b.parquet", 100)]),
        ])
        .with_limit(limit)
        .build();
    Arc::new(DataSourceExec::new(Arc::new(config)))
}

fn scan_limit(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    plan.downcast_ref::<DataSourceExec>()
        .unwrap()
        .data_source()
        .downcast_ref::<FileScanConfig>()
        .unwrap()
        .limit
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    for n in [1, 17, 10001] {
        let child = scan(Some(n), true);
        let original: Arc<dyn ExecutionPlan> =
            Arc::new(CoalescePartitionsExec::new(child.clone()).with_fetch(Some(n)));
        let (result, removed) = redundant_scan_limit::rewrite(original.clone())?;
        assert_eq!(removed, 1);
        assert_eq!(result.fetch(), Some(n), "outer output bound was lost");
        assert_eq!(
            scan_limit(
                result
                    .downcast_ref::<CoalescePartitionsExec>()
                    .unwrap()
                    .input()
            ),
            None
        );
        assert_eq!(scan_limit(&child), Some(n), "original scan was mutated");
        assert_eq!(result.schema(), original.schema());
    }
    for (inner, outer, filtered) in [
        (Some(0), Some(0), true),
        (Some(1), Some(17), true),
        (Some(17), Some(1), true),
        (None, Some(17), true),
        (Some(17), None, true),
        (Some(17), Some(17), false),
    ] {
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(CoalescePartitionsExec::new(scan(inner, filtered)).with_fetch(outer));
        let (result, removed) = redundant_scan_limit::rewrite(plan)?;
        assert_eq!(removed, 0);
        assert_eq!(result.fetch(), outer);
        assert_eq!(
            scan_limit(
                result
                    .downcast_ref::<CoalescePartitionsExec>()
                    .unwrap()
                    .input()
            ),
            inner
        );
    }
    let (bare, removed) = redundant_scan_limit::rewrite(scan(Some(17), true))?;
    assert_eq!(removed, 0);
    assert_eq!(scan_limit(&bare), Some(17));
    let offset: Arc<dyn ExecutionPlan> =
        Arc::new(GlobalLimitExec::new(scan(Some(17), true), 3, Some(14)));
    let parent = Arc::new(CoalescePartitionsExec::new(offset).with_fetch(Some(14)));
    assert_eq!(
        redundant_scan_limit::rewrite(parent)?.1,
        0,
        "intervening limit/offset accepted"
    );
    println!("{{\"status\":\"passed\",\"cases\":11}}");
    Ok(())
}
