#[path = "../../experiments/datafusion55/src/physical_statistics.rs"]
mod physical_statistics;

use datafusion::{
    arrow::datatypes::{DataType, Field, Schema},
    common::{ScalarValue, Statistics, stats::Precision},
    datasource::physical_plan::ParquetSource,
    execution::object_store::ObjectStoreUrl,
    physical_plan::{ExecutionPlan, empty::EmptyExec},
};
use datafusion_datasource::{
    FileRange, PartitionedFile,
    file_groups::FileGroup,
    file_scan_config::{FileScanConfig, FileScanConfigBuilder},
    source::DataSourceExec,
};
use physical_statistics::Sidecar;
use std::sync::Arc;

fn config(plan: &Arc<dyn ExecutionPlan>) -> FileScanConfig {
    plan.downcast_ref::<DataSourceExec>()
        .unwrap()
        .data_source()
        .downcast_ref::<FileScanConfig>()
        .unwrap()
        .clone()
}

fn scan(config: FileScanConfig) -> Arc<dyn ExecutionPlan> {
    Arc::new(DataSourceExec::new(Arc::new(config)))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, true)]));
    let mut stats = Statistics::new_unknown(&schema);
    stats.num_rows = Precision::Exact(7);
    stats.column_statistics[0].min_value =
        Precision::Exact(ScalarValue::Utf8(Some("x".repeat(3 * 1024 * 1024))));
    let stats = Arc::new(stats);
    let mut a = PartitionedFile::new("a.parquet", 123);
    a.object_meta.e_tag = Some("original-etag".into());
    a.object_meta.version = Some("original-version".into());
    a.statistics = Some(stats.clone());
    let mut b = PartitionedFile::new("b.parquet", 456);
    b.statistics = Some(stats.clone());
    let mut group_stats = Statistics::new_unknown(&schema);
    group_stats.num_rows = Precision::Exact(14);
    let original = scan(
        FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(schema.clone())),
        )
        .with_file_groups(vec![
            FileGroup::new(vec![a, b]).with_statistics(Arc::new(group_stats)),
        ])
        .build(),
    );
    let (compact, sidecar) = Sidecar::detach(original.clone())?;
    assert!(
        config(&compact).file_groups[0]
            .iter()
            .all(|f| f.statistics.is_none())
    );
    assert!(
        config(&original).file_groups[0]
            .iter()
            .all(|f| f.statistics.is_some()),
        "detaching mutated the original plan"
    );
    assert!(
        sidecar.accounted_bytes > 3 * 1024 * 1024 && sidecar.accounted_bytes < 4 * 1024 * 1024,
        "shared statistics must be counted once, including their string allocations"
    );
    let codec = datafusion_proto::physical_plan::DefaultPhysicalExtensionCodec {};
    let converter = datafusion_proto::physical_plan::DeduplicatingProtoConverter {};
    let bytes = datafusion_proto::bytes::physical_plan_to_bytes_with_proto_converter(
        compact.clone(),
        &codec,
        &converter,
    )?;
    let ctx = datafusion::prelude::SessionContext::new();
    for _ in 0..3 {
        let decoded = datafusion_proto::bytes::physical_plan_from_bytes_with_proto_converter(
            &bytes,
            &ctx.task_ctx(),
            &codec,
            &converter,
        )?;
        assert!(
            config(&decoded).file_groups[0].files()[0]
                .object_meta
                .e_tag
                .is_none()
        );
        let restored = sidecar.restore(decoded)?;
        let restored_config = config(&restored);
        assert_eq!(
            restored_config.file_groups[0].files()[0].object_meta,
            config(&original).file_groups[0].files()[0].object_meta
        );
        assert_eq!(
            restored_config.file_groups[0]
                .file_statistics(None)
                .unwrap()
                .num_rows,
            Precision::Exact(14)
        );
        assert!(
            config(&restored).file_groups[0]
                .iter()
                .all(|f| Arc::ptr_eq(f.statistics.as_ref().unwrap(), &stats))
        );
        assert!(
            config(&compact).file_groups[0]
                .iter()
                .all(|f| f.statistics.is_none()),
            "restoring mutated the compact template"
        );
    }
    for change in 0..7 {
        let mut modified = config(&compact);
        let mut files = modified.file_groups[0].clone().into_inner();
        match change {
            0 => files[0].object_meta.location = "other.parquet".into(),
            1 => files[0].object_meta.size += 1,
            2 => files.swap(0, 1),
            3 => {
                files.pop();
            }
            4 => files[0].object_meta.version = Some("changed-generation".into()),
            5 => files[0].range = Some(FileRange { start: 0, end: 10 }),
            6 => files[0].object_meta.e_tag = Some("wrong-etag".into()),
            _ => unreachable!(),
        }
        modified.file_groups = vec![FileGroup::new(files)];
        assert!(
            sidecar.restore(scan(modified)).is_err(),
            "identity mutation {change} accepted"
        );
    }
    let mut modified = config(&compact);
    modified.file_groups.push(FileGroup::new(vec![]));
    assert!(
        sidecar.restore(scan(modified)).is_err(),
        "extra group accepted"
    );
    assert!(
        sidecar.restore(Arc::new(EmptyExec::new(schema))).is_err(),
        "missing scan accepted"
    );
    println!(
        "{{\"status\":\"passed\",\"checks\":14,\"accounted_bytes\":{}}}",
        sidecar.accounted_bytes
    );
    Ok(())
}
