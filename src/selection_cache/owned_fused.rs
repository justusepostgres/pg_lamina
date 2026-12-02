//! Snapshot-owned capture prototype; caller supplies admitted immutable keys.
//! Whole immutable files only; publication occurs at EOF, never at last batch.
use super::{
    cache::{Key, SelectionCache},
    owned_capture::Lease,
    owned_stream::CaptureStream,
};
use datafusion::{
    common::{DataFusionError, Result},
    execution::TaskContext,
    physical_plan::{
        stream::RecordBatchStreamAdapter, DisplayAs, DisplayFormatType, ExecutionPlan,
        PlanProperties, SendableRecordBatchStream,
    },
};
use datafusion_datasource::{
    file_groups::FileGroup, file_scan_config::FileScanConfig, source::DataSourceExec,
};
use futures::{StreamExt, TryStreamExt};
use std::{collections::BTreeMap, fmt, sync::Arc};

use datafusion_datasource_parquet::ParquetAccessPlan;

pub struct OwnedCaptureExec {
    access: Arc<BTreeMap<String, ParquetAccessPlan>>,
    original: DataSourceExec,
    positioned: DataSourceExec,
    rows: Arc<BTreeMap<String, u64>>,
    cache: Arc<SelectionCache>,
    keys: Arc<BTreeMap<String, Key>>,
    file_template: Arc<FileScanConfig>,
    position: usize,
    projection: Vec<usize>,
}
impl fmt::Debug for OwnedCaptureExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OwnedCaptureExec")
    }
}
impl OwnedCaptureExec {
    pub fn new(
        original: DataSourceExec,
        positioned: DataSourceExec,
        rows: BTreeMap<String, u64>,
        cache: Arc<SelectionCache>,
        keys: BTreeMap<String, Key>,
        access: BTreeMap<String, ParquetAccessPlan>,
    ) -> Result<Self> {
        let err = |s: &str| DataFusionError::Plan(s.into());
        let a = original
            .data_source()
            .downcast_ref::<FileScanConfig>()
            .ok_or_else(|| err("expected scan"))?;
        let b = positioned
            .data_source()
            .downcast_ref::<FileScanConfig>()
            .ok_or_else(|| err("expected positioned scan"))?;
        if a.limit.is_some()
            || b.limit.is_some()
            || original.properties().output_ordering().is_some()
        {
            return Err(err("capture requires unordered unlimited scan"));
        }
        let schema = positioned.schema();
        let position = schema.index_of("__position")?;
        let projection = original
            .schema()
            .fields()
            .iter()
            .map(|field| {
                let i = schema.index_of(field.name())?;
                if schema.field(i).data_type() != field.data_type() {
                    return Err(err("schema mismatch"));
                }
                Ok(i)
            })
            .collect::<Result<Vec<_>>>()?;

        for group in &a.file_groups {
            for file in group.iter() {
                if file.range.is_some()
                    || !file.extensions.is_empty()
                    || !file.partition_values.is_empty()
                    || file.arrow_schema.is_some()
                {
                    return Err(err("whole unmodified files required"));
                }
                if !rows.contains_key(file.object_meta.location.as_ref())
                    || !keys.contains_key(file.object_meta.location.as_ref())
                {
                    return Err(err("missing row count or immutable cache key"));
                }
            }
        }
        Ok(Self {
            access: Arc::new(access),
            original,
            file_template: super::single_file_template(b),
            positioned,
            rows: Arc::new(rows),
            cache,
            keys: Arc::new(keys),
            position,
            projection,
        })
    }
}
impl DisplayAs for OwnedCaptureExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OwnedCaptureExec")
    }
}
impl ExecutionPlan for OwnedCaptureExec {
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ) -> Result<datafusion::common::tree_node::TreeNodeRecursion>,
    ) -> Result<datafusion::common::tree_node::TreeNodeRecursion> {
        self.positioned.apply_expressions(f)
    }
    fn name(&self) -> &str {
        "OwnedCaptureExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.original.properties()
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Plan("leaf".into()));
        }
        Ok(self)
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let config = self
            .original
            .data_source()
            .downcast_ref::<FileScanConfig>()
            .unwrap();
        let files = config
            .file_groups
            .get(partition)
            .ok_or_else(|| DataFusionError::Execution("partition".into()))?
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        let positioned = self.positioned.clone();
        let access = self.access.clone();
        let file_template = self.file_template.clone();
        let rows = self.rows.clone();
        let cache = self.cache.clone();
        let keys = self.keys.clone();
        let position = self.position;
        let projection = self.projection.clone();
        let streams = futures::stream::iter(files)
            .map(move |file| {
                let path = file.object_meta.location.to_string();
                let file = match access.get(&path) {
                    Some(plan) => file.with_extension(plan.clone()),
                    None => file,
                };
                let count = rows[&path];
                let mut config = file_template.as_ref().clone();
                config.file_groups = vec![FileGroup::new(vec![file])];
                let one = positioned.clone().with_data_source(Arc::new(config));
                let stream = one.execute(0, context.clone())?;
                let lease = cache.begin(keys[&path].clone(), count).map(Lease::new);
                let capture =
                    CaptureStream::with_lease(stream.boxed(), lease, position, projection.clone());
                Ok::<_, DataFusionError>(capture.boxed())
            })
            .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            streams,
        )))
    }
}
