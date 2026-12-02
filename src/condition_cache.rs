//! File-range observations. Only fully exhausted, static-filter scans
//! may publish entries. Catalog ownership supplies snapshot invalidation.
use datafusion::datasource::physical_plan::ParquetSource;
use datafusion::{
    arrow::{
        datatypes::SchemaRef,
        record_batch::{RecordBatch, RecordBatchOptions},
    },
    common::{
        tree_node::{Transformed, TreeNode},
        Result,
    },
    physical_expr::{
        expressions::{BinaryExpr, Column, IsNotNullExpr, IsNullExpr, LikeExpr, Literal, NotExpr},
        projection::ProjectionExprs,
        PhysicalExpr,
    },
    physical_plan::{metrics::ExecutionPlanMetricsSet, DisplayFormatType, ExecutionPlan},
};
use datafusion_datasource::{
    file::FileSource,
    file_scan_config::FileScanConfig,
    file_stream::FileOpener,
    morsel::{Morsel, MorselPlan, MorselPlanner, Morselizer},
    source::DataSourceExec,
    table_schema::TableSchema,
    PartitionedFile,
};
use futures::{stream::BoxStream, Stream, StreamExt};
use object_store::ObjectStore;
use prost::Message;
use std::{
    fmt,
    pin::Pin,
    sync::{atomic::Ordering, Arc},
    task::{Context, Poll},
};

#[path = "condition_cache/state.rs"]
mod state;
pub use state::ConditionCache;
use state::{Lease, MAX_KEY};
impl ConditionCache {
    pub fn profile(&self, before: u64) -> serde_json::Value {
        let (entries, bytes) = self.retained();
        serde_json::json!({"hits": self.hits().saturating_sub(before), "entries": entries, "accounted_bytes": bytes})
    }
}

#[derive(Debug)]
struct ObservedPlanner {
    inner: Box<dyn MorselPlanner>,
    lease: Lease,
}
impl MorselPlanner for ObservedPlanner {
    fn plan(self: Box<Self>) -> Result<Option<MorselPlan>> {
        let Self { inner, lease } = *self;
        let Some(mut plan) = inner.plan()? else {
            lease.finish();
            return Ok(None);
        };
        let morsels = plan
            .take_morsels()
            .into_iter()
            .map(|inner| {
                Box::new(ObservedMorsel {
                    inner,
                    lease: lease.fork(),
                }) as Box<dyn Morsel>
            })
            .collect();
        let planners = plan
            .take_ready_planners()
            .into_iter()
            .map(|inner| {
                Box::new(Self {
                    inner,
                    lease: lease.fork(),
                }) as Box<dyn MorselPlanner>
            })
            .collect();
        let pending = plan.take_pending_planner();
        let mut result = MorselPlan::new()
            .with_morsels(morsels)
            .with_planners(planners);
        if let Some(pending) = pending {
            let child = lease.fork();
            result = result.with_pending_planner(async move {
                let inner = pending.await?;
                Ok(Box::new(ObservedPlanner {
                    inner,
                    lease: child,
                }) as Box<dyn MorselPlanner>)
            });
        }
        lease.finish();
        Ok(Some(result))
    }
}
#[derive(Debug)]
struct ObservedMorsel {
    inner: Box<dyn Morsel>,
    lease: Lease,
}
impl Morsel for ObservedMorsel {
    fn into_stream(self: Box<Self>) -> BoxStream<'static, Result<RecordBatch>> {
        let Self { inner, lease } = *self;
        ObservedStream {
            inner: inner.into_stream(),
            lease: Some(lease),
        }
        .boxed()
    }
}
struct ObservedStream {
    inner: BoxStream<'static, Result<RecordBatch>>,
    lease: Option<Lease>,
}
impl Stream for ObservedStream {
    type Item = Result<RecordBatch>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let next = self.inner.as_mut().poll_next(cx);
        if let Some(lease) = self.lease.as_ref() {
            match &next {
                Poll::Ready(Some(Ok(batch))) if batch.num_rows() != 0 => {
                    lease.observe_rows(batch.num_rows());
                }
                Poll::Ready(Some(Err(_))) => {
                    lease.observation.failed.store(true, Ordering::Release);
                }
                _ => {}
            }
        }
        if matches!(next, Poll::Ready(None)) {
            if let Some(lease) = self.lease.take() {
                lease.finish();
            }
        }
        next
    }
}
#[derive(Debug)]
struct EmptyPlanner;
impl MorselPlanner for EmptyPlanner {
    fn plan(self: Box<Self>) -> Result<Option<MorselPlan>> {
        Ok(None)
    }
}
#[derive(Debug)]
struct CountMorsel {
    rows: u64,
    schema: SchemaRef,
}
impl MorselPlanner for CountMorsel {
    fn plan(self: Box<Self>) -> Result<Option<MorselPlan>> {
        Ok(Some(
            MorselPlan::new().with_morsels(vec![self as Box<dyn Morsel>]),
        ))
    }
}
impl Morsel for CountMorsel {
    fn into_stream(self: Box<Self>) -> BoxStream<'static, Result<RecordBatch>> {
        futures::stream::try_unfold((self.rows, self.schema), |(remaining, schema)| async move {
            if remaining == 0 {
                return Ok(None);
            }
            // Bound downstream work even for large diagnostic files. No column
            // values are synthesized: this path requires a zero-column schema.
            let rows = remaining.min(8192) as usize;
            let batch = RecordBatch::try_new_with_options(
                schema.clone(),
                vec![],
                &RecordBatchOptions::new().with_row_count(Some(rows)),
            )?;
            Ok(Some((batch, (remaining - rows as u64, schema))))
        })
        .boxed()
    }
}
#[derive(Debug)]
struct ObservedMorselizer {
    inner: Box<dyn Morselizer>,
    cache: Arc<ConditionCache>,
    predicate: String,
    count_schema: Option<SchemaRef>,
}
impl Morselizer for ObservedMorselizer {
    fn plan_file(&self, file: PartitionedFile) -> Result<Box<dyn MorselPlanner>> {
        // External access plans, schema overrides or partition values may
        // change what this range means without changing its physical path.
        if !file.extensions.is_empty()
            || !file.partition_values.is_empty()
            || file.arrow_schema.is_some()
        {
            return self.inner.plan_file(file);
        }
        let range = file.range.as_ref().map(|r| (r.start, r.end));
        let key = format!(
            "{:?}",
            (
                &self.predicate,
                file.object_meta.location.as_ref(),
                range,
                file.object_meta.size
            )
        );
        if key.len() > MAX_KEY {
            return self.inner.plan_file(file);
        }
        if let Some(rows) = self.cache.lookup(&key, self.count_schema.is_some()) {
            return match &self.count_schema {
                Some(schema) if rows != 0 => Ok(Box::new(CountMorsel {
                    rows,
                    schema: schema.clone(),
                })),
                _ => Ok(Box::new(EmptyPlanner)),
            };
        }
        Ok(Box::new(ObservedPlanner {
            inner: self.inner.plan_file(file)?,
            lease: Lease::with_counts(self.cache.clone(), key, self.count_schema.is_some()),
        }))
    }
}
struct ObservedSource {
    inner: Arc<dyn FileSource>,
    cache: Arc<ConditionCache>,
    predicate: String,
    count_schema: Option<SchemaRef>,
}
impl FileSource for ObservedSource {
    fn create_file_opener(
        &self,
        store: Arc<dyn ObjectStore>,
        config: &FileScanConfig,
        partition: usize,
    ) -> Result<Arc<dyn FileOpener>> {
        self.inner.create_file_opener(store, config, partition)
    }
    fn create_morselizer(
        &self,
        store: Arc<dyn ObjectStore>,
        config: &FileScanConfig,
        partition: usize,
    ) -> Result<Box<dyn Morselizer>> {
        Ok(Box::new(ObservedMorselizer {
            inner: self.inner.create_morselizer(store, config, partition)?,
            cache: self.cache.clone(),
            predicate: self.predicate.clone(),
            count_schema: self.count_schema.clone(),
        }))
    }
    fn table_schema(&self) -> &TableSchema {
        self.inner.table_schema()
    }
    fn with_batch_size(&self, size: usize) -> Arc<dyn FileSource> {
        Arc::new(Self {
            inner: self.inner.with_batch_size(size),
            cache: self.cache.clone(),
            predicate: self.predicate.clone(),
            count_schema: self.count_schema.clone(),
        })
    }
    fn filter(&self) -> Option<Arc<dyn PhysicalExpr>> {
        self.inner.filter()
    }
    fn projection(&self) -> Option<&ProjectionExprs> {
        self.inner.projection()
    }
    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        self.inner.metrics()
    }
    fn file_type(&self) -> &str {
        self.inner.file_type()
    }
    fn fmt_extra(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        self.inner.fmt_extra(t, f)
    }
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(
            &Arc<dyn PhysicalExpr>,
        ) -> Result<datafusion::common::tree_node::TreeNodeRecursion>,
    ) -> Result<datafusion::common::tree_node::TreeNodeRecursion> {
        self.inner.apply_expressions(f)
    }
}

fn eligible(expr: &Arc<dyn PhysicalExpr>) -> bool {
    let any = expr.as_ref();
    // Whitelist, not volatility inference: unknown/custom/session-dependent
    // expressions and mutable DynamicFilterPhysicalExpr are excluded.
    (any.is::<Column>()
        || any.is::<Literal>()
        || any.is::<BinaryExpr>()
        || any.is::<LikeExpr>()
        || any.is::<IsNullExpr>()
        || any.is::<IsNotNullExpr>()
        || any.is::<NotExpr>())
        && expr.children().iter().all(|child| eligible(child))
}

/// Called after all physical optimization, so a later pushdown cannot mutate
/// the filter after the cache key was formed.
pub fn wrap(
    plan: Arc<dyn ExecutionPlan>,
    cache: Arc<ConditionCache>,
) -> Result<Arc<dyn ExecutionPlan>> {
    wrap_with_counts(plan, cache, false)
}

/// Explicit opt-in: reuse exact cardinality only when no column values leave
/// the scan. The default wrapper retains negative-only behavior.
pub fn wrap_with_counts(
    plan: Arc<dyn ExecutionPlan>,
    cache: Arc<ConditionCache>,
    reuse_counts: bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    Ok(plan
        .transform_up(|node| {
            let Some(scan) = node.downcast_ref::<DataSourceExec>() else {
                return Ok(Transformed::no(node));
            };
            let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
                return Ok(Transformed::no(node));
            };
            if config.limit.is_some() {
                return Ok(Transformed::no(node));
            }
            let Some(source) = config.file_source.downcast_ref::<ParquetSource>() else {
                return Ok(Transformed::no(node));
            };
            if !source.table_parquet_options().global.pushdown_filters {
                return Ok(Transformed::no(node));
            }
            let Some(predicate) = source.filter() else {
                return Ok(Transformed::no(node));
            };
            if !eligible(&predicate) {
                return Ok(Transformed::no(node));
            }
            let Ok(encoded) = datafusion_proto::physical_plan::to_proto::serialize_physical_expr(
                &predicate,
                &datafusion_proto::physical_plan::DefaultPhysicalExtensionCodec {},
            ) else {
                return Ok(Transformed::no(node));
            };
            if encoded.encoded_len() > MAX_KEY / 2 {
                return Ok(Transformed::no(node));
            }
            // Debug/Display are not injective encodings of string literals. Typed
            // protobuf bytes preserve expression structure and literal boundaries.
            let predicate = encoded
                .encode_to_vec()
                .iter()
                .fold(String::new(), |mut key, byte| {
                    use std::fmt::Write;
                    write!(key, "{byte:02x}").expect("writing into String cannot fail");
                    key
                });
            let mut config = config.clone();
            config.file_source = Arc::new(ObservedSource {
                inner: config.file_source.clone(),
                cache: cache.clone(),
                predicate,
                count_schema: (reuse_counts && scan.schema().fields().is_empty())
                    .then(|| scan.schema()),
            });
            Ok(Transformed::yes(
                Arc::new(scan.clone().with_data_source(Arc::new(config))) as Arc<dyn ExecutionPlan>,
            ))
        })?
        .data)
}
