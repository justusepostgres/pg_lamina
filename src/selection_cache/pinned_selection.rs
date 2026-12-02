//! Diagnostic-only sequential file opening. Selector expansion is temporary,
//! charged to the query pool, and retained until its file stream is dropped.
use super::cache::Selection as CachedSelection;
use datafusion::{
    arrow::{
        datatypes::SchemaRef,
        record_batch::{RecordBatch, RecordBatchOptions},
    },
    common::{tree_node::TreeNodeRecursion, DataFusionError, Result},
    execution::{
        memory_pool::{MemoryConsumer, MemoryReservation},
        TaskContext,
    },
    parquet::{
        arrow::arrow_reader::{RowSelection, RowSelector},
        file::metadata::ParquetMetaData,
    },
    physical_expr::PhysicalExpr,
    physical_plan::{
        metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, Time},
        stream::RecordBatchStreamAdapter,
        DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, RecordBatchStream,
        SendableRecordBatchStream,
    },
};
use datafusion_datasource::{
    file_groups::FileGroup, file_scan_config::FileScanConfig, source::DataSourceExec,
};
use futures::{Stream, StreamExt, TryStreamExt};
use std::{
    fmt,
    pin::Pin,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    task::{Context, Poll},
};

#[derive(Debug, Clone)]
pub struct Selection {
    pub mask: Arc<CachedSelection>,
    pub metadata: Arc<ParquetMetaData>,
    pub decoded: Option<Arc<super::decoded_payload::Owner>>,
}
#[derive(Debug, Default)]
pub struct Usage {
    pub active: AtomicUsize,
    pub peak: AtomicUsize,
    pub opened: AtomicUsize,
}
#[derive(Debug)]
pub struct LazySelectionExec {
    scan: DataSourceExec,
    file_template: Arc<FileScanConfig>,
    selections: Vec<Vec<Option<Selection>>>,
    usage: Arc<Usage>,
    metrics: ExecutionPlanMetricsSet,
    decoded_projection: Option<Vec<usize>>,
}
impl LazySelectionExec {
    pub fn new(
        scan: DataSourceExec,
        selections: Vec<Vec<Option<Selection>>>,
        usage: Arc<Usage>,
    ) -> Result<Self> {
        let config = scan
            .data_source()
            .downcast_ref::<FileScanConfig>()
            .ok_or_else(|| DataFusionError::Plan("expected file scan".into()))?;
        if config.limit.is_some()
            || scan.properties().output_ordering().is_some()
            || config.file_groups.len() != selections.len()
            || config
                .file_groups
                .iter()
                .zip(&selections)
                .any(|(g, s)| g.len() != s.len())
        {
            return Err(DataFusionError::Plan(
                "lazy diagnostic requires unrestricted whole-file scan".into(),
            ));
        }
        let decoded_projection = super::decoded::projection(&scan);
        Ok(Self {
            decoded_projection,
            file_template: super::single_file_template(config),
            scan,
            selections,
            usage,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}
impl DisplayAs for LazySelectionExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "LazySelectionExec: one open file per partition")
    }
}
impl ExecutionPlan for LazySelectionExec {
    fn name(&self) -> &str {
        "LazySelectionExec"
    }
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.scan.apply_expressions(f)
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.scan.properties()
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Plan("leaf has no children".into()));
        }
        Ok(self)
    }
    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let config = self
            .scan
            .data_source()
            .downcast_ref::<FileScanConfig>()
            .unwrap();
        let group = config
            .file_groups
            .get(partition)
            .ok_or_else(|| DataFusionError::Execution("invalid partition".into()))?;
        // A direct empty projection with no residual predicate needs only the
        // partition's row count. Keep the original partitioning and emit bounded
        // batches, since downstream projections can still materialize literals.
        let metrics = ScanMetrics::new(&self.metrics, partition);
        if self.decoded_projection.as_deref() == Some(&[]) && self.schema().fields().is_empty() {
            let rows = self.selections[partition]
                .iter()
                .flatten()
                .try_fold(0usize, |total, selection| {
                    total.checked_add(selection.mask.mask().selected())
                })
                .ok_or_else(|| DataFusionError::Execution("selected row count overflow".into()))?;
            let schema = self.schema();
            let batch_size = context.session_config().batch_size().max(1);
            let batches = futures::stream::iter((0..rows).step_by(batch_size)).map(move |offset| {
                let n = (rows - offset).min(batch_size);
                metrics.output_rows.add(n);
                metrics.output_batches.add(1);
                let options = RecordBatchOptions::new().with_row_count(Some(n));
                Ok(RecordBatch::try_new_with_options(
                    schema.clone(),
                    vec![],
                    &options,
                )?)
            });
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                self.schema(),
                batches,
            )));
        }
        // Keep only files with surviving rows. Empty files need neither an
        // owned scan descriptor nor a stream to poll.
        let mut inputs = Vec::new();
        for (file, selection) in group.iter().zip(&self.selections[partition]) {
            if file.range.is_some()
                || !file.extensions.is_empty()
                || !file.partition_values.is_empty()
            {
                return Err(DataFusionError::Execution(
                    "unsupported partial file".into(),
                ));
            }
            if let Some(selection) = selection {
                inputs.push((file.clone(), selection.clone()));
            }
        }
        metrics.empty_files.add(group.len() - inputs.len());
        let scan = self.scan.clone();
        let file_template = self.file_template.clone();
        let usage = self.usage.clone();
        let schema = self.schema();
        let output_schema = schema.clone();
        let decoded_projection = self.decoded_projection.clone();
        // map is lazy; try_flatten polls the next file only after the preceding
        // stream ends. Dropping the outer stream also drops its reservation.
        let streams = futures::stream::iter(inputs).map(move |(file, selection)| {
            if let (Some(owner),Some(projection))=(&selection.decoded,&decoded_projection) {
                if let Some(entry)=owner.get(projection,&output_schema) {
                    metrics.decoded_hits.add(1);
                    let replay_metrics=metrics.clone();
                    let stream=futures::stream::iter(0..entry.batches.len()).map(move |i| {
                        let batch=entry.batches[i].clone();
                        replay_metrics.output_rows.add(batch.num_rows());
                        replay_metrics.output_batches.add(1);
                        Ok(batch)
                    });
                    return Ok(Box::pin(RecordBatchStreamAdapter::new(output_schema.clone(),stream)) as SendableRecordBatchStream);
                }
            }
            let pending=match (&selection.decoded,&decoded_projection) {
                (Some(owner),Some(projection))=>owner.begin(projection,output_schema.clone(),selection.mask.mask().selected()),
                _=>None,
            };
            let selector_timer = metrics.selector_time.timer();
            let count = selection.mask.mask().run_count();
            // Conservative allowance for intermediate runs, access-plan copies,
            // and row-group vectors. Still an estimate, not an RSS limit.
            let bound = count.checked_mul(std::mem::size_of::<super::cache::mask::Run>())
                .and_then(|n| n.checked_add(64))
                .and_then(|n| n.checked_mul(4))
                .and_then(|n| n.checked_add(selection.metadata.num_row_groups()*256))
                .ok_or_else(|| DataFusionError::ResourcesExhausted("selector size overflow".into()))?;
            if bound > 32*1024*1024 {
                return Err(DataFusionError::ResourcesExhausted("per-file selector exceeds 32 MiB guard".into()));
            }
            let reservation = MemoryConsumer::new("lazy row selection").register(context.memory_pool());
            reservation.try_grow(bound)?;
            let runs = selection.mask.mask().bounded_runs(bound/4)
                .ok_or_else(|| DataFusionError::ResourcesExhausted("selector expansion exceeded reservation".into()))?;
            let rows = RowSelection::from(runs.iter().map(|r| if r.selected {
                RowSelector::select(r.rows)
            } else { RowSelector::skip(r.rows) }).collect::<Vec<_>>());
            let access = datafusion_datasource_parquet::ParquetAccessPlan::try_new_from_overall_row_selection(rows, selection.metadata.row_groups())?;
            metrics.selector_runs.add(count);
            selector_timer.done();
            let open_timer = metrics.open_time.timer();
            let mut file = file.with_extension(access);
            file.statistics = None;
            let mut file_config = file_template.as_ref().clone();
            file_config.file_groups = vec![FileGroup::new(vec![file])];
            let one = scan.clone().with_data_source(Arc::new(file_config));
            let inner = one.execute(0, context.clone())?;
            open_timer.done();
            metrics.opened.add(1);
            let active = usage.active.fetch_add(bound, Ordering::Relaxed)+bound;
            usage.peak.fetch_max(active, Ordering::Relaxed);
            usage.opened.fetch_add(1, Ordering::Relaxed);
            Ok(Box::pin(ReservedStream { inner, pending, _reservation: reservation, usage: usage.clone(), bound, metrics: metrics.clone(), terminal: false }) as SendableRecordBatchStream)
        }).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, streams)))
    }
}
// These timers measure synchronous selector construction, stream setup and polling.
// They exclude waiting between polls and are not disk latency or total scan wall time.
#[derive(Clone, Debug)]
struct ScanMetrics {
    selector_time: Time,
    decoded_time: Time,
    empty_files: Count,
    decoded_hits: Count,
    decoded_captures: Count,
    open_time: Time,
    poll_time: Time,
    selector_runs: Count,
    opened: Count,
    output_rows: Count,
    output_batches: Count,
    finished: Count,
    cancelled: Count,
    errors: Count,
}
impl ScanMetrics {
    fn new(set: &ExecutionPlanMetricsSet, partition: usize) -> Self {
        let time = |name| MetricBuilder::new(set).subset_time(name, partition);
        let count = |name| MetricBuilder::new(set).counter(name, partition);
        Self {
            selector_time: time("selector_build_time"),
            decoded_time: time("decoded_compaction_time"),
            empty_files: count("empty_selection_files"),
            decoded_hits: count("decoded_hit_files"),
            decoded_captures: count("decoded_capture_files"),
            open_time: time("file_stream_setup_time"),
            poll_time: time("file_stream_poll_time"),
            selector_runs: count("selector_runs"),
            opened: count("file_streams_opened"),
            output_rows: count("output_rows"),
            output_batches: count("output_batches"),
            finished: count("file_streams_finished"),
            cancelled: count("file_streams_cancelled"),
            errors: count("file_stream_errors"),
        }
    }
}
struct ReservedStream {
    inner: SendableRecordBatchStream,
    pending: Option<super::decoded_payload::Pending>,
    _reservation: MemoryReservation,
    usage: Arc<Usage>,
    bound: usize,
    metrics: ScanMetrics,
    terminal: bool,
}
impl Drop for ReservedStream {
    fn drop(&mut self) {
        self.usage.active.fetch_sub(self.bound, Ordering::Relaxed);
        if !self.terminal {
            self.metrics.cancelled.add(1);
        }
    }
}
impl Stream for ReservedStream {
    type Item = Result<RecordBatch>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let timer = self.metrics.poll_time.clone();
        let timer = timer.timer();
        let result = self.inner.poll_next_unpin(cx);
        timer.done();
        match &result {
            Poll::Ready(Some(Ok(batch))) => {
                let timer = self.metrics.decoded_time.clone();
                let timer = timer.timer();
                if self.pending.as_mut().is_some_and(|p| !p.push(batch)) {
                    self.pending = None;
                }
                timer.done();
                self.metrics.output_rows.add(batch.num_rows());
                self.metrics.output_batches.add(1);
            }
            Poll::Ready(Some(Err(_))) if !self.terminal => {
                self.pending = None;
                self.metrics.errors.add(1);
                self.terminal = true;
            }
            Poll::Ready(None) if !self.terminal => {
                if self.pending.take().and_then(|p| p.finish()).is_some() {
                    self.metrics.decoded_captures.add(1);
                }
                self.metrics.finished.add(1);
                self.terminal = true;
            }
            _ => {}
        }
        result
    }
}
impl RecordBatchStream for ReservedStream {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
}

#[cfg(test)]
mod metric_tests {
    use super::*;
    use datafusion::arrow::{
        array::Int32Array,
        datatypes::{DataType, Field, Schema},
    };
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    fn batch() -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2]))],
        )
        .unwrap()
    }
    fn wrap(
        inner: SendableRecordBatchStream,
    ) -> (ReservedStream, ScanMetrics, Arc<Usage>, Arc<dyn MemoryPool>) {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024));
        let reservation = MemoryConsumer::new("test selection").register(&pool);
        reservation.try_grow(64).unwrap();
        let usage = Arc::new(Usage::default());
        usage.active.store(64, Ordering::Relaxed);
        let metrics = ScanMetrics::new(&ExecutionPlanMetricsSet::new(), 0);
        (
            ReservedStream {
                inner,
                pending: None,
                _reservation: reservation,
                usage: usage.clone(),
                bound: 64,
                metrics: metrics.clone(),
                terminal: false,
            },
            metrics,
            usage,
            pool,
        )
    }
    #[test]
    fn completed_stream_counts_rows_and_releases_reservation() {
        let b = batch();
        let inner = Box::pin(RecordBatchStreamAdapter::new(
            b.schema(),
            futures::stream::iter(vec![Ok(b)]),
        ));
        let (mut stream, metrics, usage, pool) = wrap(inner);
        futures::executor::block_on(async {
            assert_eq!(stream.next().await.unwrap().unwrap().num_rows(), 2);
            assert!(stream.next().await.is_none());
            assert!(stream.next().await.is_none());
        });
        drop(stream);
        assert_eq!(metrics.output_rows.value(), 2);
        assert_eq!(metrics.output_batches.value(), 1);
        assert_eq!(metrics.finished.value(), 1);
        assert_eq!(metrics.cancelled.value(), 0);
        assert_eq!(metrics.errors.value(), 0);
        assert_eq!(usage.active.load(Ordering::Relaxed), 0);
        assert_eq!(pool.reserved(), 0);
    }
    #[test]
    fn pending_stream_drop_is_cancellation_and_releases_reservation() {
        let inner = Box::pin(RecordBatchStreamAdapter::new(
            batch().schema(),
            futures::stream::pending(),
        ));
        let (mut stream, metrics, usage, pool) = wrap(inner);
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        assert!(Pin::new(&mut stream).poll_next(&mut cx).is_pending());
        drop(stream);
        assert_eq!(metrics.cancelled.value(), 1);
        assert_eq!(metrics.finished.value(), 0);
        assert_eq!(metrics.output_rows.value(), 0);
        assert_eq!(usage.active.load(Ordering::Relaxed), 0);
        assert_eq!(pool.reserved(), 0);
    }
    #[test]
    fn failed_stream_reports_error_not_cancellation() {
        let inner = Box::pin(RecordBatchStreamAdapter::new(
            batch().schema(),
            futures::stream::iter(vec![Err(DataFusionError::Execution(
                "injected read failure".into(),
            ))]),
        ));
        let (mut stream, metrics, usage, pool) = wrap(inner);
        assert!(futures::executor::block_on(stream.next()).unwrap().is_err());
        drop(stream);
        assert_eq!(metrics.errors.value(), 1);
        assert_eq!(metrics.finished.value(), 0);
        assert_eq!(metrics.cancelled.value(), 0);
        assert_eq!(usage.active.load(Ordering::Relaxed), 0);
        assert_eq!(pool.reserved(), 0);
    }
}
