//! DataFusion `TableProvider` and `ExecutionPlan` for Format v2 native columnar parts.
//!
//! Performs O(log G) primary-key binary search + per-granule `.mm` zone-map pruning,
//! projects only requested columns, and reads compressed granules in parallel across
//! DataFusion's worker partitions.

use std::{collections::BTreeMap, fmt, sync::Arc};

use async_trait::async_trait;
use datafusion::{
    arrow::datatypes::{Schema, SchemaRef},
    catalog::{Session, TableProvider},
    common::{
        stats::Precision, tree_node::TreeNodeRecursion, ColumnStatistics, DataFusionError,
        Result as DfResult, ScalarValue, Statistics,
    },
    datasource::TableType,
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::{BinaryExpr, Expr, Operator, TableProviderFilterPushDown},
    physical_expr::{EquivalenceProperties, LexOrdering, PhysicalExpr, PhysicalSortExpr},
    physical_plan::{
        execution_plan::{Boundedness, EmissionType},
        expressions::col as phys_col,
        stream::RecordBatchStreamAdapter,
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    },
};
use futures::StreamExt;

use crate::format_v2::{index::KeyValue, reader::PartReader, ColType};

const GRANULES_PER_BATCH: usize = 4; // 4 * 8,192 = 32,768 rows per Arrow batch

/// Format v2 table descriptor loaded from `lamina.tables` + `lamina.parts`.
#[derive(Debug, Clone)]
pub(crate) struct V2TableDesc {
    pub(crate) table_id: i64,
    pub(crate) name: String,
    pub(crate) schema: SchemaRef,
    pub(crate) sort_keys: Vec<usize>,
    pub(crate) row_count: u64,
    pub(crate) parts: Vec<Arc<PartReader>>,
}

#[derive(Debug)]
pub(crate) struct V2TableProvider {
    desc: V2TableDesc,
}

impl V2TableProvider {
    pub(crate) fn new(desc: V2TableDesc) -> Self {
        Self { desc }
    }
}

#[derive(Debug, Clone)]
enum ColPredicate {
    Eq(KeyValue),
    Range {
        lo: Option<(KeyValue, bool)>,
        hi: Option<(KeyValue, bool)>,
    },
    InList(Vec<KeyValue>),
}

fn scalar_to_key_value(col_type: ColType, sv: &ScalarValue) -> Option<KeyValue> {
    if sv.is_null() {
        return None;
    }
    match (col_type, sv) {
        (ColType::Bool, ScalarValue::Boolean(Some(v))) => Some(KeyValue::Bool(*v)),
        (ColType::I16, ScalarValue::Int16(Some(v))) => Some(KeyValue::I16(*v)),
        (ColType::I16, ScalarValue::Int32(Some(v))) => i16::try_from(*v).ok().map(KeyValue::I16),
        (ColType::I16, ScalarValue::Int64(Some(v))) => i16::try_from(*v).ok().map(KeyValue::I16),
        (ColType::I32, ScalarValue::Int32(Some(v))) => Some(KeyValue::I32(*v)),
        (ColType::I32, ScalarValue::Int64(Some(v))) => i32::try_from(*v).ok().map(KeyValue::I32),
        (ColType::I32, ScalarValue::Int16(Some(v))) => Some(KeyValue::I32(*v as i32)),
        (ColType::I64, ScalarValue::Int64(Some(v))) => Some(KeyValue::I64(*v)),
        (ColType::I64, ScalarValue::Int32(Some(v))) => Some(KeyValue::I64(*v as i64)),
        (ColType::I64, ScalarValue::Int16(Some(v))) => Some(KeyValue::I64(*v as i64)),
        (ColType::F64, ScalarValue::Float64(Some(v))) => Some(KeyValue::F64(*v)),
        (ColType::F64, ScalarValue::Float32(Some(v))) => Some(KeyValue::F64(*v as f64)),
        (ColType::F64, ScalarValue::Int64(Some(v))) => Some(KeyValue::F64(*v as f64)),
        (ColType::Date32, ScalarValue::Date32(Some(v))) => Some(KeyValue::Date32(*v)),
        (ColType::TsMicro, ScalarValue::TimestampMicrosecond(Some(v), _)) => {
            Some(KeyValue::TsMicro(*v))
        }
        (ColType::Utf8, ScalarValue::Utf8(Some(s)))
        | (ColType::Utf8, ScalarValue::LargeUtf8(Some(s)))
        | (ColType::Utf8, ScalarValue::Utf8View(Some(s))) => Some(KeyValue::Utf8(s.clone())),
        _ => None,
    }
}

fn unwrap_cast(expr: &Expr) -> &Expr {
    match expr {
        Expr::Cast(c) => unwrap_cast(&c.expr),
        Expr::TryCast(c) => unwrap_cast(&c.expr),
        other => other,
    }
}

fn extract_predicates(
    expr: &Expr,
    schema: &Schema,
    col_types: &[ColType],
    out: &mut Vec<(usize, ColPredicate)>,
) {
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
            Operator::And => {
                extract_predicates(left, schema, col_types, out);
                extract_predicates(right, schema, col_types, out);
            }
            Operator::Eq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq => {
                let (col_expr, lit_expr, flipped) = match (unwrap_cast(left), unwrap_cast(right)) {
                    (Expr::Column(c), Expr::Literal(sv, _)) => (c, sv, false),
                    (Expr::Literal(sv, _), Expr::Column(c)) => (c, sv, true),
                    _ => return,
                };
                let Ok(col_idx) = schema.index_of(&col_expr.name) else {
                    return;
                };
                let Some(kv) = scalar_to_key_value(col_types[col_idx], lit_expr) else {
                    return;
                };
                let eff_op = if flipped {
                    match op {
                        Operator::Lt => Operator::Gt,
                        Operator::LtEq => Operator::GtEq,
                        Operator::Gt => Operator::Lt,
                        Operator::GtEq => Operator::LtEq,
                        other => *other,
                    }
                } else {
                    *op
                };
                let pred = match eff_op {
                    Operator::Eq => ColPredicate::Eq(kv),
                    Operator::Gt => ColPredicate::Range {
                        lo: Some((kv, false)),
                        hi: None,
                    },
                    Operator::GtEq => ColPredicate::Range {
                        lo: Some((kv, true)),
                        hi: None,
                    },
                    Operator::Lt => ColPredicate::Range {
                        lo: None,
                        hi: Some((kv, false)),
                    },
                    Operator::LtEq => ColPredicate::Range {
                        lo: None,
                        hi: Some((kv, true)),
                    },
                    _ => return,
                };
                out.push((col_idx, pred));
            }
            _ => {}
        },
        Expr::Between(b) if !b.negated => {
            if let (Expr::Column(c), Expr::Literal(lo_sv, _), Expr::Literal(hi_sv, _)) = (
                unwrap_cast(&b.expr),
                unwrap_cast(&b.low),
                unwrap_cast(&b.high),
            ) {
                if let Ok(col_idx) = schema.index_of(&c.name) {
                    if let (Some(lo), Some(hi)) = (
                        scalar_to_key_value(col_types[col_idx], lo_sv),
                        scalar_to_key_value(col_types[col_idx], hi_sv),
                    ) {
                        out.push((
                            col_idx,
                            ColPredicate::Range {
                                lo: Some((lo, true)),
                                hi: Some((hi, true)),
                            },
                        ));
                    }
                }
            }
        }
        Expr::InList(in_list) if !in_list.negated => {
            if let Expr::Column(c) = unwrap_cast(&in_list.expr) {
                if let Ok(col_idx) = schema.index_of(&c.name) {
                    let mut vals = Vec::with_capacity(in_list.list.len());
                    for item in &in_list.list {
                        if let Expr::Literal(sv, _) = unwrap_cast(item) {
                            if let Some(kv) = scalar_to_key_value(col_types[col_idx], sv) {
                                vals.push(kv);
                            } else {
                                return;
                            }
                        } else {
                            return;
                        }
                    }
                    if !vals.is_empty() {
                        out.push((col_idx, ColPredicate::InList(vals)));
                    }
                }
            }
        }
        _ => {}
    }
}

/// Prune granules of `part` using `primary.idx` binary search + per-column `.mm` zone maps.
fn prune_part_granules(
    part: &PartReader,
    preds: &[(usize, ColPredicate)],
) -> std::result::Result<Vec<usize>, String> {
    let meta = part.meta();
    let num_granules = meta.granule_count as usize;
    if num_granules == 0 {
        return Ok(Vec::new());
    }
    if preds.is_empty() {
        return Ok((0..num_granules).collect());
    }

    // 1. Primary-key equality prefix binary search.
    let mut eq_map: BTreeMap<usize, &KeyValue> = BTreeMap::new();
    for (col_idx, pred) in preds {
        if let ColPredicate::Eq(kv) = pred {
            eq_map.insert(*col_idx, kv);
        }
    }
    let (mut lo, mut hi) = (0usize, num_granules);
    if !meta.sort_keys.is_empty() {
        let mut prefix = Vec::new();
        for &sk in &meta.sort_keys {
            if let Some(kv) = eq_map.get(&sk) {
                prefix.push((*kv).clone());
            } else {
                break;
            }
        }
        if !prefix.is_empty() {
            if let Some(pk_idx) = part.primary_index()? {
                let (plo, phi) = pk_idx.range_for_prefix(&prefix);
                lo = lo.max(plo);
                hi = hi.min(phi);
            }
        }
    }
    if lo >= hi {
        return Ok(Vec::new());
    }

    // 2. Per-granule zone-map pruning across all predicate columns.
    let mut surviving: Vec<usize> = (lo..hi).collect();
    for (col_idx, pred) in preds {
        let zm = part.zone_maps(*col_idx)?;
        let ct = meta.columns[*col_idx].col_type;
        surviving.retain(|&g| {
            let g_rows = meta.granule_row_count(g);
            match pred {
                ColPredicate::Eq(kv) => zm.may_match_eq(ct, g, kv, g_rows),
                ColPredicate::Range { lo, hi } => zm.may_match_range(
                    ct,
                    g,
                    lo.as_ref().map(|(v, inc)| (v, *inc)),
                    hi.as_ref().map(|(v, inc)| (v, *inc)),
                    g_rows,
                ),
                ColPredicate::InList(vals) => {
                    vals.iter().any(|kv| zm.may_match_eq(ct, g, kv, g_rows))
                }
            }
        });
        if surviving.is_empty() {
            break;
        }
    }
    Ok(surviving)
}

#[async_trait]
impl TableProvider for V2TableProvider {
    fn schema(&self) -> SchemaRef {
        self.desc.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let proj: Vec<usize> = match projection {
            Some(p) => p.clone(),
            None => (0..self.desc.schema.fields().len()).collect(),
        };
        let projected_fields: Vec<_> = proj
            .iter()
            .map(|&i| self.desc.schema.field(i).clone())
            .collect();
        let projected_schema = Arc::new(Schema::new(projected_fields));

        let col_types: Vec<ColType> = self
            .desc
            .schema
            .fields()
            .iter()
            .map(|f| ColType::from_arrow(f.data_type()))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(DataFusionError::Execution)?;

        let mut preds = Vec::new();
        for f in filters {
            extract_predicates(f, &self.desc.schema, &col_types, &mut preds);
        }

        // Prune granules across all parts.
        let mut tasks: Vec<(Arc<PartReader>, Vec<usize>)> = Vec::new();
        let mut exact_rows: usize = 0;
        for part in &self.desc.parts {
            let granules = prune_part_granules(part, &preds).map_err(DataFusionError::Execution)?;
            for &g in &granules {
                exact_rows += part.meta().granule_row_count(g);
            }
            for chunk in granules.chunks(GRANULES_PER_BATCH) {
                tasks.push((part.clone(), chunk.to_vec()));
            }
        }

        let target_partitions = state.config().target_partitions().max(1);
        let effective_limit = if filters.is_empty() { limit } else { None };

        // Check if we can preserve sort ordering across partitions:
        // Each part is sorted and non-overlapping; if we assign 1 partition per part (or
        // contiguous part ranges), DataFusion can use SortPreservingMergeExec with zero SortExec!
        let can_preserve_order = !self.desc.sort_keys.is_empty()
            && self.desc.sort_keys.iter().all(|sk| proj.contains(sk));

        let mut partition_tasks: Vec<Vec<(Arc<PartReader>, Vec<usize>)>> = Vec::new();
        if tasks.is_empty() {
            partition_tasks.push(Vec::new());
        } else if can_preserve_order {
            // Keep tasks grouped in part order into up to `target_partitions` contiguous slices.
            let num_parts_out = target_partitions.min(tasks.len()).max(1);
            let per_part = tasks.len().div_ceil(num_parts_out);
            for chunk in tasks.chunks(per_part) {
                partition_tasks.push(chunk.to_vec());
            }
        } else {
            // Round-robin tasks across `target_partitions` for maximum load balance.
            let num_parts_out = target_partitions.min(tasks.len()).max(1);
            partition_tasks.resize_with(num_parts_out, Vec::new);
            for (i, task) in tasks.into_iter().enumerate() {
                partition_tasks[i % num_parts_out].push(task);
            }
        }

        let mut eq_props = EquivalenceProperties::new(projected_schema.clone());
        if can_preserve_order {
            let sort_exprs: Vec<PhysicalSortExpr> = self
                .desc
                .sort_keys
                .iter()
                .filter_map(|&sk| {
                    let pos = proj.iter().position(|&p| p == sk)?;
                    let name = projected_schema.field(pos).name();
                    let expr = phys_col(name, &projected_schema).ok()?;
                    Some(PhysicalSortExpr {
                        expr,
                        options: datafusion::arrow::compute::SortOptions {
                            descending: false,
                            nulls_first: false,
                        },
                    })
                })
                .collect();
            if let Some(ordering) = LexOrdering::new(sort_exprs) {
                eq_props.add_orderings([ordering]);
            }
        }

        let num_out = partition_tasks.len();
        let properties = Arc::new(PlanProperties::new(
            eq_props,
            Partitioning::UnknownPartitioning(num_out),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));

        let unfiltered = filters.is_empty();
        Ok(Arc::new(V2ScanExec {
            table_name: self.desc.name.clone(),
            projected_schema,
            projection: proj,
            partition_tasks,
            limit: effective_limit,
            exact_rows: if unfiltered { Some(exact_rows) } else { None },
            properties,
        }))
    }
}

#[derive(Debug)]
struct V2ScanExec {
    table_name: String,
    projected_schema: SchemaRef,
    projection: Vec<usize>,
    partition_tasks: Vec<Vec<(Arc<PartReader>, Vec<usize>)>>,
    limit: Option<usize>,
    exact_rows: Option<usize>,
    properties: Arc<PlanProperties>,
}

impl DisplayAs for V2ScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let total_granules: usize = self
            .partition_tasks
            .iter()
            .flat_map(|p| p.iter())
            .map(|(_, g)| g.len())
            .sum();
        write!(
            f,
            "V2ScanExec: table={}, partitions={}, granules={}, projection={:?}",
            self.table_name,
            self.partition_tasks.len(),
            total_granules,
            self.projection
        )
    }
}

impl ExecutionPlan for V2ScanExec {
    fn name(&self) -> &str {
        "V2ScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "V2ScanExec has no children".into(),
            ));
        }
        Ok(self)
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn partition_statistics(&self, partition: Option<usize>) -> DfResult<Arc<Statistics>> {
        let col_stats = vec![ColumnStatistics::new_unknown(); self.projected_schema.fields().len()];
        let num_rows = match (partition, self.exact_rows) {
            (None, Some(rows)) => Precision::Exact(rows),
            (Some(p), Some(_)) => {
                let rows: usize = self.partition_tasks[p]
                    .iter()
                    .flat_map(|(part, gs)| gs.iter().map(|&g| part.meta().granule_row_count(g)))
                    .sum();
                Precision::Exact(rows)
            }
            _ => Precision::Absent,
        };
        Ok(Arc::new(Statistics {
            num_rows,
            total_byte_size: Precision::Absent,
            column_statistics: col_stats,
        }))
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        let tasks = self.partition_tasks[partition].clone();
        let proj = self.projection.clone();
        let limit = self.limit;
        let schema = self.projected_schema.clone();

        let stream = futures::stream::unfold(
            (tasks.into_iter(), 0usize),
            move |(mut iter, mut emitted)| {
                let proj = proj.clone();
                async move {
                    if let Some(lim) = limit {
                        if emitted >= lim {
                            return None;
                        }
                    }
                    let (part, granules) = iter.next()?;
                    let res = tokio::task::spawn_blocking(move || {
                        part.read_granules_batch(&proj, &granules)
                    })
                    .await;
                    let batch = match res {
                        Ok(Ok(mut b)) => {
                            if let Some(lim) = limit {
                                let rem = lim.saturating_sub(emitted);
                                if b.num_rows() > rem {
                                    b = b.slice(0, rem);
                                }
                            }
                            emitted += b.num_rows();
                            Ok(b)
                        }
                        Ok(Err(e)) => Err(DataFusionError::Execution(e)),
                        Err(e) => Err(DataFusionError::Execution(format!(
                            "v2 scan worker join error: {e}"
                        ))),
                    };
                    Some((batch, (iter, emitted)))
                }
            },
        )
        .boxed();

        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}
