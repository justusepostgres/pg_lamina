//! Opt-in dictionary predicates over the current PostgreSQL catalog snapshot.
mod admission;
mod columns;
mod dictionary_contains;
mod grouped;
mod normalize;
mod predicate_cache;
mod rewrite;

use crate::store::PgStore;
use datafusion::{
    common::tree_node::{Transformed, TreeNode, TreeNodeRecursion},
    datasource::{
        physical_plan::{FileGroup, FileScanConfig},
        source::DataSourceExec,
    },
    execution::{
        cache::cache_manager::FileMetadataCache,
        memory_pool::{MemoryConsumer, MemoryReservation},
    },
    logical_expr::{LogicalPlan, ScalarUDF},
    physical_plan::ExecutionPlan,
    prelude::SessionContext,
};
use datafusion_datasource_parquet::metadata::CachedParquetMetaData;
use serde_json::{json, Value};
use std::sync::Arc;
type Error = Box<dyn std::error::Error + Send + Sync>;

pub struct Attempt {
    pub plan: LogicalPlan,
    pub files: usize,
    reason: &'static str,
    udf: Arc<dictionary_contains::DictionaryContains>,
    _reservation: MemoryReservation,
}
impl Attempt {
    pub fn profile(&self) -> Value {
        json!({"files":self.files,"reason":self.reason,"predicate":self.udf.metrics()})
    }
}

pub async fn prepare(
    ctx: &SessionContext,
    plan: LogicalPlan,
    store: &PgStore,
    cache: &FileMetadataCache,
) -> Result<Attempt, Error> {
    // Normalization is part of the proposed dictionary path, not a fallback
    // rewrite. Ordinary LIKE predicates must remain visible to existing caches
    // when no dictionary column or file can be admitted.
    let normalized = normalize::filters(plan.clone())?;
    let pool = ctx.runtime_env().memory_pool.clone();
    let udf = Arc::new(dictionary_contains::DictionaryContains::new(pool.clone()));
    ctx.register_udf(ScalarUDF::new_from_shared_impl(udf.clone()));
    let reservation = MemoryConsumer::new("dictionary filter file bookkeeping").register(&pool);
    let mut result = Attempt {
        plan,
        files: 0,
        reason: "unsupported query",
        udf,
        _reservation: reservation,
    };
    if columns::select(&normalized).is_empty() {
        return Ok(result);
    }
    let mut source = None;
    normalized.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node {
            source = Some((scan.table_name.table().to_owned(), scan.source.schema()));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let Some((table, schema)) = source else {
        return Ok(result);
    };
    let prefix = format!("{table}/");
    let files = store
        .segments
        .iter()
        .filter(|(p, _)| p.as_ref().starts_with(&prefix))
        .collect::<Vec<_>>();
    if files.is_empty() {
        return Ok(result);
    }
    // Reserve URL and branch bookkeeping before constructing the replacement.
    let bound = files.iter().try_fold(0usize, |n, (p, _)| {
        n.checked_add(p.as_ref().len().checked_mul(4)?.checked_add(4096)?)
    });
    let Some(bound) = bound else {
        result.reason = "bookkeeping overflow";
        return Ok(result);
    };
    if result._reservation.try_grow(bound).is_err() {
        result.reason = "bookkeeping budget";
        return Ok(result);
    }
    let mut urls = Vec::with_capacity(files.len());
    let mut metadata = Vec::with_capacity(files.len());
    for (path, segment) in files {
        let Some(entry) = cache.get(path) else {
            result.reason = "metadata cache miss";
            return Ok(result);
        };
        if !entry.is_valid_for(&segment.meta) {
            result.reason = "metadata identity mismatch";
            return Ok(result);
        }
        let Some(parquet) = entry
            .file_metadata
            .as_any()
            .downcast_ref::<CachedParquetMetaData>()
        else {
            result.reason = "unsupported metadata";
            return Ok(result);
        };
        urls.push(format!("memory://lamina/{path}"));
        metadata.push(parquet.parquet_metadata().clone());
    }
    let (plan, files) = grouped::prepare(
        ctx,
        normalized,
        &urls,
        &metadata,
        &schema,
        Arc::new(ScalarUDF::new_from_shared_impl(result.udf.clone())),
    )
    .await?;
    if files > 0 {
        result.plan = plan;
    }
    result.files = files;
    result.reason = if files > 0 {
        "dictionary predicates"
    } else {
        "ordinary fallback"
    };
    Ok(result)
}

/// Reattach native dictionary schemas after deserializing fresh physical nodes.
pub fn attach(plan: Arc<dyn ExecutionPlan>) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
    Ok(plan
        .transform_up(|node| {
            let Some(scan) = node.downcast_ref::<DataSourceExec>() else {
                return Ok(Transformed::no(node));
            };
            let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
                return Ok(Transformed::no(node));
            };
            let schema = config.file_schema().clone();
            if !schema.fields().iter().any(|f| {
                matches!(
                    f.data_type(),
                    datafusion::arrow::datatypes::DataType::Dictionary(_, _)
                )
            }) {
                return Ok(Transformed::no(node));
            }
            let mut config = config.clone();
            config.file_groups = config
                .file_groups
                .iter()
                .map(|group| {
                    let files = group
                        .iter()
                        .map(|file| file.clone().with_arrow_schema(schema.clone()))
                        .collect();
                    let replacement = FileGroup::new(files);
                    match group.file_statistics(None) {
                        Some(stats) => replacement.with_statistics(Arc::new(stats.clone())),
                        None => replacement,
                    }
                })
                .collect();
            Ok(Transformed::yes(
                Arc::new(scan.clone().with_data_source(Arc::new(config))) as Arc<dyn ExecutionPlan>,
            ))
        })?
        .data)
}
