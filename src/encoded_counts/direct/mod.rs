//! Multi-column reductions over the same immutable, statement-owned segments.
mod decoder;
mod plan;
mod read;
mod reader;
use super::{fallback, Error, Outcome};
use crate::store::PgStore;
use datafusion::{
    execution::{cache::cache_manager::FileMetadataCache, memory_pool::MemoryConsumer},
    logical_expr::{LogicalPlan, TableSource},
    prelude::SessionContext,
};
use datafusion_datasource_parquet::metadata::CachedParquetMetaData;
use object_store::path::Path;
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc, time::Instant};

pub(super) async fn execute(
    ctx: &SessionContext,
    original: &LogicalPlan,
    sources: &BTreeMap<String, Arc<dyn TableSource>>,
    store: Arc<PgStore>,
    cache: &FileMetadataCache,
) -> Result<Outcome, Error> {
    let Some(candidate) = plan::candidate(original, sources) else {
        return Ok(fallback("unsupported logical plan or provider"));
    };
    let prefix = Path::from(candidate.table.as_str());
    let files = store
        .segments
        .iter()
        .filter(|(p, _)| p.prefix_match(&prefix).is_some());
    let count = files.clone().count();
    if count == 0 {
        return Ok(fallback("no owned segments"));
    }
    let Some(bookkeeping) = files.clone().try_fold(0usize, |n, (p, _)| {
        n.checked_add(p.as_ref().len().checked_mul(2)?.checked_add(1024)?)
    }) else {
        return Ok(fallback("file bookkeeping overflow"));
    };
    let pool = ctx.runtime_env().memory_pool.clone();
    // Charge before allocating the input list. The collector also accounts for
    // this list, conservatively overlapping charges until execution finishes.
    let mut input_memory = MemoryConsumer::new("encoded multi input list").register(&pool);
    if input_memory.try_grow(bookkeeping).is_err() {
        return Ok(fallback("input reservation failed"));
    }
    let mut inputs = Vec::with_capacity(count);
    for (path, segment) in files {
        let Some(entry) = cache.get(path) else {
            return Ok(fallback("metadata cache miss"));
        };
        if !entry.is_valid_for(&segment.meta) {
            return Ok(fallback("metadata identity mismatch"));
        }
        let Some(parquet) = entry
            .file_metadata
            .as_any()
            .downcast_ref::<CachedParquetMetaData>()
        else {
            return Ok(fallback("unsupported metadata"));
        };
        let metadata = parquet.parquet_metadata().clone();
        let mut columns = Vec::with_capacity(candidate.keys.len());
        for key in &candidate.keys {
            let Some(column) = metadata
                .file_metadata()
                .schema_descr()
                .columns()
                .iter()
                .position(|c| c.name() == key.name && c.path().parts().len() == 1)
            else {
                return Ok(fallback("encoded key not a flat stored column"));
            };
            columns.push(column);
        }
        inputs.push(reader::Input {
            object: segment.meta.clone(),
            metadata,
            columns,
        });
    }
    let started = Instant::now();
    let Some(statistics) = reader::collect(Arc::new(inputs), store, pool).await? else {
        return Ok(fallback("multi-column reader admission or memory limit"));
    };
    let replacement = match candidate.replace(&statistics.columns) {
        Ok(plan) => plan,
        Err(_) => return Ok(fallback("multi-column numeric or replacement admission")),
    };
    let profile = json!({"used":true,"kind":"direct_sum_count_avg","direct_statistics":true,
        "input_rows":statistics.rows,"files":count,"partitions":count.min(4),
        "columns":candidate.keys.len(),
        "key_source_indices":candidate.keys.iter().map(|k| k.index).collect::<Vec<_>>(),
        "elapsed_ms":started.elapsed().as_secs_f64()*1000.0,
        "peak_reserved_bytes_upper_bound":statistics.peak_reserved_bytes_upper_bound + bookkeeping,
        "scope":"snapshot-owned direct integer statistics; ordinary DataFusion remainder"});
    Ok(Outcome {
        plan: Some(replacement),
        profile,
        _reservation: Some(statistics.into_reservation()),
    })
}
