//! Exact integer group counts over immutable, statement-owned PostgreSQL bytes.
//! Enabled only by the experimental, default-off lamina.encoded_counts GUC.
mod chunk;
mod direct;
mod extrema;
pub(crate) use extrema::Cache as ExtremaCache;
mod decoder;
mod multi;
mod multi_plan;
mod multi_reader;
mod plan;
mod read;
mod scalar_plan;
use crate::store::PgStore;
use datafusion::{
    execution::{
        cache::cache_manager::FileMetadataCache,
        memory_pool::{MemoryConsumer, MemoryReservation},
    },
    logical_expr::{LogicalPlan, TableSource},
    prelude::SessionContext,
};
use datafusion_datasource_parquet::metadata::CachedParquetMetaData;
pub(crate) use multi_plan::scalar::Statistics as IntegerStatistics;
use serde_json::{json, Value};
use std::{collections::BTreeMap, sync::Arc, time::Instant};
use tokio::task::JoinSet;
type Error = Box<dyn std::error::Error + Send + Sync>;

enum Candidate {
    Grouped(plan::Candidate),
    Scalar(scalar_plan::Candidate),
}
impl Candidate {
    fn input(&self) -> (&str, &str, usize) {
        match self {
            Self::Grouped(c) => (&c.table, &c.key_name, c.key_index),
            Self::Scalar(c) => (&c.table, &c.key_name, c.key_index),
        }
    }
    fn kind(&self) -> &'static str {
        match self {
            Self::Grouped(_) => "grouped_count",
            Self::Scalar(_) => "scalar_sum_count",
        }
    }
    async fn replace(
        &self,
        ctx: &SessionContext,
        counts: &decoder::Counts,
        nulls: u64,
    ) -> Result<LogicalPlan, Error> {
        match self {
            Self::Grouped(c) => c.replace(ctx, counts, nulls).await.map_err(|e| e.into()),
            Self::Scalar(c) => c.replace(counts, nulls),
        }
    }
}

pub struct Outcome {
    pub plan: Option<LogicalPlan>,
    pub profile: Value,
    // Retain input/output array and bookkeeping allowance until execution ends.
    _reservation: Option<MemoryReservation>,
}
fn fallback(reason: &str) -> Outcome {
    Outcome {
        plan: None,
        profile: json!({"used":false,"reason":reason}),
        _reservation: None,
    }
}
struct Partial {
    counts: decoder::Counts,
    nulls: u64,
    rows: u64,
    peak: usize,
    _reservation: MemoryReservation,
}
async fn stop<T: 'static>(tasks: &mut JoinSet<T>) {
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
}

async fn conversion_totals(
    ctx: &SessionContext,
    original: &LogicalPlan,
    sources: &BTreeMap<String, Arc<dyn TableSource>>,
    store: &PgStore,
    cache: &crate::frequency::Cache,
) -> Result<Option<Outcome>, Error> {
    let Some(candidate) = multi_plan::candidate(original, sources) else {
        return Ok(None);
    };
    let mut reservation =
        MemoryConsumer::new("integer conversion totals").register(&ctx.runtime_env().memory_pool);
    if reservation
        .try_grow(64 * 1024 * candidate.keys.len())
        .is_err()
    {
        return Ok(None);
    }
    let mut stats = Vec::with_capacity(candidate.keys.len());
    for key in &candidate.keys {
        let Some(column) =
            crate::frequency::integer::totals(&candidate.scan, &key.name, sources, store, cache)
                .await?
        else {
            return Ok(None);
        };
        stats.push(column);
    }
    let Ok(plan) = candidate.replace_statistics(&stats) else {
        return Ok(None);
    };
    Ok(Some(Outcome {
        plan: Some(plan),
        profile: json!({"used":true,"strategy":"integer_conversion_totals","columns":stats.len()}),
        _reservation: Some(reservation),
    }))
}

/// Return the owned table name if `original` matches any encoded-count,
/// direct-statistics, or footer-extrema candidate shape that reads cached
/// Parquet footers. Used to avoid eagerly prefetching all segment footers for
/// unrelated queries (such as selective pruned scans).
pub fn candidate_table(
    original: &LogicalPlan,
    sources: &BTreeMap<String, Arc<dyn TableSource>>,
    direct_statistics: bool,
) -> Option<String> {
    if direct_statistics {
        if let Some(table) = extrema::candidate_table(original, sources) {
            return Some(table.to_owned());
        }
    }
    if let Some(c) = plan::candidate(original, sources) {
        return Some(c.table.clone());
    }
    if let Some(c) = scalar_plan::candidate(original, sources) {
        return Some(c.table.clone());
    }
    if let Some(c) = multi_plan::candidate(original, sources) {
        return Some(c.table.clone());
    }
    None
}

pub async fn execute(
    ctx: &SessionContext,
    original: &LogicalPlan,
    sources: &BTreeMap<String, Arc<dyn TableSource>>,
    store: Arc<PgStore>,
    cache: &FileMetadataCache,
    direct_statistics: bool,
    extrema_cache: &ExtremaCache,
    frequencies: Option<&crate::frequency::Cache>,
) -> Result<Outcome, Error> {
    if direct_statistics {
        if let Some(result) = extrema::execute(original, sources, &store, cache, extrema_cache) {
            return Ok(result);
        }
    }
    let grouped = plan::candidate(original, sources);
    if let (Some(frequencies), Some(grouped)) = (frequencies, &grouped) {
        let mut reservation = MemoryConsumer::new("complete integer frequencies")
            .register(&ctx.runtime_env().memory_pool);
        if reservation.try_grow(64 * 1024).is_ok() {
            if let Some((counts, nulls, hit)) = crate::frequency::integer::complete_counts(
                &grouped.scan,
                &grouped.key_name,
                sources,
                &store,
                frequencies,
            )
            .await?
            {
                let plan = grouped.replace(ctx, &counts, nulls).await?;
                return Ok(Outcome {
                    plan: Some(plan),
                    profile: json!({"used":true,"strategy":"complete_integer_frequencies","keys":counts.len(),"summary_cache_hit":hit}),
                    _reservation: Some(reservation),
                });
            }
        }
    }
    if let Some(cache) = frequencies {
        if let Some(outcome) = conversion_totals(ctx, original, sources, &store, cache).await? {
            return Ok(outcome);
        }
    }
    if direct_statistics {
        let result = direct::execute(ctx, original, sources, store.clone(), cache).await?;
        if result.plan.is_some() {
            return Ok(result);
        }
    }
    let Some(candidate) = grouped
        .map(Candidate::Grouped)
        .or_else(|| scalar_plan::candidate(original, sources).map(Candidate::Scalar))
    else {
        return multi::execute(ctx, original, sources, store, cache).await;
    };
    let (table, key_name, key_index) = candidate.input();
    let files = store.table_segments(table);
    let count = files.clone().count();
    if count == 0 {
        return Ok(fallback("no owned segments"));
    }
    let Some(bookkeeping) = files.clone().try_fold(0usize, |n, (path, _)| {
        n.checked_add(path.as_ref().len().checked_mul(2)?.checked_add(1024)?)
    }) else {
        return Ok(fallback("file bookkeeping overflow"));
    };
    let pool = ctx.runtime_env().memory_pool.clone();
    let mut reservation = MemoryConsumer::new("encoded count result and files").register(&pool);
    let Some(bound) = bookkeeping.checked_add(read::MAP_BOUND + 16 * 1024 * 1024) else {
        return Ok(fallback("result reservation overflow"));
    };
    if reservation.try_grow(bound).is_err() {
        return Ok(fallback("result reservation failed"));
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
        let schema = metadata.file_metadata().schema_descr();
        let Some(column) = schema
            .columns()
            .iter()
            .position(|c| c.name() == key_name && c.path().parts().len() == 1)
        else {
            return Ok(fallback("encoded key not a flat stored column"));
        };
        inputs.push((segment.meta.clone(), metadata, column));
    }
    let inputs = Arc::new(inputs);
    let partitions = inputs.len().min(4);
    let started = Instant::now();
    let mut jobs = JoinSet::new();
    for partition in 0..partitions {
        let inputs = inputs.clone();
        let pool = pool.clone();
        let store = store.clone();
        jobs.spawn(async move {
            let mut memory = MemoryConsumer::new("encoded count worker groups").register(&pool);
            if memory.try_grow(read::MAP_BOUND).is_err() {
                return Ok(None);
            }
            let mut result = Partial {
                counts: decoder::Counts::new(),
                nulls: 0,
                rows: 0,
                peak: read::MAP_BOUND,
                _reservation: memory,
            };
            for (object, metadata, column) in inputs.iter().skip(partition).step_by(partitions) {
                let Some(part) =
                    read::read_file(store.clone(), object, metadata, *column, &pool).await?
                else {
                    return Ok(None);
                };
                result.peak = result.peak.max(read::MAP_BOUND + part.peak_reserved_bytes);
                result.rows = result
                    .rows
                    .checked_add(part.rows)
                    .ok_or("worker row overflow")?;
                result.nulls = result
                    .nulls
                    .checked_add(part.nulls)
                    .ok_or("worker null overflow")?;
                for (&key, &count) in &part.counts {
                    if decoder::add(&mut result.counts, key, count, decoder::MAX_GROUPS).is_err() {
                        return Ok(None);
                    }
                }
            }
            Ok::<_, Error>(Some(result))
        });
    }
    let mut counts = decoder::Counts::new();
    let mut nulls = 0u64;
    let mut rows = 0u64;
    let mut peak = bound;
    while let Some(result) = jobs.join_next().await {
        let part = match result {
            Ok(Ok(Some(part))) => part,
            Ok(Ok(None)) => {
                stop(&mut jobs).await;
                return Ok(fallback("worker admission or memory limit"));
            }
            Ok(Err(error)) => {
                stop(&mut jobs).await;
                return Err(error);
            }
            Err(error) => {
                stop(&mut jobs).await;
                return Err(error.into());
            }
        };
        let merged = (|| -> Result<(), Error> {
            rows = rows.checked_add(part.rows).ok_or("total row overflow")?;
            nulls = nulls.checked_add(part.nulls).ok_or("total null overflow")?;
            peak = peak
                .checked_add(part.peak)
                .ok_or("reservation metric overflow")?;
            for (&key, &count) in &part.counts {
                decoder::add(&mut counts, key, count, decoder::MAX_GROUPS)?;
            }
            Ok(())
        })();
        if merged.is_err() {
            stop(&mut jobs).await;
            return Ok(fallback("merged group limit"));
        }
    }
    let replacement = match candidate.replace(ctx, &counts, nulls).await {
        Ok(plan) => plan,
        Err(_) => return Ok(fallback("histogram replacement unsupported")),
    };
    Ok(Outcome {
        plan: Some(replacement),
        profile: json!({"used":true,"kind":candidate.kind(),"input_rows":rows,"files":inputs.len(),"partitions":partitions,
            "groups_before_filter":counts.len()+usize::from(nulls>0),"elapsed_ms":started.elapsed().as_secs_f64()*1000.0,
            "peak_reserved_bytes_upper_bound":peak,"key_source_index":key_index,
            "scope":"snapshot-owned encoded integer frequencies; ordinary DataFusion remainder"}),
        _reservation: Some(reservation),
    })
}
