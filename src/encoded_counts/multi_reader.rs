//! Experimental multi-column coordinator over the production bounded reader.
//! Input metadata and object identities must belong to one immutable snapshot.
use super::{decoder, read};
use datafusion::{
    execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation},
    parquet::file::metadata::ParquetMetaData,
};
use object_store::{ObjectMeta, ObjectStore};
use std::sync::Arc;
use tokio::task::JoinSet;
type Error = Box<dyn std::error::Error + Send + Sync>;
#[derive(Clone)]
pub struct Input {
    pub object: ObjectMeta,
    pub metadata: Arc<ParquetMetaData>,
    pub columns: Vec<usize>,
}
pub struct Histograms {
    pub columns: Vec<(decoder::Counts, u64)>,
    pub rows: u64,
    pub peak_reserved_bytes_upper_bound: usize,
    // Last: map allocations must be freed before their allowance is released.
    _reservation: MemoryReservation,
}
async fn stop<T: 'static>(jobs: &mut JoinSet<T>) {
    jobs.abort_all();
    while jobs.join_next().await.is_some() {}
}
fn merge(
    target: &mut [(decoder::Counts, u64)],
    part: &[(decoder::Counts, u64)],
) -> Result<(), Error> {
    if target.len() != part.len() {
        return Err("column count mismatch".into());
    }
    for ((counts, nulls), (incoming, n)) in target.iter_mut().zip(part) {
        *nulls = nulls.checked_add(*n).ok_or("null count overflow")?;
        for (&key, &count) in incoming {
            decoder::add(counts, key, count, decoder::MAX_GROUPS)?;
        }
    }
    Ok(())
}
pub async fn collect(
    inputs: Arc<Vec<Input>>,
    store: Arc<dyn ObjectStore>,
    pool: Arc<dyn MemoryPool>,
) -> Result<Option<Histograms>, Error> {
    let Some(first) = inputs.first() else {
        return Ok(None);
    };
    let keys = first.columns.len();
    if !(1..=8).contains(&keys) || inputs.iter().any(|f| f.columns.len() != keys) {
        return Ok(None);
    }
    let bookkeeping = inputs
        .iter()
        .try_fold(0usize, |n, f| {
            n.checked_add(
                f.object
                    .location
                    .as_ref()
                    .len()
                    .checked_mul(2)?
                    .checked_add(1024)?,
            )
        })
        .ok_or("file bookkeeping overflow")?;
    let map_bound = keys
        .checked_mul(read::MAP_BOUND)
        .ok_or("map bound overflow")?;
    let output_bound = map_bound
        .checked_add(bookkeeping)
        .and_then(|n| n.checked_add(16 * 1024 * 1024))
        .ok_or("result bound overflow")?;
    let mut memory = MemoryConsumer::new("encoded multi result maps").register(&pool);
    if memory.try_grow(output_bound).is_err() {
        return Ok(None);
    }
    let mut result = Histograms {
        columns: vec![(decoder::Counts::new(), 0); keys],
        rows: 0,
        peak_reserved_bytes_upper_bound: output_bound,
        _reservation: memory,
    };
    let partitions = inputs.len().min(4);
    let mut jobs = JoinSet::new();
    for partition in 0..partitions {
        let inputs = inputs.clone();
        let store = store.clone();
        let pool = pool.clone();
        jobs.spawn(async move {
            let mut memory = MemoryConsumer::new("encoded multi worker maps").register(&pool);
            if memory.try_grow(map_bound).is_err() {
                return Ok(None);
            }
            let mut result = Histograms {
                columns: vec![(decoder::Counts::new(), 0); keys],
                rows: 0,
                peak_reserved_bytes_upper_bound: map_bound,
                _reservation: memory,
            };
            for input in inputs.iter().skip(partition).step_by(partitions) {
                let rows = u64::try_from(input.metadata.file_metadata().num_rows())?;
                for (index, &column) in input.columns.iter().enumerate() {
                    let Some(part) = read::read_file(
                        store.clone(),
                        &input.object,
                        &input.metadata,
                        column,
                        &pool,
                    )
                    .await?
                    else {
                        return Ok(None);
                    };
                    if part.rows != rows {
                        return Err("column row count mismatch".into());
                    }
                    result.peak_reserved_bytes_upper_bound =
                        result.peak_reserved_bytes_upper_bound.max(
                            map_bound
                                .checked_add(part.peak_reserved_bytes)
                                .ok_or("peak bound overflow")?,
                        );
                    let (counts, nulls) = &mut result.columns[index];
                    *nulls = nulls
                        .checked_add(part.nulls)
                        .ok_or("worker null count overflow")?;
                    for (&key, &count) in &part.counts {
                        if decoder::add(counts, key, count, decoder::MAX_GROUPS).is_err() {
                            return Ok(None);
                        }
                    }
                }
                result.rows = result
                    .rows
                    .checked_add(rows)
                    .ok_or("worker rows overflow")?;
            }
            Ok::<_, Error>(Some(result))
        });
    }
    while let Some(part) = jobs.join_next().await {
        let part = match part {
            Ok(Ok(Some(part))) => part,
            Ok(Ok(None)) => {
                stop(&mut jobs).await;
                return Ok(None);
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
            merge(&mut result.columns, &part.columns)?;
            result.rows = result
                .rows
                .checked_add(part.rows)
                .ok_or("total row count overflow")?;
            result.peak_reserved_bytes_upper_bound = result
                .peak_reserved_bytes_upper_bound
                .checked_add(part.peak_reserved_bytes_upper_bound)
                .ok_or("total bound overflow")?;
            Ok(())
        })();
        if merged.is_err() {
            stop(&mut jobs).await;
            return Ok(None);
        }
    }
    Ok(Some(result))
}

impl Histograms {
    pub fn into_reservation(self) -> MemoryReservation {
        self._reservation
    }
}
