//! Statement-owned asynchronous reads. No SQL or PostgreSQL calls are made here.
//! The caller must prove that metadata and object identity belong to its immutable
//! snapshot. Reservations estimate valid Parquet allocations, not process RSS.
use super::{
    chunk::RangeBytes,
    decoder::{self, Counts, Error},
};
use datafusion::{
    execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation},
    parquet::{
        basic::Type,
        file::{metadata::ParquetMetaData, serialized_reader::SerializedPageReader},
    },
};
use object_store::{GetOptions, GetRange, ObjectMeta, ObjectStore};
use std::sync::Arc;

// Conservative allowances for bounded B-tree nodes, dictionary values/counters
// and temporary maps. Footer/cache ownership is accounted by the caller.
pub(super) const MAP_BOUND: usize = decoder::MAX_GROUPS * 128 + 65_536;
const MAX_COMPRESSED: u64 = 8 * 1024 * 1024;
const MAX_UNCOMPRESSED: usize = 64 * 1024 * 1024;

pub struct Counted {
    pub counts: Counts,
    pub nulls: u64,
    pub rows: u64,
    pub peak_reserved_bytes: usize,
    _reservation: MemoryReservation,
}

/// None requests ordinary execution. A failed attempt retains no partial result
/// and releases reservations, including when the caller drops this future.
pub async fn read_file(
    store: Arc<dyn ObjectStore>,
    object: &ObjectMeta,
    metadata: &ParquetMetaData,
    column: usize,
    pool: &Arc<dyn MemoryPool>,
) -> Result<Option<Counted>, Error> {
    let schema = metadata.file_metadata().schema_descr();
    if column >= schema.num_columns() {
        return Ok(None);
    }
    let descriptor = schema.column(column);
    if descriptor.physical_type() != Type::INT32
        || descriptor.max_rep_level() != 0
        || !(0..=1).contains(&descriptor.max_def_level())
    {
        return Ok(None);
    }
    let mut retained = MemoryConsumer::new("encoded count retained groups").register(pool);
    if retained.try_grow(MAP_BOUND).is_err() {
        return Ok(None);
    }
    let mut result = Counted {
        counts: Counts::new(),
        nulls: 0,
        rows: 0,
        peak_reserved_bytes: MAP_BOUND,
        _reservation: retained,
    };
    for group in metadata.row_groups() {
        let column = group.column(column);
        let (start, length) = column.byte_range();
        let Some(end) = start.checked_add(length) else {
            return Ok(None);
        };
        let Ok(uncompressed) = usize::try_from(column.uncompressed_size()) else {
            return Ok(None);
        };
        let Ok(rows) = u64::try_from(group.num_rows()) else {
            return Ok(None);
        };
        if length > MAX_COMPRESSED
            || uncompressed > MAX_UNCOMPRESSED
            || end > object.size
            || u64::try_from(column.num_values()).ok() != Some(rows)
        {
            return Ok(None);
        }
        let Some(bound) = usize::try_from(length)
            .ok()
            .and_then(|n| n.checked_mul(2))
            .and_then(|n| n.checked_add(uncompressed.checked_mul(2)?))
            .and_then(|n| n.checked_add(MAP_BOUND + 1024 * 1024))
        else {
            return Ok(None);
        };
        let mut temporary = MemoryConsumer::new("encoded count column decode").register(pool);
        if temporary.try_grow(bound).is_err() {
            return Ok(None);
        }
        result.peak_reserved_bytes = result.peak_reserved_bytes.max(MAP_BOUND + bound);
        let options = GetOptions {
            range: Some(GetRange::Bounded(start..end)),
            if_match: object.e_tag.clone(),
            ..Default::default()
        };
        let response = store.get_opts(&object.location, options).await?;
        if response.range != (start..end) {
            return Err("encoded read range mismatch".into());
        }
        let bytes = response.bytes().await?;
        if bytes.len() as u64 != length {
            return Err("encoded read length mismatch".into());
        }
        let mut pages = SerializedPageReader::new(
            Arc::new(RangeBytes::new(start, bytes)?),
            column,
            usize::try_from(rows)?,
            None,
        )?;
        let decoded = match decoder::decode(
            &mut pages,
            descriptor.max_def_level(),
            rows,
            decoder::MAX_GROUPS,
        ) {
            Ok(decoded) => decoded,
            Err(_) => return Ok(None),
        };
        result.rows = result
            .rows
            .checked_add(decoded.rows)
            .ok_or("encoded total row overflow")?;
        result.nulls = result
            .nulls
            .checked_add(decoded.nulls)
            .ok_or("encoded null count overflow")?;
        for (key, count) in decoded.counts {
            if decoder::add(&mut result.counts, key, count, decoder::MAX_GROUPS).is_err() {
                return Ok(None);
            }
        }
        // Drop decompression buffers before their reservation, and yield between
        // bounded chunks so cancellation can release all statement-owned state.
        drop(pages);
        drop(temporary);
        tokio::task::yield_now().await;
    }
    if u64::try_from(metadata.file_metadata().num_rows()).ok() != Some(result.rows) {
        return Ok(None);
    }
    Ok(Some(result))
}
