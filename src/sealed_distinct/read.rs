//! Preflight every visible segment before reading the value sets. Under memory
//! pressure, disjoint hash buckets can be counted in independently freed passes.
use super::{format, Error};
use crate::store::PgStore;
use datafusion::{
    execution::memory_pool::{MemoryConsumer, MemoryReservation},
    prelude::SessionContext,
};
use object_store::{path::Path, ObjectStoreExt};
use std::ops::Range;

struct Index<'a> {
    path: &'a Path,
    image: Range<u64>,
    entries: usize,
}

pub(super) async fn count(
    ctx: &SessionContext,
    store: &PgStore,
    table: &str,
    name: &str,
    column: usize,
) -> Result<Option<(i64, usize)>, Error> {
    let pool = &ctx.runtime_env().memory_pool;
    let mut directories = MemoryConsumer::new("distinct segment directories").register(pool);
    let prefix = Path::from(table);
    let mut files = Vec::new();
    let mut total = 0usize;
    let mut largest = 0usize;
    for (path, segment) in store
        .segments
        .iter()
        .filter(|(path, _)| path.prefix_match(&prefix).is_some())
    {
        let end = 4 + format::HEADER as u64;
        if segment.meta.size < end || directories.try_grow(8192).is_err() {
            return Ok(None);
        }
        let header = store.get_range(path, 4..end).await?;
        let Some((image, entries)) = format::location(&header, name, column, segment.meta.size)
        else {
            return Ok(None);
        };
        let len = usize::try_from(image.end - image.start)?;
        largest = largest.max(len);
        total = total
            .checked_add(len + entries * 96)
            .ok_or("index size overflow")?;
        files.push(Index {
            path,
            image,
            entries,
        });
    }
    if files.is_empty() {
        return Ok(None);
    }
    let workers = ctx.copied_config().target_partitions();
    let mut work = MemoryConsumer::new("sealed distinct values").register(pool);
    if work
        .try_grow(
            total
                .checked_add(largest)
                .ok_or("index read size overflow")?,
        )
        .is_ok()
    {
        let mut images = Vec::with_capacity(files.len());
        for file in files {
            images.push((store.get_range(file.path, file.image).await?, file.entries));
        }
        return Ok(format::count(&images, workers).map(|n| (n, 1)));
    }
    striped(store, &files, workers, &mut work).await
}

async fn striped(
    store: &PgStore,
    files: &[Index<'_>],
    workers: usize,
    work: &mut MemoryReservation,
) -> Result<Option<(i64, usize)>, Error> {
    let mut boundaries = Vec::with_capacity(files.len());
    for file in files {
        let start = file.image.start;
        let directory = store
            .get_range(file.path, start..start + format::DIRECTORY as u64)
            .await?;
        if directory.len() != format::DIRECTORY {
            return Ok(None);
        }
        let mut offsets = [0u64; format::BUCKETS + 1];
        offsets[0] = start + format::DIRECTORY as u64;
        for (bucket, size) in directory.chunks_exact(4).enumerate() {
            offsets[bucket + 1] = offsets[bucket] + u64::from(u32::from_le_bytes(size.try_into()?));
        }
        if offsets[format::BUCKETS] != file.image.end {
            return Ok(None);
        }
        boundaries.push(offsets);
    }
    let (mut first, mut distinct, mut records, mut passes) = (0usize, 0i64, 0usize, 0usize);
    let mut end = format::BUCKETS;
    while first < format::BUCKETS {
        // Set aside space for the input and its largest transient read, and
        // leave room for the owners that will deduplicate these buckets.
        loop {
            let mut bytes = 0usize;
            let mut largest = 0usize;
            for offsets in &boundaries {
                let len = usize::try_from(offsets[end] - offsets[first])?;
                bytes = bytes.checked_add(len).ok_or("stripe size overflow")?;
                largest = largest.max(len);
            }
            let headroom = bytes / 2;
            let charge = bytes
                .checked_add(largest)
                .and_then(|n| n.checked_add(headroom))
                .ok_or("stripe reservation overflow")?;
            if work.try_grow(charge).is_ok() {
                work.shrink(headroom);
                break;
            }
            if end - first == 1 {
                return Ok(None);
            }
            end = first + (end - first) / 2;
        }
        let mut images = Vec::with_capacity(files.len());
        for (file, offsets) in files.iter().zip(&boundaries) {
            if offsets[end] > offsets[first] {
                let bytes = store
                    .get_range(file.path, offsets[first]..offsets[end])
                    .await?;
                images.push((bytes, &offsets[first..=end]));
            }
        }
        let mut buckets = vec![Vec::new(); end - first];
        for (image, offsets) in &images {
            let mut bytes = image.as_ref();
            for (runs, range) in buckets.iter_mut().zip(offsets.windows(2)) {
                let Some((run, rest)) = bytes.split_at_checked((range[1] - range[0]) as usize)
                else {
                    return Ok(None);
                };
                if !run.is_empty() {
                    runs.push(run);
                }
                bytes = rest;
            }
            if !bytes.is_empty() {
                return Ok(None);
            }
        }
        let Some(counts) = buckets
            .iter()
            .map(|runs| record_count(runs))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        // Each worker owns one hash table at a time. Different buckets never
        // share a key, so reducing concurrency preserves the exact total.
        let mut concurrency = workers.clamp(1, 4);
        loop {
            let active_entries: usize = counts
                .chunks(counts.len().div_ceil(concurrency))
                .filter_map(|chunk| chunk.iter().max())
                .sum();
            if work
                .try_grow(
                    active_entries
                        .checked_mul(96)
                        .ok_or("hash reservation overflow")?,
                )
                .is_ok()
            {
                break;
            }
            concurrency /= 2;
            if concurrency == 0 {
                break;
            }
        }
        if concurrency == 0 {
            if end - first == 1 {
                return Ok(None);
            }
            drop(buckets);
            drop(images);
            work.free();
            end = first + (end - first) / 2;
            continue;
        }
        let Some((n, rows)) = format::count_runs(&buckets, concurrency) else {
            return Ok(None);
        };
        distinct += n;
        records += rows;
        passes += 1;
        drop(buckets);
        drop(images);
        work.free();
        first = end;
        end = format::BUCKETS;
    }
    Ok((records == files.iter().map(|f| f.entries).sum::<usize>()).then_some((distinct, passes)))
}

fn record_count(runs: &[&[u8]]) -> Option<usize> {
    let mut count = 0;
    for &run in runs {
        let mut bytes = run;
        while !bytes.is_empty() {
            let (prefix, body) = bytes.split_at_checked(12)?;
            let length = u32::from_le_bytes(prefix[8..].try_into().ok()?) as usize;
            bytes = body.get(length..)?;
            count += 1;
        }
    }
    Some(count)
}
