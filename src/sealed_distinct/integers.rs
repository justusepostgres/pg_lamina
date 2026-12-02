//! Segment-local sets for signed integers. The high byte partitions the union:
//! a key can occur in multiple files, but in only one partition across them.
use super::{format, Error};
use crate::store::PgStore;
use datafusion::{
    arrow::array::{ArrayRef, Int16Array, Int32Array, Int64Array},
    execution::memory_pool::MemoryConsumer,
    prelude::SessionContext,
};
use object_store::ObjectStoreExt;

const MAGIC: &[u8; 8] = b"LMIS0001";
const BUCKETS: usize = 256;
const DIRECTORY: usize = BUCKETS * 4;

#[derive(Default)]
pub struct Builder(Vec<u64>);

impl Builder {
    pub fn add(&mut self, column: &ArrayRef) -> Result<(), &'static str> {
        macro_rules! append {
            ($array:ty) => {
                if let Some(a) = column.as_any().downcast_ref::<$array>() {
                    self.0
                        .extend(a.iter().flatten().map(|v| i64::from(v) as u64));
                    return Ok(());
                }
            };
        }
        append!(Int16Array);
        append!(Int32Array);
        append!(Int64Array);
        Err("unsupported integer distinct column")
    }

    pub fn finish(&mut self) -> (Vec<u8>, usize) {
        self.0.sort_unstable();
        self.0.dedup();
        let entries = self.0.len();
        let mut bytes = Vec::with_capacity(DIRECTORY + entries * 8);
        bytes.resize(DIRECTORY, 0);
        for group in self.0.chunk_by(|a, b| a >> 56 == b >> 56) {
            let pos = (group[0] >> 56) as usize * 4;
            bytes[pos..pos + 4].copy_from_slice(&(group.len() as u32).to_le_bytes());
            for key in group {
                bytes.extend_from_slice(&key.to_le_bytes());
            }
        }
        self.0.clear();
        (bytes, entries)
    }
}

pub fn header(
    name: &str,
    index: usize,
    offset: usize,
    bytes: usize,
    entries: usize,
) -> [u8; format::HEADER] {
    let mut h = format::header(name, index, offset, bytes, entries);
    h[..8].copy_from_slice(MAGIC);
    h
}

struct Image {
    data: bytes::Bytes,
    offsets: [usize; BUCKETS + 1],
}

impl Image {
    fn parse(data: bytes::Bytes, entries: usize) -> Option<Self> {
        let mut offsets = [DIRECTORY; BUCKETS + 1];
        for (i, field) in data.get(..DIRECTORY)?.chunks_exact(4).enumerate() {
            let n = u32::from_le_bytes(field.try_into().ok()?) as usize;
            offsets[i + 1] = offsets[i].checked_add(n.checked_mul(8)?)?;
        }
        (offsets[BUCKETS] == data.len()
            && data.len() == DIRECTORY.checked_add(entries.checked_mul(8)?)?)
        .then_some(Self { data, offsets })
    }
}

fn values(images: &[Image], bucket: usize) -> impl Iterator<Item = u64> + '_ {
    images.iter().flat_map(move |image| {
        image.data[image.offsets[bucket]..image.offsets[bucket + 1]]
            .chunks_exact(8)
            .map(|word| u64::from_le_bytes(word.try_into().unwrap()))
    })
}

fn slots(entries: usize) -> Option<usize> {
    entries.checked_mul(2)?.max(1).checked_next_power_of_two()
}

fn count_bucket(images: &[Image], bucket: usize, entries: usize, hash: bool) -> Option<i64> {
    if entries == 0 {
        return Some(0);
    }
    if hash {
        let mut table = vec![0u64; slots(entries)?];
        let mask = table.len() - 1;
        let mut unique = 0;
        let mut complete = true;
        for key in values(images, bucket) {
            if key >> 56 != bucket as u64 {
                return None;
            }
            // Zero is the empty slot. The bucket supplies the high eight bits,
            // so the remaining value plus one always fits and is nonzero.
            let tag = (key & ((1u64 << 56) - 1)) + 1;
            let mixed = (key ^ (key >> 31)).wrapping_mul(0x9e3779b97f4a7c15);
            let mut index = (mixed ^ (mixed >> 32)) as usize & mask;
            let mut probes = 0;
            while table[index] != 0 && table[index] != tag {
                if probes == 64 {
                    complete = false;
                    break;
                }
                index = (index + 1) & mask;
                probes += 1;
            }
            if !complete {
                break;
            }
            if table[index] == 0 {
                table[index] = tag;
                unique += 1;
            }
        }
        if complete {
            return Some(unique);
        }
        // Clustered inputs can exceed the probe bound. Drop the hash table
        // before counting the same bucket with a bounded sort.
    }
    let mut keys = Vec::with_capacity(entries);
    for key in values(images, bucket) {
        if key >> 56 != bucket as u64 {
            return None;
        }
        keys.push(key);
    }
    keys.sort_unstable();
    keys.dedup();
    i64::try_from(keys.len()).ok()
}

fn working_bytes(counts: &[usize; BUCKETS], workers: usize, hash: bool) -> Option<usize> {
    (0..workers).try_fold(0usize, |total, worker| {
        let entries = *counts.iter().skip(worker).step_by(workers).max()?;
        let capacity = if hash { slots(entries)? } else { entries };
        total.checked_add(capacity.checked_mul(8)?.checked_add(512)?)
    })
}

pub async fn count(
    ctx: &SessionContext,
    store: &PgStore,
    table: &str,
    name: &str,
    column: usize,
) -> Result<Option<(i64, usize)>, Error> {
    let memory =
        MemoryConsumer::new("integer distinct sets").register(&ctx.runtime_env().memory_pool);
    let mut files = Vec::new();
    let mut largest = 0usize;
    let segments = store.table_segments(table);
    let n = segments.clone().count();
    if n.checked_mul(8192)
        .is_none_or(|bytes| memory.try_grow(bytes).is_err())
    {
        return Ok(None);
    }
    let mut segments: Vec<_> = segments.collect();
    segments.sort_unstable_by_key(|(_, seg)| seg.ordinal);
    let start = crate::convert::SegmentHeaderLayout::DISTINCT_OFFSET as u64;
    let end = start + format::HEADER as u64;
    for chunk in segments.chunks(64) {
        let first = chunk[0].1;
        if chunk.iter().enumerate().any(|(offset, (_, seg))| {
            seg.meta.size < end
                || seg.table_id != first.table_id
                || first.ordinal.checked_add(offset as i32) != Some(seg.ordinal)
        }) {
            return Ok(None);
        }
        let headers = store
            .read_ranges(
                first.table_id,
                first.ordinal,
                chunk.len() as i32,
                start..end,
            )
            .await?;
        if headers.len() != chunk.len() * format::HEADER {
            return Ok(None);
        }
        for ((path, seg), header) in chunk.iter().zip(headers.chunks_exact(format::HEADER)) {
            let Some((range, entries)) =
                format::image_location(header, name, column, seg.meta.size, MAGIC)
            else {
                return Ok(None);
            };
            let size = usize::try_from(range.end - range.start)?;
            if entries
                .checked_mul(8)
                .and_then(|n| DIRECTORY.checked_add(n))
                != Some(size)
                || memory.try_grow(size).is_err()
            {
                return Ok(None);
            }
            files.push((*path, range, entries));
            largest = largest.max(size);
        }
    }
    if files.is_empty() || memory.try_grow(largest).is_err() {
        return Ok(None);
    }
    let mut images = Vec::with_capacity(files.len());
    for (path, range, entries) in files {
        let Some(image) = Image::parse(store.get_range(path, range).await?, entries) else {
            return Ok(None);
        };
        images.push(image);
    }
    let mut counts = [0usize; BUCKETS];
    for image in &images {
        for (count, range) in counts.iter_mut().zip(image.offsets.windows(2)) {
            *count = count
                .checked_add((range[1] - range[0]) / 8)
                .ok_or("integer index count overflow")?;
        }
    }
    let max_workers = ctx.copied_config().target_partitions().clamp(1, 4);
    let Some((workers, hash)) = (1..=max_workers)
        .rev()
        .flat_map(|n| [(n, true), (n, false)])
        .find(|&(n, hash)| {
            working_bytes(&counts, n, hash).is_some_and(|b| memory.try_grow(b).is_ok())
        })
    else {
        return Ok(None);
    };
    let total = std::thread::scope(|scope| {
        let mut jobs = Vec::new();
        for first in 0..workers {
            let images = &images;
            let counts = &counts;
            jobs.push(scope.spawn(move || {
                (first..BUCKETS)
                    .step_by(workers)
                    .try_fold(0i64, |n, bucket| {
                        n.checked_add(count_bucket(images, bucket, counts[bucket], hash)?)
                    })
            }));
        }
        jobs.into_iter()
            .try_fold(0i64, |n, job| n.checked_add(job.join().ok()??))
    });
    Ok(total.map(|n| (n, 1)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_probing_keeps_exact_counts_on_clustered_keys() {
        let colliders: Vec<u64> = (0..1_000_000u64)
            .filter(|&key| {
                let mixed = (key ^ (key >> 31)).wrapping_mul(0x9e3779b97f4a7c15);
                (mixed ^ (mixed >> 32)) & 511 == 0
            })
            .take(80)
            .collect();
        let (bytes, n) = Builder(colliders).finish();
        assert_eq!(n, 80);
        let data = bytes::Bytes::from(bytes);
        let images = [
            Image::parse(data.clone(), n).unwrap(),
            Image::parse(data, n).unwrap(),
        ];
        assert_eq!(count_bucket(&images, 0, 160, true), Some(80));
        assert_eq!(count_bucket(&images, 0, 160, false), Some(80));
    }

    #[test]
    fn rejects_directory_and_bucket_mismatches() {
        let (mut bytes, n) = Builder(vec![u64::MAX]).finish();
        assert!(Image::parse(bytes.clone().into(), n + 1).is_none());
        bytes[DIRECTORY..].fill(0);
        let image = Image::parse(bytes.into(), n).unwrap();
        assert_eq!(count_bucket(&[image], 255, 1, true), None);
    }
}
