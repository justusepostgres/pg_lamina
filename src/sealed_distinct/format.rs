//! Private Parquet extension data. A short directory after PAR1 points to
//! bytes written through ArrowWriter, so standard Parquet offsets stay valid.
use std::collections::{HashMap, HashSet};

pub const MARKER: &[u8; 8] = b"LMDS0001";
pub const HEADER: usize = 96;
pub(super) const BUCKETS: usize = 64;
pub(super) const DIRECTORY: usize = BUCKETS * 4;
const MAX_VALUE_BYTES: usize = 32 << 20;

#[derive(Default)]
pub struct Builder {
    values: HashSet<Vec<u8>>,
    bytes: usize,
    skipped: bool,
}

impl Builder {
    pub fn add(&mut self, value: &[u8]) {
        if self.skipped || self.values.contains(value) {
            return;
        }
        self.bytes += value.len() + 12;
        if self.bytes > MAX_VALUE_BYTES {
            self.skipped = true;
            self.values.clear();
        } else {
            self.values.insert(value.to_owned());
        }
    }

    pub fn finish(self) -> Option<(Vec<u8>, usize)> {
        if self.skipped {
            return None;
        }
        let mut buckets: [Vec<u8>; BUCKETS] = std::array::from_fn(|_| Vec::new());
        let entries = self.values.len();
        for value in self.values {
            let h = fingerprint(&value);
            let bucket = &mut buckets[h as usize % BUCKETS];
            bucket.extend(h.to_le_bytes());
            bucket.extend((value.len() as u32).to_le_bytes());
            bucket.extend(value);
        }
        let mut out = Vec::with_capacity(DIRECTORY + self.bytes);
        for b in &buckets {
            out.extend((b.len() as u32).to_le_bytes());
        }
        for b in buckets {
            out.extend(b);
        }
        Some((out, entries))
    }
}

fn fingerprint(bytes: &[u8]) -> u64 {
    let mut h = 0xcbf29ce484222325u64;
    for &c in bytes {
        h = (h ^ u64::from(c)).wrapping_mul(0x100000001b3);
    }
    h ^ (h >> 32)
}

pub fn header(
    name: &str,
    column: usize,
    offset: usize,
    bytes: usize,
    entries: usize,
) -> [u8; HEADER] {
    let mut h = [0; HEADER];
    h[..8].copy_from_slice(MARKER);
    h[8..12].copy_from_slice(&(column as u32).to_le_bytes());
    h[12..20].copy_from_slice(&(offset as u64).to_le_bytes());
    h[20..28].copy_from_slice(&(bytes as u64).to_le_bytes());
    h[32..32 + name.len()].copy_from_slice(name.as_bytes());
    h[28..32].copy_from_slice(&(entries as u32).to_le_bytes());
    h
}

pub fn location(
    h: &[u8],
    name: &str,
    column: usize,
    file_size: u64,
) -> Option<(std::ops::Range<u64>, usize)> {
    let (range, entries) = image_location(h, name, column, file_size, MARKER)?;
    let bytes = range.end - range.start;
    (bytes >= (DIRECTORY + entries.checked_mul(12)?) as u64
        && bytes <= (MAX_VALUE_BYTES + DIRECTORY) as u64)
        .then_some((range, entries))
}

pub(super) fn image_location(
    h: &[u8],
    name: &str,
    column: usize,
    file_size: u64,
    marker: &[u8; 8],
) -> Option<(std::ops::Range<u64>, usize)> {
    if h.len() != HEADER
        || h[32..].split(|&b| b == 0).next() != Some(name.as_bytes())
        || &h[..8] != marker
        || u32::from_le_bytes(h[8..12].try_into().ok()?) as usize != column
    {
        return None;
    }
    let offset = u64::from_le_bytes(h[12..20].try_into().ok()?);
    let bytes = u64::from_le_bytes(h[20..28].try_into().ok()?);
    let entries = u32::from_le_bytes(h[28..32].try_into().ok()?) as usize;
    let end = offset.checked_add(bytes)?;
    (offset >= (crate::convert::SegmentHeaderLayout::DISTINCT_OFFSET + HEADER) as u64
        && end <= file_size.checked_sub(8)?)
    .then_some((offset..end, entries))
}

pub fn count<T: AsRef<[u8]>>(images: &[(T, usize)], workers: usize) -> Option<i64> {
    let mut buckets: [Vec<&[u8]>; BUCKETS] = std::array::from_fn(|_| Vec::new());
    for (image, _) in images {
        let (directory, mut body) = image.as_ref().split_at_checked(DIRECTORY)?;
        for (bucket, size) in buckets.iter_mut().zip(directory.chunks_exact(4)) {
            let bytes = u32::from_le_bytes(size.try_into().ok()?) as usize;
            let (run, rest) = body.split_at_checked(bytes)?;
            if !run.is_empty() {
                bucket.push(run);
            }
            body = rest;
        }
        if !body.is_empty() {
            return None;
        }
    }
    let expected: usize = images.iter().map(|(_, n)| *n).sum();
    let (distinct, records) = count_runs(&buckets, workers)?;
    (records == expected).then_some(distinct)
}

pub(super) fn count_runs(buckets: &[Vec<&[u8]>], workers: usize) -> Option<(i64, usize)> {
    std::thread::scope(|scope| {
        let jobs: Vec<_> = buckets
            .chunks(buckets.len().div_ceil(workers.clamp(1, 4)))
            .map(|chunk| {
                scope.spawn(move || {
                    let mut unique = 0i64;
                    let mut records = 0usize;
                    for runs in chunk {
                        let mut seen = HashMap::new();
                        let mut collisions = HashSet::new();
                        for &run in runs {
                            let mut bytes = run;
                            while !bytes.is_empty() {
                                let (prefix, remaining) = bytes.split_at_checked(12)?;
                                let hash = u64::from_le_bytes(prefix[..8].try_into().ok()?);
                                let len = u32::from_le_bytes(prefix[8..].try_into().ok()?) as usize;
                                let (value, rest) = remaining.split_at_checked(len)?;
                                if *seen.entry(hash).or_insert(value) != value {
                                    collisions.insert(value);
                                }
                                bytes = rest;
                                records += 1;
                            }
                        }
                        unique += (seen.len() + collisions.len()) as i64;
                    }
                    Some((unique, records))
                })
            })
            .collect();
        jobs.into_iter().try_fold((0, 0), |(a, b), job| {
            job.join().ok()?.map(|(c, d)| (a + c, b + d))
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collision_bucket_counts_exact_bytes_across_segments() {
        let mut data = vec![0; DIRECTORY];
        for value in [b"".as_slice(), b"z", b"ab", b"ab", b""] {
            data.extend(0u64.to_le_bytes());
            data.extend((value.len() as u32).to_le_bytes());
            data.extend(value);
        }
        let len = (data.len() - DIRECTORY) as u32;
        data[..4].copy_from_slice(&len.to_le_bytes());
        assert_eq!(count(&[(&data, 5), (&data, 5)], 4), Some(3));
        assert_eq!(count(&[(&data[..data.len() - 1], 5)], 4), None);
    }

    #[test]
    fn range_requires_matching_column_and_in_file_bytes() {
        let h = header("phrase", 2, 104, DIRECTORY, 0);
        let end = 104 + DIRECTORY as u64;
        assert_eq!(location(&h, "phrase", 2, end + 8), Some((104..end, 0)));
        assert_eq!(location(&h, "other", 2, end + 8), None);
        assert_eq!(location(&h, "phrase", 1, end + 8), None);
        assert_eq!(location(&h, "phrase", 2, end + 7), None);
    }
}
