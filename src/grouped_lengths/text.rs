//! Per-segment summaries for text groups that can pass HAVING count(*) > N.
//! Every untracked key hashes to a single residual counter. The largest sum
//! of corresponding counters across the visible segments bounds every omitted group.
use crate::frequency::sets;
use datafusion::arrow::{array::StringArray, datatypes::Schema, record_batch::RecordBatch};
use std::collections::HashMap;

pub const KEY: &str = "pg_analytics.frequent_text_lengths.v1";
pub const SIZE: usize = 32768;
const MAGIC: &[u8; 8] = b"LAMTLEN1";
const BINS: usize = 1024;
const MAX_WORDS: usize = 128;

pub fn offset(schema: &Schema) -> usize {
    sets::offset(schema) + usize::from(schema.metadata().contains_key(sets::KEY)) * sets::HEADER
}

#[derive(Default)]
pub struct Group {
    pub rows: i64,
    pub bytes: u64,
    pub minimum: String,
}

pub struct Writer {
    key: usize,
    value: usize,
    pub at: usize,
    words: Vec<String>,
    ranks: HashMap<String, usize>,
    groups: Vec<Group>,
    residual: [u32; BINS],
    overflow: bool,
}

impl Writer {
    pub fn new(key: usize, value: usize, at: usize, mut words: Vec<String>) -> Self {
        words.truncate(MAX_WORDS);
        words.sort_unstable();
        words.dedup();
        let ranks = words
            .iter()
            .enumerate()
            .map(|(i, k)| (k.clone(), i + 1))
            .collect();
        let groups = (0..=words.len()).map(|_| Group::default()).collect();
        Self {
            key,
            value,
            at,
            words,
            ranks,
            groups,
            residual: [0; BINS],
            overflow: false,
        }
    }

    pub fn add(&mut self, batch: &RecordBatch) {
        if self.overflow {
            return;
        }
        let strings = |i| {
            batch
                .column(i)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
        };
        for (key, value) in strings(self.key).iter().zip(strings(self.value)) {
            let Some(value) = value.filter(|v| !v.is_empty()) else {
                continue;
            };
            let rank = match key {
                None => 0,
                Some(k) => match self.ranks.get(k) {
                    Some(&rank) => rank,
                    None => {
                        let hash = k.bytes().fold(0xcbf29ce484222325u64, |h, b| {
                            (h ^ u64::from(b)).wrapping_mul(0x100000001b3)
                        });
                        self.residual[((hash ^ (hash >> 32)) as usize) % BINS] += 1;
                        continue;
                    }
                },
            };
            let group = &mut self.groups[rank];
            if group.rows == 0 || value < group.minimum.as_str() {
                if value.len() > SIZE {
                    self.overflow = true;
                    return;
                }
                group.minimum.clear();
                group.minimum.push_str(value);
            }
            group.rows += 1;
            group.bytes += value.len() as u64;
        }
    }

    pub fn finish(&mut self, dst: &mut [u8]) {
        let required = 18
            + BINS * 4
            + self.groups.len() * 16
            + self.words.iter().map(|w| 2 + w.len()).sum::<usize>()
            + self.groups.iter().map(|g| g.minimum.len()).sum::<usize>();
        if !self.overflow && required <= SIZE {
            let mut buf = Vec::with_capacity(required);
            buf.extend_from_slice(MAGIC);
            buf.extend_from_slice(&(self.key as u32).to_le_bytes());
            buf.extend_from_slice(&(self.value as u32).to_le_bytes());
            buf.extend_from_slice(&(self.words.len() as u16).to_le_bytes());
            for word in &self.words {
                buf.extend_from_slice(&(word.len() as u16).to_le_bytes());
                buf.extend_from_slice(word.as_bytes());
            }
            for group in &self.groups {
                buf.extend_from_slice(&(group.rows as u32).to_le_bytes());
                buf.extend_from_slice(&group.bytes.to_le_bytes());
                buf.extend_from_slice(&(group.minimum.len() as u32).to_le_bytes());
                buf.extend_from_slice(group.minimum.as_bytes());
            }
            for n in self.residual {
                buf.extend_from_slice(&n.to_le_bytes());
            }
            dst[..buf.len()].copy_from_slice(&buf);
        }
        self.residual.fill(0);
        self.overflow = false;
        for group in &mut self.groups {
            *group = Group::default();
        }
    }
}

#[derive(Default)]
pub struct Totals {
    pub words: Vec<String>,
    pub groups: Vec<Group>,
    residual: Vec<u64>,
}

fn take<'a>(bytes: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    let (head, tail) = bytes.split_at_checked(n)?;
    *bytes = tail;
    Some(head)
}

impl Totals {
    pub fn merge(&mut self, mut b: &[u8], key: usize, value: usize) -> Option<()> {
        if take(&mut b, 8)? != MAGIC
            || take(&mut b, 4)? != (key as u32).to_le_bytes()
            || take(&mut b, 4)? != (value as u32).to_le_bytes()
        {
            return None;
        }
        let count = u16::from_le_bytes(take(&mut b, 2)?.try_into().ok()?) as usize;
        if count > MAX_WORDS {
            return None;
        }
        let first = self.groups.is_empty();
        for i in 0..count {
            let n = u16::from_le_bytes(take(&mut b, 2)?.try_into().ok()?) as usize;
            let word = std::str::from_utf8(take(&mut b, n)?).ok()?;
            if first {
                if self.words.last().is_some_and(|last| last.as_str() >= word) {
                    return None;
                }
                self.words.push(word.to_owned());
            } else if self.words.get(i)?.as_str() != word {
                return None;
            }
        }
        if count != self.words.len() {
            return None;
        }
        if first {
            self.groups.resize_with(count + 1, Group::default);
            self.residual.resize(BINS, 0);
        }
        for group in &mut self.groups {
            let rows = u32::from_le_bytes(take(&mut b, 4)?.try_into().ok()?);
            let bytes = u64::from_le_bytes(take(&mut b, 8)?.try_into().ok()?);
            let n = u32::from_le_bytes(take(&mut b, 4)?.try_into().ok()?) as usize;
            let minimum = std::str::from_utf8(take(&mut b, n)?).ok()?;
            if rows == 0 {
                if bytes != 0 || n != 0 {
                    return None;
                }
                continue;
            }
            if n == 0 || bytes < u64::from(rows) || bytes < n as u64 {
                return None;
            }
            if group.rows == 0 || minimum < group.minimum.as_str() {
                group.minimum = minimum.to_owned();
            }
            group.rows = group.rows.checked_add(i64::from(rows))?;
            group.bytes = group.bytes.checked_add(bytes)?;
            if group.bytes > 1 << 53 {
                return None;
            }
        }
        for slot in &mut self.residual {
            *slot = slot.checked_add(u64::from(u32::from_le_bytes(
                take(&mut b, 4)?.try_into().ok()?,
            )))?;
        }
        Some(())
    }

    pub fn covers(&self, threshold: u64) -> bool {
        self.residual.len() == BINS && self.residual.iter().all(|&n| n <= threshold)
    }
}
