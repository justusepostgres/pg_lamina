//! Optional per-segment exact integer sets for sampled, nonempty text groups.
use super::{format, Error};
use crate::{grouped_lengths, store::PgStore, top_count::plan::Candidate};
use datafusion::{
    arrow::{
        array::{Int64Array, StringArray},
        datatypes::{DataType, Schema},
        record_batch::RecordBatch,
    },
    execution::memory_pool::MemoryReservation,
};
use object_store::{path::Path, ObjectStoreExt};

pub const KEY: &str = "pg_lamina.frequency_distinct.v1";
const MAX_NAME: usize = 63;
pub const HEADER: usize = 29 + MAX_NAME;
const MAGIC: &[u8; 8] = b"LAMFSET1";
const MAX_PAIRS: usize = 65536;

pub(crate) fn offset(schema: &Schema) -> usize {
    grouped_lengths::offset(schema)
        + usize::from(schema.metadata().contains_key(grouped_lengths::KEY)) * grouped_lengths::SIZE
}

pub struct Builder {
    text: usize,
    value: usize,
    header: usize,
    name: String,
    groups: Vec<Vec<i64>>,
    pairs: usize,
}

impl Builder {
    pub fn configure(
        schema: &mut Schema,
        counts: &format::Writer,
        name: &str,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let value = schema.index_of(name)?;
        if name.len() > MAX_NAME {
            return Err("frequency distinct column name exceeds 63 bytes".into());
        }
        if schema.field(value).data_type() != &DataType::Int64 {
            return Err("lamina.frequency_distinct_column requires a bigint column".into());
        }
        schema.metadata.insert(KEY.into(), name.into());
        Ok(Self {
            text: counts.column,
            value,
            header: offset(schema),
            name: name.into(),
            groups: vec![Vec::new(); counts.word_count()],
            pairs: 0,
        })
    }

    pub fn add(&mut self, batch: &RecordBatch, counts: &format::Writer) {
        if self.pairs > MAX_PAIRS {
            return;
        }
        let words = batch
            .column(self.text)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let values = batch
            .column(self.value)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for (word, value) in words.iter().zip(values.iter()) {
            if let (Some(word), Some(value)) = (word.filter(|s| !s.is_empty()), value) {
                if let Some(group) = counts.position(word) {
                    self.pairs += 1;
                    if self.pairs > MAX_PAIRS {
                        break;
                    }
                    self.groups[group].push(value);
                }
            }
        }
    }

    /// A zero marker on overflow causes the reader to use ordinary execution.
    pub fn finish(&mut self, at: usize) -> Option<(usize, [u8; HEADER], Vec<u8>)> {
        let complete = self.pairs <= MAX_PAIRS;
        self.pairs = 0;
        let mut bytes = Vec::new();
        for group in &mut self.groups {
            if complete {
                group.sort_unstable();
                group.dedup();
                bytes.extend_from_slice(&(group.len() as u32).to_le_bytes());
                for value in group.iter() {
                    bytes.extend_from_slice(&value.to_le_bytes());
                }
            }
            *group = Vec::new();
        }
        if !complete {
            return None;
        }
        let mut marker = [0; HEADER];
        marker[..8].copy_from_slice(MAGIC);
        marker[8..12].copy_from_slice(&(self.text as u32).to_le_bytes());
        marker[12..16].copy_from_slice(&(self.value as u32).to_le_bytes());
        marker[16..24].copy_from_slice(&(at as u64).to_le_bytes());
        marker[24..28].copy_from_slice(&(bytes.len() as u32).to_le_bytes());
        marker[28] = self.name.len() as u8;
        marker[29..29 + self.name.len()].copy_from_slice(self.name.as_bytes());
        Some((self.header, marker, bytes))
    }
}

pub(super) async fn query(
    store: &PgStore,
    table: &str,
    schema: &Schema,
    key: &str,
    value: &str,
    entry: &super::Cached,
    plan: &Candidate,
    memory: &mut MemoryReservation,
) -> Result<Option<serde_json::Value>, Error> {
    if !schema.metadata().get(KEY).is_some_and(|v| v == value) {
        return Ok(None);
    }
    let totals = &entry.totals;
    let Some((words, upper)) = totals.distinct_candidates("", plan.limit) else {
        return Ok(None);
    };
    // The count summary and its candidate order belong to one visible catalog.
    // LIMIT determines eligibility and the final cutoff, never the candidate list.
    if let Some(counts) = entry.distinct_counts.get() {
        return Ok(render(&words, counts, upper, plan, memory));
    }
    let Some(vocabulary) = totals.words() else {
        return Ok(None);
    };
    let slots = vocabulary
        .iter()
        .map(|word| words.iter().position(|s| *s == word))
        .collect::<Vec<_>>();
    let mut groups = vec![Vec::<i64>::new(); words.len()];
    let header = offset(schema) as u64;
    let key_index = schema.index_of(key)? as u32;
    let value_index = schema.index_of(value)? as u32;
    let prefix = Path::from(table);
    // On fallback all temporary reservations must be released before the normal scan.
    let mut scratch = memory.new_empty();
    let after = header + HEADER as u64;
    let segments = store
        .segments
        .iter()
        .filter(|(p, _)| p.prefix_match(&prefix).is_some());
    let n = segments.clone().count();
    let Some((_, first)) = segments.clone().next() else {
        return Ok(None);
    };
    // Header positions are fixed. Use ordinal-addressed reads when every
    // segment needs storage I/O. A sparse catalog or cached tail keeps its
    // usual per-segment read path.
    let range = header..after;
    let mut headers = Vec::new();
    if n <= 1024 * 1024 / HEADER
        && n > 1
        && segments.clone().all(|(_, s)| {
            s.table_id == first.table_id
                && (0..n as i32).contains(&s.ordinal)
                && after <= s.meta.size
                && header < s.meta.size - s.tail.len() as u64
        })
        && scratch.try_grow(n * HEADER + 64 * HEADER).is_ok()
    {
        headers.reserve_exact(n * HEADER);
        for ordinal in (0..n).step_by(64) {
            let count = (n - ordinal).min(64);
            let chunk = store
                .read_ranges(first.table_id, ordinal as i32, count as i32, range.clone())
                .await?;
            if chunk.len() != count * HEADER {
                return Ok(None);
            }
            headers.extend_from_slice(&chunk);
        }
    }
    for (path, seg) in segments {
        if after > seg.meta.size {
            return Ok(None);
        }
        let owned;
        let h = if headers.is_empty() {
            owned = store.get_range(path, range.clone()).await?;
            owned.as_ref()
        } else {
            let start = seg.ordinal as usize * HEADER;
            &headers[start..start + HEADER]
        };
        if h.len() != HEADER
            || &h[..8] != MAGIC
            || h[8..12] != key_index.to_le_bytes()
            || h[12..16] != value_index.to_le_bytes()
            || h.get(29..29 + usize::from(h[28])) != Some(value.as_bytes())
        {
            return Ok(None);
        }
        let at = u64::from_le_bytes(h[16..24].try_into()?);
        let len = u32::from_le_bytes(h[24..28].try_into()?) as usize;
        let Some(end) = at.checked_add(len as u64) else {
            return Ok(None);
        };
        if at < after
            || end > seg.meta.size
            || len > MAX_PAIRS * 8 + slots.len() * 4
            || scratch.try_grow(len * 3).is_err()
        {
            return Ok(None);
        }
        let data = store.get_range(path, at..end).await?;
        let mut rest = data.as_ref();
        for slot in &slots {
            let Some((n, tail)) = rest.split_first_chunk::<4>() else {
                return Ok(None);
            };
            let n = u32::from_le_bytes(*n) as usize;
            let Some((values, tail)) = tail.split_at_checked(n.saturating_mul(8)) else {
                return Ok(None);
            };
            if let Some(i) = slot {
                groups[*i].extend(
                    values
                        .chunks_exact(8)
                        .map(|v| i64::from_le_bytes(v.try_into().unwrap())),
                );
            }
            rest = tail;
        }
        if !rest.is_empty() {
            return Ok(None);
        }
    }
    let counts: Vec<_> = groups
        .into_iter()
        .map(|mut ids| {
            ids.sort_unstable();
            ids.dedup();
            ids.len() as u64
        })
        .collect();
    // At most 32 counts. Publish only after validating every segment.
    let counts = entry.distinct_counts.get_or_init(|| counts);
    Ok(render(&words, counts, upper, plan, memory))
}

fn render(
    words: &[&str],
    counts: &[u64],
    upper: u64,
    plan: &Candidate,
    memory: &mut MemoryReservation,
) -> Option<serde_json::Value> {
    let mut ranked: Vec<_> = words
        .iter()
        .zip(counts)
        .map(|(&word, &n)| (Some(word), n))
        .collect();
    ranked.sort_unstable_by(|(a, x), (b, y)| y.cmp(x).then(a.cmp(b)));
    if ranked.get(plan.limit - 1)?.1 <= upper {
        return None;
    }
    plan.render(&ranked, memory)
}
