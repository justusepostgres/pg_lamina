//! Exact segment-local pairs for an unfiltered GROUP BY key, COUNT(DISTINCT value).
use super::{Error, Lists};
use crate::{grouped_lengths::text, store::PgStore};
use datafusion::arrow::{
    array::{Int32Array, Int64Array},
    datatypes::{DataType, Schema},
    record_batch::RecordBatch,
};
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::prelude::SessionContext;
use object_store::{ObjectStoreExt, path::Path};
use std::time::{Duration, Instant};

pub(crate) const KEY: &str = "pg_analytics.grouped_distinct_pairs.v1";
const MAGIC: &[u8; 8] = b"LMPAIR01";
pub(crate) const HEADER: usize = 152;
const MAX_ROWS: usize = 131_072;

fn offset(schema: &Schema) -> usize {
    text::offset(schema) + usize::from(schema.metadata().contains_key(text::KEY)) * text::SIZE
}

fn signature(key: &str, value: &str) -> [u8; 136] {
    let mut out = [0; 136];
    out[..8].copy_from_slice(MAGIC);
    out[8..8 + key.len()].copy_from_slice(key.as_bytes());
    out[72..72 + value.len()].copy_from_slice(value.as_bytes());
    out
}

pub(crate) struct Writer {
    key: usize,
    value: usize,
    signature: [u8; 136],
    pub at: usize,
    pairs: Vec<(Option<i32>, Option<i64>)>,
}

impl Writer {
    pub fn configure(
        schema: &mut Schema,
        config: &str,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let [key, value]: [String; 2] = serde_json::from_str(config)?;
        let (k, v) = (schema.index_of(&key)?, schema.index_of(&value)?);
        if key.len() > 63
            || value.len() > 63
            || schema.field(k).data_type() != &DataType::Int32
            || schema.field(v).data_type() != &DataType::Int64
        {
            return Err(
                "grouped_distinct_pairs requires an integer group and a bigint value".into(),
            );
        }
        let at = offset(schema);
        schema.metadata.insert(KEY.into(), config.into());
        Ok(Self {
            key: k,
            value: v,
            signature: signature(&key, &value),
            at,
            pairs: Vec::new(),
        })
    }

    pub fn add(&mut self, batch: &RecordBatch) {
        let keys = batch
            .column(self.key)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let values = batch
            .column(self.value)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        self.pairs.extend(keys.iter().zip(values.iter()));
    }

    pub fn finish(&mut self, start: usize) -> ([u8; HEADER], Vec<u8>) {
        let rows = self.pairs.len();
        assert!(rows <= MAX_ROWS);
        self.pairs.sort_unstable();
        self.pairs.dedup();
        let mut data = Vec::new();
        for group in self.pairs.chunk_by(|a, b| a.0 == b.0) {
            let key = group[0].0;
            // A group with only NULL arguments still needs an entry with count zero.
            let values = &group[usize::from(group[0].1.is_none())..];
            data.push(u8::from(key.is_some()));
            data.extend_from_slice(&key.unwrap_or_default().to_le_bytes());
            data.extend_from_slice(&(values.len() as u32).to_le_bytes());
            for (_, value) in values {
                data.extend_from_slice(&value.unwrap().to_le_bytes());
            }
        }
        self.pairs.clear();
        let mut header = [0; HEADER];
        header[..136].copy_from_slice(&self.signature);
        header[136..140].copy_from_slice(&(rows as u32).to_le_bytes());
        header[140..144].copy_from_slice(&(data.len() as u32).to_le_bytes());
        header[144..].copy_from_slice(&(start as u64).to_le_bytes());
        (header, data)
    }
}

fn merge(mut bytes: &[u8], rows: usize, lists: &mut Lists) -> Option<usize> {
    let mut pairs = 0usize;
    while !bytes.is_empty() {
        let group = bytes.get(..9)?;
        let key = match group[0] {
            0 => None,
            1 => Some(i32::from_le_bytes(group[1..5].try_into().ok()?)),
            _ => return None,
        };
        let n = u32::from_le_bytes(group[5..9].try_into().ok()?) as usize;
        pairs = pairs.checked_add(n.max(1))?;
        if pairs > rows {
            return None;
        }
        let (values, rest) = bytes[9..].split_at_checked(n.checked_mul(8)?)?;
        let (list, memory) = lists.entry(key)?;
        // Each stored run is already distinct. Cross-segment duplicates are
        // removed after collection, so reserve and decode the whole run at once.
        let needed = list.len().checked_add(n)?;
        let old = list.capacity();
        if needed > old {
            let capacity = needed.max(old.checked_mul(2)?).max(4);
            let bytes = capacity.checked_mul(size_of::<i64>())?;
            memory.try_grow(bytes).ok()?;
            list.try_reserve_exact(capacity - list.len()).ok()?;
            assert_eq!(list.capacity(), capacity);
            memory.shrink(old * size_of::<i64>());
        }
        let (words, remainder) = values.as_chunks::<8>();
        debug_assert!(remainder.is_empty());
        list.extend(words.iter().copied().map(i64::from_le_bytes));
        bytes = rest;
    }
    (rows == 0 || pairs > 0).then_some(pairs)
}

pub(super) async fn collect(
    ctx: &SessionContext,
    store: &PgStore,
    table: &str,
    schema: &Schema,
    names: [&str; 2],
    lists: &mut Lists,
) -> Result<Option<(usize, usize, Duration)>, Error> {
    let expected = signature(names[0], names[1]);
    let at = offset(schema) as u64;
    let end = at + HEADER as u64;
    let prefix = Path::from(table);
    let buffer =
        MemoryConsumer::new("grouped distinct pair input").register(&ctx.runtime_env().memory_pool);
    let (mut rows, mut pairs, mut append_time) = (0, 0, Duration::ZERO);
    let mut seen = false;
    for (path, segment) in store
        .segments
        .iter()
        .filter(|(p, _)| p.prefix_match(&prefix).is_some())
    {
        seen = true;
        if segment.meta.size < end {
            return Ok(None);
        }
        let h = store.get_range(path, at..end).await?;
        if h.len() != HEADER || h[..136] != expected {
            return Ok(None);
        }
        let n = u32::from_le_bytes(h[136..140].try_into()?) as usize;
        let len = u32::from_le_bytes(h[140..144].try_into()?) as usize;
        let start = u64::from_le_bytes(h[144..].try_into()?);
        let Some(stop) = start.checked_add(len as u64) else {
            return Ok(None);
        };
        if n > MAX_ROWS
            || len > 17 * n
            || start < end
            || stop > segment.meta.size.saturating_sub(8)
            || buffer.try_grow(len * 2).is_err()
        {
            return Ok(None);
        }
        if len != 0 {
            let bytes = store.get_range(path, start..stop).await?;
            let started = Instant::now();
            if bytes.len() != len {
                return Ok(None);
            }
            let Some(count) = merge(&bytes, n, lists) else {
                return Ok(None);
            };
            pairs += count;
            append_time += started.elapsed();
        } else if n != 0 {
            return Ok(None);
        }
        buffer.shrink(len * 2);
        rows += n;
    }
    Ok(seen.then_some((rows, pairs, append_time)))
}
