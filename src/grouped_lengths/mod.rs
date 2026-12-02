//! Exact, bounded integer-key aggregates of nonempty UTF-8 byte lengths.
mod plan;
pub mod text;
mod text_plan;
use crate::sealed_distinct::sorted;
use datafusion::arrow::{
    array::{Int32Array, StringArray},
    datatypes::{DataType, Schema},
    record_batch::RecordBatch,
};
pub use plan::prepare;
use std::collections::BTreeMap;

pub const KEY: &str = "pg_lamina.grouped_lengths.v1";
const MAGIC: &[u8; 8] = b"LAMGLEN1";
const OVERFLOW_MAGIC: &[u8; 8] = b"LAMGLEN2";
const INLINE_GROUPS: usize = 128;
const MAX_GROUPS: usize = 8192;
const RECORD: usize = 20;
const HEADER: usize = 18;
pub const SIZE: usize = HEADER + INLINE_GROUPS * RECORD;
type Groups = BTreeMap<Option<i32>, (u64, u64)>;

pub fn offset(schema: &Schema) -> usize {
    sorted::offset(schema) + usize::from(schema.metadata().contains_key(sorted::KEY)) * sorted::SIZE
}

pub struct Writer {
    key: usize,
    text: usize,
    offset: usize,
    groups: Option<Groups>,
}

impl Writer {
    pub fn configure(
        schema: &mut Schema,
        setting: &str,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let names: [String; 2] = serde_json::from_str(setting)?;
        let key = schema.index_of(&names[0])?;
        let text = schema.index_of(&names[1])?;
        if schema.field(key).data_type() != &DataType::Int32
            || schema.field(text).data_type() != &DataType::Utf8
        {
            return Err(
                "grouped_byte_lengths requires [integer grouping column, text column]".into(),
            );
        }
        let offset = offset(schema);
        schema
            .metadata
            .insert(KEY.into(), serde_json::to_string(&names)?);
        Ok(Self {
            key,
            text,
            offset,
            groups: Some(Groups::new()),
        })
    }

    pub fn add(&mut self, batch: &RecordBatch) {
        let Some(groups) = self.groups.as_mut() else {
            return;
        };
        let keys = batch
            .column(self.key)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let text = batch
            .column(self.text)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for (key, word) in keys.iter().zip(text.iter()) {
            if let Some(word) = word.filter(|s| !s.is_empty()) {
                let entry = groups.entry(key).or_default();
                entry.0 += word.len() as u64;
                entry.1 += 1;
                if groups.len() > MAX_GROUPS {
                    self.groups = None;
                    return;
                }
            }
        }
    }

    pub fn finish(&mut self, payload_offset: usize) -> Option<(usize, Vec<u8>, Vec<u8>)> {
        let groups = self.groups.replace(Groups::new())?;
        let external = groups.len() > INLINE_GROUPS;
        let mut marker = Vec::with_capacity(if external {
            HEADER + 8
        } else {
            HEADER + groups.len() * RECORD
        });
        marker.extend_from_slice(if external { OVERFLOW_MAGIC } else { MAGIC });
        marker.extend_from_slice(&(self.key as u32).to_le_bytes());
        marker.extend_from_slice(&(self.text as u32).to_le_bytes());
        marker.extend_from_slice(&(groups.len() as u16).to_le_bytes());
        let mut payload = Vec::new();
        let records = if external {
            marker.extend_from_slice(&(payload_offset as u64).to_le_bytes());
            payload.reserve_exact(groups.len() * RECORD);
            &mut payload
        } else {
            &mut marker
        };
        for (key, (bytes, count)) in groups {
            records.extend_from_slice(&key.map(i64::from).unwrap_or(i64::MIN).to_le_bytes());
            records.extend_from_slice(&bytes.to_le_bytes());
            records.extend_from_slice(&(count as u32).to_le_bytes());
        }
        Some((self.offset, marker, payload))
    }
}

enum Records<'a> {
    Inline(&'a [u8]),
    External(std::ops::Range<u64>),
}

fn records(
    block: &[u8],
    key: usize,
    text: usize,
    header_end: u64,
    file_size: u64,
) -> Option<Records<'_>> {
    if block.len() != SIZE
        || block[8..12] != (key as u32).to_le_bytes()
        || block[12..16] != (text as u32).to_le_bytes()
    {
        return None;
    }
    let count = u16::from_le_bytes(block[16..18].try_into().ok()?) as usize;
    let len = count * RECORD;
    if block[..8] == MAGIC[..] && count <= INLINE_GROUPS {
        return Some(Records::Inline(&block[HEADER..HEADER + len]));
    }
    if block[..8] != OVERFLOW_MAGIC[..] || !(INLINE_GROUPS + 1..=MAX_GROUPS).contains(&count) {
        return None;
    }
    let start = u64::from_le_bytes(block[HEADER..HEADER + 8].try_into().ok()?);
    let end = start.checked_add(len as u64)?;
    (start >= header_end && end <= file_size.checked_sub(8)?)
        .then_some(Records::External(start..end))
}

fn merge(records: &[u8], groups: &mut Groups) -> Option<()> {
    for slot in records.chunks_exact(RECORD) {
        let raw = i64::from_le_bytes(slot[..8].try_into().ok()?);
        let key = if raw == i64::MIN {
            None
        } else {
            Some(i32::try_from(raw).ok()?)
        };
        let bytes = u64::from_le_bytes(slot[8..16].try_into().ok()?);
        let n = u32::from_le_bytes(slot[16..].try_into().ok()?) as u64;
        if n == 0 || bytes < n {
            return None;
        }
        let entry = groups.entry(key).or_default();
        entry.0 = entry.0.checked_add(bytes)?;
        entry.1 = entry.1.checked_add(n)?;
        // Float64 AVG accumulation stays exact for these nonnegative sums.
        if entry.0 > 1 << 53 || groups.len() > MAX_GROUPS {
            return None;
        }
    }
    Some(())
}
