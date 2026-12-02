//! Whole-conversion proof for a signed integer frequency query. Each file identifies
//! its conversion and position. Only the final file carries the global counts.
mod filtered;
use super::Error;
use crate::{
    plan_cache::Sources,
    store::PgStore,
    top_count::{plan, Outcome},
};
use datafusion::{
    datasource::source_as_provider,
    execution::memory_pool::MemoryConsumer,
    logical_expr::{Expr, LogicalPlan},
    prelude::SessionContext,
};
use object_store::{path::Path, ObjectStoreExt};
use std::{collections::HashMap, sync::Arc};

pub const KEY: &str = "pg_lamina.integer_frequency.v1";
// Slot zero keeps the original metadata key and byte offset for v1 readers.
pub const MAX_COLUMNS: usize = 8;
pub fn metadata_key(slot: usize) -> String {
    if slot == 0 {
        KEY.to_owned()
    } else {
        format!("{KEY}.{slot}")
    }
}
pub const SIZE: usize = 2200;
const MARKER: usize = 40;
const BINS: usize = 65536;
pub fn offset(schema: &datafusion::arrow::datatypes::Schema) -> usize {
    let m = schema.metadata();
    if m.contains_key(super::format::KEY) {
        super::format::OFFSET + super::format::BLOCK
    } else if m.contains_key(crate::ordered_prefix::format::KEY) {
        super::format::OFFSET
    } else if m.contains_key(crate::sealed_distinct::COLUMN_KEY) {
        4 + crate::sealed_distinct::format::HEADER
    } else {
        4
    }
}

pub struct Writer {
    pub column: usize,
    pub offset: usize,
    name: String,
    token: [u8; 32],
    candidates: HashMap<i64, u64, ahash::RandomState>,
    buckets: Vec<u64>,
    positive: u128,
    negative: u128,
    nulls: u64,
}
impl Writer {
    pub fn new(
        column: usize,
        offset: usize,
        name: String,
        token: [u8; 32],
        keys: Vec<i64>,
    ) -> Self {
        Self {
            column,
            offset,
            name,
            token,
            candidates: keys.into_iter().map(|k| (k, 0)).collect(),
            buckets: vec![0; BINS],
            positive: 0,
            negative: 0,
            nulls: 0,
        }
    }
    pub fn add_batch(
        &mut self,
        values: &datafusion::arrow::array::ArrayRef,
    ) -> Result<(), &'static str> {
        use datafusion::arrow::array::{Int16Array, Int32Array, Int64Array};
        if let Some(values) = values.as_any().downcast_ref::<Int64Array>() {
            values.iter().for_each(|value| self.add(value));
        } else if let Some(values) = values.as_any().downcast_ref::<Int32Array>() {
            values
                .iter()
                .for_each(|value| self.add(value.map(i64::from)));
        } else if let Some(values) = values.as_any().downcast_ref::<Int16Array>() {
            values
                .iter()
                .for_each(|value| self.add(value.map(i64::from)));
        } else {
            return Err("invalid integer frequency column");
        }
        Ok(())
    }

    fn add(&mut self, value: Option<i64>) {
        let Some(value) = value else {
            self.nulls += 1;
            return;
        };
        if value < 0 {
            self.negative += u128::from(value.unsigned_abs());
        } else {
            self.positive += value as u128;
        }
        if let Some(n) = self.candidates.get_mut(&value) {
            *n += 1;
            return;
        }
        // Fill unused sample slots on first sight. Once any key is omitted
        // the map is already full, so every retained count is still exact.
        if self.candidates.len() < 128 {
            self.candidates.insert(value, 1);
            return;
        }
        // MurmurHash3 64-bit finalizer. Collisions only increase the bound.
        let mut x = value as u64;
        x = (x ^ (x >> 33)).wrapping_mul(0xff51afd7ed558ccd);
        x = (x ^ (x >> 33)).wrapping_mul(0xc4ceb9fe1a85ec53);
        self.buckets[((x ^ (x >> 33)) as usize) & (BINS - 1)] += 1;
    }
    pub fn write(&self, dest: &mut [u8], ordinal: i32, last: bool) {
        dest[..4].copy_from_slice(if last { b"IFN1" } else { b"IFP1" });
        dest[4..36].copy_from_slice(&self.token);
        dest[36..MARKER].copy_from_slice(&ordinal.to_le_bytes());
        if !last {
            return;
        }
        let mut b = Vec::new();
        b.push(self.name.len() as u8);
        b.extend(self.name.as_bytes());
        b.extend(
            self.buckets
                .iter()
                .copied()
                .max()
                .unwrap_or(0)
                .to_le_bytes(),
        );
        b.extend(self.nulls.to_le_bytes());
        b.push(self.candidates.len() as u8);
        let mut entries: Vec<_> = self.candidates.iter().collect();
        entries.sort_unstable_by_key(|(key, _)| **key);
        for (key, n) in entries {
            b.extend(key.to_le_bytes());
            b.extend(n.to_le_bytes());
        }
        // Older markers leave this suffix zeroed. Their ranked counts still work.
        let non_null: u64 = self.candidates.values().chain(&self.buckets).sum();
        b.extend_from_slice(b"IFT1");
        b.extend_from_slice(&non_null.to_le_bytes());
        // Two unsigned magnitudes retain the exact sum and bound every partial
        // sum. This optional suffix fits even with a 63-byte name and 128 keys.
        if let (Ok(pos), Ok(neg)) = (u64::try_from(self.positive), u64::try_from(self.negative)) {
            b.extend_from_slice(b"S1");
            b.extend_from_slice(&pos.to_le_bytes());
            b.extend_from_slice(&neg.to_le_bytes());
        }
        dest[MARKER..MARKER + b.len()].copy_from_slice(&b);
    }
}

#[derive(Default)]
pub(super) struct Cache(std::sync::Mutex<std::collections::VecDeque<(String, String, Arc<Proof>)>>);
struct Proof {
    magnitudes: Option<(u64, u64)>,
    non_null: Option<u64>,
    entries: Vec<(Option<i64>, u64)>,
    upper: u64,
    nulls: u64,
}
impl Proof {
    fn read(name: &str, data: &[u8]) -> Option<Self> {
        let (&n, data) = data.split_first()?;
        if n as usize != name.len() {
            return None;
        }
        let data = data.strip_prefix(name.as_bytes())?;
        let (upper, data) = data.split_first_chunk::<8>()?;
        let (nulls, data) = data.split_first_chunk::<8>()?;
        let nulls = u64::from_le_bytes(*nulls);
        let (&n, mut data) = data.split_first()?;
        if n > 128 {
            return None;
        }
        let mut entries = Vec::new();
        let mut previous = None;
        for _ in 0..n {
            let (pair, rest) = data.split_first_chunk::<16>()?;
            data = rest;
            let key = i64::from_le_bytes(pair[..8].try_into().ok()?);
            if previous.is_some_and(|k| k >= key) {
                return None;
            }
            previous = Some(key);
            let count = u64::from_le_bytes(pair[8..].try_into().ok()?);
            if count > 0 {
                entries.push((Some(key), count))
            }
        }
        let non_null = data
            .strip_prefix(b"IFT1")
            .and_then(|rest| rest.first_chunk::<8>())
            .map(|bytes| u64::from_le_bytes(*bytes));
        let magnitudes = data
            .get(12..)
            .and_then(|tail| tail.strip_prefix(b"S1"))
            .and_then(|s| {
                Some((
                    u64::from_le_bytes(s.get(..8)?.try_into().ok()?),
                    u64::from_le_bytes(s.get(8..16)?.try_into().ok()?),
                ))
            });
        if nulls > 0 {
            entries.push((None, nulls))
        }
        entries.sort_unstable_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
        Some(Self {
            magnitudes,
            non_null,
            entries,
            upper: u64::from_le_bytes(*upper),
            nulls,
        })
    }
}

pub(super) async fn execute(
    ctx: &SessionContext,
    original: &LogicalPlan,
    sources: &Sources,
    store: &PgStore,
    cache: &Cache,
) -> Result<Option<Outcome>, Error> {
    let mut memory =
        MemoryConsumer::new("integer frequency summary").register(&ctx.runtime_env().memory_pool);
    if let Some(filter) = filtered::candidate(original) {
        if memory.try_grow(64 * 1024).is_err() {
            return Ok(None);
        }
        let Some((proof, hit)) = load(filter.scan, &filter.key, sources, store, cache).await?
        else {
            return Ok(None);
        };
        return Ok(filter.answer(&proof, hit));
    }
    if let Some(candidate) = crate::int_top_count::frequency_candidate(original) {
        return grouped::execute(ctx, sources, store, cache, candidate.0, candidate.1).await;
    }
    let Some(c) = plan::integer_candidate(original) else {
        return Ok(None);
    };
    let LogicalPlan::Projection(p) = &c.input else {
        return Ok(None);
    };
    let [Expr::Column(key)] = p.expr.as_slice() else {
        return Ok(None);
    };
    let LogicalPlan::TableScan(scan) = p.input.as_ref() else {
        return Ok(None);
    };
    if memory.try_grow(64 * 1024).is_err() {
        return Ok(None);
    }
    let Some((proof, hit)) = load(scan, &key.name, sources, store, cache).await? else {
        return Ok(None);
    };
    if (proof.nulls > 0 && c.explicit_key_tiebreak)
        || proof
            .entries
            .get(c.limit - 1)
            .is_none_or(|x| x.1 <= proof.upper)
    {
        return Ok(None);
    }
    let values: Vec<_> = proof
        .entries
        .iter()
        .take(c.limit)
        .map(|(v, n)| (v.map(|v| v.to_string()), *n))
        .collect();
    let ranked: Vec<_> = values.iter().map(|(v, n)| (v.as_deref(), *n)).collect();
    Ok(c.render(&ranked,&mut memory).map(|rows|Outcome{rows:Some(rows),profile:serde_json::json!({"used":true,"strategy":"integer_frequency_summary","residual_upper_bound":proof.upper,"summary_cache_hit":hit})}))
}

pub(crate) async fn complete_counts(
    scan: &datafusion::logical_expr::logical_plan::TableScan,
    key: &str,
    sources: &Sources,
    store: &PgStore,
    cache: &super::Cache,
) -> Result<Option<(std::collections::BTreeMap<i32, u64>, u64, bool)>, Error> {
    let Some((proof, hit)) = load(scan, key, sources, store, &cache.integer).await? else {
        return Ok(None);
    };
    if proof.upper != 0 {
        return Ok(None);
    }
    let mut counts = std::collections::BTreeMap::new();
    for &(key, count) in &proof.entries {
        if let Some(key) = key {
            let Ok(key) = i32::try_from(key) else {
                return Ok(None);
            };
            counts.insert(key, count);
        }
    }
    Ok(Some((counts, proof.nulls, hit)))
}

pub(crate) async fn totals(
    scan: &datafusion::logical_expr::logical_plan::TableScan,
    key: &str,
    sources: &Sources,
    store: &PgStore,
    cache: &super::Cache,
) -> Result<Option<crate::encoded_counts::IntegerStatistics>, Error> {
    let Some((proof, _)) = load(scan, key, sources, store, &cache.integer).await? else {
        return Ok(None);
    };
    let (Some(non_null), Some((positive, negative))) = (proof.non_null, proof.magnitudes) else {
        return Ok(None);
    };
    Ok(Some(crate::encoded_counts::IntegerStatistics {
        non_null,
        rows: non_null
            .checked_add(proof.nulls)
            .ok_or("row count overflow")?,
        sum: i128::from(positive) - i128::from(negative),
        absolute_sum: u128::from(positive) + u128::from(negative),
    }))
}

async fn load(
    scan: &datafusion::logical_expr::logical_plan::TableScan,
    key: &str,
    sources: &Sources,
    store: &PgStore,
    cache: &Cache,
) -> Result<Option<(Arc<Proof>, bool)>, Error> {
    let table = scan.table_name.table();
    let schema = scan.source.schema();
    let Some(source) = sources.get(table) else {
        return Ok(None);
    };
    let Some(slot) = (0..MAX_COLUMNS).find(|&i| {
        schema
            .metadata()
            .get(&metadata_key(i))
            .is_some_and(|name| name == key)
    }) else {
        return Ok(None);
    };
    if !Arc::ptr_eq(
        &source_as_provider(source)?,
        &source_as_provider(&scan.source)?,
    ) {
        return Ok(None);
    }
    let cached = cache
        .0
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .find(|(t, k, _)| t == table && k == key)
        .map(|(_, _, v)| v.clone());
    let hit = cached.is_some();
    let proof = if let Some(v) = cached {
        v
    } else {
        let prefix = Path::from(table);
        let files = store
            .segments
            .iter()
            .filter(|(p, _)| p.prefix_match(&prefix).is_some());
        let n = files.clone().count();
        let Some((_, first)) = files.clone().next() else {
            return Ok(None);
        };
        let table_id = first.table_id;
        let start = (offset(&schema) + slot * SIZE) as u64;
        let mut final_file = None;
        let mut prefer_cached = false;
        for (path, segment) in files.clone() {
            let Ok(i) = usize::try_from(segment.ordinal) else {
                return Ok(None);
            };
            let last = i + 1 == n;
            if segment.table_id != table_id
                || i >= n
                || segment.meta.size < start + if last { SIZE } else { MARKER } as u64
            {
                return Ok(None);
            }
            if last {
                final_file = Some(path)
            } else if start >= segment.meta.size - segment.tail.len() as u64 {
                prefer_cached = true
            }
        }
        // The catalog's (table_id, ordinal) key is unique. The range check above
        // therefore proves all n ordinals exist in this statement's snapshot.
        let Some(final_path) = final_file else {
            return Ok(None);
        };
        let final_bytes = store
            .get_range(final_path, start..start + SIZE as u64)
            .await?;
        let last = i32::try_from(n - 1)?;
        if final_bytes.get(..4) != Some(b"IFN1") || final_bytes[36..MARKER] != last.to_le_bytes() {
            return Ok(None);
        }
        let Some(v) = Proof::read(key, &final_bytes[MARKER..]) else {
            return Ok(None);
        };
        let valid = |bytes: &[u8], ordinal: i32| {
            bytes.get(..4) == Some(b"IFP1")
                && bytes[4..36] == final_bytes[4..36]
                && bytes[36..MARKER] == ordinal.to_le_bytes()
        };
        if prefer_cached {
            for (path, s) in files.filter(|(_, s)| s.ordinal != last) {
                let marker = store.get_range(path, start..start + MARKER as u64).await?;
                if !valid(&marker, s.ordinal) {
                    return Ok(None);
                }
            }
        } else {
            for first in (0..last).step_by(64) {
                let count = (last - first).min(64);
                let markers = store
                    .read_ranges(table_id, first, count, start..start + MARKER as u64)
                    .await?;
                if markers.len() != count as usize * MARKER
                    || !markers
                        .chunks_exact(MARKER)
                        .enumerate()
                        .all(|(i, b)| valid(b, first + i as i32))
                {
                    return Ok(None);
                }
            }
        }
        let v = Arc::new(v);
        let mut entries = cache.0.lock().unwrap_or_else(|e| e.into_inner());
        if entries.len() >= MAX_COLUMNS {
            entries.pop_front();
        }
        entries.push_back((table.to_owned(), key.to_owned(), v.clone()));
        v
    };
    Ok(Some((proof, hit)))
}

mod grouped;
