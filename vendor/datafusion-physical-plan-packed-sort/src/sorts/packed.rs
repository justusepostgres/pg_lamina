//! Diagnostic packed spill-sort keys. Failed scratch reservations use Arrow's
//! ordinary sorter; no untracked key buffer is allocated on that path.
use arrow::{
    array::{Int32Array, Int64Array, UInt32Array},
    compute::{SortColumn, SortOptions, lexsort_to_indices},
    error::Result,
};
use datafusion_common::DataFusionError;
use datafusion_common::config::{ConfigEntry, ConfigExtension, ExtensionOptions};
use datafusion_execution::memory_pool::MemoryReservation;
use std::any::Any;

/// Per-query settings; cloned configurations never share mutable settings.
#[derive(Clone, Debug, Default)]
pub struct PackedSortConfig {
    enabled: bool,
}
impl PackedSortConfig {
    pub fn new(enabled: bool) -> Self {
        Self { enabled }
    }
    pub fn enabled(&self) -> bool {
        self.enabled
    }
}
impl ConfigExtension for PackedSortConfig {
    const PREFIX: &'static str = "pg_analytics_packed_sort";
}
impl ExtensionOptions for PackedSortConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
    fn cloned(&self) -> Box<dyn ExtensionOptions> {
        Box::new(self.clone())
    }
    fn set(&mut self, key: &str, value: &str) -> datafusion_common::Result<()> {
        if key != "enabled" {
            return Err(DataFusionError::Configuration(format!(
                "Unknown packed-sort option: {key}"
            )));
        }
        self.enabled = value.parse().map_err(|_| {
            DataFusionError::Configuration("Packed-sort enabled must be true or false".into())
        })?;
        Ok(())
    }
    fn entries(&self) -> Vec<ConfigEntry> {
        vec![ConfigEntry {
            key: "pg_analytics_packed_sort.enabled".into(),
            value: Some(self.enabled.to_string()),
            description: "Use reserved fixed-width keys for eligible final aggregate spill sorts",
        }]
    }
}
use std::sync::atomic::{AtomicU64, Ordering};
static ATTEMPTS: AtomicU64 = AtomicU64::new(0);
static USED: AtomicU64 = AtomicU64::new(0);
pub fn stats() -> (u64, u64) {
    (
        ATTEMPTS.load(Ordering::Relaxed),
        USED.load(Ordering::Relaxed),
    )
}
fn cell(v: Option<i128>, bits: u32, o: SortOptions) -> i128 {
    let max = (1i128 << bits) - 1;
    match v {
        None => {
            if o.nulls_first {
                0
            } else {
                max + 1
            }
        }
        Some(v) => {
            let n = v + (1i128 << (bits - 1));
            let n = if o.descending { max - n } else { n };
            n + if o.nulls_first { 1 } else { 0 }
        }
    }
}
pub(crate) fn indices(
    columns: &[SortColumn],
    limit: Option<usize>,
    reservation: Option<&MemoryReservation>,
    enabled: bool,
) -> Result<UInt32Array> {
    let fallback = || lexsort_to_indices(columns, limit);
    if !enabled || columns.len() != 2 {
        return fallback();
    }
    // Keep typed references in (Int32, Int64) order, independently of the
    // requested lexicographic column order.
    let (a, b, reversed) = if let (Some(a), Some(b)) = (
        columns[0].values.as_any().downcast_ref::<Int32Array>(),
        columns[1].values.as_any().downcast_ref::<Int64Array>(),
    ) {
        (a, b, false)
    } else if let (Some(a), Some(b)) = (
        columns[1].values.as_any().downcast_ref::<Int32Array>(),
        columns[0].values.as_any().downcast_ref::<Int64Array>(),
    ) {
        (a, b, true)
    } else {
        return fallback();
    };
    let Some(reservation) = reservation else {
        return fallback();
    };
    if a.len() != b.len() {
        return fallback();
    }
    // The ordering key uses 98 bits, leaving 30 for a source-row index.
    // Unsupported lengths retain Arrow's ordinary implementation.
    if a.len() > 1usize << 30 {
        return fallback();
    }
    // One u128 sort vector plus the output indices; no Arrow tuple buffer.
    let per_row = size_of::<u128>() + size_of::<u32>();
    let Some(bytes) = a
        .len()
        .checked_mul(per_row)
        .and_then(|v| v.checked_add(4096))
    else {
        return fallback();
    };
    ATTEMPTS.fetch_add(1, Ordering::Relaxed);
    let scratch = reservation.new_empty();
    if scratch.try_grow(bytes).is_err() {
        return fallback();
    }
    USED.fetch_add(1, Ordering::Relaxed);
    let oa = columns[usize::from(reversed)].options.unwrap_or_default();
    let ob = columns[usize::from(!reversed)].options.unwrap_or_default();
    let mut keys: Vec<u128> = a
        .iter()
        .zip(b.iter())
        .enumerate()
        .map(|(index, (a, b))| {
            let small = cell(a.map(i128::from), 32, oa);
            let large = cell(b.map(i128::from), 64, ob);
            let order = if reversed {
                (large << 33) | small
            } else {
                (small << 65) | large
            };
            ((order as u128) << 30) | (index as u128)
        })
        .collect();
    let count = limit.unwrap_or(keys.len()).min(keys.len());
    if count == 0 {
        keys.clear();
    } else if count < keys.len() {
        keys.select_nth_unstable(count);
        keys.truncate(count);
    }
    keys.sort_unstable();
    Ok(UInt32Array::from_iter_values(
        keys.into_iter()
            .map(|key| (key & ((1u128 << 30) - 1)) as u32),
    ))
}
