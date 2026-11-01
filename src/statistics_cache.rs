//! Snapshot-scoped file statistics. The caller invalidates on catalog changes.
use datafusion::{
    common::{ColumnStatistics, Statistics},
    execution::cache::CacheAccessor,
};
use object_store::{path::Path, ObjectMeta};
use std::{
    collections::HashMap,
    mem::size_of,
    sync::{Arc, Mutex},
};

const LIMIT: usize = 8 * 1024 * 1024;
#[derive(Default)]
pub struct StatisticsCache(Mutex<State>);
#[derive(Default)]
struct State {
    entries: HashMap<Path, Entry>,
    bytes: usize,
}
struct Entry {
    meta: ObjectMeta,
    statistics: Arc<Statistics>,
    bytes: usize,
}

impl CacheAccessor<Path, Arc<Statistics>> for StatisticsCache {
    type Extra = ObjectMeta;
    fn get(&self, key: &Path) -> Option<Arc<Statistics>> {
        self.0
            .lock()
            .unwrap()
            .entries
            .get(key)
            .map(|e| e.statistics.clone())
    }
    fn get_with_extra(&self, key: &Path, meta: &ObjectMeta) -> Option<Arc<Statistics>> {
        self.0
            .lock()
            .unwrap()
            .entries
            .get(key)
            .filter(|e| e.meta == *meta)
            .map(|e| e.statistics.clone())
    }
    fn put(&self, _key: &Path, _value: Arc<Statistics>) -> Option<Arc<Statistics>> {
        // Without object identity, do not retain the entry.
        None
    }
    fn put_with_extra(
        &self,
        key: &Path,
        value: Arc<Statistics>,
        meta: &ObjectMeta,
    ) -> Option<Arc<Statistics>> {
        // Include scalar heap allocations and conservative per-entry bookkeeping.
        let bytes = 256
            + 2 * key.as_ref().len()
            + size_of::<Statistics>()
            + value.column_statistics.capacity() * size_of::<ColumnStatistics>()
            + value
                .column_statistics
                .iter()
                .map(|column| {
                    [&column.min_value, &column.max_value, &column.sum_value]
                        .iter()
                        .filter_map(|v| v.get_value())
                        .map(|v| v.size())
                        .sum::<usize>()
                })
                .sum::<usize>()
            + meta.e_tag.as_ref().map_or(0, String::capacity)
            + meta.version.as_ref().map_or(0, String::capacity);
        let mut state = self.0.lock().unwrap();
        let old = state.entries.remove(key);
        if let Some(entry) = &old {
            state.bytes -= entry.bytes;
        }
        if bytes <= LIMIT {
            if state.bytes + bytes > LIMIT {
                // Clearing is cheap and bounds capacity as well as retained values.
                *state = State::default();
            }
            state.entries.insert(
                key.clone(),
                Entry {
                    meta: meta.clone(),
                    statistics: value,
                    bytes,
                },
            );
            state.bytes += bytes;
        }
        old.map(|e| e.statistics)
    }
    fn remove(&mut self, key: &Path) -> Option<Arc<Statistics>> {
        let mut state = self.0.lock().unwrap();
        let entry = state.entries.remove(key)?;
        state.bytes -= entry.bytes;
        Some(entry.statistics)
    }
    fn contains_key(&self, key: &Path) -> bool {
        self.0.lock().unwrap().entries.contains_key(key)
    }
    fn len(&self) -> usize {
        self.0.lock().unwrap().entries.len()
    }
    fn clear(&self) {
        *self.0.lock().unwrap() = State::default();
    }
    fn name(&self) -> String {
        "SnapshotStatisticsCache".into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::common::{stats::Precision, ScalarValue};

    fn meta(path: &str) -> ObjectMeta {
        ObjectMeta {
            location: Path::from(path),
            size: 100,
            last_modified: "2026-01-01T00:00:00Z".parse().unwrap(),
            e_tag: None,
            version: None,
        }
    }
    fn statistics(bytes: usize) -> Arc<Statistics> {
        Arc::new(Statistics {
            num_rows: Precision::Exact(42),
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics::new_unknown()
                .with_min_value(Precision::Exact(ScalarValue::Utf8(Some("x".repeat(bytes)))))],
        })
    }
    #[test]
    fn rejects_changed_identity_and_oversized_replacement() {
        let cache = StatisticsCache::default();
        let original = meta("one.parquet");
        cache.put_with_extra(&original.location, statistics(32), &original);
        assert!(cache
            .get_with_extra(&original.location, &original)
            .is_some());
        let mut changed = original.clone();
        changed.e_tag = Some("different".into());
        assert!(cache.get_with_extra(&original.location, &changed).is_none());
        assert!(cache
            .put_with_extra(&original.location, statistics(LIMIT), &original)
            .is_some());
        assert!(cache.is_empty());
        assert_eq!(cache.0.lock().unwrap().bytes, 0);
    }
    #[test]
    fn bounds_retained_statistics_and_accounts_replacements() {
        let mut cache = StatisticsCache::default();
        for i in 0..3 {
            let object = meta(&format!("{i}.parquet"));
            cache.put_with_extra(&object.location, statistics(3 * 1024 * 1024), &object);
            assert!(cache.0.lock().unwrap().bytes <= LIMIT);
        }
        assert_eq!(cache.len(), 1); // Third entry evicts the two preceding entries.
        let object = meta("2.parquet");
        cache.put_with_extra(&object.location, statistics(16), &object);
        assert!(cache.0.lock().unwrap().bytes < 4096);
        assert!(cache.remove(&object.location).is_some());
        assert_eq!(cache.0.lock().unwrap().bytes, 0);
    }
}
