//! Pool-owned predicate tables. Reader-held entries retain both reservations.
use datafusion::{
    arrow::array::{Array, ArrayRef, StringArray},
    execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool, MemoryReservation},
};
use std::sync::{Arc, Mutex};
#[derive(Debug)]
pub struct Memo {
    values: ArrayRef,
    needle: String,
    pub matches: Vec<Option<bool>>,
    // Drop reservations after all retained allocations and references.
    _query: MemoryReservation,
    _cap: MemoryReservation,
}
#[derive(Debug)]
pub struct Cache {
    entries: Mutex<[Option<Arc<Memo>>; 8]>,
    query: Arc<dyn MemoryPool>,
    cap: Arc<dyn MemoryPool>,
    limit: usize,
}
impl Cache {
    pub fn new(query: Arc<dyn MemoryPool>, limit: usize) -> Self {
        Self {
            entries: Mutex::new(std::array::from_fn(|_| None)),
            query,
            cap: Arc::new(GreedyMemoryPool::new(limit)),
            limit,
        }
    }
    pub fn held(&self) -> usize {
        self.cap.reserved()
    }
    pub fn clear(&self) {
        if let Ok(mut entries) = self.entries.lock() {
            for e in entries.iter_mut() {
                *e = None
            }
        }
    }
    fn bytes(values: &ArrayRef, needle: &str) -> Option<usize> {
        values
            .get_array_memory_size()
            .checked_add(
                values
                    .len()
                    .checked_mul(std::mem::size_of::<Option<bool>>())?,
            )?
            .checked_add(needle.len())?
            .checked_add(512)
    }
    pub fn get_or_build(&self, values: &ArrayRef, needle: &str) -> Option<(Arc<Memo>, bool)> {
        let strings = values.as_any().downcast_ref::<StringArray>()?;
        let bytes = Self::bytes(values, needle)?;
        if bytes > self.limit {
            return None;
        }
        let mut entries = self.entries.lock().ok()?;
        if let Some(found) = entries
            .iter()
            .flatten()
            .find(|e| e.needle == needle && e.values.to_data().ptr_eq(&values.to_data()))
        {
            return Some((found.clone(), false));
        }
        // Bound eviction work. Evicted entries pinned by readers remain charged.
        for _ in 0..=8 {
            let mut cap = MemoryConsumer::new("dictionary predicate cap").register(&self.cap);
            let mut query = MemoryConsumer::new("dictionary predicate cache").register(&self.query);
            if cap.try_grow(bytes).is_ok() && query.try_grow(bytes).is_ok() {
                drop(entries);
                return self.build(values, strings, needle, query, cap);
            }
            drop(query);
            drop(cap);
            let Some(index) = entries.iter().position(Option::is_some) else {
                return None;
            };
            entries[index] = None;
        }
        None
    }
    fn build(
        &self,
        values: &ArrayRef,
        strings: &StringArray,
        needle: &str,
        query: MemoryReservation,
        cap: MemoryReservation,
    ) -> Option<(Arc<Memo>, bool)> {
        let mut matches = Vec::new();
        matches.try_reserve_exact(strings.len()).ok()?;
        let mut owned = String::new();
        owned.try_reserve_exact(needle.len()).ok()?;
        owned.push_str(needle);
        let finder = memchr::memmem::Finder::new(needle.as_bytes());
        matches.extend(
            strings
                .iter()
                .map(|s| s.map(|s| finder.find(s.as_bytes()).is_some())),
        );
        let memo = Arc::new(Memo {
            values: values.clone(),
            needle: owned,
            matches,
            _query: query,
            _cap: cap,
        });
        let mut entries = self.entries.lock().ok()?;
        let index = if let Some(index) = entries.iter().position(Option::is_none) {
            index
        } else {
            entries.rotate_left(1);
            7
        };
        entries[index] = Some(memo.clone());
        Some((memo, true))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn eviction_keeps_pinned_entries_charged_until_reader_releases() {
        let values: ArrayRef =
            Arc::new(StringArray::from(vec![Some("google"), None, Some("東京")]));
        let bytes = Cache::bytes(&values, "x").unwrap();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(bytes));
        let cache = Cache::new(pool.clone(), bytes);
        let (entry, built) = cache.get_or_build(&values, "x").unwrap();
        assert!(built);
        assert_eq!(pool.reserved(), bytes);
        cache.clear();
        assert_eq!(pool.reserved(), bytes);
        assert!(cache.get_or_build(&values, "y").is_none());
        drop(entry);
        assert_eq!(pool.reserved(), 0);
        let (entry, _) = cache.get_or_build(&values, "y").unwrap();
        cache.clear();
        drop(entry);
        assert_eq!(pool.reserved(), 0);
    }
    #[test]
    fn insufficient_query_pool_allocates_no_table_and_releases_cap() {
        let values: ArrayRef = Arc::new(StringArray::from(vec!["google"]));
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(0));
        let cache = Cache::new(pool.clone(), 16 * 1024 * 1024);
        assert!(cache.get_or_build(&values, "google").is_none());
        assert_eq!(cache.held(), 0);
        assert_eq!(pool.reserved(), 0);
    }
    #[test]
    fn simultaneous_builds_share_the_same_budget() {
        let values: ArrayRef =
            Arc::new(StringArray::from(vec![Some("google"), None, Some("東京")]));
        let limit = 2 * Cache::bytes(&values, "x").unwrap();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
        let cache = Arc::new(Cache::new(pool.clone(), limit));
        let barrier = Arc::new(std::sync::Barrier::new(4));
        let workers = (0..4)
            .map(|i| {
                let cache = cache.clone();
                let values = values.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    let memo = cache.get_or_build(&values, &i.to_string());
                    barrier.wait();
                    assert!(cache.held() <= limit);
                    memo
                })
            })
            .collect::<Vec<_>>();
        let held = workers
            .into_iter()
            .map(|w| w.join().unwrap())
            .collect::<Vec<_>>();
        assert!(pool.reserved() <= limit);
        cache.clear();
        assert!(pool.reserved() > 0);
        drop(held);
        assert_eq!(pool.reserved(), 0);
    }
}
