use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex,
    },
};
const LIMIT: usize = 8 * 1024 * 1024;
pub(super) const MAX_KEY: usize = 64 * 1024;
#[derive(Debug, Default)]
struct Entries {
    keys: BTreeMap<String, u64>,
    bytes: usize,
}
#[derive(Debug, Default)]
pub struct ConditionCache {
    entries: Mutex<Entries>,
    hits: AtomicU64,
}
impl ConditionCache {
    pub(super) fn contains(&self, key: &str) -> bool {
        self.lookup(key, false).is_some()
    }
    pub(super) fn lookup(&self, key: &str, allow_counts: bool) -> Option<u64> {
        let hit = self
            .entries
            .lock()
            .ok()
            .and_then(|e| e.keys.get(key).copied())
            .filter(|rows| allow_counts || *rows == 0);
        if hit.is_some() {
            self.hits.fetch_add(1, Ordering::Relaxed);
        }
        hit
    }
    fn insert(&self, key: &str, rows: u64) {
        let cost = key.len().saturating_add(128); // String + conservative B-tree node overhead.
        if key.len() > MAX_KEY || cost > LIMIT {
            return;
        }
        if let Ok(mut e) = self.entries.lock() {
            if e.keys.contains_key(key) {
                return;
            }
            if e.bytes.saturating_add(cost) > LIMIT {
                e.keys.clear();
                e.bytes = 0;
            }
            e.keys.insert(key.to_owned(), rows);
            e.bytes += cost;
        }
    }
    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }
    pub fn retained(&self) -> (usize, usize) {
        self.entries
            .lock()
            .map(|e| (e.keys.len(), e.bytes))
            .unwrap_or_default()
    }
}

#[derive(Debug)]
pub(super) struct Observation {
    cache: Arc<ConditionCache>,
    key: String,
    pending: AtomicUsize,
    pub(super) failed: AtomicBool,
    pub(super) nonempty: AtomicBool,
    rows: AtomicU64,
    retain_counts: bool,
}
/// Every planner, pending future and stream holds a lease. Dropping unfinished
/// work poisons the observation, even if other branches completed successfully.
#[derive(Debug)]
pub(super) struct Lease {
    pub(super) observation: Arc<Observation>,
    complete: bool,
}
impl Lease {
    pub(super) fn new(cache: Arc<ConditionCache>, key: String) -> Self {
        Self::with_counts(cache, key, false)
    }
    pub(super) fn with_counts(
        cache: Arc<ConditionCache>,
        key: String,
        retain_counts: bool,
    ) -> Self {
        Self {
            observation: Arc::new(Observation {
                cache,
                key,
                pending: AtomicUsize::new(1),
                failed: AtomicBool::new(false),
                nonempty: AtomicBool::new(false),
                rows: AtomicU64::new(0),
                retain_counts,
            }),
            complete: false,
        }
    }
    pub(super) fn fork(&self) -> Self {
        self.observation.pending.fetch_add(1, Ordering::Relaxed);
        Self {
            observation: self.observation.clone(),
            complete: false,
        }
    }
    pub(super) fn observe_rows(&self, rows: usize) {
        if rows == 0 {
            return;
        }
        self.observation.nonempty.store(true, Ordering::Release);
        if self.observation.retain_counts {
            let rows = u64::try_from(rows).ok();
            if rows.is_none()
                || self
                    .observation
                    .rows
                    .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                        current.checked_add(rows.unwrap())
                    })
                    .is_err()
            {
                self.observation.failed.store(true, Ordering::Release);
            }
        }
    }
    pub(super) fn finish(mut self) {
        self.complete = true;
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        if !self.complete {
            self.observation.failed.store(true, Ordering::Release);
        }
        if self.observation.pending.fetch_sub(1, Ordering::AcqRel) == 1
            && !self.observation.failed.load(Ordering::Acquire)
            && (!self.observation.nonempty.load(Ordering::Acquire)
                || self.observation.retain_counts)
        {
            self.observation.cache.insert(
                &self.observation.key,
                self.observation.rows.load(Ordering::Acquire),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn completion_requires_every_branch() {
        let cache = Arc::new(ConditionCache::default());
        let root = Lease::new(cache.clone(), "complete".into());
        let child = root.fork();
        root.finish();
        assert!(!cache.contains("complete"));
        child.finish();
        assert!(cache.contains("complete"));
        let root = Lease::new(cache.clone(), "cancelled".into());
        let child = root.fork();
        root.finish();
        drop(child);
        assert!(!cache.contains("cancelled"));
        let root = Lease::new(cache.clone(), "nonempty".into());
        root.observation.nonempty.store(true, Ordering::Release);
        root.finish();
        assert!(!cache.contains("nonempty"));
        let root = Lease::new(cache.clone(), "error".into());
        root.observation.failed.store(true, Ordering::Release);
        root.finish();
        assert!(!cache.contains("error"));
    }
    #[test]
    fn retention_is_bounded() {
        let cache = ConditionCache::default();
        cache.insert(&"x".repeat(MAX_KEY + 1), 0);
        assert_eq!(cache.entries.lock().unwrap().bytes, 0);
        for i in 0..300 {
            cache.insert(&format!("{i}{}", "x".repeat(60000)), 0);
        }
        assert!(cache.entries.lock().unwrap().bytes <= LIMIT);
    }

    #[test]
    fn concurrent_cancellation_cannot_publish_a_negative_entry() {
        let cache = Arc::new(ConditionCache::default());
        for cancelled in [false, true] {
            let key = format!("parallel-{cancelled}");
            let root = Lease::new(cache.clone(), key.clone());
            let children: Vec<_> = (0..32).map(|_| root.fork()).collect();
            root.finish();
            std::thread::scope(|scope| {
                for (i, child) in children.into_iter().enumerate() {
                    scope.spawn(move || {
                        if cancelled && i == 13 {
                            drop(child);
                        } else {
                            child.finish();
                        }
                    });
                }
            });
            assert_eq!(cache.contains(&key), !cancelled);
        }
    }

    #[test]
    fn counts_require_complete_opt_in_scans_and_are_not_negative_hits() {
        let cache = Arc::new(ConditionCache::default());
        let root = Lease::with_counts(cache.clone(), "count".into(), true);
        let child = root.fork();
        root.observe_rows(7);
        child.observe_rows(11);
        root.finish();
        assert_eq!(cache.lookup("count", true), None);
        child.finish();
        assert_eq!(cache.lookup("count", true), Some(18));
        assert!(!cache.contains("count"));
        let root = Lease::with_counts(cache.clone(), "cancel-count".into(), true);
        let child = root.fork();
        root.observe_rows(3);
        root.finish();
        drop(child);
        assert_eq!(cache.lookup("cancel-count", true), None);
        let root = Lease::new(cache.clone(), "ordinary".into());
        root.observe_rows(3);
        root.finish();
        assert_eq!(cache.lookup("ordinary", true), None);
    }

    #[test]
    fn count_overflow_is_not_published() {
        let cache = Arc::new(ConditionCache::default());
        let root = Lease::with_counts(cache.clone(), "overflow".into(), true);
        root.observation.rows.store(u64::MAX, Ordering::Release);
        root.observe_rows(1);
        root.finish();
        assert_eq!(cache.lookup("overflow", true), None);
    }

    #[test]
    fn concurrent_counts_are_exact_and_errors_discard_them() {
        let cache = Arc::new(ConditionCache::default());
        for fail in [false, true] {
            let key = format!("count-parallel-{fail}");
            let root = Lease::with_counts(cache.clone(), key.clone(), true);
            let children: Vec<_> = (0..32).map(|_| root.fork()).collect();
            root.finish();
            std::thread::scope(|scope| {
                for (i, child) in children.into_iter().enumerate() {
                    scope.spawn(move || {
                        child.observe_rows(i + 1);
                        if fail && i == 13 {
                            child.observation.failed.store(true, Ordering::Release);
                        }
                        child.finish();
                    });
                }
            });
            assert_eq!(
                cache.lookup(&key, true),
                if fail { None } else { Some(528) }
            );
        }
    }
}
