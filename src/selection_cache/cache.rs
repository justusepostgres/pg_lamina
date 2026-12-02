//! Snapshot-owned selection cache with bounded capture working sets.
//! Share one Budget across snapshot owners; evicted entries remain charged while
//! readers pin them. A pending capture belongs only to the cache that created it.
#[path = "mask.rs"]
pub mod mask;
use mask::{Capture, RowMask};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex, Weak,
    },
};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Key {
    pub file_identity: String,
    /// Typed, canonical expression serialization supplied by the planner.
    pub predicate: Vec<u8>,
}
impl Key {
    fn overhead(&self) -> Option<usize> {
        let n = self.file_identity.len().checked_add(self.predicate.len())?;
        if n > 64 * 1024 {
            return None;
        }
        self.file_identity
            .capacity()
            .checked_add(self.predicate.capacity())?
            .checked_add(256)
    }
}
#[derive(Debug)]
pub struct Budget {
    limit: AtomicUsize,
    used: AtomicUsize,
}
impl Budget {
    pub fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit: AtomicUsize::new(limit),
            used: AtomicUsize::new(0),
        })
    }
    fn limit(&self) -> usize {
        self.limit.load(Ordering::Acquire)
    }
    pub fn used(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }
    fn reserve(self: &Arc<Self>, bytes: usize) -> Option<Charge> {
        self.used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes).filter(|n| *n <= self.limit())
            })
            .ok()?;
        Some(Charge {
            budget: self.clone(),
            bytes,
        })
    }
}
#[derive(Debug)]
struct Charge {
    budget: Arc<Budget>,
    bytes: usize,
}
impl Drop for Charge {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}
#[derive(Debug)]
pub struct Selection {
    mask: RowMask,
    // Last field: the charge outlives the bitmap allocation.
    _charge: Charge,
}
impl Selection {
    pub fn mask(&self) -> &RowMask {
        &self.mask
    }
}
#[derive(Debug)]
pub struct SelectionCache {
    entries: Mutex<BTreeMap<Key, (usize, Arc<Selection>)>>,
    clock: AtomicUsize,
    budget: Arc<Budget>,
}
impl SelectionCache {
    pub fn new(budget: Arc<Budget>) -> Arc<Self> {
        Arc::new(Self {
            entries: Mutex::new(BTreeMap::new()),
            clock: AtomicUsize::new(0),
            budget,
        })
    }
    pub fn limit(&self) -> usize {
        self.budget.limit()
    }
    pub fn set_limit(&self, bytes: usize) {
        self.budget.limit.store(bytes, Ordering::Release);
        if self.budget.used() > bytes {
            self.clear();
        }
    }
    pub fn get(&self, key: &Key) -> Option<Arc<Selection>> {
        let mut entries = self.entries.lock().ok()?;
        let (last_use, value) = entries.get_mut(key)?;
        *last_use = self.clock.fetch_add(1, Ordering::Relaxed);
        Some(value.clone())
    }
    pub fn usage(&self) -> (usize, usize) {
        (
            self.entries.lock().map(|e| e.len()).unwrap_or(0),
            self.budget.used(),
        )
    }
    pub fn clear(&self) {
        if let Ok(mut e) = self.entries.lock() {
            e.clear();
        }
    }
    /// Make room for a complete scan before capture starts. Prefer its own
    /// resident entries; never erase a partly captured scan on a later miss.
    /// Pins and captures belonging to other readers remain charged, so planning
    /// can decline even after unrelated resident entries have been evicted.
    pub fn prepare<'a>(&self, requested: impl Iterator<Item = (&'a Key, u64)>) -> bool {
        let mut wanted = BTreeMap::new();
        for (key, rows) in requested {
            let Some((_, bytes)) = capture_cost(key, rows) else {
                return false;
            };
            if wanted.insert(key, bytes).is_some_and(|old| old != bytes) {
                return false;
            }
        }
        let Some(total) = wanted
            .values()
            .try_fold(0usize, |n, bytes| n.checked_add(*bytes))
        else {
            return false;
        };
        let limit = self.limit();
        if wanted.is_empty() || total > limit {
            return false;
        }
        let Ok(mut entries) = self.entries.lock() else {
            return false;
        };
        let missing = wanted
            .iter()
            .filter(|(key, _)| !entries.contains_key(**key))
            .map(|(_, bytes)| *bytes)
            .sum::<usize>();
        if self
            .budget
            .used()
            .checked_add(missing)
            .is_some_and(|n| n <= limit)
        {
            return true;
        }
        // Drop whole stale predicates first so surviving predicates can still
        // replay an entire scan. Readers may hold a charge after eviction.
        let mut groups = BTreeMap::<&[u8], (usize, usize)>::new();
        for (key, (stamp, value)) in entries.iter() {
            if wanted.contains_key(key) {
                continue;
            }
            let group = groups.entry(&key.predicate).or_default();
            group.0 = group.0.max(*stamp);
            if Arc::strong_count(value) == 1 {
                group.1 += value._charge.bytes;
            }
        }
        let mut groups: Vec<_> = groups.into_iter().collect();
        groups.sort_unstable_by_key(|(_, (last_use, _))| *last_use);
        let mut deficit = self.budget.used().saturating_sub(limit - missing);
        let mut victims = BTreeSet::new();
        for (predicate, (_, reclaimable)) in groups {
            if deficit == 0 {
                break;
            }
            victims.insert(predicate.to_vec());
            deficit = deficit.saturating_sub(reclaimable);
        }
        entries.retain(|key, _| {
            wanted.contains_key(key) || !victims.contains(key.predicate.as_slice())
        });
        self.budget
            .used()
            .checked_add(missing)
            .is_some_and(|n| n <= limit)
    }
    /// Admit before allocating. Concurrent captures can consume planned space;
    /// refuse capture in that case and leave ordinary query execution intact.
    pub fn begin(self: &Arc<Self>, key: Key, rows: u64) -> Option<Pending> {
        let (row_bytes, bytes) = capture_cost(&key, rows)?;
        if self.get(&key).is_some() {
            return None;
        }
        let charge = self.budget.reserve(bytes)?;
        let capture = Capture::new(rows, row_bytes)?;
        Some(Pending {
            owner: Arc::downgrade(self),
            key,
            capture,
            charge,
        })
    }
}
fn capture_cost(key: &Key, rows: u64) -> Option<(usize, usize)> {
    let row_bytes = usize::try_from(rows)
        .ok()?
        .checked_add(63)?
        .checked_div(64)?
        .checked_mul(8)?
        .checked_add(std::mem::size_of::<RowMask>())?;
    Some((row_bytes, row_bytes.checked_add(key.overhead()?)?))
}

pub struct Pending {
    owner: Weak<SelectionCache>,
    key: Key,
    capture: Capture,
    charge: Charge,
}
impl Pending {
    pub fn observe(&mut self, row: u64) -> bool {
        self.capture.observe(row)
    }
    /// The caller must have observed successful EOF for every child stream.
    /// Dropping Pending on cancellation/error never publishes anything.
    pub fn finish(self) -> Option<Arc<Selection>> {
        let Self {
            owner,
            key,
            capture,
            mut charge,
        } = self;
        let mut mask = capture.complete()?;
        if let Some(extra) = mask.sparse_allocation() {
            if let Some(_temporary) = charge.budget.reserve(extra) {
                let before = mask.retained_bytes();
                mask.compact(extra);
                let saved = before - mask.retained_bytes();
                charge.bytes -= saved;
                charge.budget.used.fetch_sub(saved, Ordering::AcqRel);
            }
        }
        let owner = owner.upgrade()?;
        let mut entries = owner.entries.lock().ok()?;
        if owner.budget.used() > owner.limit() {
            return None;
        }
        if let Some((_, old)) = entries.get(&key) {
            return Some(old.clone());
        }
        let entry = Arc::new(Selection {
            mask,
            _charge: charge,
        });
        let stamp = owner.clock.fetch_add(1, Ordering::Relaxed);
        entries.insert(key, (stamp, entry.clone()));
        Some(entry)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn key(i: usize) -> Key {
        Key {
            file_identity: format!("generation/file-{i}"),
            predicate: vec![1, 0, 3],
        }
    }
    fn cost() -> usize {
        64usize.div_ceil(64) * 8 + std::mem::size_of::<RowMask>() + key(0).overhead().unwrap()
    }
    #[test]
    fn switching_full_scan_working_sets_captures_every_file_once() {
        let b = Budget::new(cost() * 9);
        let c = SelectionCache::new(b.clone());
        let old: Vec<_> = (0..8).map(key).collect();
        for k in &old {
            c.begin(k.clone(), 64).unwrap().finish().unwrap();
        }
        let new: Vec<_> = old
            .iter()
            .map(|k| {
                let mut k = k.clone();
                k.predicate[0] = 2;
                k
            })
            .collect();
        assert!(c.prepare(new.iter().map(|k| (k, 64))));
        for (i, k) in new.iter().enumerate() {
            let mut pending = c.begin(k.clone(), 64).unwrap();
            pending.observe(i as u64);
            pending.finish().unwrap();
            assert_eq!(c.usage().0, i + 1);
        }
        assert!(new.iter().all(|k| c.get(k).is_some()));
        assert!(old.iter().all(|k| c.get(k).is_none()));
        assert!(b.used() <= b.limit());
        assert!(c.prepare(new.iter().map(|k| (k, 64))));
        assert_eq!(c.usage().0, 8);
    }
    #[test]
    fn admitting_a_scan_preserves_a_recently_replayed_predicate() {
        let cache = SelectionCache::new(Budget::new(cost() * 4));
        let keys = |tag| {
            (0..2)
                .map(|n| {
                    let mut k = key(n);
                    k.predicate[0] = tag;
                    k
                })
                .collect::<Vec<_>>()
        };
        let hot = keys(3);
        let stale = keys(4);
        let incoming = keys(5);
        for k in hot.iter().chain(&stale) {
            cache.begin(k.clone(), 64).unwrap().finish().unwrap();
        }
        assert!(hot.iter().all(|k| cache.get(k).is_some()));
        assert!(cache.prepare(incoming.iter().map(|k| (k, 64))));
        assert!(stale.iter().all(|k| cache.get(k).is_none()));
        assert!(hot.iter().all(|k| cache.get(k).is_some()));
        for k in incoming {
            cache.begin(k, 64).unwrap().finish().unwrap();
        }
    }

    #[test]
    fn oversized_sets_do_not_evict_and_pins_cannot_escape_accounting() {
        let b = Budget::new(cost() * 2);
        let c = SelectionCache::new(b.clone());
        let pin = c.begin(key(0), 64).unwrap().finish().unwrap();
        let too_large: Vec<_> = (1..4).map(key).collect();
        assert!(!c.prepare(too_large.iter().map(|k| (k, 64))));
        assert!(c.get(&key(0)).is_some());
        assert!(!c.prepare(too_large[..2].iter().map(|k| (k, 64))));
        assert!(c.get(&key(0)).is_none());
        assert_eq!(b.used(), cost());
        drop(pin);
        assert!(c.prepare(too_large[..2].iter().map(|k| (k, 64))));
        let a = c.begin(key(1), 64).unwrap();
        let b = c.begin(key(2), 64).unwrap();
        assert!(c.begin(key(3), 64).is_none());
        a.finish().unwrap();
        b.finish().unwrap();
        assert!(c.begin(key(3), 64).is_none());
        assert!(c.get(&key(1)).is_some() && c.get(&key(2)).is_some());
    }
    #[test]
    fn cancelled_and_invalid_captures_never_publish() {
        let b = Budget::new(4096);
        let c = SelectionCache::new(b.clone());
        {
            let mut p = c.begin(key(0), 64).unwrap();
            assert!(p.observe(3));
            assert!(c.get(&key(0)).is_none());
        }
        assert_eq!(b.used(), 0);
        assert!(c.get(&key(0)).is_none());
        let mut p = c.begin(key(0), 64).unwrap();
        assert!(!p.observe(64));
        assert!(p.finish().is_none());
        assert_eq!(b.used(), 0);
    }
    #[test]
    fn sparse_capture_releases_bitmap_bytes_and_keeps_exact_runs() {
        let budget = Budget::new(8192);
        let cache = SelectionCache::new(budget.clone());
        let mut pending = cache.begin(key(0), 32768).unwrap();
        let dense_bytes = budget.used();
        for row in [32767, 65, 0, 64, 65] {
            assert!(pending.observe(row));
        }
        let selection = pending.finish().unwrap();
        assert_eq!(dense_bytes - budget.used(), 4096 - 4 * 8);
        let mask = selection.mask();
        assert_eq!(mask.selected(), 4);
        assert_eq!(mask.run_count(), 5);
        assert_eq!(
            mask.runs()
                .map(|r| (r.selected, r.rows))
                .collect::<Vec<_>>(),
            [(true, 1), (false, 63), (true, 2), (false, 32701), (true, 1)]
        );
        assert_eq!(mask.contains(32768), None);
        assert_eq!(mask.contains(32767), Some(true));
        assert_eq!(mask.contains(66), Some(false));
    }

    #[test]
    fn sparse_capture_survives_a_full_budget_and_empty_capture_releases_space() {
        let rows = 32768;
        let (_, bytes) = capture_cost(&key(0), rows).unwrap();
        let budget = Budget::new(bytes);
        let cache = SelectionCache::new(budget.clone());
        let mut capture = cache.begin(key(0), rows).unwrap();
        capture.observe(17);
        let pin = capture.finish().unwrap();
        assert_eq!(budget.used(), bytes);
        assert_eq!(pin.mask().contains(17), Some(true));
        cache.clear();
        drop(pin);
        let empty = cache.begin(key(0), rows).unwrap().finish().unwrap();
        assert_eq!(bytes - budget.used(), 4096);
        assert_eq!(empty.mask().run_count(), 1);
        assert_eq!(
            empty.mask().runs().next().unwrap(),
            mask::Run {
                selected: false,
                rows: 32768
            }
        );
        cache.clear();
        drop(empty);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn pinned_evicted_entries_keep_their_charge() {
        let b = Budget::new(cost());
        let c = SelectionCache::new(b.clone());
        let mut p = c.begin(key(0), 64).unwrap();
        p.observe(7);
        let pinned = p.finish().unwrap();
        assert_eq!(pinned.mask().contains(7), Some(true));
        c.clear();
        assert_eq!(b.used(), cost());
        assert!(c.begin(key(1), 64).is_none());
        drop(pinned);
        assert_eq!(b.used(), 0);
        assert!(c.begin(key(1), 64).is_some());
        assert_eq!(b.used(), 0);
    }
    #[test]
    fn snapshot_owners_do_not_share_results_or_escape_shared_budget() {
        let b = Budget::new(cost());
        let old = SelectionCache::new(b.clone());
        let new = SelectionCache::new(b.clone());
        let mut p = old.begin(key(0), 64).unwrap();
        p.observe(2);
        let pinned = p.finish().unwrap();
        assert!(new.get(&key(0)).is_none());
        drop(old);
        assert!(new.begin(key(0), 64).is_none());
        drop(pinned);
        let mut p = new.begin(key(0), 64).unwrap();
        p.observe(9);
        let result = p.finish().unwrap();
        assert_eq!(result.mask().contains(2), Some(false));
        assert_eq!(result.mask().contains(9), Some(true));
        drop(result);
        new.clear();
        assert_eq!(b.used(), 0);
        let old = SelectionCache::new(b.clone());
        let p = old.begin(key(0), 64).unwrap();
        drop(old);
        assert!(p.finish().is_none());
        assert_eq!(b.used(), 0);
    }
    #[test]
    fn lowering_and_restoring_budget_with_outstanding_readers_and_captures() {
        let budget = Budget::new(2 * cost());
        let cache = SelectionCache::new(budget.clone());
        let mut first = cache.begin(key(0), 64).unwrap();
        first.observe(7);
        let reader = first.finish().unwrap();
        let pending = cache.begin(key(1), 64).unwrap();
        cache.set_limit(0);
        assert!(cache.get(&key(0)).is_none());
        assert!(pending.finish().is_none());
        assert_eq!(reader.mask().contains(7), Some(true));
        assert_eq!(budget.used(), cost());
        drop(reader);
        assert_eq!(budget.used(), 0);
        assert!(cache.begin(key(0), 64).is_none());
        cache.set_limit(cost());
        assert!(cache.begin(key(1), 64).unwrap().finish().is_some());
    }
    #[test]
    fn spare_key_capacity_and_row_overflow_are_bounded() {
        let b = Budget::new(1024);
        let c = SelectionCache::new(b.clone());
        let mut k = key(0);
        k.predicate.reserve_exact(4096);
        assert!(c.begin(k, 64).is_none());
        assert!(c.begin(key(0), u64::MAX).is_none());
        assert_eq!(b.used(), 0);
    }
    #[test]
    fn concurrent_capture_admission_stays_bounded() {
        let b = Budget::new(cost() * 2);
        let c = SelectionCache::new(b.clone());
        std::thread::scope(|scope| {
            for i in 0..8 {
                let c = c.clone();
                let b = b.clone();
                scope.spawn(move || {
                    for _ in 0..100 {
                        if let Some(mut p) = c.begin(key(i), 64) {
                            p.observe(i as u64);
                            let pinned = p.finish();
                            assert!(b.used() <= b.limit());
                            std::thread::yield_now();
                            drop(pinned);
                        }
                    }
                });
            }
        });
        c.clear();
        assert_eq!(b.used(), 0);
    }
}
