//! Connect file-stream completion to snapshot-owned, precharged cache entries.
//! A planner retains its lease until every child has been created. Each stream
//! finishes only on successful EOF; cancellation/error drops its unfinished lease.
use super::cache::Pending;
use std::sync::{Arc, Mutex};

struct State {
    children: usize,
    capture: Option<Pending>,
}

pub struct Lease {
    state: Arc<Mutex<State>>,
    finished: bool,
}

impl Lease {
    pub fn new(capture: Pending) -> Self {
        Self {
            state: Arc::new(Mutex::new(State {
                children: 1,
                capture: Some(capture),
            })),
            finished: false,
        }
    }

    pub fn fork(&self) -> Option<Self> {
        let mut state = self.state.lock().ok()?;
        let Some(children) = state.children.checked_add(1) else {
            state.capture = None;
            return None;
        };
        state.children = children;
        Some(Self {
            state: self.state.clone(),
            finished: false,
        })
    }

    /// One lock per batch. Failed capture never changes the ordinary rows.
    pub fn observe(&self, positions: impl IntoIterator<Item = i64>) {
        if let Ok(mut state) = self.state.lock() {
            if let Some(capture) = state.capture.as_mut() {
                for position in positions {
                    if position < 0 || !capture.observe(position as u64) {
                        state.capture = None;
                        break;
                    }
                }
            }
        }
    }

    pub fn fail(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.capture = None;
        }
    }

    pub fn finish(mut self) {
        self.finished = true;
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        if !self.finished {
            state.capture = None;
        }
        state.children -= 1;
        if state.children == 0 {
            if let Some(capture) = state.capture.take() {
                // Pending owns a Weak reference: an obsolete/dropped snapshot
                // can never publish into a replacement cache owner.
                let _ = capture.finish();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::cache::{Budget, Key, SelectionCache};
    use super::*;
    fn key() -> Key {
        Key {
            file_identity: "immutable-file".into(),
            predicate: vec![1, 2, 3],
        }
    }
    #[test]
    fn every_planner_and_stream_must_finish_before_publication() {
        let budget = Budget::new(8192);
        let cache = SelectionCache::new(budget.clone());
        let planner = Lease::new(cache.begin(key(), 130).unwrap());
        let a = planner.fork().unwrap();
        let deferred = planner.fork().unwrap();
        planner.finish();
        a.observe([0, 64, 129]);
        a.finish();
        assert!(cache.get(&key()).is_none());
        let b = deferred.fork().unwrap();
        deferred.finish();
        b.observe([1, 64]);
        assert!(cache.get(&key()).is_none());
        b.finish();
        let entry = cache.get(&key()).unwrap();
        assert_eq!(entry.mask().selected(), 4);
        cache.clear();
        assert!(budget.used() > 0);
        drop(entry);
        assert_eq!(budget.used(), 0);
    }
    #[test]
    fn cancellation_error_and_invalid_positions_release_without_publication() {
        for failure in 0..4 {
            let budget = Budget::new(8192);
            let cache = SelectionCache::new(budget.clone());
            let planner = Lease::new(cache.begin(key(), 10).unwrap());
            let a = planner.fork().unwrap();
            let b = planner.fork().unwrap();
            a.observe([1, 2]);
            a.finish();
            match failure {
                0 => drop(b),
                1 => {
                    b.fail();
                    b.finish();
                }
                2 => {
                    b.observe([-1]);
                    b.finish();
                }
                _ => {
                    b.observe([10]);
                    b.finish();
                }
            }
            planner.finish();
            assert!(cache.get(&key()).is_none());
            assert_eq!(budget.used(), 0);
        }
    }
    #[test]
    fn obsolete_capture_cannot_publish_to_replacement_snapshot() {
        let budget = Budget::new(8192);
        let old = SelectionCache::new(budget.clone());
        let replacement = SelectionCache::new(budget.clone());
        let pending = Lease::new(old.begin(key(), 64).unwrap());
        pending.observe([3]);
        drop(old);
        pending.finish();
        assert!(replacement.get(&key()).is_none());
        assert_eq!(budget.used(), 0);
        let fresh = Lease::new(replacement.begin(key(), 64).unwrap());
        fresh.observe([8]);
        fresh.finish();
        assert_eq!(
            replacement.get(&key()).unwrap().mask().contains(3),
            Some(false)
        );
        assert_eq!(
            replacement.get(&key()).unwrap().mask().contains(8),
            Some(true)
        );
    }
    #[test]
    fn concurrent_children_union_positions_and_hold_one_charge() {
        let budget = Budget::new(8192);
        let cache = SelectionCache::new(budget.clone());
        let planner = Lease::new(cache.begin(key(), 4096).unwrap());
        let charge = budget.used();
        std::thread::scope(|scope| {
            for part in 0..4 {
                let child = planner.fork().unwrap();
                scope.spawn(move || {
                    child.observe((part..4096).step_by(4));
                    child.finish();
                });
            }
        });
        assert_eq!(budget.used(), charge);
        assert!(cache.get(&key()).is_none());
        planner.finish();
        assert_eq!(cache.get(&key()).unwrap().mask().selected(), 4096);
        cache.clear();
        assert_eq!(budget.used(), 0);
    }
}
