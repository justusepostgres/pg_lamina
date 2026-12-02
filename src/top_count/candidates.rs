//! Candidate fingerprints only: final results still require exact counting of
//! original keys and a strict frequency certificate over the same input.
use std::{
    collections::HashMap,
    hash::{BuildHasher, RandomState},
};

pub const MAX_CAPACITY: usize = 65_536;

struct Counter {
    remaining: u64,
    initial: bool,
}

pub struct Candidates<S = RandomState> {
    counts: HashMap<u64, Counter, S>,
    capacity: usize,
    rows: u64,
    decrements: u64,
}

impl Candidates {
    pub fn new(capacity: usize) -> Result<Self, &'static str> {
        Self::with_hasher(capacity, RandomState::new())
    }
}

impl<S: BuildHasher> Candidates<S> {
    /// The caller must reserve memory before construction. No growth is needed
    /// while observing input: the logical capacity never exceeds this bound.
    pub fn allocation_bound(capacity: usize) -> Option<usize> {
        (1..=MAX_CAPACITY)
            .contains(&capacity)
            .then(|| capacity * 64 + 4096)
    }

    pub fn with_hasher(capacity: usize, hasher: S) -> Result<Self, &'static str> {
        Self::allocation_bound(capacity).ok_or("invalid candidate capacity")?;
        let mut counts = HashMap::with_hasher(hasher);
        counts
            .try_reserve(capacity)
            .map_err(|_| "candidate allocation failed")?;
        Ok(Self {
            counts,
            capacity,
            rows: 0,
            decrements: 0,
        })
    }

    /// Returns whether the observed fingerprint remains an initial, never-evicted counter.
    pub fn observe(&mut self, fingerprint: u64) -> Result<bool, &'static str> {
        let rows = self.rows.checked_add(1).ok_or("input row count overflow")?;
        let initial = if let Some(count) = self.counts.get_mut(&fingerprint) {
            count.remaining = count
                .remaining
                .checked_add(1)
                .ok_or("candidate count overflow")?;
            count.initial
        } else if self.counts.len() < self.capacity {
            let initial = self.decrements == 0;
            self.counts.insert(
                fingerprint,
                Counter {
                    remaining: 1,
                    initial,
                },
            );
            initial
        } else {
            let decrements = self
                .decrements
                .checked_add(1)
                .ok_or("exclusion bound overflow")?;
            self.counts.retain(|_, count| {
                count.remaining -= 1;
                count.remaining > 0
            });
            self.decrements = decrements;
            false
        };
        self.rows = rows;
        Ok(initial)
    }

    /// Every tracked fingerprint's full frequency is at most remaining + D.
    /// If initial is true, it was admitted before any decrement and has never
    /// been evicted, so its full fingerprint frequency equals remaining + D.
    /// Original-key equality still needs separate collision verification.
    pub fn estimates(&self) -> impl Iterator<Item = (u64, u64, bool)> + '_ {
        self.counts
            .iter()
            .map(|(key, count)| (*key, count.remaining, count.initial))
    }

    pub fn contains(&self, fingerprint: u64) -> bool {
        self.counts.contains_key(&fingerprint)
    }

    pub fn len(&self) -> usize {
        self.counts.len()
    }
    pub fn rows(&self) -> u64 {
        self.rows
    }
    pub fn exclusion_bound(&self) -> u64 {
        self.decrements
    }

    /// Every omitted fingerprint has true frequency <= this bound. A collision
    /// can admit extra keys, but cannot exclude a more frequent original key.
    /// The caller must count ORIGINAL keys exactly, choose the requested Kth
    /// group using the complete ordering, and fall back on ties at this bound.
    pub fn certifies_kth_count(&self, kth_exact_count: u64) -> bool {
        kth_exact_count > self.decrements
    }
}
