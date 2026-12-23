//! Shared memory budget and execution telemetry for `exec_v2::generic`.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use arrow::record_batch::RecordBatch;

use super::expr::R;
use crate::exec_v2::{ExecPath, ExecStats};

/// Thread-safe, query-wide memory reservation tracker shared across all Rayon workers,
/// CTEs, subqueries, and join pipelines in a single `exec_v2::generic` invocation.
pub(crate) struct MemoryBudget {
    limit_bytes: usize,
    current_bytes: AtomicUsize,
    peak_bytes: AtomicUsize,
    cancelled: AtomicBool,
}

impl MemoryBudget {
    pub(crate) fn new(limit_bytes: Option<usize>) -> Self {
        Self {
            limit_bytes: limit_bytes.unwrap_or(usize::MAX),
            current_bytes: AtomicUsize::new(0),
            peak_bytes: AtomicUsize::new(0),
            cancelled: AtomicBool::new(false),
        }
    }

    #[inline]
    pub(crate) fn limit_bytes(&self) -> usize {
        self.limit_bytes
    }

    #[inline]
    pub(crate) fn is_unlimited(&self) -> bool {
        self.limit_bytes == usize::MAX
    }

    #[inline]
    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn current_bytes(&self) -> usize {
        self.current_bytes.load(Ordering::Relaxed)
    }

    #[inline]
    pub(crate) fn peak_bytes(&self) -> usize {
        self.peak_bytes.load(Ordering::Acquire)
    }

    pub(crate) fn budget_exceeded_error(&self, requested: usize, used: usize) -> String {
        if self.is_unlimited() {
            "generic query memory budget exceeded".to_string()
        } else {
            let mb = self.limit_bytes / (1024 * 1024);
            format!(
                "generic query memory budget exceeded: requested {requested} bytes with {used} bytes in use (limit {} bytes / {} MiB; increase lamina.generic_max_memory_mb)",
                self.limit_bytes, mb
            )
        }
    }

    #[inline]
    pub(crate) fn check_not_cancelled(&self) -> R<()> {
        if self.cancelled.load(Ordering::Acquire) {
            return Err(self.budget_exceeded_error(0, self.current_bytes()));
        }
        Ok(())
    }

    pub(crate) fn try_reserve(&self, bytes: usize) -> R<()> {
        if self.cancelled.load(Ordering::Acquire) {
            return Err(self.budget_exceeded_error(bytes, self.current_bytes()));
        }
        if bytes == 0 {
            return Ok(());
        }
        let prev = self.current_bytes.fetch_add(bytes, Ordering::AcqRel);
        let next = prev.saturating_add(bytes);
        if next > self.limit_bytes {
            let _ = self
                .current_bytes
                .try_update(Ordering::AcqRel, Ordering::Relaxed, |cur| {
                    Some(cur.saturating_sub(bytes))
                });
            self.cancelled.store(true, Ordering::Release);
            return Err(self.budget_exceeded_error(bytes, prev));
        }
        self.peak_bytes.fetch_max(next, Ordering::AcqRel);
        Ok(())
    }

    pub(crate) fn release(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let _ = self
            .current_bytes
            .try_update(Ordering::AcqRel, Ordering::Relaxed, |cur| {
                Some(cur.saturating_sub(bytes))
            });
    }
}

/// RAII reservation guard that automatically releases reserved bytes on drop.
pub(crate) struct MemGuard<'a> {
    budget: &'a MemoryBudget,
    bytes: usize,
}

impl<'a> MemGuard<'a> {
    pub(crate) fn empty(budget: &'a MemoryBudget) -> Self {
        Self { budget, bytes: 0 }
    }

    pub(crate) fn new(budget: &'a MemoryBudget, bytes: usize) -> R<Self> {
        budget.try_reserve(bytes)?;
        Ok(Self { budget, bytes })
    }

    pub(crate) fn from_batch(budget: &'a MemoryBudget, batch: &RecordBatch) -> R<Self> {
        Self::new(budget, batch_mem_bytes(batch))
    }

    pub(crate) fn resize(&mut self, new_bytes: usize) -> R<()> {
        if new_bytes == self.bytes {
            return self.budget.check_not_cancelled();
        }
        if new_bytes > self.bytes {
            let delta = new_bytes - self.bytes;
            self.budget.try_reserve(delta)?;
            self.bytes = new_bytes;
        } else {
            let delta = self.bytes - new_bytes;
            self.budget.release(delta);
            self.bytes = new_bytes;
        }
        Ok(())
    }

    pub(crate) fn add(&mut self, extra: usize) -> R<()> {
        self.resize(self.bytes.saturating_add(extra))
    }

    pub(crate) fn release_now(&mut self) {
        if self.bytes > 0 {
            self.budget.release(self.bytes);
            self.bytes = 0;
        }
    }
}

impl Drop for MemGuard<'_> {
    fn drop(&mut self) {
        self.release_now();
    }
}

#[inline]
pub(crate) fn batch_mem_bytes(batch: &RecordBatch) -> usize {
    batch.get_array_memory_size()
}

/// Shared scan/pruning telemetry accumulated across all table scans in `exec_v2::generic`.
#[derive(Default)]
pub(crate) struct GenericTelemetry {
    parts_total: AtomicUsize,
    parts_pruned: AtomicUsize,
    granules_total: AtomicUsize,
    granules_scanned: AtomicUsize,
    rows_scanned: AtomicU64,
}

impl GenericTelemetry {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn record_scan(
        &self,
        parts_total: usize,
        parts_pruned: usize,
        granules_total: usize,
        granules_scanned: usize,
        rows_scanned: u64,
    ) {
        let parts_pruned = parts_pruned.min(parts_total);
        let granules_scanned = granules_scanned.min(granules_total);
        self.parts_total.fetch_add(parts_total, Ordering::Relaxed);
        self.parts_pruned.fetch_add(parts_pruned, Ordering::Relaxed);
        self.granules_total
            .fetch_add(granules_total, Ordering::Relaxed);
        self.granules_scanned
            .fetch_add(granules_scanned, Ordering::Relaxed);
        self.rows_scanned.fetch_add(rows_scanned, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self, peak_memory_bytes: usize) -> ExecStats {
        let parts_total = self.parts_total.load(Ordering::Relaxed);
        let parts_pruned = self.parts_pruned.load(Ordering::Relaxed).min(parts_total);
        let granules_total = self.granules_total.load(Ordering::Relaxed);
        let granules_scanned = self
            .granules_scanned
            .load(Ordering::Relaxed)
            .min(granules_total);
        let granules_pruned = granules_total.saturating_sub(granules_scanned);
        let rows_scanned = self.rows_scanned.load(Ordering::Relaxed);
        ExecStats {
            execution_path: ExecPath::Generic,
            mode: "generic",
            parts_total,
            parts_pruned,
            granules_total,
            granules_scanned,
            granules_pruned,
            rows_scanned,
            peak_memory_bytes,
            projection_used: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[test]
    fn budget_reserve_release_peak_and_drop() {
        let b = MemoryBudget::new(Some(1024));
        {
            let g1 = MemGuard::new(&b, 400).unwrap();
            assert_eq!(b.current_bytes(), 400);
            assert_eq!(b.peak_bytes(), 400);
            let mut g2 = MemGuard::new(&b, 500).unwrap();
            assert_eq!(b.current_bytes(), 900);
            assert_eq!(b.peak_bytes(), 900);
            g2.resize(300).unwrap();
            assert_eq!(b.current_bytes(), 700);
            assert_eq!(b.peak_bytes(), 900);
            drop(g1);
            assert_eq!(b.current_bytes(), 300);
        }
        assert_eq!(b.current_bytes(), 0);
        assert_eq!(b.peak_bytes(), 900);
    }

    #[test]
    fn budget_exceedance_sets_cancelled_and_preserves_current() {
        let b = MemoryBudget::new(Some(1000));
        let g1 = MemGuard::new(&b, 600).unwrap();
        let err = MemGuard::new(&b, 500).err().expect("must exceed budget");
        assert!(err.contains("memory"));
        assert!(err.contains("budget"));
        assert!(err.contains("exceeded"));
        assert!(err.contains("limit"));
        assert!(b.is_cancelled());
        assert_eq!(b.current_bytes(), 600);
        // Subsequent reservations fail immediately while cancelled.
        assert!(b.try_reserve(10).is_err());
        drop(g1);
        assert_eq!(b.current_bytes(), 0);
    }

    #[test]
    fn budget_concurrent_threads_consistent() {
        let b = Arc::new(MemoryBudget::new(Some(10_000)));
        let mut handles = Vec::new();
        for _ in 0..8 {
            let b_cl = Arc::clone(&b);
            handles.push(std::thread::spawn(move || {
                for _ in 0..100 {
                    let g = MemGuard::new(&b_cl, 100).unwrap();
                    std::thread::yield_now();
                    drop(g);
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(b.current_bytes(), 0);
        assert!(b.peak_bytes() <= 10_000);
    }

    #[test]
    fn telemetry_snapshot_enforces_invariants() {
        let t = GenericTelemetry::new();
        t.record_scan(3, 1, 10, 4, 25_000);
        t.record_scan(2, 2, 6, 0, 0);
        let st = t.snapshot(4096);
        assert_eq!(st.execution_path, ExecPath::Generic);
        assert_eq!(st.mode, "generic");
        assert_eq!(st.parts_total, 5);
        assert_eq!(st.parts_pruned, 3);
        assert_eq!(st.parts_scanned(), 2);
        assert_eq!(st.granules_total, 16);
        assert_eq!(st.granules_scanned, 4);
        assert_eq!(st.granules_pruned, 12);
        assert_eq!(st.rows_scanned, 25_000);
        assert_eq!(st.peak_memory_bytes, 4096);
    }
}
