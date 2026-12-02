//! Return unused glibc arena pages after query workers and their allocations drop.
//! This does not free live objects or change the query memory-pool budget.
use std::time::Instant;

#[cfg(all(target_os = "linux", target_env = "gnu"))]
mod resident {
    use std::cell::Cell;

    // Amortize arena scans after small queries while limiting additional
    // anonymous residency relative to the last reclamation. Not an RSS cap:
    // live allocations and fragmentation can prevent malloc_trim releasing pages.
    const GROWTH_BYTES: u64 = 64 * 1024 * 1024;
    thread_local! {
        static AFTER_RECLAIM: Cell<Option<u64>> = const { Cell::new(None) };
    }

    fn parse_anon(status: &str) -> Option<u64> {
        let mut fields = status
            .lines()
            .find_map(|line| line.strip_prefix("RssAnon:").map(str::split_whitespace))?;
        let kib: u64 = fields.next()?.parse().ok()?;
        (fields.next()? == "kB" && fields.next().is_none())
            .then(|| kib.checked_mul(1024))
            .flatten()
    }

    fn anonymous_bytes() -> Option<u64> {
        parse_anon(&std::fs::read_to_string("/proc/self/status").ok()?)
    }

    pub fn reclaim() {
        let current = anonymous_bytes();
        let previous = AFTER_RECLAIM.try_with(Cell::get).ok().flatten();
        if let (Some(current), Some(previous)) = (current, previous) {
            if current.saturating_sub(previous) < GROWTH_BYTES {
                // If other code released pages, lower the reference as well.
                if current < previous {
                    let _ = AFTER_RECLAIM.try_with(|slot| slot.set(Some(current)));
                }
                return;
            }
        }
        // First query or unavailable procfs/TLS: use unconditional reclamation.
        // SAFETY: glibc accepts any padding value and synchronizes its arenas.
        // No pointers cross this boundary; only already-free pages are released.
        unsafe { super::malloc_trim(0) };
        let _ = AFTER_RECLAIM.try_with(|slot| slot.set(anonymous_bytes()));
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn proc_status_requires_anonymous_kib_not_total_rss() {
            assert_eq!(
                parse_anon("VmRSS:\t 9000 kB\nRssAnon:\t 42 kB\n"),
                Some(43008)
            );
            assert_eq!(parse_anon("VmRSS:\t 9000 kB\n"), None);
            assert_eq!(parse_anon("RssAnon: 42 MB"), None);
            assert_eq!(parse_anon("RssAnon: 18446744073709551615 kB"), None);
        }

        #[test]
        fn live_proc_status_is_available_and_reclamation_can_repeat() {
            assert!(anonymous_bytes().is_some());
            reclaim();
            assert!(AFTER_RECLAIM.with(Cell::get).is_some());
            reclaim();
        }
    }
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
unsafe extern "C" {
    fn malloc_trim(pad: usize) -> std::ffi::c_int;
}

pub struct ReclaimOnDrop {
    enabled: bool,
}

impl ReclaimOnDrop {
    pub fn new(enabled: bool) -> Self {
        Self {
            enabled: enabled && cfg!(all(target_os = "linux", target_env = "gnu")),
        }
    }

    pub fn finish(&mut self) -> f64 {
        if !std::mem::take(&mut self.enabled) {
            return 0.0;
        }
        let started = Instant::now();
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        resident::reclaim();
        started.elapsed().as_secs_f64() * 1000.0
    }
}

impl Drop for ReclaimOnDrop {
    fn drop(&mut self) {
        // Also run on error/unwind, after the inner query's runtime is dropped.
        self.finish();
    }
}
