//! Persistent global worker thread pool for `exec_v2`.
//!
//! Avoids spawning & joining 16 OS threads (`std::thread::scope`) twice per query
//! (32 `pthread_create`/`pthread_join` calls per query) and keeps per-thread allocator
//! caches (`glibc` tcache / `jemalloc`) warm across queries in the background worker.

use std::sync::OnceLock;

use rayon::ThreadPool;

fn global_pool() -> &'static ThreadPool {
    static POOL: OnceLock<ThreadPool> = OnceLock::new();
    POOL.get_or_init(|| {
        let threads = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4)
            .min(crate::MAX_QUERY_WORKERS);
        rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .thread_name(|i| format!("lamina-w{i}"))
            .build()
            .expect("build lamina worker pool")
    })
}

/// Pre-initialize the persistent worker pool (called once at bgworker startup).
pub(crate) fn warm_up() {
    let _ = global_pool();
}

/// Run `n` parallel tasks `f(tid)` on the persistent worker pool and collect their results.
pub(crate) fn run_parallel<T: Send>(n: usize, f: impl Fn(usize) -> T + Sync) -> Vec<T> {
    if n <= 1 {
        return if n == 0 { Vec::new() } else { vec![f(0)] };
    }
    let pool = global_pool();
    pool.install(|| {
        use rayon::prelude::*;
        (0..n).into_par_iter().map(|tid| f(tid)).collect()
    })
}
