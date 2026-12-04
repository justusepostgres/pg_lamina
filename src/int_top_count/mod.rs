//! Opt-in exact integer-key admission over one immutable catalog snapshot.
mod certificate_cache;
mod discover;
mod plan;
mod reuse;
pub use certificate_cache::Cache;
pub use discover::{prepare, Options, Prepared};
pub use reuse::prepare_optimized as prepare_cached;
use std::sync::Arc;
pub const CACHE_LIMIT: usize = 1024 * 1024;
thread_local! {static CACHE_BUDGET:Arc<certificate_cache::Budget>=certificate_cache::Budget::new(CACHE_LIMIT);}
pub fn new_cache() -> Arc<Cache> {
    CACHE_BUDGET.with(|b| Arc::new(Cache::new(b.clone())))
}

mod footer_bound;
pub use footer_bound::{candidate_table as footer_bound_table, from_minima};

pub(crate) use plan::{frequency_candidate, text_frequency_candidate, Candidate};
