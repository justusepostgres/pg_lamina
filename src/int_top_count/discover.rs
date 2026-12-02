//! Exact discovery against a bound immutable snapshot plan.
use super::plan;
use datafusion::{
    arrow::array::{Array, Int64Array},
    common::{DataFusionError, Result},
    execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation},
    logical_expr::{Expr, LogicalPlan},
    prelude::SessionContext,
};
use futures::StreamExt;
use hashbrown::HashSet;
use std::{collections::BinaryHeap, sync::Arc};

type PhysicalPlan = Arc<dyn datafusion::physical_plan::ExecutionPlan>;
/// Returns an input with at least the requested number of exact filter matches.
pub type SelectedInput<'a> =
    &'a (dyn Fn(PhysicalPlan, usize) -> Result<Option<PhysicalPlan>> + Sync);
pub struct Options<'a> {
    pub selected_input: Option<SelectedInput<'a>>,
    pub max_duplicates: usize,
    pub early_abandon: bool,
    /// Zero permits diagnostic runs without statistics. Production defaults to
    /// large, known inputs: the earlier one-million-row experiment regressed.
    pub min_input_rows: usize,
}
impl Default for Options<'_> {
    fn default() -> Self {
        Self {
            selected_input: None,
            max_duplicates: 65536,
            early_abandon: true,
            min_input_rows: 8_000_000,
        }
    }
}

/// Keep this owner alive until execution of `plan` completes. The reservation
/// covers generated key literals and discovery buffers, not total process RSS.
pub struct Certificate {
    pub keys: Vec<i64>,
    pub has_null: bool,
}

pub struct Prepared {
    pub certificate: Option<Certificate>,
    pub plan: LogicalPlan,
    pub used: bool,
    pub reason: &'static str,
    _reservation: Option<MemoryReservation>,
}
fn fallback(original: &LogicalPlan, reason: &'static str) -> Prepared {
    Prepared {
        certificate: None,
        plan: original.clone(),
        used: false,
        reason,
        _reservation: None,
    }
}
struct ReservedSet {
    values: HashSet<i64, ahash::RandomState>,
    reservation: MemoryReservation,
    pool: Arc<dyn MemoryPool>,
    peak_pool: usize,
}

impl ReservedSet {
    fn new(name: &str, pool: Arc<dyn MemoryPool>) -> Self {
        Self {
            values: HashSet::with_hasher(ahash::RandomState::with_seeds(1, 2, 3, 4)),
            reservation: MemoryConsumer::new(name).register(&pool),
            pool,
            peak_pool: 0,
        }
    }

    /// None means allocation cannot be reserved; caller falls back to original SQL.
    fn insert(&mut self, value: i64) -> Option<bool> {
        if self.values.len() == self.values.capacity() {
            if self.values.contains(&value) {
                return Some(false);
            }
            // One-element growth doubles hashbrown's bucket allocation. Keep
            // the old allocation reserved throughout rehashing as well.
            let bound = self
                .values
                .allocation_size()
                .checked_mul(2)?
                .checked_add(4096)?;
            self.reservation.try_grow(bound).ok()?;
            self.peak_pool = self.peak_pool.max(self.pool.reserved());
            if self.values.try_reserve(1).is_err() {
                self.reservation.shrink(bound);
                return None;
            }
            let actual = self.values.allocation_size();
            assert!(
                actual <= bound,
                "hashbrown allocation exceeded its reserved growth bound"
            );
            self.reservation.shrink(self.reservation.size() - actual);
        }
        Some(self.values.insert(value))
    }
}

pub async fn prepare(
    ctx: &SessionContext,
    original: &LogicalPlan,
    options: &Options<'_>,
) -> Result<Prepared> {
    match prepare_inner(ctx, original, options).await {
        Err(e) if matches!(e.find_root(), DataFusionError::ResourcesExhausted(_)) => {
            Ok(fallback(original, "prepass memory exhausted"))
        }
        result => result,
    }
}

async fn prepare_inner(
    ctx: &SessionContext,
    original: &LogicalPlan,
    options: &Options<'_>,
) -> Result<Prepared> {
    let Some(candidate) = plan::candidate(original) else {
        return Ok(fallback(original, "unsupported plan"));
    };
    if options.max_duplicates > 65536 {
        return Ok(fallback(original, "candidate cap exceeds supported bound"));
    }
    let pool = ctx.runtime_env().memory_pool.clone();
    // Independent growth keeps a rehash from duplicating the entire seen set.
    let mut seen: [ReservedSet; 16] =
        std::array::from_fn(|_| ReservedSet::new("integer prepass seen", pool.clone()));
    let shard_hash = ahash::RandomState::with_seeds(5, 6, 7, 8);
    let mut duplicates = ReservedSet::new("integer prepass duplicates", pool.clone());
    let mut physical = ctx
        .execute_logical_plan(candidate.key_input()?)
        .await?
        .create_physical_plan()
        .await?;
    let mut reused_selection = false;
    if options.min_input_rows > 0 {
        use datafusion::{
            common::stats::Precision,
            physical_plan::statistics::{StatisticsArgs, StatisticsContext},
        };
        let stats = StatisticsContext::new().compute(physical.as_ref(), &StatisticsArgs::new())?;
        match stats.num_rows {
            Precision::Exact(n) if n >= options.min_input_rows => {}
            Precision::Exact(_) => {
                return Ok(fallback(original, "input too small or cardinality unknown"))
            }
            _ => {
                let Some(select) = options.selected_input else {
                    return Ok(fallback(original, "input too small or cardinality unknown"));
                };
                let Some(selected) = select(physical.clone(), options.min_input_rows)? else {
                    return Ok(fallback(original, "input too small or cardinality unknown"));
                };
                reused_selection = !Arc::ptr_eq(&selected, &physical);
                physical = selected;
            }
        }
    }
    let mut stream = datafusion::physical_plan::execute_stream(physical, ctx.task_ctx())?;
    let (mut rows, mut nulls, mut repeats) = (0usize, 0usize, 0usize);
    while let Some(batch) = stream.next().await {
        let batch = match batch {
            Ok(b) => b,
            Err(e) => return Err(e),
        };
        let Some(values) = batch.column(0).as_any().downcast_ref::<Int64Array>() else {
            return Ok(fallback(original, "unexpected key type"));
        };
        for i in 0..values.len() {
            rows += 1;
            if values.is_null(i) {
                nulls += 1;
                continue;
            }
            let key = values.value(i);
            let shard = shard_hash.hash_one(key) as usize % seen.len();
            match seen[shard].insert(key) {
                None => return Ok(fallback(original, "seen reservation failed")),
                Some(true) => {}
                Some(false) => {
                    repeats += 1;
                    if duplicates.insert(key).is_none() {
                        return Ok(fallback(original, "duplicate reservation failed"));
                    }
                    if duplicates.values.len() > options.max_duplicates {
                        return Ok(fallback(original, "duplicate cap exceeded"));
                    }
                }
            }
        }
        if options.early_abandon
            && rows >= 65536
            && nulls + repeats + duplicates.values.len() > rows / 4
        {
            return Ok(fallback(original, "duplicate-heavy input"));
        }
    }
    drop(stream);
    // Reserve before heap, key vector, or literal allocation. The generous
    // multiplier includes transient clones while rewriting the logical plan.
    let count = duplicates.values.len() + candidate.limit;
    let bytes = count
        .checked_mul(std::mem::size_of::<Expr>() * 4 + 128)
        .and_then(|n| n.checked_add(8192));
    let Some(bytes) = bytes else {
        return Ok(fallback(original, "predicate size overflow"));
    };
    let reservation = MemoryConsumer::new("integer prepass admission").register(&pool);
    if reservation.try_grow(bytes).is_err() {
        return Ok(fallback(original, "predicate reservation failed"));
    }
    let mut singles = BinaryHeap::with_capacity(candidate.limit);
    for &key in seen.iter().flat_map(|shard| shard.values.iter()) {
        if duplicates.values.contains(&key) {
            continue;
        }
        if singles.len() < candidate.limit {
            singles.push(key);
        } else if key < *singles.peek().unwrap() {
            *singles.peek_mut().unwrap() = key;
        }
    }
    drop(seen);
    let mut keys = Vec::with_capacity(duplicates.values.len() + singles.len());
    keys.extend(duplicates.values.iter().copied());
    keys.extend(singles);
    drop(duplicates);
    let filtered = candidate.retain(&keys, nulls != 0)?;
    Ok(Prepared {
        certificate: Some(Certificate {
            keys,
            has_null: nulls != 0,
        }),
        plan: filtered,
        used: true,
        reason: if reused_selection {
            "exact key admission from cached row selections"
        } else {
            "exact key admission"
        },
        _reservation: Some(reservation),
    })
}

/// Caller must obtain these keys from a cache keyed by the same query/settings
/// and scoped to the same immutable catalog generation. No discovery is done.
pub fn replay(
    ctx: &SessionContext,
    original: &LogicalPlan,
    keys: &[i64],
    has_null: bool,
) -> Result<Prepared> {
    let Some(candidate) = plan::candidate(original) else {
        return Ok(fallback(original, "unsupported cached plan"));
    };
    if keys.len() > 65536 + 1024 {
        return Ok(fallback(original, "cached key cap exceeded"));
    }
    let bytes = keys
        .len()
        .checked_mul(std::mem::size_of::<Expr>() * 4 + 128)
        .and_then(|n| n.checked_add(8192));
    let Some(bytes) = bytes else {
        return Ok(fallback(original, "predicate size overflow"));
    };
    let reservation =
        MemoryConsumer::new("integer cached admission").register(&ctx.runtime_env().memory_pool);
    if reservation.try_grow(bytes).is_err() {
        return Ok(fallback(original, "cached predicate reservation failed"));
    }
    let filtered = candidate.retain(keys, has_null)?;
    Ok(Prepared {
        certificate: None,
        plan: filtered,
        used: true,
        reason: "exact cached key admission",
        _reservation: Some(reservation),
    })
}
