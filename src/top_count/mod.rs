//! Exact bounded count/top-K over a snapshot-owned input provider.
//! Admission is structural; unsupported plans and uncertified results fall back.
mod candidates;
mod parallel;
pub(crate) mod parent;
pub(crate) mod plan;
use candidates::Candidates;
use datafusion::arrow::array::{Array, ArrayRef, LargeStringArray, StringArray, StringViewArray};
use datafusion::{
    execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation},
    logical_expr::LogicalPlan,
    prelude::SessionContext,
};
use futures::StreamExt;
use hashbrown::HashMap;
use serde_json::{json, Value};
use std::{hash::BuildHasher, sync::Arc, time::Instant};
type Error = Box<dyn std::error::Error + Send + Sync>;

pub struct Outcome {
    pub rows: Option<Value>,
    pub profile: Value,
}
#[derive(Clone, Copy)]
pub struct Options {
    pub capacity: usize,
    pub fingerprint_bits: u64,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            capacity: 1024,
            fingerprint_bits: 64,
        }
    }
}
fn fallback(reason: &str) -> Outcome {
    Outcome {
        rows: None,
        profile: json!({"used": false, "reason":reason}),
    }
}
/// Both passes retain the supplied provider. The caller must own a stable input
/// snapshot; equal row counts alone cannot establish immutability.
pub async fn execute(
    ctx: &SessionContext,
    input: &LogicalPlan,
    options: Options,
) -> Result<Outcome, Error> {
    let Some(plan) = plan::candidate(input) else {
        return Ok(fallback("unsupported logical plan"));
    };
    let mut outcome = parallel::execute(ctx, &plan, options).await?;
    outcome.profile["logical_plan_admission"] = json!(true);
    Ok(outcome)
}
enum Strings<'a> {
    View(&'a StringViewArray),
    Small(&'a StringArray),
    Large(&'a LargeStringArray),
}
impl<'a> Strings<'a> {
    fn new(array: &'a ArrayRef) -> Result<Self, Error> {
        if let Some(a) = array.as_any().downcast_ref::<StringViewArray>() {
            return Ok(Self::View(a));
        }
        if let Some(a) = array.as_any().downcast_ref::<StringArray>() {
            return Ok(Self::Small(a));
        }
        if let Some(a) = array.as_any().downcast_ref::<LargeStringArray>() {
            return Ok(Self::Large(a));
        }
        Err("URL admission requires an Arrow string array".into())
    }
    fn get(&self, i: usize) -> Option<&'a str> {
        match self {
            Self::View(a) => (!a.is_null(i)).then(|| a.value(i)),
            Self::Small(a) => (!a.is_null(i)).then(|| a.value(i)),
            Self::Large(a) => (!a.is_null(i)).then(|| a.value(i)),
        }
    }
}

struct Exact {
    values: HashMap<String, u64, ahash::RandomState>,
    reservation: MemoryReservation,
    nulls: u64,
    peak: usize,
}
impl Exact {
    fn new(pool: &Arc<dyn MemoryPool>) -> Self {
        Self {
            values: HashMap::with_hasher(ahash::RandomState::with_seeds(11, 12, 13, 14)),
            reservation: MemoryConsumer::new("URL exact candidates").register(pool),
            nulls: 0,
            peak: 0,
        }
    }
    fn grow(&mut self, bytes: usize) -> bool {
        if self.reservation.try_grow(bytes).is_err() {
            return false;
        }
        self.peak = self.peak.max(self.reservation.size());
        true
    }
    fn add(&mut self, key: Option<&str>) -> Result<bool, Error> {
        self.add_count(key, 1)
    }
    fn add_count(&mut self, key: Option<&str>, increment: u64) -> Result<bool, Error> {
        let Some(key) = key else {
            self.nulls = self
                .nulls
                .checked_add(increment)
                .ok_or("null count overflow")?;
            return Ok(true);
        };
        if let Some(count) = self.values.get_mut(key) {
            *count = count.checked_add(increment).ok_or("count overflow")?;
            return Ok(true);
        }
        if self.values.len() == self.values.capacity() {
            let old = self.values.allocation_size();
            let Some(bound) = old.checked_mul(2).and_then(|n| n.checked_add(4096)) else {
                return Ok(false);
            };
            if !self.grow(bound) {
                return Ok(false);
            }
            if self.values.try_reserve(1).is_err() {
                self.reservation.shrink(bound);
                return Ok(false);
            }
            let actual = self.values.allocation_size();
            assert!(actual <= bound, "hash table exceeded reserved growth bound");
            self.reservation.shrink(old + bound - actual);
        }
        let Some(bytes) = key.len().checked_add(32) else {
            return Ok(false);
        };
        if !self.grow(bytes) {
            return Ok(false);
        }
        let mut owned = String::new();
        if owned.try_reserve_exact(key.len()).is_err() {
            self.reservation.shrink(bytes);
            return Ok(false);
        }
        assert!(
            owned.capacity() <= bytes,
            "string exceeded reserved capacity"
        );
        owned.push_str(key);
        self.values.insert(owned, increment);
        Ok(true)
    }
}
