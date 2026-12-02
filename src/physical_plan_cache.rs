//! Bounded serialized physical plans per backend catalog generation.
//! No execution node, runtime, predicate, provider or PostgreSQL pointer survives.
mod statistics;
use datafusion::{physical_plan::ExecutionPlan, prelude::SessionContext};
use statistics::Sidecar;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

pub const LIMIT: usize = 64 * 1024 * 1024;
struct Entry {
    key: Box<str>,
    bytes: Box<[u8]>,
    statistics: Sidecar,
    accounted: usize,
}
#[derive(Default)]
struct Plans {
    entries: VecDeque<Entry>,
    capacity: usize,
}

#[derive(Default)]
pub struct PhysicalPlanCache(Mutex<Plans>);

impl PhysicalPlanCache {
    pub fn configure(&self, capacity: usize) {
        let mut plans = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if plans.capacity != capacity {
            plans.entries.clear();
            plans.capacity = capacity;
        }
    }

    pub fn clear(&self) {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .clear();
    }

    pub fn retained_bytes(&self) -> usize {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .iter()
            .map(|e| e.accounted)
            .sum()
    }

    pub fn get(&self, key: &str, ctx: &SessionContext) -> Option<Arc<dyn ExecutionPlan>> {
        let mut plans = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let index = plans
            .entries
            .iter()
            .position(|entry| entry.key.as_ref() == key)?;
        let entry = plans.entries.remove(index)?;
        plans.entries.push_back(entry);
        let entry = plans.entries.back()?;
        let codec = datafusion_proto::physical_plan::DefaultPhysicalExtensionCodec {};
        let converter = datafusion_proto::physical_plan::DeduplicatingProtoConverter {};
        // Decode creates fresh operators and dynamic filters, resolving stores
        // through this statement's TaskContext, never the prior worker runtime.
        let plan = datafusion_proto::bytes::physical_plan_from_bytes_with_proto_converter(
            &entry.bytes,
            &ctx.task_ctx(),
            &codec,
            &converter,
        )
        .ok()?;
        entry.statistics.restore(plan).ok()
    }
    /// Called before execution and before per-query scan wrappers are attached.
    /// Caller must establish immutable expressions and snapshot-bound ownership.
    pub fn put(&self, key: String, plan: Arc<dyn ExecutionPlan>) {
        let mut plans = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if plans.capacity == 0 {
            return;
        }
        if plans.capacity == 1 {
            plans.entries.clear();
        } else {
            plans.entries.retain(|entry| entry.key.as_ref() != key);
        }
        if key.len() > 1024 * 1024 {
            return;
        }
        let Ok((stripped, statistics)) = Sidecar::detach(plan) else {
            return;
        };
        if statistics.accounted_bytes.saturating_add(key.len()) > LIMIT {
            return;
        }
        let codec = datafusion_proto::physical_plan::DefaultPhysicalExtensionCodec {};
        let converter = datafusion_proto::physical_plan::DeduplicatingProtoConverter {};
        let Ok(bytes) = datafusion_proto::bytes::physical_plan_to_bytes_with_proto_converter(
            stripped, &codec, &converter,
        ) else {
            return;
        };
        let accounted = bytes
            .len()
            .saturating_add(key.len())
            .saturating_add(statistics.accounted_bytes)
            .saturating_add(std::mem::size_of::<Entry>());
        if accounted > LIMIT {
            return;
        }
        let mut used: usize = plans.entries.iter().map(|entry| entry.accounted).sum();
        while plans.entries.len() >= plans.capacity || used + accounted > LIMIT {
            let Some(oldest) = plans.entries.pop_front() else {
                return;
            };
            used -= oldest.accounted;
        }
        plans.entries.push_back(Entry {
            key: key.into_boxed_str(),
            bytes: bytes.to_vec().into_boxed_slice(),
            statistics,
            accounted,
        });
    }
}
