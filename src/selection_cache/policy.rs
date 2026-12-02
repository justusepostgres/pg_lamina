//! Avoid full-selection capture and per-file replay for bounded raw-row sorts.
//! Aggregate top-K queries retain their existing admission: they must consume
//! their input before ranking groups. This is a cost policy, not a correctness
//! restriction. Revisit it when replay preserves efficient dynamic pruning.
use datafusion::physical_plan::{aggregates::AggregateExec, sorts::sort::SortExec, ExecutionPlan};

pub fn bypass_raw_topk(plan: &dyn ExecutionPlan) -> bool {
    fn visit(
        plan: &dyn ExecutionPlan,
        depth: usize,
        remaining: &mut usize,
        topk: &mut bool,
        aggregate: &mut bool,
    ) -> Option<()> {
        if depth > 128 || *remaining == 0 {
            return None;
        }
        *remaining -= 1;
        *topk |= plan
            .downcast_ref::<SortExec>()
            .is_some_and(|s| s.fetch().is_some());
        *aggregate |= plan.is::<AggregateExec>();
        for child in plan.children() {
            visit(child.as_ref(), depth + 1, remaining, topk, aggregate)?;
        }
        Some(())
    }
    let (mut topk, mut aggregate) = (false, false);
    // A plan exceeding the inspection budget falls back to ordinary execution.
    visit(plan, 0, &mut 4096, &mut topk, &mut aggregate).is_none() || (topk && !aggregate)
}
