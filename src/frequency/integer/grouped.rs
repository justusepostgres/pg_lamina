//! A primary key's total count bounds every subgroup of that key.
use super::{load, Cache, Error, Outcome, PgStore, Sources};
use crate::int_top_count::Candidate;
use datafusion::{
    execution::memory_pool::MemoryConsumer, logical_expr::LogicalPlan, prelude::SessionContext,
};

pub(super) async fn execute(
    ctx: &SessionContext,
    sources: &Sources,
    store: &PgStore,
    cache: &Cache,
    candidate: Candidate,
    count_column: usize,
) -> Result<Option<Outcome>, Error> {
    let LogicalPlan::TableScan(scan) = &candidate.input else {
        return Ok(None);
    };
    let Some((summary, hit)) = load(scan, &candidate.key.name, sources, store, cache).await? else {
        return Ok(None);
    };
    // Entries are sorted by decreasing frequency. Cap discovery work and
    // include the largest excluded exact count in the bound.
    let upper = summary
        .upper
        .max(summary.entries.get(32).map_or(0, |(_, n)| *n));
    let mut memory = MemoryConsumer::new("subgroup frequency candidates")
        .register(&ctx.runtime_env().memory_pool);
    if memory.try_grow(64 * 1024).is_err() {
        return Ok(None);
    }
    let mut keys = Vec::new();
    let mut include_null = false;
    let mut selected_rows = 0u64;
    for &(key, n) in summary.entries.iter().take_while(|(_, n)| *n > upper) {
        selected_rows += n;
        if let Some(key) = key {
            keys.push(key);
        } else {
            include_null = true;
        }
    }
    if selected_rows == 0
        || summary
            .non_null
            .is_some_and(|n| selected_rows > n.saturating_add(summary.nulls) / 2)
    {
        return Ok(None);
    }
    let filtered = candidate.retain(&keys, include_null)?;
    let Some(rows) = super::super::bounded::rows(
        ctx,
        filtered,
        count_column,
        candidate.limit,
        upper,
        &mut memory,
    )
    .await?
    else {
        return Ok(None);
    };
    Ok(Some(Outcome {
        rows: Some(rows),
        profile: serde_json::json!({
            "used":true,"strategy":"integer_subgroup_frequency","residual_upper_bound":upper,
            "primary_keys":keys.len()+usize::from(include_null),"summary_cache_hit":hit,
        }),
    }))
}
