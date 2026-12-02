//! Prototype coordinator: checks immutability BEFORE optimization can fold
//! stable expressions. Cache lifetime is one immutable catalog generation.
use super::{
    certificate_cache::Cache,
    discover::{self, Options, Prepared},
};
use datafusion::{common::Result, logical_expr::LogicalPlan, prelude::SessionContext};
pub struct Outcome {
    pub prepared: Prepared,
    pub cache_hit: bool,
    pub published: bool,
}
pub async fn prepare(
    ctx: &SessionContext,
    raw: &LogicalPlan,
    sql_and_settings: &str,
    cache: &Cache,
    options: &Options<'_>,
) -> Result<Outcome> {
    let immutable = crate::plan_cache::eligible(raw)?;
    let optimized = ctx.state().optimize(raw)?;
    prepare_optimized(ctx, &optimized, sql_and_settings, cache, options, immutable).await
}
/// `immutable` must be established on the pre-optimization plan, or by a
/// logical-cache hit whose insertion already checked that same condition.
pub async fn prepare_optimized(
    ctx: &SessionContext,
    optimized: &LogicalPlan,
    sql_and_settings: &str,
    cache: &Cache,
    options: &Options<'_>,
    immutable: bool,
) -> Result<Outcome> {
    // Discovery policy is part of identity too: diagnostics must not seed a
    // production cost gate, and a tighter duplicate cap must not reuse old keys.
    let key = if immutable && sql_and_settings.len() <= 60 * 1024 {
        Some(format!(
            "v1:{}:{}:{}:{}",
            options.max_duplicates, options.early_abandon, options.min_input_rows, sql_and_settings
        ))
    } else {
        None
    };
    if let Some(key) = &key {
        if let Some(entry) = cache.get(key) {
            let prepared = discover::replay(ctx, optimized, &entry.keys, entry.has_null)?;
            let cache_hit = prepared.used;
            return Ok(Outcome {
                prepared,
                cache_hit,
                published: false,
            });
        }
    }
    let prepared = discover::prepare(ctx, optimized, options).await?;
    let published = key
        .as_ref()
        .is_some_and(|key| cache.publish(key, &prepared));
    Ok(Outcome {
        prepared,
        cache_hit: false,
        published,
    })
}
