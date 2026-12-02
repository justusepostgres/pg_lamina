//! Count a bounded partition of leading grouping keys before reading the text key.
//! An omitted group cannot have more rows than its entire bucket.
use super::{fallback, Error, Outcome};
use crate::plan_cache::Sources;
use datafusion::{
    arrow::{array::Int64Array, datatypes::DataType},
    common::{DataFusionError, ScalarValue},
    execution::memory_pool::MemoryConsumer,
    functions_aggregate::count::Count,
    logical_expr::{
        expr_fn::{bitwise_and, bitwise_shift_right, bitwise_xor, cast},
        Expr, LogicalPlan, LogicalPlanBuilder,
    },
    prelude::{lit, SessionContext},
};
use futures::StreamExt;
use std::{cmp::Reverse, collections::BinaryHeap, sync::Arc};

const SLOTS: usize = 1 << 20;
const KEEP: usize = 128;

fn bare(mut e: &Expr) -> &Expr {
    while let Expr::Alias(a) = e {
        e = &a.expr;
    }
    e
}

fn candidate(
    plan: &LogicalPlan,
    sources: &Sources,
) -> Option<(LogicalPlan, Expr, Expr, usize, usize)> {
    // Walk direct output renames by field position, retaining the original
    // plan for rendering. Reject expressions which could error on omitted rows.
    let mut node = plan;
    let mut output: Vec<_> = (0..node.schema().fields().len()).collect();
    let mut order = None;
    let mut limit = None;
    loop {
        match node {
            LogicalPlan::Projection(p) => {
                let indexes = p
                    .expr
                    .iter()
                    .map(|e| {
                        let Expr::Column(c) = bare(e) else {
                            return None;
                        };
                        p.input.schema().index_of_column(c).ok()
                    })
                    .collect::<Option<Vec<_>>>()?;
                for i in &mut output {
                    *i = indexes[*i];
                }
                if let Some(i) = &mut order {
                    *i = indexes[*i];
                }
                node = &p.input;
            }
            LogicalPlan::Sort(s) if order.is_none() => {
                let first = s.expr.first()?;
                if first.asc {
                    return None;
                }
                for term in &s.expr {
                    if !matches!(&term.expr, Expr::Column(_)) {
                        return None;
                    }
                }
                let Expr::Column(c) = &first.expr else {
                    return None;
                };
                order = Some(s.input.schema().index_of_column(c).ok()?);
                limit = s.fetch;
                node = &s.input;
            }
            _ => break,
        }
    }
    let LogicalPlan::Aggregate(a) = node else {
        return None;
    };
    let LogicalPlan::TableScan(scan) = a.input.as_ref() else {
        return None;
    };
    let registered = sources.get(scan.table_name.table())?;
    if !Arc::ptr_eq(
        &datafusion::datasource::source_as_provider(registered).ok()?,
        &datafusion::datasource::source_as_provider(&scan.source).ok()?,
    ) || scan.fetch.is_some()
        || !scan.filters.is_empty()
    {
        return None;
    }
    let [first, second, third] = a.group_expr.as_slice() else {
        return None;
    };
    let dtype = |e: &Expr| {
        let Expr::Column(c) = bare(e) else {
            return None;
        };
        Some(
            a.input
                .schema()
                .field(a.input.schema().index_of_column(c).ok()?)
                .data_type(),
        )
    };
    if dtype(first)? != &DataType::Int64
        || !matches!(
            dtype(third)?,
            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
        )
    {
        return None;
    }
    match bare(second) {
        Expr::Column(_)
            if matches!(
                dtype(second)?,
                DataType::Int16 | DataType::Int32 | DataType::Int64
            ) => {}
        Expr::ScalarFunction(f) if f.func.name() == "date_part" => {
            let [Expr::Literal(ScalarValue::Utf8(Some(part)), _), timestamp] = f.args.as_slice()
            else {
                return None;
            };
            if !part.eq_ignore_ascii_case("minute")
                || !matches!(dtype(timestamp)?, DataType::Timestamp(_, None))
            {
                return None;
            }
        }
        _ => return None,
    }
    let [agg] = a.aggr_expr.as_slice() else {
        return None;
    };
    let Expr::AggregateFunction(f) = bare(agg) else {
        return None;
    };
    let p = &f.params;
    if f.func.inner().downcast_ref::<Count>().is_none()
        || p.distinct
        || p.filter.is_some()
        || !p.order_by.is_empty()
        || p.null_treatment.is_some()
        || !matches!(p.args.as_slice(),[Expr::Literal(v,_)] if !v.is_null())
    {
        return None;
    }
    let count_index = a.group_expr.len();
    if order? != count_index {
        return None;
    }
    let count = output.iter().position(|i| *i == count_index)?;
    let k = limit.filter(|k| (1..=32).contains(k))?;
    let mask = lit((SLOTS - 1) as i64);
    let first = bare(first);
    let user = bitwise_xor(
        bitwise_shift_right(first.clone(), lit(11i64)),
        bitwise_shift_right(first.clone(), lit(33i64)),
    );
    let other =
        bitwise_and(cast(bare(second).clone(), DataType::Int64), mask.clone()) * lit(2654435761i64);
    Some((
        a.input.as_ref().clone(),
        first.clone(),
        bitwise_and(bitwise_xor(user, other), mask),
        count,
        k,
    ))
}

struct Admission {
    ids: Vec<i64>,
    raw: bool,
    has_null: bool,
    upper: u64,
}

/// One small predicate per immutable catalog generation, with no row payload.
#[derive(Default)]
pub(crate) struct Cache(std::sync::Mutex<Option<(Box<str>, Arc<Admission>)>>);

async fn discover(
    ctx: &SessionContext,
    input: &LogicalPlan,
    bucket: &Expr,
    primary: &Expr,
    memory: &mut datafusion::execution::memory_pool::MemoryReservation,
) -> Result<Option<Admission>, Error> {
    #[derive(Default, Clone, Copy)]
    struct Vote {
        rows: u64,
        key: i64,
        balance: u64,
    }
    let histogram_bytes = (SLOTS + 1) * std::mem::size_of::<Vote>();
    if memory.try_grow(histogram_bytes + 256 * 1024).is_err() {
        return Ok(None);
    }
    let mut votes = vec![Vote::default(); SLOTS + 1];
    let mut saw_null = false;
    let scan = LogicalPlanBuilder::from(input.clone())
        .project([
            bucket.clone().alias("bucket"),
            primary.clone().alias("primary_key"),
        ])?
        .build()?;
    let mut stream = ctx
        .execute_logical_plan(scan)
        .await?
        .execute_stream()
        .await?;
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("expected signed bucket")?;
        let primary_values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("expected signed primary key")?;
        for (key, primary_key) in keys.iter().zip(primary_values.iter()) {
            let slot = &mut votes[key.map_or(SLOTS, |n| n as usize)];
            slot.rows += 1;
            let Some(value) = primary_key else {
                saw_null = true;
                continue;
            };
            if slot.balance == 0 {
                slot.key = value;
            }
            if value == slot.key {
                slot.balance += 1;
            } else {
                slot.balance -= 1;
            }
        }
    }
    drop(stream);
    let mut top = BinaryHeap::with_capacity(KEEP + 1);
    for (i, slot) in votes.iter().enumerate().filter(|(_, s)| s.rows != 0) {
        let entry = Reverse((slot.rows, Reverse(i)));
        if top.len() < KEEP + 1 {
            top.push(entry)
        } else if entry < *top.peek().unwrap() {
            *top.peek_mut().unwrap() = entry;
        }
    }
    if top.len() <= KEEP {
        return Ok(None);
    }
    let Reverse((upper, _)) = top.pop().unwrap();
    // Removing pairs of distinct primary keys leaves only the candidate's
    // unmatched votes. Each pair contains at most one occurrence of any
    // other key. Null primary keys are always included by the raw predicate.
    let raw = top
        .iter()
        .all(|Reverse((n, Reverse(i)))| (n - votes[*i].balance) / 2 <= upper);
    let mut has_null = raw && saw_null;
    let mut ids = Vec::with_capacity(KEEP);
    for Reverse((rows, Reverse(i))) in top {
        if rows <= upper {
            continue;
        }
        if raw {
            if votes[i].balance != 0 {
                ids.push(votes[i].key);
            }
        } else if i == SLOTS {
            has_null = true;
        } else {
            ids.push(i as i64);
        }
    }
    drop(votes);
    memory.shrink(histogram_bytes);
    ids.sort_unstable();
    ids.dedup();
    Ok(Some(Admission {
        ids,
        raw,
        has_null,
        upper,
    }))
}

async fn execute(
    ctx: &SessionContext,
    plan: &LogicalPlan,
    sources: &Sources,
    key: &str,
    cache: &Cache,
) -> Result<Outcome, Error> {
    let Some((input, primary, bucket, count, limit)) = candidate(plan, sources) else {
        return Ok(fallback("unsupported parent grouping"));
    };
    let mut memory =
        MemoryConsumer::new("parent bucket counts").register(&ctx.runtime_env().memory_pool);
    let hit = cache
        .0
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .filter(|(cached, _)| cached.as_ref() == key)
        .map(|(_, a)| a.clone());
    let reused = hit.is_some();
    let admission = if let Some(entry) = hit {
        entry
    } else {
        let Some(entry) = discover(ctx, &input, &bucket, &primary, &mut memory).await? else {
            return Ok(fallback("insufficient memory or bucket cardinality"));
        };
        Arc::new(entry)
    };
    if reused && memory.try_grow(256 * 1024).is_err() {
        return Ok(fallback("parent predicate exceeds budget"));
    }
    let field = if admission.raw { primary } else { bucket };
    let mut predicate = if admission.ids.is_empty() {
        lit(false)
    } else {
        field
            .clone()
            .in_list(admission.ids.iter().copied().map(lit).collect(), false)
    };
    if admission.has_null {
        predicate = predicate.or(field.is_null());
    }
    let upper = admission.upper;
    let filtered = Arc::new(LogicalPlanBuilder::from(input).filter(predicate)?.build()?);
    use datafusion::common::tree_node::{Transformed, TreeNode};
    let narrowed = plan
        .clone()
        .transform_up(|node| {
            if let LogicalPlan::Aggregate(mut a) = node {
                a.input = filtered.clone();
                Ok(Transformed::yes(LogicalPlan::Aggregate(a)))
            } else {
                Ok(Transformed::no(node))
            }
        })?
        .data;
    let rows =
        crate::frequency::bounded::rows(ctx, narrowed, count, limit, upper, &mut memory).await?;
    let used = rows.is_some();
    if used && !reused && key.len() <= 4096 {
        *cache.0.lock().unwrap_or_else(|e| e.into_inner()) = Some((key.into(), admission.clone()));
    }
    Ok(Outcome {
        rows,
        profile: serde_json::json!({"used":used,"strategy":"parent_bucket_counts","buckets":KEEP,"excluded_upper":upper,"primary_filter":admission.raw,"filter_keys":admission.ids.len(),"cache_hit":reused}),
    })
}

pub async fn attempt(
    ctx: &SessionContext,
    plan: &LogicalPlan,
    sources: &Sources,
    key: &str,
    cache: &Cache,
) -> Result<Outcome, Error> {
    match execute(ctx, plan, sources, key, cache).await {
        Err(e)
            if e.downcast_ref::<DataFusionError>().is_some_and(|err| {
                matches!(err.find_root(), DataFusionError::ResourcesExhausted(_))
            }) =>
        {
            Ok(fallback("parent prepass exhausted memory"))
        }
        v => v,
    }
}
