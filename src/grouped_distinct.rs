//! Exact integer COUNT(DISTINCT value) per group. Collect values contiguously
//! by group, skip repeated values, then sort and deduplicate each group.
mod mixed;
pub(crate) mod pairs;
use crate::plan_cache::Sources;
use datafusion::common::ExprSchema;
use datafusion::{
    arrow::{
        array::{Array, ArrayRef, Int32Array, Int64Array},
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    },
    common::tree_node::{Transformed, TreeNode},
    dataframe::DataFrame,
    datasource::source_as_provider,
    execution::memory_pool::{MemoryConsumer, MemoryReservation},
    functions_aggregate::count::Count,
    logical_expr::{
        logical_plan::{Aggregate, Projection},
        Expr, LogicalPlan, LogicalPlanBuilder,
    },
    prelude::{col, SessionContext},
};
use futures::StreamExt;
use hashbrown::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
type Error = Box<dyn std::error::Error + Send + Sync>;

pub struct ListTimings {
    pub prepared_pairs: Option<usize>,
    pub scan_and_collect: Duration,
    pub append_lists: Duration,
    pub sort_and_deduplicate: Duration,
}

pub struct ResultPlan {
    pub list_timings: Option<ListTimings>,
    pub plan: LogicalPlan,
    pub groups: usize,
    pub rows: usize,
    // Includes the group result batch retained by the replacement plan.
    pub _reservation: MemoryReservation,
}

fn source_aggregate<'a>(mut plan: &'a LogicalPlan, sources: &Sources) -> Option<&'a Aggregate> {
    loop {
        plan = match plan {
            LogicalPlan::Limit(l) => &l.input,
            LogicalPlan::Sort(s) => &s.input,
            LogicalPlan::Projection(p) => &p.input,
            LogicalPlan::SubqueryAlias(a) => &a.input,
            _ => break,
        };
    }
    let LogicalPlan::Aggregate(a) = plan else {
        return None;
    };
    let LogicalPlan::TableScan(scan) = a.input.as_ref() else {
        return None;
    };
    if scan.fetch.is_some()
        || !scan.filters.is_empty()
        || !Arc::ptr_eq(
            &source_as_provider(&scan.source).ok()?,
            &source_as_provider(sources.get(scan.table_name.table())?).ok()?,
        )
    {
        return None;
    }
    Some(a)
}

fn candidate<'a>(plan: &'a LogicalPlan, sources: &Sources) -> Option<(&'a Aggregate, Expr, Expr)> {
    let a = source_aggregate(plan, sources)?;
    let [group @ Expr::Column(group_col)] = a.group_expr.as_slice() else {
        return None;
    };
    let [expr] = a.aggr_expr.as_slice() else {
        return None;
    };
    let expr = match expr {
        Expr::Alias(a) => a.expr.as_ref(),
        e => e,
    };
    let Expr::AggregateFunction(f) = expr else {
        return None;
    };
    let p = &f.params;
    if f.func.inner().downcast_ref::<Count>().is_none()
        || !p.distinct
        || p.filter.is_some()
        || !p.order_by.is_empty()
        || p.null_treatment.is_some()
    {
        return None;
    }
    let [arg @ Expr::Column(arg_col)] = p.args.as_slice() else {
        return None;
    };
    let schema = a.input.schema();
    if schema.field_from_column(group_col).ok()?.data_type() != &DataType::Int32
        || schema.field_from_column(arg_col).ok()?.data_type() != &DataType::Int64
    {
        return None;
    }
    Some((a, group.clone(), arg.clone()))
}

const DIRECT_KEYS: usize = 256;
const SCAN_DIRECT_KEYS: usize = 16_384;

struct Lists {
    direct: Vec<Option<Vec<i64>>>,
    values: HashMap<Option<i32>, Vec<i64>, ahash::RandomState>,
    memory: MemoryReservation,
}

#[inline]
fn group_entry<'a, V: Default>(
    values: &'a mut HashMap<Option<i32>, V, ahash::RandomState>,
    key: Option<i32>,
    memory: &mut MemoryReservation,
) -> Option<&'a mut V> {
    if values.len() == values.capacity()
        && !values.contains_key(&key)
        && !grow_groups(values, memory)
    {
        return None;
    }
    Some(values.entry(key).or_default())
}
#[cold]
#[inline(never)]
fn grow_groups<V>(
    values: &mut HashMap<Option<i32>, V, ahash::RandomState>,
    memory: &mut MemoryReservation,
) -> bool {
    let old = values.allocation_size();
    let Some(bound) = old.checked_mul(2).and_then(|x| x.checked_add(4096)) else {
        return false;
    };
    if memory.try_grow(bound).is_err() || values.try_reserve(1).is_err() {
        return false;
    }
    let actual = values.allocation_size();
    assert!(actual <= bound);
    memory.shrink(old + bound - actual);
    true
}
impl Lists {
    fn entry(&mut self, key: Option<i32>) -> Option<(&mut Vec<i64>, &mut MemoryReservation)> {
        let list = if let Some(slot) = key.and_then(|k| self.direct.get_mut(k as usize)) {
            slot.get_or_insert_with(Vec::new)
        } else {
            group_entry(&mut self.values, key, &mut self.memory)?
        };
        Some((list, &mut self.memory))
    }
    #[inline]
    fn push(&mut self, key: Option<i32>, value: Option<i64>) -> bool {
        let Some((list, memory)) = self.entry(key) else {
            return false;
        };
        append(list, value, memory)
    }
    // Choose the direct range before inserting any group. Sparse and small
    // batches keep the smaller table; the hash map handles every other key.
    fn size_for_first_batch(&mut self, groups: &Int32Array) {
        if groups.len() < 1024
            || !groups
                .iter()
                .take(1024)
                .flatten()
                .any(|g| (DIRECT_KEYS..SCAN_DIRECT_KEYS).contains(&(g as usize)))
        {
            return;
        }
        let slot_bytes = size_of::<Option<Vec<i64>>>();
        if self.memory.try_grow(SCAN_DIRECT_KEYS * slot_bytes).is_ok() {
            let old_bytes = self.direct.capacity() * slot_bytes;
            self.direct = vec![None; SCAN_DIRECT_KEYS];
            self.memory.shrink(old_bytes);
        }
    }
    fn batch(&mut self, groups: &Int32Array, values: &Int64Array) -> bool {
        if groups.null_count() == 0 && values.null_count() == 0 {
            let mut last = None;
            for (&g, &v) in groups.values().iter().zip(values.values()) {
                if last == Some((g, v)) {
                    continue;
                }
                last = Some((g, v));
                if !self.push(Some(g), Some(v)) {
                    return false;
                }
            }
        } else {
            for (g, v) in groups.iter().zip(values.iter()) {
                if !self.push(g, v) {
                    return false;
                }
            }
        }
        true
    }
}

#[inline]
fn append(list: &mut Vec<i64>, value: Option<i64>, memory: &mut MemoryReservation) -> bool {
    let Some(value) = value else {
        return true;
    }; // all-NULL groups still emit zero
    if list.last() == Some(&value) {
        return true;
    }
    if list.len() == list.capacity() && !grow_list(list, memory) {
        return false;
    }
    list.push(value);
    true
}

// Keep allocation and memory-pool bookkeeping off the per-row append path.
#[cold]
#[inline(never)]
fn grow_list(list: &mut Vec<i64>, memory: &mut MemoryReservation) -> bool {
    let old = list.capacity();
    let Some(next) = old.max(2).checked_mul(2) else {
        return false;
    };
    let Some(bytes) = next.checked_mul(size_of::<i64>()) else {
        return false;
    };
    if memory.try_grow(bytes).is_err() || list.try_reserve_exact(next - old).is_err() {
        return false;
    }
    assert_eq!(list.capacity(), next);
    memory.shrink(old * size_of::<i64>());
    true
}

/// Independent groups can finish on different workers after the input stream ends.
/// A large group gets a worker to itself. The caller already reserves the group
/// descriptors and each list's capacity, and the in-place sort needs no value buffer.
fn deduplicate_groups(groups: &mut [(Option<i32>, Vec<i64>)], workers: usize) {
    fn finish(groups: &mut [(Option<i32>, Vec<i64>)]) {
        for (_, values) in groups {
            values.sort_unstable();
            values.dedup();
        }
    }
    let mut remaining: usize = groups.iter().map(|(_, v)| v.len()).sum();
    let workers = workers.min(groups.len()).min(remaining / 32768);
    if workers < 2 {
        finish(groups);
        return;
    }
    groups.sort_unstable_by_key(|(_, v)| std::cmp::Reverse(v.len()));
    std::thread::scope(|scope| {
        let mut rest = groups;
        for workers_left in (2..=workers).rev() {
            if rest.len() < 2 {
                break;
            }
            let target = remaining.div_ceil(workers_left);
            let mut count = 0;
            let mut entries = 0;
            for (_, values) in &rest[..rest.len() - 1] {
                entries += values.len();
                count += 1;
                if entries >= target {
                    break;
                }
            }
            remaining -= entries;
            let (chunk, tail) = rest.split_at_mut(count);
            scope.spawn(move || finish(chunk));
            rest = tail;
        }
        finish(rest);
    });
}

pub async fn prepare(
    ctx: &SessionContext,
    original: &LogicalPlan,
    sources: &Sources,
    store: &crate::store::PgStore,
    allow_lists: bool,
    allow_pairs: bool,
) -> Result<Option<ResultPlan>, Error> {
    let Some((agg, group, arg)) = candidate(original, sources) else {
        return if allow_lists {
            mixed::prepare(ctx, original, sources).await
        } else {
            Ok(None)
        };
    };
    let LogicalPlan::TableScan(source) = agg.input.as_ref() else {
        return Ok(None);
    };
    let schema = source.source.schema();
    let names = match (&group, &arg) {
        (Expr::Column(k), Expr::Column(v)) => [k.name.as_str(), v.name.as_str()],
        _ => return Ok(None),
    };
    let configured = allow_pairs
        && names.iter().all(|name| name.len() <= 63)
        && schema
            .metadata()
            .get(pairs::KEY)
            .and_then(|s| serde_json::from_str::<[String; 2]>(s).ok())
            .is_some_and(|c| c == names);
    if !configured && !allow_lists {
        return Ok(None);
    }
    let scan_started = Instant::now();
    let memory =
        MemoryConsumer::new("grouped distinct values").register(&ctx.runtime_env().memory_pool);
    if memory
        .try_grow(DIRECT_KEYS * size_of::<Option<Vec<i64>>>())
        .is_err()
    {
        return Ok(None);
    }
    let mut lists = Lists {
        direct: vec![None; DIRECT_KEYS],
        values: HashMap::with_hasher(ahash::RandomState::new()),
        memory,
    };
    let mut rows = 0;
    let mut append_lists = Duration::ZERO;
    let mut prepared_pairs = None;
    if configured {
        let Some((source_rows, count, elapsed)) = pairs::collect(
            ctx,
            store,
            source.table_name.table(),
            &schema,
            names,
            &mut lists,
        )
        .await?
        else {
            return Ok(None);
        };
        rows = source_rows;
        append_lists = elapsed;
        prepared_pairs = Some(count);
    } else {
        let scan = LogicalPlanBuilder::from(agg.input.as_ref().clone())
            .project([group, arg])?
            .build()?;
        let mut stream = DataFrame::new(ctx.state(), scan).execute_stream().await?;
        while let Some(batch) = stream.next().await {
            let batch = match batch {
                Err(e)
                    if matches!(
                        e.find_root(),
                        datafusion::error::DataFusionError::ResourcesExhausted(_)
                    ) =>
                {
                    return Ok(None)
                }
                other => other?,
            };
            let keys = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or("group key type changed")?;
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("distinct argument type changed")?;
            let append_started = Instant::now();
            if rows == 0 {
                lists.size_for_first_batch(keys);
            }
            if !lists.batch(keys, values) {
                return Ok(None);
            }
            append_lists += append_started.elapsed();
            rows += batch.num_rows();
        }
    }
    let scan_and_collect = scan_started.elapsed();
    let groups = lists.values.len() + lists.direct.iter().filter(|v| v.is_some()).count();
    let direct = lists
        .direct
        .into_iter()
        .enumerate()
        .filter_map(|(i, values)| values.map(|v| (Some(i as i32), v)));
    let Some(bytes) = groups.checked_mul(96).and_then(|n| n.checked_add(8192)) else {
        return Ok(None);
    };
    if lists.memory.try_grow(bytes).is_err() {
        return Ok(None);
    }
    let mut keys = Vec::with_capacity(groups);
    let mut counts = Vec::with_capacity(groups);
    let mut grouped = Vec::with_capacity(groups);
    grouped.extend(direct);
    grouped.extend(lists.values);
    let sort_started = Instant::now();
    deduplicate_groups(
        &mut grouped,
        ctx.copied_config().target_partitions().clamp(1, 4),
    );
    let sort_and_deduplicate = sort_started.elapsed();
    for (g, values) in grouped {
        keys.push(g);
        counts.push(i64::try_from(values.len())?);
    }
    lists.memory.shrink(lists.memory.size() - bytes);
    let schema = Arc::new(Schema::new(vec![
        Field::new("__key", DataType::Int32, true),
        Field::new("__count", DataType::Int64, false),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(keys)),
        Arc::new(Int64Array::from(counts)),
    ];
    finish(
        ctx,
        original,
        agg,
        RecordBatch::try_new(schema, columns)?,
        rows,
        lists.memory,
        Some(ListTimings {
            prepared_pairs,
            scan_and_collect,
            append_lists,
            sort_and_deduplicate,
        }),
    )
}

fn finish(
    ctx: &SessionContext,
    original: &LogicalPlan,
    agg: &Aggregate,
    batch: RecordBatch,
    rows: usize,
    memory: MemoryReservation,
    list_timings: Option<ListTimings>,
) -> Result<Option<ResultPlan>, Error> {
    let groups = batch.num_rows();
    let names = batch.schema();
    let input = ctx.read_batch(batch)?.into_unoptimized_plan();
    let replacement = LogicalPlan::Projection(Projection::try_new_with_schema(
        names
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| {
                let (qualifier, field) = agg.schema.qualified_field(i);
                col(f.name()).alias_qualified(qualifier.cloned(), field.name())
            })
            .collect(),
        Arc::new(input),
        agg.schema.clone(),
    )?);
    let plan = original
        .clone()
        .transform_up(|n| {
            Ok(if matches!(n, LogicalPlan::Aggregate(_)) {
                Transformed::yes(replacement.clone())
            } else {
                Transformed::no(n)
            })
        })?
        .data;
    Ok(Some(ResultPlan {
        list_timings,
        plan,
        rows,
        groups,
        _reservation: memory,
    }))
}
