//! One-pass grouped SUM, COUNT, AVG and exact distinct over integer columns.
use super::*;
use datafusion::logical_expr::ExprSchemable;
use datafusion::{
    arrow::array::{Float64Array, Int16Array},
    functions_aggregate::{average::Avg, sum::Sum},
};

#[derive(Clone, Copy, PartialEq)]
enum Metric {
    Sum,
    Rows,
    Average,
    Distinct,
}

struct Shape {
    projection: Vec<Expr>,
    order: Vec<Metric>,
}

fn shape(a: &Aggregate) -> Option<Shape> {
    let [group @ Expr::Column(_)] = a.group_expr.as_slice() else {
        return None;
    };
    let schema = a.input.schema();
    if group.get_type(schema.as_ref()).ok()? != DataType::Int32 || a.aggr_expr.len() != 4 {
        return None;
    }
    let mut inputs = [None, None, None];
    let mut order = Vec::new();
    for e in &a.aggr_expr {
        let expr = if let Expr::Alias(alias) = e {
            alias.expr.as_ref()
        } else {
            e
        };
        let Expr::AggregateFunction(f) = expr else {
            return None;
        };
        let p = &f.params;
        let [arg] = p.args.as_slice() else {
            return None;
        };
        if p.filter.is_some() || !p.order_by.is_empty() || p.null_treatment.is_some() {
            return None;
        }
        let metric = if f.func.inner().downcast_ref::<Count>().is_some() {
            if p.distinct {
                Metric::Distinct
            } else if matches!(arg,Expr::Literal(v,_) if !v.is_null()) {
                Metric::Rows
            } else {
                return None;
            }
        } else if !p.distinct && f.func.inner().downcast_ref::<Sum>().is_some() {
            Metric::Sum
        } else if !p.distinct && f.func.inner().downcast_ref::<Avg>().is_some() {
            Metric::Average
        } else {
            return None;
        };
        if order.contains(&metric) {
            return None;
        }
        order.push(metric);
        let (i, source, target) = match metric {
            Metric::Distinct => (0, DataType::Int64, DataType::Int64),
            Metric::Sum => (1, DataType::Int16, DataType::Int64),
            Metric::Average => (2, DataType::Int16, DataType::Float64),
            Metric::Rows => continue,
        };
        let arg = match arg {
            Expr::Cast(c) if c.field.data_type() == &target => c.expr.as_ref(),
            other => other,
        };
        if !matches!(arg, Expr::Column(_)) || arg.get_type(schema.as_ref()).ok()? != source {
            return None;
        }
        inputs[i] = Some(arg.clone());
    }
    let mut projection = vec![group.clone()];
    projection.extend(inputs.into_iter().flatten());
    // Distinct aliases allow SUM and AVG over the same input column.
    Some(Shape {
        projection: projection
            .into_iter()
            .enumerate()
            .map(|(i, e)| e.alias(format!("__in{i}")))
            .collect(),
        order,
    })
}

#[derive(Default)]
struct State {
    users: Vec<i64>,
    rows: i64,
    total: i64,
    has_sum: bool,
    width: i64,
    width_count: i64,
}

fn projected_column(mut expr: &Expr) -> Option<&datafusion::common::Column> {
    while let Expr::Alias(alias) = expr {
        expr = &alias.expr;
    }
    if let Expr::Column(column) = expr {
        Some(column)
    } else {
        None
    }
}

// Retain ties at the cutoff so the ordinary sort resolves every secondary key.
fn count_limit(mut plan: &LogicalPlan, shape: &Shape) -> Option<usize> {
    use datafusion::logical_expr::{FetchType, SkipType};
    let mut limit = usize::MAX;
    loop {
        plan = match plan {
            LogicalPlan::SubqueryAlias(a) => &a.input,
            LogicalPlan::Projection(p) if p.expr.iter().all(|e| projected_column(e).is_some()) => {
                &p.input
            }
            LogicalPlan::Limit(l) => {
                if !matches!(l.get_skip_type().ok()?, SkipType::Literal(0)) {
                    return None;
                }
                let FetchType::Literal(Some(n)) = l.get_fetch_type().ok()? else {
                    return None;
                };
                limit = limit.min(n);
                &l.input
            }
            _ => break,
        };
    }
    let LogicalPlan::Sort(sort) = plan else {
        return None;
    };
    let first = sort.expr.first()?;
    if first.asc || !sort.expr.iter().all(|s| matches!(s.expr, Expr::Column(_))) {
        return None;
    }
    let Expr::Column(column) = &first.expr else {
        return None;
    };
    if let Some(n) = sort.fetch {
        limit = limit.min(n)
    }
    if !(1..=1024).contains(&limit) {
        return None;
    }
    let mut input = sort.input.as_ref();
    let mut index = input.schema().index_of_column(column).ok()?;
    loop {
        input = match input {
            LogicalPlan::SubqueryAlias(alias) => &alias.input,
            LogicalPlan::Projection(p) => {
                if !p.expr.iter().all(|e| projected_column(e).is_some()) {
                    return None;
                }
                index = p
                    .input
                    .schema()
                    .index_of_column(projected_column(p.expr.get(index)?)?)
                    .ok()?;
                &p.input
            }
            _ => break,
        };
    }
    if !matches!(input, LogicalPlan::Aggregate(_))
        || index == 0
        || shape.order.get(index - 1) != Some(&Metric::Rows)
    {
        return None;
    }
    Some(limit)
}

pub(super) async fn prepare(
    ctx: &SessionContext,
    original: &LogicalPlan,
    sources: &Sources,
) -> Result<Option<ResultPlan>, Error> {
    let Some(a) = source_aggregate(original, sources) else {
        return Ok(None);
    };
    let Some(shape) = shape(a) else {
        return Ok(None);
    };
    let limit = count_limit(original, &shape);
    let scan = LogicalPlanBuilder::from(a.input.as_ref().clone())
        .project(shape.projection)?
        .build()?;
    let mut stream = DataFrame::new(ctx.state(), scan).execute_stream().await?;
    let mut memory =
        MemoryConsumer::new("mixed grouped distinct").register(&ctx.runtime_env().memory_pool);
    // Allocate one page per 256 encountered key IDs. Sparse IDs and NULL use a hash table.
    let mut pages: [Option<Vec<State>>; 256] = std::array::from_fn(|_| None);
    let mut rows = 0usize;
    let mut sparse = HashMap::with_hasher(ahash::RandomState::new());
    let mut ngroups = 0usize;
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
        rows += batch.num_rows();
        // Keep all intermediate integer sums exactly representable by float64 for AVG.
        if rows as u64 > (1u64 << 38) {
            return Ok(None);
        }
        let key = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("mixed key type")?;
        let users = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("mixed user type")?;
        let sum = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int16Array>()
            .ok_or("mixed sum type")?;
        let avg = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int16Array>()
            .ok_or("mixed average type")?;
        let mut accumulate = |key: Option<i32>,
                              user: Option<i64>,
                              sum: Option<i64>,
                              average: Option<i64>,
                              count: i64| {
            let state = if let Some(k @ 0..=65535) = key {
                let index = k as usize;
                let page = &mut pages[index / 256];
                if page.is_none() {
                    if memory.try_grow(256 * size_of::<State>()).is_err() {
                        return false;
                    }
                    *page = Some((0..256).map(|_| State::default()).collect());
                }
                &mut page.as_mut().unwrap()[index % 256]
            } else {
                let Some(state) = group_entry(&mut sparse, key, &mut memory) else {
                    return false;
                };
                state
            };
            ngroups += usize::from(state.rows == 0);
            state.rows += count;
            if let Some(s) = sum {
                state.total += s;
                state.has_sum = true
            }
            if let Some(w) = average {
                state.width += w;
                state.width_count += count
            }
            append(&mut state.users, user, &mut memory)
        };
        if [
            key.null_count(),
            users.null_count(),
            sum.null_count(),
            avg.null_count(),
        ] == [0; 4]
        {
            let keys = key.values();
            let ids = users.values();
            let sample = keys.len().min(128);
            let repeated = (1..sample)
                .filter(|&i| keys[i] == keys[i - 1] && ids[i] == ids[i - 1])
                .count();
            let mut rows = keys.iter().zip(ids).zip(sum.values()).zip(avg.values());
            if sample >= 16 && repeated * 4 >= sample {
                // One lookup covers an adjacent run with the same group and distinct value.
                if let Some((((key, user), first_sum), first_width)) = rows.next() {
                    let (mut k, mut u) = (*key, *user);
                    let (mut total, mut width, mut count) =
                        (i64::from(*first_sum), i64::from(*first_width), 1i64);
                    for (((&next_k, &next_u), &s), &w) in rows {
                        if (k, u) != (next_k, next_u) {
                            if !accumulate(Some(k), Some(u), Some(total), Some(width), count) {
                                return Ok(None);
                            }
                            (k, u) = (next_k, next_u);
                            (total, width, count) = (0, 0, 0);
                        }
                        total += i64::from(s);
                        width += i64::from(w);
                        count += 1;
                    }
                    if !accumulate(Some(k), Some(u), Some(total), Some(width), count) {
                        return Ok(None);
                    }
                }
            } else {
                for (((&k, &u), &s), &w) in rows {
                    if !accumulate(Some(k), Some(u), Some(i64::from(s)), Some(i64::from(w)), 1) {
                        return Ok(None);
                    }
                }
            }
        } else {
            for (((k, u), s), w) in key.iter().zip(users.iter()).zip(sum.iter()).zip(avg.iter()) {
                if !accumulate(k, u, s.map(i64::from), w.map(i64::from), 1) {
                    return Ok(None);
                }
            }
        }
    }
    let bytes = ngroups * 160 + 8192;
    if memory.try_grow(bytes).is_err() {
        return Ok(None);
    }
    let cutoff = limit.filter(|&n| n < ngroups).map_or(0, |n| {
        let mut sizes: Vec<_> = pages
            .iter()
            .flatten()
            .flatten()
            .chain(sparse.values())
            .filter(|s| s.rows > 0)
            .map(|s| s.rows)
            .collect();
        *sizes.select_nth_unstable_by(n - 1, |a, b| b.cmp(a)).1
    });
    let mut keys = Vec::with_capacity(ngroups);
    let mut sums = Vec::with_capacity(ngroups);
    let mut counts = Vec::with_capacity(ngroups);
    let mut avgs = Vec::with_capacity(ngroups);
    let mut distinct = Vec::with_capacity(ngroups);
    let dense = pages.into_iter().enumerate().flat_map(|(i, page)| {
        page.into_iter()
            .flatten()
            .enumerate()
            .filter(|(_, s)| s.rows > 0)
            .map(move |(j, state)| (Some((i * 256 + j) as i32), state))
    });
    for (key, mut state) in dense.chain(sparse) {
        if state.rows < cutoff {
            continue;
        }
        keys.push(key);
        sums.push(state.has_sum.then_some(state.total));
        counts.push(state.rows);
        avgs.push((state.width_count > 0).then(|| state.width as f64 / state.width_count as f64));
        state.users.sort_unstable();
        state.users.dedup();
        distinct.push(state.users.len() as i64);
    }
    let mut columns: Vec<ArrayRef> = vec![Arc::new(Int32Array::from(keys))];
    let sum: ArrayRef = Arc::new(Int64Array::from(sums));
    let avg: ArrayRef = Arc::new(Float64Array::from(avgs));
    let count: ArrayRef = Arc::new(Int64Array::from(counts));
    let users: ArrayRef = Arc::new(Int64Array::from(distinct));
    columns.extend(shape.order.iter().map(|m| match m {
        Metric::Sum => sum.clone(),
        Metric::Average => avg.clone(),
        Metric::Rows => count.clone(),
        Metric::Distinct => users.clone(),
    }));
    let fields: Vec<_> = columns
        .iter()
        .enumerate()
        .map(|(i, c)| Field::new(format!("__out{i}"), c.data_type().clone(), true))
        .collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?;
    memory.shrink(memory.size() - bytes);
    finish(ctx, original, a, batch, rows, memory, None)
}
