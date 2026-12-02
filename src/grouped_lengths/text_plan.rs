use super::text;
use crate::store::PgStore;
use datafusion::{
    arrow::{
        array::{
            ArrayRef, Float64Array, Int64Array, LargeStringArray, StringArray, StringViewArray,
        },
        datatypes::{DataType, Schema},
        record_batch::RecordBatch,
    },
    common::ScalarValue,
    execution::memory_pool::{MemoryConsumer, MemoryReservation},
    functions_aggregate::{average::Avg, count::Count, min_max::Min},
    logical_expr::{logical_plan::Aggregate, Expr, LogicalPlan, Operator},
    prelude::SessionContext,
};
use object_store::path::Path;
use std::sync::Arc;
type Error = Box<dyn std::error::Error + Send + Sync>;

#[derive(PartialEq)]
enum Metric {
    Average,
    Count,
    Minimum,
}

fn metrics(agg: &Aggregate, value: &str) -> Option<Vec<Metric>> {
    if agg.aggr_expr.len() > 3 {
        return None;
    }
    let mut metrics = Vec::new();
    for expr in &agg.aggr_expr {
        let Expr::AggregateFunction(f) = expr else {
            return None;
        };
        let p = &f.params;
        if p.distinct || p.filter.is_some() || !p.order_by.is_empty() || p.null_treatment.is_some()
        {
            return None;
        }
        let [arg] = p.args.as_slice() else {
            return None;
        };
        let column = |e: &Expr| matches!(e, Expr::Column(c) if c.name == value);
        let metric = if f.func.inner().downcast_ref::<Count>().is_some()
            && matches!(arg, Expr::Literal(v,_) if !v.is_null())
        {
            Metric::Count
        } else if f.func.inner().downcast_ref::<Min>().is_some() && column(arg) {
            Metric::Minimum
        } else if f.func.inner().downcast_ref::<Avg>().is_some()
            && matches!(arg, Expr::ScalarFunction(len) if len.func.name()=="octet_length" && matches!(len.args.as_slice(),[e] if column(e)))
        {
            Metric::Average
        } else {
            return None;
        };
        if metrics.contains(&metric) {
            return None;
        }
        metrics.push(metric);
    }
    Some(metrics)
}

// Only a mandatory strict count floor directly above this aggregate proves that
// removing all residual groups is safe. All ancestors still execute normally.
fn threshold(mut plan: &LogicalPlan, agg: &Aggregate, metrics: &[Metric]) -> Option<u64> {
    loop {
        plan = match plan {
            LogicalPlan::Projection(p) => &p.input,
            LogicalPlan::SubqueryAlias(p) => &p.input,
            LogicalPlan::Limit(p) => &p.input,
            LogicalPlan::Sort(p) => &p.input,
            LogicalPlan::Filter(f) if matches!(f.input.as_ref(),LogicalPlan::Aggregate(a) if std::ptr::eq(a,agg)) =>
            {
                let Expr::BinaryExpr(b) = &f.predicate else {
                    return None;
                };
                if b.op != Operator::Gt {
                    return None;
                }
                let Expr::Column(c) = b.left.as_ref() else {
                    return None;
                };
                let index = agg.schema.index_of_column(c).ok()?.checked_sub(1)?;
                if metrics.get(index) != Some(&Metric::Count) {
                    return None;
                }
                let Expr::Literal(ScalarValue::Int64(Some(n)), _) = b.right.as_ref() else {
                    return None;
                };
                return u64::try_from(*n).ok();
            }
            _ => return None,
        }
    }
}

fn strings<'a>(ty: &DataType, values: impl Iterator<Item = Option<&'a str>>) -> Option<ArrayRef> {
    Some(match ty {
        DataType::Utf8 => Arc::new(StringArray::from_iter(values)),
        DataType::LargeUtf8 => Arc::new(LargeStringArray::from_iter(values)),
        DataType::Utf8View => Arc::new(StringViewArray::from_iter(values)),
        _ => return None,
    })
}

pub(super) async fn read(
    ctx: &SessionContext,
    plan: &LogicalPlan,
    agg: &Aggregate,
    store: &PgStore,
    table: &str,
    schema: &Schema,
    key: &str,
    value: &str,
) -> Result<Option<(RecordBatch, MemoryReservation)>, Error> {
    let Some(metrics) = metrics(agg, value) else {
        return Ok(None);
    };
    let Some(threshold) = threshold(plan, agg, &metrics) else {
        return Ok(None);
    };
    let mut memory =
        MemoryConsumer::new("frequent text byte lengths").register(&ctx.runtime_env().memory_pool);
    if memory.try_grow(16 * 1024 * 1024).is_err() {
        return Ok(None);
    }
    let prefix = Path::from(table);
    let mut segments: Vec<_> = store
        .segments
        .iter()
        .filter(|(p, _)| p.prefix_match(&prefix).is_some())
        .map(|(_, s)| s)
        .collect();
    segments.sort_unstable_by_key(|s| s.ordinal);
    let Some(first) = segments.first() else {
        return Ok(None);
    };
    let at = text::offset(schema) as u64;
    let end = at + text::SIZE as u64;
    if segments
        .iter()
        .enumerate()
        .any(|(i, s)| s.ordinal as usize != i || s.table_id != first.table_id || s.meta.size < end)
    {
        return Ok(None);
    }
    let (ki, vi) = (schema.index_of(key)?, schema.index_of(value)?);
    let mut totals = text::Totals::default();
    for chunk in segments.chunks(16) {
        let blocks = store
            .read_ranges(
                first.table_id,
                chunk[0].ordinal,
                chunk.len() as i32,
                at..end,
            )
            .await?;
        if blocks.len() != chunk.len() * text::SIZE
            || blocks
                .chunks_exact(text::SIZE)
                .any(|b| totals.merge(b, ki, vi).is_none())
        {
            return Ok(None);
        }
    }
    if !totals.covers(threshold) {
        return Ok(None);
    }
    let selected: Vec<_> = totals
        .groups
        .iter()
        .enumerate()
        .filter(|(_, g)| g.rows as u64 > threshold)
        .collect();
    let Some(keys) = strings(
        agg.schema.field(0).data_type(),
        selected
            .iter()
            .map(|(i, _)| i.checked_sub(1).map(|j| totals.words[j].as_str())),
    ) else {
        return Ok(None);
    };
    let mut columns = vec![keys];
    for (i, metric) in metrics.iter().enumerate() {
        let ty = agg.schema.field(i + 1).data_type();
        let a: ArrayRef = match metric {
            Metric::Count if ty == &DataType::Int64 => Arc::new(Int64Array::from_iter_values(
                selected.iter().map(|(_, g)| g.rows),
            )),
            Metric::Average if ty == &DataType::Float64 => {
                Arc::new(Float64Array::from_iter_values(
                    selected.iter().map(|(_, g)| g.bytes as f64 / g.rows as f64),
                ))
            }
            Metric::Minimum => {
                let Some(a) = strings(ty, selected.iter().map(|(_, g)| Some(g.minimum.as_str())))
                else {
                    return Ok(None);
                };
                a
            }
            _ => return Ok(None),
        };
        columns.push(a);
    }
    Ok(Some((
        RecordBatch::try_new(Arc::new(agg.schema.as_arrow().clone()), columns)?,
        memory,
    )))
}
