use super::{merge, offset, records, Groups, Records, KEY, SIZE};
use crate::{plan_cache::Sources, store::PgStore};
use datafusion::{
    arrow::{
        array::{ArrayRef, Float64Array, Int32Array, Int64Array},
        datatypes::DataType,
        record_batch::RecordBatch,
    },
    common::{
        tree_node::{Transformed, TreeNode},
        ScalarValue,
    },
    datasource::{provider_as_source, source_as_provider, MemTable},
    execution::memory_pool::{MemoryConsumer, MemoryReservation},
    logical_expr::{
        logical_plan::{Aggregate, Projection},
        Expr, LogicalPlan, LogicalPlanBuilder, Operator,
    },
    prelude::SessionContext,
};
use object_store::path::Path;
use std::sync::Arc;
type Error = Box<dyn std::error::Error + Send + Sync>;

fn column(expr: &Expr, name: &str) -> bool {
    matches!(expr,Expr::Column(c) if c.name==name)
}
fn empty(expr: &Expr) -> bool {
    matches!(expr,Expr::Literal(ScalarValue::Utf8(Some(v))|ScalarValue::Utf8View(Some(v)),_) if v.is_empty())
}

pub async fn prepare(
    ctx: &SessionContext,
    plan: &LogicalPlan,
    sources: &Sources,
    store: &PgStore,
) -> Result<Option<(LogicalPlan, MemoryReservation)>, Error> {
    let mut node = plan;
    let agg = loop {
        node = match node {
            LogicalPlan::Projection(p) => &p.input,
            LogicalPlan::SubqueryAlias(p) => &p.input,
            LogicalPlan::Sort(p) => &p.input,
            LogicalPlan::Limit(p) => &p.input,
            LogicalPlan::Filter(p) => &p.input,
            LogicalPlan::Aggregate(a) => break a,
            _ => return Ok(None),
        };
    };
    let LogicalPlan::Filter(f) = agg.input.as_ref() else {
        return Ok(None);
    };
    let LogicalPlan::TableScan(scan) = f.input.as_ref() else {
        return Ok(None);
    };
    let table = scan.table_name.table();
    if scan.fetch.is_some()
        || !scan.filters.is_empty()
        || !sources.get(table).is_some_and(|src| {
            match (source_as_provider(src), source_as_provider(&scan.source)) {
                (Ok(a), Ok(b)) => Arc::ptr_eq(&a, &b),
                _ => false,
            }
        })
    {
        return Ok(None);
    }
    let schema = scan.source.schema();
    let Expr::BinaryExpr(pred) = &f.predicate else {
        return Ok(None);
    };
    let [Expr::Column(group)] = agg.group_expr.as_slice() else {
        return Ok(None);
    };
    if let Some(config) = schema.metadata().get(super::text::KEY) {
        let [key, text]: [String; 2] = serde_json::from_str(config)?;
        if group.name == key && nonempty(pred, &text) {
            if let Some((batch, memory)) =
                super::text_plan::read(ctx, plan, agg, store, table, &schema, &key, &text).await?
            {
                return replace_aggregate(plan, agg, scan, batch, memory);
            }
        }
    }
    let Some(config) = schema.metadata().get(KEY) else {
        return Ok(None);
    };
    let [key, text]: [String; 2] = serde_json::from_str(config)?;
    if group.name != key
        || !nonempty(pred, &text)
        || agg.schema.field(0).data_type() != &DataType::Int32
    {
        return Ok(None);
    }
    let Some(averages) = outputs(agg, &text) else {
        return Ok(None);
    };
    let prefix = Path::from(table);
    let mut segments = store
        .segments
        .iter()
        .filter(|(p, _)| p.prefix_match(&prefix).is_some())
        .map(|(_, s)| s)
        .collect::<Vec<_>>();
    segments.sort_unstable_by_key(|s| s.ordinal);
    let Some(first) = segments.first() else {
        return Ok(None);
    };
    let at = offset(&schema) as u64;
    if segments.iter().enumerate().any(|(i, s)| {
        s.table_id != first.table_id || s.ordinal != i as i32 || s.meta.size < at + SIZE as u64
    }) {
        return Ok(None);
    }
    let key_id = schema.index_of(&key)?;
    let text_id = schema.index_of(&text)?;
    let mut groups = Groups::new();
    let mut memory =
        MemoryConsumer::new("grouped length summaries").register(&ctx.runtime_env().memory_pool);
    if memory.try_grow(2 * 1024 * 1024).is_err() {
        return Ok(None);
    }
    for chunk in segments.chunks(32) {
        let data = store
            .read_ranges(
                first.table_id,
                chunk[0].ordinal,
                chunk.len() as i32,
                at..at + SIZE as u64,
            )
            .await?;
        if data.len() != chunk.len() * SIZE {
            return Ok(None);
        }
        for (segment, block) in chunk.iter().zip(data.chunks_exact(SIZE)) {
            let extra;
            let bytes = match records(block, key_id, text_id, at + SIZE as u64, segment.meta.size) {
                Some(Records::Inline(bytes)) => bytes,
                Some(Records::External(range)) => {
                    let expected = (range.end - range.start) as usize;
                    extra = store
                        .read_ranges(first.table_id, segment.ordinal, 1, range)
                        .await?;
                    if extra.len() != expected {
                        return Ok(None);
                    }
                    &extra
                }
                None => return Ok(None),
            };
            if merge(bytes, &mut groups).is_none() {
                return Ok(None);
            }
        }
    }
    let mut columns: Vec<ArrayRef> = vec![Arc::new(Int32Array::from_iter(groups.keys().copied()))];
    for avg in averages {
        columns.push(if avg {
            Arc::new(Float64Array::from_iter_values(
                groups.values().map(|(b, n)| *b as f64 / *n as f64),
            ))
        } else {
            Arc::new(Int64Array::from_iter_values(
                groups.values().map(|(_, n)| *n as i64),
            ))
        });
    }
    let schema = Arc::new(agg.schema.as_arrow().clone());
    let batch = RecordBatch::try_new(schema.clone(), columns)?;
    replace_aggregate(plan, agg, scan, batch, memory)
}

fn nonempty(pred: &datafusion::logical_expr::expr::BinaryExpr, text: &str) -> bool {
    pred.op == Operator::NotEq
        && (column(&pred.left, text) && empty(&pred.right)
            || empty(&pred.left) && column(&pred.right, text))
}

fn replace_aggregate(
    plan: &LogicalPlan,
    agg: &Aggregate,
    scan: &datafusion::logical_expr::logical_plan::TableScan,
    batch: RecordBatch,
    memory: MemoryReservation,
) -> Result<Option<(LogicalPlan, MemoryReservation)>, Error> {
    let schema = batch.schema();
    let source = provider_as_source(Arc::new(MemTable::try_new(schema, vec![vec![batch]])?));
    let relation = scan.table_name.clone();
    let summary = LogicalPlanBuilder::scan(relation.clone(), source, None)?.build()?;
    let expr = summary
        .schema()
        .columns()
        .into_iter()
        .enumerate()
        .map(|(i, c)| {
            let (qualifier, field) = agg.schema.qualified_field(i);
            if qualifier == Some(&relation) {
                Expr::Column(c)
            } else {
                Expr::Column(c).alias(field.name())
            }
        })
        .collect();
    let replacement = LogicalPlan::Projection(Projection::try_new_with_schema(
        expr,
        Arc::new(summary),
        agg.schema.clone(),
    )?);
    Ok(Some((
        plan.clone()
            .transform_up(|node| {
                Ok(if let LogicalPlan::Aggregate(_) = node {
                    Transformed::yes(replacement.clone())
                } else {
                    Transformed::no(node)
                })
            })?
            .data,
        memory,
    )))
}

// Above this aggregate the ordinary executor still applies HAVING, ORDER BY and LIMIT.
fn outputs(agg: &Aggregate, text: &str) -> Option<Vec<bool>> {
    if agg.aggr_expr.is_empty() || agg.aggr_expr.len() > 2 {
        return None;
    }
    agg.aggr_expr
        .iter()
        .enumerate()
        .map(|(i, expr)| {
            let Expr::AggregateFunction(fun) = expr else {
                return None;
            };
            let p = &fun.params;
            if p.distinct
                || p.filter.is_some()
                || !p.order_by.is_empty()
                || p.null_treatment.is_some()
            {
                return None;
            }
            let [arg] = p.args.as_slice() else {
                return None;
            };
            let ty = agg.schema.field(i + 1).data_type();
            match (fun.func.name(), arg, ty) {
                ("avg", Expr::ScalarFunction(len), DataType::Float64)
                    if len.func.name() == "octet_length"
                        && matches!(len.args.as_slice(),[e] if column(e,text)) =>
                {
                    Some(true)
                }
                ("count", Expr::Literal(v, _), DataType::Int64) if !v.is_null() => Some(false),
                _ => None,
            }
        })
        .collect()
}
