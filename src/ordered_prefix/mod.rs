//! Exact top-K over the secondary timestamp/text order. The least boundary
//! among incomplete segments bounds every omitted tuple in the visible table.
pub mod format;

use crate::{plan_cache::Sources, store::PgStore};
use datafusion::{
    arrow::{
        array::{ArrayRef, StringArray, StringViewArray},
        datatypes::DataType,
        record_batch::RecordBatch,
    },
    common::ScalarValue,
    datasource::source_as_provider,
    execution::memory_pool::MemoryConsumer,
    logical_expr::{Expr, LogicalPlan, Operator},
    prelude::SessionContext,
};
use format::Row;
use object_store::{path::Path, ObjectStoreExt};
use std::{
    collections::BinaryHeap,
    sync::{Arc, Mutex},
};

type Error = Box<dyn std::error::Error + Send + Sync>;

struct Index {
    table: String,
    columns: [String; 2],
    rows: Vec<Row>,
    boundary: Option<Row>,
    // Larger tables retain only the requested number of qualifying rows.
    coverage: Option<(Option<String>, usize)>,
}

#[derive(Default)]
pub struct Cache(Mutex<Option<Arc<Index>>>);

struct Candidate<'a> {
    table: &'a str,
    columns: [String; 2],
    excluded: Option<&'a str>,
    limit: usize,
}

fn column(expr: &Expr) -> Option<&str> {
    if let Expr::Column(c) = expr {
        Some(&c.name)
    } else {
        None
    }
}

fn exclusion<'a>(expr: &'a Expr, text: &str) -> Option<&'a str> {
    let Expr::BinaryExpr(b) = expr else {
        return None;
    };
    if b.op != Operator::NotEq || column(&b.left)? != text {
        return None;
    }
    match b.right.as_ref() {
        Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)), _) => Some(s),
        _ => None,
    }
}

fn candidate<'a>(mut plan: &'a LogicalPlan, sources: &Sources) -> Option<Candidate<'a>> {
    // Accept only a single bare text projection, an ascending finite top,
    // optional pass-through projections, and one simple exclusion predicate.
    while let LogicalPlan::SubqueryAlias(alias) = plan {
        plan = &alias.input;
    }
    let LogicalPlan::Projection(out) = plan else {
        return None;
    };
    let [value] = out.expr.as_slice() else {
        return None;
    };
    let LogicalPlan::Sort(sort) = out.input.as_ref() else {
        return None;
    };
    let limit = sort.fetch?;
    if !(1..=1024).contains(&limit) || !(1..=2).contains(&sort.expr.len()) {
        return None;
    }
    let bare = |expr: &Expr| match expr {
        Expr::Alias(alias) => column(&alias.expr).is_some(),
        _ => column(expr).is_some(),
    };
    let (mut input, projection) = match sort.input.as_ref() {
        LogicalPlan::Projection(p) if p.expr.iter().all(bare) => (p.input.as_ref(), Some(p)),
        LogicalPlan::Projection(_) => return None,
        input => (input, None),
    };
    // ORDER BY may refer to an output alias. Resolve its ordinal in the
    // projection above the filter before comparing it to stored column names.
    let source_column = |expr: &Expr| -> Option<String> {
        let expr = match expr {
            Expr::Alias(a) => a.expr.as_ref(),
            e => e,
        };
        let Expr::Column(c) = expr else { return None };
        if let Some(p) = projection {
            let expr = p.expr.get(p.schema.index_of_column(c).ok()?)?;
            let expr = match expr {
                Expr::Alias(a) => a.expr.as_ref(),
                e => e,
            };
            return column(expr).map(str::to_owned);
        }
        Some(c.name.clone())
    };
    let text = source_column(value)?;
    let mut predicate = None;
    if let LogicalPlan::Filter(f) = input {
        predicate = Some(exclusion(&f.predicate, &text)?);
        input = &f.input;
    }
    let LogicalPlan::TableScan(scan) = input else {
        return None;
    };
    let table = scan.table_name.table();
    if scan.fetch.is_some()
        || !Arc::ptr_eq(
            &source_as_provider(&scan.source).ok()?,
            &source_as_provider(sources.get(table)?).ok()?,
        )
    {
        return None;
    }
    for filter in &scan.filters {
        let s = exclusion(filter, &text)?;
        if predicate.is_some_and(|p| p != s) {
            return None;
        }
        predicate = Some(s);
    }
    let schema = scan.source.schema();
    let columns: [String; 2] = serde_json::from_str(schema.metadata().get(format::KEY)?).ok()?;
    if columns[1] != text {
        return None;
    }
    for (key, expected) in sort.expr.iter().zip(&columns) {
        if !key.asc || source_column(&key.expr)?.as_str() != expected {
            return None;
        }
    }
    Some(Candidate {
        table,
        columns,
        excluded: predicate,
        limit,
    })
}

async fn read(
    ctx: &SessionContext,
    store: &PgStore,
    c: &Candidate<'_>,
) -> Result<Option<Index>, Error> {
    let start = 4 + crate::sealed_distinct::format::HEADER as u64;
    let end = start + format::BLOCK as u64;
    let prefix = Path::from(c.table);
    let files = store
        .segments
        .iter()
        .filter(|(p, _)| p.prefix_match(&prefix).is_some());
    let num = files.clone().count();
    // One index per catalog, with allowance for Vec capacity, owned strings
    // and reader temporaries. Fall back for larger or constrained workloads.
    if num == 0 {
        return Ok(None);
    }
    let mut reservation =
        MemoryConsumer::new("ordered prefix").register(&ctx.runtime_env().memory_pool);
    let bounded = num > 1024;
    // Retain file references for ordinal batching and one range-read buffer.
    // Each retained row can own at most one block of UTF-8 bytes.
    let allowance = if bounded {
        num.saturating_mul(2 * std::mem::size_of::<usize>())
            .saturating_add(64 * format::BLOCK)
            .saturating_add((c.limit + 32) * (format::BLOCK + std::mem::size_of::<Row>()))
    } else {
        num * 8192
    };
    if reservation.try_grow(allowance).is_err() {
        return Ok(None);
    }
    let mut rows = Vec::with_capacity(if bounded { 0 } else { num * 32 });
    let mut earliest = BinaryHeap::with_capacity(if bounded { c.limit } else { 0 });
    let mut boundary: Option<Row> = None;
    let mut ordered_files = Vec::with_capacity(num);
    ordered_files.extend(files);
    if ordered_files.iter().any(|(_, s)| s.meta.size < end) {
        return Ok(None);
    }
    ordered_files.sort_unstable_by_key(|(_, s)| (s.table_id, s.ordinal));
    let mut remaining = ordered_files.as_slice();
    while let Some(&(path, first)) = remaining.first() {
        // Keep footer-resident blocks local. Batch only adjacent ordinals from
        // this snapshot so a catalog gap cannot introduce a different segment.
        let count = remaining
            .iter()
            .take(64)
            .enumerate()
            .take_while(|(i, (_, s))| {
                s.table_id == first.table_id
                    && first.ordinal.checked_add(*i as i32) == Some(s.ordinal)
                    && start < s.meta.size - s.tail.len() as u64
            })
            .count()
            .max(1);
        let bytes = if count == 1 {
            store.get_range(path, start..end).await?
        } else {
            store
                .read_ranges(first.table_id, first.ordinal, count as i32, start..end)
                .await?
        };
        if bytes.len() != count * format::BLOCK {
            return Ok(None);
        }
        for block in bytes.chunks_exact(format::BLOCK) {
            let Some((part, incomplete)) = format::decode(block, &c.columns) else {
                return Ok(None);
            };
            if incomplete {
                let last = part.last().unwrap();
                if boundary.as_ref().is_none_or(|b| last < b) {
                    boundary = Some(last.clone());
                }
            }
            if bounded {
                for row in part {
                    // Each block is sorted. Later entries cannot improve a full heap.
                    if earliest.len() == c.limit
                        && earliest.peek().is_some_and(|worst| &row >= worst)
                    {
                        break;
                    }
                    if c.excluded == Some(row.1.as_str()) {
                        continue;
                    }
                    if earliest.len() < c.limit {
                        earliest.push(row);
                    } else {
                        *earliest.peek_mut().unwrap() = row;
                    }
                }
            } else {
                rows.extend(part);
            }
        }
        remaining = &remaining[count..];
    }
    if bounded {
        rows = earliest.into_sorted_vec();
    } else {
        rows.sort_unstable();
    }
    Ok(Some(Index {
        table: c.table.to_owned(),
        columns: c.columns.clone(),
        rows,
        boundary,
        coverage: bounded.then(|| (c.excluded.map(str::to_owned), c.limit)),
    }))
}

pub async fn prepare(
    ctx: &SessionContext,
    plan: &LogicalPlan,
    sources: &Sources,
    store: &PgStore,
    cache: &Cache,
) -> Result<Option<LogicalPlan>, Error> {
    let Some(c) = candidate(plan, sources) else {
        return Ok(None);
    };
    let found = cache
        .0
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .filter(|i| {
            i.table == c.table
                && i.columns == c.columns
                && i.coverage.as_ref().is_none_or(|(excluded, limit)| {
                    excluded.as_deref() == c.excluded && *limit >= c.limit
                })
        })
        .cloned();
    let index = match found {
        Some(index) => index,
        None => {
            let Some(index) = read(ctx, store, &c).await? else {
                return Ok(None);
            };
            let index = Arc::new(index);
            *cache.0.lock().unwrap_or_else(|e| e.into_inner()) = Some(index.clone());
            index
        }
    };
    let winners: Vec<_> = index
        .rows
        .iter()
        .filter(|r| c.excluded != Some(r.1.as_str()))
        .take(c.limit)
        .collect();
    if let Some(bound) = &index.boundary {
        if winners.len() != c.limit || bound < winners[c.limit - 1] {
            return Ok(None);
        }
    }
    let schema = Arc::new(plan.schema().as_arrow().clone());
    let words = winners.iter().map(|r| Some(r.1.as_str()));
    let values: ArrayRef = match schema.field(0).data_type() {
        DataType::Utf8 => Arc::new(StringArray::from_iter(words)),
        DataType::Utf8View => Arc::new(StringViewArray::from_iter(words)),
        _ => return Ok(None),
    };
    let batch = RecordBatch::try_new(schema, vec![values])?;
    Ok(Some(ctx.read_batch(batch)?.into_unoptimized_plan()))
}
