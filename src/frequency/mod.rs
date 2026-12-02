pub(crate) mod bounded;
mod distinct;
pub mod format;
pub mod integer;
mod lexical;
pub mod sets;
use crate::{
    plan_cache::Sources,
    store::PgStore,
    top_count::{plan, Outcome},
};
use datafusion::{
    common::{
        tree_node::{Transformed, TreeNode},
        ScalarValue,
    },
    datasource::source_as_provider,
    execution::memory_pool::MemoryConsumer,
    logical_expr::{Expr, LogicalPlan, Operator},
    prelude::SessionContext,
};
use object_store::{path::Path, ObjectStoreExt};
use std::sync::{Arc, Mutex};
type Error = Box<dyn std::error::Error + Send + Sync>;
struct Cached {
    table: String,
    name: String,
    totals: format::Totals,
    distinct_counts: std::sync::OnceLock<Vec<u64>>,
}
#[derive(Default)]
pub struct Cache {
    counts: Mutex<Option<Arc<Cached>>>,
    integer: integer::Cache,
    ordered: Mutex<Option<(String, String, Arc<lexical::First>)>>,
}

fn exclusion<'a>(e: &'a Expr, key: &str) -> Option<&'a str> {
    let Expr::BinaryExpr(b) = e else { return None };
    let Expr::Column(col) = b.left.as_ref() else {
        return None;
    };
    if b.op != Operator::NotEq || col.name != key {
        return None;
    }
    match b.right.as_ref() {
        Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)), _) => Some(s),
        _ => None,
    }
}

// Normalize just the aggregate input for the existing count/top-K recognizer.
// Filters elsewhere in the tree (including HAVING) retain their original meaning.
fn normalize(
    a: &datafusion::logical_expr::logical_plan::Aggregate,
    sources: &Sources,
) -> Option<(LogicalPlan, String, String, String)> {
    let [Expr::Column(key)] = a.group_expr.as_slice() else {
        return None;
    };
    let (s, excluded) = frequency_scan(&a.input, &key.name, sources)?;
    let table = s.table_name.table();
    let mut scan = s.clone();
    scan.filters.clear();
    let mut agg = a.clone();
    agg.input = Arc::new(LogicalPlan::TableScan(scan));
    Some((
        LogicalPlan::Aggregate(agg),
        table.to_owned(),
        key.name.clone(),
        excluded.to_owned(),
    ))
}

fn frequency_scan<'a>(
    mut input: &'a LogicalPlan,
    key: &str,
    sources: &Sources,
) -> Option<(
    &'a datafusion::logical_expr::logical_plan::TableScan,
    &'a str,
)> {
    let mut excluded = None;
    if let LogicalPlan::Filter(f) = input {
        excluded = Some(exclusion(&f.predicate, key)?);
        input = &f.input;
    }
    let LogicalPlan::TableScan(s) = input else {
        return None;
    };
    let table = s.table_name.table();
    let schema = s.source.schema();
    if schema.metadata().get(format::KEY)? != key
        || s.fetch.is_some()
        || !Arc::ptr_eq(
            &source_as_provider(&s.source).ok()?,
            &source_as_provider(sources.get(table)?).ok()?,
        )
    {
        return None;
    }
    for f in &s.filters {
        let x = exclusion(f, key)?;
        if excluded.is_some_and(|s| s != x) {
            return None;
        }
        excluded = Some(x);
    }
    Some((s, excluded?))
}

async fn subgroup_counts(
    ctx: &SessionContext,
    original: &LogicalPlan,
    sources: &Sources,
    store: &PgStore,
    cache: &Cache,
) -> Result<Option<Outcome>, Error> {
    let Some((candidate, count_column)) = crate::int_top_count::text_frequency_candidate(original)
    else {
        return Ok(None);
    };
    let Some((scan, excluded)) = frequency_scan(&candidate.input, &candidate.key.name, sources)
    else {
        return Ok(None);
    };
    let mut memory =
        MemoryConsumer::new("text subgroup frequency").register(&ctx.runtime_env().memory_pool);
    if memory.try_grow(256 * 1024).is_err() {
        return Ok(None);
    }
    let Some((entry, hit)) =
        load(store, cache, scan.table_name.table(), &candidate.key.name).await?
    else {
        return Ok(None);
    };
    // A phrase can produce several winning subgroups. Its total bounds each of them.
    let Some((words, upper)) = entry.totals.distinct_candidates(excluded, 1) else {
        return Ok(None);
    };
    let predicate = Expr::Column(candidate.key.clone()).in_list(
        words
            .iter()
            .map(|word| datafusion::prelude::lit(*word))
            .collect(),
        false,
    );
    let Some(rows) = bounded::rows(
        ctx,
        candidate.filter(predicate)?,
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
            "used":true, "strategy":"text_subgroup_counts", "summary_cache_hit":hit,
            "candidate_phrases":words.len(), "residual_upper_bound":upper
        }),
    }))
}

async fn load(
    store: &PgStore,
    cache: &Cache,
    table: &str,
    key: &str,
) -> Result<Option<(Arc<Cached>, bool)>, Error> {
    let found = cache
        .counts
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .filter(|v| v.table == table && v.name == key)
        .cloned();
    let hit = found.is_some();
    let entry = if let Some(entry) = found {
        entry
    } else {
        let mut totals = format::Totals::default();
        let prefix = Path::from(table);
        let start = format::OFFSET as u64;
        let end = start + format::BLOCK as u64;
        let segments = store
            .segments
            .iter()
            .filter(|(p, _)| p.prefix_match(&prefix).is_some());
        let Some((_, first)) = segments.clone().next() else {
            return Ok(None);
        };
        let table_id = first.table_id;
        let count = i32::try_from(segments.clone().count())?;
        if segments.clone().any(|(_, segment)| segment.meta.size < end) {
            return Ok(None);
        }
        // Catalog ordinals are unique within a table. Only combine reads when
        // the visible ordinals fill the interval and every block needs storage I/O.
        let contiguous = segments.clone().all(|(_, segment)| {
            segment.table_id == table_id
                && (0..count).contains(&segment.ordinal)
                && start < segment.meta.size - segment.tail.len() as u64
        });
        if contiguous {
            const PER_READ: i32 = 8;
            for ordinal in (0..count).step_by(PER_READ as usize) {
                let n = PER_READ.min(count - ordinal);
                let bytes = store.read_ranges(table_id, ordinal, n, start..end).await?;
                if bytes.len() != n as usize * format::BLOCK
                    || bytes
                        .chunks_exact(format::BLOCK)
                        .any(|block| totals.merge(key, block).is_none())
                {
                    return Ok(None);
                }
            }
        } else {
            for (path, _) in segments {
                if totals
                    .merge(key, &store.get_range(path, start..end).await?)
                    .is_none()
                {
                    return Ok(None);
                }
            }
        }
        let entry = Arc::new(Cached {
            table: table.to_owned(),
            name: key.to_owned(),
            totals,
            distinct_counts: Default::default(),
        });
        *cache.counts.lock().unwrap_or_else(|e| e.into_inner()) = Some(entry.clone());
        entry
    };
    Ok(Some((entry, hit)))
}

// Each FQC2 block ends in a fixed-size lexical index. Read just its header
// and suffix across consecutive catalog ordinals. FQC1 has no lexical index.
async fn ordered_words(
    store: &PgStore,
    cache: &Cache,
    table: &str,
    key: &str,
    k: usize,
) -> Result<Option<(Vec<String>, bool)>, Error> {
    if let Some(full) = cache
        .counts
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .filter(|v| v.table == table && v.name == key)
    {
        return Ok(full.totals.first(k).map(|words| (words.to_vec(), true)));
    }
    if let Some((_, _, first)) = cache
        .ordered
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .filter(|(t, col, _)| t == table && col == key)
    {
        return Ok(first.winners(k).map(|words| (words.to_vec(), true)));
    }
    let prefix = Path::from(table);
    let segments = store
        .segments
        .iter()
        .filter(|(p, _)| p.prefix_match(&prefix).is_some());
    let Some((_, first_segment)) = segments.clone().next() else {
        return Ok(None);
    };
    let table_id = first_segment.table_id;
    let count = i32::try_from(segments.clone().count())?;
    let start = format::OFFSET as u64;
    let end = start + format::BLOCK as u64;
    // Ordinals are unique per table, so these bounds prove there are no gaps.
    if segments.clone().any(|(_, s)| {
        s.table_id != table_id || !(0..count).contains(&s.ordinal) || s.meta.size < end
    }) {
        return Ok(None);
    }
    let mut header = b"FQC2".to_vec();
    let Ok(len) = u8::try_from(key.len()) else {
        return Ok(None);
    };
    header.push(len);
    header.extend_from_slice(key.as_bytes());
    let header_range = start..start + header.len() as u64;
    let suffix_range = end - lexical::BYTES as u64..end;
    let mut first = lexical::First::default();
    if segments
        .clone()
        .any(|(_, s)| suffix_range.start >= s.meta.size - s.tail.len() as u64)
    {
        for (path, _) in segments {
            if store.get_range(path, header_range.clone()).await?.as_ref() != header.as_slice()
                || first
                    .merge(&store.get_range(path, suffix_range.clone()).await?)
                    .is_none()
            {
                return Ok(None);
            }
        }
    } else {
        for ordinal in (0..count).step_by(64) {
            let batch = (count - ordinal).min(64);
            let headers = store
                .read_ranges(table_id, ordinal, batch, header_range.clone())
                .await?;
            if headers
                .chunks_exact(header.len())
                .any(|bytes| bytes != header.as_slice())
            {
                return Ok(None);
            }
            let suffixes = store
                .read_ranges(table_id, ordinal, batch, suffix_range.clone())
                .await?;
            if suffixes
                .chunks_exact(lexical::BYTES)
                .any(|bytes| first.merge(bytes).is_none())
            {
                return Ok(None);
            }
        }
    }
    let words = first.winners(k).map(|words| (words.to_vec(), false));
    *cache.ordered.lock().unwrap_or_else(|e| e.into_inner()) =
        Some((table.to_owned(), key.to_owned(), Arc::new(first)));
    Ok(words)
}

fn ordered<'a>(mut plan: &'a LogicalPlan, sources: &Sources) -> Option<(&'a str, &'a str, usize)> {
    // A one-column rename above the sort leaves both its values and order intact.
    loop {
        plan = match plan {
            LogicalPlan::SubqueryAlias(alias) => &alias.input,
            LogicalPlan::Projection(p) if p.input.schema().fields().len() == 1 => {
                let [expr] = p.expr.as_slice() else {
                    return None;
                };
                let expr = match expr {
                    Expr::Alias(alias) => alias.expr.as_ref(),
                    other => other,
                };
                let Expr::Column(col) = expr else { return None };
                if p.input.schema().index_of_column(col).ok()? != 0 {
                    return None;
                }
                &p.input
            }
            _ => break,
        };
    }
    let LogicalPlan::Sort(s) = plan else {
        return None;
    };
    let (order, rest) = s.expr.split_first()?;
    if rest.iter().any(|term| term.expr != order.expr) {
        return None;
    };
    let Expr::Column(key) = &order.expr else {
        return None;
    };
    let k = s.fetch?;
    if !order.asc || !(1..=lexical::MAX_LIMIT).contains(&k) {
        return None;
    }
    let field = plan.schema().fields();
    if field.len() != 1 || field[0].name() != &key.name {
        return None;
    }
    let mut input = s.input.as_ref();
    let mut filtered = false;
    if let LogicalPlan::Filter(f) = input {
        if exclusion(&f.predicate, &key.name)? != "" {
            return None;
        }
        filtered = true;
        input = &f.input;
    }
    let LogicalPlan::TableScan(scan) = input else {
        return None;
    };
    let name = scan.table_name.table();
    if scan.fetch.is_some()
        || !Arc::ptr_eq(
            &source_as_provider(&scan.source).ok()?,
            &source_as_provider(sources.get(name)?).ok()?,
        )
        || scan.source.schema().metadata().get(format::KEY) != Some(&key.name)
    {
        return None;
    }
    for f in &scan.filters {
        if exclusion(f, &key.name)? != "" {
            return None;
        }
        filtered = true;
    }
    filtered.then_some((name, key.name.as_str(), k))
}

pub async fn execute(
    ctx: &SessionContext,
    original: &LogicalPlan,
    sources: &Sources,
    store: &PgStore,
    cache: &Cache,
) -> Result<Option<Outcome>, Error> {
    if sources
        .values()
        .any(|s| s.schema().metadata().contains_key(integer::KEY))
    {
        if let Some(outcome) =
            integer::execute(ctx, original, sources, store, &cache.integer).await?
        {
            return Ok(Some(outcome));
        }
    }
    if let Some((table, key, k)) = ordered(original, sources) {
        let mut memory =
            MemoryConsumer::new("ordered text summary").register(&ctx.runtime_env().memory_pool);
        if memory.try_grow(256 * 1024).is_err() {
            return Ok(None);
        }
        let Some((words, hit)) = ordered_words(store, cache, table, key, k).await? else {
            return Ok(None);
        };
        let rows: Vec<_> = words
            .iter()
            .map(|word| serde_json::json!({(original.schema().field(0).name()):word}))
            .collect();
        return Ok(Some(Outcome {
            rows: Some(rows.into()),
            profile: serde_json::json!({"used":true,"strategy":"ordered_text_summary","summary_cache_hit":hit}),
        }));
    }
    if sources
        .values()
        .any(|s| s.schema().metadata().contains_key(format::KEY))
    {
        if let Some(outcome) = subgroup_counts(ctx, original, sources, store, cache).await? {
            return Ok(Some(outcome));
        }
    }
    let mut matched = None;
    let normalized = original
        .clone()
        .transform_up(|node| {
            if let LogicalPlan::Aggregate(a) = &node {
                if let Some((clean, table, key, excluded)) = normalize(a, sources) {
                    matched = Some((table, key, excluded, None));
                    return Ok(Transformed::yes(clean));
                }
                if let Some((shape, value)) = distinct::count_shape(a) {
                    if let Some((clean, table, key, excluded)) = normalize(&shape, sources) {
                        matched = Some((table, key, excluded, Some(value)));
                        return Ok(Transformed::yes(clean));
                    }
                }
            }
            Ok(Transformed::no(node))
        })?
        .data;
    let Some((table, key, excluded, distinct)) = matched else {
        return Ok(None);
    };
    let Some(c) = plan::non_null_candidate(&normalized) else {
        return Ok(None);
    };
    let mut memory =
        MemoryConsumer::new("frequency summary").register(&ctx.runtime_env().memory_pool);
    if memory.try_grow(256 * 1024).is_err() {
        return Ok(None);
    }
    let Some((entry, hit)) = load(store, cache, &table, &key).await? else {
        return Ok(None);
    };
    if let Some(value) = distinct {
        if excluded.is_empty() {
            let schema = sources[&table].schema();
            let counts_hit = entry.distinct_counts.get().is_some();
            if let Some(rows) = sets::query(
                store,
                &table,
                &schema,
                &key,
                &value,
                &entry,
                &c,
                &mut memory,
            )
            .await?
            {
                return Ok(Some(Outcome {
                    rows: Some(rows),
                    profile: serde_json::json!({
                        "used":true,"strategy":"frequent_group_distinct_sets","summary_cache_hit":hit,"distinct_counts_hit":counts_hit
                    }),
                }));
            }
        }
        return distinct::execute(
            ctx,
            original,
            &c,
            &entry.totals,
            &key,
            &excluded,
            hit,
            &mut memory,
        )
        .await;
    }
    let Some(winners) = entry.totals.top(&excluded, c.limit) else {
        return Ok(None);
    };
    let Some(rows) = c.render(&winners, &mut memory) else {
        return Ok(None);
    };
    Ok(Some(Outcome {
        rows: Some(rows),
        profile: serde_json::json!({"used":true,"strategy":"frequency_summary","summary_cache_hit":hit}),
    }))
}
