//! Each exact row-group minimum witnesses an existing group. K distinct
//! minima certify an inclusive upper bound for an ascending grouped top K.
use super::plan::key_order_candidate;
use crate::{plan_cache::Sources, store::PgStore};
use datafusion::{
    common::Result,
    datasource::{
        listing::{ListingTable, ListingTableConfig, ListingTableUrl},
        provider_as_source, source_as_provider,
    },
    execution::cache::cache_manager::FileMetadataCache,
    logical_expr::{Expr, LogicalPlan},
    parquet::file::statistics::Statistics,
    prelude::lit,
};
use datafusion_datasource_parquet::metadata::CachedParquetMetaData;
use std::sync::Arc;

/// Return the owned table name if `plan` matches an ascending key-ordered
/// grouped top-K candidate that can prune files using cached Parquet footers.
pub fn candidate_table(plan: &LogicalPlan, sources: &Sources) -> Option<String> {
    let candidate = key_order_candidate(plan)?;
    let LogicalPlan::TableScan(scan) = &candidate.input else {
        return None;
    };
    let table = scan.table_name.table();
    let source = sources.get(table)?;
    if !Arc::ptr_eq(
        &source_as_provider(source).ok()?,
        &source_as_provider(&scan.source).ok()?,
    ) {
        return None;
    }
    Some(table.to_owned())
}

pub fn from_minima(
    plan: &LogicalPlan,
    sources: &Sources,
    store: &PgStore,
    cache: &FileMetadataCache,
) -> Result<Option<(LogicalPlan, i64, usize)>> {
    let Some(mut candidate) = key_order_candidate(plan) else {
        return Ok(None);
    };
    let LogicalPlan::TableScan(scan) = &candidate.input else {
        return Ok(None);
    };
    let table = scan.table_name.table();
    let Some(source) = sources.get(table) else {
        return Ok(None);
    };
    if !Arc::ptr_eq(
        &source_as_provider(source)?,
        &source_as_provider(&scan.source)?,
    ) {
        return Ok(None);
    }

    // Retain a conservative lower bound per visible file. A missing or
    // incomplete footer always keeps that file in the final scan.
    let track_files = store.segments.len() <= 4096;
    let mut files = Vec::new();
    let mut minima = [0i64; 64];
    let mut n = 0;
    for (path, segment) in store.table_segments(table) {
        if track_files {
            files.push((path, None));
        }
        let Some(entry) = cache.get(path) else {
            continue;
        };
        if !entry.is_valid_for(&segment.meta) {
            continue;
        }
        let Some(metadata) = entry
            .file_metadata
            .as_any()
            .downcast_ref::<CachedParquetMetaData>()
        else {
            continue;
        };
        let metadata = metadata.parquet_metadata();
        let Some(col) = metadata
            .file_metadata()
            .schema_descr()
            .columns()
            .iter()
            .position(|c| c.path().parts().len() == 1 && c.name() == candidate.key.name)
        else {
            continue;
        };
        let mut file_min = i64::MAX;
        let mut complete = true;
        for group in metadata.row_groups() {
            if group.num_rows() == 0 {
                continue;
            }
            let Some(Statistics::Int64(stats)) = group.column(col).statistics() else {
                complete = false;
                continue;
            };
            if !stats.min_is_exact() {
                complete = false;
                continue;
            }
            let Some(&value) = stats.min_opt() else {
                complete = false;
                continue;
            };
            file_min = file_min.min(value);
            let Err(i) = minima[..n].binary_search(&value) else {
                continue;
            };
            if i == candidate.limit {
                continue;
            }
            n = (n + 1).min(candidate.limit);
            minima.copy_within(i..n - 1, i + 1);
            minima[i] = value;
        }
        if complete && track_files {
            if let Some((_, bound)) = files.last_mut() {
                *bound = Some(file_min);
            }
        }
    }
    if n < candidate.limit {
        return Ok(None);
    }
    let cutoff = minima[n - 1];
    let predicate = Expr::Column(candidate.key.clone()).lt_eq(lit(cutoff));
    let retained = files
        .iter()
        .filter(|(_, bound)| bound.is_none_or(|v| v <= cutoff));
    let count = retained.clone().count();
    let skipped = files.len() - count;
    let mut pruned_files = 0;
    if count > 0 && count <= 64 && skipped >= count {
        let provider = source_as_provider(&scan.source)?;
        if let Some(listing) = provider.downcast_ref::<ListingTable>() {
            let mut paths = Vec::with_capacity(count);
            for (path, _) in retained {
                let url = ListingTableUrl::parse(format!("memory://lamina/{path}"))?;
                if url.prefix() != *path {
                    break;
                }
                paths.push(url);
            }
            if paths.len() == count {
                let config = ListingTableConfig::new_with_multi_paths(paths)
                    .with_listing_options(listing.options().clone())
                    .with_schema(scan.source.schema());
                let mut narrowed = scan.clone();
                narrowed.source = provider_as_source(Arc::new(ListingTable::try_new(config)?));
                candidate.input = LogicalPlan::TableScan(narrowed);
                pruned_files = skipped;
            }
        }
    }
    Ok(Some((candidate.filter(predicate)?, cutoff, pruned_files)))
}
