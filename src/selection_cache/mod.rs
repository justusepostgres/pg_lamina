//! Bounded predicate selections owned by one visible PostgreSQL catalog.
mod admission;
mod cache;
pub mod decoded;
mod decoded_payload;
mod owned_capture;
mod owned_fused;
mod owned_stream;
mod pinned_selection;
mod policy;
mod positioned;
mod schema_id;
mod whole_files;

use crate::store::PgStore;
pub use cache::SelectionCache;
use datafusion::{
    common::{
        tree_node::{Transformed, TreeNode},
        Result,
    },
    execution::cache::cache_manager::FileMetadataCache,
    physical_plan::ExecutionPlan,
};
use datafusion_datasource::{file_scan_config::FileScanConfig, source::DataSourceExec};
use datafusion_datasource_parquet::metadata::CachedParquetMetaData;
use std::{collections::BTreeMap, sync::Arc};

thread_local! {
    // Old readers/captures and replacement catalogs share the backend cap.
    static BUDGET: Arc<cache::Budget> = cache::Budget::new(crate::DEFAULT_SELECTION_MB as usize * 1024 * 1024);
}
pub fn new_cache() -> Arc<SelectionCache> {
    BUDGET.with(|budget| SelectionCache::new(budget.clone()))
}

fn file_identity(meta: &object_store::ObjectMeta) -> Option<String> {
    serde_json::to_string(&(
        meta.location.as_ref(),
        meta.size,
        &meta.e_tag,
        &meta.version,
    ))
    .ok()
}

/// Count the rows in complete, previously captured selections. Only unwrap
/// operators that preserve cardinality. A residual filter or limit must decline.
pub fn selected_rows(
    mut plan: &dyn ExecutionPlan,
    store: &PgStore,
    cache: &SelectionCache,
) -> Option<usize> {
    use datafusion::physical_plan::{
        coalesce_partitions::CoalescePartitionsExec, projection::ProjectionExec,
        repartition::RepartitionExec,
    };
    while !plan.is::<DataSourceExec>() {
        if plan.fetch().is_some()
            || !(plan.is::<ProjectionExec>()
                || plan.is::<RepartitionExec>()
                || plan.is::<CoalescePartitionsExec>())
        {
            return None;
        }
        plan = plan.children().into_iter().next()?.as_ref();
    }
    let scan = whole_files::normalize(plan.downcast_ref::<DataSourceExec>()?)?;
    let config = scan.data_source().downcast_ref::<FileScanConfig>()?;
    if config.object_store_url.as_str().trim_end_matches('/') != "memory://lamina" {
        return None;
    }
    let predicate = admission::static_predicate_key(&scan)?;
    let mut key = cache::Key {
        file_identity: String::new(),
        predicate,
    };
    let mut total = 0usize;
    for file in config.file_groups.iter().flat_map(|g| g.iter()) {
        let meta = &file.object_meta;
        if store.segments.get(&meta.location)?.meta != *meta {
            return None;
        }
        key.file_identity = file_identity(meta)?;
        total = total.checked_add(cache.get(&key)?.mask().selected())?;
    }
    Some(total)
}

/// Limit selector expansion across the scan. Dense or fragmented files use
/// ordinary filtering, including when other files have a usable selector.
fn sparse_access(
    mask: &cache::mask::RowMask,
    rows: u64,
    metadata: &datafusion::parquet::file::metadata::ParquetMetaData,
    remaining_units: &mut usize,
) -> Option<datafusion_datasource_parquet::ParquetAccessPlan> {
    use datafusion::parquet::arrow::arrow_reader::{RowSelection, RowSelector};
    use datafusion_datasource_parquet::ParquetAccessPlan;
    if mask.rows() != usize::try_from(rows).ok()? || mask.selected() > mask.rows() / 64 {
        return None;
    }
    let units = mask.run_count().checked_add(metadata.num_row_groups())?;
    let remaining = remaining_units.checked_sub(units)?;
    let runs: Vec<_> = mask
        .runs()
        .map(|run| {
            if run.selected {
                RowSelector::select(run.rows)
            } else {
                RowSelector::skip(run.rows)
            }
        })
        .collect();
    let access = ParquetAccessPlan::try_new_from_overall_row_selection(
        RowSelection::from(runs),
        metadata.row_groups(),
    )
    .ok()?;
    *remaining_units = remaining;
    Some(access)
}

pub fn wrap(
    plan: Arc<dyn ExecutionPlan>,
    store: &PgStore,
    metadata: &FileMetadataCache,
    cache: Arc<SelectionCache>,
    prefer_cached_counts: bool,
    decoded: Option<Arc<decoded::Registry>>,
) -> Result<(Arc<dyn ExecutionPlan>, serde_json::Value)> {
    let limit = cache.limit();
    if policy::bypass_raw_topk(plan.as_ref()) {
        return Ok((
            plan,
            serde_json::json!({
                "reuse_files": 0, "capture_scans": 0, "count_scan_bypasses": 0,
                "limit_bytes": limit, "bypass_reason": "raw_topk"
            }),
        ));
    }
    let mut conjunct_files = 0;
    let (mut reuse_files, mut capture_scans, mut count_scan_bypasses) = (0usize, 0usize, 0usize);
    let plan = plan
        .transform_up(|node| {
            let Some(scan) = node.downcast_ref::<DataSourceExec>() else {
                return Ok(Transformed::no(node.clone()));
            };
            // Count-only caching retains counts. With that option off, captured
            // row positions can also prune later scans of the same files.
            if prefer_cached_counts && scan.schema().fields().is_empty() {
                count_scan_bypasses += 1;
                return Ok(Transformed::no(node.clone()));
            }
            let Some(normalized) = whole_files::normalize(scan) else {
                return Ok(Transformed::no(node.clone()));
            };
            let scan = &normalized;
            let Some(predicate) = admission::predicate_key(scan) else {
                return Ok(Transformed::no(node.clone()));
            };
            let config = scan.data_source().downcast_ref::<FileScanConfig>().unwrap();
            if config.object_store_url.as_str().trim_end_matches('/') != "memory://lamina" {
                return Ok(Transformed::no(node.clone()));
            }
            let files = config.file_groups.iter().map(|g| g.len()).sum::<usize>();
            if files
                .checked_mul(predicate.len().saturating_add(2048))
                .is_none_or(|n| n > limit)
            {
                return Ok(Transformed::no(node.clone()));
            }
            let mut identities = Vec::with_capacity(files);
            let mut selections = Vec::with_capacity(config.file_groups.len());
            let like = admission::required_like(scan);
            let mut access = BTreeMap::new();
            let mut remaining_units = 65536usize;
            let mut all_cached = true;
            for group in &config.file_groups {
                let mut pinned = Vec::with_capacity(group.len());
                for file in group.iter() {
                    let path = &file.object_meta.location;
                    let Some(segment) = store.segments.get(path) else {
                        return Ok(Transformed::no(node.clone()));
                    };
                    if file.object_meta != segment.meta {
                        return Ok(Transformed::no(node.clone()));
                    }
                    let Some(file_identity) = file_identity(&file.object_meta) else {
                        return Ok(Transformed::no(node.clone()));
                    };
                    let key = cache::Key {
                        file_identity,
                        predicate: predicate.clone(),
                    };

                    let mask = cache.get(&key);
                    // A completed empty mask belongs to this immutable file in
                    // the current snapshot. No Parquet row groups will be read.
                    if let Some(empty) = mask.as_ref().filter(|m| m.mask().selected() == 0) {
                        identities.push((key, empty.mask().rows() as u64));
                        pinned.push(None);
                        continue;
                    }
                    let Some(entry) = metadata.get(path) else {
                        return Ok(Transformed::no(node.clone()));
                    };
                    if !entry.is_valid_for(&segment.meta) {
                        return Ok(Transformed::no(node.clone()));
                    }
                    let Some(parquet) = entry
                        .file_metadata
                        .as_any()
                        .downcast_ref::<CachedParquetMetaData>()
                    else {
                        return Ok(Transformed::no(node.clone()));
                    };
                    let parquet = parquet.parquet_metadata().clone();
                    let Ok(count) = u64::try_from(parquet.file_metadata().num_rows()) else {
                        return Ok(Transformed::no(node.clone()));
                    };
                    if let Some(mask) = mask {
                        if usize::try_from(count).ok() != Some(mask.mask().rows()) {
                            return Ok(Transformed::no(node.clone()));
                        }
                        pinned.push(Some(pinned_selection::Selection {
                            mask,
                            metadata: parquet,
                            decoded: None,
                        }));
                    } else {
                        all_cached = false;
                        if let Some(term) = &like {
                            let subkey = cache::Key {
                                file_identity: key.file_identity.clone(),
                                predicate: term.clone(),
                            };
                            if let Some(plan) = cache.get(&subkey).and_then(|entry| {
                                sparse_access(entry.mask(), count, &parquet, &mut remaining_units)
                            }) {
                                access.insert(path.to_string(), plan);
                            }
                        }
                    }
                    identities.push((key, count));
                }
                selections.push(pinned);
            }
            if identities.is_empty() {
                return Ok(Transformed::no(node.clone()));
            }
            if all_cached {
                let Some(unfiltered) = admission::for_reuse(scan) else {
                    return Ok(Transformed::no(node.clone()));
                };
                if let Some(registry) = decoded.as_ref().filter(|_| {
                    !unfiltered.schema().fields().is_empty()
                        && decoded::projection(&unfiltered).is_some()
                }) {
                    let output = unfiltered.schema();
                    let mut prepared = false;
                    for ((key, _), selection) in
                        identities.iter().zip(selections.iter_mut().flatten())
                    {
                        let Some(selection) = selection else { continue };
                        let selected = selection.mask.mask().selected();
                        if decoded_payload::rows_fit(&output, selected) {
                            if !prepared {
                                registry.prepare_predicate(&predicate);
                                prepared = true;
                            }
                            selection.decoded = registry.owner(key);
                        }
                    }
                }
                let Ok(replacement) = pinned_selection::LazySelectionExec::new(
                    unfiltered,
                    selections,
                    Arc::new(pinned_selection::Usage::default()),
                ) else {
                    return Ok(Transformed::no(node.clone()));
                };
                reuse_files += identities.len();
                return Ok(Transformed::yes(
                    Arc::new(replacement) as Arc<dyn ExecutionPlan>
                ));
            }
            let Some(capture_scan) = admission::for_capture(scan) else {
                return Ok(Transformed::no(node.clone()));
            };
            let Ok(positioned) = positioned::positioned(&capture_scan) else {
                return Ok(Transformed::no(node.clone()));
            };
            if !cache.prepare(identities.iter().map(|(key, count)| (key, *count))) {
                return Ok(Transformed::no(node.clone()));
            }
            // Only capture needs maps keyed by path. On replay the selections
            // and identities are already in exactly the scan's file order.
            let mut rows = BTreeMap::new();
            let mut keys = BTreeMap::new();
            for (file, (key, count)) in config
                .file_groups
                .iter()
                .flat_map(|g| g.iter())
                .zip(identities)
            {
                let path = file.object_meta.location.to_string();
                rows.insert(path.clone(), count);
                keys.insert(path, key);
            }
            let constrained = access.len();
            let Ok(replacement) = owned_fused::OwnedCaptureExec::new(
                capture_scan,
                positioned,
                rows,
                cache.clone(),
                keys,
                access,
            ) else {
                return Ok(Transformed::no(node.clone()));
            };
            conjunct_files += constrained;
            capture_scans += 1;
            Ok(Transformed::yes(
                Arc::new(replacement) as Arc<dyn ExecutionPlan>
            ))
        })?
        .data;
    Ok((
        plan,
        serde_json::json!({"reuse_files":reuse_files,"conjunct_files":conjunct_files,"capture_scans":capture_scans,"count_scan_bypasses":count_scan_bypasses,"limit_bytes":limit}),
    ))
}

/// Preserve scan options while letting each reader supply only its own file.
fn single_file_template(config: &FileScanConfig) -> Arc<FileScanConfig> {
    let mut template = config.clone();
    template.file_groups = Vec::new();
    Arc::new(template)
}
