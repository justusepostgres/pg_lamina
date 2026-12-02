//! Immutable statistics associated with one snapshot-bound serialized plan.
//! Never retain execution nodes, predicates, or other mutable operator state.
use datafusion::{
    common::{
        heap_size::{DFHeapSize, DFHeapSizeCtx},
        tree_node::{Transformed, TreeNode},
        DataFusionError, Result, Statistics,
    },
    datasource::physical_plan::ParquetSource,
    physical_plan::ExecutionPlan,
};
use datafusion_datasource::{
    file_groups::FileGroup, file_scan_config::FileScanConfig, source::DataSourceExec,
};
use object_store::ObjectMeta;
use std::sync::Arc;

struct FileStats {
    meta: ObjectMeta,
    range: Option<(i64, i64)>,
    stats: Option<Arc<Statistics>>,
}
struct GroupStats {
    files: Vec<FileStats>,
    stats: Option<Arc<Statistics>>,
}
#[derive(Default)]
pub struct Sidecar {
    scans: Vec<Vec<GroupStats>>,
    pub accounted_bytes: usize,
}
fn mismatch() -> DataFusionError {
    DataFusionError::Plan("physical statistics sidecar identity/shape mismatch".into())
}

impl Sidecar {
    pub fn detach(plan: Arc<dyn ExecutionPlan>) -> Result<(Arc<dyn ExecutionPlan>, Self)> {
        let mut sidecar = Self::default();
        let mut heap = DFHeapSizeCtx::default();
        let plan = plan
            .transform_up(|node| {
                let Some(scan) = node.downcast_ref::<DataSourceExec>() else {
                    return Ok(Transformed::no(node));
                };
                let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
                    return Err(mismatch());
                };
                if config.file_source.downcast_ref::<ParquetSource>().is_none() {
                    return Err(mismatch());
                }
                let mut config = config.clone();
                let mut groups = Vec::new();
                let mut stripped = Vec::new();
                sidecar.accounted_bytes += 128;
                for group in &config.file_groups {
                    let stats = group.file_statistics(None).map(|s| Arc::new(s.clone()));
                    sidecar.accounted_bytes += 128 + stats.heap_size(&mut heap);
                    let mut retained = Vec::new();
                    let mut files = Vec::new();
                    for file in group.iter() {
                        if !file.extensions.is_empty() {
                            return Err(mismatch());
                        }
                        // Conservative fixed allowance covers vector capacity and
                        // owned metadata; statistics allocations are deduplicated.
                        sidecar.accounted_bytes += 512
                            + file.object_meta.location.as_ref().len()
                            + file.object_meta.e_tag.as_ref().map_or(0, String::len)
                            + file.object_meta.version.as_ref().map_or(0, String::len)
                            + file.statistics.heap_size(&mut heap);
                        retained.push(FileStats {
                            meta: file.object_meta.clone(),
                            range: file.range.as_ref().map(|r| (r.start, r.end)),
                            stats: file.statistics.clone(),
                        });
                        let mut file = file.clone();
                        file.statistics = None;
                        files.push(file);
                    }
                    groups.push(GroupStats {
                        files: retained,
                        stats,
                    });
                    stripped.push(FileGroup::new(files));
                }
                sidecar.scans.push(groups);
                config.file_groups = stripped;
                Ok(Transformed::yes(
                    Arc::new(scan.clone().with_data_source(Arc::new(config)))
                        as Arc<dyn ExecutionPlan>,
                ))
            })?
            .data;
        Ok((plan, sidecar))
    }

    pub fn restore(&self, plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let mut index = 0;
        let plan = plan
            .transform_up(|node| {
                let Some(scan) = node.downcast_ref::<DataSourceExec>() else {
                    return Ok(Transformed::no(node));
                };
                let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
                    return Err(mismatch());
                };
                let groups = self.scans.get(index).ok_or_else(mismatch)?;
                index += 1;
                if groups.len() != config.file_groups.len() {
                    return Err(mismatch());
                }
                let mut config = config.clone();
                let mut restored = Vec::new();
                for (group, saved) in config.file_groups.iter().zip(groups) {
                    if group.len() != saved.files.len() {
                        return Err(mismatch());
                    }
                    let mut files = Vec::new();
                    for (file, saved) in group.iter().zip(&saved.files) {
                        // DataFusion's PartitionedFile wire format drops ETag
                        // and version. Validate every field it preserves and
                        // reject conflicting tags if supplied, then rehydrate
                        // the omitted immutable metadata from this cache entry.
                        if file.object_meta.location != saved.meta.location
                            || file.object_meta.size != saved.meta.size
                            || file.object_meta.last_modified != saved.meta.last_modified
                            || (file.object_meta.e_tag.is_some()
                                && file.object_meta.e_tag != saved.meta.e_tag)
                            || (file.object_meta.version.is_some()
                                && file.object_meta.version != saved.meta.version)
                            || file.range.as_ref().map(|r| (r.start, r.end)) != saved.range
                        {
                            return Err(mismatch());
                        }
                        let mut file = file.clone();
                        file.object_meta.e_tag = saved.meta.e_tag.clone();
                        file.object_meta.version = saved.meta.version.clone();
                        file.statistics = saved.stats.clone();
                        files.push(file);
                    }
                    let group = FileGroup::new(files);
                    restored.push(match &saved.stats {
                        Some(stats) => group.with_statistics(stats.clone()),
                        None => group,
                    });
                }
                config.file_groups = restored;
                Ok(Transformed::yes(
                    Arc::new(scan.clone().with_data_source(Arc::new(config)))
                        as Arc<dyn ExecutionPlan>,
                ))
            })?
            .data;
        if index != self.scans.len() {
            return Err(mismatch());
        }
        Ok(plan)
    }
}
