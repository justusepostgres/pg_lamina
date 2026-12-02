//! Optional row-group ranges from the existing bounded metadata cache.
//! A missing/evicted footer always falls back to the original scan. No extra
//! reads or persistent offset cache are introduced by this transformation.
use datafusion::{
    common::{
        tree_node::{Transformed, TreeNode},
        Result,
    },
    datasource::physical_plan::{FileGroup, FileScanConfig, ParquetSource},
    execution::cache::cache_manager::FileMetadataCache,
    physical_plan::ExecutionPlan,
};
use datafusion_datasource::{file::FileSource, source::DataSourceExec};
use datafusion_datasource_parquet::metadata::CachedParquetMetaData;
use std::sync::Arc;

pub fn split(
    plan: Arc<dyn ExecutionPlan>,
    cache: &FileMetadataCache,
) -> Result<Arc<dyn ExecutionPlan>> {
    // Bound transient expansion too; oversized layouts retain ordinary scans.
    let mut remaining = 262_144usize;
    Ok(plan
        .transform_up(|node| {
            let Some(scan) = node.downcast_ref::<DataSourceExec>() else {
                return Ok(Transformed::no(node));
            };
            // Splitting drops per-file statistics, so the rebuilt source can no
            // longer prove non-overlap and preserve the ordering assumed by its
            // already-optimized parents. Retain native scans for ordered inputs.
            if scan.properties().output_ordering().is_some() {
                return Ok(Transformed::no(node));
            }
            let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
                return Ok(Transformed::no(node));
            };
            let Some(source) = config.file_source.downcast_ref::<ParquetSource>() else {
                return Ok(Transformed::no(node));
            };
            if config.limit.is_some() || source.filter().is_none() {
                return Ok(Transformed::no(node));
            }
            let mut changed = false;
            let mut config = config.clone();
            config.file_groups = config
                .file_groups
                .iter()
                .map(|group| {
                    let mut files = Vec::new();
                    for file in group.iter() {
                        let offsets = (|| {
                            if !file.extensions.is_empty()
                                || !file.partition_values.is_empty()
                                || file.arrow_schema.is_some()
                            {
                                return None;
                            }
                            let cached = cache.get(&file.object_meta.location)?;
                            if !cached.is_valid_for(&file.object_meta) {
                                return None;
                            }
                            let parquet = cached
                                .file_metadata
                                .as_any()
                                .downcast_ref::<CachedParquetMetaData>()?;
                            let metadata = parquet.parquet_metadata();
                            if !(2..=4096).contains(&metadata.num_row_groups())
                                || metadata.num_row_groups() > remaining
                            {
                                return None;
                            }
                            let mut starts = Vec::with_capacity(metadata.num_row_groups());
                            for group in metadata.row_groups() {
                                if group.num_columns() == 0 {
                                    return None;
                                }
                                let col = group.column(0);
                                let offset = col
                                    .dictionary_page_offset()
                                    .unwrap_or_else(|| col.data_page_offset());
                                if offset < 0 || offset as u64 >= file.object_meta.size {
                                    return None;
                                }
                                starts.push(offset);
                            }
                            if !starts.windows(2).all(|pair| pair[0] < pair[1]) {
                                return None;
                            }
                            Some(starts)
                        })();
                        let Some(offsets) = offsets else {
                            files.push(file.clone());
                            continue;
                        };
                        remaining -= offsets.len();
                        changed = true;
                        for offset in offsets {
                            if file
                                .range
                                .as_ref()
                                .is_some_and(|range| !range.contains(offset))
                            {
                                continue;
                            }
                            // Native Parquet range pruning uses column zero's first page.
                            // Keep row-group order; whole-file statistics cannot be copied
                            // onto each piece without multiplying estimated cardinality.
                            let mut piece = file.clone().with_range(offset, offset + 1);
                            piece.statistics = None;
                            files.push(piece);
                        }
                    }
                    FileGroup::new(files)
                })
                .collect();
            if !changed {
                return Ok(Transformed::no(node));
            }
            Ok(Transformed::yes(
                Arc::new(scan.clone().with_data_source(Arc::new(config))) as Arc<dyn ExecutionPlan>,
            ))
        })?
        .data)
}
