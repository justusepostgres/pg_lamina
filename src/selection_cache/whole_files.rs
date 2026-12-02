//! Normalize a complete unordered byte-range scan to one task per immutable file.
use datafusion::physical_plan::ExecutionPlan;
use datafusion_datasource::{
    file_groups::FileGroup, file_scan_config::FileScanConfig, source::DataSourceExec,
    PartitionedFile,
};
use std::{collections::BTreeMap, sync::Arc};

fn complete(size: i64, ranges: &mut [(i64, i64)]) -> bool {
    if size <= 0 || ranges.is_empty() {
        return false;
    }
    ranges.sort_unstable();
    let mut end = 0;
    for &(start, next) in ranges.iter() {
        if start != end || next <= start || next > size {
            return false;
        }
        end = next;
    }
    end == size
}

pub fn normalize(scan: &DataSourceExec) -> Option<DataSourceExec> {
    let mut config = scan.data_source().downcast_ref::<FileScanConfig>()?.clone();
    if config.limit.is_some() || scan.properties().output_ordering().is_some() {
        return None;
    }
    let count = config.file_groups.iter().map(|g| g.len()).sum::<usize>();
    if count == 0 || count > 32768 || config.file_groups.is_empty() {
        return None;
    }
    if config
        .file_groups
        .iter()
        .flat_map(|g| g.iter())
        .all(|f| f.range.is_none())
    {
        return Some(scan.clone());
    }
    let mut files: BTreeMap<String, (PartitionedFile, Vec<(i64, i64)>)> = BTreeMap::new();
    for file in config.file_groups.iter().flat_map(|g| g.iter()) {
        if !file.extensions.is_empty()
            || !file.partition_values.is_empty()
            || file.arrow_schema.is_some()
            || file.ordering.is_some()
        {
            return None;
        }
        let size = i64::try_from(file.object_meta.size).ok()?;
        let range = file.range.as_ref().map_or((0, size), |r| (r.start, r.end));
        let entry = files
            .entry(file.object_meta.location.to_string())
            .or_insert_with(|| {
                // Range statistics must not become whole-file statistics.
                let mut whole = PartitionedFile::new_from_meta(file.object_meta.clone());
                whole.metadata_size_hint = file.metadata_size_hint;
                whole.table_reference = file.table_reference.clone();
                (whole, Vec::new())
            });
        if entry.0.object_meta != file.object_meta
            || entry.0.table_reference != file.table_reference
        {
            return None;
        }
        entry.1.push(range);
    }
    let mut groups = vec![Vec::new(); config.file_groups.len()];
    let mut bytes = vec![0u64; groups.len()];
    for (_, (file, mut ranges)) in files {
        if !complete(i64::try_from(file.object_meta.size).ok()?, &mut ranges) {
            return None;
        }
        let index = bytes.iter().enumerate().min_by_key(|(_, n)| **n)?.0;
        bytes[index] = bytes[index].checked_add(file.object_meta.size)?;
        groups[index].push(file);
    }
    config.file_groups = groups.into_iter().map(FileGroup::new).collect();
    Some(scan.clone().with_data_source(Arc::new(config)))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_exact_file_coverage_is_normalized() {
        assert!(complete(100, &mut [(50, 100), (0, 50)]));
        assert!(complete(100, &mut [(0, 100)]));
        for mut ranges in [
            vec![],
            vec![(0, 99)],
            vec![(1, 100)],
            vec![(0, 51), (50, 100)],
            vec![(0, 49), (50, 100)],
            vec![(0, 100), (0, 100)],
            vec![(-1, 100)],
            vec![(0, 101)],
            vec![(0, 0), (0, 100)],
        ] {
            assert!(!complete(100, &mut ranges), "{ranges:?}");
        }
    }
}
