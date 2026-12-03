//! Transactional table compaction: bounded global sort/merge, fresh whole-table
//! summary rebuilding, and PK-safe atomic replacement in `lamina.segments`.
use std::{
    collections::{BTreeMap, HashMap},
    hash::Hash,
    sync::{mpsc, Arc},
};

use datafusion::{
    arrow::{
        array::{ArrayRef, Int16Array, Int32Array, Int64Array, StringArray},
        datatypes::{DataType, Schema, TimeUnit},
        record_batch::RecordBatch,
    },
    common::Column,
    datasource::{
        file_format::{parquet::ParquetFormat, FileFormat},
        listing::{ListingTable, ListingTableConfig, ListingTableUrl, PartitionedFile},
        physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource},
    },
    execution::{
        memory_pool::FairSpillPool, object_store::ObjectStoreUrl, options::ReadOptions,
        runtime_env::RuntimeEnvBuilder,
    },
    parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader},
    physical_plan::SendableRecordBatchStream,
    prelude::*,
};
use futures::StreamExt;
use object_store::path::Path;
use pgrx::prelude::*;

use crate::{
    append,
    convert::{
        self,
        config::TableConfig,
        schema,
        writer::{SegmentWriterPipeline, SummaryVocabularies},
        Result, SORT_COLUMNS_METADATA,
    },
    engine,
    store::{Event, PgStore},
};

const SAMPLE_CAPACITY: usize = 2048;
const SAMPLE_TARGET_ROWS: i64 = 1_048_576;
const FALLBACK_NON_NULL_LIMIT: usize = 16_384;
const MAX_WORD_BYTES: usize = 512;
const MAX_VOCAB_CANDIDATES: usize = 128;

type AsyncError = Box<dyn std::error::Error + Send + Sync>;

struct AbortOnDrop(tokio::task::JoinHandle<()>);
impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Bounded O(1)-memory Misra-Gries heavy-hitter tracker for exact vocabulary keys.
#[derive(Debug)]
pub(crate) struct HeavyHitters<K: Eq + Hash> {
    counts: HashMap<K, u64, ahash::RandomState>,
    capacity: usize,
    decrements: u64,
}

impl<K: Eq + Hash + Ord> HeavyHitters<K> {
    pub(crate) fn new(capacity: usize) -> Self {
        let cap = capacity.max(1);
        let mut counts = HashMap::with_hasher(ahash::RandomState::new());
        counts.reserve(cap);
        Self {
            counts,
            capacity: cap,
            decrements: 0,
        }
    }

    pub(crate) fn observe(&mut self, key: K) {
        if let Some(count) = self.counts.get_mut(&key) {
            *count += 1;
        } else if self.counts.len() < self.capacity {
            self.counts.insert(key, 1);
        } else {
            self.decrements += 1;
            self.counts.retain(|_, count| {
                *count -= 1;
                *count > 0
            });
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.counts.is_empty()
    }

    pub(crate) fn into_top_k(self, k: usize) -> Vec<K> {
        let mut entries: Vec<(K, u64)> = self.counts.into_iter().collect();
        entries.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        entries.truncate(k);
        entries.into_iter().map(|(key, _)| key).collect()
    }
}

#[derive(Debug, Clone)]
struct SegmentSampleInfo {
    location: Path,
    num_rows: i64,
}

fn select_strided_segments(
    segments: &[SegmentSampleInfo],
    total_rows: i64,
    target_rows: i64,
) -> (Vec<Path>, usize) {
    let non_empty: Vec<&SegmentSampleInfo> = segments.iter().filter(|s| s.num_rows > 0).collect();
    if non_empty.is_empty() || total_rows <= 0 || target_rows <= 0 {
        return (Vec::new(), 1);
    }
    if total_rows <= target_rows {
        return (non_empty.iter().map(|s| s.location.clone()).collect(), 1);
    }

    let fraction = (target_rows as f64 / total_rows as f64).min(1.0);
    let target_f = target_rows as f64;
    let mut budget = 0.0f64;
    let mut selected = Vec::new();
    let mut selected_rows: i64 = 0;

    for seg in &non_empty {
        let threshold = (seg.num_rows as f64).min(target_f);
        budget += (seg.num_rows as f64) * fraction;
        if budget >= threshold {
            budget -= threshold;
            selected.push(seg.location.clone());
            selected_rows = selected_rows.saturating_add(seg.num_rows);
        }
    }

    if selected.is_empty() {
        let mid = non_empty[non_empty.len() / 2];
        selected.push(mid.location.clone());
        selected_rows = mid.num_rows;
    }

    let row_stride = if selected_rows > target_rows {
        usize::try_from((selected_rows / target_rows).max(1)).unwrap_or(1)
    } else {
        1
    };
    (selected, row_stride)
}

fn observe_text_array(
    array: &ArrayRef,
    hitters: &mut HeavyHitters<String>,
    stride: usize,
    row_cursor: &mut usize,
) -> std::result::Result<(), AsyncError> {
    let values = array
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or("expected Utf8 column during compaction vocabulary sampling")?;
    for val in values.iter() {
        let take = (*row_cursor).is_multiple_of(stride);
        *row_cursor = row_cursor.wrapping_add(1);
        if take {
            if let Some(s) = val {
                if s.len() <= MAX_WORD_BYTES {
                    hitters.observe(s.to_owned());
                }
            }
        }
    }
    Ok(())
}

fn observe_integer_array(
    array: &ArrayRef,
    hitters: &mut HeavyHitters<i64>,
    stride: usize,
    row_cursor: &mut usize,
) -> std::result::Result<(), AsyncError> {
    if let Some(values) = array.as_any().downcast_ref::<Int64Array>() {
        for val in values.iter() {
            let take = (*row_cursor).is_multiple_of(stride);
            *row_cursor = row_cursor.wrapping_add(1);
            if take {
                if let Some(v) = val {
                    hitters.observe(v);
                }
            }
        }
    } else if let Some(values) = array.as_any().downcast_ref::<Int32Array>() {
        for val in values.iter() {
            let take = (*row_cursor).is_multiple_of(stride);
            *row_cursor = row_cursor.wrapping_add(1);
            if take {
                if let Some(v) = val {
                    hitters.observe(i64::from(v));
                }
            }
        }
    } else if let Some(values) = array.as_any().downcast_ref::<Int16Array>() {
        for val in values.iter() {
            let take = (*row_cursor).is_multiple_of(stride);
            *row_cursor = row_cursor.wrapping_add(1);
            if take {
                if let Some(v) = val {
                    hitters.observe(i64::from(v));
                }
            }
        }
    } else {
        return Err("expected signed integer column during compaction vocabulary sampling".into());
    }
    Ok(())
}

struct CompactionSpec {
    table: append::LockedTable,
    sort_keys: Vec<String>,
    config: TableConfig,
    parquet_schema: Schema,
}

fn resolve_compaction_spec(destination: &str) -> Result<CompactionSpec> {
    if !schema::valid_name(destination) {
        return Err("destination must be a lowercase identifier of at most 63 bytes".into());
    }
    let table = append::lock_table_row(destination)?;

    let (sort_keys, config, parquet_schema) = match (
        table.source_schema.as_ref(),
        table.config.as_ref(),
    ) {
        (Some(schema_json), Some(config_json)) => {
            let expected_columns = schema::source_schema_from_json(schema_json)?;
            let source_arrow_schema = schema::source_arrow_schema(&expected_columns)?;
            let config = TableConfig::from_json(config_json)?;
            let sort_keys = table.sort_keys.clone().unwrap_or_default();
            let target = schema::build_target_schemas(&source_arrow_schema, &config, &sort_keys)?;
            SegmentWriterPipeline::validate_config(
                &source_arrow_schema,
                &target.parquet_schema,
                &config,
            )?;
            (sort_keys, config, target.parquet_schema)
        }
        _ => {
            let (seg0_meta, seg0_schema) = append::read_segment_zero_parquet_metadata(table.id)?
                .ok_or("cannot compact legacy table without segment 0")?;
            let (sort_keys, config, derived_length_cols) =
                append::reconstruct_legacy_metadata_from_segment(&seg0_meta, &seg0_schema)?;

            let mut seen = std::collections::BTreeSet::new();
            for key in &sort_keys {
                if !seen.insert(key) {
                    return Err(format!("duplicate sort key: {key}").into());
                }
                let field = seg0_schema.field_with_name(key)?;
                if !matches!(
                    field.data_type(),
                    DataType::Boolean
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                        | DataType::Date32
                        | DataType::Timestamp(TimeUnit::Microsecond, None)
                        | DataType::Utf8
                ) {
                    return Err(format!(
                            "unsupported sort key type for {key}; floating point sort keys are not supported"
                        )
                        .into());
                }
            }

            let legacy_source_fields: Vec<_> = seg0_schema
                .fields()
                .iter()
                .filter(|f| !derived_length_cols.contains(f.name()))
                .cloned()
                .collect();
            let legacy_source_schema = Schema::new(legacy_source_fields);

            let mut clean_metadata = HashMap::new();
            if !sort_keys.is_empty() {
                clean_metadata.insert(
                    SORT_COLUMNS_METADATA.to_owned(),
                    serde_json::to_string(&sort_keys)?,
                );
            }
            let clean_parquet_schema =
                Schema::new(seg0_schema.fields().to_vec()).with_metadata(clean_metadata);

            SegmentWriterPipeline::validate_config(
                &legacy_source_schema,
                &clean_parquet_schema,
                &config,
            )?;
            (sort_keys, config, clean_parquet_schema)
        }
    };

    Ok(CompactionSpec {
        table,
        sort_keys,
        config,
        parquet_schema,
    })
}

fn decode_segment_metadata_with_reader<F>(
    segment: &crate::store::Segment,
    read_range: &mut F,
) -> Result<ParquetMetaData>
where
    F: FnMut(i64, i32, i32, std::ops::Range<u64>) -> Result<bytes::Bytes>,
{
    let tail = &segment.tail;
    if tail.len() < 8 || &tail[tail.len() - 4..] != b"PAR1" {
        return Err(format!("segment {} has invalid Parquet trailer", segment.ordinal).into());
    }
    let footer_len = u32::from_le_bytes(tail[tail.len() - 8..tail.len() - 4].try_into()?) as usize;
    let total_len = i64::try_from(segment.meta.size)?;
    let footer_end = total_len
        .checked_sub(8)
        .ok_or("segment shorter than Parquet trailer")?;
    let footer_start = footer_end
        .checked_sub(footer_len as i64)
        .ok_or("segment Parquet footer length exceeds segment size")?;
    if footer_len + 8 <= tail.len() {
        let footer_bytes = &tail[tail.len() - 8 - footer_len..tail.len() - 8];
        Ok(ParquetMetaDataReader::decode_metadata(footer_bytes)?)
    } else {
        let owned_footer = read_range(
            segment.table_id,
            segment.ordinal,
            1,
            footer_start as u64..footer_end as u64,
        )?;
        if owned_footer.len() != footer_len {
            return Err("truncated Parquet footer in segment".into());
        }
        Ok(ParquetMetaDataReader::decode_metadata(&owned_footer)?)
    }
}

fn inspect_segment_map_with_reader<F>(
    segments: &BTreeMap<Path, crate::store::Segment>,
    mut read_range: F,
) -> Result<(i64, Vec<SegmentSampleInfo>)>
where
    F: FnMut(i64, i32, i32, std::ops::Range<u64>) -> Result<bytes::Bytes>,
{
    let mut ordered: Vec<&crate::store::Segment> = segments.values().collect();
    ordered.sort_unstable_by_key(|s| s.ordinal);
    let mut total_rows: i64 = 0;
    let mut infos = Vec::with_capacity(ordered.len());
    for segment in ordered {
        if segment.ordinal < 0 {
            return Err(format!(
                "cannot compact table with negative segment ordinal {}",
                segment.ordinal
            )
            .into());
        }
        let seg_rows = if let Some(rows) = segment.row_count {
            rows
        } else {
            let meta = decode_segment_metadata_with_reader(segment, &mut read_range)?;
            meta.file_metadata().num_rows()
        };
        if seg_rows < 0 {
            return Err("invalid negative segment row count in Parquet footer".into());
        }
        total_rows = total_rows
            .checked_add(seg_rows)
            .ok_or("total compacted row count overflow")?;
        infos.push(SegmentSampleInfo {
            location: segment.meta.location.clone(),
            num_rows: seg_rows,
        });
    }
    Ok((total_rows, infos))
}

fn inspect_segments(catalog: &engine::Catalog) -> Result<(i64, Vec<SegmentSampleInfo>)> {
    inspect_segment_map_with_reader(&catalog.segments, engine::read_range)
}

fn check_interrupts(task: &mut Option<AbortOnDrop>, runtime: &mut Option<tokio::runtime::Runtime>) {
    if unsafe { pg_sys::InterruptPending != 0 } {
        drop(task.take());
        drop(runtime.take());
        pgrx::check_for_interrupts();
    }
}

fn atomic_swap_segments(table_id: i64, written: i64) -> Result<()> {
    Spi::run_with_args(
        "DELETE FROM lamina.segments WHERE table_id = $1 AND ordinal >= 0",
        &[table_id.into()],
    )?;
    Spi::run_with_args(
        "UPDATE lamina.segments SET ordinal = -ordinal - 1 WHERE table_id = $1 AND ordinal < 0",
        &[table_id.into()],
    )?;
    Spi::run_with_args(
        "UPDATE lamina.tables SET row_count = $1 WHERE id = $2",
        &[written.into(), table_id.into()],
    )?;
    Ok(())
}

const MIN_BYTES_PER_SORT_PARTITION: usize = 32 * 1024 * 1024;
const LOW_MEMORY_BATCH_CAP: usize = 8192;
const MIN_SPILL_RESERVATION_BYTES: usize = 64 * 1024;
const MIN_MEMORY_FOR_BATCH_CAP_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CompactionTuning {
    pub(crate) target_partitions: usize,
    pub(crate) batch_size: usize,
    pub(crate) sort_spill_reservation_bytes: usize,
    pub(crate) sort_in_place_threshold_bytes: usize,
}

pub(crate) fn compaction_execution_tuning(
    memory_limit_bytes: usize,
    workers: usize,
    batch_size: usize,
    has_sort_keys: bool,
    default_spill_reservation_bytes: usize,
    default_in_place_threshold_bytes: usize,
) -> CompactionTuning {
    let workers = workers.max(1);
    let batch_size = batch_size.max(1);
    if !has_sort_keys {
        return CompactionTuning {
            target_partitions: workers,
            batch_size,
            sort_spill_reservation_bytes: default_spill_reservation_bytes,
            sort_in_place_threshold_bytes: default_in_place_threshold_bytes,
        };
    }

    let max_sort_partitions = (memory_limit_bytes / MIN_BYTES_PER_SORT_PARTITION).max(1);
    let target_partitions = workers.min(max_sort_partitions);
    let per_partition_budget = memory_limit_bytes / target_partitions;

    let min_spill = MIN_SPILL_RESERVATION_BYTES.min(default_spill_reservation_bytes);
    let sort_spill_reservation_bytes =
        (per_partition_budget / 4).clamp(min_spill, default_spill_reservation_bytes);

    let min_in_place = MIN_SPILL_RESERVATION_BYTES.min(default_in_place_threshold_bytes);
    let sort_in_place_threshold_bytes =
        (per_partition_budget / 8).clamp(min_in_place, default_in_place_threshold_bytes);

    let batch_size = if per_partition_budget <= MIN_BYTES_PER_SORT_PARTITION
        && memory_limit_bytes >= MIN_MEMORY_FOR_BATCH_CAP_BYTES
    {
        batch_size.min(LOW_MEMORY_BATCH_CAP)
    } else {
        batch_size
    };

    CompactionTuning {
        target_partitions,
        batch_size,
        sort_spill_reservation_bytes,
        sort_in_place_threshold_bytes,
    }
}

async fn setup_compaction_context(
    destination: &str,
    store: &Arc<PgStore>,
    parquet_schema: &Schema,
    sort_keys: &[String],
) -> std::result::Result<SessionContext, AsyncError> {
    let memory_limit_bytes = crate::MEMORY_LIMIT_MB.get() as usize * 1024 * 1024;
    let workers = crate::QUERY_WORKERS.get() as usize;
    let batch_size = crate::BATCH_SIZE.get() as usize;
    let packed_spill_sort = crate::PACKED_SPILL_SORT.get();
    setup_compaction_context_with_options(
        destination,
        store.clone(),
        parquet_schema,
        sort_keys,
        memory_limit_bytes,
        workers,
        batch_size,
        packed_spill_sort,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn setup_compaction_context_with_options(
    destination: &str,
    store: Arc<dyn object_store::ObjectStore>,
    parquet_schema: &Schema,
    sort_keys: &[String],
    memory_limit_bytes: usize,
    workers: usize,
    batch_size: usize,
    packed_spill_sort: bool,
) -> std::result::Result<SessionContext, AsyncError> {
    let memory_pool = engine::execution_pool(FairSpillPool::new(memory_limit_bytes));
    let environment = RuntimeEnvBuilder::new()
        .with_memory_pool(memory_pool)
        .build()?;
    environment.register_object_store(&url::Url::parse("memory://lamina")?, store);

    let mut config = SessionConfig::new();
    let tuning = compaction_execution_tuning(
        memory_limit_bytes,
        workers,
        batch_size,
        !sort_keys.is_empty(),
        config.options().execution.sort_spill_reservation_bytes,
        config.options().execution.sort_in_place_threshold_bytes,
    );
    config = config
        .with_target_partitions(tuning.target_partitions)
        .with_batch_size(tuning.batch_size);
    config.options_mut().execution.sort_spill_reservation_bytes =
        tuning.sort_spill_reservation_bytes;
    config.options_mut().execution.sort_in_place_threshold_bytes =
        tuning.sort_in_place_threshold_bytes;
    config
        .options_mut()
        .extensions
        .insert(datafusion::physical_plan::sorts::packed::PackedSortConfig::new(packed_spill_sort));
    config
        .options_mut()
        .execution
        .split_file_groups_by_statistics = true;
    config.options_mut().execution.parquet.metadata_size_hint = Some(8192);
    config.options_mut().execution.parquet.skip_metadata = false;
    config
        .options_mut()
        .execution
        .parquet
        .schema_force_view_types = false;

    let ctx = SessionContext::new_with_config_rt(config, Arc::new(environment));
    let state = ctx.state();
    let mut rules = vec![Arc::new(engine::ValidateNullsLastMultiFileGroup)
        as Arc<
            dyn datafusion::physical_optimizer::PhysicalOptimizerRule + Send + Sync,
        >];
    rules.extend(state.physical_optimizers().iter().cloned());
    let state = datafusion::execution::session_state::SessionStateBuilder::new_from_existing(state)
        .with_physical_optimizer_rules(rules)
        .build();
    let ctx = SessionContext::new_with_state(state);

    let path = ListingTableUrl::parse(format!("memory://lamina/{destination}/"))?;
    let mut listing_options = ParquetReadOptions::default()
        .to_listing_options(&ctx.copied_config(), ctx.copied_table_options());
    if !sort_keys.is_empty() {
        let ordering = sort_keys
            .iter()
            .map(|key| Expr::Column(Column::from_name(key)).sort(true, false))
            .collect();
        listing_options = listing_options.with_file_sort_order(vec![ordering]);
    }
    let table = ListingTable::try_new(
        ListingTableConfig::new(path)
            .with_listing_options(listing_options)
            .with_schema(Arc::new(parquet_schema.clone())),
    )?;
    ctx.register_table(destination, Arc::new(table))?;
    Ok(ctx)
}

async fn open_unsorted_compaction_stream(
    ctx: &SessionContext,
    store: &PgStore,
    parquet_schema: Arc<Schema>,
) -> std::result::Result<SendableRecordBatchStream, AsyncError> {
    let mut ordered: Vec<&crate::store::Segment> = store.segments.values().collect();
    ordered.sort_unstable_by_key(|s| s.ordinal);
    let files: Vec<PartitionedFile> = ordered
        .into_iter()
        .map(|s| PartitionedFile::new_from_meta(s.meta.clone()))
        .collect();
    let scan_config = FileScanConfigBuilder::new(
        ObjectStoreUrl::parse("memory://lamina")?,
        Arc::new(ParquetSource::new(parquet_schema)),
    )
    .with_file_group(FileGroup::new(files))
    .with_preserve_order(true)
    .with_batch_size(Some(ctx.copied_config().batch_size()))
    .build();
    let plan = ParquetFormat::new()
        .with_options(ctx.copied_table_options().parquet)
        .create_physical_plan(&ctx.state(), scan_config)
        .await?;
    Ok(plan.execute(0, ctx.task_ctx())?)
}

async fn sample_vocabularies_async(
    ctx: &SessionContext,
    destination: &str,
    parquet_schema: &Schema,
    config: &TableConfig,
    segment_infos: &[SegmentSampleInfo],
    pre_compaction_total_rows: i64,
) -> std::result::Result<SummaryVocabularies, AsyncError> {
    let freq_col = config.frequency_column.clone();
    let text_len_key_col = config
        .frequent_text_lengths
        .as_ref()
        .map(|[key, _]| key.clone());
    let int_cols = config.integer_frequency_columns.clone();

    if freq_col.is_none() && text_len_key_col.is_none() && int_cols.is_empty() {
        return Ok(SummaryVocabularies::default());
    }

    let mut text_cols: Vec<String> = Vec::new();
    if let Some(c) = &freq_col {
        text_cols.push(c.clone());
    }
    if let Some(c) = &text_len_key_col {
        if !text_cols.contains(c) {
            text_cols.push(c.clone());
        }
    }

    let mut proj_cols: Vec<String> = text_cols.clone();
    for c in &int_cols {
        if !proj_cols.contains(c) {
            proj_cols.push(c.clone());
        }
    }
    let proj_refs: Vec<&str> = proj_cols.iter().map(String::as_str).collect();

    let (sample_df, row_stride) = if pre_compaction_total_rows <= SAMPLE_TARGET_ROWS {
        (ctx.table(destination).await?.select_columns(&proj_refs)?, 1)
    } else {
        let (sampled_paths, stride) =
            select_strided_segments(segment_infos, pre_compaction_total_rows, SAMPLE_TARGET_ROWS);
        let urls = sampled_paths
            .into_iter()
            .map(|p| ListingTableUrl::parse(format!("memory://lamina/{p}")))
            .collect::<datafusion::common::Result<Vec<_>>>()?;
        let listing_options = ParquetReadOptions::default()
            .to_listing_options(&ctx.copied_config(), ctx.copied_table_options());
        let sample_table = ListingTable::try_new(
            ListingTableConfig::new_with_multi_paths(urls)
                .with_listing_options(listing_options)
                .with_schema(Arc::new(parquet_schema.clone())),
        )?;
        let sample_name = "__lamina_compact_sample";
        let _ = ctx.deregister_table(sample_name);
        ctx.register_table(sample_name, Arc::new(sample_table))?;
        let df = ctx.table(sample_name).await?.select_columns(&proj_refs)?;
        (df, stride)
    };

    let mut text_hitters: Vec<HeavyHitters<String>> = (0..text_cols.len())
        .map(|_| HeavyHitters::new(SAMPLE_CAPACITY))
        .collect();
    let mut text_cursors = vec![0usize; text_cols.len()];
    let mut int_hitters: Vec<HeavyHitters<i64>> = (0..int_cols.len())
        .map(|_| HeavyHitters::new(SAMPLE_CAPACITY))
        .collect();
    let mut int_cursors = vec![0usize; int_cols.len()];

    let text_indices: Vec<usize> = text_cols
        .iter()
        .map(|c| {
            proj_cols
                .iter()
                .position(|p| p == c)
                .expect("projected column must exist")
        })
        .collect();
    let int_indices: Vec<usize> = int_cols
        .iter()
        .map(|c| {
            proj_cols
                .iter()
                .position(|p| p == c)
                .expect("projected column must exist")
        })
        .collect();

    let mut stream = sample_df.execute_stream().await?;
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        if batch.num_rows() == 0 {
            continue;
        }
        for (slot, &col_idx) in text_indices.iter().enumerate() {
            observe_text_array(
                batch.column(col_idx),
                &mut text_hitters[slot],
                row_stride,
                &mut text_cursors[slot],
            )?;
        }
        for (slot, &col_idx) in int_indices.iter().enumerate() {
            observe_integer_array(
                batch.column(col_idx),
                &mut int_hitters[slot],
                row_stride,
                &mut int_cursors[slot],
            )?;
        }
    }
    let _ = ctx.deregister_table("__lamina_compact_sample");

    // LIMIT 16_384 non-null fallback for any column that returned empty on strided sampling.
    if pre_compaction_total_rows > SAMPLE_TARGET_ROWS {
        for (slot, col_name) in text_cols.iter().enumerate() {
            if !text_hitters[slot].is_empty() {
                continue;
            }
            let filter = col(Column::from_name(col_name)).is_not_null().and(
                octet_length(col(Column::from_name(col_name))).lt_eq(lit(MAX_WORD_BYTES as i32)),
            );
            let fallback_df = ctx
                .table(destination)
                .await?
                .select(vec![col(Column::from_name(col_name))])?
                .filter(filter)?
                .limit(0, Some(FALLBACK_NON_NULL_LIMIT))?;
            let mut fallback_stream = fallback_df.execute_stream().await?;
            let mut cursor = 0usize;
            while let Some(batch) = fallback_stream.next().await {
                let batch = batch?;
                if batch.num_rows() == 0 {
                    continue;
                }
                observe_text_array(batch.column(0), &mut text_hitters[slot], 1, &mut cursor)?;
            }
        }
        for (slot, col_name) in int_cols.iter().enumerate() {
            if !int_hitters[slot].is_empty() {
                continue;
            }
            let fallback_df = ctx
                .table(destination)
                .await?
                .select(vec![col(Column::from_name(col_name))])?
                .filter(col(Column::from_name(col_name)).is_not_null())?
                .limit(0, Some(FALLBACK_NON_NULL_LIMIT))?;
            let mut fallback_stream = fallback_df.execute_stream().await?;
            let mut cursor = 0usize;
            while let Some(batch) = fallback_stream.next().await {
                let batch = batch?;
                if batch.num_rows() == 0 {
                    continue;
                }
                observe_integer_array(batch.column(0), &mut int_hitters[slot], 1, &mut cursor)?;
            }
        }
    }

    let text_results: Vec<Vec<String>> = text_hitters
        .into_iter()
        .map(|h| h.into_top_k(MAX_VOCAB_CANDIDATES))
        .collect();

    let frequency_words = freq_col
        .as_ref()
        .and_then(|name| text_cols.iter().position(|c| c == name))
        .map(|idx| text_results[idx].clone())
        .unwrap_or_default();
    let frequent_text_words = text_len_key_col
        .as_ref()
        .and_then(|name| text_cols.iter().position(|c| c == name))
        .map(|idx| text_results[idx].clone())
        .unwrap_or_default();
    let integer_keys = int_hitters
        .into_iter()
        .map(|h| h.into_top_k(MAX_VOCAB_CANDIDATES))
        .collect();

    Ok(SummaryVocabularies {
        frequency_words,
        integer_keys,
        frequent_text_words,
    })
}

fn needs_sampling(config: &TableConfig) -> bool {
    config.frequency_column.is_some()
        || config.frequent_text_lengths.is_some()
        || !config.integer_frequency_columns.is_empty()
}

pub fn compact(destination: &str) -> Result<i64> {
    let spec = resolve_compaction_spec(destination)?;
    crate::ingest::flush_locked(&spec.table)?;
    let catalog =
        Spi::connect(|client| engine::read_fresh_catalog(client, &[destination.to_owned()]))?;

    if catalog.segments.is_empty() && spec.table.source_schema.is_none() {
        return Err("cannot compact legacy table without segment 0".into());
    }

    let (pre_compaction_total_rows, segment_infos) = inspect_segments(&catalog)?;

    let integer_tokens =
        convert::generate_integer_tokens(spec.config.integer_frequency_columns.len())?;
    let text_run_token = convert::generate_text_run_token(&spec.parquet_schema, &spec.sort_keys)?;

    if pre_compaction_total_rows == 0 {
        let vocabs = SummaryVocabularies {
            integer_keys: vec![Vec::new(); spec.config.integer_frequency_columns.len()],
            ..Default::default()
        };
        let pipeline = SegmentWriterPipeline::new(
            spec.parquet_schema,
            &spec.config,
            &spec.sort_keys,
            vocabs,
            integer_tokens,
            text_run_token,
            0,
            true,
        )?;
        let table_id = spec.table.id;
        let pipeline_schema = pipeline.schema().clone();
        let persist_meta = schema::has_v030_segment_meta_columns()?;
        let schema_hash = convert::update_table_schema_meta(table_id, &pipeline_schema)?;
        let written = pipeline.finish(&mut |ordinal, bytes| {
            convert::store_segment_for_schema(
                table_id,
                -1_i32 - ordinal,
                bytes,
                &pipeline_schema,
                schema_hash,
                persist_meta,
            )
        })?;
        if written != 0 {
            return Err(
                format!("compaction row count mismatch: expected 0, wrote {written}").into(),
            );
        }
        atomic_swap_segments(table_id, written)?;
        return Ok(written);
    }

    let workers = crate::QUERY_WORKERS.get() as usize;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()?;
    let (sender, receiver) = mpsc::channel();
    let store = Arc::new(PgStore {
        segments: catalog.segments,
        sender: sender.clone(),
    });

    let ctx = {
        let dest = destination.to_owned();
        let store = store.clone();
        let parquet_schema = spec.parquet_schema.clone();
        let sort_keys = spec.sort_keys.clone();
        runtime
            .block_on(async move {
                setup_compaction_context(&dest, &store, &parquet_schema, &sort_keys).await
            })
            .map_err(|e| -> Box<dyn std::error::Error> { e })?
    };

    let vocabs = if needs_sampling(&spec.config) {
        let (sample_tx, sample_rx) =
            tokio::sync::oneshot::channel::<std::result::Result<SummaryVocabularies, String>>();
        let ctx = ctx.clone();
        let dest = destination.to_owned();
        let parquet_schema = spec.parquet_schema.clone();
        let cfg = spec.config.clone();
        let seg_infos = segment_infos.clone();
        let handle = runtime.spawn(async move {
            let res = sample_vocabularies_async(
                &ctx,
                &dest,
                &parquet_schema,
                &cfg,
                &seg_infos,
                pre_compaction_total_rows,
            )
            .await
            .map_err(|e| e.to_string());
            let _ = sample_tx.send(res);
        });
        let mut runtime_opt = Some(runtime);
        let mut task = Some(AbortOnDrop(handle));
        let mut sample_rx = Some(sample_rx);
        loop {
            check_interrupts(&mut task, &mut runtime_opt);
            if let Some(rx) = sample_rx.as_mut() {
                match rx.try_recv() {
                    Ok(res) => {
                        let _ = task.take();
                        let _ = sample_rx.take();
                        break (res?, runtime_opt.take().unwrap());
                    }
                    Err(tokio::sync::oneshot::error::TryRecvError::Closed) => {
                        return Err(
                            "compaction vocabulary sampling task terminated unexpectedly".into(),
                        );
                    }
                    Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {}
                }
            }
            match receiver.recv_timeout(std::time::Duration::from_millis(10)) {
                Ok(Event::Read {
                    table_id,
                    ordinal,
                    count,
                    range,
                    reply,
                }) => {
                    if reply.is_closed() {
                        continue;
                    }
                    let result = engine::read_range(table_id, ordinal, count, range)
                        .map_err(|e| e.to_string());
                    let _ = reply.send(result);
                }
                Ok(Event::ReadFooter {
                    table_id,
                    ordinal,
                    reply,
                }) => {
                    if reply.is_closed() {
                        continue;
                    }
                    let result = engine::read_footer(table_id, ordinal).map_err(|e| e.to_string());
                    let _ = reply.send(result);
                }
                Ok(Event::ReadFootersBatch {
                    table_id,
                    ordinals,
                    reply,
                }) => {
                    if reply.is_closed() {
                        continue;
                    }
                    let result =
                        engine::read_footers_batch(table_id, &ordinals).map_err(|e| e.to_string());
                    let _ = reply.send(result);
                }
                Ok(Event::CompactBatch { .. } | Event::CompactComplete(_)) => {
                    unreachable!("sampling pass does not emit compaction batches");
                }
                Ok(Event::Complete(_)) => {
                    unreachable!("sampling pass does not emit query completion");
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(e) => return Err(e.into()),
            }
        }
    } else {
        (SummaryVocabularies::default(), runtime)
    };

    let (vocabs, runtime) = vocabs;
    let scan_schema = Arc::new(spec.parquet_schema.clone());
    let mut pipeline = SegmentWriterPipeline::new(
        spec.parquet_schema,
        &spec.config,
        &spec.sort_keys,
        vocabs,
        integer_tokens,
        text_run_token,
        0,
        true,
    )?;

    let table_id = spec.table.id;
    let batch_schema = pipeline.schema().clone();
    let dest = destination.to_owned();
    let sort_keys = spec.sort_keys.clone();
    let complete_sender = sender.clone();
    let store_for_scan = store.clone();

    let handle = runtime.spawn(async move {
        let result = async {
            let mut stream = if sort_keys.is_empty() {
                open_unsorted_compaction_stream(&ctx, &store_for_scan, scan_schema).await?
            } else {
                let sort_exprs: Vec<_> = sort_keys
                    .iter()
                    .map(|k| Expr::Column(Column::from_name(k)).sort(true, false))
                    .collect();
                ctx.table(&dest)
                    .await?
                    .sort(sort_exprs)?
                    .execute_stream()
                    .await?
            };
            while let Some(batch) = stream.next().await {
                let batch = batch?;
                if batch.num_rows() == 0 {
                    continue;
                }
                let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
                if sender
                    .send(Event::CompactBatch { batch, ack: ack_tx })
                    .is_err()
                {
                    return Err::<(), AsyncError>("compaction receiver closed".into());
                }
                if ack_rx.await.is_err() {
                    return Err::<(), AsyncError>("compaction ack closed".into());
                }
            }
            Ok(())
        }
        .await
        .map_err(|e| e.to_string());
        let _ = complete_sender.send(Event::CompactComplete(result));
    });

    let persist_meta = schema::has_v030_segment_meta_columns()?;
    let schema_hash = convert::update_table_schema_meta(table_id, &batch_schema)?;
    let mut runtime_opt = Some(runtime);
    let mut task = Some(AbortOnDrop(handle));
    loop {
        check_interrupts(&mut task, &mut runtime_opt);
        match receiver.recv_timeout(std::time::Duration::from_millis(10)) {
            Ok(Event::Read {
                table_id,
                ordinal,
                count,
                range,
                reply,
            }) => {
                if reply.is_closed() {
                    continue;
                }
                let result =
                    engine::read_range(table_id, ordinal, count, range).map_err(|e| e.to_string());
                let _ = reply.send(result);
            }
            Ok(Event::ReadFooter {
                table_id,
                ordinal,
                reply,
            }) => {
                if reply.is_closed() {
                    continue;
                }
                let result = engine::read_footer(table_id, ordinal).map_err(|e| e.to_string());
                let _ = reply.send(result);
            }
            Ok(Event::ReadFootersBatch {
                table_id,
                ordinals,
                reply,
            }) => {
                if reply.is_closed() {
                    continue;
                }
                let result =
                    engine::read_footers_batch(table_id, &ordinals).map_err(|e| e.to_string());
                let _ = reply.send(result);
            }
            Ok(Event::CompactBatch { batch, ack }) => {
                let aligned = RecordBatch::try_new(batch_schema.clone(), batch.columns().to_vec())?;
                pipeline.push_batch(aligned, &mut |ordinal, bytes| {
                    convert::store_segment_for_schema(
                        table_id,
                        -1_i32 - ordinal,
                        bytes,
                        &batch_schema,
                        schema_hash,
                        persist_meta,
                    )
                })?;
                let _ = ack.send(());
            }
            Ok(Event::CompactComplete(res)) => {
                res?;
                break;
            }
            Ok(Event::Complete(_)) => {
                unreachable!("compaction never emits query completion");
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(e) => return Err(e.into()),
        }
    }

    drop(task.take());
    drop(runtime_opt.take());

    let written = pipeline.finish(&mut |ordinal, bytes| {
        convert::store_segment_for_schema(
            table_id,
            -1_i32 - ordinal,
            bytes,
            &batch_schema,
            schema_hash,
            persist_meta,
        )
    })?;
    if written != pre_compaction_total_rows {
        return Err(format!(
            "compaction row count mismatch: expected {pre_compaction_total_rows}, wrote {written}"
        )
        .into());
    }
    atomic_swap_segments(table_id, written)?;
    Ok(written)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    use datafusion::{
        arrow::{
            array::{Int32Array, Int64Array, StringArray, TimestampMicrosecondArray},
            datatypes::{Field, Schema},
        },
        parquet::file::metadata::ParquetMetaDataReader,
    };

    use crate::{
        byte_lengths,
        convert::{layout::SegmentHeaderLayout, SEGMENT_ROWS},
        frequency::integer,
    };

    #[test]
    fn heavy_hitters_skewed_tie_break_and_bounded_capacity() {
        let mut hitters = HeavyHitters::new(160);
        // 5 heavy hitters with distinct counts
        for _ in 0..500 {
            hitters.observe("hot_a".to_owned());
        }
        for _ in 0..300 {
            hitters.observe("hot_b".to_owned());
        }
        // Tie at 200 should break lexicographically ascending ("tie_a" < "tie_b").
        for _ in 0..200 {
            hitters.observe("tie_b".to_owned());
            hitters.observe("tie_a".to_owned());
        }
        // 136 more frequent keys (count=50 each) so >128 heavy hitters survive tail eviction.
        for i in 0..136 {
            for _ in 0..50 {
                hitters.observe(format!("mid_{i:03}"));
            }
        }
        // Flood with 1,000 unique low-frequency keys (> capacity=160 and > 128).
        for i in 0..1000 {
            hitters.observe(format!("tail_{i:04}"));
        }
        assert!(hitters.counts.len() <= 160);
        let top = hitters.into_top_k(MAX_VOCAB_CANDIDATES);
        assert_eq!(top.len(), 128);
        assert_eq!(top[0], "hot_a");
        assert_eq!(top[1], "hot_b");
        assert_eq!(top[2], "tie_a");
        assert_eq!(top[3], "tie_b");
        assert!(top[4..].iter().all(|k| k.starts_with("mid_")));
    }

    #[test]
    fn observe_arrays_respect_nulls_and_512_byte_cap() {
        let long = "x".repeat(513);
        let exact_512 = "y".repeat(512);
        let text_arr: ArrayRef = Arc::new(StringArray::from(vec![
            None,
            Some(long.as_str()),
            Some(exact_512.as_str()),
            Some("ok"),
            None,
        ]));
        let mut text_hitters = HeavyHitters::new(32);
        let mut cursor = 0;
        observe_text_array(&text_arr, &mut text_hitters, 1, &mut cursor).unwrap();
        let words = text_hitters.into_top_k(128);
        assert_eq!(words, vec!["ok".to_owned(), exact_512]);

        let all_null_text: ArrayRef = Arc::new(StringArray::from(vec![None::<&str>, None]));
        let mut empty_hitters = HeavyHitters::new(32);
        let mut cursor = 0;
        observe_text_array(&all_null_text, &mut empty_hitters, 1, &mut cursor).unwrap();
        assert!(empty_hitters.is_empty());

        let i16_arr: ArrayRef = Arc::new(Int16Array::from(vec![Some(7), None, Some(7), Some(-3)]));
        let mut int_hitters = HeavyHitters::new(32);
        let mut cursor = 0;
        observe_integer_array(&i16_arr, &mut int_hitters, 1, &mut cursor).unwrap();
        assert_eq!(int_hitters.into_top_k(128), vec![7, -3]);
    }

    #[test]
    fn select_strided_segments_full_vs_bounded() {
        let segs: Vec<SegmentSampleInfo> = (0..16)
            .map(|i| SegmentSampleInfo {
                location: Path::from(format!("t/{i}.parquet")),
                num_rows: SEGMENT_ROWS as i64,
            })
            .collect();
        let total = 16 * SEGMENT_ROWS as i64;
        let (all_paths, stride_all) =
            select_strided_segments(&segs[..4], 4 * SEGMENT_ROWS as i64, SAMPLE_TARGET_ROWS);
        assert_eq!(all_paths.len(), 4);
        assert_eq!(stride_all, 1);

        let (sampled_paths, stride) = select_strided_segments(&segs, total, SAMPLE_TARGET_ROWS);
        assert!(
            (6..=10).contains(&sampled_paths.len()),
            "got {} paths",
            sampled_paths.len()
        );
        assert_eq!(stride, 1);

        // Single oversized segment falls back to row stride > 1.
        let giant = vec![SegmentSampleInfo {
            location: Path::from("t/0.parquet"),
            num_rows: 3_000_000,
        }];
        let (giant_paths, giant_stride) =
            select_strided_segments(&giant, 3_000_000, SAMPLE_TARGET_ROWS);
        assert_eq!(giant_paths.len(), 1);
        assert!(giant_stride >= 2);
    }

    #[test]
    fn oversized_batch_pipeline_all_nine_summaries_and_cross_boundary_runs() {
        let mut cfg = TableConfig {
            distinct_column: Some("host".to_owned()),
            ordered_prefix_columns: Some(["ts".to_owned(), "host".to_owned()]),
            frequency_column: Some("host".to_owned()),
            integer_frequency_columns: vec!["id".to_owned(), "grp".to_owned()],
            grouped_byte_lengths: Some(["grp".to_owned(), "host".to_owned()]),
            frequency_distinct_column: Some("uid".to_owned()),
            frequent_text_lengths: Some(["host".to_owned(), "raw".to_owned()]),
            grouped_distinct_pairs: Some(["grp".to_owned(), "uid".to_owned()]),
            byte_length_columns: BTreeMap::from([("host".to_owned(), "host_bytes".to_owned())]),
            ..TableConfig::default()
        };
        let src_schema = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("uid", DataType::Int64, true),
            Field::new("grp", DataType::Int32, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("host", DataType::Utf8, true),
            Field::new("raw", DataType::Utf8, true),
        ]);
        let sort_keys = vec!["host".to_owned(), "id".to_owned()];
        let cursor_schema = Arc::new(src_schema.clone());
        let (mut parquet_schema, length_indices) =
            byte_lengths::layout(&cursor_schema, cfg.byte_length_columns.clone()).unwrap();
        parquet_schema = parquet_schema.with_metadata(HashMap::from([(
            SORT_COLUMNS_METADATA.to_owned(),
            serde_json::to_string(&sort_keys).unwrap(),
        )]));
        SegmentWriterPipeline::validate_config(&src_schema, &parquet_schema, &cfg).unwrap();

        let vocabs = SummaryVocabularies {
            frequency_words: vec!["alpha".to_owned(), "beta".to_owned(), "gamma".to_owned()],
            integer_keys: vec![vec![1, 2], vec![0, 1]],
            frequent_text_words: vec!["alpha".to_owned(), "beta".to_owned()],
        };
        let int_tokens = vec![[b'a'; 32], [b'b'; 32]];
        let text_token = Some([7u8; 16]);

        let mut pipeline = SegmentWriterPipeline::new(
            parquet_schema.clone(),
            &cfg,
            &sort_keys,
            vocabs,
            int_tokens,
            text_token,
            0,
            true,
        )
        .unwrap();

        // Single oversized RecordBatch of 300,000 rows sorted by (host ASC NULLS LAST, id ASC).
        // Cross-boundary runs: "alpha" spans 0..150_000 (crossing 131_072),
        // "beta" spans 150_000..270_000 (crossing 262_144),
        // "gamma" spans 270_000..299_000, NULLs span 299_000..300_000.
        let total_rows = 300_000usize;
        let ids: Vec<i64> = (0..total_rows as i64).collect();
        let uids: Vec<i64> = (0..total_rows as i64).map(|i| i % 50).collect();
        let grps: Vec<i32> = (0..total_rows as i32).map(|i| i % 5).collect();
        let tss: Vec<i64> = (0..total_rows as i64)
            .map(|i| 1_700_000_000_000_000 + i)
            .collect();
        let hosts: Vec<Option<&str>> = (0..total_rows)
            .map(|i| {
                if i < 150_000 {
                    Some("alpha")
                } else if i < 270_000 {
                    Some("beta")
                } else if i < 299_000 {
                    Some("gamma")
                } else {
                    None
                }
            })
            .collect();
        let raws: Vec<&str> = (0..total_rows)
            .map(|i| {
                if i % 2 == 0 {
                    "payload_even"
                } else {
                    "payload_odd"
                }
            })
            .collect();

        let cursor_batch = RecordBatch::try_new(
            cursor_schema,
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(Int64Array::from(uids)),
                Arc::new(Int32Array::from(grps)),
                Arc::new(TimestampMicrosecondArray::from(tss)),
                Arc::new(StringArray::from(hosts)),
                Arc::new(StringArray::from(raws)),
            ],
        )
        .unwrap();
        let batch = byte_lengths::append(&cursor_batch, pipeline.schema().clone(), &length_indices)
            .unwrap();

        let mut stored: Vec<(i32, i32, Vec<u8>)> = Vec::new();
        pipeline
            .push_batch(batch, &mut |ordinal, bytes| {
                stored.push((ordinal, -1_i32 - ordinal, bytes));
                Ok(())
            })
            .unwrap();
        let written = pipeline
            .finish(&mut |ordinal, bytes| {
                stored.push((ordinal, -1_i32 - ordinal, bytes));
                Ok(())
            })
            .unwrap();

        assert_eq!(written, total_rows as i64);
        assert_eq!(stored.len(), 3);
        assert_eq!(
            stored.iter().map(|(o, s, _)| (*o, *s)).collect::<Vec<_>>(),
            vec![(0, -1), (1, -2), (2, -3)]
        );

        let layout = SegmentHeaderLayout::from_schema(
            &Schema::new(vec![Field::new("id", DataType::Int64, true)])
                .with_metadata(parquet_schema.metadata().clone()),
        );
        let _ = layout;

        let mut seg_rows = Vec::new();
        let mut text_run_sum = 0u64;
        for (idx, (ord, _, bytes)) in stored.iter().enumerate() {
            let footer_len =
                u32::from_le_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap())
                    as usize;
            let meta = ParquetMetaDataReader::decode_metadata(
                &bytes[bytes.len() - 8 - footer_len..bytes.len() - 8],
            )
            .unwrap();
            seg_rows.push(meta.file_metadata().num_rows());

            let arrow_schema = datafusion::parquet::arrow::parquet_to_arrow_schema(
                meta.file_metadata().schema_descr(),
                meta.file_metadata().key_value_metadata(),
            )
            .unwrap();
            let seg_layout = SegmentHeaderLayout::from_schema(&arrow_schema);

            // Check IFP1 on 0, 1 and IFN1 on 2
            let int_off = seg_layout.integer_frequency(0).unwrap();
            let magic = &bytes[int_off..int_off + 4];
            if idx < 2 {
                assert_eq!(magic, b"IFP1");
            } else {
                assert_eq!(magic, b"IFN1");
            }
            assert_eq!(
                i32::from_le_bytes(bytes[int_off + 36..int_off + 40].try_into().unwrap()),
                *ord
            );

            // Check LAMSTR01 cross-boundary run deduplication across 0 -> 1 -> 2
            let sorted_off = seg_layout.sorted_distinct.unwrap();
            assert_eq!(&bytes[sorted_off..sorted_off + 8], b"LAMSTR01");
            assert_eq!(
                i32::from_le_bytes(bytes[sorted_off + 12..sorted_off + 16].try_into().unwrap()),
                *ord
            );
            text_run_sum +=
                u64::from_le_bytes(bytes[sorted_off + 80..sorted_off + 88].try_into().unwrap());
        }
        assert_eq!(seg_rows, vec![131_072, 131_072, 37_856]);
        // Exactly 3 distinct non-null strings ("alpha", "beta", "gamma") across 3 segments!
        assert_eq!(text_run_sum, 3);

        cfg.bloom_columns.clear();
        let _ = integer::MAX_COLUMNS;
    }

    #[test]
    fn single_segment_and_zero_row_pipeline_writes_ifn1() {
        let cfg = TableConfig {
            integer_frequency_columns: vec!["k".to_owned()],
            ..TableConfig::default()
        };
        let src_schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
        let sort_keys = vec!["k".to_owned()];
        let parquet_schema = src_schema.with_metadata(HashMap::from([(
            SORT_COLUMNS_METADATA.to_owned(),
            serde_json::to_string(&sort_keys).unwrap(),
        )]));

        // 0 rows -> 1 empty segment at ordinal 0 with IFN1
        let pipeline_empty = SegmentWriterPipeline::new(
            parquet_schema,
            &cfg,
            &sort_keys,
            SummaryVocabularies {
                integer_keys: vec![Vec::new()],
                ..Default::default()
            },
            vec![[b'z'; 32]],
            None,
            0,
            true,
        )
        .unwrap();
        let mut empty_seg = Vec::new();
        let written = pipeline_empty
            .finish(&mut |ord, bytes| {
                assert_eq!(ord, 0);
                empty_seg = bytes;
                Ok(())
            })
            .unwrap();
        assert_eq!(written, 0);
        let footer_len = u32::from_le_bytes(
            empty_seg[empty_seg.len() - 8..empty_seg.len() - 4]
                .try_into()
                .unwrap(),
        ) as usize;
        let meta = ParquetMetaDataReader::decode_metadata(
            &empty_seg[empty_seg.len() - 8 - footer_len..empty_seg.len() - 8],
        )
        .unwrap();
        assert_eq!(meta.file_metadata().num_rows(), 0);
        let arrow_schema = datafusion::parquet::arrow::parquet_to_arrow_schema(
            meta.file_metadata().schema_descr(),
            meta.file_metadata().key_value_metadata(),
        )
        .unwrap();
        let off = SegmentHeaderLayout::from_schema(&arrow_schema)
            .integer_frequency(0)
            .unwrap();
        assert_eq!(&empty_seg[off..off + 4], b"IFN1");
    }

    #[test]
    fn compaction_execution_tuning_scales_constrained_sorts_and_preserves_defaults() {
        const MIB: usize = 1024 * 1024;
        const KIB: usize = 1024;
        let default_spill = 10 * MIB;
        let default_in_place = MIB;

        // Default 256 MiB / 4 workers: 100% unchanged.
        assert_eq!(
            compaction_execution_tuning(256 * MIB, 4, 32768, true, default_spill, default_in_place),
            CompactionTuning {
                target_partitions: 4,
                batch_size: 32768,
                sort_spill_reservation_bytes: 10 * MIB,
                sort_in_place_threshold_bytes: MIB,
            }
        );

        // High workers (16) at 256 MiB: caps to 8 partitions (32 MiB/part) to avoid 16 * 10 MiB over-reservation.
        assert_eq!(
            compaction_execution_tuning(
                256 * MIB,
                16,
                32768,
                true,
                default_spill,
                default_in_place
            ),
            CompactionTuning {
                target_partitions: 8,
                batch_size: 8192,
                sort_spill_reservation_bytes: 8 * MIB,
                sort_in_place_threshold_bytes: MIB,
            }
        );

        // T4_05 (32 MiB / 4 workers): 1 partition, 8 MiB merge headroom, 8192 batch size.
        assert_eq!(
            compaction_execution_tuning(32 * MIB, 4, 32768, true, default_spill, default_in_place),
            CompactionTuning {
                target_partitions: 1,
                batch_size: 8192,
                sort_spill_reservation_bytes: 8 * MIB,
                sort_in_place_threshold_bytes: MIB,
            }
        );

        // Tight 16 MiB / 4 workers.
        assert_eq!(
            compaction_execution_tuning(16 * MIB, 4, 32768, true, default_spill, default_in_place),
            CompactionTuning {
                target_partitions: 1,
                batch_size: 8192,
                sort_spill_reservation_bytes: 4 * MIB,
                sort_in_place_threshold_bytes: MIB,
            }
        );

        // Tight 8 MiB / 4 workers.
        assert_eq!(
            compaction_execution_tuning(8 * MIB, 4, 32768, true, default_spill, default_in_place),
            CompactionTuning {
                target_partitions: 1,
                batch_size: 8192,
                sort_spill_reservation_bytes: 2 * MIB,
                sort_in_place_threshold_bytes: MIB,
            }
        );

        // 1 MiB / 4 workers: preserves batch_size=32768 so tests/compact.sql's 1 MB OOM check still triggers.
        assert_eq!(
            compaction_execution_tuning(MIB, 4, 32768, true, default_spill, default_in_place),
            CompactionTuning {
                target_partitions: 1,
                batch_size: 32768,
                sort_spill_reservation_bytes: 256 * KIB,
                sort_in_place_threshold_bytes: 128 * KIB,
            }
        );

        // Unsorted compaction leaves workers, batch_size, and DataFusion defaults untouched.
        assert_eq!(
            compaction_execution_tuning(32 * MIB, 4, 32768, false, default_spill, default_in_place),
            CompactionTuning {
                target_partitions: 4,
                batch_size: 32768,
                sort_spill_reservation_bytes: default_spill,
                sort_in_place_threshold_bytes: default_in_place,
            }
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn fair_spill_pool_32mb_sorts_300k_rows_across_five_overlapping_segments() {
        use datafusion::arrow::array::Float64Array;
        use datafusion::parquet::arrow::ArrowWriter;
        use object_store::{memory::InMemory, ObjectStoreExt};

        let sort_keys = vec!["k".to_owned(), "id".to_owned()];
        let parquet_schema = Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("id", DataType::Int64, true),
            Field::new("kf", DataType::Float64, true),
            Field::new("ch", DataType::Utf8, true),
            Field::new("tag", DataType::Utf8, true),
        ])
        .with_metadata(HashMap::from([(
            SORT_COLUMNS_METADATA.to_owned(),
            serde_json::to_string(&sort_keys).unwrap(),
        )]));
        let schema_ref = Arc::new(parquet_schema.clone());
        let mem_store = Arc::new(InMemory::new());

        let write_segment = |idx: usize,
                             k: Vec<i32>,
                             id: Vec<i64>,
                             kf: Vec<Option<f64>>,
                             ch: Vec<&str>,
                             tag: Vec<String>| {
            let batch = RecordBatch::try_new(
                schema_ref.clone(),
                vec![
                    Arc::new(Int32Array::from(k)),
                    Arc::new(Int64Array::from(id)),
                    Arc::new(Float64Array::from(kf)),
                    Arc::new(StringArray::from(ch)),
                    Arc::new(StringArray::from(tag)),
                ],
            )
            .unwrap();
            let mut writer = ArrowWriter::try_new(Vec::new(), schema_ref.clone(), None).unwrap();
            writer.write(&batch).unwrap();
            let bytes = writer.into_inner().unwrap();
            let store = mem_store.clone();
            async move {
                store
                    .put(
                        &Path::from(format!("t4_05_spill/{idx}.parquet")),
                        bytes.into(),
                    )
                    .await
                    .unwrap();
            }
        };

        // Segment 0: 100,000 rows sorted by (k, id) matching T4_05.
        {
            let n = 100_000usize;
            let k: Vec<i32> = (1..=n).map(|i| (i * 5) as i32).collect();
            let id: Vec<i64> = (1..=n).map(|i| i as i64).collect();
            let kf: Vec<Option<f64>> = (1..=n)
                .map(|i| {
                    if i % 19 == 0 {
                        None
                    } else if i % 23 == 0 {
                        Some(f64::NAN)
                    } else {
                        Some((i % 9) as f64)
                    }
                })
                .collect();
            let ch: Vec<&str> = (1..=n)
                .map(|i| if i % 7 == 0 { "東京  " } else { "abc   " })
                .collect();
            let tag: Vec<String> = (1..=n).map(|i| format!("tag_{}", i % 12)).collect();
            write_segment(0, k, id, kf, ch, tag).await;
        }

        // Segments 1..=4: 50,000 rows each with overlapping key ranges.
        for batch_idx in 1..=4usize {
            let n = 50_000usize;
            let k: Vec<i32> = (1..=n).map(|i| (i * 5 + batch_idx) as i32).collect();
            let id: Vec<i64> = (1..=n).map(|i| (batch_idx * 100_000 + i) as i64).collect();
            let kf: Vec<Option<f64>> = (1..=n)
                .map(|i| {
                    if i % 29 == 0 {
                        Some(f64::INFINITY)
                    } else {
                        Some((i % 9) as f64)
                    }
                })
                .collect();
            let ch = vec!["λ     "; n];
            let tag: Vec<String> = (1..=n).map(|i| format!("tag_{}", i % 15)).collect();
            write_segment(batch_idx, k, id, kf, ch, tag).await;
        }

        let ctx = setup_compaction_context_with_options(
            "t4_05_spill",
            mem_store,
            &parquet_schema,
            &sort_keys,
            32 * 1024 * 1024,
            4,
            32768,
            false,
        )
        .await
        .unwrap();

        let copied = ctx.copied_config();
        assert_eq!(copied.target_partitions(), 1);
        assert_eq!(copied.batch_size(), 8192);
        assert_eq!(
            copied.options().execution.sort_spill_reservation_bytes,
            8 * 1024 * 1024
        );
        assert_eq!(
            copied.options().execution.sort_in_place_threshold_bytes,
            1024 * 1024
        );

        let sort_exprs: Vec<_> = sort_keys
            .iter()
            .map(|k| Expr::Column(Column::from_name(k)).sort(true, false))
            .collect();
        let df = ctx
            .table("t4_05_spill")
            .await
            .unwrap()
            .sort(sort_exprs)
            .unwrap();
        let mut stream = df.execute_stream().await.unwrap();

        let mut total_rows = 0usize;
        let mut prev: Option<(i32, i64)> = None;
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            let k_arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let id_arr = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                let curr = (k_arr.value(row), id_arr.value(row));
                if let Some(p) = prev {
                    assert!(
                        p < curr,
                        "expected strict ascending order, got {p:?} before {curr:?}"
                    );
                }
                prev = Some(curr);
            }
            total_rows += batch.num_rows();
        }
        assert_eq!(total_rows, 300_000);
    }

    #[test]
    fn inspect_segment_map_orders_ordinals_numerically_past_ten() {
        use bytes::Bytes;
        use datafusion::parquet::arrow::ArrowWriter;
        use object_store::ObjectMeta;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let mut segments = BTreeMap::new();
        // Insert ordinals 0, 1, 10, 2 with distinct row counts so BTreeMap iterates
        // lexicographically (0, 1, 10, 2) while inspect_segment_map must output (0, 1, 2, 10).
        for (ord, n_rows) in [(0_i32, 1_i64), (1, 2), (10, 11), (2, 3)] {
            let ids: Vec<i64> = (0..n_rows).collect();
            let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(ids))])
                .unwrap();
            let mut writer = ArrowWriter::try_new(Vec::new(), schema.clone(), None).unwrap();
            writer.write(&batch).unwrap();
            let bytes = Bytes::from(writer.into_inner().unwrap());
            let path = Path::from(format!("t/{ord}.parquet"));
            segments.insert(
                path.clone(),
                crate::store::Segment {
                    table_id: 42,
                    ordinal: ord,
                    meta: ObjectMeta {
                        location: path,
                        last_modified: std::time::UNIX_EPOCH.into(),
                        size: bytes.len() as u64,
                        e_tag: Some(format!("42-{ord}")),
                        version: None,
                    },
                    tail: bytes,
                    row_count: None,
                    footer_len: None,
                    schema_hash: None,
                    zone_map: None,
                },
            );
        }

        let (total_rows, infos) = inspect_segment_map_with_reader(&segments, |_, _, _, _| {
            unreachable!("small Parquet segments fit inside cached tail")
        })
        .unwrap();
        assert_eq!(total_rows, 1 + 2 + 11 + 3);
        let actual: Vec<(String, i64)> = infos
            .into_iter()
            .map(|info| (info.location.to_string(), info.num_rows))
            .collect();
        assert_eq!(
            actual,
            vec![
                ("t/0.parquet".to_owned(), 1),
                ("t/1.parquet".to_owned(), 2),
                ("t/2.parquet".to_owned(), 3),
                ("t/10.parquet".to_owned(), 11),
            ]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn unsorted_compaction_scan_preserves_numeric_ordinal_and_intra_segment_order_past_ten_segments(
    ) {
        use bytes::Bytes;
        use datafusion::parquet::arrow::ArrowWriter;
        use object_store::ObjectMeta;

        let parquet_schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("tag", DataType::Utf8, false),
        ]);
        let schema_ref = Arc::new(parquet_schema.clone());
        let mut segments = BTreeMap::new();
        let num_segments = 12_i32;
        let rows_per_rg = 100_i64;
        let rgs_per_seg = 2_i64;
        let rows_per_seg = rows_per_rg * rgs_per_seg;

        for ord in 0..num_segments {
            let mut writer = ArrowWriter::try_new(Vec::new(), schema_ref.clone(), None).unwrap();
            let base = i64::from(ord) * rows_per_seg;
            for rg in 0..rgs_per_seg {
                let start = base + rg * rows_per_rg;
                let end = start + rows_per_rg;
                let ids: Vec<i64> = (start..end).collect();
                let tags: Vec<String> = (start..end).map(|id| format!("seg{ord}_{id}")).collect();
                let batch = RecordBatch::try_new(
                    schema_ref.clone(),
                    vec![
                        Arc::new(Int64Array::from(ids)),
                        Arc::new(StringArray::from(tags)),
                    ],
                )
                .unwrap();
                writer.write(&batch).unwrap();
                writer.flush().unwrap();
            }
            let bytes = Bytes::from(writer.into_inner().unwrap());
            let path = Path::from(format!("unsorted_t/{ord}.parquet"));
            segments.insert(
                path.clone(),
                crate::store::Segment {
                    table_id: 99,
                    ordinal: ord,
                    meta: ObjectMeta {
                        location: path,
                        last_modified: std::time::UNIX_EPOCH.into(),
                        size: bytes.len() as u64,
                        e_tag: Some(format!("99-{ord}")),
                        version: None,
                    },
                    tail: bytes,
                    row_count: None,
                    footer_len: None,
                    schema_hash: None,
                    zone_map: None,
                },
            );
        }

        let (sender, _receiver) = mpsc::channel();
        let store = Arc::new(PgStore {
            segments: Arc::new(segments),
            sender,
        });
        let ctx = setup_compaction_context_with_options(
            "unsorted_t",
            store.clone(),
            &parquet_schema,
            &[],
            256 * 1024 * 1024,
            4,
            128,
            false,
        )
        .await
        .unwrap();

        let mut stream = open_unsorted_compaction_stream(&ctx, &store, schema_ref)
            .await
            .unwrap();
        let mut observed_ids = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            let id_arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                observed_ids.push(id_arr.value(row));
            }
        }
        let expected: Vec<i64> = (0..(i64::from(num_segments) * rows_per_seg)).collect();
        assert_eq!(observed_ids, expected);
    }
}
