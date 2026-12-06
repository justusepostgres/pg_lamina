//! Direct columnar file-to-segment ingestion (`ingest_parquet`, `ingest_csv`, `ingest_tsv`)
//! with multi-threaded DataFusion external primary-key sorting and parallel Parquet
//! segment encoding directly into `lamina.segments` (bypassing PostgreSQL heap writes).

use std::{
    collections::{BTreeSet, VecDeque},
    sync::{mpsc, Arc},
};

use datafusion::{
    arrow::{
        array::{
            Array, ArrayRef, BinaryArray, Date32Array, Int16Array, Int32Array, Int64Array,
            LargeBinaryArray, StringArray, StringBuilder, TimestampMicrosecondArray, UInt16Array,
            UInt32Array,
        },
        compute::{cast, cast_with_options, CastOptions},
        datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit},
        record_batch::RecordBatch,
    },
    common::Column,
    datasource::{
        file_format::options::{CsvReadOptions, ParquetReadOptions},
        listing::{ListingTable, ListingTableConfig, ListingTableUrl},
    },
    execution::{memory_pool::FairSpillPool, options::ReadOptions, runtime_env::RuntimeEnvBuilder},
    prelude::*,
};
use futures::StreamExt;
use object_store::local::LocalFileSystem;
use pgrx::prelude::*;

use crate::{
    compact::{self, HeavyHitters},
    convert::{
        self,
        config::TableConfig,
        schema::{self, SourceColumn},
        writer::{SegmentWriterPipeline, SummaryVocabularies},
        Result, SEGMENT_ROWS,
    },
    engine,
    segment_meta::{self, SegmentMeta},
};

type AsyncError = Box<dyn std::error::Error + Send + Sync>;

const SAMPLE_CAPACITY: usize = 2048;
const MAX_WORD_BYTES: usize = 512;
const MAX_VOCAB_CANDIDATES: usize = 128;

#[derive(Debug, Clone)]
pub(crate) enum IngestFormat {
    Parquet,
    Csv { has_header: bool, delimiter: u8 },
    Tsv { has_header: bool },
}

impl IngestFormat {
    fn tag(&self) -> &'static str {
        match self {
            Self::Parquet => "parquet",
            Self::Csv { .. } => "csv",
            Self::Tsv { .. } => "tsv",
        }
    }
}

struct AbortOnDrop(tokio::task::JoinHandle<()>);
impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

enum IngestEvent {
    Segment {
        ordinal: i32,
        bytes: Vec<u8>,
        meta: SegmentMeta,
    },
    Complete(std::result::Result<i64, String>),
}

/// Normalize an arbitrary Parquet/CSV Arrow `DataType` into `pg_lamina`'s supported
/// Arrow type and corresponding PostgreSQL type OID.
pub(crate) fn normalize_arrow_type(dt: &DataType) -> Result<(DataType, u32)> {
    Ok(match dt {
        DataType::Boolean => (DataType::Boolean, 16),
        DataType::Int8 | DataType::Int16 | DataType::UInt8 => (DataType::Int16, 21),
        DataType::Int32 | DataType::UInt16 => (DataType::Int32, 23),
        DataType::Int64 | DataType::UInt32 | DataType::UInt64 => (DataType::Int64, 20),
        DataType::Float16 | DataType::Float32 | DataType::Float64 => (DataType::Float64, 701),
        DataType::Date32 | DataType::Date64 => (DataType::Date32, 1082),
        DataType::Timestamp(_, _) => (DataType::Timestamp(TimeUnit::Microsecond, None), 1114),
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::FixedSizeBinary(_)
        | DataType::Null => (DataType::Utf8, 25),
        DataType::Dictionary(_, value_type) => normalize_arrow_type(value_type)?,
        other => {
            return Err(format!(
                "unsupported input column type {other:?}; supported: boolean, integers, floats, date, timestamp, text/binary"
            )
            .into())
        }
    })
}

/// Convert an input Arrow column into the target `pg_lamina` Arrow `DataType`.
/// Handles Parquet/ClickBench physical representations such as `Binary` strings,
/// `UInt16` days-since-epoch -> `Date32`, and `Int64` epoch seconds -> `Timestamp`.
pub(crate) fn coerce_column(
    col: &ArrayRef,
    target_dt: &DataType,
) -> std::result::Result<ArrayRef, AsyncError> {
    if col.data_type() == target_dt {
        return Ok(col.clone());
    }
    let strict_cast = CastOptions {
        safe: false,
        ..Default::default()
    };
    match (col.data_type(), target_dt) {
        (DataType::Binary, DataType::Utf8) => {
            if let Ok(casted) = cast_with_options(col.as_ref(), target_dt, &strict_cast) {
                return Ok(casted);
            }
            let bin = col
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or("expected BinaryArray")?;
            let mut builder = StringBuilder::with_capacity(bin.len(), bin.value_data().len());
            for i in 0..bin.len() {
                if bin.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value(String::from_utf8_lossy(bin.value(i)));
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        (DataType::LargeBinary, DataType::Utf8) => {
            if let Ok(casted) = cast_with_options(col.as_ref(), target_dt, &strict_cast) {
                return Ok(casted);
            }
            let bin = col
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .ok_or("expected LargeBinaryArray")?;
            let mut builder = StringBuilder::with_capacity(bin.len(), bin.value_data().len());
            for i in 0..bin.len() {
                if bin.is_null(i) {
                    builder.append_null();
                } else {
                    builder.append_value(String::from_utf8_lossy(bin.value(i)));
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        (DataType::UInt16, DataType::Date32) => {
            let arr = col
                .as_any()
                .downcast_ref::<UInt16Array>()
                .ok_or("expected UInt16Array")?;
            let out: Date32Array = arr.iter().map(|v| v.map(i32::from)).collect();
            Ok(Arc::new(out))
        }
        (DataType::Int16, DataType::Date32) => {
            let arr = col
                .as_any()
                .downcast_ref::<Int16Array>()
                .ok_or("expected Int16Array")?;
            let out: Date32Array = arr.iter().map(|v| v.map(i32::from)).collect();
            Ok(Arc::new(out))
        }
        (DataType::Int32, DataType::Date32) => {
            let arr = col
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or("expected Int32Array")?;
            let out: Date32Array = arr.iter().collect();
            Ok(Arc::new(out))
        }
        (DataType::Int64, DataType::Timestamp(TimeUnit::Microsecond, None)) => {
            let arr = col
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("expected Int64Array")?;
            // ClickBench Parquet encodes EventTime as Unix epoch seconds (i64 ~ 1.37e9).
            // Values with |v| < 1e11 are seconds; larger magnitudes are already microseconds.
            let out: TimestampMicrosecondArray = arr
                .iter()
                .map(|opt| {
                    opt.map(|v| {
                        if v.abs() < 100_000_000_000 {
                            v.saturating_mul(1_000_000)
                        } else {
                            v
                        }
                    })
                })
                .collect();
            Ok(Arc::new(out))
        }
        (DataType::UInt32, DataType::Timestamp(TimeUnit::Microsecond, None)) => {
            let arr = col
                .as_any()
                .downcast_ref::<UInt32Array>()
                .ok_or("expected UInt32Array")?;
            let out: TimestampMicrosecondArray = arr
                .iter()
                .map(|opt| opt.map(|v| i64::from(v) * 1_000_000))
                .collect();
            Ok(Arc::new(out))
        }
        (DataType::Int32, DataType::Timestamp(TimeUnit::Microsecond, None)) => {
            let arr = col
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or("expected Int32Array")?;
            let out: TimestampMicrosecondArray = arr
                .iter()
                .map(|opt| opt.map(|v| i64::from(v) * 1_000_000))
                .collect();
            Ok(Arc::new(out))
        }
        _ => Ok(cast(col.as_ref(), target_dt)?),
    }
}

fn has_glob_chars(path: &str) -> bool {
    path.contains('*') || path.contains('?') || path.contains('[')
}

fn resolve_listing_url(path: &str) -> Result<(ListingTableUrl, bool)> {
    if path.is_empty() {
        return Err("input path cannot be empty".into());
    }
    if path.contains("://") && !path.starts_with("file://") {
        return Err("only local filesystem paths are supported for direct ingest".into());
    }
    let clean = path.strip_prefix("file://").unwrap_or(path);
    let is_glob = has_glob_chars(clean);
    if !is_glob {
        let p = std::path::Path::new(clean);
        if !p.exists() {
            return Err(format!("input path does not exist: {clean}").into());
        }
        let abs = if p.is_absolute() {
            p.to_path_buf()
        } else {
            std::env::current_dir()?.join(p)
        };
        let is_dir = abs.is_dir();
        let url_str = if is_dir {
            let mut s = abs.to_string_lossy().into_owned();
            if !s.ends_with('/') {
                s.push('/');
            }
            s
        } else {
            abs.to_string_lossy().into_owned()
        };
        Ok((ListingTableUrl::parse(&url_str)?, is_dir))
    } else {
        Ok((ListingTableUrl::parse(clean)?, true))
    }
}

/// Build a DataFusion `SessionContext` tuned for direct columnar ingestion and sorting.
fn build_ingest_context(
    memory_limit_bytes: usize,
    workers: usize,
    batch_size: usize,
    has_sort_keys: bool,
    packed_spill_sort: bool,
) -> std::result::Result<SessionContext, AsyncError> {
    let memory_pool = engine::execution_pool(FairSpillPool::new(memory_limit_bytes));
    let environment = RuntimeEnvBuilder::new()
        .with_memory_pool(memory_pool)
        .build()?;
    let local_fs = Arc::new(LocalFileSystem::new());
    environment.register_object_store(&url::Url::parse("file:///")?, local_fs);

    let mut config = SessionConfig::new();
    let tuning = compact::compaction_execution_tuning(
        memory_limit_bytes,
        workers,
        batch_size,
        has_sort_keys,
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
        .parquet
        .schema_force_view_types = false;

    Ok(SessionContext::new_with_config_rt(
        config,
        Arc::new(environment),
    ))
}

async fn register_input_table(
    ctx: &SessionContext,
    table_name: &str,
    url: &ListingTableUrl,
    is_dir_or_glob: bool,
    format: &IngestFormat,
    explicit_schema: Option<&SchemaRef>,
) -> std::result::Result<SchemaRef, AsyncError> {
    let store = ctx.state().runtime_env().object_store(url)?;
    let files: Vec<_> = url
        .list_all_files(&ctx.state(), store.as_ref(), "")
        .await?
        .collect::<Vec<_>>()
        .await;
    if files.is_empty() {
        return Err(format!("no readable input files matched '{url}'").into());
    }

    let (listing_options, inferred_schema) = match format {
        IngestFormat::Parquet => {
            let mut opts = ParquetReadOptions::default();
            if !is_dir_or_glob {
                opts = opts.file_extension("");
            }
            let listing_opts =
                opts.to_listing_options(&ctx.copied_config(), ctx.copied_table_options());
            let schema = listing_opts.infer_schema(&ctx.state(), url).await?;
            (listing_opts, schema)
        }
        IngestFormat::Csv {
            has_header,
            delimiter,
        } => {
            let mut opts = CsvReadOptions::new()
                .has_header(*has_header)
                .delimiter(*delimiter);
            if !is_dir_or_glob {
                opts = opts.file_extension("");
            }
            if let Some(schema) = explicit_schema {
                opts = opts.schema(schema.as_ref());
            }
            let listing_opts =
                opts.to_listing_options(&ctx.copied_config(), ctx.copied_table_options());
            let schema = if let Some(schema) = explicit_schema {
                schema.clone()
            } else {
                listing_opts.infer_schema(&ctx.state(), url).await?
            };
            (listing_opts, schema)
        }
        IngestFormat::Tsv { has_header } => {
            let mut opts = CsvReadOptions::new()
                .has_header(*has_header)
                .delimiter(b'\t')
                .quote(0)
                .null_regex(Some(r"^\\N$".to_owned()))
                .file_extension("");
            if let Some(schema) = explicit_schema {
                opts = opts.schema(schema.as_ref());
            }
            let listing_opts =
                opts.to_listing_options(&ctx.copied_config(), ctx.copied_table_options());
            let schema = if let Some(schema) = explicit_schema {
                schema.clone()
            } else {
                listing_opts.infer_schema(&ctx.state(), url).await?
            };
            (listing_opts, schema)
        }
    };

    let config = ListingTableConfig::new(url.clone())
        .with_listing_options(listing_options)
        .with_schema(inferred_schema.clone());
    let table = ListingTable::try_new(config)?;
    ctx.register_table(table_name, Arc::new(table))?;
    Ok(inferred_schema)
}

/// Derive target `SourceColumn`s and column index mapping `(input_idx, target_col)`
/// from either an explicit PostgreSQL `schema_table` or the inferred file schema.
pub(crate) fn resolve_columns_and_mapping(
    input_schema: &Schema,
    explicit: Option<&[SourceColumn]>,
) -> Result<(Vec<SourceColumn>, Vec<usize>, SchemaRef)> {
    if let Some(target_cols) = explicit {
        // Match target columns to input columns: exact name -> case-insensitive name -> positional.
        let mut indices = Vec::with_capacity(target_cols.len());
        let mut all_matched_by_name = true;
        for col in target_cols {
            if let Ok(idx) = input_schema.index_of(&col.name) {
                indices.push(idx);
            } else if let Some((idx, _)) = input_schema
                .fields()
                .iter()
                .enumerate()
                .find(|(_, f)| f.name().eq_ignore_ascii_case(&col.name))
            {
                indices.push(idx);
            } else {
                all_matched_by_name = false;
                break;
            }
        }
        if !all_matched_by_name {
            if input_schema.fields().len() == target_cols.len() {
                indices = (0..target_cols.len()).collect();
            } else {
                return Err(format!(
                    "input column count ({}) does not match schema_table column count ({})",
                    input_schema.fields().len(),
                    target_cols.len()
                )
                .into());
            }
        }
        let arrow_schema = schema::source_arrow_schema(target_cols)?;
        return Ok((target_cols.to_vec(), indices, arrow_schema));
    }

    if input_schema.fields().is_empty() {
        return Err("zero-column input files are unsupported".into());
    }

    // Lowercase inferred names if there are no case-only collisions so unquoted SQL
    // matches PostgreSQL/DataFusion identifier folding semantics.
    let lower_set: BTreeSet<String> = input_schema
        .fields()
        .iter()
        .map(|f| f.name().to_ascii_lowercase())
        .collect();
    let fold_lowercase = lower_set.len() == input_schema.fields().len();

    let mut cols = Vec::with_capacity(input_schema.fields().len());
    let mut fields = Vec::with_capacity(input_schema.fields().len());
    let mut indices = Vec::with_capacity(input_schema.fields().len());

    for (idx, field) in input_schema.fields().iter().enumerate() {
        let (target_dt, type_oid) = normalize_arrow_type(field.data_type())?;
        let name = if fold_lowercase {
            field.name().to_ascii_lowercase()
        } else {
            field.name().clone()
        };
        cols.push(SourceColumn {
            name: name.clone(),
            type_oid,
            arrow_type: schema::arrow_type_name(&target_dt)?.to_owned(),
        });
        fields.push(Field::new(name, target_dt, true));
        indices.push(idx);
    }

    Ok((cols, indices, Arc::new(Schema::new(fields))))
}

/// Resolve user-supplied `sort_keys` against the target schema (exact match first,
/// then case-insensitive fallback so `ARRAY['CounterID','EventDate','UserID']`
/// matches lowercase `counterid`, `eventdate`, `userid`).
pub(crate) fn resolve_sort_keys(
    raw_keys: &[String],
    target_schema: &Schema,
) -> Result<Vec<String>> {
    let mut resolved = Vec::with_capacity(raw_keys.len());
    for key in raw_keys {
        if target_schema.index_of(key).is_ok() {
            resolved.push(key.clone());
        } else if let Some(field) = target_schema
            .fields()
            .iter()
            .find(|f| f.name().eq_ignore_ascii_case(key))
        {
            resolved.push(field.name().clone());
        } else {
            return Err(format!("sort key column '{key}' not found in target schema").into());
        }
    }
    Ok(resolved)
}

/// Build DataFusion projection expressions that map, rename, and cast input columns
/// into `source_arrow_schema` (plus optional `regexp_replace_columns` if configured)
/// BEFORE sorting so `SortExec` runs directly on the normalized Arrow types.
fn build_projection_exprs(
    input_schema: &Schema,
    source_arrow_schema: &Schema,
    col_indices: &[usize],
    config: &TableConfig,
    is_tsv: bool,
) -> std::result::Result<(Vec<Expr>, bool), AsyncError> {
    let mut exprs = Vec::with_capacity(col_indices.len() + config.regexp_replace_columns.len());
    let mut needs_post_coerce = false;

    for (&in_idx, target_field) in col_indices.iter().zip(source_arrow_schema.fields()) {
        let in_field = input_schema.field(in_idx);
        let base = col(Column::from_name(in_field.name()));
        let mut expr = if in_field.data_type() == target_field.data_type() {
            base
        } else if matches!(
            (in_field.data_type(), target_field.data_type()),
            (DataType::Binary | DataType::LargeBinary, DataType::Utf8)
                | (
                    DataType::UInt16 | DataType::Int16 | DataType::Int32,
                    DataType::Date32
                )
                | (
                    DataType::Int64 | DataType::UInt32 | DataType::Int32,
                    DataType::Timestamp(TimeUnit::Microsecond, None)
                )
        ) {
            // Handle ClickBench physical Parquet encodings cleanly in Rust via `coerce_column`,
            // OR cast directly for standard sortable expressions if needed.
            match (in_field.data_type(), target_field.data_type()) {
                (DataType::UInt16 | DataType::Int16 | DataType::Int32, DataType::Date32) => {
                    // Cast to Int32 in DataFusion (preserves exact numeric order for Date32),
                    // then reinterpret Int32 -> Date32 in `coerce_column` post-sort.
                    needs_post_coerce = true;
                    datafusion::logical_expr::cast(base, DataType::Int32)
                }
                (
                    DataType::Int64 | DataType::UInt32 | DataType::Int32,
                    DataType::Timestamp(TimeUnit::Microsecond, None),
                ) => {
                    // Preserve exact chronological order as Int64; convert seconds -> micros post-sort.
                    needs_post_coerce = true;
                    datafusion::logical_expr::cast(base, DataType::Int64)
                }
                (DataType::Binary | DataType::LargeBinary, DataType::Utf8) => {
                    needs_post_coerce = true;
                    base
                }
                _ => datafusion::logical_expr::cast(base, target_field.data_type().clone()),
            }
        } else {
            datafusion::logical_expr::cast(base, target_field.data_type().clone())
        };
        if is_tsv && target_field.data_type() == &DataType::Utf8 {
            // Match PostgreSQL COPY TSV text semantics: `\N` is NULL, empty field is `""`.
            expr = when(
                expr.clone().eq(lit("\\N")),
                lit(datafusion::common::ScalarValue::Utf8(None)),
            )
            .when(expr.clone().is_null(), lit(""))
            .otherwise(expr)?;
        }
        exprs.push(expr.alias(target_field.name()));
    }

    for (out_name, [input_col, pattern, replacement]) in &config.regexp_replace_columns {
        let expr = datafusion::functions::regex::expr_fn::regexp_replace(
            col(Column::from_name(input_col)),
            lit(pattern.clone()),
            lit(replacement.clone()),
            Some(lit("g")),
        );
        exprs.push(expr.alias(out_name));
    }

    Ok((exprs, needs_post_coerce))
}

fn coerce_batch_to_schema(
    batch: &RecordBatch,
    target_schema: &SchemaRef,
) -> std::result::Result<RecordBatch, AsyncError> {
    if batch.schema().fields().len() != target_schema.fields().len() {
        return Err("batch column count mismatch during direct ingest".into());
    }
    let mut columns = Vec::with_capacity(target_schema.fields().len());
    for (col, field) in batch.columns().iter().zip(target_schema.fields()) {
        columns.push(coerce_column(col, field.data_type())?);
    }
    Ok(RecordBatch::try_new(target_schema.clone(), columns)?)
}

type EncodedSegment = (i32, i64, Vec<u8>, SegmentMeta);

#[allow(clippy::too_many_arguments)]
fn encode_single_segment(
    ordinal: i32,
    chunks: Vec<RecordBatch>,
    parquet_schema: Schema,
    config: TableConfig,
    sort_keys: Vec<String>,
    vocabs: SummaryVocabularies,
    text_run_token: Option<[u8; 16]>,
    schema_hash: i64,
) -> std::result::Result<EncodedSegment, AsyncError> {
    let mut pipeline = SegmentWriterPipeline::new(
        parquet_schema,
        &config,
        &sort_keys,
        vocabs,
        Vec::new(),
        text_run_token,
        ordinal,
        false,
    )
    .map_err(|e| e.to_string())?;
    let final_schema = pipeline.schema().clone();
    let mut produced: Option<Vec<u8>> = None;
    for batch in chunks {
        pipeline
            .push_batch(batch, &mut |_ord, bytes| {
                produced = Some(bytes);
                Ok(())
            })
            .map_err(|e| e.to_string())?;
    }
    let rows = pipeline
        .finish(&mut |_ord, bytes| {
            produced = Some(bytes);
            Ok(())
        })
        .map_err(|e| e.to_string())?;
    let bytes = produced.ok_or("segment encoder produced no bytes")?;
    let meta = segment_meta::extract_segment_meta(&bytes, &final_schema, schema_hash)
        .map_err(|e| e.to_string())?;
    Ok((ordinal, rows, bytes, meta))
}

async fn sample_ingest_vocabularies(
    ctx: &SessionContext,
    df: DataFrame,
    config: &TableConfig,
    cursor_schema: &SchemaRef,
    length_indices: &[usize],
    parquet_schema: &SchemaRef,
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

    let mut text_hitters: Vec<HeavyHitters<String>> = (0..text_cols.len())
        .map(|_| HeavyHitters::new(SAMPLE_CAPACITY))
        .collect();
    let mut int_hitters: Vec<HeavyHitters<i64>> = (0..int_cols.len())
        .map(|_| HeavyHitters::new(SAMPLE_CAPACITY))
        .collect();

    let text_indices: Vec<usize> = text_cols
        .iter()
        .map(|c| parquet_schema.index_of(c))
        .collect::<std::result::Result<_, _>>()?;
    let int_indices: Vec<usize> = int_cols
        .iter()
        .map(|c| parquet_schema.index_of(c))
        .collect::<std::result::Result<_, _>>()?;

    // Sample first 1M rows for heavy-hitter vocabularies.
    let _ = ctx;
    let sample_df = df.limit(0, Some(1_048_576))?;
    let mut stream = sample_df.execute_stream().await?;
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        if batch.num_rows() == 0 {
            continue;
        }
        let batch = coerce_batch_to_schema(&batch, cursor_schema)?;
        let batch = if length_indices.is_empty() {
            batch
        } else {
            crate::byte_lengths::append(&batch, parquet_schema.clone(), length_indices)
                .map_err(|e| e.to_string())?
        };
        for (slot, &idx) in text_indices.iter().enumerate() {
            if let Some(arr) = batch.column(idx).as_any().downcast_ref::<StringArray>() {
                for v in arr.iter().flatten() {
                    if v.len() <= MAX_WORD_BYTES {
                        text_hitters[slot].observe(v.to_owned());
                    }
                }
            }
        }
        for (slot, &idx) in int_indices.iter().enumerate() {
            let col = batch.column(idx);
            if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
                for v in arr.iter().flatten() {
                    int_hitters[slot].observe(v);
                }
            } else if let Some(arr) = col.as_any().downcast_ref::<Int32Array>() {
                for v in arr.iter().flatten() {
                    int_hitters[slot].observe(i64::from(v));
                }
            } else if let Some(arr) = col.as_any().downcast_ref::<Int16Array>() {
                for v in arr.iter().flatten() {
                    int_hitters[slot].observe(i64::from(v));
                }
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

fn check_interrupts(task: &mut Option<AbortOnDrop>, runtime: &mut Option<tokio::runtime::Runtime>) {
    if unsafe { pg_sys::InterruptPending != 0 } {
        drop(task.take());
        drop(runtime.take());
        pgrx::check_for_interrupts();
    }
}

/// Directly ingest Parquet, CSV, or TSV file(s) into `lamina.segments`, optionally
/// sorting in parallel via DataFusion external sort, without writing a PostgreSQL heap table.
pub fn ingest_file(
    path: &str,
    destination: &str,
    raw_sort_keys: &[String],
    schema_table: Option<pg_sys::Oid>,
    format: IngestFormat,
) -> Result<i64> {
    if !schema::valid_name(destination) {
        return Err("destination must be a lowercase identifier of at most 63 bytes".into());
    }
    let (listing_url, is_dir_or_glob) = resolve_listing_url(path)?;
    let config = TableConfig::from_gucs()?;

    let explicit_source = match schema_table {
        Some(oid) => Some(schema::inspect_schema_template(oid)?),
        None => None,
    };

    let workers = crate::QUERY_WORKERS.get().max(1) as usize;
    let batch_size = crate::BATCH_SIZE.get().max(1024) as usize;
    let memory_limit_bytes = crate::MEMORY_LIMIT_MB.get().max(1) as usize * 1024 * 1024;
    let packed_spill_sort = crate::PACKED_SPILL_SORT.get();

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()?;

    let has_sort_keys = !raw_sort_keys.is_empty();
    let ctx = build_ingest_context(
        memory_limit_bytes,
        workers,
        batch_size,
        has_sort_keys,
        packed_spill_sort,
    )
    .map_err(|e| -> Box<dyn std::error::Error> { e.to_string().into() })?;

    let input_table_name = "__lamina_direct_ingest_input";
    let explicit_arrow_schema = explicit_source.as_ref().map(|s| s.arrow_schema.clone());
    let input_schema = runtime
        .block_on(register_input_table(
            &ctx,
            input_table_name,
            &listing_url,
            is_dir_or_glob,
            &format,
            explicit_arrow_schema.as_ref(),
        ))
        .map_err(|e| -> Box<dyn std::error::Error> { e.to_string().into() })?;

    let (source_columns, col_indices, source_arrow_schema) = resolve_columns_and_mapping(
        &input_schema,
        explicit_source.as_ref().map(|s| s.columns.as_slice()),
    )?;
    let sort_keys = resolve_sort_keys(raw_sort_keys, &source_arrow_schema)?;

    let target = schema::build_target_schemas(&source_arrow_schema, &config, &sort_keys)?;
    SegmentWriterPipeline::validate_config(&source_arrow_schema, &target.parquet_schema, &config)?;

    let is_tsv = matches!(format, IngestFormat::Tsv { .. });
    let (proj_exprs, _needs_post_coerce) = build_projection_exprs(
        &input_schema,
        &source_arrow_schema,
        &col_indices,
        &config,
        is_tsv,
    )
    .map_err(|e| -> Box<dyn std::error::Error> { e.to_string().into() })?;

    let integer_tokens = convert::generate_integer_tokens(config.integer_frequency_columns.len())?;
    let text_run_token = convert::generate_text_run_token(&target.parquet_schema, &sort_keys)?;

    // Sample vocabularies if frequency summaries are configured.
    let needs_sampling = config.frequency_column.is_some()
        || config.frequent_text_lengths.is_some()
        || !config.integer_frequency_columns.is_empty();

    let sample_parquet_schema = Arc::new(target.parquet_schema.clone());
    let vocabs = if needs_sampling {
        let sample_df = runtime
            .block_on(async {
                let df = ctx.table(input_table_name).await?;
                df.select(proj_exprs.clone())
            })
            .map_err(|e| -> Box<dyn std::error::Error> { e.to_string().into() })?;
        runtime
            .block_on(sample_ingest_vocabularies(
                &ctx,
                sample_df,
                &config,
                &target.cursor_schema,
                &target.length_indices,
                &sample_parquet_schema,
            ))
            .map_err(|e| -> Box<dyn std::error::Error> { e.to_string().into() })?
    } else {
        SummaryVocabularies {
            integer_keys: vec![Vec::new(); config.integer_frequency_columns.len()],
            ..Default::default()
        }
    };

    // Build a probe pipeline to obtain the exact finalized Parquet schema (with all
    // summary metadata keys attached) and compute its `PS01` encoding + hash.
    let probe_pipeline = SegmentWriterPipeline::new(
        target.parquet_schema.clone(),
        &config,
        &sort_keys,
        SummaryVocabularies {
            frequency_words: vocabs.frequency_words.clone(),
            integer_keys: vocabs.integer_keys.clone(),
            frequent_text_words: vocabs.frequent_text_words.clone(),
        },
        integer_tokens.clone(),
        text_run_token,
        0,
        true,
    )?;
    let final_parquet_schema = probe_pipeline.schema().clone();
    drop(probe_pipeline);

    let persist_meta = schema::has_v030_segment_meta_columns()?;
    let source_label = format!("direct:{}:{path}", format.tag());

    // Insert the table registration row inside the caller's PostgreSQL transaction.
    let table_id = if schema::has_v030_catalog_columns()? {
        let source_schema_json = pgrx::JsonB(schema::source_schema_to_json(&source_columns));
        let config_json = pgrx::JsonB(config.to_json());
        Spi::connect_mut(|client| {
            client
                .update(
                    "INSERT INTO lamina.tables(name, source_name, sort_keys, source_schema, config, source_relid, delta_table) VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id",
                    None,
                    &[
                        destination.into(),
                        source_label.as_str().into(),
                        sort_keys.clone().into(),
                        source_schema_json.into(),
                        config_json.into(),
                        Option::<pg_sys::Oid>::None.into(),
                        Option::<String>::None.into(),
                    ],
                )?
                .first()
                .get_one::<i64>()
        })?
        .ok_or("table registration failed")?
    } else {
        Spi::connect_mut(|client| {
            client
                .update(
                    "INSERT INTO lamina.tables(name, source_name) VALUES ($1, $2) RETURNING id",
                    None,
                    &[destination.into(), source_label.as_str().into()],
                )?
                .first()
                .get_one::<i64>()
        })?
        .ok_or("table registration failed")?
    };

    let schema_hash = convert::update_table_schema_meta(table_id, &final_parquet_schema)?;

    // Bounded channel keeps at most 2 encoded segments buffered ahead of PG writes.
    let (sender, receiver) = mpsc::sync_channel::<IngestEvent>(2);
    let cursor_schema = target.cursor_schema.clone();
    let length_indices = target.length_indices.clone();
    let parquet_schema_base = target.parquet_schema.clone();
    let final_schema_arc = final_parquet_schema.clone();
    let can_encode_parallel = config.integer_frequency_columns.is_empty();
    let max_in_flight = workers.clamp(1, 16);

    let handle = runtime.spawn(async move {
        let run = async {
            let mut df = ctx.table(input_table_name).await?.select(proj_exprs)?;
            if !sort_keys.is_empty() {
                let sort_exprs: Vec<_> = sort_keys
                    .iter()
                    .map(|k| col(Column::from_name(k)).sort(true, false))
                    .collect();
                df = df.sort(sort_exprs)?;
            }
            let mut stream = df.execute_stream().await?;

            let mut total_rows: i64 = 0;

            if can_encode_parallel {
                let mut next_ordinal: i32 = 0;
                let mut current_batches: Vec<RecordBatch> = Vec::new();
                let mut current_rows: usize = 0;
                let mut in_flight: VecDeque<
                    tokio::task::JoinHandle<std::result::Result<EncodedSegment, AsyncError>>,
                > = VecDeque::new();

                while let Some(batch) = stream.next().await {
                    let batch = batch?;
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    let batch = coerce_batch_to_schema(&batch, &cursor_schema)?;
                    let batch = if length_indices.is_empty() {
                        batch
                    } else {
                        crate::byte_lengths::append(
                            &batch,
                            final_schema_arc.clone(),
                            &length_indices,
                        )
                        .map_err(|e| e.to_string())?
                    };

                    let mut offset = 0;
                    let num_rows = batch.num_rows();
                    while offset < num_rows {
                        let take = (SEGMENT_ROWS - current_rows).min(num_rows - offset);
                        let slice = if offset == 0 && take == num_rows {
                            batch.clone()
                        } else {
                            batch.slice(offset, take)
                        };
                        current_batches.push(slice);
                        current_rows += take;
                        offset += take;

                        if current_rows >= SEGMENT_ROWS {
                            let chunks = std::mem::take(&mut current_batches);
                            current_rows = 0;
                            let ord = next_ordinal;
                            next_ordinal = next_ordinal
                                .checked_add(1)
                                .ok_or("segment ordinal overflow")?;

                            let pq_schema = parquet_schema_base.clone();
                            let cfg = config.clone();
                            let sk = sort_keys.clone();
                            let voc = SummaryVocabularies {
                                frequency_words: vocabs.frequency_words.clone(),
                                integer_keys: Vec::new(),
                                frequent_text_words: vocabs.frequent_text_words.clone(),
                            };
                            let tok = text_run_token;
                            in_flight.push_back(tokio::task::spawn_blocking(move || {
                                encode_single_segment(
                                    ord,
                                    chunks,
                                    pq_schema,
                                    cfg,
                                    sk,
                                    voc,
                                    tok,
                                    schema_hash,
                                )
                            }));

                            if in_flight.len() >= max_in_flight {
                                let (ord, rows, bytes, meta) =
                                    in_flight.pop_front().unwrap().await??;
                                total_rows += rows;
                                sender
                                    .send(IngestEvent::Segment {
                                        ordinal: ord,
                                        bytes,
                                        meta,
                                    })
                                    .map_err(|e| e.to_string())?;
                            }
                        }
                    }
                }

                // Emit final partial segment, or an empty segment 0 for 0-row inputs.
                if current_rows > 0 || (next_ordinal == 0 && in_flight.is_empty()) {
                    let chunks = std::mem::take(&mut current_batches);
                    let ord = next_ordinal;
                    let pq_schema = parquet_schema_base.clone();
                    let cfg = config.clone();
                    let sk = sort_keys.clone();
                    let voc = SummaryVocabularies {
                        frequency_words: vocabs.frequency_words.clone(),
                        integer_keys: Vec::new(),
                        frequent_text_words: vocabs.frequent_text_words.clone(),
                    };
                    let tok = text_run_token;
                    in_flight.push_back(tokio::task::spawn_blocking(move || {
                        encode_single_segment(
                            ord,
                            chunks,
                            pq_schema,
                            cfg,
                            sk,
                            voc,
                            tok,
                            schema_hash,
                        )
                    }));
                }

                while let Some(fut) = in_flight.pop_front() {
                    let (ord, rows, bytes, meta) = fut.await??;
                    total_rows += rows;
                    sender
                        .send(IngestEvent::Segment {
                            ordinal: ord,
                            bytes,
                            meta,
                        })
                        .map_err(|e| e.to_string())?;
                }
            } else {
                // Sequential pipeline for cumulative integer_frequency_columns summaries.
                let mut pipeline = SegmentWriterPipeline::new(
                    parquet_schema_base,
                    &config,
                    &sort_keys,
                    vocabs,
                    integer_tokens,
                    text_run_token,
                    0,
                    true,
                )
                .map_err(|e| e.to_string())?;
                let p_schema = pipeline.schema().clone();

                while let Some(batch) = stream.next().await {
                    let batch = batch?;
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    let batch = coerce_batch_to_schema(&batch, &cursor_schema)?;
                    let batch = if length_indices.is_empty() {
                        batch
                    } else {
                        crate::byte_lengths::append(&batch, p_schema.clone(), &length_indices)
                            .map_err(|e| e.to_string())?
                    };
                    pipeline
                        .push_batch(batch, &mut |ord, bytes| {
                            let meta =
                                segment_meta::extract_segment_meta(&bytes, &p_schema, schema_hash)?;
                            sender
                                .send(IngestEvent::Segment {
                                    ordinal: ord,
                                    bytes,
                                    meta,
                                })
                                .map_err(|e| e.to_string())?;
                            Ok(())
                        })
                        .map_err(|e| e.to_string())?;
                }
                total_rows = pipeline
                    .finish(&mut |ord, bytes| {
                        let meta =
                            segment_meta::extract_segment_meta(&bytes, &p_schema, schema_hash)?;
                        sender
                            .send(IngestEvent::Segment {
                                ordinal: ord,
                                bytes,
                                meta,
                            })
                            .map_err(|e| e.to_string())?;
                        Ok(())
                    })
                    .map_err(|e| e.to_string())?;
            }

            Ok::<i64, AsyncError>(total_rows)
        }
        .await
        .map_err(|e| e.to_string());
        let _ = sender.send(IngestEvent::Complete(run));
    });

    let mut runtime_opt = Some(runtime);
    let mut task = Some(AbortOnDrop(handle));
    let written = loop {
        check_interrupts(&mut task, &mut runtime_opt);
        match receiver.recv_timeout(std::time::Duration::from_millis(10)) {
            Ok(IngestEvent::Segment {
                ordinal,
                bytes,
                meta,
            }) => {
                if persist_meta {
                    convert::store_segment_with_meta(table_id, ordinal, bytes, &meta)?;
                } else {
                    convert::store_segment(table_id, ordinal, bytes)?;
                }
            }
            Ok(IngestEvent::Complete(res)) => {
                break res?;
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(e) => return Err(e.into()),
        }
    };

    drop(task.take());
    drop(runtime_opt.take());

    Spi::run_with_args(
        "UPDATE lamina.tables SET row_count = $1 WHERE id = $2",
        &[written.into(), table_id.into()],
    )?;
    Ok(written)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{BinaryArray, UInt16Array};

    #[test]
    fn normalize_and_coerce_clickbench_physical_types() {
        assert_eq!(
            normalize_arrow_type(&DataType::UInt16).unwrap(),
            (DataType::Int32, 23)
        );
        assert_eq!(
            normalize_arrow_type(&DataType::Binary).unwrap(),
            (DataType::Utf8, 25)
        );
        assert_eq!(
            normalize_arrow_type(&DataType::Timestamp(TimeUnit::Second, Some("UTC".into())))
                .unwrap(),
            (DataType::Timestamp(TimeUnit::Microsecond, None), 1114)
        );

        // UInt16 days -> Date32
        let u16_days: ArrayRef =
            Arc::new(UInt16Array::from(vec![Some(15887u16), None, Some(15917)]));
        let dates = coerce_column(&u16_days, &DataType::Date32).unwrap();
        let d_arr = dates.as_any().downcast_ref::<Date32Array>().unwrap();
        assert_eq!(d_arr.value(0), 15887);
        assert!(d_arr.is_null(1));
        assert_eq!(d_arr.value(2), 15917);

        // Int64 epoch seconds -> TimestampMicrosecond
        let secs: ArrayRef = Arc::new(Int64Array::from(vec![Some(1_373_846_400i64), None]));
        let ts = coerce_column(&secs, &DataType::Timestamp(TimeUnit::Microsecond, None)).unwrap();
        let ts_arr = ts
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(ts_arr.value(0), 1_373_846_400_000_000);
        assert!(ts_arr.is_null(1));

        // Binary with invalid UTF-8 -> lossy Utf8
        let bin: ArrayRef = Arc::new(BinaryArray::from(vec![
            Some(b"hello".as_slice()),
            Some(b"bad\xffutf8".as_slice()),
            None,
        ]));
        let s = coerce_column(&bin, &DataType::Utf8).unwrap();
        let s_arr = s.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(s_arr.value(0), "hello");
        assert_eq!(s_arr.value(1), "bad\u{FFFD}utf8");
        assert!(s_arr.is_null(2));
    }

    #[test]
    fn column_mapping_handles_case_insensitive_and_collision_safe_folding() {
        let input = Schema::new(vec![
            Field::new("CounterID", DataType::Int32, false),
            Field::new("EventDate", DataType::UInt16, false),
            Field::new("UserID", DataType::Int64, false),
        ]);
        let (cols, idx, arrow_schema) = resolve_columns_and_mapping(&input, None).unwrap();
        assert_eq!(idx, vec![0, 1, 2]);
        assert_eq!(cols[0].name, "counterid");
        assert_eq!(cols[1].name, "eventdate");
        assert_eq!(cols[2].name, "userid");
        let resolved = resolve_sort_keys(
            &["CounterID".into(), "EventDate".into(), "UserID".into()],
            &arrow_schema,
        )
        .unwrap();
        assert_eq!(resolved, vec!["counterid", "eventdate", "userid"]);

        // Explicit PostgreSQL schema_table overrides types (e.g. UInt16 -> Date32).
        let explicit = vec![
            SourceColumn {
                name: "counterid".into(),
                type_oid: 23,
                arrow_type: "Int32".into(),
            },
            SourceColumn {
                name: "eventdate".into(),
                type_oid: 1082,
                arrow_type: "Date32".into(),
            },
            SourceColumn {
                name: "userid".into(),
                type_oid: 20,
                arrow_type: "Int64".into(),
            },
        ];
        let (_, idx2, explicit_arrow) =
            resolve_columns_and_mapping(&input, Some(&explicit)).unwrap();
        assert_eq!(idx2, vec![0, 1, 2]);
        assert_eq!(explicit_arrow.field(1).data_type(), &DataType::Date32);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn tsv_and_csv_reading_with_quotes_and_nulls() {
        let dir =
            std::env::temp_dir().join(format!("pg_lamina_ingest_test_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let tsv_path = dir.join("sample.tsv");
        std::fs::write(
            &tsv_path,
            "10\t2013-07-01\t\"quoted\" title\t\n20\t2013-07-02\t\\N\tplain\n",
        )
        .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("d", DataType::Date32, true),
            Field::new("title", DataType::Utf8, true),
            Field::new("tag", DataType::Utf8, true),
        ]));
        let ctx = build_ingest_context(64 * 1024 * 1024, 2, 8192, false, false).unwrap();
        let (url, is_dir) = resolve_listing_url(tsv_path.to_str().unwrap()).unwrap();
        register_input_table(
            &ctx,
            "tsv_in",
            &url,
            is_dir,
            &IngestFormat::Tsv { has_header: false },
            Some(&schema),
        )
        .await
        .unwrap();
        let (proj_exprs, _) = build_projection_exprs(
            &schema,
            &schema,
            &[0, 1, 2, 3],
            &TableConfig::default(),
            true,
        )
        .unwrap();
        let batches = ctx
            .table("tsv_in")
            .await
            .unwrap()
            .select(proj_exprs)
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
        let titles = batches[0]
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(titles.value(0), "\"quoted\" title");
        assert!(titles.is_null(1));
        let tags = batches[0]
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(!tags.is_null(0));
        assert_eq!(tags.value(0), "");
        assert_eq!(tags.value(1), "plain");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
