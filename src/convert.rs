//! Transactional heap-to-segment conversion pipeline and submodules.
pub(crate) mod config;
pub(crate) mod fetch;
mod frequency_sample;
pub mod layout;
mod regex_columns;
pub(crate) mod schema;
pub(crate) mod writer;

use std::sync::Arc;

use datafusion::arrow::{
    array::{
        ArrayBuilder, ArrayRef, BooleanBuilder, Date32Builder, Float64Builder, Int16Builder,
        Int32Builder, Int64Builder, StringBuilder, TimestampMicrosecondBuilder,
    },
    datatypes::{DataType, Schema, TimeUnit},
    record_batch::RecordBatch,
};
use pgrx::prelude::*;

pub use layout::SegmentHeaderLayout;
use schema::{builder, field_type, identifier};

pub(crate) type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
pub const SORT_COLUMNS_METADATA: &str = "pg_lamina.sort_columns.v1";
const BATCH_ROWS: i64 = 8192;
pub(crate) const SEGMENT_ROWS: usize = 131_072;

pub(crate) fn store_segment(id: i64, ordinal: i32, data: Vec<u8>) -> Result<()> {
    // Build the bytea inside SPI's memory context so each segment's argument
    // is freed on disconnect, rather than retained for the whole conversion.
    Spi::connect_mut(|client| {
        client
            .update(
                "INSERT INTO lamina.segments(table_id, ordinal, data) VALUES ($1, $2, $3)",
                None,
                &[id.into(), ordinal.into(), data.into()],
            )
            .map(|_| ())
    })?;
    Ok(())
}

pub(crate) fn store_segment_with_meta(
    id: i64,
    ordinal: i32,
    data: Vec<u8>,
    meta: &crate::segment_meta::SegmentMeta,
) -> Result<()> {
    Spi::connect_mut(|client| {
        client
            .update(
                "INSERT INTO lamina.segments(table_id, ordinal, data, byte_size, row_count, footer_len, schema_hash, zone_map, footer) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
                None,
                &[
                    id.into(),
                    ordinal.into(),
                    data.into(),
                    meta.byte_size.into(),
                    meta.row_count.into(),
                    meta.footer_len.into(),
                    meta.schema_hash.into(),
                    meta.zone_map.as_slice().into(),
                    meta.footer.as_slice().into(),
                ],
            )
            .map(|_| ())
    })?;
    Ok(())
}

pub(crate) fn store_segment_for_schema(
    id: i64,
    ordinal: i32,
    data: Vec<u8>,
    schema: &Schema,
    schema_hash: i64,
    persist_meta: bool,
) -> Result<()> {
    if persist_meta {
        let meta = crate::segment_meta::extract_segment_meta(&data, schema, schema_hash)?;
        store_segment_with_meta(id, ordinal, data, &meta)
    } else {
        store_segment(id, ordinal, data)
    }
}

pub(crate) fn update_table_schema_meta(id: i64, schema: &Schema) -> Result<i64> {
    let (schema_bytes, schema_hash) = crate::segment_meta::encode_parquet_schema(schema)?;
    if schema::has_v030_segment_meta_columns()? {
        Spi::connect_mut(|client| {
            client
                .update(
                    "UPDATE lamina.tables SET parquet_schema = $1, schema_hash = $2 WHERE id = $3",
                    None,
                    &[
                        schema_bytes.as_slice().into(),
                        schema_hash.into(),
                        id.into(),
                    ],
                )
                .map(|_| ())
        })?;
    }
    Ok(schema_hash)
}

pub(crate) fn generate_integer_tokens(count: usize) -> Result<Vec<[u8; 32]>> {
    let mut tokens = Vec::with_capacity(count);
    for _ in 0..count {
        let token =
            Spi::get_one::<String>("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")?
                .ok_or("missing conversion identifier")?;
        tokens.push(token.as_bytes().try_into()?);
    }
    Ok(tokens)
}

pub(crate) fn generate_text_run_token(
    schema: &Schema,
    sort_keys: &[String],
) -> Result<Option<[u8; 16]>> {
    let needs_token = sort_keys.first().is_some_and(|name| {
        schema
            .field_with_name(name)
            .is_ok_and(|f| f.data_type() == &DataType::Utf8)
    });
    if !needs_token {
        return Ok(None);
    }
    let bytes =
        Spi::get_one::<Vec<u8>>("SELECT pg_catalog.uuid_send(pg_catalog.gen_random_uuid())")?
            .ok_or("missing sorted conversion identifier")?;
    Ok(Some(bytes.as_slice().try_into()?))
}

fn insert_table_row(
    destination: &str,
    inspected: &schema::InspectedSource,
    sort_keys: &[String],
    config: &config::TableConfig,
) -> Result<i64> {
    if schema::has_v030_catalog_columns()? {
        let sort_keys_vec: Vec<String> = sort_keys.to_vec();
        let source_schema_json = pgrx::JsonB(schema::source_schema_to_json(&inspected.columns));
        let config_json = pgrx::JsonB(config.to_json());
        Spi::connect_mut(|client| {
            client
                .update(
                    "INSERT INTO lamina.tables(name, source_name, sort_keys, source_schema, config, source_relid, delta_table) VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id",
                    None,
                    &[
                        destination.into(),
                        inspected.qualified_name.as_str().into(),
                        sort_keys_vec.into(),
                        source_schema_json.into(),
                        config_json.into(),
                        Option::<pg_sys::Oid>::None.into(),
                        Option::<String>::None.into(),
                    ],
                )?
                .first()
                .get_one::<i64>()
        })?
        .ok_or("table registration failed")
        .map_err(Into::into)
    } else {
        Spi::connect_mut(|client| {
            client
                .update(
                    "INSERT INTO lamina.tables(name, source_name) VALUES ($1, $2) RETURNING id",
                    None,
                    &[destination.into(), inspected.qualified_name.as_str().into()],
                )?
                .first()
                .get_one::<i64>()
        })?
        .ok_or("table registration failed")
        .map_err(Into::into)
    }
}

pub(crate) fn stream_source_into_pipeline(
    table_id: i64,
    inspected: &schema::InspectedSource,
    target: &schema::TargetSchemas,
    pipeline: &mut writer::SegmentWriterPipeline,
) -> Result<()> {
    let schema = pipeline.schema().clone();
    let fetch_schema = if target.length_indices.is_empty() {
        schema.clone()
    } else {
        target.cursor_schema.clone()
    };
    let columns = inspected
        .arrow_schema
        .fields()
        .iter()
        .map(|f| {
            let name = identifier(f.name());
            if f.data_type() == &DataType::Utf8 {
                // bpchar is not directly compatible with pgrx String. Use PG's
                // text cast (including its removal of fixed-width padding).
                format!("{name}::text")
            } else {
                name
            }
        })
        .chain(
            target
                .regex_columns
                .iter()
                .map(|(name, expression)| format!("{expression} AS {}", identifier(name))),
        )
        .collect::<Vec<_>>()
        .join(", ");
    let order_by = if target.sort_expressions.is_empty() {
        String::new()
    } else {
        format!(" ORDER BY {}", target.sort_expressions.join(", "))
    };
    let cursor_name = Spi::connect(|client| -> Result<String> {
        Ok(client
            .try_open_cursor(
                &format!(
                    "SELECT {columns} FROM {}{order_by}",
                    inspected.qualified_name
                ),
                &[],
            )?
            .detach_into_name())
    })?;

    let persist_meta = schema::has_v030_segment_meta_columns()?;
    let (_, schema_hash) = crate::segment_meta::encode_parquet_schema(pipeline.schema())?;
    loop {
        pgrx::check_for_interrupts();
        // A fresh SPI session per fetch frees PostgreSQL's batch allocations.
        let batch = Spi::connect(|client| -> Result<Option<RecordBatch>> {
            let mut cursor = client.find_cursor(&cursor_name)?;
            let Some(batch) = fetch::next(&mut cursor, &fetch_schema)? else {
                return Ok(None);
            };
            cursor.detach_into_name();
            Ok(Some(batch))
        })?;
        let Some(batch) = batch else {
            break;
        };
        let batch = if target.length_indices.is_empty() {
            batch
        } else {
            crate::byte_lengths::append(&batch, schema.clone(), &target.length_indices)?
        };
        pipeline.push_batch(batch, &mut |ordinal, bytes| {
            store_segment_for_schema(table_id, ordinal, bytes, &schema, schema_hash, persist_meta)
        })?;
    }
    Ok(())
}

/// Transactional heap-to-segment conversion that preserves the source heap table
/// and attaches automatic delta ingestion when 0.3.0 catalog/trigger support exists.
pub fn convert(source: pg_sys::Oid, destination: &str, sort_keys: &[String]) -> Result<i64> {
    if !schema::valid_name(destination) {
        return Err("destination must be a lowercase identifier of at most 63 bytes".into());
    }
    let inspected = schema::lock_and_inspect_source(source)?;
    let config = config::TableConfig::from_gucs()?;
    let target = schema::build_target_schemas(&inspected.arrow_schema, &config, sort_keys)?;
    writer::SegmentWriterPipeline::validate_config(
        &inspected.arrow_schema,
        &target.parquet_schema,
        &config,
    )?;

    let freq_expression = config.frequency_column.as_ref().map(|name| {
        target
            .regex_columns
            .get(name)
            .cloned()
            .unwrap_or_else(|| identifier(name))
    });
    let sampled = frequency_sample::candidates(
        &inspected.qualified_name,
        freq_expression.as_deref(),
        &config.integer_frequency_columns,
    )?;
    let frequent_text_words = if let Some([key, _]) = &config.frequent_text_lengths {
        let expression = target
            .regex_columns
            .get(key)
            .cloned()
            .unwrap_or_else(|| identifier(key));
        frequency_sample::candidates(&inspected.qualified_name, Some(&expression), &[])?.words
    } else {
        Vec::new()
    };

    let integer_tokens = generate_integer_tokens(config.integer_frequency_columns.len())?;
    let text_run_token = generate_text_run_token(&target.parquet_schema, sort_keys)?;
    let vocabs = writer::SummaryVocabularies {
        frequency_words: sampled.words,
        integer_keys: sampled.integers,
        frequent_text_words,
    };

    let mut pipeline = writer::SegmentWriterPipeline::new(
        target.parquet_schema.clone(),
        &config,
        sort_keys,
        vocabs,
        integer_tokens,
        text_run_token,
        0,
        true,
    )?;

    let id = insert_table_row(destination, &inspected, sort_keys, &config)?;
    let pipeline_schema = pipeline.schema().clone();
    let persist_meta = schema::has_v030_segment_meta_columns()?;
    let schema_hash = update_table_schema_meta(id, &pipeline_schema)?;
    stream_source_into_pipeline(id, &inspected, &target, &mut pipeline)?;

    let total = pipeline.finish(&mut |ordinal, bytes| {
        store_segment_for_schema(
            id,
            ordinal,
            bytes,
            &pipeline_schema,
            schema_hash,
            persist_meta,
        )
    })?;
    Spi::run_with_args(
        "UPDATE lamina.tables SET row_count=$1 WHERE id=$2",
        &[total.into(), id.into()],
    )?;
    if schema::has_v030_ingest_support()? {
        crate::ingest::provision_and_attach_locked(id, &inspected)?;
    }
    Ok(total)
}
