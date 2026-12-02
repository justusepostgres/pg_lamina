//! Transactional append into existing lamina tables with locking, schema validation,
//! legacy 0.2.0->0.3.0 reconstruction, and segment-0 vocabulary reuse.
use std::collections::{BTreeMap, BTreeSet};

use datafusion::{
    arrow::datatypes::{DataType, Schema},
    parquet::{
        arrow::parquet_to_arrow_schema,
        basic::{Compression, Encoding},
        file::metadata::{ParquetMetaData, ParquetMetaDataReader},
    },
};
use pgrx::prelude::*;
use serde_json::Value;

use crate::{
    byte_lengths,
    convert::{
        self,
        config::TableConfig,
        layout::SegmentHeaderLayout,
        schema::{self, SourceColumn},
        writer::{SegmentWriterPipeline, SummaryVocabularies},
        Result, SORT_COLUMNS_METADATA,
    },
    frequency::{format as freq, integer, sets},
    grouped_distinct::pairs,
    grouped_lengths::{self, text},
    ordered_prefix::format as prefix,
    sealed_distinct::COLUMN_KEY,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Cleanup {
    Drop,
    Truncate,
    Keep,
}

impl Cleanup {
    pub(crate) fn parse(raw: &str) -> Result<Self> {
        match raw.to_ascii_lowercase().as_str() {
            "drop" => Ok(Self::Drop),
            "truncate" => Ok(Self::Truncate),
            "keep" => Ok(Self::Keep),
            _ => Err("cleanup mode must be 'drop', 'truncate', or 'keep'".into()),
        }
    }

    pub(crate) fn execute(self, qualified_name: &str) -> Result<()> {
        match self {
            Self::Drop => Spi::run(&format!("DROP TABLE {qualified_name}"))?,
            Self::Truncate => Spi::run(&format!("TRUNCATE TABLE {qualified_name}"))?,
            Self::Keep => {}
        }
        Ok(())
    }
}

pub(crate) struct LockedTable {
    pub(crate) id: i64,
    pub(crate) sort_keys: Option<Vec<String>>,
    pub(crate) source_schema: Option<Value>,
    pub(crate) config: Option<Value>,
    pub(crate) delta_table: Option<String>,
}

fn lock_table_row_where<'a>(
    where_clause: &str,
    arg: pgrx::datum::DatumWithOid<'a>,
) -> Result<Option<LockedTable>> {
    let sql = format!(
        "SELECT id, row_count, pg_catalog.to_json(sort_keys)::text, source_schema::text, config::text, delta_table FROM lamina.tables WHERE {where_clause} FOR UPDATE"
    );
    Spi::connect_mut(|client| -> Result<Option<LockedTable>> {
        let rows = client.update(&sql, None, &[arg])?;
        let Some(row) = rows.into_iter().next() else {
            return Ok(None);
        };
        let id = row.get::<i64>(1)?.ok_or("missing table id")?;
        let row_count = row.get::<i64>(2)?.ok_or("missing row_count")?;
        if row_count < 0 {
            return Err("invalid negative row_count in lamina.tables".into());
        }
        let sort_keys = row
            .get::<String>(3)?
            .map(|raw| {
                let keys: Vec<Option<String>> = serde_json::from_str(&raw)?;
                keys.into_iter()
                    .map(|k| k.ok_or_else(|| "sort_keys cannot contain NULL".into()))
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?;
        let source_schema = row
            .get::<String>(4)?
            .map(|raw| serde_json::from_str::<Value>(&raw))
            .transpose()?;
        let config = row
            .get::<String>(5)?
            .map(|raw| serde_json::from_str::<Value>(&raw))
            .transpose()?;
        let delta_table = row.get::<String>(6)?;
        Ok(Some(LockedTable {
            id,
            sort_keys,
            source_schema,
            config,
            delta_table,
        }))
    })
}

pub(crate) fn lock_table_row(destination: &str) -> Result<LockedTable> {
    lock_table_row_where("name = $1", destination.into())?
        .ok_or_else(|| format!("lamina table '{destination}' does not exist").into())
}

pub(crate) fn lock_table_row_by_id(table_id: i64) -> Result<LockedTable> {
    lock_table_row_where("id = $1", table_id.into())?
        .ok_or_else(|| format!("lamina table id {table_id} does not exist").into())
}

fn read_segment_zero_slice(
    table_id: i64,
    offset_zero_based: usize,
    len: usize,
) -> Result<Option<Vec<u8>>> {
    let start = i32::try_from(offset_zero_based + 1)?;
    let count = i32::try_from(len)?;
    Ok(Spi::get_one_with_args::<Vec<u8>>(
        "SELECT substring(data FROM $2 FOR $3) FROM lamina.segments WHERE table_id = $1 AND ordinal = 0",
        &[table_id.into(), start.into(), count.into()],
    )?)
}

pub(crate) fn read_segment_zero_parquet_metadata(
    table_id: i64,
) -> Result<Option<(ParquetMetaData, Schema)>> {
    let row = Spi::connect(|client| -> Result<Option<(i64, Vec<u8>)>> {
        let rows = client.select(
            "SELECT octet_length(data)::bigint, substring(data FROM greatest(octet_length(data) - 8192, 0) + 1) FROM lamina.segments WHERE table_id = $1 AND ordinal = 0",
            None,
            &[table_id.into()],
        )?;
        let Some(row) = rows.into_iter().next() else {
            return Ok(None);
        };
        let total_len = row.get::<i64>(1)?.ok_or("missing segment 0 length")?;
        let tail = row.get::<Vec<u8>>(2)?.ok_or("missing segment 0 tail")?;
        Ok(Some((total_len, tail)))
    })?;
    let Some((total_len, tail)) = row else {
        return Ok(None);
    };
    if tail.len() < 8 || &tail[tail.len() - 4..] != b"PAR1" {
        return Err("segment 0 has invalid Parquet trailer".into());
    }
    let footer_len = u32::from_le_bytes(tail[tail.len() - 8..tail.len() - 4].try_into()?) as usize;
    let footer_end = total_len
        .checked_sub(8)
        .ok_or("segment 0 shorter than Parquet trailer")?;
    let footer_start = footer_end
        .checked_sub(footer_len as i64)
        .ok_or("segment 0 Parquet footer length exceeds segment size")?;
    let owned_footer;
    let footer_bytes: &[u8] = if footer_len + 8 <= tail.len() {
        &tail[tail.len() - 8 - footer_len..tail.len() - 8]
    } else {
        owned_footer = read_segment_zero_slice(table_id, footer_start as usize, footer_len)?
            .ok_or("segment 0 disappeared while reading Parquet footer")?;
        if owned_footer.len() != footer_len {
            return Err("truncated Parquet footer in segment 0".into());
        }
        &owned_footer
    };
    let metadata = ParquetMetaDataReader::decode_metadata(footer_bytes)?;
    let schema = parquet_to_arrow_schema(
        metadata.file_metadata().schema_descr(),
        metadata.file_metadata().key_value_metadata(),
    )?;
    Ok(Some((metadata, schema)))
}

pub(crate) fn decode_fqc_words(col_name: &str, data: &[u8]) -> Result<Vec<String>> {
    let Some(rest) = data
        .strip_prefix(b"FQC2")
        .or_else(|| data.strip_prefix(b"FQC1"))
    else {
        return Ok(Vec::new());
    };
    let (&name_len, rest) = rest.split_first().ok_or("truncated FQC header")?;
    if usize::from(name_len) != col_name.len() {
        return Err("segment 0 FQC header column mismatch".into());
    }
    let rest = rest
        .strip_prefix(col_name.as_bytes())
        .ok_or("segment 0 FQC header column name mismatch")?;
    let (&n, mut bytes) = rest.split_first().ok_or("truncated FQC word count")?;
    let n = usize::from(n);
    if n > 128 {
        return Err("invalid FQC word count in segment 0".into());
    }
    let mut words = Vec::with_capacity(n);
    for _ in 0..n {
        let (len_bytes, next) = bytes
            .split_first_chunk::<2>()
            .ok_or("truncated FQC word length")?;
        let word_len = u16::from_le_bytes(*len_bytes) as usize;
        let (word_bytes, next) = next
            .split_at_checked(word_len)
            .ok_or("truncated FQC word")?;
        let word = std::str::from_utf8(word_bytes)?;
        if words
            .last()
            .is_some_and(|prev: &String| prev.as_str() >= word)
        {
            return Err("unsorted FQC vocabulary in segment 0".into());
        }
        words.push(word.to_owned());
        let (_, next) = next
            .split_first_chunk::<4>()
            .ok_or("truncated FQC word count entry")?;
        bytes = next;
    }
    Ok(words)
}

pub(crate) fn decode_text_lengths_words(
    key_idx: usize,
    val_idx: usize,
    data: &[u8],
) -> Result<Vec<String>> {
    if data.len() < 18 || &data[..8] != b"LAMTLEN1" {
        return Ok(Vec::new());
    }
    let stored_key = u32::from_le_bytes(data[8..12].try_into()?) as usize;
    let stored_val = u32::from_le_bytes(data[12..16].try_into()?) as usize;
    if stored_key != key_idx || stored_val != val_idx {
        return Err("segment 0 LAMTLEN1 header column index mismatch".into());
    }
    let count = u16::from_le_bytes(data[16..18].try_into()?) as usize;
    if count > 128 {
        return Err("invalid LAMTLEN1 word count in segment 0".into());
    }
    let mut bytes = &data[18..];
    let mut words = Vec::with_capacity(count);
    for _ in 0..count {
        let (len_bytes, next) = bytes
            .split_first_chunk::<2>()
            .ok_or("truncated LAMTLEN1 word length")?;
        let word_len = u16::from_le_bytes(*len_bytes) as usize;
        let (word_bytes, next) = next
            .split_at_checked(word_len)
            .ok_or("truncated LAMTLEN1 word")?;
        let word = std::str::from_utf8(word_bytes)?;
        if words
            .last()
            .is_some_and(|prev: &String| prev.as_str() >= word)
        {
            return Err("unsorted LAMTLEN1 vocabulary in segment 0".into());
        }
        words.push(word.to_owned());
        bytes = next;
    }
    Ok(words)
}

pub(crate) fn reconstruct_legacy_metadata_from_segment(
    seg0_meta: &ParquetMetaData,
    seg0_schema: &Schema,
) -> Result<(Vec<String>, TableConfig, BTreeSet<String>)> {
    let m = seg0_schema.metadata();
    let sort_keys = m
        .get(SORT_COLUMNS_METADATA)
        .map(|raw| serde_json::from_str::<Vec<String>>(raw))
        .transpose()?
        .unwrap_or_default();

    let mut config = TableConfig {
        distinct_column: m.get(COLUMN_KEY).cloned(),
        ordered_prefix_columns: m
            .get(prefix::KEY)
            .map(|s| serde_json::from_str(s))
            .transpose()?,
        frequency_column: m.get(freq::KEY).cloned(),
        integer_frequency_columns: (0..integer::MAX_COLUMNS)
            .map_while(|slot| m.get(&integer::metadata_key(slot)).cloned())
            .collect(),
        grouped_byte_lengths: m
            .get(grouped_lengths::KEY)
            .map(|s| serde_json::from_str(s))
            .transpose()?,
        frequency_distinct_column: m.get(sets::KEY).cloned(),
        frequent_text_lengths: m
            .get(text::KEY)
            .map(|s| serde_json::from_str(s))
            .transpose()?,
        grouped_distinct_pairs: m
            .get(pairs::KEY)
            .map(|s| serde_json::from_str(s))
            .transpose()?,
        ..TableConfig::default()
    };

    let mut derived_length_cols = BTreeSet::new();
    for field in seg0_schema.fields() {
        if let Some(len_col) = field.metadata().get(byte_lengths::LENGTH_FIELD) {
            let target_field = seg0_schema
                .field_with_name(len_col)
                .map_err(|_| format!("missing byte-length column '{len_col}' in segment 0"))?;
            if target_field.data_type() != &DataType::Int32 {
                return Err(
                    format!("byte-length column '{len_col}' in segment 0 must be Int32").into(),
                );
            }
            config
                .byte_length_columns
                .insert(field.name().clone(), len_col.clone());
            derived_length_cols.insert(len_col.clone());
        }
    }

    if seg0_meta.num_row_groups() > 0 {
        let rg0 = seg0_meta.row_group(0);
        if seg0_meta.num_row_groups() > 1 {
            let rows = rg0.num_rows();
            if (1024..=131_072).contains(&rows) {
                config.row_group_rows = rows as i32;
            }
        }
        let mut codecs = BTreeMap::new();
        for (idx, field) in seg0_schema.fields().iter().enumerate() {
            let Some(col) = rg0.columns().get(idx) else {
                break;
            };
            let codec = match col.compression() {
                Compression::LZ4_RAW | Compression::LZ4 => "lz4",
                Compression::ZSTD(_) => "zstd",
                _ => "zstd",
            };
            codecs.insert(field.name().clone(), codec.to_owned());
            if col.bloom_filter_offset().is_some() {
                config.bloom_columns.push(field.name().clone());
            }
            if matches!(
                field.data_type(),
                DataType::Int16 | DataType::Int32 | DataType::Int64
            ) {
                let has_dict = col
                    .encodings()
                    .any(|e| matches!(e, Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY));
                if !has_dict {
                    if col.encodings().any(|e| e == Encoding::DELTA_BINARY_PACKED) {
                        config
                            .integer_encodings
                            .insert(field.name().clone(), "delta".to_owned());
                    } else if col.encodings().any(|e| e == Encoding::PLAIN) {
                        config
                            .integer_encodings
                            .insert(field.name().clone(), "plain".to_owned());
                    }
                }
            }
        }
        if !codecs.is_empty() && codecs.values().all(|c| c == "lz4") {
            config.storage_compression = "lz4".to_owned();
        } else {
            config.storage_compression = "zstd".to_owned();
            for (name, codec) in codecs {
                if codec != "zstd" {
                    config.column_compression.insert(name, codec);
                }
            }
        }
        config.bloom_columns.sort();
    }

    Ok((sort_keys, config, derived_length_cols))
}

pub(crate) fn reconstruct_legacy_metadata(
    seg0_meta: &ParquetMetaData,
    seg0_schema: &Schema,
    actual: &[SourceColumn],
) -> Result<(Vec<String>, TableConfig)> {
    let (sort_keys, config, derived_length_cols) =
        reconstruct_legacy_metadata_from_segment(seg0_meta, seg0_schema)?;

    let expected_source_fields: Vec<_> = seg0_schema
        .fields()
        .iter()
        .filter(|f| !derived_length_cols.contains(f.name()))
        .collect();

    if expected_source_fields.len() != actual.len() {
        if expected_source_fields.len() > actual.len() {
            return Err(format!(
                "source schema mismatch: legacy table expects {} non-length column(s) (pre-0.3.0 derived columns such as regexp_replace_columns are unrecoverable), got {}",
                expected_source_fields.len(),
                actual.len()
            )
            .into());
        }
        return Err(format!(
            "source schema column count mismatch: expected {}, got {}",
            expected_source_fields.len(),
            actual.len()
        )
        .into());
    }

    for (idx, (exp, act)) in expected_source_fields.iter().zip(actual.iter()).enumerate() {
        let exp_arrow = schema::arrow_type_name(exp.data_type())?;
        if exp.name() != &act.name || exp_arrow != act.arrow_type {
            return Err(format!(
                "source schema mismatch at column {}: expected '{}' ({}), got '{}' ({})",
                idx + 1,
                exp.name(),
                exp_arrow,
                act.name,
                act.arrow_type
            )
            .into());
        }
    }

    Ok((sort_keys, config))
}

pub(crate) fn load_segment_zero_vocabularies(
    table_id: i64,
    config: &TableConfig,
    sort_keys: &[String],
    parquet_schema: &Schema,
) -> Result<SummaryVocabularies> {
    let sorted_distinct_active = sort_keys.first().is_some_and(|name| {
        parquet_schema.field_with_name(name).is_ok_and(|f| {
            matches!(
                f.data_type(),
                DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::Utf8
            )
        })
    });
    let layout = SegmentHeaderLayout::from_flags(
        config.distinct_column.is_some(),
        config.ordered_prefix_columns.is_some(),
        config.frequency_column.is_some(),
        config.integer_frequency_columns.len(),
        sorted_distinct_active,
        config.grouped_byte_lengths.is_some(),
        config.frequency_distinct_column.is_some(),
        config.frequent_text_lengths.is_some(),
        config.grouped_distinct_pairs.is_some(),
    );

    let frequency_words = if let Some(col_name) = &config.frequency_column {
        if let Some(slice) = read_segment_zero_slice(
            table_id,
            SegmentHeaderLayout::FREQUENCY_OFFSET,
            freq::COUNTS_BYTES,
        )? {
            decode_fqc_words(col_name, &slice)?
        } else {
            Vec::new()
        }
    } else {
        Vec::new()
    };

    let frequent_text_words = if let Some([key_col, val_col]) = &config.frequent_text_lengths {
        let at = layout
            .text_lengths
            .ok_or("missing text_lengths slot in SegmentHeaderLayout")?;
        let key_idx = parquet_schema.index_of(key_col)?;
        let val_idx = parquet_schema.index_of(val_col)?;
        if let Some(slice) = read_segment_zero_slice(table_id, at, text::SIZE)? {
            decode_text_lengths_words(key_idx, val_idx, &slice)?
        } else {
            Vec::new()
        }
    } else {
        Vec::new()
    };

    Ok(SummaryVocabularies {
        frequency_words,
        integer_keys: vec![Vec::new(); config.integer_frequency_columns.len()],
        frequent_text_words,
    })
}

fn ensure_source_not_attached_for_append(
    source_oid: pg_sys::Oid,
    table_id: i64,
    destination: &str,
    cleanup: Cleanup,
) -> Result<()> {
    let Some(trig_fn_oid) = Spi::get_one::<pg_sys::Oid>(
        "SELECT pg_catalog.to_regprocedure('lamina._ingest_trigger()')::oid",
    )?
    else {
        return Ok(());
    };
    let triggers: Vec<String> = Spi::connect(|client| -> Result<Vec<String>> {
        let rows = client.select(
            "SELECT t.tgname::text
             FROM pg_catalog.pg_trigger t
             WHERE t.tgrelid = $1
               AND NOT t.tgisinternal
               AND t.tgfoid = $2",
            None,
            &[source_oid.into(), trig_fn_oid.into()],
        )?;
        rows.map(|r| Ok(r.get::<String>(1)?.unwrap_or_default()))
            .collect()
    })?;
    let expected_trig = crate::ingest::trigger_name(table_id);
    if triggers.iter().any(|name| name == &expected_trig) {
        return Err(format!(
            "source table is actively attached to '{destination}' for automatic ingestion; detach it first with lamina.detach_staging_table"
        )
        .into());
    }
    if !triggers.is_empty() && cleanup != Cleanup::Keep {
        return Err(
            "source table is actively attached to another lamina table; detach it first or use cleanup = 'keep'"
                .into(),
        );
    }
    Ok(())
}

pub fn append(source: pg_sys::Oid, destination: &str, cleanup: &str) -> Result<i64> {
    if !schema::valid_name(destination) {
        return Err("destination must be a lowercase identifier of at most 63 bytes".into());
    }
    let cleanup = Cleanup::parse(cleanup)?;

    // Canonical lock order: source heap -> lamina.tables (FOR UPDATE) -> lamina._delta_<id>.
    let inspected = schema::lock_and_inspect_source(source)?;
    let table = lock_table_row(destination)?;
    ensure_source_not_attached_for_append(inspected.oid, table.id, destination, cleanup)?;

    let (sort_keys, config) = match (table.source_schema, table.config) {
        (Some(schema_json), Some(config_json)) => {
            let expected_columns = schema::source_schema_from_json(&schema_json)?;
            let config = TableConfig::from_json(&config_json)?;
            schema::validate_matching_schema(&expected_columns, &inspected.columns)?;
            (table.sort_keys.unwrap_or_default(), config)
        }
        _ => {
            let (seg0_meta, seg0_schema) = read_segment_zero_parquet_metadata(table.id)?
                .ok_or("cannot append to legacy table without segment 0")?;
            reconstruct_legacy_metadata(&seg0_meta, &seg0_schema, &inspected.columns)?
        }
    };

    let target = schema::build_target_schemas(&inspected.arrow_schema, &config, &sort_keys)?;
    SegmentWriterPipeline::validate_config(
        &inspected.arrow_schema,
        &target.parquet_schema,
        &config,
    )?;

    let max_ordinal = Spi::get_one_with_args::<i32>(
        "SELECT COALESCE(MAX(ordinal), -1) FROM lamina.segments WHERE table_id = $1",
        &[table.id.into()],
    )?
    .unwrap_or(-1);
    let start_ordinal = max_ordinal
        .checked_add(1)
        .ok_or("segment ordinal overflow")?;

    let has_rows = Spi::get_one::<bool>(&format!(
        "SELECT EXISTS (SELECT 1 FROM {} LIMIT 1)",
        inspected.qualified_name
    ))?
    .unwrap_or(false);
    if !has_rows {
        cleanup.execute(&inspected.qualified_name)?;
        return Ok(0);
    }

    let vocabs =
        load_segment_zero_vocabularies(table.id, &config, &sort_keys, &target.parquet_schema)?;
    let integer_tokens = convert::generate_integer_tokens(config.integer_frequency_columns.len())?;
    let text_run_token = convert::generate_text_run_token(&target.parquet_schema, &sort_keys)?;

    let mut pipeline = SegmentWriterPipeline::new(
        target.parquet_schema.clone(),
        &config,
        &sort_keys,
        vocabs,
        integer_tokens,
        text_run_token,
        start_ordinal,
        false,
    )?;

    convert::stream_source_into_pipeline(table.id, &inspected, &target, &mut pipeline)?;

    let appended = if pipeline.total() > 0 {
        let written = pipeline
            .finish(&mut |ordinal, bytes| convert::store_segment(table.id, ordinal, bytes))?;
        Spi::run_with_args(
            "UPDATE lamina.tables SET row_count = row_count + $1 WHERE id = $2",
            &[written.into(), table.id.into()],
        )?;
        written
    } else {
        0
    };

    cleanup.execute(&inspected.qualified_name)?;
    Ok(appended)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Arc;

    use datafusion::{
        arrow::{
            array::{Int32Array, Int64Array, StringArray},
            datatypes::{Field, Schema},
            record_batch::RecordBatch,
        },
        parquet::arrow::ArrowWriter,
    };

    #[test]
    fn cleanup_mode_case_insensitive_and_rejection() {
        assert_eq!(Cleanup::parse("drop").unwrap(), Cleanup::Drop);
        assert_eq!(Cleanup::parse("DROP").unwrap(), Cleanup::Drop);
        assert_eq!(Cleanup::parse("Drop").unwrap(), Cleanup::Drop);
        assert_eq!(Cleanup::parse("truncate").unwrap(), Cleanup::Truncate);
        assert_eq!(Cleanup::parse("TRUNCATE").unwrap(), Cleanup::Truncate);
        assert_eq!(Cleanup::parse("keep").unwrap(), Cleanup::Keep);
        assert_eq!(Cleanup::parse("KeEp").unwrap(), Cleanup::Keep);

        for invalid in ["", " drop", "drop ", "delete", "cascade", "none"] {
            assert!(
                Cleanup::parse(invalid).is_err(),
                "expected error for {invalid:?}"
            );
        }
    }

    #[test]
    fn decode_fqc2_and_fqc1_vocabulary_round_trip() {
        let mut writer = freq::Writer::new(
            0,
            "host".to_owned(),
            vec![
                "zebra".to_owned(),
                "alpha".to_owned(),
                "alpha".to_owned(),
                "mid".to_owned(),
            ],
        );
        writer.add("alpha");
        writer.add("other");
        let mut block = [0u8; freq::BLOCK];
        writer.flush(&mut block);

        let decoded = decode_fqc_words("host", &block[..freq::COUNTS_BYTES]).unwrap();
        assert_eq!(decoded, vec!["alpha", "mid", "zebra"]);
        assert!(decode_fqc_words("wrong", &block[..freq::COUNTS_BYTES]).is_err());

        // Legacy FQC1 header (same count prefix format) and zeroed empty block.
        let mut fqc1 = block[..freq::COUNTS_BYTES].to_vec();
        fqc1[..4].copy_from_slice(b"FQC1");
        assert_eq!(
            decode_fqc_words("host", &fqc1).unwrap(),
            vec!["alpha", "mid", "zebra"]
        );

        let zeroed = [0u8; freq::COUNTS_BYTES];
        assert!(decode_fqc_words("host", &zeroed).unwrap().is_empty());
    }

    #[test]
    fn decode_lamtlen1_vocabulary_and_zero_overflow_slot() {
        let mut writer = text::Writer::new(
            0,
            1,
            2148,
            vec!["beta".to_owned(), "alpha".to_owned(), "beta".to_owned()],
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, true),
            Field::new("v", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![Some("alpha"), Some("gamma")])),
                Arc::new(StringArray::from(vec![Some("hello"), Some("world")])),
            ],
        )
        .unwrap();
        writer.add(&batch);
        let mut block = [0u8; text::SIZE];
        writer.finish(&mut block);

        assert_eq!(
            decode_text_lengths_words(0, 1, &block).unwrap(),
            vec!["alpha", "beta"]
        );
        assert!(decode_text_lengths_words(0, 2, &block).is_err());

        // Zeroed overflow slot returns empty vocabulary without error.
        let zeroed = [0u8; text::SIZE];
        assert!(decode_text_lengths_words(0, 1, &zeroed).unwrap().is_empty());
    }

    #[test]
    fn reconstruct_legacy_v020_byte_lengths_and_sort_keys() {
        let mut cfg = TableConfig {
            storage_compression: "lz4".to_owned(),
            integer_encodings: BTreeMap::from([("id".to_owned(), "delta".to_owned())]),
            bloom_columns: vec!["s".to_owned()],
            byte_length_columns: BTreeMap::from([("s".to_owned(), "s_bytes".to_owned())]),
            distinct_column: Some("s".to_owned()),
            frequency_column: Some("s".to_owned()),
            ..TableConfig::default()
        };
        let src_schema = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("s", DataType::Utf8, true),
        ]);
        let sort_keys = vec!["s".to_owned(), "id".to_owned()];
        let (mut pq_schema, _) =
            byte_lengths::layout(&src_schema, cfg.byte_length_columns.clone()).unwrap();
        let mut meta = HashMap::new();
        meta.insert(
            SORT_COLUMNS_METADATA.to_owned(),
            serde_json::to_string(&sort_keys).unwrap(),
        );
        meta.insert(COLUMN_KEY.to_owned(), "s".to_owned());
        meta.insert(freq::KEY.to_owned(), "s".to_owned());
        pq_schema = pq_schema.with_metadata(meta);

        let props = cfg.writer_properties(&pq_schema).unwrap();
        let pq_schema = Arc::new(pq_schema);
        let mut writer = ArrowWriter::try_new(Vec::new(), pq_schema.clone(), Some(props)).unwrap();
        let batch = RecordBatch::try_new(
            pq_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![Some(1), Some(2)])),
                Arc::new(StringArray::from(vec![Some("a"), Some("bb")])),
                Arc::new(Int32Array::from(vec![Some(1), Some(2)])),
            ],
        )
        .unwrap();
        writer.write(&batch).unwrap();
        let file_bytes = writer.into_inner().unwrap();

        let footer_len = u32::from_le_bytes(
            file_bytes[file_bytes.len() - 8..file_bytes.len() - 4]
                .try_into()
                .unwrap(),
        ) as usize;
        let parquet_meta = ParquetMetaDataReader::decode_metadata(
            &file_bytes[file_bytes.len() - 8 - footer_len..file_bytes.len() - 8],
        )
        .unwrap();
        let arrow_schema = parquet_to_arrow_schema(
            parquet_meta.file_metadata().schema_descr(),
            parquet_meta.file_metadata().key_value_metadata(),
        )
        .unwrap();

        let matching = vec![
            SourceColumn {
                name: "id".to_owned(),
                type_oid: 20,
                arrow_type: "Int64".to_owned(),
            },
            SourceColumn {
                name: "s".to_owned(),
                type_oid: 25,
                arrow_type: "Utf8".to_owned(),
            },
        ];
        let (parsed_keys, parsed_cfg) =
            reconstruct_legacy_metadata(&parquet_meta, &arrow_schema, &matching).unwrap();
        assert_eq!(parsed_keys, sort_keys);
        assert_eq!(parsed_cfg.byte_length_columns, cfg.byte_length_columns);
        assert_eq!(parsed_cfg.distinct_column, cfg.distinct_column);
        assert_eq!(parsed_cfg.frequency_column, cfg.frequency_column);
        assert_eq!(parsed_cfg.storage_compression, "lz4");
        assert_eq!(parsed_cfg.integer_encodings, cfg.integer_encodings);
        assert_eq!(parsed_cfg.bloom_columns, cfg.bloom_columns);

        // Pre-0.3.0 unrecorded derived column (e.g. extra column in segment 0) is rejected cleanly.
        let missing_col = vec![matching[0].clone()];
        assert!(reconstruct_legacy_metadata(&parquet_meta, &arrow_schema, &missing_col).is_err());

        // Type mismatch is rejected cleanly.
        let mut wrong_type = matching.clone();
        wrong_type[0].arrow_type = "Int32".to_owned();
        assert!(reconstruct_legacy_metadata(&parquet_meta, &arrow_schema, &wrong_type).is_err());

        // Segment-only reconstruction (used by compact_table) handles pre-0.3.0 materialized
        // derived columns (such as regexp_replace_columns) without a staging table.
        let (seg_keys, seg_cfg, derived_len_cols) =
            reconstruct_legacy_metadata_from_segment(&parquet_meta, &arrow_schema).unwrap();
        assert_eq!(seg_keys, sort_keys);
        assert_eq!(seg_cfg.byte_length_columns, cfg.byte_length_columns);
        assert_eq!(derived_len_cols, BTreeSet::from(["s_bytes".to_owned()]));

        // Ensure unused cfg mut warning avoided.
        cfg.bloom_columns.clear();
        let _ = HashMap::<String, String>::new();
    }
}
