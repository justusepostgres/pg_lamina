mod fetch;
mod frequency_sample;
mod regex_columns;
use std::{
    collections::{BTreeSet, HashMap},
    sync::Arc,
};

use crate::frequency::{format as freq, integer};
use crate::grouped_distinct::pairs;
use crate::ordered_prefix::format as prefix;
use crate::sealed_distinct::{format as distinct, sorted, Values, COLUMN_KEY};
use datafusion::arrow::{
    array::{
        ArrayBuilder, ArrayRef, BooleanBuilder, Date32Builder, Float64Builder, Int16Builder,
        Int32Builder, Int64Builder, StringBuilder, TimestampMicrosecondBuilder,
    },
    datatypes::{DataType, Field, Schema, TimeUnit},
    record_batch::RecordBatch,
};
use datafusion::parquet::{
    arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties,
};
use pgrx::prelude::*;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
pub const SORT_COLUMNS_METADATA: &str = "pg_lamina.sort_columns.v1";
const BATCH_ROWS: i64 = 8192;
const SEGMENT_ROWS: usize = 131_072;

pub fn identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 63
        && name
            .bytes()
            .enumerate()
            .all(|(i, c)| c == b'_' || c.is_ascii_lowercase() || (i > 0 && c.is_ascii_digit()))
}

fn field_type(oid: u32) -> Result<DataType> {
    Ok(match oid {
        16 => DataType::Boolean,
        20 => DataType::Int64,
        21 => DataType::Int16,
        23 => DataType::Int32,
        1082 => DataType::Date32,
        1114 => DataType::Timestamp(TimeUnit::Microsecond, None),
        701 => DataType::Float64,
        25 | 1042 | 1043 => DataType::Utf8,
        _ => return Err(format!("unsupported PostgreSQL type OID {oid}; supported: boolean, smallint, integer, bigint, date, timestamp, double precision, text, varchar, char").into()),
    })
}

fn builder(ty: &DataType) -> Box<dyn ArrayBuilder> {
    match ty {
        DataType::Boolean => Box::new(BooleanBuilder::new()),
        DataType::Int16 => Box::new(Int16Builder::new()),
        DataType::Date32 => Box::new(Date32Builder::new()),
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            Box::new(TimestampMicrosecondBuilder::new())
        }
        DataType::Int32 => Box::new(Int32Builder::new()),
        DataType::Int64 => Box::new(Int64Builder::new()),
        DataType::Float64 => Box::new(Float64Builder::new()),
        DataType::Utf8 => Box::new(StringBuilder::new()),
        _ => unreachable!("types validated before reading"),
    }
}

fn store_segment(id: i64, ordinal: i32, data: Vec<u8>) -> Result<()> {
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

fn writer_properties(schema: &Schema) -> Result<WriterProperties> {
    let mut properties = WriterProperties::builder()
        .set_compression(match crate::STORAGE_COMPRESSION.get() {
            crate::StorageCompression::Zstd => Compression::ZSTD(Default::default()),
            crate::StorageCompression::Lz4 => Compression::LZ4_RAW,
        })
        .set_dictionary_page_size_limit(crate::DICTIONARY_LIMIT_KB.get() as usize * 1024)
        .set_max_row_group_row_count(Some(crate::ROW_GROUP_ROWS.get() as usize));
    let setting = crate::COLUMN_DICTIONARY_LIMIT_KB.get();
    let limits: std::collections::BTreeMap<String, u32> = serde_json::from_str(
        setting
            .as_ref()
            .map(|s| s.to_str())
            .transpose()?
            .unwrap_or("{}"),
    )?;
    for (name, kib) in limits {
        schema.field_with_name(&name)?;
        if !(64..=16384).contains(&kib) {
            return Err(format!("dictionary limit for {name} must be 64 to 16384 KiB").into());
        }
        properties = properties.set_column_dictionary_page_size_limit(
            datafusion::parquet::schema::types::ColumnPath::new(vec![name]),
            kib as usize * 1024,
        );
    }
    let setting = crate::COLUMN_COMPRESSION.get();
    let overrides: serde_json::Value = serde_json::from_str(
        setting
            .as_ref()
            .map(|s| s.to_str())
            .transpose()?
            .unwrap_or("{}"),
    )?;
    let overrides = overrides
        .as_object()
        .ok_or("lamina.column_compression must be a JSON object")?;
    for (name, codec) in overrides {
        schema
            .field_with_name(name)
            .map_err(|_| format!("unknown compression column: {name}"))?;
        let compression = match codec.as_str() {
            Some("zstd") => Compression::ZSTD(Default::default()),
            Some("lz4") => Compression::LZ4_RAW,
            _ => return Err(format!("compression for column {name} must be zstd or lz4").into()),
        };
        // PostgreSQL identifiers containing dots are one field, not nested paths.
        properties = properties.set_column_compression(
            datafusion::parquet::schema::types::ColumnPath::new(vec![name.clone()]),
            compression,
        );
    }
    let setting = crate::INTEGER_ENCODINGS.get();
    let encodings: std::collections::BTreeMap<String, String> = serde_json::from_str(
        setting
            .as_ref()
            .map(|s| s.to_str())
            .transpose()?
            .unwrap_or("{}"),
    )?;
    for (name, encoding) in encodings {
        if !matches!(
            schema.field_with_name(&name)?.data_type(),
            DataType::Int16 | DataType::Int32 | DataType::Int64
        ) {
            return Err(
                format!("integer_encodings requires a signed integer column: {name}").into(),
            );
        }
        use datafusion::parquet::basic::Encoding;
        let encoding = match encoding.as_str() {
            "plain" => Encoding::PLAIN,
            "delta" => Encoding::DELTA_BINARY_PACKED,
            _ => return Err(format!("integer encoding for {name} must be plain or delta").into()),
        };
        let path = datafusion::parquet::schema::types::ColumnPath::new(vec![name]);
        properties = properties
            .set_column_dictionary_enabled(path.clone(), false)
            .set_column_encoding(path, encoding);
    }
    if let Some(setting) = crate::BLOOM_COLUMNS.get() {
        let names: Vec<String> = serde_json::from_str(setting.to_str()?)?;
        for name in names.into_iter().collect::<BTreeSet<_>>() {
            schema.field_with_name(&name)?;
            let column = datafusion::parquet::schema::types::ColumnPath::new(vec![name]);
            properties = properties
                .set_column_bloom_filter_enabled(column.clone(), true)
                .set_column_bloom_filter_max_ndv(column.clone(), crate::ROW_GROUP_ROWS.get() as u64)
                .set_column_bloom_filter_fpp(column, 0.01);
        }
    }
    Ok(properties.build())
}

fn writer(
    schema: Arc<Schema>,
    properties: &WriterProperties,
    integer_columns: usize,
) -> Result<ArrowWriter<Vec<u8>>> {
    let frequency = schema.metadata().contains_key(freq::KEY);
    let ordered = frequency || schema.metadata().contains_key(prefix::KEY);
    let indexed = ordered || schema.metadata().contains_key(COLUMN_KEY);
    let sorted_key = schema.metadata().contains_key(sorted::KEY);
    let grouped_lengths = schema.metadata().contains_key(crate::grouped_lengths::KEY);
    let frequency_sets = schema.metadata().contains_key(crate::frequency::sets::KEY);
    let text_lengths = schema
        .metadata()
        .contains_key(crate::grouped_lengths::text::KEY);
    let grouped_pairs = schema.metadata().contains_key(pairs::KEY);
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, Some(properties.clone()))?;
    if indexed {
        writer.write_all(&[0; distinct::HEADER])?;
    }
    if ordered {
        writer.write_all(&[0; prefix::BLOCK])?;
    }
    if frequency {
        writer.write_all(&[0; freq::BLOCK])?;
    }
    for _ in 0..integer_columns {
        writer.write_all(&[0; integer::SIZE])?;
    }
    if sorted_key {
        writer.write_all(&[0; sorted::SIZE])?;
    }
    if grouped_lengths {
        writer.write_all(&[0; crate::grouped_lengths::SIZE])?;
    }
    if frequency_sets {
        writer.write_all(&[0; crate::frequency::sets::HEADER])?;
    }
    if text_lengths {
        writer.write_all(&[0; crate::grouped_lengths::text::SIZE])?;
    }
    if grouped_pairs {
        writer.write_all(&[0; pairs::HEADER])?;
    }
    Ok(writer)
}

fn finish_segment(
    mut output: ArrowWriter<Vec<u8>>,
    column: Option<(&str, usize)>,
    values: &mut Values,
    prefix_names: Option<&[String; 2]>,
    prefix_values: &mut prefix::Builder,
    frequency: Option<&mut freq::Writer>,
    frequency_sets: Option<&mut crate::frequency::sets::Builder>,
    grouped_lengths: Option<&mut crate::grouped_lengths::Writer>,
    text_lengths: Option<&mut crate::grouped_lengths::text::Writer>,
    grouped_pairs: Option<&mut pairs::Writer>,
    numeric: (&[integer::Writer], i32, bool),
    sorted: Option<(usize, [u8; sorted::SIZE])>,
) -> Result<Vec<u8>> {
    let mut header = None;
    if let Some((name, index)) = column {
        output.flush()?;
        if let Some((payload, marker)) = values.finish(name, index, output.bytes_written()) {
            header = Some(marker);
            output.write_all(&payload)?;
        }
    }
    let mut set_header = None;
    if let Some(sets) = frequency_sets {
        output.flush()?;
        if let Some((at, marker, payload)) = sets.finish(output.bytes_written()) {
            output.write_all(&payload)?;
            set_header = Some((at, marker));
        }
    }
    let mut grouped_header = None;
    if let Some(summary) = grouped_lengths {
        output.flush()?;
        if let Some((at, marker, payload)) = summary.finish(output.bytes_written()) {
            output.write_all(&payload)?;
            grouped_header = Some((at, marker));
        }
    }
    let mut pair_header = None;
    if let Some(pairs) = grouped_pairs {
        output.flush()?;
        let (header, data) = pairs.finish(output.bytes_written());
        output.write_all(&data)?;
        pair_header = Some((pairs.at, header));
    }
    let mut file = output.into_inner()?;
    if let Some((at, header)) = pair_header {
        file[at..at + pairs::HEADER].copy_from_slice(&header);
    }
    if let Some((at, marker)) = set_header {
        file[at..at + marker.len()].copy_from_slice(&marker);
    }
    let offset = 4 + distinct::HEADER;
    if let Some(header) = header {
        file[4..offset].copy_from_slice(&header);
    }
    if let Some(names) = prefix_names {
        let block = std::mem::take(prefix_values).finish(names);
        file[offset..offset + prefix::BLOCK].copy_from_slice(&block);
    }
    if let Some(freq) = frequency {
        freq.flush(&mut file[freq::OFFSET..freq::OFFSET + freq::BLOCK]);
    }
    let (summaries, ordinal, last) = numeric;
    for summary in summaries {
        summary.write(
            &mut file[summary.offset..summary.offset + integer::SIZE],
            ordinal,
            last,
        );
    }
    if let Some((offset, block)) = sorted {
        file[offset..offset + sorted::SIZE].copy_from_slice(&block);
    }
    if let Some((at, marker)) = grouped_header {
        file[at..at + marker.len()].copy_from_slice(&marker);
    }
    if let Some(summary) = text_lengths {
        summary.finish(&mut file[summary.at..summary.at + crate::grouped_lengths::text::SIZE]);
    }
    Ok(file)
}

/// An offline, transactional cutover. Never CASCADE: dependencies must be migrated explicitly.
pub fn convert(source: pg_sys::Oid, destination: &str, sort_keys: &[String]) -> Result<i64> {
    if !valid_name(destination) {
        return Err("destination must be a lowercase identifier of at most 63 bytes".into());
    }
    let source_oid = source.to_u32();
    let source_name = Spi::get_one::<String>(&format!(
        "SELECT format('%I.%I', n.nspname, c.relname) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE c.oid={source_oid} AND n.nspname NOT IN ('lamina','pg_catalog','information_schema') AND n.nspname NOT LIKE 'pg_toast%'"
    ))?.ok_or("source table does not exist or is in a reserved schema")?;

    Spi::run(&format!(
        "LOCK TABLE {source_name} IN ACCESS EXCLUSIVE MODE"
    ))?;
    if Spi::get_one_with_args::<pg_sys::Oid>(
        "SELECT pg_catalog.to_regclass($1)::oid",
        &[source_name.as_str().into()],
    )? != Some(source)
    {
        return Err("source identity changed while acquiring conversion lock; retry".into());
    }
    let supported = Spi::get_one::<bool>(&format!(
        "SELECT c.relkind='r' AND c.relpersistence='p' AND a.amname='heap' AND NOT c.relispartition AND NOT EXISTS (SELECT FROM pg_catalog.pg_inherits i WHERE i.inhparent=c.oid OR i.inhrelid=c.oid) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_am a ON a.oid=c.relam WHERE c.oid={source_oid}"
    ))?.unwrap_or(false);
    if !supported {
        return Err("prototype conversion requires an ordinary logged heap table without inheritance or partitions".into());
    }

    let fields: Vec<Field> = Spi::connect(|client| -> Result<_> {
        let rows = client.select(&format!(
            "SELECT attname::text, atttypid::bigint FROM pg_catalog.pg_attribute WHERE attrelid={source_oid} AND attnum>0 AND NOT attisdropped ORDER BY attnum"
        ), None, &[])?;
        rows.map(|row| {
            let name = row.get::<String>(1)?.ok_or("missing column name")?;
            let oid = row.get::<i64>(2)?.ok_or("missing type OID")?;
            Ok(Field::new(name, field_type(oid as u32)?, true))
        })
        .collect()
    })?;
    if fields.is_empty() {
        return Err("zero-column tables are unsupported".into());
    }
    let source_schema = Arc::new(Schema::new(fields));
    let regex_columns = regex_columns::projections(&source_schema)?;
    let mut cursor_fields = source_schema.fields().to_vec();
    cursor_fields.extend(
        regex_columns
            .keys()
            .map(|name| Arc::new(Field::new(name, DataType::Utf8, true))),
    );
    let cursor_schema = Arc::new(Schema::new(cursor_fields));
    let setting = crate::BYTE_LENGTH_COLUMNS.get();
    let configured = setting
        .as_ref()
        .map(|s| s.to_str())
        .transpose()?
        .unwrap_or("{}");
    let lengths = serde_json::from_str(configured)?;
    let (mut schema, length_indices) = crate::byte_lengths::layout(&cursor_schema, lengths)?;
    let mut seen = BTreeSet::new();
    let mut sort_expressions = Vec::new();
    for key in sort_keys {
        if !seen.insert(key) {
            return Err(format!("duplicate sort key: {key}").into());
        }
        let field = cursor_schema.field_with_name(key)?;
        let expression = match field.data_type() {
            DataType::Utf8 => format!(
                "{}::text COLLATE \"C\"",
                regex_columns
                    .get(key)
                    .cloned()
                    .unwrap_or_else(|| identifier(key))
            ),
            DataType::Boolean
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::Timestamp(TimeUnit::Microsecond, None) => identifier(key),
            _ => {
                return Err(format!(
                "unsupported sort key type for {key}; floating point sort keys are not supported"
            )
                .into())
            }
        };
        sort_expressions.push(format!("{expression} ASC NULLS LAST"));
    }
    if !sort_keys.is_empty() {
        schema = schema.with_metadata(HashMap::from([(
            SORT_COLUMNS_METADATA.to_owned(),
            serde_json::to_string(sort_keys)?,
        )]));
    }
    let setting = crate::DISTINCT_COLUMN.get();
    let name = setting
        .as_ref()
        .map(|s| s.to_str())
        .transpose()?
        .filter(|s| !s.is_empty());
    let mut distinct_values = Values::Text(Default::default());
    let column = if let Some(name) = name {
        let index = schema.index_of(name)?;
        match schema.field(index).data_type() {
            DataType::Utf8 => {}
            DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                distinct_values = Values::Integer(Default::default())
            }
            _ => {
                return Err(
                    "lamina.distinct_column requires a text or signed integer column".into(),
                )
            }
        }
        let mut metadata = schema.metadata().clone();
        metadata.insert(COLUMN_KEY.to_owned(), name.to_owned());
        schema = schema.with_metadata(metadata);
        Some((name, index))
    } else {
        None
    };
    let setting = crate::ORDERED_PREFIX_COLUMNS.get();
    let prefix_names: Option<[String; 2]> = setting
        .as_ref()
        .map(|s| s.to_str())
        .transpose()?
        .filter(|s| !s.is_empty())
        .map(serde_json::from_str)
        .transpose()?;
    let mut prefix_indices = None;
    if let Some(names) = &prefix_names {
        let time = schema.index_of(&names[0])?;
        let text = schema.index_of(&names[1])?;
        if schema.field(time).data_type() != &DataType::Timestamp(TimeUnit::Microsecond, None)
            || schema.field(text).data_type() != &DataType::Utf8
        {
            return Err("ordered_prefix_columns requires a timestamp and a text column".into());
        }
        let mut metadata = schema.metadata().clone();
        metadata.insert(prefix::KEY.to_owned(), serde_json::to_string(names)?);
        schema = schema.with_metadata(metadata);
        prefix_indices = Some((time, text));
    }
    let setting = crate::FREQUENCY_COLUMN.get();
    let text_name = setting
        .as_ref()
        .map(|s| s.to_str())
        .transpose()?
        .filter(|s| !s.is_empty());
    let mut text_column = None;
    if let Some(name) = text_name {
        let index = schema.index_of(name)?;
        if schema.field(index).data_type() != &DataType::Utf8 {
            return Err("lamina.frequency_column requires a text column".into());
        }
        let expression = regex_columns
            .get(name)
            .cloned()
            .unwrap_or_else(|| identifier(name));
        text_column = Some((index, name, expression));
    }
    let setting = crate::INTEGER_FREQUENCY_COLUMN.get();
    let single = setting
        .as_ref()
        .map(|s| s.to_str())
        .transpose()?
        .filter(|s| !s.is_empty());
    let list_setting = crate::INTEGER_FREQUENCY_COLUMNS.get();
    let list = list_setting
        .as_ref()
        .map(|s| s.to_str())
        .transpose()?
        .filter(|s| !s.is_empty());
    let names: Vec<String> = match (single, list) {
        (Some(_), Some(_)) => return Err("set only one integer frequency column option".into()),
        (_, Some(json)) => serde_json::from_str(json)?,
        (Some(name), _) => vec![name.to_owned()],
        _ => Vec::new(),
    };
    if names.len() > integer::MAX_COLUMNS
        || names.iter().collect::<BTreeSet<_>>().len() != names.len()
    {
        return Err(
            "integer frequency columns must be distinct and contain at most eight names".into(),
        );
    }
    let mut numeric = Vec::new();
    let indices: Vec<_> = names
        .iter()
        .map(|name| -> Result<usize> {
            let index = source_schema.index_of(name)?;
            if !matches!(
                schema.field(index).data_type(),
                DataType::Int16 | DataType::Int32 | DataType::Int64
            ) {
                return Err("integer frequency summaries require signed integer columns".into());
            }
            Ok(index)
        })
        .collect::<Result<_>>()?;
    let expression = text_column.as_ref().map(|(_, _, expr)| expr.as_str());
    let frequency_sample::Candidates { words, integers } =
        frequency_sample::candidates(&source_name, expression, &names)?;
    let mut frequency = text_column.map(|(index, name, _)| {
        schema
            .metadata
            .insert(freq::KEY.to_owned(), name.to_owned());
        freq::Writer::new(index, name.to_owned(), words)
    });
    for (slot, ((name, index), keys)) in names.iter().zip(indices).zip(integers).enumerate() {
        let token =
            Spi::get_one::<String>("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")?
                .ok_or("missing conversion identifier")?;
        let token = token.as_bytes().try_into()?;
        numeric.push(integer::Writer::new(
            index,
            integer::offset(&schema) + slot * integer::SIZE,
            name.to_owned(),
            token,
            keys,
        ));
        let mut metadata = schema.metadata().clone();
        metadata.insert(integer::metadata_key(slot), name.to_owned());
        schema = schema.with_metadata(metadata);
    }
    let sorted_key = sort_keys.first().and_then(|name| {
        let index = schema.index_of(name).ok()?;
        matches!(
            schema.field(index).data_type(),
            DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::Utf8
        )
        .then(|| (name.as_str(), index, sorted::offset(&schema)))
    });
    if let Some((name, _, _)) = sorted_key {
        let mut metadata = schema.metadata().clone();
        metadata.insert(sorted::KEY.to_owned(), name.to_owned());
        schema = schema.with_metadata(metadata);
    }
    let setting = crate::GROUPED_BYTE_LENGTHS.get();
    let mut grouped_lengths = setting
        .as_ref()
        .map(|s| s.to_str())
        .transpose()?
        .filter(|s| !s.is_empty())
        .map(|s| crate::grouped_lengths::Writer::configure(&mut schema, s))
        .transpose()?;
    let set_value = crate::FREQUENCY_DISTINCT_COLUMN.get();
    let mut frequency_sets = if let Some(value) = set_value
        .as_ref()
        .map(|s| s.to_str())
        .transpose()?
        .filter(|s| !s.is_empty())
    {
        let counts = frequency
            .as_ref()
            .ok_or("lamina.frequency_distinct_column requires lamina.frequency_column")?;
        Some(crate::frequency::sets::Builder::configure(
            &mut schema,
            counts,
            value,
        )?)
    } else {
        None
    };
    let mut text_lengths = None;
    if let Some(config) = crate::FREQUENT_TEXT_LENGTHS
        .get()
        .as_ref()
        .map(|s| s.to_str())
        .transpose()?
        .filter(|s| !s.is_empty())
    {
        use crate::grouped_lengths::text;
        let [key, value]: [String; 2] = serde_json::from_str(config)?;
        let k = schema.index_of(&key)?;
        let v = schema.index_of(&value)?;
        if [k, v]
            .iter()
            .any(|&i| schema.field(i).data_type() != &DataType::Utf8)
        {
            return Err("frequent_text_lengths requires two text columns".into());
        }
        let expression = regex_columns
            .get(&key)
            .cloned()
            .unwrap_or_else(|| identifier(&key));
        let sampled = frequency_sample::candidates(&source_name, Some(&expression), &[])?;
        text_lengths = Some(text::Writer::new(
            k,
            v,
            text::offset(&schema),
            sampled.words,
        ));
        schema.metadata.insert(text::KEY.into(), config.into());
    }
    let pair_setting = crate::GROUPED_DISTINCT_PAIRS.get();
    let mut grouped_pairs = pair_setting
        .as_ref()
        .map(|s| s.to_str())
        .transpose()?
        .filter(|s| !s.is_empty())
        .map(|s| pairs::Writer::configure(&mut schema, s))
        .transpose()?;
    let mut runs = sorted::Runs::default();
    let mut text_runs = if sorted_key
        .is_some_and(|(_, index, _)| schema.field(index).data_type() == &DataType::Utf8)
    {
        let bytes =
            Spi::get_one::<Vec<u8>>("SELECT pg_catalog.uuid_send(pg_catalog.gen_random_uuid())")?
                .ok_or("missing sorted conversion identifier")?;
        Some(sorted::TextRuns::new(bytes.as_slice().try_into()?))
    } else {
        None
    };
    let mut prefix_values = prefix::Builder::default();
    let schema = Arc::new(schema);
    // Validate even empty tables, before registering or reading source rows.
    let properties = writer_properties(&schema)?;
    let order_by = if sort_expressions.is_empty() {
        String::new()
    } else {
        format!(" ORDER BY {}", sort_expressions.join(", "))
    };
    let id = Spi::connect_mut(|client| {
        client
            .update(
                "INSERT INTO lamina.tables(name, source_name) VALUES ($1, $2) RETURNING id",
                None,
                &[destination.into(), source_name.as_str().into()],
            )?
            .first()
            .get_one::<i64>()
    })?
    .ok_or("table registration failed")?;

    let fetch_schema = if length_indices.is_empty() {
        schema.clone()
    } else {
        cursor_schema
    };
    let columns = source_schema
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
            regex_columns
                .iter()
                .map(|(name, expression)| format!("{expression} AS {}", identifier(name))),
        )
        .collect::<Vec<_>>()
        .join(", ");
    let cursor_name = Spi::connect(|client| -> Result<String> {
        Ok(client
            .try_open_cursor(
                &format!("SELECT {columns} FROM {source_name}{order_by}"),
                &[],
            )?
            .detach_into_name())
    })?;
    let total = {
        let mut output = writer(schema.clone(), &properties, numeric.len())?;
        let mut segment_rows = 0;
        let mut ordinal = 0;
        let mut total = 0;
        loop {
            pgrx::check_for_interrupts!();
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
            let batch = if length_indices.is_empty() {
                batch
            } else {
                crate::byte_lengths::append(&batch, schema.clone(), &length_indices)?
            };
            if segment_rows >= SEGMENT_ROWS {
                store_segment(
                    id,
                    ordinal,
                    finish_segment(
                        output,
                        column,
                        &mut distinct_values,
                        prefix_names.as_ref(),
                        &mut prefix_values,
                        frequency.as_mut(),
                        frequency_sets.as_mut(),
                        grouped_lengths.as_mut(),
                        text_lengths.as_mut(),
                        grouped_pairs.as_mut(),
                        (&numeric, ordinal, false),
                        sorted_key.map(|(name, i, at)| {
                            (
                                at,
                                sorted::finish_block(&mut runs, &mut text_runs, name, i, ordinal),
                            )
                        }),
                    )?,
                )?;
                ordinal += 1;
                segment_rows = 0;
                output = writer(schema.clone(), &properties, numeric.len())?;
            }
            if let Some(pairs) = &mut grouped_pairs {
                pairs.add(&batch);
            }
            if let Some(summary) = &mut text_lengths {
                summary.add(&batch);
            }
            if let Some(summary) = &mut grouped_lengths {
                summary.add(&batch);
            }
            for summary in &mut numeric {
                summary.add_batch(batch.column(summary.column))?;
            }
            if let Some((_, index, _)) = sorted_key {
                if let Some(text) = &mut text_runs {
                    text.add(batch.column(index))?;
                } else {
                    runs.add(batch.column(index))?;
                }
            }
            let count = batch.num_rows();
            if let Some((_, index)) = column {
                distinct_values.add(batch.column(index))?;
            }
            if let Some((time, text)) = prefix_indices {
                use datafusion::arrow::array::{StringArray, TimestampMicrosecondArray};
                let times = batch
                    .column(time)
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap();
                let words = batch
                    .column(text)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                for (t, s) in times.iter().zip(words.iter()) {
                    prefix_values.add(t, s);
                }
            }
            if let Some(freq) = &mut frequency {
                if let Some(sets) = &mut frequency_sets {
                    sets.add(&batch, freq);
                }
                let words = batch
                    .column(freq.column)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::StringArray>()
                    .unwrap();
                for s in words.iter().flatten() {
                    freq.add(s);
                }
            }
            output.write(&batch)?;
            segment_rows += count;
            total += count as i64;
        }
        // An empty Parquet file preserves the schema of an empty source table.
        if segment_rows > 0 || total == 0 {
            store_segment(
                id,
                ordinal,
                finish_segment(
                    output,
                    column,
                    &mut distinct_values,
                    prefix_names.as_ref(),
                    &mut prefix_values,
                    frequency.as_mut(),
                    frequency_sets.as_mut(),
                    grouped_lengths.as_mut(),
                    text_lengths.as_mut(),
                    grouped_pairs.as_mut(),
                    (&numeric, ordinal, true),
                    sorted_key.map(|(name, i, at)| {
                        (
                            at,
                            sorted::finish_block(&mut runs, &mut text_runs, name, i, ordinal),
                        )
                    }),
                )?,
            )?;
        }
        total
    };
    Spi::run_with_args(
        "UPDATE lamina.tables SET row_count=$1 WHERE id=$2",
        &[total.into(), id.into()],
    )?;
    // No external files are published; both catalog writes and DROP roll back together.
    Spi::run(&format!("DROP TABLE {source_name}"))?;
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn names_and_type_rejection() {
        assert!(valid_name("events_2026"));
        assert!(!valid_name("events; drop table x"));
        assert!(!valid_name("1events"));
        assert_eq!(identifier("a\"b"), "\"a\"\"b\"");
        assert!(field_type(1700).is_err()); // Never silently coerce NUMERIC to float.
    }
}
