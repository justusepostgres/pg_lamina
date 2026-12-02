//! Reusable Parquet segment writer pipeline and summary state management.
use std::sync::Arc;

use datafusion::{
    arrow::{
        array::{StringArray, TimestampMicrosecondArray},
        datatypes::{DataType, Schema, SchemaRef, TimeUnit},
        record_batch::RecordBatch,
    },
    parquet::{arrow::ArrowWriter, file::properties::WriterProperties},
};

use super::{config::TableConfig, layout::SegmentHeaderLayout, Result, SEGMENT_ROWS};
use crate::{
    frequency::{format as freq, integer, sets},
    grouped_distinct::pairs,
    grouped_lengths::{self, text},
    ordered_prefix::format as prefix,
    sealed_distinct::{format as distinct, sorted, Values, COLUMN_KEY},
};

#[derive(Default)]
pub(crate) struct SummaryVocabularies {
    pub frequency_words: Vec<String>,
    pub integer_keys: Vec<Vec<i64>>,
    pub frequent_text_words: Vec<String>,
}

pub(crate) struct SegmentWriterPipeline {
    schema: SchemaRef,
    properties: WriterProperties,
    layout: SegmentHeaderLayout,
    output: Option<ArrowWriter<Vec<u8>>>,
    ordinal: i32,
    segment_rows: usize,
    total: i64,
    write_integer_final: bool,

    // Summary writers & indices
    distinct_column: Option<(String, usize)>,
    distinct_values: Values,
    prefix_names: Option<[String; 2]>,
    prefix_indices: Option<(usize, usize)>,
    prefix_values: prefix::Builder,
    frequency: Option<freq::Writer>,
    numeric: Vec<integer::Writer>,
    sorted_key: Option<(String, usize, usize)>,
    runs: sorted::Runs,
    text_runs: Option<sorted::TextRuns>,
    grouped_lengths: Option<grouped_lengths::Writer>,
    frequency_sets: Option<sets::Builder>,
    text_lengths: Option<text::Writer>,
    grouped_pairs: Option<pairs::Writer>,
}

fn create_writer(
    schema: SchemaRef,
    properties: &WriterProperties,
    layout: &SegmentHeaderLayout,
) -> Result<ArrowWriter<Vec<u8>>> {
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, Some(properties.clone()))?;
    if layout.reserved_bytes() > 0 {
        writer.write_all(&vec![0u8; layout.reserved_bytes()])?;
    }
    Ok(writer)
}

impl SegmentWriterPipeline {
    /// Validate summary and writer configuration against `parquet_schema` and
    /// `source_schema` before any sampling or catalog writes occur.
    pub fn validate_config(
        source_schema: &Schema,
        parquet_schema: &Schema,
        config: &TableConfig,
    ) -> Result<()> {
        if let Some(name) = &config.distinct_column {
            let index = parquet_schema.index_of(name)?;
            if !matches!(
                parquet_schema.field(index).data_type(),
                DataType::Utf8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            ) {
                return Err(
                    "lamina.distinct_column requires a text or signed integer column".into(),
                );
            }
        }
        if let Some(names) = &config.ordered_prefix_columns {
            let time = parquet_schema.index_of(&names[0])?;
            let text = parquet_schema.index_of(&names[1])?;
            if parquet_schema.field(time).data_type()
                != &DataType::Timestamp(TimeUnit::Microsecond, None)
                || parquet_schema.field(text).data_type() != &DataType::Utf8
            {
                return Err("ordered_prefix_columns requires a timestamp and a text column".into());
            }
        }
        if let Some(name) = &config.frequency_column {
            let index = parquet_schema.index_of(name)?;
            if parquet_schema.field(index).data_type() != &DataType::Utf8 {
                return Err("lamina.frequency_column requires a text column".into());
            }
        }
        for name in &config.integer_frequency_columns {
            let index = source_schema.index_of(name)?;
            if !matches!(
                parquet_schema.field(index).data_type(),
                DataType::Int16 | DataType::Int32 | DataType::Int64
            ) {
                return Err("integer frequency summaries require signed integer columns".into());
            }
        }
        if let Some(pair) = &config.grouped_byte_lengths {
            let key = parquet_schema.index_of(&pair[0])?;
            let text = parquet_schema.index_of(&pair[1])?;
            if parquet_schema.field(key).data_type() != &DataType::Int32
                || parquet_schema.field(text).data_type() != &DataType::Utf8
            {
                return Err(
                    "grouped_byte_lengths requires [integer grouping column, text column]".into(),
                );
            }
        }
        if let Some(name) = &config.frequency_distinct_column {
            if config.frequency_column.is_none() {
                return Err(
                    "lamina.frequency_distinct_column requires lamina.frequency_column".into(),
                );
            }
            if name.len() > 63 {
                return Err("frequency distinct column name exceeds 63 bytes".into());
            }
            let value = parquet_schema.index_of(name)?;
            if parquet_schema.field(value).data_type() != &DataType::Int64 {
                return Err("lamina.frequency_distinct_column requires a bigint column".into());
            }
        }
        if let Some([key, value]) = &config.frequent_text_lengths {
            let k = parquet_schema.index_of(key)?;
            let v = parquet_schema.index_of(value)?;
            if [k, v]
                .iter()
                .any(|&i| parquet_schema.field(i).data_type() != &DataType::Utf8)
            {
                return Err("frequent_text_lengths requires two text columns".into());
            }
        }
        if let Some([key, value]) = &config.grouped_distinct_pairs {
            let k = parquet_schema.index_of(key)?;
            let v = parquet_schema.index_of(value)?;
            if key.len() > 63
                || value.len() > 63
                || parquet_schema.field(k).data_type() != &DataType::Int32
                || parquet_schema.field(v).data_type() != &DataType::Int64
            {
                return Err(
                    "grouped_distinct_pairs requires an integer group and a bigint value".into(),
                );
            }
        }
        config.writer_properties(parquet_schema)?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        mut schema: Schema,
        config: &TableConfig,
        sort_keys: &[String],
        vocabs: SummaryVocabularies,
        integer_tokens: Vec<[u8; 32]>,
        text_run_token: Option<[u8; 16]>,
        start_ordinal: i32,
        write_integer_final: bool,
    ) -> Result<Self> {
        let mut distinct_values = Values::Text(Default::default());
        let distinct_column = if let Some(name) = &config.distinct_column {
            let index = schema.index_of(name)?;
            match schema.field(index).data_type() {
                DataType::Utf8 => {}
                DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                    distinct_values = Values::Integer(Default::default());
                }
                _ => {
                    return Err(
                        "lamina.distinct_column requires a text or signed integer column".into(),
                    )
                }
            }
            schema.metadata.insert(COLUMN_KEY.to_owned(), name.clone());
            Some((name.clone(), index))
        } else {
            None
        };

        let prefix_names = config.ordered_prefix_columns.clone();
        let mut prefix_indices = None;
        if let Some(names) = &prefix_names {
            let time = schema.index_of(&names[0])?;
            let text = schema.index_of(&names[1])?;
            if schema.field(time).data_type() != &DataType::Timestamp(TimeUnit::Microsecond, None)
                || schema.field(text).data_type() != &DataType::Utf8
            {
                return Err("ordered_prefix_columns requires a timestamp and a text column".into());
            }
            schema
                .metadata
                .insert(prefix::KEY.to_owned(), serde_json::to_string(names)?);
            prefix_indices = Some((time, text));
        }

        let frequency = if let Some(name) = &config.frequency_column {
            let index = schema.index_of(name)?;
            if schema.field(index).data_type() != &DataType::Utf8 {
                return Err("lamina.frequency_column requires a text column".into());
            }
            schema.metadata.insert(freq::KEY.to_owned(), name.clone());
            Some(freq::Writer::new(
                index,
                name.clone(),
                vocabs.frequency_words,
            ))
        } else {
            None
        };

        if config.integer_frequency_columns.len() != integer_tokens.len()
            || config.integer_frequency_columns.len() != vocabs.integer_keys.len()
        {
            return Err("integer frequency vocabulary/token count mismatch".into());
        }
        let mut numeric = Vec::with_capacity(config.integer_frequency_columns.len());
        let base_layout = SegmentHeaderLayout::from_schema(&schema);
        let max_slots = config.integer_frequency_columns.len();
        let int_layout = SegmentHeaderLayout::from_flags(
            base_layout.distinct.is_some(),
            base_layout.ordered_prefix.is_some(),
            base_layout.frequency.is_some(),
            max_slots,
            false,
            false,
            false,
            false,
            false,
        );
        for (slot, ((name, token), keys)) in config
            .integer_frequency_columns
            .iter()
            .zip(integer_tokens)
            .zip(vocabs.integer_keys)
            .enumerate()
        {
            let index = schema.index_of(name)?;
            if !matches!(
                schema.field(index).data_type(),
                DataType::Int16 | DataType::Int32 | DataType::Int64
            ) {
                return Err("integer frequency summaries require signed integer columns".into());
            }
            let offset = int_layout
                .integer_frequency(slot)
                .ok_or("too many integer frequency columns")?;
            numeric.push(integer::Writer::new(
                index,
                offset,
                name.clone(),
                token,
                keys,
            ));
            schema
                .metadata
                .insert(integer::metadata_key(slot), name.clone());
        }

        let sorted_key = sort_keys.first().and_then(|name| {
            let index = schema.index_of(name).ok()?;
            matches!(
                schema.field(index).data_type(),
                DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::Utf8
            )
            .then(|| (name.clone(), index, sorted::offset(&schema)))
        });
        if let Some((name, _, _)) = &sorted_key {
            schema.metadata.insert(sorted::KEY.to_owned(), name.clone());
        }

        let grouped_lengths = config
            .grouped_byte_lengths
            .as_ref()
            .map(|pair| {
                let setting = serde_json::to_string(pair)?;
                grouped_lengths::Writer::configure(&mut schema, &setting)
            })
            .transpose()?;

        let frequency_sets = if let Some(value) = &config.frequency_distinct_column {
            let counts = frequency
                .as_ref()
                .ok_or("lamina.frequency_distinct_column requires lamina.frequency_column")?;
            Some(sets::Builder::configure(&mut schema, counts, value)?)
        } else {
            None
        };

        let text_lengths = if let Some(pair) = &config.frequent_text_lengths {
            let k = schema.index_of(&pair[0])?;
            let v = schema.index_of(&pair[1])?;
            if [k, v]
                .iter()
                .any(|&i| schema.field(i).data_type() != &DataType::Utf8)
            {
                return Err("frequent_text_lengths requires two text columns".into());
            }
            let at = text::offset(&schema);
            let setting = serde_json::to_string(pair)?;
            schema.metadata.insert(text::KEY.into(), setting);
            Some(text::Writer::new(k, v, at, vocabs.frequent_text_words))
        } else {
            None
        };

        let grouped_pairs = config
            .grouped_distinct_pairs
            .as_ref()
            .map(|pair| {
                let setting = serde_json::to_string(pair)?;
                pairs::Writer::configure(&mut schema, &setting)
            })
            .transpose()?;

        let text_runs = if sorted_key
            .as_ref()
            .is_some_and(|(_, index, _)| schema.field(*index).data_type() == &DataType::Utf8)
        {
            let token = text_run_token.ok_or("missing sorted text run token")?;
            Some(sorted::TextRuns::new(token))
        } else {
            None
        };

        let schema = Arc::new(schema);
        let layout = SegmentHeaderLayout::from_schema(&schema);
        let properties = config.writer_properties(&schema)?;
        let output = Some(create_writer(schema.clone(), &properties, &layout)?);

        Ok(Self {
            schema,
            properties,
            layout,
            output,
            ordinal: start_ordinal,
            segment_rows: 0,
            total: 0,
            write_integer_final,
            distinct_column,
            distinct_values,
            prefix_names,
            prefix_indices,
            prefix_values: prefix::Builder::default(),
            frequency,
            numeric,
            sorted_key,
            runs: sorted::Runs::default(),
            text_runs,
            grouped_lengths,
            frequency_sets,
            text_lengths,
            grouped_pairs,
        })
    }

    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub fn total(&self) -> i64 {
        self.total
    }

    pub fn push_batch<F>(&mut self, batch: RecordBatch, store_fn: &mut F) -> Result<()>
    where
        F: FnMut(i32, Vec<u8>) -> Result<()>,
    {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let mut offset = 0;
        let num_rows = batch.num_rows();
        while offset < num_rows {
            if self.segment_rows >= SEGMENT_ROWS {
                let bytes = self.flush_current_segment(false)?;
                store_fn(self.ordinal, bytes)?;
                self.ordinal += 1;
                self.segment_rows = 0;
                self.output = Some(create_writer(
                    self.schema.clone(),
                    &self.properties,
                    &self.layout,
                )?);
            }
            let take = (SEGMENT_ROWS - self.segment_rows).min(num_rows - offset);
            let slice = if offset == 0 && take == num_rows {
                batch.clone()
            } else {
                batch.slice(offset, take)
            };
            self.record_batch(&slice)?;
            self.output
                .as_mut()
                .expect("segment writer must be initialized")
                .write(&slice)?;
            self.segment_rows += take;
            self.total += take as i64;
            offset += take;
        }
        Ok(())
    }

    pub fn finish<F>(mut self, store_fn: &mut F) -> Result<i64>
    where
        F: FnMut(i32, Vec<u8>) -> Result<()>,
    {
        // An empty Parquet file preserves the schema of an empty source table.
        if self.segment_rows > 0 || self.total == 0 {
            let bytes = self.flush_current_segment(self.write_integer_final)?;
            store_fn(self.ordinal, bytes)?;
        }
        Ok(self.total)
    }

    fn record_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        if let Some(pairs) = &mut self.grouped_pairs {
            pairs.add(batch);
        }
        if let Some(summary) = &mut self.text_lengths {
            summary.add(batch);
        }
        if let Some(summary) = &mut self.grouped_lengths {
            summary.add(batch);
        }
        for summary in &mut self.numeric {
            summary.add_batch(batch.column(summary.column))?;
        }
        if let Some((_, index, _)) = &self.sorted_key {
            if let Some(text) = &mut self.text_runs {
                text.add(batch.column(*index))?;
            } else {
                self.runs.add(batch.column(*index))?;
            }
        }
        if let Some((_, index)) = &self.distinct_column {
            self.distinct_values.add(batch.column(*index))?;
        }
        if let Some((time, text)) = self.prefix_indices {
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
                self.prefix_values.add(t, s);
            }
        }
        if let Some(freq) = &mut self.frequency {
            if let Some(sets) = &mut self.frequency_sets {
                sets.add(batch, freq);
            }
            let words = batch
                .column(freq.column)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for s in words.iter().flatten() {
                freq.add(s);
            }
        }
        Ok(())
    }

    fn flush_current_segment(&mut self, last_segment: bool) -> Result<Vec<u8>> {
        let mut output = self
            .output
            .take()
            .expect("segment writer must be initialized");
        let mut header = None;
        if let Some((name, index)) = &self.distinct_column {
            output.flush()?;
            if let Some((payload, marker)) =
                self.distinct_values
                    .finish(name, *index, output.bytes_written())
            {
                header = Some(marker);
                output.write_all(&payload)?;
            }
        }
        let mut set_header = None;
        if let Some(sets) = &mut self.frequency_sets {
            output.flush()?;
            if let Some((at, marker, payload)) = sets.finish(output.bytes_written()) {
                output.write_all(&payload)?;
                set_header = Some((at, marker));
            }
        }
        let mut grouped_header = None;
        if let Some(summary) = &mut self.grouped_lengths {
            output.flush()?;
            if let Some((at, marker, payload)) = summary.finish(output.bytes_written()) {
                output.write_all(&payload)?;
                grouped_header = Some((at, marker));
            }
        }
        let mut pair_header = None;
        if let Some(pairs) = &mut self.grouped_pairs {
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
        if let Some(header) = header {
            let at = self
                .layout
                .distinct
                .expect("distinct slot must be reserved in SegmentHeaderLayout");
            file[at..at + distinct::HEADER].copy_from_slice(&header);
        }
        if let Some(names) = &self.prefix_names {
            let at = self
                .layout
                .ordered_prefix
                .expect("ordered_prefix slot must be reserved in SegmentHeaderLayout");
            let block = std::mem::take(&mut self.prefix_values).finish(names);
            file[at..at + prefix::BLOCK].copy_from_slice(&block);
        }
        if let Some(freq) = &mut self.frequency {
            let at = self
                .layout
                .frequency
                .expect("frequency slot must be reserved in SegmentHeaderLayout");
            freq.flush(&mut file[at..at + freq::BLOCK]);
        }
        for summary in &self.numeric {
            summary.write(
                &mut file[summary.offset..summary.offset + integer::SIZE],
                self.ordinal,
                last_segment,
            );
        }
        if let Some((name, index, offset)) = &self.sorted_key {
            let block = sorted::finish_block(
                &mut self.runs,
                &mut self.text_runs,
                name,
                *index,
                self.ordinal,
            );
            file[*offset..*offset + sorted::SIZE].copy_from_slice(&block);
        }
        if let Some((at, marker)) = grouped_header {
            file[at..at + marker.len()].copy_from_slice(&marker);
        }
        if let Some(summary) = &mut self.text_lengths {
            summary.finish(&mut file[summary.at..summary.at + text::SIZE]);
        }
        Ok(file)
    }
}
