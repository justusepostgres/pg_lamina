//! Inspect stored encoding choices without changing data or query behavior.
use datafusion::arrow::array::StringArray;
use datafusion::parquet::{
    arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ProjectionMask},
    column::page::Page,
    file::reader::{FileReader, SerializedFileReader},
};
use serde_json::json;
use std::{
    collections::{BTreeMap, HashSet},
    error::Error,
    fs::File,
};

fn main() -> Result<(), Box<dyn Error>> {
    let filename = std::env::args()
        .nth(1)
        .ok_or("expected a Parquet filename")?;
    let reader = SerializedFileReader::new(File::open(&filename)?)?;
    let metadata = reader.metadata();
    let mut groups = Vec::new();
    for index in 0..metadata.num_row_groups() {
        let group = metadata.row_group(index);
        let pages = reader.get_row_group(index)?;
        let mut columns = Vec::new();
        for (column_index, column) in group.columns().iter().enumerate() {
            let name = column.column_path().string();
            if !["title", "url", "referer", "searchphrase", "userid"].contains(&name.as_str()) {
                continue;
            }
            let first_page = pages
                .get_column_page_reader(column_index)?
                .get_next_page()?;
            let dictionary = match first_page {
                Some(Page::DictionaryPage {
                    num_values, buf, ..
                }) => Some(json!({"values":num_values,"decoded_bytes":buf.len()})),
                _ => None,
            };
            columns.push(json!({"name":name,"values":column.num_values(),
                "compressed_bytes":column.compressed_size(),"uncompressed_bytes":column.uncompressed_size(),
                "encodings":format!("{:?}",column.encodings()),
                "page_encoding_stats":format!("{:?}",column.page_encoding_stats()),
                "dictionary":dictionary}));
        }
        groups.push(json!({"rows":group.num_rows(),"columns":columns}));
    }
    let mut cardinality = BTreeMap::new();
    if std::env::args().any(|arg| arg == "--cardinality") {
        let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(&filename)?)?;
        let indices = builder
            .schema()
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| {
                ["title", "url", "referer", "searchphrase"].contains(&field.name().as_str())
            })
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        let projection = ProjectionMask::roots(builder.parquet_schema(), indices);
        let batches = builder
            .with_projection(projection)
            .with_batch_size(8192)
            .build()?;
        let mut distinct: BTreeMap<String, HashSet<String>> = BTreeMap::new();
        for batch in batches {
            let batch = batch?;
            for (field, array) in batch.schema().fields().iter().zip(batch.columns()) {
                let strings = array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or("expected Utf8 column")?;
                let values = distinct.entry(field.name().clone()).or_default();
                values.extend(strings.iter().flatten().map(str::to_owned));
            }
        }
        for (name, values) in distinct {
            let bytes: usize = values.iter().map(|value| value.len() + 4).sum();
            cardinality.insert(
                name,
                json!({"distinct_nonnull":values.len(), "plain_dictionary_bytes":bytes}),
            );
        }
    }
    println!(
        "{}",
        serde_json::to_string_pretty(
            &json!({"rows":metadata.file_metadata().num_rows(),"row_groups":groups,"string_cardinality":cardinality})
        )?
    );
    Ok(())
}
