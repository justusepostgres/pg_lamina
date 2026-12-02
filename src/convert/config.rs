//! Persisted conversion configuration and Parquet WriterProperties builder.
use std::collections::{BTreeMap, BTreeSet};

use datafusion::{
    arrow::datatypes::{DataType, Schema},
    parquet::{
        basic::{Compression, Encoding},
        file::properties::WriterProperties,
        schema::types::ColumnPath,
    },
};
use serde_json::{json, Value};

use super::Result;
use crate::frequency::integer;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TableConfig {
    pub version: u32,
    pub storage_compression: String,
    pub row_group_rows: i32,
    pub dictionary_limit_kb: i32,
    pub column_dictionary_limit_kb: BTreeMap<String, u32>,
    pub column_compression: BTreeMap<String, String>,
    pub integer_encodings: BTreeMap<String, String>,
    pub bloom_columns: Vec<String>,
    pub regexp_replace_columns: BTreeMap<String, [String; 3]>,
    pub byte_length_columns: BTreeMap<String, String>,
    pub distinct_column: Option<String>,
    pub ordered_prefix_columns: Option<[String; 2]>,
    pub frequency_column: Option<String>,
    pub integer_frequency_columns: Vec<String>,
    pub grouped_byte_lengths: Option<[String; 2]>,
    pub frequency_distinct_column: Option<String>,
    pub frequent_text_lengths: Option<[String; 2]>,
    pub grouped_distinct_pairs: Option<[String; 2]>,
}

impl Default for TableConfig {
    fn default() -> Self {
        Self {
            version: 1,
            storage_compression: "zstd".to_owned(),
            row_group_rows: 131_072,
            dictionary_limit_kb: 1024,
            column_dictionary_limit_kb: BTreeMap::new(),
            column_compression: BTreeMap::new(),
            integer_encodings: BTreeMap::new(),
            bloom_columns: Vec::new(),
            regexp_replace_columns: BTreeMap::new(),
            byte_length_columns: BTreeMap::new(),
            distinct_column: None,
            ordered_prefix_columns: None,
            frequency_column: None,
            integer_frequency_columns: Vec::new(),
            grouped_byte_lengths: None,
            frequency_distinct_column: None,
            frequent_text_lengths: None,
            grouped_distinct_pairs: None,
        }
    }
}

fn parse_optional_str(setting: Option<std::ffi::CString>) -> Result<Option<String>> {
    Ok(setting
        .as_ref()
        .map(|s| s.to_str())
        .transpose()?
        .filter(|s| !s.is_empty())
        .map(str::to_owned))
}

fn parse_codec(codec: &str, context: &str) -> Result<Compression> {
    match codec {
        "zstd" => Ok(Compression::ZSTD(Default::default())),
        "lz4" => Ok(Compression::LZ4_RAW),
        _ => Err(format!("{context} must be zstd or lz4").into()),
    }
}

impl TableConfig {
    pub fn from_gucs() -> Result<Self> {
        let storage_compression = crate::STORAGE_COMPRESSION.get().as_str().to_owned();
        let dictionary_limit_kb = crate::DICTIONARY_LIMIT_KB.get();
        let row_group_rows = crate::ROW_GROUP_ROWS.get();

        let setting = crate::COLUMN_DICTIONARY_LIMIT_KB.get();
        let column_dictionary_limit_kb: BTreeMap<String, u32> = serde_json::from_str(
            setting
                .as_ref()
                .map(|s| s.to_str())
                .transpose()?
                .unwrap_or("{}"),
        )?;
        for (name, &kib) in &column_dictionary_limit_kb {
            if !(64..=16384).contains(&kib) {
                return Err(format!("dictionary limit for {name} must be 64 to 16384 KiB").into());
            }
        }

        let setting = crate::COLUMN_COMPRESSION.get();
        let raw_compression: Value = serde_json::from_str(
            setting
                .as_ref()
                .map(|s| s.to_str())
                .transpose()?
                .unwrap_or("{}"),
        )?;
        let raw_compression = raw_compression
            .as_object()
            .ok_or("lamina.column_compression must be a JSON object")?;
        let mut column_compression = BTreeMap::new();
        for (name, codec) in raw_compression {
            let codec = codec
                .as_str()
                .ok_or_else(|| format!("compression for column {name} must be zstd or lz4"))?;
            parse_codec(codec, &format!("compression for column {name}"))?;
            column_compression.insert(name.clone(), codec.to_owned());
        }

        let setting = crate::INTEGER_ENCODINGS.get();
        let integer_encodings: BTreeMap<String, String> = serde_json::from_str(
            setting
                .as_ref()
                .map(|s| s.to_str())
                .transpose()?
                .unwrap_or("{}"),
        )?;
        for (name, encoding) in &integer_encodings {
            if !matches!(encoding.as_str(), "plain" | "delta") {
                return Err(format!("integer encoding for {name} must be plain or delta").into());
            }
        }

        let bloom_columns: Vec<String> = if let Some(setting) = crate::BLOOM_COLUMNS.get() {
            let names: Vec<String> = serde_json::from_str(setting.to_str()?)?;
            names
                .into_iter()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect()
        } else {
            Vec::new()
        };

        let regexp_replace_columns: BTreeMap<String, [String; 3]> = serde_json::from_str(
            crate::REGEXP_REPLACE_COLUMNS
                .get()
                .as_ref()
                .map(|s| s.to_str())
                .transpose()?
                .unwrap_or("{}"),
        )?;

        let byte_length_columns: BTreeMap<String, String> = serde_json::from_str(
            crate::BYTE_LENGTH_COLUMNS
                .get()
                .as_ref()
                .map(|s| s.to_str())
                .transpose()?
                .unwrap_or("{}"),
        )?;

        let distinct_column = parse_optional_str(crate::DISTINCT_COLUMN.get())?;
        let ordered_prefix_columns: Option<[String; 2]> =
            parse_optional_str(crate::ORDERED_PREFIX_COLUMNS.get())?
                .as_deref()
                .map(serde_json::from_str)
                .transpose()?;
        let frequency_column = parse_optional_str(crate::FREQUENCY_COLUMN.get())?;

        let single_int = parse_optional_str(crate::INTEGER_FREQUENCY_COLUMN.get())?;
        let list_int: Option<Vec<String>> =
            parse_optional_str(crate::INTEGER_FREQUENCY_COLUMNS.get())?
                .as_deref()
                .map(serde_json::from_str)
                .transpose()?;
        let integer_frequency_columns = match (single_int, list_int) {
            (Some(_), Some(_)) => return Err("set only one integer frequency column option".into()),
            (_, Some(names)) => names,
            (Some(name), _) => vec![name],
            _ => Vec::new(),
        };
        if integer_frequency_columns.len() > integer::MAX_COLUMNS
            || integer_frequency_columns
                .iter()
                .collect::<BTreeSet<_>>()
                .len()
                != integer_frequency_columns.len()
        {
            return Err(
                "integer frequency columns must be distinct and contain at most eight names".into(),
            );
        }

        let grouped_byte_lengths: Option<[String; 2]> =
            parse_optional_str(crate::GROUPED_BYTE_LENGTHS.get())?
                .as_deref()
                .map(serde_json::from_str)
                .transpose()?;
        let frequency_distinct_column = parse_optional_str(crate::FREQUENCY_DISTINCT_COLUMN.get())?;
        let frequent_text_lengths: Option<[String; 2]> =
            parse_optional_str(crate::FREQUENT_TEXT_LENGTHS.get())?
                .as_deref()
                .map(serde_json::from_str)
                .transpose()?;
        let grouped_distinct_pairs: Option<[String; 2]> =
            parse_optional_str(crate::GROUPED_DISTINCT_PAIRS.get())?
                .as_deref()
                .map(serde_json::from_str)
                .transpose()?;

        Ok(Self {
            version: 1,
            storage_compression,
            row_group_rows,
            dictionary_limit_kb,
            column_dictionary_limit_kb,
            column_compression,
            integer_encodings,
            bloom_columns,
            regexp_replace_columns,
            byte_length_columns,
            distinct_column,
            ordered_prefix_columns,
            frequency_column,
            integer_frequency_columns,
            grouped_byte_lengths,
            frequency_distinct_column,
            frequent_text_lengths,
            grouped_distinct_pairs,
        })
    }

    pub fn writer_properties(&self, schema: &Schema) -> Result<WriterProperties> {
        let mut properties = WriterProperties::builder()
            .set_compression(parse_codec(
                &self.storage_compression,
                "storage_compression",
            )?)
            .set_dictionary_page_size_limit(self.dictionary_limit_kb as usize * 1024)
            .set_max_row_group_row_count(Some(self.row_group_rows as usize));

        for (name, &kib) in &self.column_dictionary_limit_kb {
            schema.field_with_name(name)?;
            if !(64..=16384).contains(&kib) {
                return Err(format!("dictionary limit for {name} must be 64 to 16384 KiB").into());
            }
            properties = properties.set_column_dictionary_page_size_limit(
                ColumnPath::new(vec![name.clone()]),
                kib as usize * 1024,
            );
        }

        for (name, codec) in &self.column_compression {
            schema
                .field_with_name(name)
                .map_err(|_| format!("unknown compression column: {name}"))?;
            let compression = parse_codec(codec, &format!("compression for column {name}"))?;
            // PostgreSQL identifiers containing dots are one field, not nested paths.
            properties =
                properties.set_column_compression(ColumnPath::new(vec![name.clone()]), compression);
        }

        for (name, encoding) in &self.integer_encodings {
            if !matches!(
                schema.field_with_name(name)?.data_type(),
                DataType::Int16 | DataType::Int32 | DataType::Int64
            ) {
                return Err(
                    format!("integer_encodings requires a signed integer column: {name}").into(),
                );
            }
            let encoding = match encoding.as_str() {
                "plain" => Encoding::PLAIN,
                "delta" => Encoding::DELTA_BINARY_PACKED,
                _ => {
                    return Err(
                        format!("integer encoding for {name} must be plain or delta").into(),
                    )
                }
            };
            let path = ColumnPath::new(vec![name.clone()]);
            properties = properties
                .set_column_dictionary_enabled(path.clone(), false)
                .set_column_encoding(path, encoding);
        }

        for name in self.bloom_columns.iter().collect::<BTreeSet<_>>() {
            schema.field_with_name(name)?;
            let column = ColumnPath::new(vec![name.clone()]);
            properties = properties
                .set_column_bloom_filter_enabled(column.clone(), true)
                .set_column_bloom_filter_max_ndv(column.clone(), self.row_group_rows as u64)
                .set_column_bloom_filter_fpp(column, 0.01);
        }

        Ok(properties.build())
    }

    pub fn to_json(&self) -> Value {
        json!({
            "version": self.version,
            "storage_compression": self.storage_compression,
            "row_group_rows": self.row_group_rows,
            "dictionary_limit_kb": self.dictionary_limit_kb,
            "column_dictionary_limit_kb": self.column_dictionary_limit_kb,
            "column_compression": self.column_compression,
            "integer_encodings": self.integer_encodings,
            "bloom_columns": self.bloom_columns,
            "regexp_replace_columns": self.regexp_replace_columns,
            "byte_length_columns": self.byte_length_columns,
            "distinct_column": self.distinct_column,
            "ordered_prefix_columns": self.ordered_prefix_columns,
            "frequency_column": self.frequency_column,
            "integer_frequency_columns": self.integer_frequency_columns,
            "grouped_byte_lengths": self.grouped_byte_lengths,
            "frequency_distinct_column": self.frequency_distinct_column,
            "frequent_text_lengths": self.frequent_text_lengths,
            "grouped_distinct_pairs": self.grouped_distinct_pairs,
        })
    }

    #[allow(dead_code)]
    pub fn from_json(value: &Value) -> Result<Self> {
        let obj = value
            .as_object()
            .ok_or("table config must be a JSON object")?;
        let mut cfg = Self::default();

        if let Some(v) = obj.get("version") {
            let ver = v
                .as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .ok_or("config.version must be an unsigned integer")?;
            if ver != 1 {
                return Err(format!("unsupported config version {ver}").into());
            }
            cfg.version = ver;
        }
        if let Some(v) = obj.get("storage_compression") {
            let s = v
                .as_str()
                .ok_or("config.storage_compression must be a string")?;
            parse_codec(s, "config.storage_compression")?;
            cfg.storage_compression = s.to_owned();
        }
        if let Some(v) = obj.get("row_group_rows") {
            let n = v
                .as_i64()
                .and_then(|n| i32::try_from(n).ok())
                .ok_or("config.row_group_rows must be an integer")?;
            if !(1024..=131_072).contains(&n) {
                return Err("config.row_group_rows must be 1024..=131072".into());
            }
            cfg.row_group_rows = n;
        }
        if let Some(v) = obj.get("dictionary_limit_kb") {
            let n = v
                .as_i64()
                .and_then(|n| i32::try_from(n).ok())
                .ok_or("config.dictionary_limit_kb must be an integer")?;
            if !(64..=16384).contains(&n) {
                return Err("config.dictionary_limit_kb must be 64..=16384".into());
            }
            cfg.dictionary_limit_kb = n;
        }
        if let Some(v) = obj.get("column_dictionary_limit_kb") {
            let map: BTreeMap<String, u32> = serde_json::from_value(v.clone())?;
            for (name, &kib) in &map {
                if !(64..=16384).contains(&kib) {
                    return Err(
                        format!("dictionary limit for {name} must be 64 to 16384 KiB").into(),
                    );
                }
            }
            cfg.column_dictionary_limit_kb = map;
        }
        if let Some(v) = obj.get("column_compression") {
            let map: BTreeMap<String, String> = serde_json::from_value(v.clone())?;
            for (name, codec) in &map {
                parse_codec(codec, &format!("compression for column {name}"))?;
            }
            cfg.column_compression = map;
        }
        if let Some(v) = obj.get("integer_encodings") {
            let map: BTreeMap<String, String> = serde_json::from_value(v.clone())?;
            for (name, enc) in &map {
                if !matches!(enc.as_str(), "plain" | "delta") {
                    return Err(
                        format!("integer encoding for {name} must be plain or delta").into(),
                    );
                }
            }
            cfg.integer_encodings = map;
        }
        if let Some(v) = obj.get("bloom_columns") {
            let names: Vec<String> = serde_json::from_value(v.clone())?;
            cfg.bloom_columns = names
                .into_iter()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
        }
        if let Some(v) = obj.get("regexp_replace_columns") {
            cfg.regexp_replace_columns = serde_json::from_value(v.clone())?;
        }
        if let Some(v) = obj.get("byte_length_columns") {
            cfg.byte_length_columns = serde_json::from_value(v.clone())?;
        }
        if let Some(v) = obj.get("distinct_column") {
            cfg.distinct_column = parse_opt_string_value(v, "distinct_column")?;
        }
        if let Some(v) = obj.get("ordered_prefix_columns") {
            cfg.ordered_prefix_columns = parse_opt_pair_value(v, "ordered_prefix_columns")?;
        }
        if let Some(v) = obj.get("frequency_column") {
            cfg.frequency_column = parse_opt_string_value(v, "frequency_column")?;
        }
        if let Some(v) = obj.get("integer_frequency_columns") {
            let names: Vec<String> = serde_json::from_value(v.clone())?;
            if names.len() > integer::MAX_COLUMNS
                || names.iter().collect::<BTreeSet<_>>().len() != names.len()
            {
                return Err(
                    "integer frequency columns must be distinct and contain at most eight names"
                        .into(),
                );
            }
            cfg.integer_frequency_columns = names;
        }
        if let Some(v) = obj.get("grouped_byte_lengths") {
            cfg.grouped_byte_lengths = parse_opt_pair_value(v, "grouped_byte_lengths")?;
        }
        if let Some(v) = obj.get("frequency_distinct_column") {
            cfg.frequency_distinct_column = parse_opt_string_value(v, "frequency_distinct_column")?;
        }
        if let Some(v) = obj.get("frequent_text_lengths") {
            cfg.frequent_text_lengths = parse_opt_pair_value(v, "frequent_text_lengths")?;
        }
        if let Some(v) = obj.get("grouped_distinct_pairs") {
            cfg.grouped_distinct_pairs = parse_opt_pair_value(v, "grouped_distinct_pairs")?;
        }

        Ok(cfg)
    }
}

#[allow(dead_code)]
fn parse_opt_string_value(value: &Value, field: &str) -> Result<Option<String>> {
    if value.is_null() {
        return Ok(None);
    }
    let s = value
        .as_str()
        .ok_or_else(|| format!("config.{field} must be a string or null"))?;
    Ok((!s.is_empty()).then(|| s.to_owned()))
}

#[allow(dead_code)]
fn parse_opt_pair_value(value: &Value, field: &str) -> Result<Option<[String; 2]>> {
    if value.is_null() {
        return Ok(None);
    }
    let pair: [String; 2] = serde_json::from_value(value.clone())
        .map_err(|e| format!("config.{field} must be a 2-element string array or null: {e}"))?;
    Ok(Some(pair))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_config_default_json_round_trip() {
        let cfg = TableConfig::default();
        let json = cfg.to_json();
        assert_eq!(json["version"], 1);
        assert_eq!(json["storage_compression"], "zstd");
        assert_eq!(json["row_group_rows"], 131_072);
        assert_eq!(json["dictionary_limit_kb"], 1024);
        assert_eq!(json["column_dictionary_limit_kb"], json!({}));
        assert_eq!(json["column_compression"], json!({}));
        assert_eq!(json["integer_encodings"], json!({}));
        assert_eq!(json["bloom_columns"], json!([]));
        assert_eq!(json["regexp_replace_columns"], json!({}));
        assert_eq!(json["byte_length_columns"], json!({}));
        assert!(json["distinct_column"].is_null());
        assert!(json["ordered_prefix_columns"].is_null());
        assert!(json["frequency_column"].is_null());
        assert_eq!(json["integer_frequency_columns"], json!([]));
        assert!(json["grouped_byte_lengths"].is_null());
        assert!(json["frequency_distinct_column"].is_null());
        assert!(json["frequent_text_lengths"].is_null());
        assert!(json["grouped_distinct_pairs"].is_null());

        let parsed = TableConfig::from_json(&json).unwrap();
        assert_eq!(parsed, cfg);
    }

    #[test]
    fn table_config_full_json_round_trip() {
        let mut cfg = TableConfig {
            version: 1,
            storage_compression: "lz4".to_owned(),
            row_group_rows: 16_384,
            dictionary_limit_kb: 256,
            column_dictionary_limit_kb: BTreeMap::from([("a.b".to_owned(), 4096)]),
            column_compression: BTreeMap::from([("url".to_owned(), "zstd".to_owned())]),
            integer_encodings: BTreeMap::from([("id".to_owned(), "delta".to_owned())]),
            bloom_columns: vec!["id".to_owned(), "url".to_owned()],
            regexp_replace_columns: BTreeMap::from([(
                "host".to_owned(),
                [
                    "url".to_owned(),
                    "(?s)^https?://(?:www[.])?([^/]+)/.*$".to_owned(),
                    "\\1'\"$".to_owned(),
                ],
            )]),
            byte_length_columns: BTreeMap::from([("host".to_owned(), "host_bytes".to_owned())]),
            distinct_column: Some("host".to_owned()),
            ordered_prefix_columns: Some(["ts".to_owned(), "host".to_owned()]),
            frequency_column: Some("host".to_owned()),
            integer_frequency_columns: vec!["id".to_owned(), "grp".to_owned()],
            grouped_byte_lengths: Some(["grp".to_owned(), "host".to_owned()]),
            frequency_distinct_column: Some("id".to_owned()),
            frequent_text_lengths: Some(["host".to_owned(), "url".to_owned()]),
            grouped_distinct_pairs: Some(["grp".to_owned(), "id".to_owned()]),
        };
        let json = cfg.to_json();
        let parsed = TableConfig::from_json(&json).unwrap();
        assert_eq!(parsed, cfg);

        // WriterProperties builds cleanly for matching schema.
        let schema = Schema::new(vec![
            datafusion::arrow::datatypes::Field::new("id", DataType::Int64, true),
            datafusion::arrow::datatypes::Field::new("grp", DataType::Int32, true),
            datafusion::arrow::datatypes::Field::new("a.b", DataType::Utf8, true),
            datafusion::arrow::datatypes::Field::new("url", DataType::Utf8, true),
        ]);
        cfg.bloom_columns = vec!["id".to_owned(), "url".to_owned()];
        cfg.writer_properties(&schema).unwrap();
    }

    #[test]
    fn table_config_partial_json_and_rejection() {
        let partial = json!({"version": 1, "storage_compression": "lz4"});
        let parsed = TableConfig::from_json(&partial).unwrap();
        assert_eq!(parsed.storage_compression, "lz4");
        assert_eq!(parsed.row_group_rows, 131_072);

        // Reject unsupported version, wrong types, out-of-range limits.
        assert!(TableConfig::from_json(&json!({"version": 2})).is_err());
        assert!(TableConfig::from_json(&json!([])).is_err());
        assert!(TableConfig::from_json(&json!({"storage_compression": "snappy"})).is_err());
        assert!(TableConfig::from_json(&json!({"row_group_rows": 100})).is_err());
        assert!(TableConfig::from_json(&json!({"dictionary_limit_kb": 16})).is_err());
        assert!(TableConfig::from_json(&json!({"column_dictionary_limit_kb": {"a": 16}})).is_err());
        assert!(TableConfig::from_json(&json!({"column_compression": {"a": "gzip"}})).is_err());
        assert!(TableConfig::from_json(&json!({"integer_encodings": {"a": "rle"}})).is_err());
        assert!(TableConfig::from_json(&json!({"ordered_prefix_columns": ["only_one"]})).is_err());
        assert!(TableConfig::from_json(&json!({
            "integer_frequency_columns": ["a","b","c","d","e","f","g","h","i"]
        }))
        .is_err());
        assert!(TableConfig::from_json(&json!({
            "integer_frequency_columns": ["a","a"]
        }))
        .is_err());
    }
}
