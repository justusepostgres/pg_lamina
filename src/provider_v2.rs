//! Table descriptor for Format v2 native columnar tables.

use std::sync::Arc;

use arrow::datatypes::SchemaRef;

use crate::format_v2::reader::PartReader;

#[derive(Clone, Debug)]
pub(crate) struct V2TableDesc {
    pub(crate) table_id: i64,
    pub(crate) name: String,
    pub(crate) schema: SchemaRef,
    pub(crate) sort_keys: Vec<usize>,
    pub(crate) row_count: u64,
    pub(crate) parts: Vec<Arc<PartReader>>,
}
