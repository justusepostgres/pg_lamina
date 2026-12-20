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

impl V2TableDesc {
    #[inline]
    pub(crate) fn pg_oid(&self, col: usize) -> Option<u32> {
        self.parts
            .first()
            .and_then(|p| p.meta().columns.get(col))
            .map(|c| c.pg_oid)
    }

    #[inline]
    pub(crate) fn is_bpchar(&self, col: usize) -> bool {
        self.pg_oid(col) == Some(1042)
    }

    #[inline]
    #[allow(dead_code)]
    pub(crate) fn is_varchar(&self, col: usize) -> bool {
        self.pg_oid(col) == Some(1043)
    }

    pub(crate) fn pg_oids_from_parts(&self) -> Vec<u32> {
        let ncols = self.schema.fields().len();
        (0..ncols).map(|c| self.pg_oid(c).unwrap_or(0)).collect()
    }
}
