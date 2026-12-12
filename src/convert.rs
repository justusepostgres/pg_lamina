//! Schema inspection and type conversion for Format v2 native columnar tables.

pub(crate) mod schema;

pub(crate) type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

pub(crate) fn convert(
    _source: pgrx::pg_sys::Oid,
    _destination: &str,
    _sort_keys: &[String],
) -> Result<i64> {
    Err("use lamina.ingest_parquet() for Format v2 native columnar tables".into())
}
