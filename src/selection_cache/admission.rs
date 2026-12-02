//! Admission and typed identity for a fully optimized immutable Parquet scan.
use datafusion::{
    arrow::ipc::writer::StreamWriter,
    common::ScalarValue,
    datasource::physical_plan::ParquetSource,
    logical_expr::Operator,
    physical_expr::{
        expressions::{
            BinaryExpr, Column, DynamicFilterPhysicalExpr, IsNotNullExpr, IsNullExpr, LikeExpr,
            Literal, NotExpr,
        },
        PhysicalExpr,
    },
    physical_plan::ExecutionPlan,
};
use datafusion_datasource::{
    file::FileSource, file_scan_config::FileScanConfig, source::DataSourceExec,
};
use prost::Message;
use std::sync::Arc;

fn eligible(expr: &Arc<dyn PhysicalExpr>) -> bool {
    fn visit(expr: &Arc<dyn PhysicalExpr>, depth: usize, remaining: &mut usize) -> bool {
        if depth > 64 || *remaining == 0 {
            return false;
        }
        *remaining -= 1;
        let any = expr.as_ref();
        (any.is::<Column>()
            || any.is::<Literal>()
            || any.is::<BinaryExpr>()
            || any.is::<LikeExpr>()
            || any.is::<IsNullExpr>()
            || any.is::<IsNotNullExpr>()
            || any.is::<NotExpr>())
            && expr
                .children()
                .iter()
                .all(|child| visit(child, depth + 1, remaining))
    }
    visit(expr, 0, &mut 4096)
}

/// Dynamic filters are mutable execution hints. Cache only static conjuncts;
/// capture without dynamic pruning so published selections remain complete.
fn split_predicate(
    expr: Arc<dyn PhysicalExpr>,
) -> Option<(Arc<dyn PhysicalExpr>, Option<Arc<dyn PhysicalExpr>>)> {
    fn visit(
        expr: Arc<dyn PhysicalExpr>,
        depth: usize,
        left: &mut usize,
        fixed: &mut Vec<Arc<dyn PhysicalExpr>>,
        dynamic: &mut Vec<Arc<dyn PhysicalExpr>>,
    ) -> Option<()> {
        if depth > 64 || *left == 0 {
            return None;
        }
        *left -= 1;
        if let Some(binary) = expr.downcast_ref::<BinaryExpr>() {
            if *binary.op() == Operator::And {
                visit(binary.left().clone(), depth + 1, left, fixed, dynamic)?;
                return visit(binary.right().clone(), depth + 1, left, fixed, dynamic);
            }
        }
        if expr.is::<DynamicFilterPhysicalExpr>() {
            dynamic.push(expr);
        } else if eligible(&expr) {
            fixed.push(expr);
        } else {
            return None;
        }
        Some(())
    }
    fn conjunction(parts: Vec<Arc<dyn PhysicalExpr>>) -> Option<Arc<dyn PhysicalExpr>> {
        parts
            .into_iter()
            .reduce(|a, b| Arc::new(BinaryExpr::new(a, Operator::And, b)))
    }
    let (mut fixed, mut dynamic) = (Vec::new(), Vec::new());
    visit(expr, 0, &mut 4096, &mut fixed, &mut dynamic)?;
    Some((conjunction(fixed)?, conjunction(dynamic)))
}

pub fn predicate_key(scan: &DataSourceExec) -> Option<Vec<u8>> {
    let config = scan.data_source().downcast_ref::<FileScanConfig>()?;
    if config.limit.is_some() || scan.properties().output_ordering().is_some() {
        return None;
    }
    if config.file_groups.iter().flat_map(|g| g.iter()).any(|f| {
        f.range.is_some()
            || !f.extensions.is_empty()
            || !f.partition_values.is_empty()
            || f.arrow_schema.is_some()
    }) {
        return None;
    }
    let source = config.file_source.downcast_ref::<ParquetSource>()?;
    if !source.table_parquet_options().global.pushdown_filters
        || !source.table_schema().table_partition_cols().is_empty()
        || !source.table_schema().virtual_columns().is_empty()
    {
        return None;
    }
    let (predicate, _) = split_predicate(source.filter()?)?;
    let encoded = datafusion_proto::physical_plan::to_proto::serialize_physical_expr(
        &predicate,
        &datafusion_proto::physical_plan::DefaultPhysicalExtensionCodec {},
    )
    .ok()?;
    if encoded.encoded_len() > 32 * 1024 {
        return None;
    }
    // Typed expression serialization alone does not encode a column's input
    // type. Include the complete source schema with unambiguous framing.
    let schema = source.table_schema().table_schema();
    if schema.fields().len() > 1024 {
        return None;
    }
    let mut schema_bytes = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut schema_bytes, schema).ok()?;
        writer.finish().ok()?;
    }
    let schema_id = super::schema_id::intern(schema_bytes)?;
    let mut key = Vec::with_capacity(encoded.encoded_len() + 20);
    key.extend_from_slice(b"selection-v2");
    key.extend_from_slice(&schema_id.to_le_bytes());
    encoded.encode(&mut key).ok()?;
    Some(key)
}

/// Identify an independently cached LIKE term that is necessary for this
/// conjunction. The positioned reader still evaluates the complete filter.
pub fn required_like(scan: &DataSourceExec) -> Option<Vec<u8>> {
    let mut config = scan.data_source().downcast_ref::<FileScanConfig>()?.clone();
    let parquet = config.file_source.downcast_ref::<ParquetSource>()?;
    let filter = parquet.filter()?;
    let terms = datafusion::physical_expr::utils::split_conjunction(&filter);
    if terms.len() < 2 {
        return None;
    }
    let term = terms.into_iter().find(|term| term.is::<LikeExpr>())?;
    config.file_source = Arc::new(parquet.with_predicate(term.clone()));
    predicate_key(&scan.clone().with_data_source(Arc::new(config)))
}

/// Row masks capture static predicates only. A dynamic conjunct can narrow
/// the live scan further, so its exact cardinality cannot be inferred here.
pub fn static_predicate_key(scan: &DataSourceExec) -> Option<Vec<u8>> {
    let config = scan.data_source().downcast_ref::<FileScanConfig>()?;
    let source = config.file_source.downcast_ref::<ParquetSource>()?;
    let (_, dynamic) = split_predicate(source.filter()?)?;
    if dynamic.is_some() {
        return None;
    }
    predicate_key(scan)
}

fn with_filter(scan: &DataSourceExec, capture: bool) -> Option<DataSourceExec> {
    predicate_key(scan)?;
    let mut config = scan.data_source().downcast_ref::<FileScanConfig>()?.clone();
    let source = config.file_source.downcast_ref::<ParquetSource>()?;
    let (fixed, dynamic) = split_predicate(source.filter()?)?;
    let predicate = if capture {
        fixed
    } else {
        dynamic.unwrap_or_else(|| Arc::new(Literal::new(ScalarValue::Boolean(Some(true)))))
    };
    config.file_source = Arc::new(source.with_predicate(predicate));
    Some(scan.clone().with_data_source(Arc::new(config)))
}

/// Capture the complete static selection, independent of changing pruning hints.
pub fn for_capture(scan: &DataSourceExec) -> Option<DataSourceExec> {
    with_filter(scan, true)
}

/// Only use after pinning predicate_key(scan). Preserve this execution's hints.
pub fn for_reuse(scan: &DataSourceExec) -> Option<DataSourceExec> {
    with_filter(scan, false)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn literal(value: bool) -> Arc<dyn PhysicalExpr> {
        Arc::new(Literal::new(ScalarValue::Boolean(Some(value))))
    }
    #[test]
    fn static_identity_excludes_dynamic_hints_but_reuse_keeps_them() {
        for value in [false, true] {
            let fixed = literal(true);
            let dynamic: Arc<dyn PhysicalExpr> =
                Arc::new(DynamicFilterPhysicalExpr::new(vec![], literal(value)));
            let combined = Arc::new(BinaryExpr::new(
                fixed.clone(),
                Operator::And,
                dynamic.clone(),
            ));
            let (captured, reused) = split_predicate(combined).unwrap();
            assert!(Arc::ptr_eq(&captured, &fixed));
            assert!(Arc::ptr_eq(&reused.unwrap(), &dynamic));
            assert!(split_predicate(dynamic.clone()).is_none());
            assert!(
                split_predicate(Arc::new(BinaryExpr::new(fixed, Operator::Or, dynamic))).is_none()
            );
        }
    }
}
