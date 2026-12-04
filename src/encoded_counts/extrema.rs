//! Exact scalar extrema for converted columns, derived from visible Parquet footers.
use super::{CachedParquetMetaData, FileMetadataCache, Outcome, PgStore};
use crate::plan_cache::Sources;
use datafusion::{
    arrow::datatypes::DataType,
    common::ScalarValue,
    datasource::source_as_provider,
    functions_aggregate::min_max::{Max, Min},
    logical_expr::{logical_plan::Projection, Expr, LogicalPlan, LogicalPlanBuilder},
    parquet::{basic::ConvertedType, file::statistics::Statistics},
};
use serde_json::json;
use std::sync::{Arc, Mutex};

#[derive(Default)]
pub(crate) struct Cache(Mutex<Option<ColumnBounds>>);

struct ColumnBounds {
    table: String,
    column: String,
    kind: DataType,
    range: Option<(i64, i64)>,
    files: usize,
}

fn read_bounds(
    table: &str,
    column: &str,
    kind: &DataType,
    store: &PgStore,
    cache: &FileMetadataCache,
) -> Option<ColumnBounds> {
    let mut range: Option<(i64, i64)> = None;
    let mut files = 0;
    for (path, segment) in store.table_segments(table) {
        let entry = cache.get(path)?;
        if !entry.is_valid_for(&segment.meta) {
            return None;
        }
        let metadata = entry
            .file_metadata
            .as_any()
            .downcast_ref::<CachedParquetMetaData>()?
            .parquet_metadata();
        let schema = metadata.file_metadata().schema_descr();
        let (index, field) = schema
            .columns()
            .iter()
            .enumerate()
            .find(|(_, f)| f.name() == column && f.path().parts().len() == 1)?;
        let valid = matches!(
            (kind, field.converted_type()),
            (DataType::Date32, ConvertedType::DATE)
                | (DataType::Int16, ConvertedType::INT_16)
                | (DataType::Int32, ConvertedType::NONE | ConvertedType::INT_32)
                | (DataType::Int64, ConvertedType::NONE | ConvertedType::INT_64)
        );
        if !valid || field.max_rep_level() != 0 {
            return None;
        }
        for group in metadata.row_groups() {
            if group.num_rows() == 0 {
                continue;
            }
            let stats = group.column(index).statistics()?;
            if stats.null_count_opt() == Some(u64::try_from(group.num_rows()).ok()?) {
                continue;
            }
            if !stats.min_is_exact() || !stats.max_is_exact() {
                return None;
            }
            let (lo, hi) = match stats {
                Statistics::Int32(v) if *kind != DataType::Int64 => {
                    (i64::from(*v.min_opt()?), i64::from(*v.max_opt()?))
                }
                Statistics::Int64(v) if *kind == DataType::Int64 => (*v.min_opt()?, *v.max_opt()?),
                _ => return None,
            };
            if lo > hi {
                return None;
            }
            range = Some(range.map_or((lo, hi), |(a, b)| (lo.min(a), hi.max(b))));
        }
        files += 1;
    }
    Some(ColumnBounds {
        table: table.into(),
        column: column.into(),
        kind: kind.clone(),
        range,
        files,
    })
}

pub(super) fn candidate_table<'a>(original: &'a LogicalPlan, sources: &Sources) -> Option<&'a str> {
    let mut current = original;
    while matches!(current, LogicalPlan::Projection(_) | LogicalPlan::Limit(_)) {
        current = current.inputs()[0];
    }
    let LogicalPlan::Aggregate(a) = current else {
        return None;
    };
    let LogicalPlan::TableScan(scan) = a.input.as_ref() else {
        return None;
    };
    if !a.group_expr.is_empty() || scan.fetch.is_some() || !scan.filters.is_empty() {
        return None;
    }
    let table = scan.table_name.table();
    if !Arc::ptr_eq(
        &source_as_provider(sources.get(table)?).ok()?,
        &source_as_provider(&scan.source).ok()?,
    ) {
        return None;
    }
    Some(table)
}

pub(super) fn execute(
    original: &LogicalPlan,
    sources: &Sources,
    store: &PgStore,
    metadata: &FileMetadataCache,
    cache: &Cache,
) -> Option<Outcome> {
    let mut current = original;
    let mut wrappers = Vec::new();
    while matches!(current, LogicalPlan::Projection(_) | LogicalPlan::Limit(_)) {
        wrappers.push(current);
        current = current.inputs()[0];
    }
    let LogicalPlan::Aggregate(a) = current else {
        return None;
    };
    let LogicalPlan::TableScan(scan) = a.input.as_ref() else {
        return None;
    };
    if !a.group_expr.is_empty() || scan.fetch.is_some() || !scan.filters.is_empty() {
        return None;
    }
    let table = scan.table_name.table();
    if !Arc::ptr_eq(
        &source_as_provider(sources.get(table)?).ok()?,
        &source_as_provider(&scan.source).ok()?,
    ) {
        return None;
    }
    let mut column = None;
    let mut maxima = Vec::new();
    for expr in &a.aggr_expr {
        let expr = if let Expr::Alias(alias) = expr {
            alias.expr.as_ref()
        } else {
            expr
        };
        let Expr::AggregateFunction(f) = expr else {
            return None;
        };
        let p = &f.params;
        let [Expr::Column(c)] = p.args.as_slice() else {
            return None;
        };
        if p.distinct || p.filter.is_some() || !p.order_by.is_empty() || p.null_treatment.is_some()
        {
            return None;
        }
        let field = a
            .input
            .schema()
            .field(a.input.schema().index_of_column(c).ok()?);
        if column.replace(field).is_some_and(|prev| prev != field) {
            return None;
        }
        let max = f.func.inner().is::<Max>();
        if !max && !f.func.inner().is::<Min>() {
            return None;
        }
        maxima.push(max);
    }
    let field = column?;
    let kind = field.data_type();
    if !matches!(
        kind,
        DataType::Date32 | DataType::Int16 | DataType::Int32 | DataType::Int64
    ) {
        return None;
    }
    let mut slot = cache.0.lock().ok()?;
    let hit = slot
        .as_ref()
        .is_some_and(|b| b.table == table && b.column == *field.name() && b.kind == *kind);
    if !hit {
        *slot = Some(read_bounds(table, field.name(), kind, store, metadata)?);
    }
    let bounds = slot.as_ref()?;
    let mut values = Vec::new();
    for (i, max) in maxima.into_iter().enumerate() {
        let v = bounds.range.map(|(lo, hi)| if max { hi } else { lo });
        let value = match kind {
            DataType::Date32 => ScalarValue::Date32(v.map(i32::try_from).transpose().ok()?),
            DataType::Int16 => ScalarValue::Int16(v.map(i16::try_from).transpose().ok()?),
            DataType::Int32 => ScalarValue::Int32(v.map(i32::try_from).transpose().ok()?),
            DataType::Int64 => ScalarValue::Int64(v),
            _ => return None,
        };
        values.push(Expr::Literal(value, None).alias(a.schema.field(i).name()));
    }
    let one = LogicalPlanBuilder::empty(true).build().ok()?;
    let mut plan = LogicalPlan::Projection(
        Projection::try_new_with_schema(values, Arc::new(one), a.schema.clone()).ok()?,
    );
    for outer in wrappers.into_iter().rev() {
        plan = outer.with_new_exprs(outer.expressions(), vec![plan]).ok()?;
    }
    Some(Outcome {
        plan: Some(plan),
        profile: json!({"used":true,"strategy":"footer_extrema","summary_cache_hit":hit,"files":bounds.files}),
        _reservation: None,
    })
}
