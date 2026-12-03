//! Zero-runtime metadata fast path for unfiltered single-table `COUNT`, `MIN`, and `MAX`
//! queries answered directly from MVCC-visible `lamina.segments` zone maps (`ZM01`).
//!
//! Any query shape, expression, option, or segment lacking exact persisted metadata
//! returns `None` and falls through cleanly to DataFusion.

use std::sync::Arc;

use datafusion::{
    arrow::{
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    },
    common::{stats::Precision, ScalarValue, Statistics},
    sql::sqlparser::{
        ast::{
            Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, Ident, LimitClause,
            ObjectNamePart, SelectItem, SetExpr, Statement, TableFactor, Value,
        },
        dialect::GenericDialect,
        parser::Parser,
    },
};
use serde_json::Value as JsonValue;

use crate::{segment_meta, store::Segment};

#[derive(Debug)]
enum AggOp {
    CountAll,
    CountCol(usize),
    MinCol(usize),
    MaxCol(usize),
}

#[derive(Debug)]
struct AggSpec {
    output_name: String,
    op: AggOp,
}

fn normalize_ident(ident: &Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_ascii_lowercase()
    }
}

fn resolve_column_index(expr: &Expr, table_ref: &str, schema: &Schema) -> Option<(usize, String)> {
    match expr {
        Expr::Identifier(ident) => {
            let name = normalize_ident(ident);
            let idx = schema.index_of(&name).ok()?;
            Some((idx, name))
        }
        Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
            let qualifier = normalize_ident(&parts[0]);
            if qualifier != table_ref {
                return None;
            }
            let name = normalize_ident(&parts[1]);
            let idx = schema.index_of(&name).ok()?;
            Some((idx, name))
        }
        _ => None,
    }
}

fn check_limit_allows_one_row(limit_clause: Option<&LimitClause>) -> bool {
    match limit_clause {
        None => true,
        Some(LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        }) => {
            if offset.is_some() || !limit_by.is_empty() {
                return false;
            }
            match limit {
                None => true,
                Some(Expr::Value(v)) => match &v.value {
                    Value::Number(n, false) => n.parse::<u64>().is_ok_and(|k| k >= 1),
                    _ => false,
                },
                _ => false,
            }
        }
        Some(LimitClause::OffsetCommaLimit { .. }) => false,
    }
}

fn parse_agg_item(item: &SelectItem, table_ref: &str, schema: &Schema) -> Option<AggSpec> {
    let (expr, alias) = match item {
        SelectItem::UnnamedExpr(e) => (e, None),
        SelectItem::ExprWithAlias { expr, alias } => (expr, Some(normalize_ident(alias))),
        _ => return None,
    };
    let Expr::Function(func) = expr else {
        return None;
    };
    if func.filter.is_some()
        || func.over.is_some()
        || !func.within_group.is_empty()
        || func.null_treatment.is_some()
    {
        return None;
    }
    if func.name.0.len() != 1 {
        return None;
    }
    let fn_name = match &func.name.0[0] {
        ObjectNamePart::Identifier(id) => id.value.to_ascii_lowercase(),
        _ => return None,
    };
    let FunctionArguments::List(arg_list) = &func.args else {
        return None;
    };
    if arg_list.duplicate_treatment.is_some() || !arg_list.clauses.is_empty() {
        return None;
    }
    if arg_list.args.len() != 1 {
        return None;
    }

    match fn_name.as_str() {
        "count" => match &arg_list.args[0] {
            FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => Some(AggSpec {
                output_name: alias.unwrap_or_else(|| "count(*)".to_owned()),
                op: AggOp::CountAll,
            }),
            FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(v)))
                if !matches!(v.value, Value::Null) && alias.is_some() =>
            {
                Some(AggSpec {
                    output_name: alias.unwrap(),
                    op: AggOp::CountAll,
                })
            }
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => {
                let (idx, col_name) = resolve_column_index(e, table_ref, schema)?;
                Some(AggSpec {
                    output_name: alias.unwrap_or_else(|| format!("count({table_ref}.{col_name})")),
                    op: AggOp::CountCol(idx),
                })
            }
            _ => None,
        },
        "min" => {
            let FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) = &arg_list.args[0] else {
                return None;
            };
            let (idx, col_name) = resolve_column_index(e, table_ref, schema)?;
            Some(AggSpec {
                output_name: alias.unwrap_or_else(|| format!("min({table_ref}.{col_name})")),
                op: AggOp::MinCol(idx),
            })
        }
        "max" => {
            let FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) = &arg_list.args[0] else {
                return None;
            };
            let (idx, col_name) = resolve_column_index(e, table_ref, schema)?;
            Some(AggSpec {
                output_name: alias.unwrap_or_else(|| format!("max({table_ref}.{col_name})")),
                op: AggOp::MaxCol(idx),
            })
        }
        _ => None,
    }
}

fn compare_scalars(a: &ScalarValue, b: &ScalarValue) -> Option<std::cmp::Ordering> {
    a.partial_cmp(b)
}

fn null_scalar_for(dt: &DataType) -> Option<ScalarValue> {
    ScalarValue::try_from(dt).ok()
}

/// Try to evaluate a simple unfiltered single-table aggregate query purely from
/// persisted MVCC-visible segment metadata (`row_count` and `ZM01` zone maps).
///
/// Returns `Some(rows)` (always 1 JSON object row) on an exact hit, or `None`
/// to fall through to DataFusion.
pub(crate) fn try_evaluate<'a>(
    sql: &str,
    table_name: &str,
    schema_bytes: &[u8],
    schema_hash: i64,
    segments: impl Iterator<Item = &'a Segment>,
) -> Option<Vec<JsonValue>> {
    let statements = Parser::parse_sql(&GenericDialect {}, sql).ok()?;
    if statements.len() != 1 {
        return None;
    }
    let Statement::Query(query) = &statements[0] else {
        return None;
    };
    if query.with.is_some()
        || query.order_by.is_some()
        || query.fetch.is_some()
        || !query.locks.is_empty()
        || !check_limit_allows_one_row(query.limit_clause.as_ref())
    {
        return None;
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    if select.distinct.is_some()
        || select.top.is_some()
        || select.into.is_some()
        || select.selection.is_some()
        || select.having.is_some()
        || select.qualify.is_some()
        || !select.lateral_views.is_empty()
        || !select.cluster_by.is_empty()
        || !select.distribute_by.is_empty()
        || !select.sort_by.is_empty()
        || !select.named_window.is_empty()
        || select.from.len() != 1
        || !select.from[0].joins.is_empty()
        || select.projection.is_empty()
    {
        return None;
    }
    match &select.group_by {
        GroupByExpr::Expressions(exprs, modifiers) if exprs.is_empty() && modifiers.is_empty() => {}
        _ => return None,
    }

    let TableFactor::Table {
        name,
        alias,
        args,
        with_hints,
        version,
        partitions,
        ..
    } = &select.from[0].relation
    else {
        return None;
    };
    if args.is_some() || !with_hints.is_empty() || version.is_some() || !partitions.is_empty() {
        return None;
    }
    let rel_name = name
        .0
        .last()
        .and_then(|p| p.as_ident())
        .map(normalize_ident)?;
    if rel_name != table_name {
        return None;
    }
    let table_ref = alias
        .as_ref()
        .map(|a| normalize_ident(&a.name))
        .unwrap_or_else(|| rel_name.clone());

    let schema = segment_meta::decode_parquet_schema(schema_bytes, false)?;
    if crate::FREQUENCY_SUMMARY.get()
        && schema
            .metadata()
            .contains_key(crate::frequency::integer::KEY)
    {
        return None;
    }
    let mut specs = Vec::with_capacity(select.projection.len());
    let mut needs_zone_map = false;
    for item in &select.projection {
        let spec = parse_agg_item(item, &table_ref, &schema)?;
        if !matches!(spec.op, AggOp::CountAll) {
            needs_zone_map = true;
        }
        specs.push(spec);
    }

    let mut total_rows: i64 = 0;
    let mut decoded_stats: Vec<Statistics> = Vec::new();
    let mut saw_segment = false;

    for seg in segments {
        saw_segment = true;
        if seg.schema_hash != Some(schema_hash) {
            return None;
        }
        let seg_rows = seg.row_count?;
        if seg_rows < 0 {
            return None;
        }
        total_rows = total_rows.checked_add(seg_rows)?;
        if needs_zone_map {
            let zm = seg.zone_map.as_ref()?;
            let stats = segment_meta::decode_zone_map(zm, &schema)?;
            decoded_stats.push(stats);
        }
    }
    if !saw_segment {
        return None;
    }

    let mut out_fields = Vec::with_capacity(specs.len());
    let mut out_arrays = Vec::with_capacity(specs.len());

    for spec in &specs {
        let (field_dt, scalar) = match spec.op {
            AggOp::CountAll => (DataType::Int64, ScalarValue::Int64(Some(total_rows))),
            AggOp::CountCol(col_idx) => {
                let mut non_null: i64 = 0;
                for st in &decoded_stats {
                    let Precision::Exact(seg_rows) = st.num_rows else {
                        return None;
                    };
                    if seg_rows == 0 {
                        continue;
                    }
                    let Precision::Exact(nulls) = st.column_statistics.get(col_idx)?.null_count
                    else {
                        return None;
                    };
                    let seg_non_null = seg_rows.checked_sub(nulls)?;
                    non_null = non_null.checked_add(i64::try_from(seg_non_null).ok()?)?;
                }
                (DataType::Int64, ScalarValue::Int64(Some(non_null)))
            }
            AggOp::MinCol(col_idx) => {
                let dt = schema.field(col_idx).data_type().clone();
                let mut best: Option<ScalarValue> = None;
                for st in &decoded_stats {
                    let Precision::Exact(seg_rows) = st.num_rows else {
                        return None;
                    };
                    if seg_rows == 0 {
                        continue;
                    }
                    let col_st = st.column_statistics.get(col_idx)?;
                    if col_st.null_count == Precision::Exact(seg_rows) {
                        continue;
                    }
                    let Precision::Exact(val) = &col_st.min_value else {
                        return None;
                    };
                    best = match best {
                        None => Some(val.clone()),
                        Some(cur) => {
                            if compare_scalars(val, &cur)? == std::cmp::Ordering::Less {
                                Some(val.clone())
                            } else {
                                Some(cur)
                            }
                        }
                    };
                }
                let scalar = match best {
                    Some(v) => v,
                    None => null_scalar_for(&dt)?,
                };
                (dt, scalar)
            }
            AggOp::MaxCol(col_idx) => {
                let dt = schema.field(col_idx).data_type().clone();
                let mut best: Option<ScalarValue> = None;
                for st in &decoded_stats {
                    let Precision::Exact(seg_rows) = st.num_rows else {
                        return None;
                    };
                    if seg_rows == 0 {
                        continue;
                    }
                    let col_st = st.column_statistics.get(col_idx)?;
                    if col_st.null_count == Precision::Exact(seg_rows) {
                        continue;
                    }
                    let Precision::Exact(val) = &col_st.max_value else {
                        return None;
                    };
                    best = match best {
                        None => Some(val.clone()),
                        Some(cur) => {
                            if compare_scalars(val, &cur)? == std::cmp::Ordering::Greater {
                                Some(val.clone())
                            } else {
                                Some(cur)
                            }
                        }
                    };
                }
                let scalar = match best {
                    Some(v) => v,
                    None => null_scalar_for(&dt)?,
                };
                (dt, scalar)
            }
        };

        out_fields.push(Field::new(&spec.output_name, field_dt, true));
        out_arrays.push(scalar.to_array_of_size(1).ok()?);
    }

    let batch = RecordBatch::try_new(Arc::new(Schema::new(out_fields)), out_arrays).ok()?;
    let mut writer = arrow_json::ArrayWriter::new(Vec::new());
    writer.write_batches(&[&batch]).ok()?;
    writer.finish().ok()?;
    let rows: Vec<JsonValue> = serde_json::from_slice(&writer.into_inner()).ok()?;
    Some(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use datafusion::{
        arrow::array::{Date32Array, Int32Array, StringArray},
        parquet::arrow::ArrowWriter,
    };
    use object_store::{path::Path, ObjectMeta};
    use serde_json::json;

    fn make_segment(ordinal: i32, schema: &Arc<Schema>, batch: &RecordBatch, hash: i64) -> Segment {
        let mut writer = ArrowWriter::try_new(Vec::new(), schema.clone(), None).unwrap();
        writer.write(batch).unwrap();
        let bytes = writer.into_inner().unwrap();
        let meta = segment_meta::extract_segment_meta(&bytes, schema, hash).unwrap();
        Segment {
            table_id: 1,
            ordinal,
            meta: ObjectMeta {
                location: Path::from(format!("hits/{ordinal}.parquet")),
                last_modified: std::time::UNIX_EPOCH.into(),
                size: bytes.len() as u64,
                e_tag: Some(format!("1-{ordinal}")),
                version: None,
            },
            tail: Bytes::new(),
            row_count: Some(meta.row_count),
            footer_len: Some(meta.footer_len as u32),
            schema_hash: Some(hash),
            zone_map: Some(Bytes::from(meta.zone_map)),
        }
    }

    #[test]
    fn evaluates_count_min_max_across_segments_and_rejects_filtered() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("eventdate", DataType::Date32, true),
            Field::new("label", DataType::Utf8, true),
        ]));
        let (schema_bytes, hash) = segment_meta::encode_parquet_schema(&schema).unwrap();

        let b0 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![Some(10), None, Some(30)])),
                Arc::new(Date32Array::from(vec![
                    Some(15887),
                    Some(15890),
                    Some(15895),
                ])),
                Arc::new(StringArray::from(vec![Some("b"), Some("c"), None])),
            ],
        )
        .unwrap();
        let b1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![Some(5), Some(100)])),
                Arc::new(Date32Array::from(vec![Some(15900), Some(15917)])),
                Arc::new(StringArray::from(vec![Some("a"), Some("z")])),
            ],
        )
        .unwrap();

        let segs = vec![
            make_segment(0, &schema, &b0, hash),
            make_segment(1, &schema, &b1, hash),
        ];

        let rows = try_evaluate(
            "SELECT COUNT(*) FROM hits",
            "hits",
            &schema_bytes,
            hash,
            segs.iter(),
        )
        .unwrap();
        assert_eq!(rows, vec![json!({"count(*)": 5})]);

        let rows = try_evaluate(
            "SELECT COUNT(*) AS n, COUNT(id) AS cid, MIN(EventDate) AS lo, MAX(EventDate) AS hi, MIN(label) AS min_l, MAX(label) AS max_l FROM hits",
            "hits",
            &schema_bytes,
            hash,
            segs.iter(),
        )
        .unwrap();
        assert_eq!(
            rows,
            vec![json!({
                "n": 5,
                "cid": 4,
                "lo": "2013-07-01",
                "hi": "2013-07-31",
                "min_l": "a",
                "max_l": "z"
            })]
        );

        // Filtered query must fall back to DataFusion.
        assert!(try_evaluate(
            "SELECT COUNT(*) FROM hits WHERE id > 10",
            "hits",
            &schema_bytes,
            hash,
            segs.iter(),
        )
        .is_none());

        // GROUP BY must fall back to DataFusion.
        assert!(try_evaluate(
            "SELECT id, COUNT(*) FROM hits GROUP BY id",
            "hits",
            &schema_bytes,
            hash,
            segs.iter(),
        )
        .is_none());

        // Mismatched schema_hash must fall back to DataFusion.
        let mut stale_segs = segs.clone();
        stale_segs[1].schema_hash = None;
        assert!(try_evaluate(
            "SELECT COUNT(*) FROM hits",
            "hits",
            &schema_bytes,
            hash,
            stale_segs.iter(),
        )
        .is_none());
    }
}
