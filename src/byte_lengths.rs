//! Optional byte lengths computed from the same UTF-8 bytes written to Parquet.
use datafusion::{
    arrow::{
        compute::kernels::length::length,
        datatypes::{DataType, Field, Schema, SchemaRef},
        record_batch::RecordBatch,
    },
    common::{
        tree_node::{Transformed, TreeNode, TreeNodeRecursion},
        Column, Result, ScalarValue,
    },
    logical_expr::{expr_rewriter::NamePreserver, Expr, LogicalPlan, Operator},
    prelude::lit,
};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

pub(crate) const LENGTH_FIELD: &str = "pg_lamina.byte_length_field.v1";

pub fn layout(source: &Schema, columns: BTreeMap<String, String>) -> Result<(Schema, Vec<usize>)> {
    let mut fields = source.fields().to_vec();
    let mut names: HashSet<_> = fields.iter().map(|f| f.name().clone()).collect();
    let mut indices = Vec::new();
    for (text, length) in columns {
        let i = source.index_of(&text)?;
        if source.field(i).data_type() != &DataType::Utf8
            || length.is_empty()
            || length.len() > 63
            || length.contains('\0')
            || !names.insert(length.clone())
        {
            return datafusion::common::plan_err!("byte_length_columns requires a text source and a new, distinct output name of 1–63 bytes");
        }
        let metadata = HashMap::from([(LENGTH_FIELD.to_owned(), length.clone())]);
        fields[i] = Arc::new(source.field(i).clone().with_metadata(metadata));
        fields.push(Arc::new(Field::new(length, DataType::Int32, true)));
        indices.push(i);
    }
    Ok((Schema::new(fields), indices))
}

pub fn append(batch: &RecordBatch, schema: SchemaRef, indices: &[usize]) -> Result<RecordBatch> {
    let mut arrays = batch.columns().to_vec();
    for &index in indices {
        arrays.push(length(batch.column(index).as_ref())?);
    }
    Ok(RecordBatch::try_new(schema, arrays)?)
}

pub fn configured(schema: &Schema) -> bool {
    schema
        .fields()
        .iter()
        .any(|f| f.metadata().contains_key(LENGTH_FIELD))
}

fn empty(e: &Expr) -> bool {
    matches!(e, Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)), _) if s.is_empty())
}

/// Return the source column of an expression that the integer length can answer.
fn length_read(expr: &Expr) -> Option<&Column> {
    let arg = match expr {
        Expr::ScalarFunction(f) if f.func.name() == "octet_length" && f.args.len() == 1 => {
            &f.args[0]
        }
        Expr::BinaryExpr(b) if matches!(b.op, Operator::Eq | Operator::NotEq) => {
            if empty(&b.right) {
                &b.left
            } else if empty(&b.left) {
                &b.right
            } else {
                return None;
            }
        }
        _ => return None,
    };
    match arg {
        Expr::Column(c) => Some(c),
        _ => None,
    }
}

pub fn rewrite(plan: LogicalPlan) -> Result<LogicalPlan> {
    // If the same input is also grouped, returned or read by another function,
    // decoding a second Parquet column only adds I/O. Mark ordinary reads
    // before replacing length expressions in a filter below that consumer.
    let mut payloads = HashSet::new();
    plan.apply(|node| {
        node.apply_expressions(|expr| {
            expr.apply(|e| {
                if length_read(e).is_some() {
                    return Ok(TreeNodeRecursion::Jump);
                }
                if let Expr::Column(c) = e {
                    payloads.insert(c.clone());
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })?;
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(plan
        .transform_up(|node| {
            let mut input = match &node {
                LogicalPlan::Aggregate(p) => p.input.as_ref(),
                LogicalPlan::Projection(p) => p.input.as_ref(),
                LogicalPlan::Filter(p) => p.input.as_ref(),
                _ => return Ok(Transformed::no(node)),
            };
            let mut alias = None;
            loop {
                match input {
                    LogicalPlan::Filter(f) => input = f.input.as_ref(),
                    LogicalPlan::SubqueryAlias(a) => {
                        alias.get_or_insert_with(|| a.alias.clone());
                        input = a.input.as_ref();
                    }
                    _ => break,
                }
            }
            let LogicalPlan::TableScan(scan) = input else {
                return Ok(Transformed::no(node));
            };
            let schema = scan.source.schema();
            let relation = alias.unwrap_or_else(|| scan.table_name.clone());
            let length = |c: &Column| -> Option<Expr> {
                if payloads.contains(c) || c.relation.as_ref().is_some_and(|r| r != &relation) {
                    return None;
                }
                let field = schema.field_with_name(&c.name).ok()?;
                let name = field.metadata().get(LENGTH_FIELD)?;
                Some(Expr::Column(Column::new(
                    Some(relation.clone()),
                    name.clone(),
                )))
            };
            let names = NamePreserver::new(&node);
            node.map_expressions(|expr| {
                let name = names.save(&expr);
                expr.transform_up(|e| {
                    let value = length_read(&e).and_then(length).map(|col| match &e {
                        Expr::BinaryExpr(b) if b.op == Operator::Eq => col.eq(lit(0_i32)),
                        Expr::BinaryExpr(_) => col.not_eq(lit(0_i32)),
                        _ => col,
                    });
                    Ok(match value {
                        Some(v) => Transformed::yes(v),
                        None => Transformed::no(e),
                    })
                })
                .map(|result| result.update_data(|e| name.restore(e)))
            })
        })?
        .data)
}
