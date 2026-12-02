//! Admission for global SUM/COUNT over one primitive integer column.
//! The ordinary optimized plan evaluates projections, HAVING and arithmetic
//! above the replaced aggregate. This module never rewrites SUM(x + constant).
#[path = "scalar.rs"]
mod scalar;
use datafusion::{
    arrow::{
        array::{ArrayRef, Int64Array, UInt64Array},
        datatypes::DataType,
        record_batch::RecordBatch,
    },
    common::{
        tree_node::{Transformed, TreeNode, TreeNodeRecursion},
        DFSchemaRef, Result,
    },
    datasource::{provider_as_source, source_as_provider, MemTable},
    functions_aggregate::{count::Count, sum::Sum},
    logical_expr::{logical_plan::Projection, Expr, LogicalPlan, LogicalPlanBuilder, TableSource},
};
use std::{collections::BTreeMap, sync::Arc};
type Error = Box<dyn std::error::Error + Send + Sync>;

enum Output {
    SignedSum,
    UnsignedSum,
    Values,
    Rows,
    Zero,
}
pub struct Candidate {
    pub table: String,
    pub key_name: String,
    pub key_index: usize,
    key_type: DataType,
    outputs: Vec<Output>,
    aggregate_schema: DFSchemaRef,
    original: LogicalPlan,
}
fn unalias(mut expr: &Expr) -> &Expr {
    while let Expr::Alias(a) = expr {
        expr = &a.expr;
    }
    expr
}
fn integer(kind: &DataType) -> bool {
    matches!(
        kind,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::UInt8 | DataType::UInt16
    )
}
fn column(expr: &Expr, input: &LogicalPlan) -> Option<(String, DataType)> {
    fn resolve(
        expr: &Expr,
        input: &LogicalPlan,
        casts: &mut Vec<DataType>,
        depth: usize,
    ) -> Option<(String, DataType)> {
        if depth > 48 {
            return None;
        }
        match unalias(expr) {
            Expr::Cast(cast) => {
                if casts.len() >= 4 {
                    return None;
                }
                casts.push(cast.field.data_type().clone());
                resolve(&cast.expr, input, casts, depth + 1)
            }
            Expr::Column(col) => {
                let index = input.schema().index_of_column(col).ok()?;
                match input {
                    LogicalPlan::Projection(p) => {
                        resolve(p.expr.get(index)?, &p.input, casts, depth + 1)
                    }
                    LogicalPlan::SubqueryAlias(a) => {
                        let column = a.input.schema().columns().get(index)?.clone();
                        resolve(&Expr::Column(column), &a.input, casts, depth + 1)
                    }
                    LogicalPlan::TableScan(_) => {
                        let field = input.schema().field(index);
                        Some((field.name().clone(), field.data_type().clone()))
                    }
                    _ => None,
                }
            }
            _ => None,
        }
    }
    let mut casts = vec![];
    let (name, kind) = resolve(expr, input, &mut casts, 0)?;
    if !integer(&kind)
        || casts.iter().any(|target| {
            target != &kind
                && *target != DataType::Int64
                && !(*target == DataType::UInt64
                    && matches!(kind, DataType::UInt8 | DataType::UInt16))
        })
    {
        return None;
    }
    Some((name, kind))
}

pub fn candidate(
    plan: &LogicalPlan,
    sources: &BTreeMap<String, Arc<dyn TableSource>>,
) -> Option<Candidate> {
    let mut current = plan;
    let mut depth = 0;
    loop {
        depth += 1;
        if depth > 32 {
            return None;
        }
        for expr in current.expressions() {
            let mut safe = true;
            expr.apply(|node| {
                if matches!(
                    node,
                    Expr::Exists(_)
                        | Expr::InSubquery(_)
                        | Expr::ScalarSubquery(_)
                        | Expr::OuterReferenceColumn(_, _)
                ) {
                    safe = false;
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .ok()?;
            if !safe {
                return None;
            }
        }
        current = match current {
            LogicalPlan::Projection(p) => &p.input,
            LogicalPlan::Sort(s) => &s.input,
            LogicalPlan::Limit(l) => &l.input,
            LogicalPlan::SubqueryAlias(a) => &a.input,
            LogicalPlan::Filter(f) => &f.input,
            _ => break,
        };
    }
    let LogicalPlan::Aggregate(aggregate) = current else {
        return None;
    };
    if !aggregate.group_expr.is_empty()
        || aggregate.aggr_expr.is_empty()
        || aggregate.aggr_expr.len() > 128
        || aggregate.schema.fields().len() != aggregate.aggr_expr.len()
    {
        return None;
    }
    let mut key = None;
    let mut outputs = vec![];
    let mut has_sum = false;
    for (index, expr) in aggregate.aggr_expr.iter().enumerate() {
        let Expr::AggregateFunction(function) = unalias(expr) else {
            return None;
        };
        let params = &function.params;
        if params.distinct
            || params.filter.is_some()
            || !params.order_by.is_empty()
            || params.null_treatment.is_some()
            || params.args.len() != 1
        {
            return None;
        }
        let output_type = aggregate.schema.field(index).data_type();
        let argument = unalias(&params.args[0]);
        let (output, input) = if function.func.inner().downcast_ref::<Sum>().is_some() {
            has_sum = true;
            let output = match output_type {
                DataType::Int64 => Output::SignedSum,
                DataType::UInt64 => Output::UnsignedSum,
                _ => return None,
            };
            (output, Some(column(argument, &aggregate.input)?))
        } else if function.func.inner().downcast_ref::<Count>().is_some()
            && output_type == &DataType::Int64
        {
            match argument {
                Expr::Literal(value, _) => (
                    if value.is_null() {
                        Output::Zero
                    } else {
                        Output::Rows
                    },
                    None,
                ),
                _ => (Output::Values, Some(column(argument, &aggregate.input)?)),
            }
        } else {
            return None;
        };
        if let Some(input) = input {
            if key.as_ref().is_some_and(|old| old != &input) {
                return None;
            }
            key = Some(input);
        }
        outputs.push(output);
    }
    // COUNT-only queries already have metadata/condition-count fast paths.
    if !has_sum {
        return None;
    }
    let (key_name, key_type) = key?;
    current = &aggregate.input;
    loop {
        depth += 1;
        if depth > 48 {
            return None;
        }
        current = match current {
            LogicalPlan::SubqueryAlias(alias) => &alias.input,
            LogicalPlan::Projection(p) => {
                // Optimizer-created common-expression projections may only
                // forward this same column through proved lossless casts.
                for expr in &p.expr {
                    if column(expr, &p.input)
                        .is_none_or(|(name, kind)| name != key_name || kind != key_type)
                    {
                        return None;
                    }
                }
                &p.input
            }
            _ => break,
        };
    }
    let LogicalPlan::TableScan(scan) = current else {
        return None;
    };
    if scan.fetch.is_some() || !scan.filters.is_empty() {
        return None;
    }
    let table = scan.table_name.table().to_owned();
    let expected = source_as_provider(sources.get(&table)?).ok()?;
    let actual = source_as_provider(&scan.source).ok()?;
    if !Arc::ptr_eq(&expected, &actual) {
        return None;
    }
    let schema = scan.source.schema();
    let key_index = schema.index_of(&key_name).ok()?;
    if schema.field(key_index).data_type() != &key_type {
        return None;
    }
    Some(Candidate {
        table,
        key_name,
        key_index,
        key_type,
        outputs,
        aggregate_schema: aggregate.schema.clone(),
        original: plan.clone(),
    })
}

impl Candidate {
    pub fn replace(
        &self,
        counts: &BTreeMap<i32, u64>,
        nulls: u64,
    ) -> std::result::Result<LogicalPlan, Error> {
        if counts.len() > 65_536
            || counts.keys().any(|&value| match self.key_type {
                DataType::Int8 => i8::try_from(value).is_err(),
                DataType::Int16 => i16::try_from(value).is_err(),
                DataType::Int32 => false,
                DataType::UInt8 => u8::try_from(value).is_err(),
                DataType::UInt16 => u16::try_from(value).is_err(),
                _ => true,
            })
        {
            return Err("encoded values outside admitted type or group bound".into());
        }
        let stats = scalar::statistics(counts, nulls)?;
        let columns = self
            .outputs
            .iter()
            .map(|output| -> std::result::Result<ArrayRef, Error> {
                Ok(match output {
                    Output::SignedSum => Arc::new(Int64Array::from(vec![stats.signed_sum()?])),
                    Output::UnsignedSum => Arc::new(UInt64Array::from(vec![stats.unsigned_sum()?])),
                    Output::Values => {
                        Arc::new(Int64Array::from(vec![i64::try_from(stats.non_null)?]))
                    }
                    Output::Rows => Arc::new(Int64Array::from(vec![i64::try_from(stats.rows)?])),
                    Output::Zero => Arc::new(Int64Array::from(vec![0])),
                })
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let schema = Arc::new(self.aggregate_schema.as_arrow().clone());
        let batch = RecordBatch::try_new(schema.clone(), columns)?;
        let table = Arc::new(MemTable::try_new(schema, vec![vec![batch]])?);
        let relation = self
            .aggregate_schema
            .qualified_field(0)
            .0
            .cloned()
            .unwrap_or_else(|| datafusion::common::TableReference::bare("__encoded_scalar"));
        let scan =
            LogicalPlanBuilder::scan(relation.clone(), provider_as_source(table), None)?.build()?;
        let expressions = scan
            .schema()
            .columns()
            .into_iter()
            .enumerate()
            .map(|(i, column)| {
                let expr = Expr::Column(column);
                let (qualifier, field) = self.aggregate_schema.qualified_field(i);
                if qualifier == Some(&relation) {
                    expr
                } else {
                    expr.alias(field.name())
                }
            })
            .collect();
        let replacement = LogicalPlan::Projection(Projection::try_new_with_schema(
            expressions,
            Arc::new(scan),
            self.aggregate_schema.clone(),
        )?);
        Ok(self
            .original
            .clone()
            .transform_up(|node| -> Result<_> {
                Ok(if matches!(node, LogicalPlan::Aggregate(_)) {
                    Transformed::yes(replacement.clone())
                } else {
                    Transformed::no(node)
                })
            })?
            .data)
    }
}
