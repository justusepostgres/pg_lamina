//! Structural admission and schema-preserving replacement of one grouped COUNT.
//! Only the histogram's key is evaluated by filters. Remaining SQL operators
//! execute normally in DataFusion; table names alone never establish ownership.
use datafusion::{
    arrow::{
        array::{ArrayRef, Int32Array, Int64Array},
        compute::cast,
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    },
    common::{
        Column, DFSchema, DFSchemaRef, ScalarValue,
        tree_node::{Transformed, TreeNode, TreeNodeRecursion},
    },
    dataframe::DataFrame,
    datasource::{MemTable, provider_as_source, source_as_provider},
    error::Result,
    functions_aggregate::count::Count,
    logical_expr::{
        Expr, LogicalPlan, LogicalPlanBuilder, Operator, TableSource, logical_plan::Projection,
    },
    prelude::SessionContext,
};
use std::{collections::BTreeMap, sync::Arc};
const KEY: &str = "__encoded_key";
const WEIGHT: &str = "__encoded_count";

pub struct Candidate {
    pub(super) scan: datafusion::logical_expr::logical_plan::TableScan,
    pub table: String,
    pub key_index: usize,
    pub key_name: String,
    key_type: DataType,
    filters: Vec<Expr>,
    aggregate_schema: DFSchemaRef,
    original: LogicalPlan,
}

fn unalias(mut expr: &Expr) -> &Expr {
    while let Expr::Alias(a) = expr {
        expr = &a.expr;
    }
    expr
}
fn integer(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::UInt8 | DataType::UInt16
    )
}

fn predicate(expr: &Expr, schema: &DFSchema, key: &str, data_type: &DataType) -> Option<Expr> {
    let mut safe = true;
    expr.apply(|node| {
        let accepted = match node {
            Expr::Column(c) => schema.index_of_column(c).ok().is_some_and(|i| {
                schema.field(i).name() == key && schema.field(i).data_type() == data_type
            }),
            Expr::Literal(v, _) => matches!(
                v,
                ScalarValue::Int8(_)
                    | ScalarValue::Int16(_)
                    | ScalarValue::Int32(_)
                    | ScalarValue::Int64(_)
                    | ScalarValue::UInt8(_)
                    | ScalarValue::UInt16(_)
                    | ScalarValue::UInt32(_)
                    | ScalarValue::UInt64(_)
                    | ScalarValue::Boolean(_)
                    | ScalarValue::Null
            ),
            Expr::BinaryExpr(b) => matches!(
                b.op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::And
                    | Operator::Or
            ),
            Expr::Not(_) | Expr::IsNull(_) | Expr::IsNotNull(_) => true,
            // Ordinary narrowing casts can throw on keys an earlier filter
            // would remove. Admit only widening/no-op casts on this path.
            Expr::Cast(c) => {
                c.field.data_type() == data_type || c.field.data_type() == &DataType::Int64
            }
            Expr::TryCast(c) => {
                integer(c.field.data_type()) || c.field.data_type() == &DataType::Int64
            }
            _ => false,
        };
        safe &= accepted;
        Ok(TreeNodeRecursion::Continue)
    })
    .ok()?;
    if !safe {
        return None;
    }
    expr.clone()
        .transform_up(|node| {
            Ok(if matches!(node, Expr::Column(_)) {
                Transformed::yes(Expr::Column(Column::from_name(KEY)))
            } else {
                Transformed::no(node)
            })
        })
        .ok()
        .map(|t| t.data)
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
        // Do not rewrite through subqueries embedded in outer expressions.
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
    if aggregate.group_expr.len() != 1 || aggregate.aggr_expr.len() != 1 {
        return None;
    }
    let Expr::Column(key) = unalias(&aggregate.group_expr[0]) else {
        return None;
    };
    let field = aggregate
        .input
        .schema()
        .field(aggregate.input.schema().index_of_column(key).ok()?);
    let key_name = field.name().clone();
    let key_type = field.data_type().clone();
    if !integer(&key_type) {
        return None;
    }
    let Expr::AggregateFunction(function) = unalias(&aggregate.aggr_expr[0]) else {
        return None;
    };
    if function.func.inner().downcast_ref::<Count>().is_none() {
        return None;
    }
    let args = &function.params;
    if args.distinct
        || args.filter.is_some()
        || !args.order_by.is_empty()
        || args.null_treatment.is_some()
        || args.args.len() != 1
    {
        return None;
    }
    let Expr::Literal(value, _) = unalias(&args.args[0]) else {
        return None;
    };
    if value.is_null()
        || aggregate.schema.fields().len() != 2
        || aggregate.schema.field(1).data_type() != &DataType::Int64
    {
        return None;
    }
    let mut filters = vec![];
    current = &aggregate.input;
    loop {
        depth += 1;
        if depth > 48 {
            return None;
        }
        current = match current {
            LogicalPlan::Filter(f) => {
                filters.push(predicate(
                    &f.predicate,
                    f.input.schema(),
                    &key_name,
                    &key_type,
                )?);
                &f.input
            }
            LogicalPlan::SubqueryAlias(a) => &a.input,
            _ => break,
        };
    }
    let LogicalPlan::TableScan(scan) = current else {
        return None;
    };
    if scan.fetch.is_some() {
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
    let mut pushed = vec![];
    for filter in &scan.filters {
        pushed.push(predicate(
            filter,
            &scan.projected_schema,
            &key_name,
            &key_type,
        )?);
    }
    filters.reverse();
    pushed.extend(filters);
    Some(Candidate {
        scan: scan.clone(),
        table,
        key_index,
        key_name,
        key_type,
        filters: pushed,
        aggregate_schema: aggregate.schema.clone(),
        original: plan.clone(),
    })
}

impl Candidate {
    /// Apply the original key-only predicates to exact key frequencies. SQL
    /// three-valued predicate semantics are evaluated by DataFusion itself.
    pub async fn replace(
        &self,
        ctx: &SessionContext,
        counts: &BTreeMap<i32, u64>,
        nulls: u64,
    ) -> Result<LogicalPlan> {
        if counts.len() > 65_536 || counts.values().any(|n| *n == 0) {
            return Err(datafusion::error::DataFusionError::Execution(
                "invalid encoded histogram".into(),
            ));
        }
        let mut keys: Vec<Option<i32>> = counts.keys().copied().map(Some).collect();
        let mut weights: Vec<i64> = counts
            .values()
            .map(|n| i64::try_from(*n))
            .collect::<std::result::Result<_, _>>()
            .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?;
        if nulls > 0 {
            keys.push(None);
            weights.push(
                i64::try_from(nulls)
                    .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?,
            );
        }
        let keys: ArrayRef = cast(&Int32Array::from(keys), &self.key_type)?;
        if keys.null_count() != usize::from(nulls > 0) {
            return Err(datafusion::error::DataFusionError::Execution(
                "encoded key outside logical type".into(),
            ));
        }
        let weights: ArrayRef = Arc::new(Int64Array::from(weights));
        let schema = Arc::new(Schema::new(vec![
            Field::new(KEY, self.key_type.clone(), true),
            Field::new(WEIGHT, DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(schema.clone(), vec![keys, weights])?;
        let table = Arc::new(MemTable::try_new(schema, vec![vec![batch]])?);
        let mut small =
            LogicalPlanBuilder::scan("__encoded_input", provider_as_source(table), None)?;
        for predicate in &self.filters {
            small = small.filter(predicate.clone())?;
        }
        let batches = DataFrame::new(ctx.state(), small.build()?)
            .collect()
            .await?;
        let result_schema = Arc::new(self.aggregate_schema.as_arrow().clone());
        let batches = batches
            .into_iter()
            .map(|b| -> Result<_> {
                Ok(RecordBatch::try_new(
                    result_schema.clone(),
                    b.columns().to_vec(),
                )?)
            })
            .collect::<Result<Vec<_>>>()?;
        let table = Arc::new(MemTable::try_new(result_schema, vec![batches])?);
        let relation = self
            .aggregate_schema
            .qualified_field(0)
            .0
            .cloned()
            .unwrap_or_else(|| datafusion::common::TableReference::bare("__encoded_result"));
        let scan =
            LogicalPlanBuilder::scan(relation.clone(), provider_as_source(table), None)?.build()?;
        let expr = scan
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
            expr,
            Arc::new(scan),
            self.aggregate_schema.clone(),
        )?);
        Ok(self
            .original
            .clone()
            .transform_up(|node| {
                Ok(if matches!(node, LogicalPlan::Aggregate(_)) {
                    Transformed::yes(replacement.clone())
                } else {
                    Transformed::no(node)
                })
            })?
            .data)
    }
}
