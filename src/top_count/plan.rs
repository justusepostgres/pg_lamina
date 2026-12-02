//! Diagnostic logical-plan admission and schema-preserving result rendering.
//! The caller must additionally guarantee immutable input across both passes.
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::functions_aggregate::count::Count;
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder};

#[derive(Clone, Debug, PartialEq)]
pub enum Output {
    Key,
    Count,
    WidenedKeyOffset(i64),
    Literal(ScalarValue),
}

#[derive(Debug)]
pub struct Candidate {
    /// A single key column, taken from the actual aggregate input provider.
    pub input: LogicalPlan,
    pub output: Vec<Output>,
    pub limit: usize,
    pub explicit_key_tiebreak: bool,
    pub schema: datafusion::arrow::datatypes::SchemaRef,
}

impl Candidate {
    pub fn render(
        &self,
        ranked: &[(Option<&str>, u64)],
        reservation: &mut datafusion::execution::memory_pool::MemoryReservation,
    ) -> Option<serde_json::Value> {
        use datafusion::arrow::{
            array::{ArrayRef, Int64Array, StringArray},
            compute::cast,
            record_batch::RecordBatch,
        };
        use std::sync::Arc;
        let rows = ranked.get(..self.limit)?;
        // Reserve before constructing arrays or JSON. This conservative bound
        // includes repeated output columns, escaping, names and temporary buffers.
        let mut bytes = 8192usize;
        for (field, output) in self.schema.fields().iter().zip(&self.output) {
            for (key, _) in rows {
                let value_bytes = match output {
                    Output::Key => key.map_or(0, str::len),
                    Output::Count | Output::WidenedKeyOffset(_) => 32,
                    Output::Literal(ScalarValue::Utf8(value)) => {
                        value.as_ref().map_or(0, String::len)
                    }
                    Output::Literal(_) => 32,
                };
                bytes = bytes.checked_add(
                    value_bytes
                        .checked_add(field.name().len())?
                        .checked_add(64)?
                        .checked_mul(16)?,
                )?;
            }
        }
        if reservation.try_grow(bytes).is_err() {
            return None;
        }
        let key: ArrayRef = Arc::new(StringArray::from_iter(rows.iter().map(|r| r.0)));
        let counts = rows
            .iter()
            .map(|r| i64::try_from(r.1).ok())
            .collect::<Option<Vec<_>>>()?;
        let count: ArrayRef = Arc::new(Int64Array::from(counts));
        let columns = self
            .schema
            .fields()
            .iter()
            .zip(&self.output)
            .map(|(field, output)| {
                let array = match output {
                    Output::Key => Arc::clone(&key),
                    Output::Count => Arc::clone(&count),
                    Output::WidenedKeyOffset(delta) => {
                        let values = rows
                            .iter()
                            .map(|(key, _)| match key {
                                None => Some(None),
                                Some(key) => key.parse::<i64>().ok()?.checked_add(*delta).map(Some),
                            })
                            .collect::<Option<Vec<_>>>()?;
                        Arc::new(Int64Array::from(values))
                    }
                    Output::Literal(value) => value.to_array_of_size(rows.len()).ok()?,
                };
                cast(&array, field.data_type()).ok()
            })
            .collect::<Option<Vec<_>>>()?;
        let batch = RecordBatch::try_new(self.schema.clone(), columns).ok()?;
        let mut writer = arrow_json::ArrayWriter::new(Vec::new());
        writer.write_batches(&[&batch]).ok()?;
        writer.finish().ok()?;
        serde_json::from_slice(&writer.into_inner()).ok()
    }
}

struct Analysis {
    input: LogicalPlan,
    output: Vec<Output>,
    limit: Option<usize>,
    sorted: bool,
    explicit_key_tiebreak: bool,
}

fn unalias(mut expr: &Expr) -> &Expr {
    while let Expr::Alias(alias) = expr {
        expr = &alias.expr;
    }
    expr
}

fn output(expr: &Expr, plan: &LogicalPlan, columns: &[Output]) -> Option<Output> {
    match unalias(expr) {
        Expr::Column(column) => columns
            .get(plan.schema().index_of_column(column).ok()?)
            .cloned(),
        Expr::Cast(cast) if cast.field.data_type() == &DataType::Int64 => {
            let Expr::Column(column) = unalias(&cast.expr) else {
                return None;
            };
            let index = plan.schema().index_of_column(column).ok()?;
            let kind = plan.schema().field(index).data_type();
            if columns.get(index)? == &Output::Key
                && matches!(kind, DataType::Int16 | DataType::Int32)
            {
                Some(Output::WidenedKeyOffset(0))
            } else {
                None
            }
        }
        Expr::BinaryExpr(binary) => {
            // Every original group must be able to evaluate the projection,
            // even one outside the top K. Prove safety over the entire Int32 domain.
            if !matches!(unalias(&binary.left), Expr::Cast(_) | Expr::Column(_)) {
                return None;
            }
            let Output::WidenedKeyOffset(0) = output(&binary.left, plan, columns)? else {
                return None;
            };
            let Expr::Literal(ScalarValue::Int64(Some(value)), _) = unalias(&binary.right) else {
                return None;
            };
            let delta = match binary.op {
                datafusion::logical_expr::Operator::Plus => *value,
                datafusion::logical_expr::Operator::Minus => value.checked_neg()?,
                _ => return None,
            };
            delta.checked_add(i64::from(i32::MIN))?;
            delta.checked_add(i64::from(i32::MAX))?;
            Some(Output::WidenedKeyOffset(delta))
        }
        Expr::Literal(value, _) => match value {
            ScalarValue::Int64(_) | ScalarValue::Boolean(_) | ScalarValue::Null => {
                Some(Output::Literal(value.clone()))
            }
            ScalarValue::Utf8(text) if text.as_ref().is_none_or(|s| s.len() <= 4096) => {
                Some(Output::Literal(value.clone()))
            }
            _ => None,
        },
        _ => None,
    }
}

fn analyze(plan: &LogicalPlan, depth: usize, non_null: bool, integer: bool) -> Option<Analysis> {
    if depth > 32 {
        return None;
    }
    match plan {
        LogicalPlan::Aggregate(aggregate) => {
            if aggregate.group_expr.len() != 1 || aggregate.aggr_expr.len() != 1 {
                return None;
            }
            let LogicalPlan::TableScan(scan) = aggregate.input.as_ref() else {
                return None;
            };
            if !scan.filters.is_empty() || scan.fetch.is_some() {
                return None;
            }
            let Expr::Column(key) = unalias(&aggregate.group_expr[0]) else {
                return None;
            };
            let index = aggregate.input.schema().index_of_column(key).ok()?;
            let dtype = aggregate.input.schema().field(index).data_type();
            if !(if integer {
                matches!(dtype, DataType::Int16 | DataType::Int32 | DataType::Int64)
            } else {
                matches!(
                    dtype,
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                )
            }) {
                return None;
            }
            let Expr::AggregateFunction(function) = unalias(&aggregate.aggr_expr[0]) else {
                return None;
            };
            // Function identity matters: a user UDAF named "count" is insufficient.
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
            if value.is_null() {
                return None;
            }
            let input = LogicalPlanBuilder::from(aggregate.input.as_ref().clone())
                .project(vec![Expr::Column(key.clone())])
                .ok()?
                .build()
                .ok()?;
            Some(Analysis {
                input,
                output: vec![Output::Key, Output::Count],
                limit: None,
                sorted: false,
                explicit_key_tiebreak: false,
            })
        }
        LogicalPlan::SubqueryAlias(alias) => analyze(&alias.input, depth + 1, non_null, integer),
        LogicalPlan::Projection(projection) => {
            let mut result = analyze(&projection.input, depth + 1, non_null, integer)?;
            result.output = projection
                .expr
                .iter()
                .map(|expr| output(expr, &projection.input, &result.output))
                .collect::<Option<_>>()?;
            Some(result)
        }
        LogicalPlan::Sort(sort) => {
            let mut result = analyze(&sort.input, depth + 1, non_null, integer)?;
            if result.sorted || sort.expr.is_empty() {
                return None;
            }
            let first = &sort.expr[0];
            if first.asc || output(&first.expr, &sort.input, &result.output)? != Output::Count {
                return None;
            }
            if let Some(second) = sort.expr.get(1) {
                if !second.asc
                    || (!non_null && !second.nulls_first)
                    || output(&second.expr, &sort.input, &result.output)? != Output::Key
                {
                    return None;
                }
                // There is one row per group key, so count and key fully
                // order the result. Require any later sort terms to be safe
                // projections too, so errors in expressions remain visible.
                for term in &sort.expr[2..] {
                    output(&term.expr, &sort.input, &result.output)?;
                }
                result.explicit_key_tiebreak = true;
            }
            result.sorted = true;
            result.limit = sort.fetch;
            Some(result)
        }
        LogicalPlan::Limit(limit) => {
            use datafusion::logical_expr::logical_plan::{FetchType, SkipType};
            if !matches!(limit.get_skip_type().ok()?, SkipType::Literal(0)) {
                return None;
            }
            let FetchType::Literal(Some(fetch)) = limit.get_fetch_type().ok()? else {
                return None;
            };
            let mut result = analyze(&limit.input, depth + 1, non_null, integer)?;
            if !result.sorted {
                return None;
            }
            result.limit = Some(result.limit.map_or(fetch, |previous| previous.min(fetch)));
            Some(result)
        }
        _ => None,
    }
}

pub fn candidate(plan: &LogicalPlan) -> Option<Candidate> {
    admit(plan, false, false)
}

pub fn non_null_candidate(plan: &LogicalPlan) -> Option<Candidate> {
    admit(plan, true, false)
}

pub fn integer_candidate(plan: &LogicalPlan) -> Option<Candidate> {
    admit(plan, true, true)
}

fn admit(plan: &LogicalPlan, non_null: bool, integer: bool) -> Option<Candidate> {
    let result = analyze(plan, 0, non_null, integer)?;
    let limit = result.limit?;
    if !result.sorted || !(1..=1024).contains(&limit) {
        return None;
    }
    Some(Candidate {
        input: result.input,
        output: result.output,
        limit,
        explicit_key_tiebreak: result.explicit_key_tiebreak,
        schema: std::sync::Arc::new(plan.schema().as_arrow().clone()),
    })
}
