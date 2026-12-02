//! Resolve a global COUNT(DISTINCT column) against value sets embedded in the
//! visible Parquet segments. Ordinary execution handles unsupported plans.
pub mod format;
pub mod integers;
mod read;
mod run_heads;
pub mod sorted;

use crate::{plan_cache::Sources, store::PgStore};
use datafusion::{
    common::tree_node::{Transformed, TreeNode},
    datasource::source_as_provider,
    functions_aggregate::count::Count,
    logical_expr::{
        logical_plan::{Aggregate, Projection},
        Expr, LogicalPlan, LogicalPlanBuilder,
    },
    prelude::{lit, SessionContext},
};
use std::sync::Arc;

pub const COLUMN_KEY: &str = "pg_lamina.distinct_column.v1";
type Error = Box<dyn std::error::Error + Send + Sync>;

pub enum Values {
    Text(format::Builder),
    Integer(integers::Builder),
}

impl Values {
    pub fn add(&mut self, column: &datafusion::arrow::array::ArrayRef) -> Result<(), &'static str> {
        match self {
            Self::Text(builder) => {
                let text = column
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::StringArray>()
                    .ok_or("unexpected distinct column type")?;
                for value in text.iter().flatten() {
                    builder.add(value.as_bytes());
                }
                Ok(())
            }
            Self::Integer(builder) => builder.add(column),
        }
    }

    pub fn finish(
        &mut self,
        name: &str,
        index: usize,
        offset: usize,
    ) -> Option<(Vec<u8>, [u8; format::HEADER])> {
        let (payload, header) = match self {
            Self::Text(builder) => {
                let (payload, n) = std::mem::take(builder).finish()?;
                let header = format::header(name, index, offset, payload.len(), n);
                (payload, header)
            }
            Self::Integer(builder) => {
                let (payload, n) = builder.finish();
                let header = integers::header(name, index, offset, payload.len(), n);
                (payload, header)
            }
        };
        Some((payload, header))
    }
}

fn candidate<'a>(
    mut plan: &'a LogicalPlan,
    sources: &Sources,
) -> Option<(&'a Aggregate, String, String, usize, Option<usize>)> {
    loop {
        match plan {
            LogicalPlan::Limit(l) => plan = &l.input,
            LogicalPlan::Projection(p) => plan = &p.input,
            LogicalPlan::SubqueryAlias(a) => plan = &a.input,
            _ => break,
        }
    }
    let LogicalPlan::Aggregate(a) = plan else {
        return None;
    };
    let [expression] = a.aggr_expr.as_slice() else {
        return None;
    };
    let mut expression = expression;
    while let Expr::Alias(alias) = expression {
        expression = &alias.expr;
    }
    let Expr::AggregateFunction(f) = expression else {
        return None;
    };
    let p = &f.params;
    if !a.group_expr.is_empty()
        || f.func.inner().downcast_ref::<Count>().is_none()
        || !p.distinct
        || p.filter.is_some()
        || !p.order_by.is_empty()
        || p.null_treatment.is_some()
    {
        return None;
    }
    let [Expr::Column(col)] = p.args.as_slice() else {
        return None;
    };
    let LogicalPlan::TableScan(scan) = a.input.as_ref() else {
        return None;
    };
    if scan.fetch.is_some() || !scan.filters.is_empty() {
        return None;
    }
    let table = scan.table_name.table();
    if !Arc::ptr_eq(
        &source_as_provider(&scan.source).ok()?,
        &source_as_provider(sources.get(table)?).ok()?,
    ) {
        return None;
    }
    let schema = scan.source.schema();
    let field = scan
        .projected_schema
        .field(scan.projected_schema.index_of_column(col).ok()?);
    let name = field.name();
    let sorted_offset =
        (schema.metadata().get(sorted::KEY) == Some(name)).then(|| sorted::offset(&schema));
    Some((
        a,
        table.to_owned(),
        name.clone(),
        schema.index_of(name).ok()?,
        sorted_offset,
    ))
}

pub async fn prepare(
    ctx: &SessionContext,
    plan: &LogicalPlan,
    sources: &Sources,
    store: &PgStore,
) -> Result<Option<(LogicalPlan, usize)>, Error> {
    let Some((agg, table, name, column, sorted_offset)) = candidate(plan, sources) else {
        return Ok(None);
    };
    if sorted_offset.is_none() && sources[&table].schema().metadata().get(COLUMN_KEY) != Some(&name)
    {
        return Ok(None);
    }
    let result = match sorted_offset {
        Some(at) => {
            use datafusion::arrow::datatypes::DataType;
            let schema = sources[&table].schema();
            let text = matches!(
                schema.field(column).data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            );
            sorted::count(store, &table, &name, column, at, text).await?
        }
        None if matches!(
            sources[&table].schema().field(column).data_type(),
            datafusion::arrow::datatypes::DataType::Int16
                | datafusion::arrow::datatypes::DataType::Int32
                | datafusion::arrow::datatypes::DataType::Int64
        ) =>
        {
            integers::count(ctx, store, &table, &name, column).await?
        }
        None => read::count(ctx, store, &table, &name, column).await?,
    };
    let Some((n, passes)) = result else {
        return Ok(None);
    };
    let replacement = LogicalPlan::Projection(Projection::try_new_with_schema(
        vec![lit(n).alias(agg.schema.field(0).name())],
        Arc::new(LogicalPlanBuilder::empty(true).build()?),
        agg.schema.clone(),
    )?);
    Ok(Some((
        plan.clone()
            .transform_up(|node| {
                Ok(if matches!(node, LogicalPlan::Aggregate(_)) {
                    Transformed::yes(replacement.clone())
                } else {
                    Transformed::no(node)
                })
            })?
            .data,
        passes,
    )))
}

pub use run_heads::rewrite as filter_runs;
