//! Replace admitted filter functions on parsed expressions; never edit SQL text.
use datafusion::{
    common::{
        tree_node::{Transformed, TreeNode},
        Result,
    },
    logical_expr::{expr::ScalarFunction, Expr, LogicalPlan, ScalarUDF},
};
use std::sync::Arc;
pub fn predicates(
    plan: LogicalPlan,
    selected: &[String],
    udf: Arc<ScalarUDF>,
) -> Result<LogicalPlan> {
    Ok(plan
        .transform_up(|node| {
            if !matches!(node, LogicalPlan::Filter(_) | LogicalPlan::TableScan(_)) {
                return Ok(Transformed::no(node));
            }
            node.map_expressions(|expr| {
                expr.transform_up(|expr| {
                    let admitted = super::columns::predicate_column(&expr)
                        .is_some_and(|name| selected.iter().any(|s| s == name));
                    if admitted {
                        let Expr::ScalarFunction(function) = expr else {
                            unreachable!()
                        };
                        Ok(Transformed::yes(Expr::ScalarFunction(
                            ScalarFunction::new_udf(udf.clone(), function.args),
                        )))
                    } else {
                        Ok(Transformed::no(expr))
                    }
                })
            })
        })?
        .data)
}
#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::{
        arrow::{
            array::{ArrayRef, StringArray},
            datatypes::{DataType, Field, Schema},
            record_batch::RecordBatch,
        },
        dataframe::DataFrame,
        datasource::MemTable,
        prelude::SessionContext,
    };
    #[tokio::test]
    async fn preserve_literals_aliases_and_nonselected_expressions() {
        let ctx = SessionContext::new();
        let schema = Arc::new(Schema::new(vec![Field::new("url", DataType::Utf8, true)]));
        let array: ArrayRef = Arc::new(StringArray::from(vec![
            Some("contains("),
            Some("contains("),
            Some("dictionary_contains("),
            Some("東京"),
            None,
        ]));
        let batch = RecordBatch::try_new(schema.clone(), vec![array]).unwrap();
        ctx.register_table(
            "hits",
            Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap()),
        )
        .unwrap();
        let udf = Arc::new(ScalarUDF::new_from_shared_impl(Arc::new(
            super::super::dictionary_contains::DictionaryContains::default(),
        )));
        for sql in [
      "SELECT COUNT(*) AS n FROM hits WHERE contains(url, 'contains(')",
      "SELECT COUNT(*) AS n FROM hits h WHERE contains(h.url, '東京')",
      "SELECT COUNT(*) AS n, 'contains(' AS marker FROM hits WHERE contains(url, 'contains(')",
      "SELECT COUNT(*) AS n FROM hits WHERE contains(url, 'dictionary_contains(')",
      "SELECT COUNT(*) AS n FROM hits WHERE NOT contains(url, 'contains(')",
    ] {
      let expected=ctx.sql(sql).await.unwrap().collect().await.unwrap();
      let (state,plan)=ctx.sql(sql).await.unwrap().into_parts();
      let unchanged=predicates(plan.clone(),&[],udf.clone()).unwrap();assert_eq!(plan,unchanged);
      let rewritten=predicates(plan,&["url".to_owned()],udf.clone()).unwrap();
      let actual=DataFrame::new(state,rewritten).collect().await.unwrap();assert_eq!(actual,expected,"{sql}");
    }
    }
}
