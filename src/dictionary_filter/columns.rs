//! Select filter-only string columns from a single-source logical plan.
//! Conservative: no joins, subqueries, arbitrary function operands, or output keys.
use datafusion::{
    arrow::datatypes::DataType,
    common::{
        tree_node::{TreeNode, TreeNodeRecursion},
        ScalarValue,
    },
    logical_expr::{Expr, LogicalPlan},
};
use std::collections::BTreeSet;
pub(super) fn predicate_column(expr: &Expr) -> Option<&str> {
    let Expr::ScalarFunction(f) = expr else {
        return None;
    };
    if !f
        .func
        .inner()
        .is::<datafusion::functions::string::contains::ContainsFunc>()
        || f.args.len() != 2
    {
        return None;
    }
    let (Expr::Column(column), Expr::Literal(value, _)) = (&f.args[0], &f.args[1]) else {
        return None;
    };
    let value = match value {
        ScalarValue::Utf8(Some(v)) | ScalarValue::Utf8View(Some(v)) => v,
        _ => return None,
    };
    (!value.is_empty()).then_some(column.name.as_str())
}
pub fn select(plan: &LogicalPlan) -> Vec<String> {
    choose(plan).unwrap_or_default()
}
fn choose(plan: &LogicalPlan) -> Option<Vec<String>> {
    let mut candidate = BTreeSet::new();
    let mut forbidden = BTreeSet::new();
    let mut count = 0;
    let mut current = plan;
    for _ in 0..32 {
        let is_filter = matches!(current, LogicalPlan::Filter(_) | LogicalPlan::TableScan(_));
        if !matches!(
            current,
            LogicalPlan::Projection(_)
                | LogicalPlan::Filter(_)
                | LogicalPlan::Aggregate(_)
                | LogicalPlan::Sort(_)
                | LogicalPlan::Limit(_)
                | LogicalPlan::SubqueryAlias(_)
                | LogicalPlan::TableScan(_)
        ) {
            return None;
        }
        for expr in current.expressions() {
            let mut safe = true;
            expr.apply(|node| {
                count += 1;
                if count > 4096 {
                    safe = false;
                    return Ok(TreeNodeRecursion::Stop);
                }
                if matches!(
                    node,
                    Expr::Exists(_)
                        | Expr::InSubquery(_)
                        | Expr::ScalarSubquery(_)
                        | Expr::OuterReferenceColumn(_, _)
                        | Expr::WindowFunction(_)
                ) {
                    safe = false;
                    return Ok(TreeNodeRecursion::Stop);
                }
                if is_filter {
                    if let Some(column) = predicate_column(node) {
                        candidate.insert(column.to_owned());
                        return Ok(TreeNodeRecursion::Jump);
                    }
                }
                if let Expr::Column(column) = node {
                    forbidden.insert(column.name.clone());
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .ok()?;
            if !safe {
                return None;
            }
        }
        if let LogicalPlan::TableScan(scan) = current {
            let schema = scan.source.schema();
            return Some(
                candidate
                    .into_iter()
                    .filter(|name| {
                        !forbidden.contains(name)
                            && schema.field_with_name(name).is_ok_and(|f| {
                                matches!(
                                    f.data_type(),
                                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                                )
                            })
                    })
                    .collect(),
            );
        }
        let inputs = current.inputs();
        if inputs.len() != 1 {
            return None;
        }
        current = inputs[0];
    }
    None
}
#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::{
        arrow::datatypes::{Field, Schema},
        datasource::MemTable,
        prelude::SessionContext,
    };
    use std::sync::Arc;
    #[tokio::test]
    async fn only_literal_contains_columns_unused_elsewhere_are_selected() {
        let ctx = SessionContext::new();
        let schema = Arc::new(Schema::new(
            ["url", "title", "searchphrase"]
                .into_iter()
                .map(|n| Field::new(n, DataType::Utf8, true))
                .collect::<Vec<_>>(),
        ));
        ctx.register_table(
            "hits",
            Arc::new(MemTable::try_new(schema, vec![vec![]]).unwrap()),
        )
        .unwrap();
        let cases=[
   ("SELECT COUNT(*) FROM hits WHERE contains(url,'google')",vec!["url"]),
   ("SELECT searchphrase,COUNT(*) FROM hits WHERE contains(url,'google') GROUP BY searchphrase",vec!["url"]),
   ("SELECT COUNT(*) FROM hits WHERE contains(url,'google') AND contains(title,'x')",vec!["title","url"]),
   ("SELECT COUNT(*) FROM hits WHERE contains(url,'google') OR contains(title,'x')",vec!["title","url"]),
   ("SELECT url,COUNT(*) FROM hits WHERE contains(url,'google') GROUP BY url",vec![]),
   ("SELECT url AS other FROM hits WHERE contains(url,'google')",vec![]),
   ("SELECT COUNT(DISTINCT url) FROM hits WHERE contains(url,'google')",vec![]),
   ("SELECT COUNT(*) FROM hits WHERE contains(lower(url),'google')",vec![]),
   ("SELECT COUNT(*) FROM hits WHERE contains(url,title)",vec![]),
   ("SELECT COUNT(*) FROM hits WHERE contains(url,'')",vec![]),
   ("SELECT COUNT(*) FROM hits WHERE contains(url,'google') AND length(url)>2",vec![]),
   ("SELECT COUNT(*) FROM hits a JOIN hits b ON a.title=b.title WHERE contains(a.url,'google')",vec![]),
   ("SELECT COUNT(*) FROM hits WHERE contains(url,'google') AND EXISTS (SELECT 1 FROM hits b WHERE b.title=hits.title)",vec![]),
  ];
        for (sql, expected) in cases {
            let frame = ctx.sql(sql).await.unwrap();
            assert_eq!(select(frame.logical_plan()), expected, "{sql}");
        }
    }
}
