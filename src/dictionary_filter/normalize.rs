//! Normalize only literal substring LIKE predicates with no escape ambiguity.
use datafusion::{
    common::{
        tree_node::{Transformed, TreeNode},
        Result, ScalarValue,
    },
    functions::string::contains::ContainsFunc,
    logical_expr::{Expr, LogicalPlan, ScalarUDF},
    prelude::lit,
};

pub fn filters(plan: LogicalPlan) -> Result<LogicalPlan> {
    Ok(plan
        .transform_up(|node| {
            if !matches!(node, LogicalPlan::Filter(_)) {
                return Ok(Transformed::no(node));
            }
            node.map_expressions(|expr| {
                expr.transform_up(|expr| {
                    let Expr::Like(like) = &expr else {
                        return Ok(Transformed::no(expr));
                    };
                    if like.case_insensitive
                        || like.escape_char.is_some()
                        || !matches!(like.expr.as_ref(), Expr::Column(_))
                    {
                        return Ok(Transformed::no(expr));
                    }
                    let Expr::Literal(
                        ScalarValue::Utf8(Some(pattern)) | ScalarValue::Utf8View(Some(pattern)),
                        _,
                    ) = like.pattern.as_ref()
                    else {
                        return Ok(Transformed::no(expr));
                    };
                    let Some(needle) = pattern.strip_prefix('%').and_then(|p| p.strip_suffix('%'))
                    else {
                        return Ok(Transformed::no(expr));
                    };
                    if needle.is_empty() || needle.contains(['%', '_', '\\']) {
                        return Ok(Transformed::no(expr));
                    }
                    let predicate = ScalarUDF::from(ContainsFunc::default())
                        .call(vec![*like.expr.clone(), lit(needle)]);
                    Ok(Transformed::yes(if like.negated {
                        Expr::Not(Box::new(predicate))
                    } else {
                        predicate
                    }))
                })
            })
        })?
        .data)
}
