//! Exact scalar counts from a validated signed-integer frequency summary.
use super::{Outcome, Proof};
use datafusion::common::ScalarValue;
use datafusion::functions_aggregate::count::Count;
use datafusion::logical_expr::{logical_plan::TableScan, Expr, LogicalPlan, Operator};

pub(super) struct ScalarCount<'a> {
    pub scan: &'a TableScan,
    pub key: String,
    kind: Kind,
    output: &'a str,
}

enum Kind {
    Rows,
    NonNull,
    Compare { value: i64, equal: bool },
}

fn unalias(mut expr: &Expr) -> &Expr {
    while let Expr::Alias(a) = expr {
        expr = &a.expr;
    }
    expr
}

pub(super) fn candidate(mut plan: &LogicalPlan) -> Option<ScalarCount<'_>> {
    let output = plan.schema().fields().first()?.name();
    loop {
        plan = match plan {
            // A positive limit and zero offset preserve the scalar aggregate row.
            LogicalPlan::Limit(l)
                if matches!(
                    l.get_skip_type().ok()?,
                    datafusion::logical_expr::SkipType::Literal(0)
                ) && matches!(l.get_fetch_type().ok()?, datafusion::logical_expr::FetchType::Literal(Some(n)) if n > 0) =>
            {
                &l.input
            }
            LogicalPlan::SubqueryAlias(alias) => &alias.input,
            LogicalPlan::Projection(p)
                if p.input.schema().fields().len() == 1
                    && matches!(p.expr.as_slice(), [e] if matches!(unalias(e), Expr::Column(_))) =>
            {
                &p.input
            }
            _ => break,
        };
    }
    let LogicalPlan::Aggregate(a) = plan else {
        return None;
    };
    let [expr] = a.aggr_expr.as_slice() else {
        return None;
    };
    let Expr::AggregateFunction(f) = unalias(expr) else {
        return None;
    };
    let p = &f.params;
    if !a.group_expr.is_empty()
        || f.func.inner().downcast_ref::<Count>().is_none()
        || p.distinct
        || p.filter.is_some()
        || !p.order_by.is_empty()
        || p.null_treatment.is_some()
    {
        return None;
    }
    // COUNT(*) can push an empty projection immediately above the filter.
    let input = match a.input.as_ref() {
        LogicalPlan::Projection(p) if p.expr.is_empty() => p.input.as_ref(),
        input => input,
    };
    let (input, predicate) = match input {
        LogicalPlan::Filter(f) => (f.input.as_ref(), Some(&f.predicate)),
        input => (input, None),
    };
    let LogicalPlan::TableScan(scan) = input else {
        return None;
    };
    if scan.fetch.is_some() {
        return None;
    }
    let [arg] = p.args.as_slice() else {
        return None;
    };
    let all_rows = matches!(arg, Expr::Literal(v, _) if !v.is_null());
    if predicate.is_none() && scan.filters.is_empty() {
        let (key, kind) = match arg {
            _ if all_rows => (
                scan.source.schema().metadata().get(super::KEY)?.clone(),
                Kind::Rows,
            ),
            Expr::Column(key) => (key.name.clone(), Kind::NonNull),
            _ => return None,
        };
        return Some(ScalarCount {
            scan,
            key,
            kind,
            output,
        });
    }
    if !all_rows {
        return None;
    }
    let predicate = match (predicate, scan.filters.as_slice()) {
        (Some(e), []) | (None, [e]) => e,
        (Some(e), [p]) if e == p => e,
        _ => return None,
    };
    let Expr::BinaryExpr(b) = predicate else {
        return None;
    };
    let Expr::Column(key) = b.left.as_ref() else {
        return None;
    };
    let Expr::Literal(v, _) = b.right.as_ref() else {
        return None;
    };
    let value = match v {
        ScalarValue::Int16(Some(x)) => i64::from(*x),
        ScalarValue::Int32(Some(x)) => i64::from(*x),
        ScalarValue::Int64(Some(x)) => *x,
        _ => return None,
    };
    let equal = match b.op {
        Operator::Eq => true,
        Operator::NotEq => false,
        _ => return None,
    };
    Some(ScalarCount {
        scan,
        key: key.name.clone(),
        kind: Kind::Compare { value, equal },
        output,
    })
}

impl ScalarCount<'_> {
    pub(super) fn answer(&self, proof: &Proof, hit: bool) -> Option<Outcome> {
        let (count, strategy) = match self.kind {
            Kind::Rows => (
                proof.non_null?.checked_add(proof.nulls)?,
                "integer_frequency_row_count",
            ),
            Kind::NonNull => (proof.non_null?, "integer_frequency_non_null_count"),
            Kind::Compare { value, equal } => {
                let matched = proof
                    .entries
                    .iter()
                    .find(|(key, _)| *key == Some(value))
                    .map(|(_, n)| *n)
                    .or_else(|| (proof.upper == 0).then_some(0))?;
                let count = if equal {
                    matched
                } else {
                    let total = match proof.non_null {
                        Some(total) => total,
                        None if proof.upper == 0 => proof
                            .entries
                            .iter()
                            .filter(|(k, _)| k.is_some())
                            .try_fold(0u64, |sum, (_, n)| sum.checked_add(*n))?,
                        None => return None,
                    };
                    total.checked_sub(matched)?
                };
                (count, "integer_frequency_filtered_count")
            }
        };
        Some(Outcome {
            rows: Some(serde_json::json!([{(self.output): i64::try_from(count).ok()?}])),
            profile: serde_json::json!({"used":true,"strategy":strategy,"summary_cache_hit":hit}),
        })
    }
}
