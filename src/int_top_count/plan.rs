//! Structural admission for the opt-in exact integer-key prepass.
//! Both passes retain the bound provider; its immutable snapshot must be owned
//! by the caller. The caller also reserves all prepass and predicate allocations.
use datafusion::{
    arrow::datatypes::DataType,
    common::{
        tree_node::{Transformed, TreeNode},
        Column, Result,
    },
    functions_aggregate::{average::Avg, count::Count, sum::Sum},
    logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, Operator},
    prelude::lit,
};
use std::sync::Arc;

#[derive(Clone, Copy, PartialEq)]
enum Output {
    Key(usize),
    Count,
    Other,
}

pub struct Candidate {
    original: LogicalPlan,
    pub input: LogicalPlan,
    pub key: Column,
    pub limit: usize,
}

impl Candidate {
    pub fn key_input(&self) -> Result<LogicalPlan> {
        LogicalPlanBuilder::from(self.input.clone())
            .project([Expr::Column(self.key.clone())])?
            .build()
    }

    /// Restrict the aggregate to the supplied primary keys. The caller must
    /// prove that excluded groups cannot enter the requested top K.
    pub fn retain(&self, keys: &[i64], has_null: bool) -> Result<LogicalPlan> {
        let key = Expr::Column(self.key.clone());
        let mut predicate = if keys.is_empty() {
            lit(false)
        } else {
            key.clone()
                .in_list(keys.iter().map(|&k| lit(k)).collect(), false)
        };
        if has_null {
            predicate = predicate.or(key.is_null());
        }
        self.filter(predicate)
    }

    pub fn filter(&self, predicate: Expr) -> Result<LogicalPlan> {
        let filtered = Arc::new(
            LogicalPlanBuilder::from(self.input.clone())
                .filter(predicate)?
                .build()?,
        );
        Ok(self
            .original
            .clone()
            .transform_up(|node| {
                if let LogicalPlan::Aggregate(mut aggregate) = node {
                    // Admission permits exactly one aggregate. Keep its original
                    // expressions, result types, aliases and all ancestors intact.
                    aggregate.input = filtered.clone();
                    Ok(Transformed::yes(LogicalPlan::Aggregate(aggregate)))
                } else {
                    Ok(Transformed::no(node))
                }
            })?
            .data)
    }
}

fn unalias(mut expr: &Expr) -> &Expr {
    while let Expr::Alias(a) = expr {
        expr = &a.expr;
    }
    expr
}

fn safe_filter(expr: &Expr, depth: usize) -> bool {
    if depth > 32 {
        return false;
    }
    match expr {
        Expr::Column(_) | Expr::Literal(_, _) => true,
        Expr::IsNull(e) | Expr::IsNotNull(e) | Expr::Not(e) => safe_filter(e, depth + 1),
        Expr::BinaryExpr(b) => {
            matches!(
                b.op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::And
                    | Operator::Or
            ) && safe_filter(&b.left, depth + 1)
                && safe_filter(&b.right, depth + 1)
        }
        _ => false,
    }
}

fn safe_input(plan: &LogicalPlan, depth: usize) -> bool {
    if depth > 32 {
        return false;
    }
    match plan {
        LogicalPlan::TableScan(s) => {
            s.fetch.is_none() && s.filters.iter().all(|e| safe_filter(e, 0))
        }
        LogicalPlan::Filter(f) => safe_filter(&f.predicate, 0) && safe_input(&f.input, depth + 1),
        LogicalPlan::Projection(p) => {
            p.expr.iter().all(|expr| matches!(expr, Expr::Column(_)))
                && safe_input(&p.input, depth + 1)
        }
        _ => false,
    }
}

struct Analysis {
    input: LogicalPlan,
    key: Column,
    output: Vec<Output>,
    sorted: bool,
    limit: Option<usize>,
}

fn output(expr: &Expr, input: &LogicalPlan, outputs: &[Output]) -> Option<Output> {
    match unalias(expr) {
        Expr::Column(c) => outputs
            .get(input.schema().index_of_column(c).ok()?)
            .copied(),
        Expr::Literal(_, _) => Some(Output::Other),
        _ => None,
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Discovery {
    DuplicateKeys,
    FooterMinima,
    Frequency,
    TextFrequency,
}

fn analyze(plan: &LogicalPlan, depth: usize, rule: Discovery) -> Option<Analysis> {
    if depth > 32 {
        return None;
    }
    match plan {
        LogicalPlan::Aggregate(a) => {
            if !(1..=2).contains(&a.group_expr.len())
                || a.aggr_expr.is_empty()
                || a.aggr_expr.len() > 8
                || !safe_input(&a.input, 0)
            {
                return None;
            }
            if matches!(rule, Discovery::FooterMinima | Discovery::Frequency)
                && !matches!(a.input.as_ref(), LogicalPlan::TableScan(scan) if scan.filters.is_empty())
            {
                return None;
            }
            if matches!(rule, Discovery::Frequency | Discovery::TextFrequency)
                && (a.group_expr.len() != 2 || a.aggr_expr.len() != 1)
            {
                return None;
            }
            let mut keys = Vec::new();
            let mut text_key = None;
            for (i, e) in a.group_expr.iter().enumerate() {
                let Expr::Column(c) = unalias(e) else {
                    return None;
                };
                let dtype = a
                    .input
                    .schema()
                    .field(a.input.schema().index_of_column(c).ok()?)
                    .data_type();
                if rule == Discovery::TextFrequency {
                    match dtype {
                        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
                            if text_key.is_none() =>
                        {
                            text_key = Some(c.clone())
                        }
                        DataType::Int16 | DataType::Int32 | DataType::Int64 => (),
                        _ => return None,
                    }
                } else if !(dtype == &DataType::Int64
                    || i == 1
                        && (dtype == &DataType::Int32
                            || rule != Discovery::DuplicateKeys
                                && matches!(
                                    dtype,
                                    DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
                                )))
                {
                    return None;
                }
                keys.push(c.clone());
            }
            let mut outputs = (0..keys.len()).map(Output::Key).collect::<Vec<_>>();
            for e in &a.aggr_expr {
                let Expr::AggregateFunction(f) = unalias(e) else {
                    return None;
                };
                let p = &f.params;
                if p.distinct
                    || p.filter.is_some()
                    || !p.order_by.is_empty()
                    || p.null_treatment.is_some()
                    || p.args.len() != 1
                {
                    return None;
                }
                if f.func.inner().downcast_ref::<Count>().is_some() {
                    let Expr::Literal(v, _) = unalias(&p.args[0]) else {
                        return None;
                    };
                    if v.is_null() {
                        return None;
                    }
                    outputs.push(Output::Count);
                } else if rule != Discovery::DuplicateKeys {
                    return None;
                } else if f.func.inner().downcast_ref::<Sum>().is_some()
                    || f.func.inner().downcast_ref::<Avg>().is_some()
                {
                    // DataFusion coerces integer AVG to Float64 and narrower
                    // integer SUM to Int64. Admit only those direct-column
                    // coercions, preserving the actual cast in the aggregate.
                    let argument = match unalias(&p.args[0]) {
                        Expr::Cast(c)
                            if (f.func.inner().downcast_ref::<Avg>().is_some()
                                && c.field.data_type() == &DataType::Float64)
                                || (f.func.inner().downcast_ref::<Sum>().is_some()
                                    && c.field.data_type() == &DataType::Int64) =>
                        {
                            unalias(&c.expr)
                        }
                        other => other,
                    };
                    let Expr::Column(c) = argument else {
                        return None;
                    };
                    if !matches!(
                        a.input
                            .schema()
                            .field(a.input.schema().index_of_column(c).ok()?)
                            .data_type(),
                        DataType::Int16 | DataType::Int32 | DataType::Int64
                    ) {
                        return None;
                    }
                    outputs.push(Output::Other);
                } else {
                    return None;
                }
            }
            Some(Analysis {
                input: a.input.as_ref().clone(),
                key: if rule == Discovery::TextFrequency {
                    text_key?
                } else {
                    keys[0].clone()
                },
                output: outputs,
                sorted: false,
                limit: None,
            })
        }
        // A relation alias changes column qualification, not output positions
        // or rows. Parent projections resolve against the aliased schema.
        LogicalPlan::SubqueryAlias(a) => analyze(&a.input, depth + 1, rule),
        LogicalPlan::Projection(p) => {
            let mut a = analyze(&p.input, depth + 1, rule)?;
            a.output = p
                .expr
                .iter()
                .map(|e| output(e, &p.input, &a.output))
                .collect::<Option<_>>()?;
            Some(a)
        }
        LogicalPlan::Sort(s) => {
            let mut a = analyze(&s.input, depth + 1, rule)?;
            if a.sorted || a.limit.is_some() || s.expr.is_empty() || s.expr.len() > 16 {
                return None;
            }
            let first = &s.expr[0];
            if rule == Discovery::FooterMinima {
                if !first.asc
                    || first.nulls_first
                    || output(&first.expr, &s.input, &a.output)? != Output::Key(0)
                {
                    return None;
                }
                for e in s.expr.iter().skip(1) {
                    output(&e.expr, &s.input, &a.output)?;
                }
                a.sorted = true;
                a.limit = s.fetch;
                return Some(a);
            }
            if first.asc || output(&first.expr, &s.input, &a.output)? != Output::Count {
                return None;
            }
            if let Some(second) = s.expr.get(1) {
                // Every repeated primary key and every null primary key is
                // retained. Among omitted rows, primary keys are unique and
                // count=1. Ascending primary-key order therefore proves that
                // the retained smallest N singletons dominate omitted ones.
                // Null placement cannot change this proof, and later direct
                // output tie-breakers cannot distinguish equal singleton keys.
                let tie = output(&second.expr, &s.input, &a.output)?;
                if rule != Discovery::TextFrequency && (!second.asc || tie != Output::Key(0)) {
                    return None;
                }
                for e in s.expr.iter().skip(2) {
                    output(&e.expr, &s.input, &a.output)?;
                }
            }
            a.sorted = true;
            a.limit = s.fetch;
            Some(a)
        }
        LogicalPlan::Limit(l) => {
            use datafusion::logical_expr::logical_plan::{FetchType, SkipType};
            if !matches!(l.get_skip_type().ok()?, SkipType::Literal(0)) {
                return None;
            }
            let FetchType::Literal(Some(n)) = l.get_fetch_type().ok()? else {
                return None;
            };
            let mut a = analyze(&l.input, depth + 1, rule)?;
            // With no ORDER BY any K complete groups satisfy LIMIT. A later
            // sort across this limit cannot supply an ordering for discovery.
            if !a.sorted && rule != Discovery::FooterMinima {
                return None;
            }
            a.limit = Some(a.limit.map_or(n, |old| old.min(n)));
            Some(a)
        }
        _ => None,
    }
}

pub fn candidate(plan: &LogicalPlan) -> Option<Candidate> {
    let a = analyze(plan, 0, Discovery::DuplicateKeys)?;
    let limit = a.limit?;
    if !a.sorted || !(1..=1024).contains(&limit) {
        return None;
    }
    Some(Candidate {
        original: plan.clone(),
        input: a.input,
        key: a.key,
        limit,
    })
}

pub fn key_order_candidate(plan: &LogicalPlan) -> Option<Candidate> {
    let a = analyze(plan, 0, Discovery::FooterMinima)?;
    let limit = a.limit?;
    if !(1..=64).contains(&limit) {
        return None;
    }
    Some(Candidate {
        original: plan.clone(),
        input: a.input,
        key: a.key,
        limit,
    })
}

/// Count output is located by lineage through projections and relation aliases.
pub(crate) fn frequency_candidate(plan: &LogicalPlan) -> Option<(Candidate, usize)> {
    ranked_count(plan, Discovery::Frequency)
}

pub(crate) fn text_frequency_candidate(plan: &LogicalPlan) -> Option<(Candidate, usize)> {
    ranked_count(plan, Discovery::TextFrequency)
}

fn ranked_count(plan: &LogicalPlan, rule: Discovery) -> Option<(Candidate, usize)> {
    let a = analyze(plan, 0, rule)?;
    let limit = a.limit?;
    if !a.sorted || !(1..=32).contains(&limit) {
        return None;
    }
    let count_column = a.output.iter().position(|v| *v == Output::Count)?;
    Some((
        Candidate {
            original: plan.clone(),
            input: a.input,
            key: a.key,
            limit,
        },
        count_column,
    ))
}
