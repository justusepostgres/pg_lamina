//! File-local representation under a shared filter and unchanged downstream query.
use datafusion::datasource::{
    file_format::options::ReadOptions,
    listing::{ListingTable, ListingTableConfig, ListingTableUrl},
};
use datafusion::{
    arrow::datatypes::{DataType, Schema},
    common::tree_node::{Transformed, TreeNode, TreeNodeRecursion},
    dataframe::DataFrame,
    logical_expr::{Expr, LogicalPlan, ScalarUDF},
    parquet::file::metadata::ParquetMetaData,
    prelude::*,
};
use std::{collections::BTreeMap, sync::Arc};
type Error = Box<dyn std::error::Error + Send + Sync>;
pub async fn prepare(
    ctx: &SessionContext,
    original: LogicalPlan,
    files: &[String],
    metadata: &[Arc<ParquetMetaData>],
    source_schema: &Arc<Schema>,
    udf: Arc<ScalarUDF>,
) -> Result<(LogicalPlan, usize), Error> {
    let wanted = super::columns::select(&original);
    if wanted.is_empty() {
        return Ok((original, 0));
    }
    let mut filters = Vec::new();
    original.apply(|node| {
        if let LogicalPlan::Filter(f) = node {
            filters.push(f.clone())
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if filters.len() != 1 {
        return Ok((original, 0));
    }
    let target = filters.pop().unwrap();
    let LogicalPlan::TableScan(scan) = target.input.as_ref() else {
        return Ok((original, 0));
    };
    if !scan.filters.is_empty() || scan.fetch.is_some() {
        return Ok((original, 0));
    }
    let table = scan.table_name.to_string();
    let predicate = target
        .predicate
        .clone()
        .transform_up(|node| {
            Ok(if let Expr::Column(mut c) = node {
                c.relation = None;
                Transformed::yes(Expr::Column(c))
            } else {
                Transformed::no(node)
            })
        })?
        .data;
    if files.len() != metadata.len() {
        return Err("metadata/file count mismatch".into());
    }
    let eligible = metadata
        .iter()
        .map(|m| {
            wanted
                .iter()
                .filter(|name| super::admission::admits(m, name))
                .cloned()
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let admitted = eligible.iter().filter(|v| !v.is_empty()).count();
    if admitted == 0 {
        return Ok((original, 0));
    }
    let mut union: Option<DataFrame> = None;
    let mut groups: BTreeMap<Vec<String>, Vec<String>> = BTreeMap::new();
    for (path, encoded) in files.iter().zip(&eligible) {
        groups
            .entry(encoded.clone())
            .or_default()
            .push(path.clone());
    }
    for (i, (encoded, paths)) in groups.iter().enumerate() {
        let schema = Arc::new(Schema::new(
            source_schema
                .fields()
                .iter()
                .map(|f| {
                    let kind = if encoded.contains(f.name()) {
                        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
                    } else if matches!(f.data_type(), DataType::Utf8 | DataType::LargeUtf8) {
                        DataType::Utf8View
                    } else {
                        f.data_type().clone()
                    };
                    Arc::new(f.as_ref().clone().with_data_type(kind))
                })
                .collect::<Vec<_>>(),
        ));
        let name = format!("__dictionary_part_{i}");
        ctx.deregister_table(&name)?;
        let urls = paths
            .iter()
            .map(|p| ListingTableUrl::parse(p.as_str()).map_err(Error::from))
            .collect::<Result<Vec<_>, Error>>()?;
        let mut config = ctx.copied_config();
        config
            .options_mut()
            .execution
            .parquet
            .schema_force_view_types = false;
        let options =
            ParquetReadOptions::default().to_listing_options(&config, ctx.copied_table_options());
        let config = ListingTableConfig::new_with_multi_paths(urls)
            .with_listing_options(options)
            .with_schema(schema.clone());
        ctx.register_table(&name, Arc::new(ListingTable::try_new(config)?))?;
        let branch = ctx.table(&name).await?.filter(predicate.clone())?;
        let (state, plan) = branch.into_parts();
        let branch = DataFrame::new(
            state,
            super::rewrite::predicates(plan, encoded, udf.clone())?,
        );
        // These columns have been proven unused outside the filter. Keeping them out
        // of the union avoids converting dictionary codes back into row strings.
        let output = schema
            .fields()
            .iter()
            .filter(|f| !wanted.contains(f.name()))
            .map(|f| col(f.name()))
            .collect::<Vec<_>>();
        let branch = branch.select(output)?;
        union = Some(match union {
            None => branch,
            Some(acc) => acc.union(branch)?,
        });
    }
    let replacement = union.ok_or("no input files")?.alias(&table)?.into_parts().1;
    let plan = original
        .transform_up(|node| {
            if let LogicalPlan::Filter(f) = &node {
                if f == &target {
                    return Ok(Transformed::yes(replacement.clone()));
                }
            }
            Ok(Transformed::no(node))
        })?
        .data;
    Ok((plan, admitted))
}
