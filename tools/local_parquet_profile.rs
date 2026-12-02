//! Diagnostic: the production engine configuration over exported, identical files.
#[path = "../src/regex_reuse.rs"]
mod regex_reuse;
use datafusion::{
    datasource::listing::{ListingTable, ListingTableConfig, ListingTableUrl},
    execution::{
        cache::{cache_manager::CacheManagerConfig, default_cache::DefaultCache},
        memory_pool::GreedyMemoryPool,
        options::ReadOptions,
        runtime_env::RuntimeEnvBuilder,
    },
    prelude::*,
};
use serde_json::{json, Value};
use std::{
    io::{self, BufRead, Write},
    sync::Arc,
    time::Instant,
};
type Error = Box<dyn std::error::Error + Send + Sync>;
fn main() -> Result<(), Error> {
    let path = std::env::args()
        .nth(1)
        .ok_or("expected exported Parquet directory")?;
    let metadata = Arc::new(DefaultCache::new(32 * 1024 * 1024));
    let statistics = Arc::new(DefaultCache::new(8 * 1024 * 1024));
    // Deliberately recreate the runtime/session per request, as the extension does.
    for line in io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line?)?;
        let sql = request["sql"].as_str().ok_or("missing sql")?;
        let start = Instant::now();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()?;
        let result: Result<Value, Error> = rt.block_on(async {
            let started = Instant::now();
            let env = RuntimeEnvBuilder::new()
                .with_cache_manager(CacheManagerConfig::default().with_file_metadata_cache(Some(metadata.clone())).with_metadata_cache_limit(32 * 1024 * 1024))
                .with_memory_pool(Arc::new(GreedyMemoryPool::new(256 * 1024 * 1024))).build()?;
            let mut config = SessionConfig::new().with_target_partitions(4).with_batch_size(32768);
            config.options_mut().execution.split_file_groups_by_statistics = true;
            config.options_mut().execution.parquet.skip_metadata = false;
            config.options_mut().execution.parquet.pushdown_filters = true;
            config.options_mut().execution.parquet.reorder_filters = true;
            let ctx = SessionContext::new_with_config_rt(config, Arc::new(env));
            ctx.register_udf(datafusion::logical_expr::ScalarUDF::from(regex_reuse::RepeatedRegexpReplace::default()));
            let url = ListingTableUrl::parse(&path)?;
            let mut options = ParquetReadOptions::default().to_listing_options(&ctx.copied_config(), ctx.copied_table_options());
            let schema = options.infer_schema(&ctx.state(), &url).await?;
            if let Some(encoded) = schema.metadata().get("pg_analytics.sort_columns.v1") {
                let keys: Vec<String> = serde_json::from_str(encoded)?;
                options = options.with_file_sort_order(vec![keys.into_iter().map(|k| col(k).sort(true, false)).collect()]);
            }
            let table = ListingTable::try_new(ListingTableConfig::new(url).with_listing_options(options).with_schema(schema))?.with_cache(Some(statistics.clone()));
            ctx.register_table("hits", Arc::new(table))?;
            let setup = started.elapsed().as_secs_f64()*1000.0;
            let started = Instant::now();
            let df = ctx.sql(sql).await?.limit(0, Some(10001))?;
            let logical = started.elapsed().as_secs_f64()*1000.0;
            let started = Instant::now();
            let plan = df.create_physical_plan().await?;
            let column_count = plan.schema().fields().len();
            let physical = started.elapsed().as_secs_f64()*1000.0;
            let started = Instant::now();
            let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await?;
            let execute = started.elapsed().as_secs_f64()*1000.0;
            let started = Instant::now();
            let mut writer = arrow_json::ArrayWriter::new(Vec::new());
            writer.write_batches(&batches.iter().collect::<Vec<_>>())?;
            writer.finish()?;
            let rows: Value = serde_json::from_slice(&writer.into_inner())?;
            Ok(json!({"rows":rows,"column_count":column_count,"phases_ms":{"setup":setup,"logical_plan":logical,"physical_plan":physical,"execute":execute,"serialize":started.elapsed().as_secs_f64()*1000.0}}))
        });
        drop(rt);
        let output = match result {
            Ok(mut value) => {
                value["elapsed_ms"] = json!(start.elapsed().as_secs_f64() * 1000.0);
                value
            }
            Err(error) => json!({"error":error.to_string()}),
        };
        println!("{}", output);
        io::stdout().flush()?;
    }
    Ok(())
}
