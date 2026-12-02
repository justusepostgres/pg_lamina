#[path = "../../experiments/datafusion55/src/heavy_hitter_candidates.rs"]
mod heavy_hitter_candidates;
#[path = "../../experiments/datafusion55/src/initial_url_keys.rs"]
mod initial_url_keys;
#[path = "../../src/top_count/mod.rs"]
mod top_count;
#[path = "../../experiments/datafusion55/src/url_top_count.rs"]
mod url_top_count;
use arrow::{
    array::{ArrayRef, LargeStringArray, StringArray, StringViewArray},
    datatypes::{Field, Schema},
    record_batch::RecordBatch,
};
use datafusion::{
    datasource::MemTable,
    execution::{
        memory_pool::{GreedyMemoryPool, MemoryPool},
        runtime_env::RuntimeEnvBuilder,
    },
    prelude::{SessionConfig, SessionContext},
};
use serde_json::{Value, json};
use std::sync::Arc;
const SQL: &str = "SELECT \"url\", COUNT(*) AS c FROM hits GROUP BY \"url\" ORDER BY c DESC, \"url\" ASC NULLS FIRST LIMIT 3";
fn context(
    values: &[Option<String>],
    kind: u8,
    budget: usize,
) -> (SessionContext, Arc<dyn MemoryPool>) {
    partitioned_context(values, kind, budget, false)
}
fn partitioned_context(
    values: &[Option<String>],
    kind: u8,
    budget: usize,
    partitioned: bool,
) -> (SessionContext, Arc<dyn MemoryPool>) {
    let array: ArrayRef = match kind {
        0 => Arc::new(StringArray::from_iter(values.iter().map(|v| v.as_deref()))),
        1 => Arc::new(LargeStringArray::from_iter(
            values.iter().map(|v| v.as_deref()),
        )),
        _ => Arc::new(StringViewArray::from_iter(
            values.iter().map(|v| v.as_deref()),
        )),
    };
    let schema = Arc::new(Schema::new(vec![Field::new(
        "url",
        array.data_type().clone(),
        true,
    )]));
    let batch = RecordBatch::try_new(schema.clone(), vec![array]).unwrap();
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(budget));
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(pool.clone())
        .build()
        .unwrap();
    let ctx = SessionContext::new_with_config_rt(
        SessionConfig::new().with_target_partitions(2),
        Arc::new(runtime),
    );
    ctx.register_table(
        "hits",
        Arc::new(
            MemTable::try_new(
                schema,
                if partitioned {
                    let n = batch.num_rows();
                    vec![
                        vec![],
                        vec![batch.slice(0, n / 7)],
                        vec![batch.slice(n / 7, n / 2 - n / 7)],
                        vec![batch.slice(n / 2, n - n / 2)],
                    ]
                } else {
                    vec![vec![batch]]
                },
            )
            .unwrap(),
        ),
    )
    .unwrap();
    (ctx, pool)
}
async fn baseline(ctx: &SessionContext, sql: &str) -> Value {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let mut writer = arrow_json::ArrayWriter::new(Vec::new());
    writer
        .write_batches(&batches.iter().collect::<Vec<_>>())
        .unwrap();
    writer.finish().unwrap();
    serde_json::from_slice(&writer.into_inner()).unwrap()
}
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut values = vec![None; 80];
    values.extend(vec![Some("quoted'中文".to_owned()); 60]);
    values.extend(vec![Some("second".to_owned()); 40]);
    values.extend((0..30).map(|i| Some(format!("rare-{i}"))));
    let mut checks = 0;
    for kind in 0..3 {
        let (ctx, pool) = context(&values, kind, 64 * 1024 * 1024);
        let expected = baseline(&ctx, SQL).await;
        for single in [false, true] {
            for bits in [0, 1, 64] {
                let r=url_top_count::execute(&ctx,SQL,&json!({"url_top_count":true,"url_candidate_capacity":4,"url_fingerprint_bits":bits,"url_single_pass":single})).await?;
                assert_eq!(r.profile["used"], true, "{r:?}", r = r.profile);
                assert_eq!(r.rows.as_ref().unwrap(), &expected);
                assert_eq!(
                    r.profile["passes"],
                    if single && bits == 64 { 1 } else { 2 }
                );
                assert!(
                    r.profile["kth_exact_count"].as_u64().unwrap()
                        > r.profile["exclusion_bound"].as_u64().unwrap()
                );
                drop(r);
                assert_eq!(pool.reserved(), 0, "reservations leaked");
                checks += 1;
            }
        }
    }
    let (ctx, pool) = context(&values, 2, 64 * 1024 * 1024);
    let constant = SQL.replacen("SELECT ", "SELECT 1 AS one, ", 1);
    let r = url_top_count::execute(
        &ctx,
        &constant,
        &json!({"url_top_count":true,"url_candidate_capacity":4}),
    )
    .await?;
    assert_eq!(r.rows.as_ref().unwrap(), &baseline(&ctx, &constant).await);
    drop(r);
    assert_eq!(pool.reserved(), 0);
    checks += 1;
    let (ctx, pool) = context(&values, 2, 32 * 1024);
    let r = url_top_count::execute(
        &ctx,
        SQL,
        &json!({"url_top_count":true,"url_candidate_capacity":65536}),
    )
    .await?;
    assert!(r.rows.is_none());
    assert_eq!(r.profile["reason"], "candidate reservation failed");
    drop(r);
    assert_eq!(pool.reserved(), 0);
    checks += 1;
    let many: Vec<_> = (0..10000)
        .map(|i| Some(format!("{i}-{}", "x".repeat(200))))
        .collect();
    let (ctx, pool) = context(&many, 2, 128 * 1024);
    let r = url_top_count::execute(
        &ctx,
        SQL,
        &json!({"url_top_count":true,"url_candidate_capacity":4,"url_fingerprint_bits":0}),
    )
    .await?;
    assert!(r.rows.is_none());
    assert_eq!(r.profile["reason"], "exact candidate reservation failed");
    drop(r);
    assert_eq!(pool.reserved(), 0);
    checks += 1;
    let unique: Vec<_> = (0..4).map(|i| Some(i.to_string())).collect();
    let (ctx, pool) = context(&unique, 2, 1024 * 1024);
    let r = url_top_count::execute(
        &ctx,
        &SQL.replace("LIMIT 3", "LIMIT 1"),
        &json!({"url_top_count":true,"url_candidate_capacity":2}),
    )
    .await?;
    assert!(r.rows.is_none());
    assert_eq!(
        r.profile["reason"],
        "top-K not certified above exclusion bound"
    );
    drop(r);
    assert_eq!(pool.reserved(), 0);
    checks += 1;
    let one = SQL.replace("LIMIT 3", "LIMIT 1");
    // A dominant group first seen after decrements must use the second pass.
    let mut late: Vec<_> = ["a", "b", "c", "d"]
        .into_iter()
        .map(|s| Some(s.to_owned()))
        .collect();
    late.extend(vec![Some("late".to_owned()); 100]);
    // An exact count tying an uncertain upper bound cannot certify the answer.
    let tied: Vec<_> = ["a", "a", "b", "c", "d"]
        .into_iter()
        .map(|s| Some(s.to_owned()))
        .collect();
    for input in [&late, &tied] {
        let (ctx, pool) = context(input, 2, 1024 * 1024);
        let r = url_top_count::execute(
            &ctx,
            &one,
            &json!({"url_top_count":true,"url_single_pass":true,"url_candidate_capacity":2}),
        )
        .await?;
        assert_eq!(r.profile["passes"], 2);
        assert_eq!(r.rows.as_ref().unwrap(), &baseline(&ctx, &one).await);
        drop(r);
        assert_eq!(pool.reserved(), 0);
        checks += 1;
    }
    for witness_budget in [0, 4608] {
        let (ctx, pool) = context(&values, 2, 1024 * 1024);
        let r = url_top_count::execute(&ctx,SQL,&json!({"url_top_count":true,"url_single_pass":true,"url_candidate_capacity":4,"url_initial_keys_bytes":witness_budget})).await?;
        assert_eq!(r.profile["passes"], 2);
        assert_eq!(r.rows.as_ref().unwrap(), &baseline(&ctx, SQL).await);
        drop(r);
        assert_eq!(pool.reserved(), 0);
        checks += 1;
    }
    for kind in 0..3 {
        let (ctx, pool) = partitioned_context(&values, kind, 64 * 1024 * 1024, true);
        let expected = baseline(&ctx, SQL).await;
        for bits in [0, 1, 64] {
            let r = url_top_count::execute(&ctx,SQL,&json!({"url_top_count":true,"url_parallel":true,"url_candidate_capacity":4,"url_fingerprint_bits":bits})).await?;
            assert_eq!(r.rows.as_ref(), Some(&expected), "{}", r.profile);
            assert!(r.profile["parallel_partitions"].as_u64().unwrap() >= 2);
            assert_eq!(r.profile["passes"], 2);
            drop(r);
            assert_eq!(pool.reserved(), 0, "parallel reservations leaked");
            checks += 1;
        }
    }
    // Failure at bookkeeping, sketches, and exact counting must drain workers.
    for budget in [0, 16384, 128 * 1024] {
        let (ctx, pool) = partitioned_context(&many, 2, budget, true);
        let r=url_top_count::execute(&ctx,SQL,&json!({"url_top_count":true,"url_parallel":true,"url_candidate_capacity":4,"url_fingerprint_bits":0})).await?;
        assert!(r.rows.is_none(), "unexpected admission: {}", r.profile);
        drop(r);
        assert_eq!(
            pool.reserved(),
            0,
            "failed parallel execution leaked reservations"
        );
        checks += 1;
    }
    // Plan-driven admission must preserve aliases, constants and output order,
    // and read the registered provider rather than the old hard-coded table.
    for kind in 0..3 {
        let (ctx, pool) = partitioned_context(&values, kind, 64 * 1024 * 1024, true);
        let batches = ctx.table("hits").await?.collect().await?;
        let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches)?;
        ctx.register_batch(
            "events",
            RecordBatch::try_from_iter(vec![("category", batch.column(0).clone())])?,
        )?;
        for bits in [0, 1, 64] {
            for sql in [
                "select category as key_name, count(*) as total from events group by category order by total desc, key_name asc nulls first limit 3",
                "SELECT 7 AS marker, count(1) AS total, category AS key_name FROM events GROUP BY category ORDER BY total DESC, key_name ASC NULLS FIRST LIMIT 3",
                "SELECT NULL AS absent, 'quoted 中文' AS label, category, count(*) AS n FROM events GROUP BY category ORDER BY n DESC, category ASC NULLS FIRST LIMIT 3",
            ] {
                let expected = baseline(&ctx, sql).await;
                let r = url_top_count::execute(&ctx, sql, &json!({"generic_top_count":true,"url_candidate_capacity":4,"url_fingerprint_bits":bits})).await?;
                assert_eq!(r.profile["logical_plan_admission"], true);
                assert_eq!(r.rows.as_ref(), Some(&expected), "{}", r.profile);
                drop(r);
                assert_eq!(pool.reserved(), 0, "generic reservations leaked");
                checks += 1;
            }
        }
    }
    let (ctx, pool) = partitioned_context(&values, 2, 64 * 1024, true);
    let sql = format!(
        "SELECT '{}' AS label, url, count(*) AS n FROM hits GROUP BY url ORDER BY n DESC, url ASC NULLS FIRST LIMIT 3",
        "x".repeat(4096)
    );
    let r = url_top_count::execute(
        &ctx,
        &sql,
        &json!({"generic_top_count":true,"url_candidate_capacity":4}),
    )
    .await?;
    assert!(
        r.rows.is_none(),
        "large output should decline under the small budget"
    );
    drop(r);
    assert_eq!(pool.reserved(), 0);
    checks += 1;
    println!("{}", json!({"status":"passed","checks":checks}));
    Ok(())
}
