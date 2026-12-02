//! Verify a restricted top-K with an upper bound on all omitted groups.
use super::Error;
use datafusion::{
    arrow::array::Int64Array, execution::memory_pool::MemoryReservation, logical_expr::LogicalPlan,
    prelude::SessionContext,
};

pub(crate) async fn rows(
    ctx: &SessionContext,
    filtered: LogicalPlan,
    count_column: usize,
    limit: usize,
    upper: u64,
    memory: &mut MemoryReservation,
) -> Result<Option<serde_json::Value>, Error> {
    let batches = match ctx.execute_logical_plan(filtered).await?.collect().await {
        Ok(batches) => batches,
        Err(err)
            if matches!(
                err.find_root(),
                datafusion::common::DataFusionError::ResourcesExhausted(_)
            ) =>
        {
            return Ok(None);
        }
        Err(err) => return Err(err.into()),
    };
    if batches.iter().map(|b| b.num_rows()).sum::<usize>() != limit {
        return Ok(None);
    }
    // Strict inequality covers all secondary ordering, including ties and NULLs.
    for batch in &batches {
        let Some(counts) = batch
            .column(count_column)
            .as_any()
            .downcast_ref::<Int64Array>()
        else {
            return Ok(None);
        };
        if !counts
            .iter()
            .all(|n| n.is_some_and(|v| v >= 0 && v as u64 > upper))
        {
            return Ok(None);
        }
        if memory
            .try_grow(batch.get_array_memory_size().saturating_mul(4))
            .is_err()
        {
            return Ok(None);
        }
    }
    let mut writer = arrow_json::ArrayWriter::new(Vec::new());
    writer.write_batches(&batches.iter().collect::<Vec<_>>())?;
    writer.finish()?;
    Ok(Some(serde_json::from_slice(&writer.into_inner())?))
}
