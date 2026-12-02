//! Partition-local sketches followed by exact counting against their union.
//! The caller supplies the admitted, snapshot-owned key projection.
use super::*;
use tokio::task::JoinSet;

struct Sketch {
    candidates: Candidates<ahash::RandomState>,
    _reservation: MemoryReservation,
}

// Failure must release every worker's streams and reservations before fallback.
async fn stop<T: 'static>(tasks: &mut JoinSet<T>) {
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
}

pub(super) async fn execute(
    ctx: &SessionContext,
    plan: &plan::Candidate,
    options: Options,
) -> Result<Outcome, Error> {
    let limit = plan.limit;
    let capacity = options.capacity;
    let bound = Candidates::<ahash::RandomState>::allocation_bound(capacity)
        .ok_or("invalid candidate capacity")?;
    let bits = options.fingerprint_bits;
    if bits > 64 {
        return Err("fingerprint bits must be <=64".into());
    }
    let mask = if bits == 64 {
        u64::MAX
    } else {
        (1u64 << bits) - 1
    };
    let pool = ctx.runtime_env().memory_pool.clone();
    // Bounded worker/result vector bookkeeping; table and string allocations
    // have separate reservations. This is not an executor-wide RSS limit.
    let mut bookkeeping = MemoryConsumer::new("URL partition bookkeeping").register(&pool);
    if bookkeeping.try_grow(16384).is_err() {
        return Ok(fallback("partition bookkeeping reservation failed"));
    }
    let started = Instant::now();
    let streams = datafusion::dataframe::DataFrame::new(ctx.state(), plan.input.clone())
        .execute_stream_partitioned()
        .await?;
    let partitions = streams.len();
    if partitions == 0 || partitions > 64 {
        return Ok(fallback("unsupported partition count"));
    }
    let mut tasks = JoinSet::new();
    for mut stream in streams {
        let pool = pool.clone();
        tasks.spawn(async move {
            let mut reservation = MemoryConsumer::new("URL partition sketch").register(&pool);
            if reservation.try_grow(bound).is_err() {
                return Ok(None);
            }
            let mut candidates =
                Candidates::with_hasher(capacity, ahash::RandomState::with_seeds(5, 6, 7, 8))?;
            let hash = ahash::RandomState::with_seeds(1, 2, 3, 4);
            while let Some(batch) = stream.next().await {
                let batch = batch?;
                let values = Strings::new(batch.column(0))?;
                for i in 0..batch.num_rows() {
                    candidates.observe(hash.hash_one(values.get(i)) & mask)?;
                }
                tokio::task::yield_now().await;
            }
            Ok::<_, Error>(Some(Sketch {
                candidates,
                _reservation: reservation,
            }))
        });
    }
    let mut sketches = Vec::with_capacity(partitions);
    while let Some(result) = tasks.join_next().await {
        match result {
            Ok(Ok(Some(sketch))) => sketches.push(sketch),
            Ok(Ok(None)) => {
                stop(&mut tasks).await;
                return Ok(fallback("partition sketch reservation failed"));
            }
            Ok(Err(e)) => {
                stop(&mut tasks).await;
                return Err(e);
            }
            Err(e) => {
                stop(&mut tasks).await;
                return Err(e.into());
            }
        }
    }
    let input_rows = sketches
        .iter()
        .try_fold(0u64, |n, s| n.checked_add(s.candidates.rows()))
        .ok_or("row count overflow")?;
    // A globally omitted fingerprint is absent in every local sketch, so its
    // full frequency cannot exceed the SUM of local omission bounds.
    let exclusion = sketches
        .iter()
        .try_fold(0u64, |n, s| n.checked_add(s.candidates.exclusion_bound()))
        .ok_or("exclusion overflow")?;
    let first_ms = started.elapsed().as_secs_f64() * 1000.0;
    let started = Instant::now();
    let sketches = Arc::new(sketches);
    let streams = datafusion::dataframe::DataFrame::new(ctx.state(), plan.input.clone())
        .execute_stream_partitioned()
        .await?;
    if streams.len() != partitions {
        return Err("immutable input partition count changed".into());
    }
    let mut tasks = JoinSet::new();
    for mut stream in streams {
        let sketches = sketches.clone();
        let pool = pool.clone();
        tasks.spawn(async move {
            let hash = ahash::RandomState::with_seeds(1, 2, 3, 4);
            let mut exact = Exact::new(&pool);
            let mut rows = 0u64;
            while let Some(batch) = stream.next().await {
                let batch = batch?;
                rows = rows
                    .checked_add(batch.num_rows() as u64)
                    .ok_or("row count overflow")?;
                let values = Strings::new(batch.column(0))?;
                for i in 0..batch.num_rows() {
                    let key = values.get(i);
                    let fp = hash.hash_one(key) & mask;
                    // Every partition must count against the GLOBAL union.
                    if sketches.iter().any(|s| s.candidates.contains(fp)) && !exact.add(key)? {
                        return Ok(None);
                    }
                }
                tokio::task::yield_now().await;
            }
            Ok::<_, Error>(Some((exact, rows)))
        });
    }
    let mut exact = Exact::new(&pool);
    let mut second_rows = 0u64;
    let mut worker_peaks = 0usize;
    while let Some(result) = tasks.join_next().await {
        let (part, rows) = match result {
            Ok(Ok(Some(pair))) => pair,
            Ok(Ok(None)) => {
                stop(&mut tasks).await;
                return Ok(fallback("partition exact reservation failed"));
            }
            Ok(Err(e)) => {
                stop(&mut tasks).await;
                return Err(e);
            }
            Err(e) => {
                stop(&mut tasks).await;
                return Err(e.into());
            }
        };
        // All bounded input cardinalities fit u64; still keep checked counters.
        let merged = (|| -> Result<bool, Error> {
            second_rows = second_rows.checked_add(rows).ok_or("row count overflow")?;
            worker_peaks = worker_peaks
                .checked_add(part.peak)
                .ok_or("memory bound overflow")?;
            if !exact.add_count(None, part.nulls)? {
                return Ok(false);
            }
            for (key, count) in &part.values {
                if !exact.add_count(Some(key), *count)? {
                    return Ok(false);
                }
            }
            Ok(true)
        })();
        match merged {
            Ok(true) => {}
            Ok(false) => {
                stop(&mut tasks).await;
                return Ok(fallback("partition merge reservation failed"));
            }
            Err(e) => {
                stop(&mut tasks).await;
                return Err(e);
            }
        }
    }
    if second_rows != input_rows {
        return Err("immutable input row count changed".into());
    }
    let groups = exact.values.len() + usize::from(exact.nulls > 0);
    let mut output = MemoryConsumer::new("URL partition ranking and output").register(&pool);
    let bytes = groups
        .checked_mul(std::mem::size_of::<(Option<&str>, u64)>())
        .ok_or("ranking size overflow")?;
    if output.try_grow(bytes).is_err() {
        return Ok(fallback("ranking reservation failed"));
    }
    let mut ranked = Vec::new();
    if ranked.try_reserve_exact(groups).is_err() {
        return Ok(fallback("ranking allocation failed"));
    }
    ranked.extend(exact.values.iter().map(|(s, n)| (Some(s.as_str()), *n)));
    if exact.nulls > 0 {
        ranked.push((None, exact.nulls));
    }
    ranked.sort_unstable_by(|(a, na), (b, nb)| nb.cmp(na).then(a.cmp(b)));
    let Some((_, kth)) = ranked.get(limit - 1) else {
        return Ok(fallback("fewer candidates than requested groups"));
    };
    if *kth <= exclusion {
        return Ok(fallback("top-K not certified above exclusion bound"));
    }
    let rendered = plan.render(&ranked, &mut output);
    let Some(rows) = rendered else {
        return Ok(fallback("output reservation failed"));
    };
    Ok(Outcome {
        rows: Some(rows),
        profile: json!({"used":true,"passes":2,"parallel_partitions":partitions,
        "first_pass_ms":first_ms,"second_pass_and_rank_ms":started.elapsed().as_secs_f64()*1000.0,
        "input_rows":input_rows,"exclusion_bound":exclusion,"kth_exact_count":kth,"exact_groups":groups,
        "fingerprint_bits":bits,"state_peak_reserved_bytes_upper_bound":bookkeeping.size()+partitions*bound+worker_peaks+exact.peak+output.size()}),
    })
}
