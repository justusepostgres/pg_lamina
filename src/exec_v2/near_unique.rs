//! `GROUP BY (c0, c1) ... ORDER BY COUNT(*) DESC LIMIT k` over one part whose `c0` is
//! nearly unique and has a duplicate index (`.dups`).
//!
//! A `c0` value outside the index occurs at most once in the part, so its row forms a
//! group of exactly one row whatever `c1` is. The groups that can beat a count of 1 all
//! have a repeated `c0`, and the index lists each repeated value with its exact granules:
//!
//! 1. scan only those granules and materialize `c1` and the aggregate inputs for rows
//!    with a repeated `c0` (found by SIMD comparison when there are at most
//!    [`simd::SMALL_TARGETS`] values, otherwise by a flat set);
//! 2. when fewer than `k` repeated-value groups pass `HAVING` (and it admits count 1),
//!    take count-1 groups from the first selected rows whose `c0` is not repeated, read
//!    in granule order until enough are found.

use ahash::AHashMap;

use crate::{
    exec_v2::{
        adaptive_chunk_size,
        filter::{decode_col, Selection},
        flat_map::FlatI64Set,
        group_by::{format_inline_num_row, InlineNumAcc, InlineNumPlan, PartCursorPool},
        plan::{GroupOutputItem, HavingPred, NativePred},
        scan::{fill_i64, having_min_count, scan_chunks, selection},
    },
    format_v2::{
        dup_index::DupIndex, index::KeyValue, raw::RawGranule, reader::PartReader, ColType,
    },
    provider_v2::V2TableDesc,
    simd,
};

/// Values of a NULL-free `I64` / `TsMicro` / `I32` granule.
fn for_each_value(raw: &RawGranule<'_>, sel: &Selection, mut f: impl FnMut(usize, i64)) {
    let rows = |n: usize, f: &mut dyn FnMut(usize)| match sel {
        Selection::All => (0..n).for_each(f),
        Selection::Rows(rs) => rs.iter().for_each(|&r| f(r as usize)),
        Selection::None => {}
    };
    match raw {
        RawGranule::I64 { bytes, rows: n, .. } | RawGranule::TsMicro { bytes, rows: n, .. } => {
            let vals = bytes.as_chunks::<8>().0;
            rows(*n, &mut |r| f(r, i64::from_le_bytes(vals[r])));
        }
        RawGranule::I32 { bytes, rows: n, .. } => {
            let vals = bytes.as_chunks::<4>().0;
            rows(*n, &mut |r| f(r, i32::from_le_bytes(vals[r]) as i64));
        }
        other => {
            let n = match other {
                RawGranule::Utf8Plain { rows, .. }
                | RawGranule::Utf8Dict { rows, .. }
                | RawGranule::Utf8Dict32 { rows, .. }
                | RawGranule::Bool { rows, .. }
                | RawGranule::I16 { rows, .. }
                | RawGranule::F64 { rows, .. }
                | RawGranule::Date32 { rows, .. } => *rows,
                _ => 0,
            };
            rows(n, &mut |r| f(r, other.get_i64(r).unwrap_or(0)));
        }
    }
}

/// A materialized row: `c0, c1` and the two aggregate inputs (`None` = NULL).
type Row = (i64, i64, Option<i64>, Option<i64>);

/// Phase 2 per-thread output.
#[derive(Default)]
struct Picked {
    dup_rows: Vec<Row>,
    singles: Vec<Row>,
}

/// Shape checks: NULL-free integer keys and a small `k`.
fn pair_topk_applies(
    desc: &V2TableDesc,
    c0: usize,
    c1: usize,
    col_types: &[ColType],
    k: usize,
) -> bool {
    let null_free = desc.parts.iter().all(|p| {
        let cols = &p.meta().columns;
        !cols[c0].has_nulls && !cols[c1].has_nulls
    });
    k > 0
        && k <= 1024
        && null_free
        && matches!(
            col_types[c0],
            ColType::I64 | ColType::TsMicro | ColType::I32
        )
}

/// `GROUP BY c0, c1` + `COUNT(*)` / inline `SUM` / `AVG` ... `ORDER BY COUNT(*) DESC LIMIT k`
/// over a single part whose NULL-free `I64` / `TsMicro` / `I32` column `c0` has a
/// duplicate index, with NULL-free `c1`. `None` (without reading any row) when not
/// applicable. Returns the exact top-`k` groups (ties arbitrary); the caller applies the
/// final order and limit. Cheap enough to try
/// before the other top-K paths, which a nearly unique key defeats.
#[allow(clippy::too_many_arguments)]
pub(super) fn run_near_unique_indexed_pair_topk(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    c0: usize,
    c1: usize,
    plan: &InlineNumPlan,
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    k: usize,
    workers: usize,
) -> Result<Option<Vec<Vec<KeyValue>>>, String> {
    let [part] = desc.parts.as_slice() else {
        return Ok(None);
    };
    if !pair_topk_applies(desc, c0, c1, col_types, k) {
        return Ok(None);
    }
    let Some(dix) = part.dup_index(c0)? else {
        return Ok(None);
    };
    let ctx = RowCtx::new(c0, c1, plan, col_types);
    run_with_dup_index(
        desc, filter, chunks, &dix, &ctx, outputs, having, k, workers,
    )
    .map(Some)
}

/// Columns and output plan shared by the phases of one query.
struct RowCtx<'a> {
    c0: usize,
    c1: usize,
    plan: &'a InlineNumPlan,
    col_types: &'a [ColType],
    slot_cols: Vec<usize>,
    /// `c0`, `c1` and the aggregate inputs, sorted and deduplicated.
    needed: Vec<usize>,
}

impl<'a> RowCtx<'a> {
    fn new(c0: usize, c1: usize, plan: &'a InlineNumPlan, col_types: &'a [ColType]) -> Self {
        let slot_cols: Vec<usize> = plan.num_slots.iter().map(|&(c, _)| c).collect();
        let mut needed = vec![c0, c1];
        needed.extend(&slot_cols);
        needed.sort_unstable();
        needed.dedup();
        Self {
            c0,
            c1,
            plan,
            col_types,
            slot_cols,
            needed,
        }
    }

    /// Materialize rows `take` (`(row, is_dup)`) of granule `g` into `out`.
    fn materialize(
        &self,
        part: &PartReader,
        pool: &mut PartCursorPool,
        g: usize,
        rows: usize,
        take: &[(usize, bool)],
        out: &mut Picked,
    ) -> Result<(), String> {
        if take.is_empty() {
            return Ok(());
        }
        let decoded = pool.load_and_decode(part, &self.needed, g, rows, self.col_types.len())?;
        let col = |c: usize| decoded[c].as_ref().unwrap();
        for &(r, is_dup) in take {
            let row: Row = (
                col(self.c0).get_i64(r).unwrap_or(0),
                col(self.c1).get_i64(r).unwrap_or(0),
                self.slot_cols.first().and_then(|&c| col(c).get_i64(r)),
                self.slot_cols.get(1).and_then(|&c| col(c).get_i64(r)),
            );
            if is_dup {
                out.dup_rows.push(row);
            } else {
                out.singles.push(row);
            }
        }
        Ok(())
    }
}

fn acc_of(acc: &mut InlineNumAcc, &(_, _, s0, s1): &Row) {
    acc.count += 1;
    if let Some(v) = s0 {
        acc.s0 += v;
        acc.c0 += 1;
    }
    if let Some(v) = s1 {
        acc.s1 += v;
        acc.c1 += 1;
    }
}

/// Groups of the repeated-value rows with `COUNT(*) >= min`.
fn aggregate_dup_rows<'r>(
    rows: impl Iterator<Item = &'r Row>,
    min: u64,
) -> Vec<((i64, i64), InlineNumAcc)> {
    let mut groups: AHashMap<(i64, i64), InlineNumAcc> = AHashMap::new();
    for row in rows {
        acc_of(groups.entry((row.0, row.1)).or_default(), row);
    }
    groups
        .into_iter()
        .filter(|(_, a)| a.count as u64 >= min)
        .collect()
}

/// Rank `groups` plus one count-1 group per row of `singles` by `COUNT(*)` descending
/// (then key), keep the best `k` and format them.
fn finish_ranked<'r>(
    mut ranked: Vec<((i64, i64), InlineNumAcc)>,
    singles: impl Iterator<Item = &'r Row>,
    k: usize,
    ctx: &RowCtx<'_>,
    outputs: &[GroupOutputItem],
) -> Vec<Vec<KeyValue>> {
    ranked.extend(singles.map(|row| {
        let mut acc = InlineNumAcc::default();
        acc_of(&mut acc, row);
        ((row.0, row.1), acc)
    }));
    ranked.sort_unstable_by(|a, b| b.1.count.cmp(&a.1.count).then(a.0.cmp(&b.0)));
    ranked.truncate(k);
    ranked
        .into_iter()
        .map(|((v0, v1), acc)| {
            format_inline_num_row(
                Some(v0),
                Some(v1),
                acc,
                ctx.c0,
                ctx.c1,
                ctx.plan,
                ctx.col_types,
                outputs,
            )
        })
        .collect()
}

/// Granules of one part per scan task.
fn granule_tasks(granules: &[usize], workers: usize) -> Vec<(usize, Vec<usize>)> {
    granules
        .chunks(adaptive_chunk_size(granules.len(), workers))
        .map(|c| (0, c.to_vec()))
        .collect()
}

/// Near-unique top-`k` of a single part from `c0`'s duplicate index `dix` (see the
/// module docs). Exact: a `c0` value outside the index occurs at most once in the part,
/// so its row is a whole group of count 1.
#[allow(clippy::too_many_arguments)]
fn run_with_dup_index(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    dix: &DupIndex,
    ctx: &RowCtx<'_>,
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    k: usize,
    workers: usize,
) -> Result<Vec<Vec<KeyValue>>, String> {
    #[cfg(test)]
    tests::DUP_INDEX_RUNS.with(|n| n.set(n.get() + 1));
    let c0 = ctx.c0;
    let num_granules = desc.parts[0].meta().granule_count as usize;
    // Granules surviving pruning: no other granule holds a selected row.
    let mut scanned: Vec<usize> = chunks.iter().flat_map(|(_, g)| g.iter().copied()).collect();
    scanned.sort_unstable();
    let mut dup_granules: Vec<usize> = Vec::new();
    for e in &dix.entries {
        for &g in &e.granules {
            if g as usize >= num_granules {
                return Err("corrupt .dups file: granule out of range".into());
            }
            dup_granules.push(g as usize);
        }
    }
    dup_granules.sort_unstable();
    dup_granules.dedup();
    dup_granules.retain(|g| scanned.binary_search(g).is_ok());
    let dups: Vec<i64> = dix.entries.iter().map(|e| e.value).collect();
    let dup_set: FlatI64Set = dups.iter().copied().collect();

    // Pass 1: exact groups of the repeated values, from their granules only.
    let picked = scan_chunks(
        desc,
        filter,
        &granule_tasks(&dup_granules, workers),
        workers,
        Picked::default,
        |out, _, part, g, pool, preds| {
            let rows = part.meta().granule_row_count(g);
            let sel = selection(part, pool, g, rows, preds)?;
            if sel.is_empty() {
                return Ok(());
            }
            let mut take: Vec<(usize, bool)> = Vec::new();
            {
                let raw = decode_col(part, &mut pool.cursors, c0, g, rows)?;
                if dups.len() <= simd::SMALL_TARGETS && matches!(sel, Selection::All) {
                    let mut vals = Vec::new();
                    fill_i64(&raw, rows, &mut vals);
                    let mut hits = Vec::new();
                    simd::find_matching_i64_small(&vals, &dups, &mut hits);
                    take.extend(hits.into_iter().map(|r| (r as usize, true)));
                } else {
                    for_each_value(&raw, &sel, |r, v| {
                        if dup_set.contains(v) {
                            take.push((r, true));
                        }
                    });
                }
            }
            ctx.materialize(part, pool, g, rows, &take, out)
        },
    )?;
    let min = having_min_count(having);
    let groups = aggregate_dup_rows(picked.iter().flat_map(|p| &p.dup_rows), min);

    // Pass 2: count-1 groups only when HAVING admits them and too few groups passed.
    let needed = if min <= 1 {
        k.saturating_sub(groups.len())
    } else {
        0
    };
    let singles = if needed == 0 {
        Vec::new()
    } else {
        scan_chunks(
            desc,
            filter,
            chunks,
            1,
            Picked::default,
            |out, _, part, g, pool, preds| {
                if out.singles.len() >= needed {
                    return Ok(());
                }
                let rows = part.meta().granule_row_count(g);
                let sel = selection(part, pool, g, rows, preds)?;
                if sel.is_empty() {
                    return Ok(());
                }
                let mut left = needed - out.singles.len();
                let mut take: Vec<(usize, bool)> = Vec::new();
                {
                    let raw = decode_col(part, &mut pool.cursors, c0, g, rows)?;
                    for_each_value(&raw, &sel, |r, v| {
                        if left > 0 && !dup_set.contains(v) {
                            left -= 1;
                            take.push((r, false));
                        }
                    });
                }
                ctx.materialize(part, pool, g, rows, &take, out)
            },
        )?
    };
    Ok(finish_ranked(
        groups,
        singles.iter().flat_map(|p| &p.singles).take(needed),
        k,
        ctx,
        outputs,
    ))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::exec_v2::{
        build_pruned_chunks,
        plan::GroupOutputRef,
        test_util::{assert_topk, Col, Rng, TestTable},
    };

    thread_local! {
        /// Duplicate-index runs started on this thread.
        pub(super) static DUP_INDEX_RUNS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    /// Part columns: `w` (i64), `ip` (i32), `r` (i16), `res` (i16), `s` (string).
    type Part = (Vec<i64>, Vec<i32>, Vec<i16>, Vec<i16>, Vec<String>);

    fn unique_part(rng: &mut Rng, base: i64, rows: usize) -> Part {
        let mut p: Part = Default::default();
        for i in 0..rows {
            p.0.push(base + i as i64 * 7);
            p.1.push(rng.below(1_000) as i32);
            p.2.push(rng.below(2) as i16);
            p.3.push(rng.below(2_000) as i16);
            p.4.push(if rng.below(3) == 0 {
                String::new()
            } else {
                format!("q{}", rng.below(50))
            });
        }
        p
    }

    fn build(parts: Vec<Part>) -> TestTable {
        TestTable::new(
            &["w", "ip", "r", "res", "s"],
            parts
                .into_iter()
                .map(|(w, ip, r, res, s)| {
                    vec![
                        Col::I64(w),
                        Col::I32(ip),
                        Col::I16(r),
                        Col::I16(res),
                        Col::Str(s),
                    ]
                })
                .collect(),
        )
    }

    /// Exact `(w, ip) -> (count, sum r, sum res)` over rows passing `keep`.
    fn brute(parts: &[Part], keep: impl Fn(&str) -> bool) -> HashMap<(i64, i64), (u64, i64, i64)> {
        let mut m: HashMap<(i64, i64), (u64, i64, i64)> = HashMap::new();
        for p in parts {
            for i in 0..p.0.len() {
                if keep(&p.4[i]) {
                    let e = m.entry((p.0[i], p.1[i] as i64)).or_default();
                    e.0 += 1;
                    e.1 += p.2[i] as i64;
                    e.2 += p.3[i] as i64;
                }
            }
        }
        m
    }

    fn check(t: &TestTable, parts: &[Part], sql: &str, limit: usize, keep: impl Fn(&str) -> bool) {
        check_min(t, parts, sql, limit, keep, 1)
    }

    fn check_min(
        t: &TestTable,
        parts: &[Part],
        sql: &str,
        limit: usize,
        keep: impl Fn(&str) -> bool,
        min: u64,
    ) {
        let mut want = brute(parts, keep);
        want.retain(|_, v| v.0 >= min);
        for workers in [1, 4] {
            let got = t.run(sql, workers);
            let counts: HashMap<(i64, i64), u64> = want.iter().map(|(k, v)| (*k, v.0)).collect();
            let key = |r: &serde_json::Value| (r["w"].as_i64().unwrap(), r["ip"].as_i64().unwrap());
            assert_topk(&got, &counts, limit, "c", key);
            for r in &got {
                let (c, sr, sres) = want[&key(r)];
                assert_eq!(r["sr"].as_i64().unwrap(), sr);
                assert!((r["ar"].as_f64().unwrap() - sres as f64 / c as f64).abs() < 1e-9);
            }
        }
    }

    const SQL: &str =
        "SELECT w, ip, COUNT(*) AS c, SUM(r) AS sr, AVG(res) AS ar FROM t GROUP BY w, ip ORDER BY c DESC LIMIT 10";

    fn direct(t: &TestTable, having: Option<HavingPred>) -> Option<Vec<Vec<KeyValue>>> {
        let chunks = build_pruned_chunks(&t.desc.parts, None, 4).unwrap();
        let plan = InlineNumPlan {
            num_slots: vec![(2, false), (3, true)],
            agg_map: vec![None, Some(0), Some(1)],
        };
        let outputs: Vec<GroupOutputItem> = [
            GroupOutputRef::Key(0),
            GroupOutputRef::Key(1),
            GroupOutputRef::Agg(0),
            GroupOutputRef::Agg(1),
            GroupOutputRef::Agg(2),
        ]
        .into_iter()
        .map(|item_ref| GroupOutputItem {
            item_ref,
            output_name: String::new(),
        })
        .collect();
        let types = [
            ColType::I64,
            ColType::I32,
            ColType::I16,
            ColType::I16,
            ColType::Utf8,
        ];
        run_near_unique_indexed_pair_topk(
            &t.desc, None, &chunks, 0, 1, &plan, &types, &outputs, having, 10, 4,
        )
        .unwrap()
    }

    /// One near-unique part (more distinct `w` values than any dictionary may hold), so
    /// the writer records its repeated values in `.dups`.
    fn dup_indexed(seed: u64, edit: impl FnOnce(&mut Part)) -> (TestTable, Vec<Part>) {
        let mut rng = Rng(seed);
        let mut p = unique_part(&mut rng, 0, 100_000);
        edit(&mut p);
        let parts = vec![p];
        let t = build(parts.clone());
        assert!(
            t.desc.parts[0].dup_index(0).unwrap().is_some(),
            ".dups written"
        );
        (t, parts)
    }

    const SQL_HAVING: &str = "SELECT w, ip, COUNT(*) AS c, SUM(r) AS sr, AVG(res) AS ar FROM t \
        GROUP BY w, ip HAVING COUNT(*) > 1 ORDER BY c DESC LIMIT 10";
    const SQL_FILTERED: &str = "SELECT w, ip, COUNT(*) AS c, SUM(r) AS sr, AVG(res) AS ar FROM t \
        WHERE s <> '' GROUP BY w, ip ORDER BY c DESC LIMIT 10";

    #[test]
    fn dup_index_without_duplicates() {
        let (t, parts) = dup_indexed(13, |_| {});
        assert!(t.desc.parts[0]
            .dup_index(0)
            .unwrap()
            .unwrap()
            .entries
            .is_empty());
        check(&t, &parts, SQL, 10, |_| true);
        check(&t, &parts, SQL_FILTERED, 10, |s| !s.is_empty());
        check_min(&t, &parts, SQL_HAVING, 10, |_| true, 2);
        assert_eq!(direct(&t, Some(HavingPred::CountStarGt(1))), Some(vec![]));
        let rows = direct(&t, None).expect("applies");
        assert_eq!(rows.len(), 10);
        assert!(rows.iter().all(|r| r[2] == KeyValue::I64(1)));
    }

    #[test]
    fn dup_index_few_duplicates_plus_singletons() {
        // w=0 four times with one ip across granules, w=7 twice (one filtered out by
        // `s <> ''`), w=14 twice with different ips (two count-1 groups).
        let (t, parts) = dup_indexed(17, |p| {
            for i in [30_000, 60_000, 99_999] {
                p.0[i] = 0;
                p.1[i] = p.1[0];
            }
            p.0[50_000] = 7;
            p.1[50_000] = p.1[1];
            p.4[1] = "q1".into();
            p.4[50_000] = String::new();
            p.0[8_191] = 14;
            p.1[8_191] = p.1[2] + 1;
        });
        assert_eq!(
            t.desc.parts[0].dup_index(0).unwrap().unwrap().entries.len(),
            3
        );
        check(&t, &parts, SQL, 10, |_| true);
        check(&t, &parts, SQL_FILTERED, 10, |s| !s.is_empty());
        check_min(&t, &parts, SQL_HAVING, 10, |_| true, 2);
        let top: Vec<i64> = t
            .run(SQL, 4)
            .iter()
            .take(2)
            .map(|r| r["c"].as_i64().unwrap())
            .collect();
        assert_eq!(top, vec![4, 2]);
        // HAVING drops every singleton: only the two repeated groups remain.
        let rows = direct(&t, Some(HavingPred::CountStarGt(1))).expect("applies");
        assert_eq!(rows.len(), 2);
        // LIMIT below the number of repeated groups needs no singleton pass.
        check(
            &t,
            &parts,
            "SELECT w, ip, COUNT(*) AS c, SUM(r) AS sr, AVG(res) AS ar FROM t \
             GROUP BY w, ip ORDER BY c DESC LIMIT 1",
            1,
            |_| true,
        );
    }

    /// The heavy-key top-K would take this shape on `ip`; the duplicate index of `w`
    /// answers it first.
    #[test]
    fn dup_index_runs_before_heavy_topk() {
        let (t, parts) = dup_indexed(19, |p| {
            p.0[70_000] = p.0[5];
            p.1[70_000] = p.1[5];
        });
        for sql in [SQL, SQL_FILTERED] {
            let q = t.group_by(sql);
            let heavy = crate::exec_v2::heavy_topk::run_heavy_topk(
                &t.desc,
                q.filter.as_ref(),
                &q.chunks,
                &q.group_keys,
                &q.aggs,
                &t.col_types(),
                &q.outputs,
                q.having,
                &q.order_by,
                q.limit,
                q.offset,
                4,
            )
            .unwrap();
            assert!(heavy.is_some(), "heavy top-K applies: {sql}");
        }
        let runs = || DUP_INDEX_RUNS.with(std::cell::Cell::get);
        let before = runs();
        check(&t, &parts, SQL, 10, |_| true);
        check(&t, &parts, SQL_FILTERED, 10, |s| !s.is_empty());
        assert_eq!(runs() - before, 4, "two queries x two worker counts");
    }

    #[test]
    fn dup_index_randomized_matches_brute_force() {
        for seed in 0..3u64 {
            let (t, parts) = dup_indexed(100 + seed, |p| {
                let mut rng = Rng(seed);
                for _ in 0..40 {
                    let (a, b) = (rng.below(100_000) as usize, rng.below(100_000) as usize);
                    p.0[b] = p.0[a];
                    if rng.below(2) == 0 {
                        p.1[b] = p.1[a];
                    }
                }
            });
            check(&t, &parts, SQL, 10, |_| true);
            check(&t, &parts, SQL_FILTERED, 10, |s| !s.is_empty());
            check_min(&t, &parts, SQL_HAVING, 10, |_| true, 2);
        }
    }
}
