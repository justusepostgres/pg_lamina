//! Exact URL-host aggregation under a selective `HAVING COUNT(*) > T` (`GROUP BY
//! REGEXP_REPLACE(url, '^https?://(?:www\.)?([^/]+)/.*$', '\1') HAVING COUNT(*) > T`) on
//! sorted dictionaries, without hashing every host.
//!
//! Under [`CompiledRegexpReplace::UrlHost`], the inputs of one host `h` form at most
//! [`RANGES_PER_HOST`] contiguous code ranges in each sorted dictionary: those starting
//! with `http://h/`, `http://www.h/`, `https://h/`, `https://www.h/`, and the literal `h`
//! (when it is not a URL). Across `P` live parts, a host with at least `T` selected rows
//! therefore has at least `T / (5P)` rows in one range. That range either covers a whole
//! dictionary block, which then holds only that host, or meets at most two blocks, one of
//! which holds at least `T / (10P)` of its rows in a contiguous run.
//!
//! - **Pass 1 (candidates):** per block, the host of a single-host block (from the resident
//!   index when possible), and the host at every position where a running row count reaches
//!   the stride `S <= T / (10P)` (reset after each hit). Any contiguous run of entries with
//!   `>= S` rows contains such a position, so every qualifying host becomes a candidate,
//!   while only a few entries per block are looked at.
//! - **Pruning:** the positions cut each block into segments of `>= S` rows. A run of one
//!   host's entries lies inside the segments ending at its positions plus fewer than `S`
//!   rows, so a host's count is at most the sum of its segments and whole blocks plus
//!   `S - 1` per boundary run (at most `2 * 5P`). Candidates whose bound is below `T` are
//!   dropped; with `S = T / (20P)` that slack is under `T / 2`.
//! - **Pass 2 (exact):** per candidate, its ranges are located by binary search in every
//!   part and summed: whole blocks from their stored summary, boundary blocks entry by
//!   entry. `MIN(col)` is the smallest first selected entry over the ranges.
//!
//! [`CompiledRegexpReplace::UrlHost`]: super::group_by::CompiledRegexpReplace::UrlHost

use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use super::{
    dict_fast::{self, CodeCounts},
    group_by::{passes_having, url_host, CompiledRegexpReplace},
    group_by_fast::{block_has_single_host, header_single_host_block, RegexpHostAggPlan},
    plan::{HavingPred, NativePred},
    pool::run_parallel,
    scan::having_min_count,
};
use crate::{
    format_v2::{dict::DictBlockCursor, reader::StringDictionary},
    provider_v2::V2TableDesc,
};

/// Contiguous sorted ranges one host's inputs can occupy in one dictionary.
const RANGES_PER_HOST: u64 = 5;

/// Smallest sampling stride worth taking this path for: below it, `HAVING` is not
/// selective enough and candidates approach the number of hosts.
const MIN_STRIDE: u64 = 64;

/// One host group that passed `HAVING`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct HostGroup {
    pub(super) host: Vec<u8>,
    pub(super) count: u64,
    pub(super) sum_len: u64,
    /// Smallest input of the group (`None` when `MIN` was not requested).
    pub(super) min: Option<Vec<u8>>,
}

/// Sampling stride for `floor` (smallest passing count) over `parts` live parts: half the
/// largest sound stride, so the pruning slack stays below `floor / 2`.
fn stride(floor: u64, parts: usize) -> u64 {
    floor / (4 * RANGES_PER_HOST * parts.max(1) as u64)
}

/// Rows of a host that its pass-1 weight may miss: fewer than `stride` per boundary run,
/// two boundary runs per range.
fn prune_slack(stride: u64, parts: usize) -> u64 {
    2 * RANGES_PER_HOST * parts as u64 * stride.saturating_sub(1)
}

/// The host groups passing `having`, or `None` when the shape or selectivity does not fit
/// (the caller then hashes every host).
pub(super) fn heavy_host_groups(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    plan: &RegexpHostAggPlan,
    having: Option<HavingPred>,
    workers: usize,
) -> Result<Option<Vec<HostGroup>>, String> {
    if !matches!(plan.compiled, CompiledRegexpReplace::UrlHost) || plan.char_len {
        return Ok(None);
    }
    let floor = having_min_count(having);
    let mut scanned: Vec<usize> = chunks.iter().map(|(p, _)| *p).collect();
    scanned.sort_unstable();
    scanned.dedup();
    // Live parts are a subset of the scanned ones, so their stride is at least this.
    if stride(floor, scanned.len()) < MIN_STRIDE {
        return Ok(None);
    }
    let Some(dicts) = dict_fast::sorted_dicts(desc, plan.col)? else {
        return Ok(None);
    };
    if !dict_fast::worth_code_counting(chunks, &dicts) {
        return Ok(None);
    }
    let counts = dict_fast::count_codes_lazy(desc, filter, chunks, plan.col, &dicts, workers)?;
    let live: Vec<usize> = (0..dicts.len()).filter(|&p| counts.is_live(p)).collect();
    let stride = stride(floor, live.len());
    let slack = prune_slack(stride, live.len());
    let candidates: Vec<Vec<u8>> = candidate_hosts(&dicts, &counts, &live, stride, workers)?
        .into_iter()
        .filter(|(_, weight)| weight.saturating_add(slack) >= floor)
        .map(|(host, _)| host)
        .collect();
    let groups = exact_groups(&dicts, &counts, &live, &candidates, plan.has_min, workers)?;
    Ok(Some(
        groups
            .into_iter()
            .filter(|g| passes_having(having, g.count))
            .collect(),
    ))
}

/// Pass 1: the hosts having a run of at least `stride` selected rows inside one block, or
/// a whole block to themselves, sorted and deduplicated, each with its weight: the rows of
/// its whole blocks plus those of the segments ending at its sampled positions.
fn candidate_hosts(
    dicts: &[Arc<StringDictionary>],
    counts: &CodeCounts,
    live: &[usize],
    stride: u64,
    workers: usize,
) -> Result<Vec<(Vec<u8>, u64)>, String> {
    let tasks: Vec<(usize, usize)> = live
        .iter()
        .flat_map(|&p| (0..dicts[p].num_blocks()).map(move |b| (p, b)))
        .collect();
    let next = AtomicUsize::new(0);
    let per_worker = run_parallel(workers.min(tasks.len()).max(1), |_| {
        let mut out: Vec<(Vec<u8>, u64)> = Vec::new();
        let mut picks = Vec::new();
        while let Some(&(p, b)) = tasks.get(next.fetch_add(1, Ordering::Relaxed)) {
            sample_block(&dicts[p], counts, p, b, stride, &mut picks, &mut out)?;
        }
        Ok::<_, String>(out)
    });
    let mut all = Vec::new();
    for r in per_worker {
        all.extend(r?);
    }
    all.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    let mut merged: Vec<(Vec<u8>, u64)> = Vec::with_capacity(all.len());
    for (host, w) in all {
        match merged.last_mut() {
            Some(last) if last.0 == host => last.1 += w,
            _ => merged.push((host, w)),
        }
    }
    Ok(merged)
}

/// Pass 1 for block `b` of part `p`: append `(candidate host, weight)` pairs to `out`.
/// `picks` is scratch for `(sampled local index, rows of the segment it ends)`.
fn sample_block(
    dict: &StringDictionary,
    counts: &CodeCounts,
    p: usize,
    b: usize,
    stride: u64,
    picks: &mut Vec<(usize, u64)>,
    out: &mut Vec<(Vec<u8>, u64)>,
) -> Result<(), String> {
    // A block the resident index proves single-host: its host, without reading it. Its
    // stored row count bounds the selected rows.
    if let Some((rows, _)) = header_single_host_block(dict, b) {
        out.push((url_host(dict.block_first_key(b)).to_vec(), rows));
        return Ok(());
    }
    let view = counts.block(p, dict, b)?;
    picks.clear();
    let (mut acc, mut total) = (0u64, 0u64);
    view.for_each(|i, c| {
        let c = c as u64;
        total += c;
        acc += c;
        if acc >= stride {
            picks.push((i, acc));
            acc = 0;
        }
    });
    if total == 0 {
        return Ok(());
    }
    if picks.is_empty() {
        // Fewer than `stride` rows, but the block may lie inside one host's range: keep
        // that host (correct whether or not the block really is single-host).
        out.push((url_host(dict.block_first_key(b)).to_vec(), total));
        return Ok(());
    }
    let blk = dict.load_block(b)?;
    if block_has_single_host(&blk) {
        out.push((url_host(blk.entry(0)).to_vec(), total));
        return Ok(());
    }
    for &(i, seg) in picks.iter() {
        let h = url_host(blk.entry(i));
        match out.last_mut() {
            Some(last) if last.0 == h => last.1 += seg,
            _ => out.push((h.to_vec(), seg)),
        }
    }
    Ok(())
}

/// Every key range holding the inputs that [`url_host`] maps to `host`: `(start, end)`
/// where `end` is the exclusive upper key of a prefix range, or `None` for the single
/// entry equal to `start`. The ranges are disjoint.
pub(super) fn host_ranges(host: &[u8]) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    let mut out = Vec::with_capacity(RANGES_PER_HOST as usize);
    if !host.is_empty() && !host.contains(&b'/') {
        // `scheme://www.X/` maps to `X` itself when `X` starts with `www.` (and is longer).
        let bare_ok = !(host.starts_with(b"www.") && host.len() > 4);
        for scheme in [&b"http://"[..], b"https://"] {
            for www in [&b"www."[..], b""] {
                if www.is_empty() && !bare_ok {
                    continue;
                }
                let start = [scheme, www, host, b"/"].concat();
                // Keys starting with `start` (which ends in `/`) are exactly those in
                // `[start, start with its last byte bumped to `0`)`.
                let mut end = start.clone();
                *end.last_mut().unwrap() = b'0';
                out.push((start, Some(end)));
            }
        }
    }
    if url_host(host) == host {
        out.push((host.to_vec(), None));
    }
    out
}

/// First code whose entry is `>= key` in a sorted dictionary.
fn lower_bound(
    cur: &mut DictBlockCursor<'_>,
    dict: &StringDictionary,
    key: &[u8],
) -> Result<u32, String> {
    let Some(b) = dict.block_for_key(key) else {
        return Ok(0);
    };
    let blk = cur.block(b)?;
    let (Ok(i) | Err(i)) = blk.search(key);
    Ok(blk.first_code() + i as u32)
}

/// Running `(count, byte sum, min)` of one host.
#[derive(Default)]
struct Acc {
    count: u64,
    sum_len: u64,
    min: Option<Vec<u8>>,
}

/// Add the selected rows of codes `lo..hi` of part `p` to `acc`. Whole blocks come from
/// their summary once the range's minimum is known (or not needed).
#[allow(clippy::too_many_arguments)]
fn add_code_range(
    cur: &mut DictBlockCursor<'_>,
    dict: &StringDictionary,
    counts: &CodeCounts,
    p: usize,
    lo: u32,
    hi: u32,
    want_min: bool,
    acc: &mut Acc,
) -> Result<(), String> {
    let mut range_min_found = !want_min;
    let mut c = lo;
    while c < hi {
        let b = dict.block_of(c);
        let codes = dict.block_codes(b);
        let end = hi.min(codes.end);
        if range_min_found && c == codes.start && end == codes.end {
            if let Some((rows, bytes)) = counts.block_summary(p, dict, b) {
                acc.count += rows;
                acc.sum_len += bytes;
                c = end;
                continue;
            }
        }
        let view = counts.block(p, dict, b)?;
        let blk = cur.block(b)?;
        for code in c..end {
            let i = (code - codes.start) as usize;
            let n = view.get(i) as u64;
            if n == 0 {
                continue;
            }
            let len = (blk.offset(i + 1) - blk.offset(i)) as u64;
            acc.count += n;
            acc.sum_len += n * len;
            if !range_min_found {
                range_min_found = true;
                let e = blk.entry(i);
                if acc.min.as_deref().is_none_or(|m| e < m) {
                    acc.min = Some(e.to_vec());
                }
            }
        }
        c = end;
    }
    Ok(())
}

/// Pass 2: exact `(count, byte sum, min)` of every candidate host over the live parts.
fn exact_groups(
    dicts: &[Arc<StringDictionary>],
    counts: &CodeCounts,
    live: &[usize],
    candidates: &[Vec<u8>],
    want_min: bool,
    workers: usize,
) -> Result<Vec<HostGroup>, String> {
    let slices: Vec<&[Vec<u8>]> = candidates
        .chunks(candidates.len().div_ceil(workers.max(1) * 4).max(1))
        .collect();
    let next = AtomicUsize::new(0);
    let per_worker = run_parallel(workers.min(slices.len()).max(1), |_| {
        let mut cursors: Vec<DictBlockCursor<'_>> =
            dicts.iter().map(|d| DictBlockCursor::new(d)).collect();
        let mut out = Vec::new();
        while let Some(slice) = slices.get(next.fetch_add(1, Ordering::Relaxed)) {
            for host in slice.iter() {
                let ranges = host_ranges(host);
                let mut acc = Acc::default();
                for &p in live {
                    let (dict, cur) = (&*dicts[p], &mut cursors[p]);
                    for (start, end) in &ranges {
                        let lo = lower_bound(cur, dict, start)?;
                        let hi = match end {
                            Some(end) => lower_bound(cur, dict, end)?,
                            None if (lo as usize) < dict.len()
                                && cur.get(lo)? == start.as_slice() =>
                            {
                                lo + 1
                            }
                            None => lo,
                        };
                        add_code_range(cur, dict, counts, p, lo, hi, want_min, &mut acc)?;
                    }
                }
                if acc.count > 0 {
                    out.push(HostGroup {
                        host: host.clone(),
                        count: acc.count,
                        sum_len: acc.sum_len,
                        min: acc.min,
                    });
                }
            }
        }
        Ok::<_, String>(out)
    });
    let mut all = Vec::new();
    for r in per_worker {
        all.extend(r?);
    }
    Ok(all)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::{heavy_host_groups, host_ranges, HostGroup};
    use crate::exec_v2::{
        group_by::url_host,
        group_by_fast::detect_regexp_host_agg,
        plan::{try_lower_sql, AggItem, AggKind, GroupKeyExpr, HavingPred},
        test_util::{Col, TestTable},
    };

    const PARTS: usize = 3;

    /// Per part: `u` (URLs in every host form, with exact `HAVING` boundary counts) and
    /// `k` (`i % 5`, for a filter that forces row-scanned code counts).
    fn parts() -> Vec<Vec<Col>> {
        (0..PARTS)
            .map(|p| {
                let mut u: Vec<String> = Vec::new();
                let mut push = |s: String, n: usize| u.extend(std::iter::repeat_n(s, n));
                // One host over 3+ whole dictionary blocks, plus its `https://www.` form.
                for i in 0..9_000 {
                    push(format!("http://big.ru/p{i:05}"), 1);
                }
                for i in 0..300 {
                    push(format!("https://www.big.ru/q{i}"), 2);
                }
                // All five forms of one host: 6,000 rows in total (the `HAVING` boundary).
                for form in [
                    "http://mid.com/a",
                    "http://www.mid.com/b",
                    "https://mid.com/c",
                    "https://www.mid.com/d",
                ] {
                    for j in 0..50 {
                        push(format!("{form}{j}"), 8);
                    }
                }
                push("mid.com".into(), 400);
                // 6,001 rows in total: one more than `mid.com`.
                for j in 0..100 {
                    push(format!("https://edge.org/x{j}"), 20);
                }
                if p == 0 {
                    push("https://edge.org/x0".into(), 1);
                }
                // `www.`-prefixed hosts, a bare `www.` host, and non-URL inputs.
                for j in 0..60 {
                    push(format!("http://www.www.x.net/{j}"), 25);
                }
                for j in 0..30 {
                    push(format!("http://www./z{j}"), 47);
                }
                push("plain".into(), 1_500);
                push("a/b".into(), 1_400);
                push("http://www.".into(), 1_300);
                push(String::new(), 1_400);
                // Light noise across many hosts and blocks.
                for j in 0..3_000 {
                    push(format!("http://n{}.org/{j}", (j * 7 + p) % 900), 4);
                }
                let k = (0..u.len() as i32).map(|i| i % 5).collect();
                vec![Col::Str(u), Col::I32(k)]
            })
            .collect()
    }

    /// Brute force `(count, byte sum, min)` per regex host over rows passing `keep`.
    fn brute(
        parts: &[Vec<Col>],
        keep: impl Fn(&str, i32) -> bool,
    ) -> HashMap<String, (u64, u64, String)> {
        let rx = regex::bytes::Regex::new(r"(?s)^https?://(?:www\.)?([^/]+)/.*$").unwrap();
        let mut m: HashMap<String, (u64, u64, String)> = HashMap::new();
        for part in parts {
            let (Col::Str(us), Col::I32(ks)) = (&part[0], &part[1]) else {
                unreachable!()
            };
            for (u, &k) in us.iter().zip(ks) {
                if !keep(u, k) {
                    continue;
                }
                let h =
                    String::from_utf8(rx.replace(u.as_bytes(), &b"$1"[..]).into_owned()).unwrap();
                let e = m.entry(h).or_insert((0, 0, u.clone()));
                e.0 += 1;
                e.1 += u.len() as u64;
                if *u < e.2 {
                    e.2 = u.clone();
                }
            }
        }
        m
    }

    #[test]
    fn host_ranges_cover_exactly_the_inputs_of_a_host() {
        let inputs = [
            "http://a.b/",
            "http://a.b/x",
            "https://www.a.b/y",
            "http://www.www.a.b/",
            "a.b",
            "http://www./q",
            "https://www.",
            "www.",
            "x/y",
            "http://a.b0",
            "http://a.b",
            "",
        ];
        for host in ["a.b", "www.a.b", "www.", "x/y", "", "http://www."] {
            let ranges = host_ranges(host.as_bytes());
            for s in inputs {
                let s = s.as_bytes();
                let hits = ranges
                    .iter()
                    .filter(|(start, end)| match end {
                        Some(end) => s >= start.as_slice() && s < end.as_slice(),
                        None => s == start.as_slice(),
                    })
                    .count();
                let want = usize::from(url_host(s) == host.as_bytes());
                assert_eq!(hits, want, "{host:?} {:?}", String::from_utf8_lossy(s));
            }
        }
    }

    #[test]
    fn heavy_hitters_match_brute_force() {
        let data = parts();
        let fast = TestTable::new(&["u", "k"], data.clone());
        let mut slow = TestTable::new(&["u", "k"], data.clone());
        crate::exec_v2::ldk3_tests::downgrade(&mut slow, 0);
        let d = fast.desc.parts[0].dict(0).unwrap().unwrap();
        assert!(d.num_blocks() >= 4 && d.has_code_counts());

        let plan = detect_regexp_host_agg(
            &[GroupKeyExpr::RegexpReplace {
                col: 0,
                pattern: r"(?s)^https?://(?:www\.)?([^/]+)/.*$".into(),
                replacement: r"\1".into(),
            }],
            &[
                AggItem {
                    kind: AggKind::CountStar,
                    output_name: "c".into(),
                },
                AggItem {
                    kind: AggKind::AvgOctetLength(0),
                    output_name: "l".into(),
                },
                AggItem {
                    kind: AggKind::MinCol(0),
                    output_name: "mn".into(),
                },
            ],
        )
        .unwrap();
        type Keep = fn(&str, i32) -> bool;
        let filters: [(&str, Keep); 3] = [
            ("WHERE u <> ''", |u, _| !u.is_empty()),
            ("WHERE u <> '' AND k > 0", |u, k| !u.is_empty() && k > 0),
            ("", |_, _| true),
        ];
        for (where_sql, keep) in filters {
            let want = brute(&data, keep);
            if !where_sql.contains('k') {
                assert_eq!(want["mid.com"].0, 6_000);
                assert_eq!(want["edge.org"].0, 6_001);
            }
            for (op, t) in [
                (">", 3_999u64),
                (">", 4_199),
                (">=", 4_200),
                (">", 5_999),
                (">=", 6_000),
                (">", 6_000),
                (">=", 6_002),
                (">", 20_000),
            ] {
                let having = if op == ">" {
                    HavingPred::CountStarGt(t)
                } else {
                    HavingPred::CountStarGtEq(t)
                };
                let passes = |c: u64| if op == ">" { c > t } else { c >= t };
                let mut expected: Vec<HostGroup> = want
                    .iter()
                    .filter(|(_, v)| passes(v.0))
                    .map(|(h, (c, s, mn))| HostGroup {
                        host: h.clone().into_bytes(),
                        count: *c,
                        sum_len: *s,
                        min: Some(mn.clone().into_bytes()),
                    })
                    .collect();
                expected.sort_by(|a, b| a.host.cmp(&b.host));
                let sql = format!(
                    "SELECT REGEXP_REPLACE(u, '(?s)^https?://(?:www\\.)?([^/]+)/.*$', '\\1') \
                     AS h, AVG(octet_length(u)) AS l, COUNT(*) AS c, MIN(u) AS mn FROM t \
                     {where_sql} GROUP BY h HAVING COUNT(*) {op} {t}"
                );
                for (name, table) in [("ldk3", &fast), ("ldk2", &slow)] {
                    let ctx = format!("{name} {where_sql} {op} {t}");
                    // The heavy-hitter path itself.
                    let lowered = try_lower_sql(&sql, "t", &table.desc.schema).unwrap();
                    let chunks = crate::exec_v2::build_pruned_chunks(
                        &table.desc.parts,
                        lowered.filter.as_ref(),
                        4,
                    )
                    .unwrap();
                    for workers in [1, 4] {
                        let mut got = heavy_host_groups(
                            &table.desc,
                            lowered.filter.as_ref(),
                            &chunks,
                            &plan,
                            Some(having),
                            workers,
                        )
                        .unwrap()
                        .unwrap_or_else(|| panic!("heavy path declined: {ctx}"));
                        got.sort_by(|a, b| a.host.cmp(&b.host));
                        assert_eq!(got, expected, "{ctx}");
                    }
                    // End to end.
                    let rows = table.run(&sql, 4);
                    assert_eq!(rows.len(), expected.len(), "{ctx}");
                    for r in &rows {
                        let h = r["h"].as_str().unwrap();
                        let (c, bytes, mn) = &want[h];
                        assert_eq!(r["c"].as_u64(), Some(*c), "{ctx} {h}");
                        let avg = r["l"].as_f64().unwrap();
                        assert!((avg - *bytes as f64 / *c as f64).abs() < 1e-9, "{ctx} {h}");
                        assert_eq!(r["mn"].as_str(), Some(mn.as_str()), "{ctx} {h}");
                    }
                }
            }
        }
    }

    #[test]
    fn random_host_mixes_match_brute_force() {
        use crate::exec_v2::test_util::Rng;
        let forms = ["http://", "http://www.", "https://", "https://www."];
        for seed in 1..=3u64 {
            let mut rng = Rng(seed);
            let data: Vec<Vec<Col>> = (0..4)
                .map(|_| {
                    let mut u = Vec::new();
                    for h in 0..250u64 {
                        // Heavy-tailed host sizes around the `HAVING` floor.
                        let rows = (1u64 << rng.below(13)) + rng.below(900);
                        let paths = 1 + rng.below(rows.min(3_000));
                        for r in 0..rows {
                            let form = forms[rng.below(4) as usize];
                            u.push(match rng.below(40) {
                                0 => format!("h{h}.ru"),
                                _ => format!("{form}h{h}.ru/{}", r % paths),
                            });
                        }
                    }
                    let k = vec![0i32; u.len()];
                    vec![Col::Str(u), Col::I32(k)]
                })
                .collect();
            let t = TestTable::new(&["u", "k"], data.clone());
            let want = brute(&data, |u, _| !u.is_empty());
            for floor in [4_000u64, 6_000, 9_000] {
                let sql = format!(
                    "SELECT REGEXP_REPLACE(u, '(?s)^https?://(?:www\\.)?([^/]+)/.*$', '\\1') \
                     AS h, AVG(octet_length(u)) AS l, COUNT(*) AS c, MIN(u) AS mn FROM t \
                     WHERE u <> '' GROUP BY h HAVING COUNT(*) >= {floor}"
                );
                let rows = t.run(&sql, 3);
                assert_eq!(
                    rows.len(),
                    want.values().filter(|v| v.0 >= floor).count(),
                    "seed {seed} floor {floor}"
                );
                for r in &rows {
                    let h = r["h"].as_str().unwrap();
                    let (c, bytes, mn) = &want[h];
                    assert_eq!(r["c"].as_u64(), Some(*c), "{h}");
                    let avg = r["l"].as_f64().unwrap();
                    assert!((avg - *bytes as f64 / *c as f64).abs() < 1e-9, "{h}");
                    assert_eq!(r["mn"].as_str(), Some(mn.as_str()), "{h}");
                }
            }
        }
    }

    #[test]
    fn small_having_floor_keeps_the_hash_path() {
        let t = TestTable::new(&["u", "k"], parts());
        let lowered = try_lower_sql(
            "SELECT REGEXP_REPLACE(u, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS h, \
             COUNT(*) AS c FROM t GROUP BY h HAVING COUNT(*) > 100",
            "t",
            &t.desc.schema,
        )
        .unwrap();
        let plan = detect_regexp_host_agg(
            &[GroupKeyExpr::RegexpReplace {
                col: 0,
                pattern: r"^https?://(?:www\.)?([^/]+)/.*$".into(),
                replacement: r"\1".into(),
            }],
            &[AggItem {
                kind: AggKind::CountStar,
                output_name: "c".into(),
            }],
        )
        .unwrap();
        let chunks = crate::exec_v2::build_pruned_chunks(&t.desc.parts, None, 4).unwrap();
        // Stride 101 / (20 * 3) < MIN_STRIDE: declined.
        assert!(heavy_host_groups(
            &t.desc,
            lowered.filter.as_ref(),
            &chunks,
            &plan,
            Some(HavingPred::CountStarGt(100)),
            4
        )
        .unwrap()
        .is_none());
    }
}
