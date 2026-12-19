//! End-to-end checks of the `LDK3` / `.tidx` fast paths: every query runs on parts with
//! per-code counts and token indexes, and on the same parts downgraded to `LDK2` (no
//! counts, no token index: the row-scan fallbacks), and both must match brute force.

use std::{collections::HashMap, sync::Arc};

use crate::{
    exec_v2::{
        dict_fast::{count_codes, count_star_from_code_counts, sorted_dicts},
        filter::attach_dict_like_masks,
        plan::try_lower_sql,
        test_util::{Col, TestTable},
    },
    format_v2::{
        col_dict_name, col_tidx_name,
        dict::{encode_blocked_dict, DictBlockCursor, StringDictionary},
        reader::PartReader,
    },
};

/// Rewrite every part's dictionary of `col` as `LDK2`, drop its token index, and reopen
/// the parts (new inodes, so no cached state of the old files is reused).
pub(super) fn downgrade(t: &mut TestTable, col: usize) {
    let mut parts = Vec::new();
    for part in &t.desc.parts {
        let dir = part.dir().to_path_buf();
        let dict = part.dict(col).unwrap().unwrap();
        let mut cur = DictBlockCursor::new(dict);
        let owned: Vec<String> = (0..dict.len() as u32)
            .map(|c| String::from_utf8(cur.get(c).unwrap().to_vec()).unwrap())
            .collect();
        let vals: Vec<&str> = owned.iter().map(String::as_str).collect();
        let tmp = dir.join("dict.tmp");
        std::fs::write(&tmp, encode_blocked_dict(&vals, true).unwrap()).unwrap();
        std::fs::rename(&tmp, dir.join(col_dict_name(col))).unwrap();
        let _ = std::fs::remove_file(dir.join(col_tidx_name(col)));
        parts.push(Arc::new(PartReader::open(&dir).unwrap()));
    }
    t.desc.parts = parts;
}

/// URL-ish column `u` (index 1) with one dominant host spanning many dictionary blocks,
/// mixed hosts, `google` needles, empty strings and non-ASCII values; `k` (index 0) i64.
fn urls(seed: usize) -> Vec<Vec<Col>> {
    (0..3)
        .map(|p| {
            let mut k = Vec::new();
            let mut u = Vec::new();
            for i in 0..30_000usize {
                let x = i * 7 + p * 13 + seed;
                let s = match x % 17 {
                    0 => String::new(),
                    1 => format!("https://www.google.com/search?q={}", x % 500),
                    2 => format!("http://maps.google.ru/{}", x % 300),
                    3 => format!("https://news.example/Google/{}", x % 200),
                    4 => format!("https://δέλτα.gr/{}", x % 100),
                    5 | 6 => format!("http://s{}.test/p{}", x % 41, x % 700),
                    _ => format!("https://www.big.example/page/{:06}", x % 12_000),
                };
                k.push(i as i64);
                u.push(s);
            }
            vec![Col::I64(k), Col::Str(u)]
        })
        .collect()
}

fn rows_of(parts: &[Vec<Col>]) -> Vec<String> {
    parts
        .iter()
        .flat_map(|cols| match &cols[1] {
            Col::Str(v) => v.clone(),
            _ => unreachable!(),
        })
        .collect()
}

fn tables() -> (TestTable, TestTable, Vec<String>) {
    let parts = urls(0);
    let rows = rows_of(&parts);
    let fast = TestTable::new(&["k", "u"], parts.clone());
    let mut slow = TestTable::new(&["k", "u"], parts);
    downgrade(&mut slow, 1);
    for p in &fast.desc.parts {
        let d = p.dict(1).unwrap().unwrap();
        assert!(d.has_code_counts());
        assert!(p.token_index(1).unwrap().is_some());
    }
    for p in &slow.desc.parts {
        assert!(!p.dict(1).unwrap().unwrap().has_code_counts());
        assert!(p.token_index(1).unwrap().is_none());
    }
    (fast, slow, rows)
}

/// `COUNT(*)` through the code-count path (asserting it was taken on `LDK3` parts and
/// declined on `LDK2` ones).
fn count_via_codes(t: &TestTable, sql: &str) -> Option<u64> {
    let mut plan = try_lower_sql(sql, "t", &t.desc.schema).unwrap();
    let f = plan.filter.as_mut().unwrap();
    attach_dict_like_masks(f, &t.desc.parts, 4).unwrap();
    count_star_from_code_counts(&t.desc, f, 4).unwrap()
}

#[test]
fn count_star_with_dictionary_predicates_matches_brute_force() {
    let (fast, slow, rows) = tables();
    type Pred = fn(&str) -> bool;
    let cases: [(&str, Pred); 11] = [
        ("u LIKE '%google%'", |u| u.contains("google")),
        ("u LIKE '%Google%'", |u| u.contains("Google")),
        ("u NOT LIKE '%google%'", |u| !u.contains("google")),
        ("u LIKE '%.google.%'", |u| u.contains(".google.")),
        ("u NOT LIKE '%.google.%'", |u| !u.contains(".google.")),
        ("u LIKE '%google%' AND u <> ''", |u| u.contains("google")),
        ("u LIKE '%example%'", |u| u.contains("example")),
        ("u <> ''", |u| !u.is_empty()),
        ("u = 'http://maps.google.ru/7'", |u| {
            u == "http://maps.google.ru/7"
        }),
        ("u > 'https://n' AND u < 'https://x'", |u| {
            u > "https://n" && u < "https://x"
        }),
        ("u IS NOT NULL AND u LIKE '%δέλτα%'", |u| {
            u.contains("δέλτα")
        }),
    ];
    for (pred, keep) in cases {
        let sql = format!("SELECT COUNT(*) AS c FROM t WHERE {pred}");
        let want = rows.iter().filter(|u| keep(u)).count() as u64;
        assert_eq!(count_via_codes(&fast, &sql), Some(want), "{pred}");
        assert_eq!(
            count_via_codes(&slow, &sql),
            None,
            "{pred}: LDK2 falls back"
        );
        for t in [&fast, &slow] {
            assert_eq!(t.run(&sql, 4)[0]["c"].as_u64(), Some(want), "{pred}");
        }
    }
    // `IS NULL` on a NULL-free column, and predicates on another column, stay exact.
    for (sql, want) in [
        ("SELECT COUNT(*) AS c FROM t WHERE u IS NULL", 0),
        (
            "SELECT COUNT(*) AS c FROM t WHERE u LIKE '%google%' AND k < 100",
            u64::MAX,
        ),
    ] {
        if want == u64::MAX {
            assert_eq!(count_via_codes(&fast, sql), None, "mixed columns fall back");
            continue;
        }
        assert_eq!(fast.run(sql, 4)[0]["c"].as_u64(), Some(want));
    }
}

#[test]
fn token_index_masks_match_dictionary_scan() {
    let (fast, slow, _) = tables();
    use crate::format_v2::token_index::TokenMatch;
    let tidx = fast.desc.parts[0].token_index(1).unwrap().unwrap();
    assert!(
        matches!(tidx.lookup_contains(b"google", 4).unwrap(), TokenMatch::Exact(c) if !c.is_empty())
    );
    assert!(matches!(
        tidx.lookup_contains(b".google.", 2).unwrap(),
        TokenMatch::Candidates(_)
    ));
    assert_eq!(
        tidx.lookup_contains(b"https", 1).unwrap(),
        TokenMatch::Fallback
    );
    for needle in [
        "google",
        "Google",
        ".google.",
        "big.example/page/0001",
        "zzzz",
    ] {
        let sql = format!("SELECT COUNT(*) AS c FROM t WHERE u LIKE '%{needle}%'");
        let masks = |t: &TestTable| {
            let mut plan = try_lower_sql(&sql, "t", &t.desc.schema).unwrap();
            let f = plan.filter.as_mut().unwrap();
            attach_dict_like_masks(f, &t.desc.parts, 4).unwrap();
            let crate::exec_v2::plan::NativePred::Like { dict_masks, .. } = f else {
                unreachable!()
            };
            let m = dict_masks.clone().unwrap();
            t.desc
                .parts
                .iter()
                .map(|p| m.get(p).cloned())
                .collect::<Vec<_>>()
        };
        assert_eq!(masks(&fast), masks(&slow), "{needle}");
    }
}

/// Exact `(count, byte sum, min)` per URL host over non-empty rows.
fn host_groups(rows: &[String]) -> HashMap<String, (u64, u64, String)> {
    let rx = regex::bytes::Regex::new(r"(?s)^https?://(?:www\.)?([^/]+)/.*$").unwrap();
    let mut m: HashMap<String, (u64, u64, String)> = HashMap::new();
    for u in rows.iter().filter(|u| !u.is_empty()) {
        let host = String::from_utf8(rx.replace(u.as_bytes(), &b"$1"[..]).into_owned()).unwrap();
        let e = m.entry(host).or_insert((0, 0, u.clone()));
        e.0 += 1;
        e.1 += u.len() as u64;
        if *u < e.2 {
            e.2 = u.clone();
        }
    }
    m
}

#[test]
fn url_host_group_by_uses_block_summaries_and_matches_fallback() {
    let (fast, slow, rows) = tables();
    // The dominant host fills whole blocks that the header alone answers; others don't.
    let d: &StringDictionary = fast.desc.parts[0].dict(1).unwrap().unwrap();
    let mono = (0..d.num_blocks())
        .filter(|&b| crate::exec_v2::group_by_fast::header_single_host_block(d, b).is_some())
        .count();
    assert!(
        mono >= 1 && mono < d.num_blocks(),
        "mono={mono} of {}",
        d.num_blocks()
    );
    // Block 0 holds the empty string: never answered from the header.
    assert!(crate::exec_v2::group_by_fast::header_single_host_block(d, 0).is_none());
    let want = host_groups(&rows);
    for having in [0u64, 1_000] {
        let sql = format!(
            "SELECT REGEXP_REPLACE(u, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS host, \
             AVG(octet_length(u)) AS l, COUNT(*) AS c, MIN(u) AS mn FROM t WHERE u <> '' \
             GROUP BY host HAVING COUNT(*) > {having}"
        );
        for t in [&fast, &slow] {
            let got = t.run(&sql, 4);
            assert_eq!(got.len(), want.values().filter(|v| v.0 > having).count());
            for r in &got {
                let host = r["host"].as_str().unwrap();
                let (c, bytes, mn) = &want[host];
                assert_eq!(r["c"].as_u64(), Some(*c), "{host}");
                let avg = r["l"].as_f64().unwrap();
                assert!((avg - *bytes as f64 / *c as f64).abs() < 1e-9, "{host}");
                assert_eq!(r["mn"].as_str(), Some(mn.as_str()), "{host}");
            }
        }
    }
}

#[test]
fn group_by_dict_count_reads_code_counts() {
    let (fast, slow, rows) = tables();
    // Pass 1 histograms come from the dictionary on LDK3 parts only.
    for (t, expect) in [(&fast, true), (&slow, false)] {
        let dicts = sorted_dicts(&t.desc, 1).unwrap().unwrap();
        for filter_sql in ["", " WHERE u <> ''"] {
            let plan = try_lower_sql(
                &format!("SELECT COUNT(*) FROM t{filter_sql}"),
                "t",
                &t.desc.schema,
            )
            .unwrap();
            let chunks =
                crate::exec_v2::build_pruned_chunks(&t.desc.parts, plan.filter.as_ref(), 4)
                    .unwrap();
            let cc = count_codes(&t.desc, plan.filter.as_ref(), &chunks, 1, &dicts, 4).unwrap();
            assert!(cc.from_dict.iter().all(|&f| f == expect));
            let total: u64 = cc.per_part.iter().flatten().map(|&c| c as u64).sum();
            let want = rows
                .iter()
                .filter(|u| filter_sql.is_empty() || !u.is_empty())
                .count();
            assert_eq!(total, want as u64);
        }
        // A filter on another column keeps the row scan.
        let plan =
            try_lower_sql("SELECT COUNT(*) FROM t WHERE k < 10", "t", &t.desc.schema).unwrap();
        let chunks =
            crate::exec_v2::build_pruned_chunks(&t.desc.parts, plan.filter.as_ref(), 4).unwrap();
        let cc = count_codes(&t.desc, plan.filter.as_ref(), &chunks, 1, &dicts, 4).unwrap();
        assert!(cc.from_dict.iter().all(|&f| !f));
    }
    let mut counts: HashMap<String, u64> = HashMap::new();
    for u in &rows {
        *counts.entry(u.clone()).or_insert(0) += 1;
    }
    let nonempty: HashMap<String, u64> = counts
        .iter()
        .filter(|(k, _)| !k.is_empty())
        .map(|(k, v)| (k.clone(), *v))
        .collect();
    for (sql, want) in [
        (
            "SELECT u, COUNT(*) AS c FROM t GROUP BY u ORDER BY c DESC LIMIT 10",
            &counts,
        ),
        (
            "SELECT u, COUNT(*) AS c FROM t WHERE u <> '' GROUP BY u ORDER BY c DESC LIMIT 10",
            &nonempty,
        ),
        (
            "SELECT 1, u, COUNT(*) AS c FROM t GROUP BY 1, u ORDER BY c DESC LIMIT 10",
            &counts,
        ),
    ] {
        for t in [&fast, &slow] {
            let got = t.run(sql, 4);
            crate::exec_v2::test_util::assert_topk(&got, want, 10, "c", |r| {
                r["u"].as_str().unwrap().to_string()
            });
        }
    }
}

/// `LIKE` masks of the single `LIKE` leaf of `sql`'s filter, built by `attach`.
fn leaf_masks(
    t: &TestTable,
    sql: &str,
    attach: fn(
        &mut crate::exec_v2::plan::NativePred,
        &[Arc<PartReader>],
        usize,
    ) -> Result<(), String>,
) -> Option<Arc<crate::exec_v2::filter::DictLikeMasks>> {
    let mut plan = try_lower_sql(sql, "t", &t.desc.schema).unwrap();
    let f = plan.filter.as_mut().unwrap();
    attach(f, &t.desc.parts, 4).unwrap();
    let crate::exec_v2::plan::NativePred::Like { dict_masks, .. } = f else {
        unreachable!()
    };
    dict_masks.clone()
}

#[test]
fn bounded_ordered_scans_attach_only_token_index_masks() {
    use crate::exec_v2::filter::attach_token_like_masks;
    let (fast, slow, rows) = tables();
    let sql = |needle: &str| format!("SELECT k FROM t WHERE u LIKE '%{needle}%'");
    // Exact token-index answer: the same exact masks as the full attach.
    let tok = leaf_masks(&fast, &sql("google"), attach_token_like_masks).unwrap();
    let full = leaf_masks(&fast, &sql("google"), attach_dict_like_masks).unwrap();
    for p in &fast.desc.parts {
        assert!(tok.get(p).is_some());
        assert_eq!(tok.get(p), full.get(p));
    }
    // Candidates only: a superset, never an exact mask from a dictionary scan.
    let cand = leaf_masks(&fast, &sql(".google."), attach_token_like_masks).unwrap();
    assert!(!cand.has_exact());
    assert!(fast.desc.parts.iter().all(|p| cand.candidates(p).is_some()));
    // `Fallback` (overflow token) and parts without a token index: nothing at all, where
    // the full attach scans every dictionary block.
    assert!(leaf_masks(&fast, &sql("https"), attach_token_like_masks).is_none());
    assert!(leaf_masks(&fast, &sql("https"), attach_dict_like_masks).is_some_and(|m| m.has_exact()));
    assert!(leaf_masks(&slow, &sql("google"), attach_token_like_masks).is_none());

    // End to end: the bounded ordered scan stays exact with every kind of mask.
    for needle in ["google", ".google.", "https", "zzzz", "Google"] {
        for neg in [false, true] {
            let q = format!(
                "SELECT k FROM t WHERE u {}LIKE '%{needle}%' ORDER BY k LIMIT 7",
                if neg { "NOT " } else { "" }
            );
            // `k` is the row's index within its part (30,000 rows per part).
            let mut exp: Vec<i64> = rows
                .chunks(30_000)
                .flat_map(|c| {
                    c.iter()
                        .enumerate()
                        .filter(|(_, u)| u.contains(needle) != neg)
                        .map(|(i, _)| i as i64)
                })
                .collect();
            exp.sort_unstable();
            exp.truncate(7);
            for t in [&fast, &slow] {
                let got: Vec<i64> = t
                    .run(&q, 4)
                    .iter()
                    .map(|r| r["k"].as_i64().unwrap())
                    .collect();
                assert_eq!(got, exp, "{q}");
            }
        }
    }
}

#[test]
fn coarse_mask_prefilter_matches_brute_force() {
    let (fast, slow, rows) = tables();
    // A sparse exact mask gets a coarse summary; a dense one does not.
    let sparse = leaf_masks(
        &fast,
        "SELECT k FROM t WHERE u LIKE '%google%'",
        attach_dict_like_masks,
    )
    .unwrap();
    let dense = leaf_masks(
        &fast,
        "SELECT k FROM t WHERE u LIKE '%example%'",
        attach_dict_like_masks,
    )
    .unwrap();
    for p in &fast.desc.parts {
        let (fine, coarse) = (sparse.get(p).unwrap(), sparse.coarse(p).unwrap());
        // Coarse bit `g` is set iff a code of group `g` is set.
        for g in 0..fine.len().div_ceil(4) {
            let any = fine[g * 4..(g * 4 + 4).min(fine.len())]
                .iter()
                .any(|&w| w != 0);
            assert_eq!((coarse[g / 64] >> (g % 64)) & 1 == 1, any, "group {g}");
        }
        assert!(dense.coarse(p).is_none());
    }
    // Row-level evaluation (a second column keeps the code-count path out), both
    // polarities, sparse and dense masks.
    for needle in ["google", "Google", "example", "zzzz", "δέλτα"] {
        for neg in [false, true] {
            let sql = format!(
                "SELECT COUNT(*) AS c FROM t WHERE u {}LIKE '%{needle}%' AND k >= 0",
                if neg { "NOT " } else { "" }
            );
            let want = rows.iter().filter(|u| u.contains(needle) != neg).count() as u64;
            for t in [&fast, &slow] {
                assert_eq!(t.run(&sql, 4)[0]["c"].as_u64(), Some(want), "{sql}");
            }
        }
    }
}

/// Two parts of 12 granules; `needleword` occurs only in granules 3 and 7 of part 0.
fn clustered() -> Vec<Vec<Col>> {
    (0..2)
        .map(|p| {
            let rows = 12 * 8_192;
            let mut k = Vec::new();
            let mut u = Vec::new();
            for i in 0..rows {
                let g = i / 8_192;
                k.push(i as i64);
                u.push(if p == 0 && (g == 3 || g == 7) && i % 97 == 0 {
                    format!("https://x.example/needleword/{}", i % 13)
                } else if i % 11 == 0 {
                    format!("https://www.google.com/search?q={}", i % 300)
                } else {
                    format!("https://www.big.example/page/{:06}", (i * 31 + p) % 20_000)
                });
            }
            vec![Col::I64(k), Col::Str(u)]
        })
        .collect()
}

#[test]
fn token_index_prunes_granules_for_positive_like_only() {
    use crate::exec_v2::{filter::prune_granules_native, plan::NativePred};
    let parts = clustered();
    let fast = TestTable::new(&["k", "u"], parts.clone());
    let mut slow = TestTable::new(&["k", "u"], parts.clone());
    downgrade(&mut slow, 1);
    let rows: Vec<(i64, String)> = parts
        .iter()
        .flat_map(|c| match (&c[0], &c[1]) {
            (Col::I64(k), Col::Str(u)) => k.iter().copied().zip(u.iter().cloned()),
            _ => unreachable!(),
        })
        .collect();
    let lowered = |sql: &str| {
        let mut plan = try_lower_sql(sql, "t", &fast.desc.schema).unwrap();
        let mut f = plan.filter.take().unwrap();
        attach_dict_like_masks(&mut f, &fast.desc.parts, 4).unwrap();
        f
    };
    let kept =
        |f: &NativePred, p: usize| prune_granules_native(&fast.desc.parts[p], Some(f)).unwrap();

    // Positive LIKE: only granules within the matching codes' spans survive (granules
    // 3..=7 of part 0, none of part 1); granules holding a match are never dropped.
    let in_span =
        |g: &[usize]| g.contains(&3) && g.contains(&7) && g.iter().all(|g| (3..=7).contains(g));
    let f = lowered("SELECT COUNT(*) FROM t WHERE u LIKE '%needleword%'");
    let NativePred::Like { dict_masks, .. } = &f else {
        unreachable!()
    };
    let m = dict_masks.clone().unwrap();
    assert!(m.granules(&fast.desc.parts[0]).is_some());
    assert!(in_span(&kept(&f, 0)));
    assert!(kept(&f, 1).is_empty());
    // A positive LIKE conjunct still prunes next to another column's predicate.
    let f = lowered("SELECT COUNT(*) FROM t WHERE k >= 0 AND u LIKE '%needleword%'");
    assert!(in_span(&kept(&f, 0)));
    // NOT LIKE and OR never prune by the token mask.
    for sql in [
        "SELECT COUNT(*) FROM t WHERE u NOT LIKE '%needleword%'",
        "SELECT COUNT(*) FROM t WHERE u LIKE '%needleword%' OR k < 10",
        "SELECT COUNT(*) FROM t WHERE NOT (u LIKE '%needleword%' AND k > 5)",
    ] {
        let f = lowered(sql);
        assert_eq!(kept(&f, 0), (0..12).collect::<Vec<_>>(), "{sql}");
    }

    type Pred = fn(i64, &str) -> bool;
    let cases: [(&str, Pred); 7] = [
        ("u LIKE '%needleword%'", |_, u| u.contains("needleword")),
        ("u NOT LIKE '%needleword%'", |_, u| {
            !u.contains("needleword")
        }),
        ("u LIKE '%needleword%' OR k < 10", |k, u| {
            u.contains("needleword") || k < 10
        }),
        ("k >= 30000 AND u LIKE '%needleword/1%'", |k, u| {
            k >= 30_000 && u.contains("needleword/1")
        }),
        ("NOT (u LIKE '%needleword%' AND k > 5)", |k, u| {
            !(u.contains("needleword") && k > 5)
        }),
        (
            "u LIKE '%needleword%' AND u NOT LIKE '%needleword/3%'",
            |_, u| u.contains("needleword") && !u.contains("needleword/3"),
        ),
        ("u LIKE '%google%' AND k < 20000", |k, u| {
            u.contains("google") && k < 20_000
        }),
    ];
    for (pred, keep) in cases {
        let hits: Vec<i64> = rows
            .iter()
            .filter(|(k, u)| keep(*k, u))
            .map(|r| r.0)
            .collect();
        let sum: i64 = hits.iter().sum();
        let sql = format!("SELECT COUNT(*) AS c, SUM(k) AS s FROM t WHERE {pred}");
        let mut first: Vec<i64> = hits.clone();
        first.sort_unstable();
        first.truncate(5);
        let top = format!("SELECT k FROM t WHERE {pred} ORDER BY k LIMIT 5");
        for t in [&fast, &slow] {
            for workers in [1, 4] {
                let r = &t.run(&sql, workers)[0];
                assert_eq!(r["c"].as_u64(), Some(hits.len() as u64), "{pred}");
                if !hits.is_empty() {
                    assert_eq!(r["s"].as_i64(), Some(sum), "{pred}");
                }
                let got: Vec<i64> = t
                    .run(&top, workers)
                    .iter()
                    .map(|r| r["k"].as_i64().unwrap())
                    .collect();
                assert_eq!(got, first, "{pred}");
            }
        }
    }
}
