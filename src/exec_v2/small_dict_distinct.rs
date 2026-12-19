//! `GROUP BY [i16_col,] dict_col ... COUNT(DISTINCT int_col)` over small dictionaries.
//!
//! When every part encodes the string key as a dictionary and all parts together hold at
//! most 65,536 distinct strings, each part's codes map to one global string id through a
//! table built once from the dictionaries (a few hundred entries in practice). The group
//! key is then a pure integer, `(i16 key << 16) | string id`, so the scan does no string
//! hashing or dictionary lookups: with `WHERE dict_col <> ''` it decodes the string codes
//! first and reads the other columns only at non-empty rows (and not at all for granules
//! without one). `(value, group)` pairs collapse when adjacent, are radix-partitioned,
//! and each partition counts first sightings per group. Strings are resolved only for the
//! output groups.

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicUsize, Ordering as AtomOrd},
        Arc, Mutex,
    },
};

use crate::{
    exec_v2::{
        codes::{decode_codes, is_int_dict},
        filter::decode_col,
        flat_map::{for_each_marking_first, radix_256, FlatI64CountMap, FlatKey, PairKey},
        group_by::i64_to_typed_kv,
        plan::{
            AggItem, AggKind, CmpOp, GroupKeyExpr, GroupOutputItem, GroupOutputRef, NativePred,
        },
        pool::run_parallel,
        scan::{gather_i64, scan_chunks},
    },
    format_v2::{
        dict::DictBlockCursor, index::KeyValue, non_empty::NonEmptyIndex, raw::RawGranule,
        reader::StringDictionary, ColType,
    },
    provider_v2::V2TableDesc,
};

/// Most global string ids: they fill the low 16 bits of the group key.
const MAX_IDS: usize = 1 << 16;
/// Radix partitions of the `(value, group)` pairs.
const BUCKETS: usize = 256;
/// Distinct-column value of a NULL row when values are integer-dictionary codes.
const NULL_CODE: i64 = -1;

/// Columns of a matching query.
pub(super) struct SmallDictDistinctPlan {
    /// `(group key position, column)` of the optional `I16` key.
    int_key: Option<(usize, usize)>,
    str_key_pos: usize,
    str_col: usize,
    dist_col: usize,
}

/// `GROUP BY [i16_col,] utf8_col` (either order) with only `COUNT(DISTINCT int_col)`.
pub(super) fn detect_small_dict_distinct(
    group_keys: &[GroupKeyExpr],
    aggs: &[AggItem],
    col_types: &[ColType],
) -> Option<SmallDictDistinctPlan> {
    let [AggItem {
        kind: AggKind::CountDistinct(dist_col),
        ..
    }] = aggs
    else {
        return None;
    };
    if !matches!(
        col_types[*dist_col],
        ColType::I16 | ColType::I32 | ColType::I64 | ColType::Date32 | ColType::TsMicro
    ) || group_keys.is_empty()
        || group_keys.len() > 2
    {
        return None;
    }
    let (mut str_key, mut int_key) = (None, None);
    for (pos, gk) in group_keys.iter().enumerate() {
        match (gk, col_types.get(gk_col(gk)?)) {
            (GroupKeyExpr::Col(c), Some(ColType::Utf8)) if str_key.is_none() => {
                str_key = Some((pos, *c))
            }
            (GroupKeyExpr::Col(c), Some(ColType::I16)) if int_key.is_none() => {
                int_key = Some((pos, *c))
            }
            _ => return None,
        }
    }
    let (str_key_pos, str_col) = str_key?;
    Some(SmallDictDistinctPlan {
        int_key,
        str_key_pos,
        str_col,
        dist_col: *dist_col,
    })
}

fn gk_col(gk: &GroupKeyExpr) -> Option<usize> {
    match gk {
        GroupKeyExpr::Col(c) => Some(*c),
        _ => None,
    }
}

/// Global string ids of the dictionary codes of every part.
struct GlobalIds {
    /// `per_part[p][code]` = id.
    per_part: Vec<Vec<u32>>,
    /// String of each id.
    strings: Vec<Vec<u8>>,
}

/// String ids of a run.
enum Ids {
    /// One scanned part: ids are its dictionary codes.
    Single {
        dict: Arc<StringDictionary>,
    },
    Global(GlobalIds),
}

/// [`GlobalIds`] of `col`. `None` when a part does not dictionary-encode the column or
/// there are too many strings.
fn global_ids(desc: &V2TableDesc, col: usize) -> Result<Option<GlobalIds>, String> {
    let mut ids: HashMap<Vec<u8>, u32> = HashMap::new();
    let mut strings: Vec<Vec<u8>> = Vec::new();
    let mut per_part = Vec::with_capacity(desc.parts.len());
    for part in &desc.parts {
        let Some(dict) = part.dict(col)? else {
            return Ok(None);
        };
        if dict.len() > MAX_IDS {
            return Ok(None);
        }
        let mut cur = DictBlockCursor::new(dict);
        let mut map = Vec::with_capacity(dict.len());
        for code in 0..dict.len() as u32 {
            let s = cur.get(code)?;
            let id = match ids.get(s) {
                Some(&id) => id,
                None => {
                    if strings.len() == MAX_IDS {
                        return Ok(None);
                    }
                    let id = strings.len() as u32;
                    ids.insert(s.to_vec(), id);
                    strings.push(s.to_vec());
                    id
                }
            };
            map.push(id);
        }
        per_part.push(map);
    }
    Ok(Some(GlobalIds { per_part, strings }))
}

/// How a part's dictionary codes map to string ids.
#[derive(Clone, Copy)]
enum IdMap<'a> {
    /// `table[code]` = id (several parts share one id space).
    Table(&'a [u32]),
    /// One scanned part: the id is the code itself, below the dictionary length.
    Identity(usize),
}

impl IdMap<'_> {
    #[inline(always)]
    fn id(self, code: usize) -> Option<u32> {
        match self {
            Self::Table(t) => t.get(code).copied(),
            Self::Identity(len) => (code < len).then_some(code as u32),
        }
    }
}

/// Rows of a NULL-free dictionary granule whose string id is not `skip`, with their ids.
/// With `at`, only those ascending rows are read.
fn select_ids(
    raw: &RawGranule<'_>,
    ids: IdMap<'_>,
    skip: Option<u32>,
    at: Option<&[u16]>,
    rows_out: &mut Vec<u16>,
    ids_out: &mut Vec<u32>,
) -> Result<(), String> {
    rows_out.clear();
    ids_out.clear();
    const BAD: &str = "dictionary code out of range";
    let skip = skip.unwrap_or(u32::MAX);
    let mut push = |r: usize, code: usize| -> Result<(), String> {
        let id = ids.id(code).ok_or(BAD)?;
        if id != skip {
            rows_out.push(r as u16);
            ids_out.push(id);
        }
        Ok(())
    };
    if let Some(at) = at {
        let (bytes, width) = match raw {
            RawGranule::Utf8Dict {
                valid: None,
                codes_bytes,
                ..
            } => (*codes_bytes, 2),
            RawGranule::Utf8Dict32 {
                valid: None,
                codes_bytes,
                ..
            } => (*codes_bytes, 4),
            _ => return Err("expected a NULL-free dictionary granule".into()),
        };
        return at.iter().try_for_each(|&r| {
            let r = r as usize;
            let b = bytes
                .get(r * width..(r + 1) * width)
                .ok_or("row out of range of the dictionary granule")?;
            let code = if width == 2 {
                u16::from_le_bytes([b[0], b[1]]) as usize
            } else {
                u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize
            };
            push(r, code)
        });
    }
    match raw {
        RawGranule::Utf8Dict {
            valid: None,
            codes_bytes,
            ..
        } => codes_bytes
            .as_chunks::<2>()
            .0
            .iter()
            .enumerate()
            .try_for_each(|(r, b)| push(r, u16::from_le_bytes(*b) as usize)),
        RawGranule::Utf8Dict32 {
            valid: None,
            codes_bytes,
            ..
        } => codes_bytes
            .as_chunks::<4>()
            .0
            .iter()
            .enumerate()
            .try_for_each(|(r, b)| push(r, u32::from_le_bytes(*b) as usize)),
        _ => Err("expected a NULL-free dictionary granule".into()),
    }
}

/// Group key: the `I16` key in the high 16 bits, the string id in the low 16.
#[inline]
fn group_key(int_key: i64, id: u32) -> i32 {
    (((int_key as i16 as u16 as u32) << 16) | id) as i32
}

#[inline]
fn split_group_key(g: i32) -> (i64, u32) {
    (((g as u32) >> 16) as u16 as i16 as i64, g as u32 & 0xFFFF)
}

/// Run the plan with no filter or only `str_col <> ''` on NULL-free columns. `None` when
/// not applicable (the caller takes another path). Returns every group.
pub(super) fn run_small_dict_distinct(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    plan: &SmallDictDistinctPlan,
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
    workers: usize,
) -> Result<Option<Vec<Vec<KeyValue>>>, String> {
    let skip_empty = match filter {
        None => false,
        Some(NativePred::Cmp {
            col,
            op: CmpOp::Neq,
            val: KeyValue::Utf8(s),
        }) if *col == plan.str_col && s.is_empty() => true,
        Some(_) => return Ok(None),
    };
    // Every scanned granule in one part: that part's dictionary codes are the string ids
    // (no id table, no dictionary block read before the output groups).
    let single = chunks
        .first()
        .map(|&(p, _)| p)
        .filter(|&p| chunks.iter().all(|(q, _)| *q == p));
    // One scanned part with an integer-dictionary distinct column: its codes number the
    // values densely, so they are read instead of expanded values, and NULLs are coded as
    // `NULL_CODE` (codes are never negative).
    let dist_codes = single.is_some_and(|p| is_int_dict(&desc.parts[p], plan.dist_col));
    let scanned: Vec<usize> = match single {
        Some(p) => vec![p],
        None => (0..desc.parts.len()).collect(),
    };
    let null_free = scanned.iter().all(|&p| {
        let cols = &desc.parts[p].meta().columns;
        !cols[plan.str_col].has_nulls
            && (dist_codes || !cols[plan.dist_col].has_nulls)
            && plan.int_key.is_none_or(|(_, c)| !cols[c].has_nulls)
    });
    if !null_free {
        return Ok(None);
    }
    let ids = match single {
        Some(p) => {
            let Some(dict) = desc.parts[p].dict(plan.str_col)? else {
                return Ok(None);
            };
            if dict.len() > MAX_IDS {
                return Ok(None);
            }
            Ids::Single { dict: dict.clone() }
        }
        None => match global_ids(desc, plan.str_col)? {
            Some(g) => Ids::Global(g),
            None => return Ok(None),
        },
    };
    let empty_id = match &ids {
        Ids::Single { dict, .. } => dict.empty_code(),
        Ids::Global(g) => g
            .strings
            .iter()
            .position(|s| s.is_empty())
            .map(|i| i as u32),
    };
    let skip = if skip_empty { empty_id } else { None };
    let id_map = |p: usize| -> IdMap<'_> {
        match &ids {
            Ids::Single { dict, .. } => IdMap::Identity(dict.len()),
            Ids::Global(g) => IdMap::Table(&g.per_part[p]),
        }
    };
    #[cfg(test)]
    tests::SINGLE_PART.with(|c| c.set(matches!(ids, Ids::Single { .. })));
    // `str_col <> ''` with a `.nemp` bitmask: granules without a non-empty row are skipped
    // before any column is decoded, and sparse granules read codes only at non-empty rows.
    let mut nemps: Vec<Option<Arc<NonEmptyIndex>>> = vec![None; desc.parts.len()];
    if skip_empty {
        for &p in &scanned {
            nemps[p] = desc.parts[p].non_empty_index(plan.str_col)?;
        }
    }
    let pruned: Vec<(usize, Vec<usize>)>;
    let chunks = if nemps.iter().any(Option::is_some) {
        pruned = chunks
            .iter()
            .map(|(p, gs)| {
                let kept = match &nemps[*p] {
                    Some(n) => gs
                        .iter()
                        .copied()
                        .filter(|&g| n.granule_count(g) > 0)
                        .collect(),
                    None => gs.clone(),
                };
                (*p, kept)
            })
            .filter(|(_, gs)| !gs.is_empty())
            .collect();
        &pruned[..]
    } else {
        chunks
    };

    struct Scan {
        buckets: Vec<Vec<PairKey>>,
        rows: Vec<u16>,
        ids: Vec<u32>,
        vals: Vec<i64>,
        keys: Vec<i64>,
        sparse: Vec<u16>,
    }
    let scans = scan_chunks(
        desc,
        None,
        chunks,
        workers,
        || Scan {
            buckets: (0..BUCKETS).map(|_| Vec::new()).collect(),
            rows: Vec::new(),
            ids: Vec::new(),
            vals: Vec::new(),
            keys: Vec::new(),
            sparse: Vec::new(),
        },
        |st, p, part, g, pool, _| {
            let rows = part.meta().granule_row_count(g);
            let Scan {
                buckets,
                rows: sel,
                ids,
                vals,
                keys,
                sparse,
            } = st;
            let at = match &nemps[p] {
                Some(n) if (n.granule_count(g) as usize) * 2 < rows => {
                    n.collect_rows(g, rows, sparse)?;
                    Some(sparse.as_slice())
                }
                _ => None,
            };
            select_ids(
                &decode_col(part, &mut pool.cursors, plan.str_col, g, rows)?,
                id_map(p),
                skip,
                at,
                sel,
                ids,
            )?;
            if sel.is_empty() {
                return Ok(());
            }
            if dist_codes {
                let dc = decode_codes(part, &mut pool.cursors, plan.dist_col, g, rows)?;
                vals.clear();
                vals.extend(
                    sel.iter()
                        .map(|&r| dc.get(r as usize).map_or(NULL_CODE, i64::from)),
                );
            } else {
                gather_i64(
                    &decode_col(part, &mut pool.cursors, plan.dist_col, g, rows)?,
                    sel,
                    vals,
                );
            }
            match plan.int_key {
                Some((_, c)) => {
                    gather_i64(&decode_col(part, &mut pool.cursors, c, g, rows)?, sel, keys)
                }
                None => {
                    keys.clear();
                    keys.resize(sel.len(), 0);
                }
            }
            let mut last: Option<PairKey> = None;
            for ((&v, &k), &id) in vals.iter().zip(keys.iter()).zip(ids.iter()) {
                let pk = PairKey(v, group_key(k, id));
                if last != Some(pk) {
                    last = Some(pk);
                    buckets[radix_256(pk.bits())].push(pk);
                }
            }
            Ok(())
        },
    )?;

    // Each pair lives in one bucket, so its first sighting there is one more distinct
    // value of its group.
    let mut per_bucket: Vec<Vec<Vec<PairKey>>> = (0..BUCKETS).map(|_| Vec::new()).collect();
    for s in scans {
        for (b, v) in s.buckets.into_iter().enumerate() {
            if !v.is_empty() {
                per_bucket[b].push(v);
            }
        }
    }
    let slots: Vec<Mutex<Vec<Vec<PairKey>>>> = per_bucket.into_iter().map(Mutex::new).collect();
    let next = AtomicUsize::new(0);
    let partials: Vec<FlatI64CountMap> = run_parallel(workers.clamp(1, BUCKETS), |_| {
        let mut distinct = FlatI64CountMap::default();
        loop {
            let b = next.fetch_add(1, AtomOrd::Relaxed);
            let Some(slot) = slots.get(b) else {
                break;
            };
            let vecs = std::mem::take(&mut *slot.lock().unwrap());
            for_each_marking_first(&vecs, |PairKey(v, g), first| {
                if first {
                    // A NULL value still makes the group exist, but is not counted.
                    distinct.add(g as i64, u64::from(!dist_codes || v != NULL_CODE));
                }
            });
        }
        distinct
    });
    let mut totals = FlatI64CountMap::default();
    for m in partials {
        for (g, n) in m.iter() {
            totals.add(g, n);
        }
    }

    let num_keys = 1 + usize::from(plan.int_key.is_some());
    let mut out = Vec::with_capacity(totals.len());
    for (g, n) in totals.iter() {
        let (int_val, id) = split_group_key(g as i32);
        let mut kvs = vec![KeyValue::Null; num_keys];
        let bytes = match &ids {
            Ids::Single { dict, .. } => dict.try_get_bytes(id)?.to_vec(),
            Ids::Global(g) => g.strings[id as usize].clone(),
        };
        kvs[plan.str_key_pos] =
            KeyValue::Utf8(String::from_utf8(bytes).map_err(|_| "invalid UTF-8 in dictionary")?);
        if let Some((pos, c)) = plan.int_key {
            kvs[pos] = i64_to_typed_kv(Some(int_val), col_types[c], 0);
        }
        out.push(
            outputs
                .iter()
                .map(|o| match o.item_ref {
                    GroupOutputRef::Key(ki) => kvs[ki].clone(),
                    GroupOutputRef::Agg(_) => KeyValue::I64(n as i64),
                })
                .collect(),
        );
    }
    Ok(Some(out))
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use std::cell::Cell;

    use crate::{
        exec_v2::test_util::{kv_i64, Col, Rng, TestTable},
        format_v2::index::KeyValue,
    };

    thread_local! {
        /// Whether the last run on this thread used the single-part (code = id) path.
        pub(super) static SINGLE_PART: Cell<bool> = const { Cell::new(false) };
    }

    #[test]
    fn group_key_round_trips() {
        for k in [i16::MIN as i64, -1, 0, 1, 44, i16::MAX as i64] {
            for id in [0u32, 1, 165, 0xFFFF] {
                assert_eq!(super::split_group_key(super::group_key(k, id)), (k, id));
            }
        }
    }

    /// Parts with different (overlapping) dictionaries, empty strings in whole granules
    /// and scattered rows, negative `i16` keys and repeated user runs.
    #[test]
    fn multi_part_distinct_matches_brute_force() {
        let models = ["", "iPhone", "Galaxy", "Pixel", "Nokia 3310", "Ä-model"];
        let mut rng = Rng(3);
        let mut rows: Vec<(i16, String, i64)> = Vec::new();
        let mut cols = Vec::new();
        for p in 0..4usize {
            let (mut ph, mut md, mut us) = (vec![], vec![], vec![]);
            let mut user = 0i64;
            for i in 0..25_000usize {
                if rng.below(3) == 0 {
                    user = rng.below(2_000) as i64 - 300;
                }
                // Each part sees a different subset of models (different dictionaries).
                let m = if i < 8192 && p % 2 == 0 {
                    ""
                } else {
                    models[(rng.below(4) as usize + p) % models.len()]
                };
                let phone = rng.below(5) as i16 - 2;
                rows.push((phone, m.to_string(), user));
                ph.push(phone);
                md.push(m.to_string());
                us.push(user);
            }
            cols.push(vec![Col::I16(ph), Col::Str(md), Col::I64(us)]);
        }
        let t = TestTable::new(&["ph", "m", "u"], cols);
        for skip_empty in [true, false] {
            let mut by_m: HashMap<String, HashSet<i64>> = HashMap::new();
            let mut by_pm: HashMap<(i64, String), HashSet<i64>> = HashMap::new();
            for (ph, m, u) in &rows {
                if skip_empty && m.is_empty() {
                    continue;
                }
                by_m.entry(m.clone()).or_default().insert(*u);
                by_pm.entry((*ph as i64, m.clone())).or_default().insert(*u);
            }
            let filter = if skip_empty { "WHERE m <> ''" } else { "" };
            for workers in [1, 4] {
                let got = t.run(
                    &format!(
                        "SELECT m, COUNT(DISTINCT u) AS d FROM t {filter} GROUP BY m ORDER BY d DESC LIMIT 100"
                    ),
                    workers,
                );
                assert_eq!(got.len(), by_m.len());
                for r in &got {
                    let m = r["m"].as_str().unwrap();
                    assert_eq!(r["d"].as_u64().unwrap(), by_m[m].len() as u64, "{m}");
                }
                let got = t.run(
                    &format!(
                        "SELECT ph, m, COUNT(DISTINCT u) AS d FROM t {filter} GROUP BY ph, m \
                         ORDER BY d DESC LIMIT 1000"
                    ),
                    workers,
                );
                assert_eq!(got.len(), by_pm.len());
                for r in &got {
                    let key = (
                        r["ph"].as_i64().unwrap(),
                        r["m"].as_str().unwrap().to_string(),
                    );
                    assert_eq!(
                        r["d"].as_u64().unwrap(),
                        by_pm[&key].len() as u64,
                        "{key:?}"
                    );
                }
            }
        }
    }

    /// One part whose distinct column is an integer dictionary with NULLs: codes are read
    /// instead of values, NULLs are not counted, and an all-NULL group still appears with 0.
    #[test]
    fn single_part_int_dict_codes_with_nulls() {
        use crate::{exec_v2::test_util::Col::I64N, format_v2::ColEncoding};
        let models = ["", "iPhone", "Galaxy", "Pixel", "only-null"];
        let mut rng = Rng(21);
        let n = 400_000usize;
        let (mut ph, mut md, mut us) = (vec![], vec![], vec![]);
        let mut user = 0i64;
        for _ in 0..n {
            // Repetitive (dictionary) but over 65,536 distinct users (`u32` codes).
            if rng.below(2) == 0 {
                user = rng.below(90_000) as i64 * 1_000_003 - 7;
            }
            let m = models[rng.below(models.len() as u64) as usize];
            let u = (m != "only-null" && rng.below(9) != 0).then_some(user);
            ph.push(rng.below(3) as i16 - 1);
            md.push(m.to_string());
            us.push(u);
        }
        let t = TestTable::new(
            &["ph", "m", "u"],
            vec![vec![
                Col::I16(ph.clone()),
                Col::Str(md.clone()),
                I64N(us.clone()),
            ]],
        );
        assert_eq!(t.encoding(0, 2), ColEncoding::IntDictU32);
        // The fast path answers despite NULLs in the distinct column.
        let q = t.group_by("SELECT ph, m, COUNT(DISTINCT u) AS d FROM t GROUP BY ph, m");
        let col_types = t.col_types();
        let plan = super::detect_small_dict_distinct(&q.group_keys, &q.aggs, &col_types).unwrap();
        let fast = super::run_small_dict_distinct(
            &t.desc, None, &q.chunks, &plan, &col_types, &q.outputs, 4,
        )
        .unwrap();
        assert_eq!(fast.map(|rows| rows.len()), Some(15));
        for skip_empty in [true, false] {
            let mut by_m: HashMap<String, HashSet<i64>> = HashMap::new();
            let mut by_pm: HashMap<(i64, String), HashSet<i64>> = HashMap::new();
            for i in 0..n {
                if skip_empty && md[i].is_empty() {
                    continue;
                }
                let a = by_m.entry(md[i].clone()).or_default();
                let b = by_pm.entry((ph[i] as i64, md[i].clone())).or_default();
                if let Some(u) = us[i] {
                    a.insert(u);
                    b.insert(u);
                }
            }
            assert_eq!(by_m["only-null"].len(), 0);
            let filter = if skip_empty { "WHERE m <> ''" } else { "" };
            for workers in [1, 4] {
                let got = t.run(
                    &format!(
                        "SELECT m, COUNT(DISTINCT u) AS d FROM t {filter} GROUP BY m \
                         ORDER BY d DESC LIMIT 100"
                    ),
                    workers,
                );
                assert_eq!(got.len(), by_m.len());
                for r in &got {
                    let m = r["m"].as_str().unwrap();
                    assert_eq!(r["d"].as_u64().unwrap(), by_m[m].len() as u64, "{m}");
                }
                let got = t.run(
                    &format!(
                        "SELECT ph, m, COUNT(DISTINCT u) AS d FROM t {filter} GROUP BY ph, m \
                         ORDER BY d DESC LIMIT 1000"
                    ),
                    workers,
                );
                assert_eq!(got.len(), by_pm.len());
                for r in &got {
                    let key = (
                        r["ph"].as_i64().unwrap(),
                        r["m"].as_str().unwrap().to_string(),
                    );
                    assert_eq!(
                        r["d"].as_u64().unwrap(),
                        by_pm[&key].len() as u64,
                        "{key:?}"
                    );
                }
            }
        }
    }

    /// One part: dictionary codes are the ids (no id table); results match brute force
    /// with and without the `i16` key, with and without `<> ''`, and when a filter on a
    /// sorted multi-part table leaves only one part's granules.
    #[test]
    fn single_part_codes_are_ids() {
        let models = [
            "",
            "iPhone",
            "Galaxy",
            "Pixel",
            "Nokia 3310",
            "Ä-model",
            "zz",
        ];
        let mut rng = Rng(41);
        let n = 60_000usize;
        let (mut ph, mut md, mut us) = (vec![], vec![], vec![]);
        for _ in 0..n {
            ph.push(rng.below(5) as i16 - 2);
            md.push(models[rng.below(models.len() as u64) as usize].to_string());
            us.push(rng.below(3_000) as i64 * 17 - 400);
        }
        let t = TestTable::new(
            &["ph", "m", "u"],
            vec![vec![
                Col::I16(ph.clone()),
                Col::Str(md.clone()),
                Col::I64(us.clone()),
            ]],
        );
        let col_types = t.col_types();
        for skip_empty in [false, true] {
            let filter = if skip_empty { "WHERE m <> ''" } else { "" };
            let mut by_m: HashMap<String, HashSet<i64>> = HashMap::new();
            let mut by_pm: HashMap<(i64, String), HashSet<i64>> = HashMap::new();
            for i in 0..n {
                if skip_empty && md[i].is_empty() {
                    continue;
                }
                by_m.entry(md[i].clone()).or_default().insert(us[i]);
                by_pm
                    .entry((ph[i] as i64, md[i].clone()))
                    .or_default()
                    .insert(us[i]);
            }
            // Direct call: the single-part path answers.
            let q = t.group_by(&format!(
                "SELECT ph, m, COUNT(DISTINCT u) AS d FROM t {filter} GROUP BY ph, m"
            ));
            let plan =
                super::detect_small_dict_distinct(&q.group_keys, &q.aggs, &col_types).unwrap();
            let fast = super::run_small_dict_distinct(
                &t.desc,
                q.filter.as_ref(),
                &q.chunks,
                &plan,
                &col_types,
                &q.outputs,
                4,
            )
            .unwrap()
            .expect("fast path");
            assert!(SINGLE_PART.with(Cell::get));
            assert_eq!(fast.len(), by_pm.len());
            for workers in [1, 4] {
                let got = t.run(
                    &format!(
                        "SELECT m, COUNT(DISTINCT u) AS d FROM t {filter} GROUP BY m \
                         ORDER BY d DESC LIMIT 100"
                    ),
                    workers,
                );
                assert_eq!(got.len(), by_m.len());
                for r in &got {
                    let m = r["m"].as_str().unwrap();
                    assert_eq!(r["d"].as_u64().unwrap(), by_m[m].len() as u64, "{m}");
                }
                let got = t.run(
                    &format!(
                        "SELECT ph, m, COUNT(DISTINCT u) AS d FROM t {filter} GROUP BY ph, m \
                         ORDER BY d DESC LIMIT 1000"
                    ),
                    workers,
                );
                assert_eq!(got.len(), by_pm.len());
                for r in &got {
                    let key = (
                        r["ph"].as_i64().unwrap(),
                        r["m"].as_str().unwrap().to_string(),
                    );
                    assert_eq!(r["d"].as_u64().unwrap(), by_pm[&key].len() as u64);
                }
            }
        }

        // Two parts with different dictionaries, but only part 1's chunks scanned.
        let t2 = TestTable::new(
            &["ph", "m", "u"],
            vec![
                vec![
                    Col::I16(vec![1; 5000]),
                    Col::Str((0..5000).map(|i| format!("a{}", i % 9)).collect()),
                    Col::I64((0..5000).map(|i| i % 13).collect()),
                ],
                vec![
                    Col::I16(ph.clone()),
                    Col::Str(md.clone()),
                    Col::I64(us.clone()),
                ],
            ],
        );
        let q = t2.group_by("SELECT m, COUNT(DISTINCT u) AS d FROM t GROUP BY m");
        let plan = super::detect_small_dict_distinct(&q.group_keys, &q.aggs, &col_types).unwrap();
        let chunks: Vec<(usize, Vec<usize>)> =
            q.chunks.iter().filter(|(p, _)| *p == 1).cloned().collect();
        let got = super::run_small_dict_distinct(
            &t2.desc, None, &chunks, &plan, &col_types, &q.outputs, 4,
        )
        .unwrap()
        .expect("fast path");
        assert!(SINGLE_PART.with(Cell::get));
        let mut by_m: HashMap<String, usize> = HashMap::new();
        let mut sets: HashMap<String, HashSet<i64>> = HashMap::new();
        for i in 0..n {
            sets.entry(md[i].clone()).or_default().insert(us[i]);
        }
        for (k, v) in sets {
            by_m.insert(k, v.len());
        }
        assert_eq!(got.len(), by_m.len());
        for r in &got {
            let (
                crate::format_v2::index::KeyValue::Utf8(m),
                crate::format_v2::index::KeyValue::I64(d),
            ) = (&r[0], &r[1])
            else {
                panic!("{r:?}");
            };
            assert_eq!(by_m[m] as i64, *d, "{m}");
        }
        // All of part 0 + part 1: the multi-part id table.
        let _ = super::run_small_dict_distinct(
            &t2.desc, None, &q.chunks, &plan, &col_types, &q.outputs, 4,
        )
        .unwrap()
        .expect("fast path");
        assert!(!SINGLE_PART.with(Cell::get));
    }

    /// A mostly empty string key with a `.nemp` bitmask: all-empty granules are skipped and
    /// sparse granules read codes only at non-empty rows, in one part and across parts.
    #[test]
    fn sparse_key_uses_non_empty_bitmask() {
        let models = ["iPhone", "Galaxy", "Pixel", "Nokia"];
        let g = crate::format_v2::GRANULE_ROWS;
        let mut rng = Rng(41);
        let mut rows: Vec<(i16, String, i64)> = Vec::new();
        let mut cols = Vec::new();
        for p in 0..2usize {
            let (mut ph, mut md, mut us) = (vec![], vec![], vec![]);
            for i in 0..5 * g + 77 {
                // Odd granules: no model; elsewhere about one row in five.
                let m = if (i / g) % 2 == 1 || rng.below(5) != 0 {
                    ""
                } else {
                    models[(rng.below(4) as usize + p) % models.len()]
                };
                let phone = rng.below(3) as i16 - 1;
                let user = rng.below(500) as i64;
                rows.push((phone, m.to_string(), user));
                ph.push(phone);
                md.push(m.to_string());
                us.push(user);
            }
            cols.push(vec![Col::I16(ph), Col::Str(md), Col::I64(us)]);
        }
        let t = TestTable::new(&["ph", "m", "u"], cols);
        let col_types = t.col_types();
        let sql = "SELECT ph, m, COUNT(DISTINCT u) AS d FROM t WHERE m <> '' GROUP BY ph, m";
        let q = t.group_by(sql);
        let plan = super::detect_small_dict_distinct(&q.group_keys, &q.aggs, &col_types).unwrap();
        // All parts (shared ids), then each part alone (codes are ids).
        let one: Vec<Vec<(usize, Vec<usize>)>> = (0..2)
            .map(|p| q.chunks.iter().filter(|c| c.0 == p).cloned().collect())
            .collect();
        for chunks in [&q.chunks, &one[0], &one[1]] {
            let parts: Vec<usize> = chunks.iter().map(|c| c.0).collect();
            let before: Vec<usize> = (0..2)
                .map(|p| {
                    let n = t.desc.parts[p].non_empty_index(1).unwrap().unwrap();
                    n.collect_calls()
                })
                .collect();
            let got = super::run_small_dict_distinct(
                &t.desc,
                q.filter.as_ref(),
                chunks,
                &plan,
                &col_types,
                &q.outputs,
                4,
            )
            .unwrap()
            .expect("fast path");
            let mut sets: HashMap<(i64, String), HashSet<i64>> = HashMap::new();
            for (i, (ph, m, u)) in rows.iter().enumerate() {
                if !m.is_empty() && parts.contains(&(i / (5 * g + 77))) {
                    sets.entry((*ph as i64, m.clone())).or_default().insert(*u);
                }
            }
            assert_eq!(got.len(), sets.len());
            for r in &got {
                let (KeyValue::Utf8(m), KeyValue::I64(d)) = (&r[1], &r[2]) else {
                    panic!("row shape {r:?}");
                };
                let key = (kv_i64(&r[0]), m.clone());
                assert_eq!(*d as u64, sets[&key].len() as u64, "{key:?}");
            }
            for (p, &b) in before.iter().enumerate() {
                let n = t.desc.parts[p].non_empty_index(1).unwrap().unwrap();
                // Granules 0, 2 and 4 are sparse; 1, 3 and 5 are skipped unread.
                let want_calls = if parts.contains(&p) { 3 } else { 0 };
                assert_eq!(n.collect_calls() - b, want_calls, "part {p}");
            }
        }
    }
}
