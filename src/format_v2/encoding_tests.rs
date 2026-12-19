//! Round-trip and query tests for the Wave 2 storage encodings: frame-of-reference integers,
//! sorted `DictU16` / `DictU32` string dictionaries and byte-length `.lbin` subcolumns.

use std::{
    collections::BTreeMap,
    fs,
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};

use arrow::array::{
    Array, Date32Array, Int16Array, Int32Array, Int64Array, StringArray, TimestampMicrosecondArray,
};
use serde_json::Value;

use crate::{
    exec_v2::{
        filter::attach_dict_like_masks,
        plan::{LikePattern, NativePred},
        try_execute_native,
    },
    format_v2::{
        index::ColumnZoneMaps,
        raw::{decode_for_granule, RawBlockCursor, RawGranule, RawLenGranule},
        reader::{PartReader, StringDictionary},
        writer::{
            finalize_part_dir, write_i16_column, write_i32_column, write_i64_column,
            write_ts_micro_column, write_utf8_column, WrittenColumn, LBIN_HAS_BYTE_LENS,
        },
        ColEncoding, ColType, ColumnMeta, CompressionCodec, GRANULE_ROWS,
    },
    provider_v2::V2TableDesc,
};

static SEQ: AtomicU64 = AtomicU64::new(0);

struct TestDir(PathBuf);

impl TestDir {
    fn new(label: &str) -> Self {
        let p = std::env::temp_dir().join(format!(
            "pg_lamina_enc_{label}_{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).unwrap();
        Self(p)
    }

    fn sub(&self, name: &str) -> PathBuf {
        let p = self.0.join(name);
        fs::create_dir_all(&p).unwrap();
        p
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn meta(name: &str, col_type: ColType, w: &WrittenColumn) -> ColumnMeta {
    ColumnMeta {
        name: name.into(),
        col_type,
        pg_oid: col_type.default_pg_oid(),
        nullable: true,
        encoding: w.encoding,
        codec: w.codec,
        has_nulls: w.has_nulls,
        data_bytes: w.data_bytes,
    }
}

/// Decode every granule of an integer column through `RawBlockCursor` + `RawGranule`.
fn raw_ints(part: &PartReader, col: usize) -> Vec<Option<i64>> {
    let marks = part.marks(col).unwrap().to_vec();
    let cm = &part.meta().columns[col];
    let mut cur = RawBlockCursor::open(part, col).unwrap();
    let mut out = Vec::new();
    for g in 0..part.meta().granule_count as usize {
        let rows = part.meta().granule_row_count(g);
        let (s, e) = cur.load_granule(&marks, g).unwrap();
        let raw = RawGranule::decode_with_offsets(
            cm.col_type,
            cm.encoding,
            None,
            rows,
            cur.slice(s, e),
            &[],
            0,
        )
        .unwrap();
        out.extend((0..rows).map(|r| raw.get_i64(r)));
    }
    out
}

fn assert_int_column(part: &PartReader, col: usize, want: &[Option<i64>]) {
    assert_eq!(raw_ints(part, col), want, "raw cursor decode of col {col}");
    let granules: Vec<usize> = (0..part.meta().granule_count as usize).collect();
    let arr = part
        .read_column_granules(col, &granules, want.len())
        .unwrap();
    let got: Vec<Option<i64>> = match part.meta().columns[col].col_type {
        ColType::I16 => {
            let a = arr.as_any().downcast_ref::<Int16Array>().unwrap();
            (0..a.len())
                .map(|i| a.is_valid(i).then(|| a.value(i) as i64))
                .collect()
        }
        ColType::I32 => {
            let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
            (0..a.len())
                .map(|i| a.is_valid(i).then(|| a.value(i) as i64))
                .collect()
        }
        ColType::Date32 => {
            let a = arr.as_any().downcast_ref::<Date32Array>().unwrap();
            (0..a.len())
                .map(|i| a.is_valid(i).then(|| a.value(i) as i64))
                .collect()
        }
        ColType::I64 => {
            let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
            (0..a.len())
                .map(|i| a.is_valid(i).then(|| a.value(i)))
                .collect()
        }
        ColType::TsMicro => {
            let a = arr
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap();
            (0..a.len())
                .map(|i| a.is_valid(i).then(|| a.value(i)))
                .collect()
        }
        other => panic!("not an int column: {other:?}"),
    };
    assert_eq!(got, want, "arrow decode of col {col}");
}

fn split<T: Copy + Default>(vals: &[Option<T>]) -> (Vec<T>, Vec<bool>) {
    (
        vals.iter().map(|v| v.unwrap_or_default()).collect(),
        vals.iter().map(Option::is_some).collect(),
    )
}

#[test]
fn frame_of_ref_roundtrips_every_int_type() {
    let td = TestDir::new("for");
    let dir = td.sub("p");
    let n = GRANULE_ROWS * 4 + 77;
    let g = |i: usize| i / GRANULE_ROWS;

    // I16: granule 0 constant, then small negative ranges, nulls every 13th row.
    let i16v: Vec<Option<i16>> = (0..n)
        .map(|i| match (g(i), i % 13) {
            (_, 0) => None,
            (0, _) => Some(-7),
            _ => Some((i % 200) as i16 - 100),
        })
        .collect();
    // Wider columns use near-unique values so they stay frame-of-reference (repetitive
    // ones become integer dictionaries, see `int_dict_columns_*`).
    // I32: narrow per-granule range around a large negative base, granule 2 fully null.
    let i32v: Vec<Option<i32>> = (0..n)
        .map(|i| (g(i) != 2).then(|| -2_000_000_000 + i as i32))
        .collect();
    // Date32: consecutive days.
    let datev: Vec<Option<i32>> = (0..n).map(|i| Some(15_887 + i as i32)).collect();
    // I64: granule 3 spans the full i64 range (width 8), the rest are narrow with stride 11.
    let i64v: Vec<Option<i64>> = (0..n)
        .map(|i| {
            Some(match (g(i), i % 3) {
                (3, 0) => i64::MIN + i as i64,
                (3, 1) => i64::MAX - i as i64,
                (3, _) => i as i64,
                _ => 1_000_000_007 * 3 + i as i64 * 11,
            })
        })
        .collect();
    // TsMicro: distinct whole seconds in microseconds (scale 1_000_000), with nulls.
    let tsv: Vec<Option<i64>> = (0..n)
        .map(|i| (i % 101 != 0).then(|| (1_372_636_800 + i as i64) * 1_000_000))
        .collect();

    let (a, av) = split(&i16v);
    let w0 = write_i16_column(&dir, 0, &a, Some(&av), CompressionCodec::Zstd).unwrap();
    let (b, bv) = split(&i32v);
    let w1 = write_i32_column(&dir, 1, &b, Some(&bv), CompressionCodec::Zstd).unwrap();
    let (c, _) = split(&datev);
    let w2 = write_i32_column(&dir, 2, &c, None, CompressionCodec::Zstd).unwrap();
    let (d, _) = split(&i64v);
    let w3 = write_i64_column(&dir, 3, &d, None, CompressionCodec::Zstd).unwrap();
    let (e, ev) = split(&tsv);
    let w4 = write_i64_column(&dir, 4, &e, Some(&ev), CompressionCodec::Zstd).unwrap();
    for w in [&w0, &w1, &w2, &w3, &w4] {
        assert_eq!(w.encoding, ColEncoding::FrameOfRef);
        assert_eq!(w.codec, CompressionCodec::Zstd);
    }
    finalize_part_dir(
        &dir,
        n as u64,
        vec![],
        vec![
            meta("a", ColType::I16, &w0),
            meta("b", ColType::I32, &w1),
            meta("c", ColType::Date32, &w2),
            meta("d", ColType::I64, &w3),
            meta("e", ColType::TsMicro, &w4),
        ],
        None,
    )
    .unwrap();

    let part = PartReader::open(&dir).unwrap();
    let widen = |v: &[Option<i32>]| v.iter().map(|x| x.map(i64::from)).collect::<Vec<_>>();
    assert_int_column(
        &part,
        0,
        &i16v.iter().map(|x| x.map(i64::from)).collect::<Vec<_>>(),
    );
    assert_int_column(&part, 1, &widen(&i32v));
    assert_int_column(&part, 2, &widen(&datev));
    assert_int_column(&part, 3, &i64v);
    assert_int_column(&part, 4, &tsv);

    // Zone maps are computed on real values, not deltas.
    let ColumnZoneMaps::Fixed(zm) = part.zone_maps(3).unwrap() else {
        panic!("fixed zone maps")
    };
    assert_eq!(zm[3].min_i64(), i64::MIN + (GRANULE_ROWS * 3) as i64);
    assert!(zm[3].max_i64() > i64::MAX - (GRANULE_ROWS * 4) as i64);
    let ColumnZoneMaps::Fixed(zm) = part.zone_maps(1).unwrap() else {
        panic!("fixed zone maps")
    };
    assert_eq!(zm[2].null_count as usize, GRANULE_ROWS);

    // Whole-second microsecond timestamps (scale 1_000_000) shrink far below 8 B/row.
    let bin = fs::read(dir.join("col_4.bin")).unwrap();
    assert!(
        bin.len() < n * 2,
        "ts column: {} bytes for {n} rows",
        bin.len()
    );

    // SQL over FoR columns, including a filter and aggregates.
    let desc = V2TableDesc {
        table_id: 1,
        name: "t".into(),
        schema: part.meta().arrow_schema(),
        sort_keys: vec![],
        row_count: n as u64,
        parts: vec![Arc::new(part)],
    };
    let want_cnt = i16v.iter().filter(|v| v.is_some_and(|x| x < 0)).count();
    let got = try_execute_native("SELECT COUNT(*) AS c FROM t WHERE a < 0", &desc, 4)
        .unwrap()
        .unwrap();
    assert_eq!(got, vec![serde_json::json!({ "c": want_cnt })]);
    let want_sum: i64 = i32v.iter().flatten().map(|&x| x as i64).sum();
    let got = try_execute_native("SELECT SUM(b) AS s FROM t", &desc, 4)
        .unwrap()
        .unwrap();
    assert_eq!(got[0]["s"].as_f64().unwrap() as i64, want_sum);
}

#[test]
fn random_hashes_stay_plain_and_lz4_eligible() {
    let td = TestDir::new("hash");
    let dir = td.sub("p");
    let mut x = 0x9E37_79B9_7F4A_7C15u64;
    let vals: Vec<i64> = (0..GRANULE_ROWS * 2)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as i64
        })
        .collect();
    let w = write_i64_column(&dir, 0, &vals, None, CompressionCodec::Zstd).unwrap();
    assert_eq!(w.encoding, ColEncoding::Plain);
    finalize_part_dir(
        &dir,
        vals.len() as u64,
        vec![],
        vec![meta("h", ColType::I64, &w)],
        None,
    )
    .unwrap();
    let part = PartReader::open(&dir).unwrap();
    let want: Vec<Option<i64>> = vals.iter().copied().map(Some).collect();
    assert_int_column(&part, 0, &want);
}

#[test]
fn frame_of_ref_decode_rejects_corrupt_granules() {
    let mut out = Vec::new();
    assert!(decode_for_granule(ColType::I64, &[0, 1, 0], &mut out).is_err());
    // rows = 4, width = 3 (invalid)
    let mut g = vec![0u8];
    g.extend_from_slice(&4u32.to_le_bytes());
    g.push(3);
    g.extend_from_slice(&1u64.to_le_bytes());
    g.extend_from_slice(&0i64.to_le_bytes());
    g.extend_from_slice(&[0; 12]);
    assert!(decode_for_granule(ColType::I64, &g, &mut out).is_err());
    // width 1 but payload truncated
    g[5] = 1;
    g.truncate(g.len() - 10);
    assert!(decode_for_granule(ColType::I64, &g, &mut out).is_err());
    assert!(decode_for_granule(ColType::Utf8, &g, &mut out).is_err());
}

/// Collect a string column through `read_column_granules`.
fn read_strings(part: &PartReader, col: usize) -> Vec<Option<String>> {
    let granules: Vec<usize> = (0..part.meta().granule_count as usize).collect();
    let arr = part
        .read_column_granules(col, &granules, part.meta().row_count as usize)
        .unwrap();
    let a = arr.as_any().downcast_ref::<StringArray>().unwrap();
    (0..a.len())
        .map(|i| a.is_valid(i).then(|| a.value(i).to_string()))
        .collect()
}

fn assert_sorted_dict(dict: &StringDictionary, distinct: &[&str]) {
    assert!(dict.is_sorted());
    assert_eq!(dict.len(), distinct.len());
    let mut sorted: Vec<&str> = distinct.to_vec();
    sorted.sort_unstable();
    for (code, s) in sorted.iter().enumerate() {
        assert_eq!(dict.get_bytes(code as u32), s.as_bytes());
        assert_eq!(dict.binary_search(s.as_bytes()), Ok(code as u32));
    }
    assert_eq!(
        dict.empty_code(),
        sorted.first().filter(|s| s.is_empty()).map(|_| 0)
    );
    // Absent needles report their insertion point.
    let probe = |needle: &str| sorted.partition_point(|s| s.as_bytes() < needle.as_bytes()) as u32;
    for needle in ["", "\u{0}", "zzzz~", "m", "日"] {
        if !sorted.contains(&needle) {
            assert_eq!(dict.binary_search(needle.as_bytes()), Err(probe(needle)));
        }
    }
}

#[test]
fn dict_u16_is_sorted_and_roundtrips() {
    let td = TestDir::new("d16");
    let dir = td.sub("p");
    // First-seen order is deliberately not sorted.
    let distinct = ["zeta", "", "Ärger", "alpha", "日本語", "mid", "Zulu"];
    let n = GRANULE_ROWS + 500;
    let vals: Vec<Option<&str>> = (0..n)
        .map(|i| (i % 11 != 5).then(|| distinct[i % distinct.len()]))
        .collect();
    let w = write_utf8_column(&dir, 0, n, |r| vals[r], CompressionCodec::Zstd).unwrap();
    assert_eq!(w.encoding, ColEncoding::DictU16);
    finalize_part_dir(
        &dir,
        n as u64,
        vec![],
        vec![meta("s", ColType::Utf8, &w)],
        None,
    )
    .unwrap();
    let part = PartReader::open(&dir).unwrap();
    assert_sorted_dict(part.dict(0).unwrap().unwrap(), &distinct);
    let want: Vec<Option<String>> = vals.iter().map(|v| v.map(str::to_string)).collect();
    assert_eq!(read_strings(&part, 0), want);
}

#[test]
fn legacy_unsorted_dictionary_is_detected() {
    let mut raw = Vec::new();
    raw.extend_from_slice(&3u32.to_le_bytes());
    for off in [0u32, 1, 1, 3] {
        raw.extend_from_slice(&off.to_le_bytes());
    }
    raw.extend_from_slice(b"bab");
    let d = StringDictionary::from_raw(raw).unwrap();
    assert!(!d.is_sorted());
    assert_eq!(d.empty_code(), Some(1));
    assert_eq!(d.get_bytes(2), b"ab");

    // Offsets past the payload are rejected instead of panicking later.
    let mut bad = Vec::new();
    bad.extend_from_slice(&1u32.to_le_bytes());
    bad.extend_from_slice(&0u32.to_le_bytes());
    bad.extend_from_slice(&9u32.to_le_bytes());
    bad.extend_from_slice(b"ab");
    assert!(StringDictionary::from_raw(bad).is_err());
}

const DICT32_NDV: usize = 80_000;
const DICT32_ROWS: usize = 5 * DICT32_NDV;

/// Wide (>= 16 B) values with ASCII, multi-byte UTF-8 and one empty string.
fn dict32_value(id: usize) -> String {
    match id {
        0 => String::new(),
        _ if id % 9 == 0 => format!("https://例え.jp/ページ/{id:06}"),
        _ if id % 5 == 0 => format!("https://straße.de/weg/{id:06}"),
        _ => format!("https://example.com/path/{id:06}"),
    }
}

/// Row `r` of a part with `seed`; ids form a permutation so each value repeats 5 times.
fn dict32_row(r: usize, seed: usize) -> Option<String> {
    if (r + seed) % 97 == 0 {
        return None;
    }
    Some(dict32_value((r * 7919 + seed) % DICT32_NDV))
}

struct Dict32Fixture {
    _td: TestDir,
    desc: V2TableDesc,
    /// All rows across parts: `(k, u)`.
    rows: Vec<(i32, Option<String>)>,
}

/// Two parts with a `DictU32` wide string column `u` and an `I32` key `k`.
fn dict32_fixture() -> Dict32Fixture {
    let td = TestDir::new("d32");
    let mut parts = Vec::new();
    let mut rows = Vec::new();
    for (p, seed) in [(0usize, 0usize), (1, 13)] {
        let dir = td.sub(&format!("part{p}"));
        let us: Vec<Option<String>> = (0..DICT32_ROWS).map(|r| dict32_row(r, seed)).collect();
        let ks: Vec<i32> = (0..DICT32_ROWS).map(|r| (r % 7) as i32).collect();
        let wk = write_i32_column(&dir, 0, &ks, None, CompressionCodec::Zstd).unwrap();
        let wu = write_utf8_column(
            &dir,
            1,
            DICT32_ROWS,
            |r| us[r].as_deref(),
            CompressionCodec::Zstd,
        )
        .unwrap();
        assert_eq!(wu.encoding, ColEncoding::DictU32);
        assert_eq!(wu.codec, CompressionCodec::Zstd);
        assert!(dir.join("col_1.lbin").exists(), "wide DictU32 gets .lbin");
        assert!(
            !dir.join("col_1.bf").exists(),
            "dictionary columns skip .bf"
        );
        finalize_part_dir(
            &dir,
            DICT32_ROWS as u64,
            vec![],
            vec![meta("k", ColType::I32, &wk), meta("u", ColType::Utf8, &wu)],
            None,
        )
        .unwrap();
        rows.extend(ks.into_iter().zip(us));
        parts.push(Arc::new(PartReader::open(&dir).unwrap()));
    }
    let schema = parts[0].meta().arrow_schema();
    Dict32Fixture {
        _td: td,
        desc: V2TableDesc {
            table_id: 7,
            name: "t".into(),
            schema,
            sort_keys: vec![],
            row_count: rows.len() as u64,
            parts,
        },
        rows,
    }
}

fn count(desc: &V2TableDesc, sql: &str) -> u64 {
    let got = try_execute_native(sql, desc, 4)
        .unwrap()
        .unwrap_or_else(|| panic!("not executed natively: {sql}"));
    got[0]["c"].as_u64().unwrap()
}

#[test]
fn dict_u32_roundtrips_and_evaluates_predicates() {
    let fx = dict32_fixture();
    let part0 = &fx.desc.parts[0];

    // Round trip + sorted dictionary.
    let us0: Vec<Option<String>> = (0..DICT32_ROWS).map(|r| dict32_row(r, 0)).collect();
    assert_eq!(read_strings(part0, 1), us0);
    let distinct: Vec<String> = (0..DICT32_NDV).map(dict32_value).collect();
    let distinct_refs: Vec<&str> = distinct.iter().map(String::as_str).collect();
    assert_sorted_dict(part0.dict(1).unwrap().unwrap(), &distinct_refs);

    let brute = |f: &dyn Fn(&str) -> bool| {
        fx.rows
            .iter()
            .filter(|(_, u)| u.as_deref().is_some_and(f))
            .count() as u64
    };
    let present = dict32_value(4242);
    let absent = "https://example.com/path/zzz";
    let cases: Vec<(String, u64)> = vec![
        (
            format!("SELECT COUNT(*) AS c FROM t WHERE u = '{present}'"),
            brute(&|s| s == present),
        ),
        (
            format!("SELECT COUNT(*) AS c FROM t WHERE u = '{absent}'"),
            0,
        ),
        (
            format!("SELECT COUNT(*) AS c FROM t WHERE u <> '{present}'"),
            brute(&|s| s != present),
        ),
        (
            "SELECT COUNT(*) AS c FROM t WHERE u <> ''".into(),
            brute(&|s| !s.is_empty()),
        ),
        (
            "SELECT COUNT(*) AS c FROM t WHERE u = ''".into(),
            brute(&|s| s.is_empty()),
        ),
        (
            "SELECT COUNT(*) AS c FROM t WHERE u < 'https://example.com/path/040000'".into(),
            brute(&|s| s < "https://example.com/path/040000"),
        ),
        (
            "SELECT COUNT(*) AS c FROM t WHERE u >= 'https://straße.de/weg/050000'".into(),
            brute(&|s| s >= "https://straße.de/weg/050000"),
        ),
        (
            "SELECT COUNT(*) AS c FROM t WHERE u > 'https://example.com/path/000001'".into(),
            brute(&|s| s > "https://example.com/path/000001"),
        ),
        (
            "SELECT COUNT(*) AS c FROM t WHERE u <= ''".into(),
            brute(&|s| s.is_empty()),
        ),
        (
            "SELECT COUNT(*) AS c FROM t WHERE u BETWEEN 'https://example.com/path/010000' AND 'https://example.com/path/020000'".into(),
            brute(&|s| ("https://example.com/path/010000"..="https://example.com/path/020000").contains(&s)),
        ),
        (
            format!(
                "SELECT COUNT(*) AS c FROM t WHERE u IN ('{present}', '{absent}', '{}')",
                dict32_value(9)
            ),
            brute(&|s| s == present || s == dict32_value(9)),
        ),
        (
            format!("SELECT COUNT(*) AS c FROM t WHERE u NOT IN ('{present}')"),
            brute(&|s| s != present),
        ),
        (
            "SELECT COUNT(*) AS c FROM t WHERE u LIKE '%ページ/0042%'".into(),
            brute(&|s| s.contains("ページ/0042")),
        ),
        (
            "SELECT COUNT(*) AS c FROM t WHERE u NOT LIKE '%example%'".into(),
            brute(&|s| !s.contains("example")),
        ),
        (
            "SELECT COUNT(*) AS c FROM t WHERE u LIKE 'https://straße%'".into(),
            brute(&|s| s.starts_with("https://straße")),
        ),
        (
            "SELECT COUNT(*) AS c FROM t WHERE u LIKE '%7'".into(),
            brute(&|s| s.ends_with('7')),
        ),
        (
            "SELECT COUNT(*) AS c FROM t WHERE k = 3 AND u LIKE '%00%'".into(),
            fx.rows
                .iter()
                .filter(|(k, u)| *k == 3 && u.as_deref().is_some_and(|s| s.contains("00")))
                .count() as u64,
        ),
        (
            "SELECT COUNT(*) AS c FROM t WHERE NOT (u LIKE '%straße%')".into(),
            brute(&|s| !s.contains("straße")),
        ),
        (
            "SELECT COUNT(*) AS c FROM t WHERE u LIKE '%straße%' OR u = ''".into(),
            brute(&|s| s.contains("straße") || s.is_empty()),
        ),
    ];
    for (sql, want) in cases {
        assert_eq!(count(&fx.desc, &sql), want, "{sql}");
    }

    let got = try_execute_native("SELECT COUNT(DISTINCT u) AS c FROM t", &fx.desc, 4)
        .unwrap()
        .unwrap();
    assert_eq!(got[0]["c"].as_u64().unwrap(), DICT32_NDV as u64);
}

#[test]
fn like_masks_are_built_once_per_query_and_part() {
    let fx = dict32_fixture();
    let mut pred = NativePred::Like {
        col: 1,
        pattern: LikePattern::Contains("straße".as_bytes().to_vec()),
        negated: false,
        dict_masks: None,
    };
    attach_dict_like_masks(&mut pred, &fx.desc.parts, 4).unwrap();
    let NativePred::Like {
        dict_masks: Some(masks),
        ..
    } = &pred
    else {
        panic!("masks attached");
    };
    for part in &fx.desc.parts {
        let dict = part.dict(1).unwrap().unwrap();
        let mask = masks.get(part).expect("mask for every surviving part");
        for code in 0..dict.len() as u32 {
            let want = memchr::memmem::find(dict.get_bytes(code), "straße".as_bytes()).is_some();
            let got = (mask[code as usize / 64] >> (code % 64)) & 1 != 0;
            assert_eq!(got, want, "code {code}");
        }
    }
    // Negation shares the (un-negated) masks.
    let neg = pred.clone().negated();
    assert!(matches!(
        neg,
        NativePred::Like {
            negated: true,
            dict_masks: Some(_),
            ..
        }
    ));
}

fn avg_len_by_key(desc: &V2TableDesc, func: &str) -> BTreeMap<i64, (f64, u64)> {
    let sql =
        format!("SELECT k, AVG({func}(u)) AS l, COUNT(*) AS c FROM t WHERE u <> '' GROUP BY k");
    let got = try_execute_native(&sql, desc, 4)
        .unwrap()
        .unwrap_or_else(|| panic!("not executed natively: {sql}"));
    got.iter()
        .map(|row: &Value| {
            (
                row["k"].as_i64().unwrap(),
                (row["l"].as_f64().unwrap(), row["c"].as_u64().unwrap()),
            )
        })
        .collect()
}

fn brute_avg_len(rows: &[(i32, Option<String>)], char_len: bool) -> BTreeMap<i64, (f64, u64)> {
    let mut acc: BTreeMap<i64, (u64, u64)> = BTreeMap::new();
    for (k, u) in rows {
        let Some(s) = u.as_deref().filter(|s| !s.is_empty()) else {
            continue;
        };
        let len = if char_len { s.chars().count() } else { s.len() };
        let e = acc.entry(*k as i64).or_default();
        e.0 += len as u64;
        e.1 += 1;
    }
    acc.into_iter()
        .map(|(k, (sum, c))| (k, (sum as f64 / c as f64, c)))
        .collect()
}

fn assert_avg_maps_eq(got: &BTreeMap<i64, (f64, u64)>, want: &BTreeMap<i64, (f64, u64)>) {
    assert_eq!(got.len(), want.len());
    for (k, (l, c)) in want {
        let (gl, gc) = got[k];
        assert_eq!(gc, *c, "count for k={k}");
        assert!((gl - l).abs() < 1e-9, "avg for k={k}: {gl} vs {l}");
    }
}

#[test]
fn lbin_serves_char_and_byte_lengths_for_dict_and_plain_columns() {
    // DictU32 (wide, mixed ASCII / multi-byte).
    let fx = dict32_fixture();
    for (func, char_len) in [("length", true), ("octet_length", false)] {
        assert_avg_maps_eq(
            &avg_len_by_key(&fx.desc, func),
            &brute_avg_len(&fx.rows, char_len),
        );
    }

    // Plain (unique wide values) column, same queries.
    let td = TestDir::new("lbin_plain");
    let dir = td.sub("p");
    let n = GRANULE_ROWS * 2 + 31;
    let us: Vec<Option<String>> = (0..n)
        .map(|r| match r % 10 {
            0 => None,
            1 => Some(String::new()),
            2 | 3 => Some(format!("https://例え.jp/ユニーク/{r:08}")),
            _ => Some(format!("https://example.com/unique/{r:08}")),
        })
        .collect();
    let ks: Vec<i32> = (0..n).map(|r| (r % 3) as i32).collect();
    let wk = write_i32_column(&dir, 0, &ks, None, CompressionCodec::Zstd).unwrap();
    let wu = write_utf8_column(&dir, 1, n, |r| us[r].as_deref(), CompressionCodec::Zstd).unwrap();
    assert_eq!(wu.encoding, ColEncoding::Plain);
    finalize_part_dir(
        &dir,
        n as u64,
        vec![],
        vec![meta("k", ColType::I32, &wk), meta("u", ColType::Utf8, &wu)],
        None,
    )
    .unwrap();
    let part = Arc::new(PartReader::open(&dir).unwrap());

    // Every granule carries byte lengths; non-ASCII granules carry both arrays.
    let lmarks = part.len_marks(1).unwrap().unwrap().to_vec();
    let mut lcur = RawBlockCursor::open_len(&part, 1).unwrap();
    for g in 0..part.meta().granule_count as usize {
        let rows = part.meta().granule_row_count(g);
        let slice = lcur.read_granule_bytes(&lmarks, g).unwrap();
        assert_ne!(slice[0] & LBIN_HAS_BYTE_LENS, 0);
        let lr = RawLenGranule::decode(rows, slice).unwrap();
        assert!(lr.has_byte_lens());
        for r in 0..rows {
            let s = us[g * GRANULE_ROWS + r].as_deref();
            assert_eq!(lr.get_byte_len(r), s.map(|s| s.len() as u32));
            assert_eq!(lr.get_char_len(r), s.map(|s| s.chars().count() as u32));
        }
    }

    let desc = V2TableDesc {
        table_id: 8,
        name: "t".into(),
        schema: part.meta().arrow_schema(),
        sort_keys: vec![],
        row_count: n as u64,
        parts: vec![part],
    };
    let rows: Vec<(i32, Option<String>)> = ks.into_iter().zip(us).collect();
    for (func, char_len) in [("length", true), ("octet_length", false)] {
        assert_avg_maps_eq(
            &avg_len_by_key(&desc, func),
            &brute_avg_len(&rows, char_len),
        );
    }
}

#[test]
fn legacy_lbin_granules_without_byte_lengths() {
    // flags: all_ascii = 0, u16 lengths, no byte-length bit; 2 rows of char lengths.
    let legacy = [0u8, 3, 0, 5, 0];
    let lr = RawLenGranule::decode(2, &legacy).unwrap();
    assert!(!lr.has_byte_lens());
    assert_eq!(lr.get_char_len(1), Some(5));
    assert_eq!(lr.get_byte_len(1), None);
    // Legacy all-ASCII granules: byte length == char length.
    let ascii = [2u8, 3, 0, 5, 0];
    let lr = RawLenGranule::decode(2, &ascii).unwrap();
    assert!(lr.has_byte_lens());
    assert_eq!(lr.get_byte_len(0), Some(3));
    // New non-ASCII granule: char lengths then byte lengths.
    let both = [LBIN_HAS_BYTE_LENS, 3, 0, 5, 0, 9, 0, 5, 0];
    let lr = RawLenGranule::decode(2, &both).unwrap();
    assert_eq!(lr.get_char_len(0), Some(3));
    assert_eq!(lr.get_byte_len(0), Some(9));
    assert_eq!(lr.get_len(1, false), Some(5));
    assert!(RawLenGranule::decode(2, &both[..7]).is_err());
}

// ---------------------------------------------------------------------------------------
// Wave 6: integer dictionaries, per-code statistics, duplicate index, length zone maps and
// the part metadata bundle.
// ---------------------------------------------------------------------------------------

const W6_ROWS: usize = 300_000;

/// Bijective scramble of `k` over the whole `i64` range (odd multiplier mod 2^64).
fn spread(k: usize) -> i64 {
    match k {
        0 => i64::MIN,
        1 => i64::MAX,
        _ => (k as i64).wrapping_mul(0x9E37_79B9_7F4A_7C15u64 as i64),
    }
}

/// Value of 64-row run `run` in column 1: a bijection, so each value is one run.
fn run_value(run: usize) -> i32 {
    1000 + 3 * ((run * 7919) % 4691) as i32
}

struct IntDictFixture {
    _td: TestDir,
    part: PartReader,
    cols: Vec<Vec<Option<i64>>>,
}

/// One part with every integer-dictionary shape plus columns that must stay FoR.
fn int_dict_fixture() -> IntDictFixture {
    let td = TestDir::new("idict");
    let dir = td.sub("p");
    let n = W6_ROWS;
    // 0: I32 with a wide range and NULLs -> IntDictU16.
    let c0: Vec<Option<i32>> = (0..n)
        .map(|i| (i % 17 != 3).then(|| ((i * 37) % 3000) as i32 - 1500))
        .collect();
    // 1: I32, one heavy value (42) in every granule plus granule-local runs of 64 rows in
    // scrambled (non-monotonic) order -> IntDictU16.
    let c1: Vec<Option<i32>> = (0..n)
        .map(|i| Some(if i % 100 == 0 { 42 } else { run_value(i / 64) }))
        .collect();
    // 2: I64 with 70,000 values over the whole i64 range and NULLs -> IntDictU32.
    let c2: Vec<Option<i64>> = (0..n)
        .map(|i| (i % 23 != 0).then(|| spread(i % 70_000)))
        .collect();
    // 3: sorted Date32 (a few days) -> IntDictU16.
    let c3: Vec<Option<i32>> = (0..n).map(|i| Some(15_887 + (i / 50_000) as i32)).collect();
    // 4: narrow I16 (FoR fits one byte) -> stays FoR.
    let c4: Vec<Option<i16>> = (0..n).map(|i| Some((i % 50) as i16)).collect();
    // 5: monotonic whole-second timestamps -> delta-varint FoR stays smaller.
    let c5: Vec<Option<i64>> = (0..n)
        .map(|i| Some((1_372_636_800 + (i / 2) as i64) * 1_000_000))
        .collect();

    let (a, av) = split(&c0);
    let w0 = write_i32_column(&dir, 0, &a, Some(&av), CompressionCodec::Zstd).unwrap();
    let (b, _) = split(&c1);
    let w1 = write_i32_column(&dir, 1, &b, None, CompressionCodec::Zstd).unwrap();
    let (c, cv) = split(&c2);
    let w2 = write_i64_column(&dir, 2, &c, Some(&cv), CompressionCodec::Zstd).unwrap();
    let (d, _) = split(&c3);
    let w3 = write_i32_column(&dir, 3, &d, None, CompressionCodec::Zstd).unwrap();
    let (e, _) = split(&c4);
    let w4 = write_i16_column(&dir, 4, &e, None, CompressionCodec::Zstd).unwrap();
    let (f, _) = split(&c5);
    let w5 = write_ts_micro_column(&dir, 5, &f, None, CompressionCodec::Zstd).unwrap();
    // A wide-range I16 (FoR needs 2 bytes) gets no dictionary either: 2-byte columns
    // never do.
    let wide16: Vec<i16> = (0..n).map(|i| ((i * 37) % 3000) as i16 - 1500).collect();
    let extra = TestDir::new("idict_i16");
    let w16 = write_i16_column(&extra.sub("p"), 0, &wide16, None, CompressionCodec::Zstd).unwrap();
    assert!(w16.encoding.int_dict_width().is_none());
    assert_eq!(
        [
            w0.encoding,
            w1.encoding,
            w2.encoding,
            w3.encoding,
            w4.encoding,
            w5.encoding
        ],
        [
            ColEncoding::IntDictU16,
            ColEncoding::IntDictU16,
            ColEncoding::IntDictU32,
            ColEncoding::IntDictU16,
            ColEncoding::FrameOfRef,
            ColEncoding::FrameOfRef,
        ]
    );
    assert_eq!(w0.codec, CompressionCodec::Zstd);
    assert_eq!(w2.codec, CompressionCodec::Zstd);
    assert!(w0.has_nulls && w2.has_nulls && !w1.has_nulls);
    finalize_part_dir(
        &dir,
        n as u64,
        vec![],
        vec![
            meta("a", ColType::I32, &w0),
            meta("b", ColType::I32, &w1),
            meta("c", ColType::I64, &w2),
            meta("d", ColType::Date32, &w3),
            meta("e", ColType::I16, &w4),
            meta("f", ColType::TsMicro, &w5),
        ],
        None,
    )
    .unwrap();
    let widen16 = |v: &[Option<i16>]| v.iter().map(|x| x.map(i64::from)).collect::<Vec<_>>();
    let widen32 = |v: &[Option<i32>]| v.iter().map(|x| x.map(i64::from)).collect::<Vec<_>>();
    IntDictFixture {
        part: PartReader::open(&dir).unwrap(),
        _td: td,
        cols: vec![
            widen32(&c0),
            widen32(&c1),
            c2,
            widen32(&c3),
            widen16(&c4),
            c5,
        ],
    }
}

#[test]
fn int_dict_columns_roundtrip_through_every_decode_path() {
    let fx = int_dict_fixture();
    let part = &fx.part;
    for (col, want) in fx.cols.iter().enumerate() {
        assert_int_column(part, col, want);
    }
    // Zone maps hold the real values (full i64 range on column 2).
    let ColumnZoneMaps::Fixed(zm) = part.zone_maps(2).unwrap() else {
        panic!("fixed zone maps")
    };
    assert_eq!(zm.iter().map(|z| z.min_i64()).min(), Some(i64::MIN));
    assert_eq!(zm.iter().map(|z| z.max_i64()).max(), Some(i64::MAX));
    assert_eq!(zm[0].null_count as usize, GRANULE_ROWS.div_ceil(23));

    // Compact codes decode to the same values through the dictionary.
    let dict = part.int_dict(2).unwrap().unwrap().clone();
    assert_eq!(dict.len(), 70_000);
    let marks = part.marks(2).unwrap().to_vec();
    let mut cur = RawBlockCursor::open_codes(part, 2).unwrap();
    for g in [0usize, 7, part.meta().granule_count as usize - 1] {
        let rows = part.meta().granule_row_count(g);
        let (s, e) = cur.load_granule(&marks, g).unwrap();
        let (valid, codes) =
            crate::format_v2::int_dict::decode_int_dict_codes(cur.slice(s, e), rows, 4).unwrap();
        for r in 0..rows {
            let want = fx.cols[2][g * GRANULE_ROWS + r];
            let ok = valid.is_none_or(|bm| crate::format_v2::raw::bit_is_set(bm, r));
            assert_eq!(ok, want.is_some());
            if ok {
                let code = u32::from_le_bytes(codes[r * 4..r * 4 + 4].try_into().unwrap());
                assert_eq!(Some(dict.value(code).unwrap()), want);
            }
        }
    }
    assert!(part.int_dict(4).unwrap().is_none());
}

/// `(count, first_granule, last_granule, granules)` of every value of `col`.
fn brute_value_stats(col: &[Option<i64>]) -> BTreeMap<i64, (u32, u32, u32, Vec<u32>)> {
    let mut m: BTreeMap<i64, (u32, u32, u32, Vec<u32>)> = BTreeMap::new();
    for (r, v) in col.iter().enumerate() {
        let Some(v) = v else { continue };
        let g = (r / GRANULE_ROWS) as u32;
        let e = m.entry(*v).or_insert((0, g, g, Vec::new()));
        e.0 += 1;
        e.2 = g;
        if e.3.last() != Some(&g) {
            e.3.push(g);
        }
    }
    m
}

#[test]
fn int_dict_code_stats_match_brute_force() {
    let fx = int_dict_fixture();
    let part = &fx.part;
    let ng = part.meta().granule_count as usize;
    for col in [0usize, 1, 2, 3] {
        let want = brute_value_stats(&fx.cols[col]);
        let dict = part.int_dict(col).unwrap().unwrap().clone();
        assert_eq!(dict.len(), want.len(), "ndv of col {col}");
        // Codes are value ranks.
        for (code, (v, (cnt, first, last, granules))) in want.iter().enumerate() {
            let code = code as u32;
            assert_eq!(dict.value(code).unwrap(), *v);
            assert_eq!(dict.search(*v).unwrap(), Ok(code));
            assert_eq!(
                part.code_granule_range(col, code).unwrap(),
                Some((*first, *last))
            );
            if code % 97 == 0 || *cnt >= 256 {
                let mask = part.codes_to_granule_mask(col, &[code]).unwrap().unwrap();
                assert_eq!(mask.len(), ng);
                for &g in granules {
                    assert!(
                        mask[g as usize],
                        "false negative col {col} code {code} g {g}"
                    );
                }
            }
            let _ = cnt;
        }
        // Counts per block and block max counts.
        let counts: Vec<u32> = want.values().map(|e| e.0).collect();
        for b in 0..dict.num_blocks() {
            let r = dict.block_codes(b);
            let bc: Vec<u32> = dict.block_counts(b).unwrap().iter().collect();
            assert_eq!(bc, counts[r.start as usize..r.end as usize]);
            assert_eq!(
                part.block_max_count(col, b).unwrap(),
                bc.iter().copied().max()
            );
        }
        // Top codes: count desc, code asc, exactly the most frequent.
        let top = part.top_codes(col).unwrap();
        let mut sorted: Vec<(u32, u32)> = counts
            .iter()
            .enumerate()
            .map(|(c, &n)| (c as u32, n))
            .collect();
        sorted.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
        sorted.truncate(crate::format_v2::code_stats::TOP_CODES_MAX);
        assert_eq!(top, sorted, "top codes of col {col}");
    }
    // Column 1: 42 is heavy in every granule and has exact postings in `.hgrn`.
    let dict = part.int_dict(1).unwrap().unwrap().clone();
    let code42 = dict.search(42).unwrap().unwrap();
    assert_eq!(
        part.top_codes(1).unwrap()[0],
        (code42, W6_ROWS.div_ceil(100) as u32)
    );
    let hg = part.heavy_granules(1).unwrap().expect(".hgrn for column 1");
    assert_eq!(
        hg.granules(code42).unwrap().unwrap(),
        (0..ng as u32).collect::<Vec<_>>()
    );
    // A granule-local code maps to exactly its granule.
    let local = dict.search(run_value(200) as i64).unwrap().unwrap();
    let mask = part.codes_to_granule_mask(1, &[local]).unwrap().unwrap();
    assert_eq!(mask.iter().filter(|&&m| m).count(), 1);
    assert!(part.code_granule_range(1, dict.len() as u32).is_err());
    // FoR columns have no code statistics.
    assert!(part.top_codes(4).unwrap().is_empty());
    assert!(part.codes_to_granule_mask(4, &[0]).unwrap().is_none());
}

#[test]
fn int_dict_columns_answer_sql() {
    let fx = int_dict_fixture();
    let cols = fx.cols.clone();
    let desc = V2TableDesc {
        table_id: 1,
        name: "t".into(),
        schema: fx.part.meta().arrow_schema(),
        sort_keys: vec![],
        row_count: W6_ROWS as u64,
        parts: vec![Arc::new(fx.part)],
    };
    let run = |sql: &str| {
        try_execute_native(sql, &desc, 4)
            .unwrap()
            .unwrap_or_else(|| panic!("not executed natively: {sql}"))
    };
    let want = cols[1].iter().filter(|v| **v == Some(42)).count();
    assert_eq!(
        run("SELECT COUNT(*) AS c FROM t WHERE b = 42"),
        vec![serde_json::json!({ "c": want })]
    );
    let want = cols[0].iter().flatten().filter(|&&v| v < -1000).count();
    assert_eq!(
        run("SELECT COUNT(*) AS c FROM t WHERE a < -1000"),
        vec![serde_json::json!({ "c": want })]
    );
    let want: i128 = cols[0].iter().flatten().map(|&v| v as i128).sum();
    assert_eq!(
        run("SELECT SUM(a) AS s FROM t")[0]["s"].as_f64().unwrap() as i128,
        want
    );
    let got = run("SELECT MIN(c) AS lo, MAX(c) AS hi FROM t");
    assert_eq!(got[0]["lo"].as_i64(), Some(i64::MIN));
    assert_eq!(got[0]["hi"].as_i64(), Some(i64::MAX));
    // GROUP BY on a dictionary column.
    let got = run("SELECT d, COUNT(*) AS c FROM t GROUP BY d ORDER BY c DESC, d LIMIT 3");
    let mut want: BTreeMap<i64, u64> = BTreeMap::new();
    for v in cols[3].iter().flatten() {
        *want.entry(*v).or_default() += 1;
    }
    let mut want: Vec<(i64, u64)> = want.into_iter().collect();
    want.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    assert_eq!(got.len(), 3);
    for (row, (d, c)) in got.iter().zip(&want) {
        assert_eq!(row["c"].as_u64(), Some(*c));
        assert!(
            row["d"].is_string() || row["d"].as_i64() == Some(*d),
            "{row}"
        );
    }
}

#[test]
fn dup_index_tracks_repeats_of_near_unique_columns() {
    let td = TestDir::new("dups");
    let dir = td.sub("p");
    let n = W6_ROWS;
    let mut vals: Vec<i64> = (0..n).map(|i| spread(i + 2)).collect();
    // Three repeated values: twice in granules 0 and 30, three times in granule 5.
    vals[GRANULE_ROWS * 30 + 1] = vals[3];
    vals[GRANULE_ROWS * 5 + 1] = vals[GRANULE_ROWS * 5];
    vals[GRANULE_ROWS * 5 + 2] = vals[GRANULE_ROWS * 5];
    let valid: Vec<bool> = (0..n).map(|i| i != 9).collect();
    let w0 = write_i64_column(&dir, 0, &vals, Some(&valid), CompressionCodec::Zstd).unwrap();
    assert!(matches!(
        w0.encoding,
        ColEncoding::Plain | ColEncoding::FrameOfRef
    ));
    // A fully unique column and a short column.
    let uniq: Vec<i64> = (0..n).map(|i| i as i64 * 7).collect();
    let w1 = write_i64_column(&dir, 1, &uniq, None, CompressionCodec::Zstd).unwrap();
    let short: Vec<i64> = (0..100).map(|i| i % 3).collect();
    let w2 = write_i64_column(&dir, 2, &short, None, CompressionCodec::Zstd).unwrap();
    assert!(dir.join("col_0.dups").exists() && dir.join("col_1.dups").exists());
    assert!(!dir.join("col_2.dups").exists());
    finalize_part_dir(
        &dir,
        n as u64,
        vec![],
        vec![
            meta("w", ColType::I64, &w0),
            meta("u", ColType::I64, &w1),
            meta("s", ColType::I64, &w2),
        ],
        None,
    )
    .unwrap();
    // Packed into the bundle.
    assert!(!dir.join("col_0.dups").exists());
    let part = PartReader::open(&dir).unwrap();
    let d = part.dup_index(0).unwrap().unwrap();
    assert_eq!(d.max_freq, 3);
    assert_eq!(d.entries.len(), 2);
    assert_eq!(d.find(vals[3]).unwrap().granules, vec![0, 30]);
    let e = d.find(vals[GRANULE_ROWS * 5]).unwrap();
    assert_eq!((e.count, e.granules.clone()), (3, vec![5]));
    let u = part.dup_index(1).unwrap().unwrap();
    assert!(u.is_unique() && u.max_freq == 1);
    assert!(part.dup_index(2).unwrap().is_none());
}

#[test]
fn len_zone_maps_match_rows() {
    let td = TestDir::new("lmm");
    let dir = td.sub("p");
    let n = GRANULE_ROWS * 3 + 123;
    // Column 0: plain (unique) wide strings; column 1: wide dictionary strings.
    let plain: Vec<Option<String>> = (0..n)
        .map(|r| match r % 9 {
            0 => None,
            1 => Some(String::new()),
            2 => Some(format!("日本語のテキスト/{r:08}/ü")),
            _ => Some(format!("https://example.com/unique/{r:010}")),
        })
        .collect();
    let dict: Vec<Option<String>> = (0..n)
        .map(|r| match r % 7 {
            0 => None,
            1 => Some(String::new()),
            2 => Some("ßtraße-mit-umlauten-äöü-1234".to_string()),
            _ => Some(format!("https://example.org/path/{:04}", r % 300)),
        })
        .collect();
    let w0 =
        write_utf8_column(&dir, 0, n, |r| plain[r].as_deref(), CompressionCodec::Zstd).unwrap();
    let w1 = write_utf8_column(&dir, 1, n, |r| dict[r].as_deref(), CompressionCodec::Zstd).unwrap();
    assert_eq!(w0.encoding, ColEncoding::Plain);
    assert_eq!(w1.encoding, ColEncoding::DictU16);
    finalize_part_dir(
        &dir,
        n as u64,
        vec![],
        vec![meta("p", ColType::Utf8, &w0), meta("d", ColType::Utf8, &w1)],
        None,
    )
    .unwrap();
    let part = PartReader::open(&dir).unwrap();
    for (col, rows) in [(0usize, &plain), (1, &dict)] {
        let zms = part
            .len_zone_maps(col)
            .unwrap()
            .expect("wide column has .lmm");
        assert_eq!(zms.len(), part.meta().granule_count as usize);
        for (g, zm) in zms.iter().enumerate() {
            let mut want = crate::format_v2::index::LenZoneMap::default();
            for v in &rows[g * GRANULE_ROWS..((g + 1) * GRANULE_ROWS).min(n)] {
                match v {
                    None => want.null_count += 1,
                    Some(s) => {
                        want.sum_byte_len += s.len() as u64;
                        want.sum_char_len += s.chars().count() as u64;
                        want.non_empty_count += u32::from(!s.is_empty());
                    }
                }
            }
            assert_eq!(*zm, want, "col {col} granule {g}");
        }
    }
}

#[test]
fn bundled_and_legacy_unbundled_parts_read_identically() {
    use crate::format_v2::{
        bundle::{MemberKind, PartBundle, BUNDLE_FILE},
        index::{KeyValue, PrimaryKeyIndex},
    };
    let td = TestDir::new("bundle");
    let dir = td.sub("p");
    let n = GRANULE_ROWS * 2 + 9;
    let ks: Vec<i32> = (0..n).map(|i| i as i32).collect();
    let us: Vec<Option<String>> = (0..n)
        .map(|r| (r % 5 != 0).then(|| format!("https://example.com/{:05}", r % 700)))
        .collect();
    let wk = write_i32_column(&dir, 0, &ks, None, CompressionCodec::Zstd).unwrap();
    let wu = write_utf8_column(&dir, 1, n, |r| us[r].as_deref(), CompressionCodec::Zstd).unwrap();
    let pk = PrimaryKeyIndex {
        key_types: vec![ColType::I32],
        entries: (0..n.div_ceil(GRANULE_ROWS))
            .map(|g| vec![KeyValue::I32((g * GRANULE_ROWS) as i32)])
            .collect(),
    };
    finalize_part_dir(
        &dir,
        n as u64,
        vec![0],
        vec![meta("k", ColType::I32, &wk), meta("u", ColType::Utf8, &wu)],
        Some(&pk),
    )
    .unwrap();
    for f in [
        "primary.idx",
        "col_0.mrk",
        "col_0.mm",
        "col_1.mrk",
        "col_1.mm",
        "col_1.lmrk",
    ] {
        assert!(!dir.join(f).exists(), "{f} is bundled");
    }
    let snapshot = |part: &PartReader| {
        let ints = raw_ints(part, 0);
        let strs = read_strings(part, 1);
        let marks: Vec<Vec<crate::format_v2::MarkEntry>> =
            (0..2).map(|c| part.marks(c).unwrap().to_vec()).collect();
        let lmm = part.len_zone_maps(1).unwrap().map(<[_]>::to_vec);
        let lmarks = part.len_marks(1).unwrap().map(<[_]>::to_vec);
        let pk_len = part.primary_index().unwrap().map(|p| p.entries.len());
        let zm = format!("{:?}", part.zone_maps(1).unwrap());
        (ints, strs, marks, lmm, lmarks, pk_len, zm)
    };
    let bundled = PartReader::open(&dir).unwrap();
    assert!(bundled.is_bundled());
    let want = snapshot(&bundled);
    assert_eq!(
        want.0,
        ks.iter().map(|&k| Some(k as i64)).collect::<Vec<_>>()
    );
    assert_eq!(want.5, Some(3));
    assert!(want.3.is_some() && want.4.is_some());
    drop(bundled);

    // Unpack the bundle into legacy standalone files: the reader falls back to them.
    let b = PartBundle::open(&dir).unwrap().unwrap();
    if let Some(bytes) = b.read(MemberKind::PrimaryIdx, 0).unwrap() {
        fs::write(dir.join("primary.idx"), bytes).unwrap();
    }
    for col in 0..2 {
        for kind in MemberKind::PER_COLUMN {
            if let Some(bytes) = b.read(kind, col).unwrap() {
                fs::write(dir.join(kind.file_name(col)), bytes).unwrap();
            }
        }
    }
    drop(b);
    fs::remove_file(dir.join(BUNDLE_FILE)).unwrap();
    let legacy = PartReader::open(&dir).unwrap();
    assert!(!legacy.is_bundled());
    assert_eq!(snapshot(&legacy), want);
    // A legacy part written before `.lmm` simply has no length zone maps.
    fs::remove_file(dir.join("col_1.lmm")).unwrap();
    let older = PartReader::open(&dir).unwrap();
    assert!(older.len_zone_maps(1).unwrap().is_none());
    assert_eq!(read_strings(&older, 1), want.1);
}

#[test]
fn string_ldk4_dictionary_has_code_stats_and_heavy_postings() {
    use crate::format_v2::code_stats::CodeStatsView;
    let td = TestDir::new("ldk4");
    let dir = td.sub("p");
    let n = W6_ROWS;
    // "hot" in every 50th row (heavy, all granules); other values granule-local.
    let vals: Vec<Option<String>> = (0..n)
        .map(|r| match r % 50 {
            0 => Some("hot".to_string()),
            1 => None,
            _ => Some(format!("v{:07}", r / 20)),
        })
        .collect();
    let w = write_utf8_column(&dir, 0, n, |r| vals[r].as_deref(), CompressionCodec::Zstd).unwrap();
    assert_eq!(w.encoding, ColEncoding::DictU16);
    finalize_part_dir(
        &dir,
        n as u64,
        vec![],
        vec![meta("s", ColType::Utf8, &w)],
        None,
    )
    .unwrap();
    let part = PartReader::open(&dir).unwrap();
    let dict = part.dict(0).unwrap().unwrap().clone();
    assert!(dict.has_code_counts() && dict.len() > 4096);
    let ng = part.meta().granule_count;
    assert_eq!(dict.stats_num_granules(), Some(ng));
    let hot = dict.binary_search(b"hot").unwrap();
    assert_eq!(part.top_codes(0).unwrap()[0], (hot, n.div_ceil(50) as u32));
    assert_eq!(part.code_granule_range(0, hot).unwrap(), Some((0, ng - 1)));
    let hg = part.heavy_granules(0).unwrap().unwrap();
    assert_eq!(hg.granules(hot).unwrap().unwrap().len(), ng as usize);
    // Every value maps to granules that hold it (no false negatives), local ones narrowly.
    let probe = format!("v{:07}", 12_345 / 20 * 1);
    let code = dict.binary_search(probe.as_bytes()).unwrap();
    let mask = part.codes_to_granule_mask(0, &[code]).unwrap().unwrap();
    let rows: Vec<usize> = (0..n)
        .filter(|&r| vals[r].as_deref() == Some(probe.as_str()))
        .collect();
    for r in &rows {
        assert!(mask[r / GRANULE_ROWS]);
    }
    assert!(mask.iter().filter(|&&m| m).count() <= 2);
    for b in 0..dict.num_blocks() {
        let max = dict.block_counts(b).unwrap().iter().max();
        assert_eq!(part.block_max_count(0, b).unwrap(), max);
    }
    // SQL still works on the LDK4 column.
    let desc = V2TableDesc {
        table_id: 1,
        name: "t".into(),
        schema: part.meta().arrow_schema(),
        sort_keys: vec![],
        row_count: n as u64,
        parts: vec![Arc::new(part)],
    };
    assert_eq!(
        count(&desc, "SELECT COUNT(*) AS c FROM t WHERE s = 'hot'"),
        n.div_ceil(50) as u64
    );
}

#[test]
fn sparse_string_columns_get_non_empty_bitmask() {
    use crate::format_v2::bundle::{MemberKind, PartBundle, BUNDLE_FILE};
    let td = TestDir::new("nemp");
    let dir = td.sub("p");
    let n = 3 * GRANULE_ROWS + 10;
    // Column 0: dictionary with NULLs, non-empty in one row of 8. Column 1: dense.
    let sparse: Vec<Option<String>> = (0..n)
        .map(|r| match r % 8 {
            0 => Some(format!("v{}", r % 30)),
            1 => None,
            _ => Some(String::new()),
        })
        .collect();
    let w0 =
        write_utf8_column(&dir, 0, n, |r| sparse[r].as_deref(), CompressionCodec::Zstd).unwrap();
    let w1 = write_utf8_column(
        &dir,
        1,
        n,
        |r| Some(if r % 3 == 0 { "" } else { "x" }),
        CompressionCodec::Zstd,
    )
    .unwrap();
    assert!(dir.join("col_0.nemp").exists() && !dir.join("col_1.nemp").exists());
    finalize_part_dir(
        &dir,
        n as u64,
        vec![],
        vec![meta("s", ColType::Utf8, &w0), meta("d", ColType::Utf8, &w1)],
        None,
    )
    .unwrap();
    assert!(!dir.join("col_0.nemp").exists(), "packed into the bundle");
    let check = |part: &PartReader| {
        assert!(part.non_empty_index(1).unwrap().is_none());
        let nemp = part.non_empty_index(0).unwrap().unwrap();
        let mut rows = Vec::new();
        for g in 0..part.meta().granule_count as usize {
            let g_rows = part.meta().granule_row_count(g);
            nemp.collect_rows(g, g_rows, &mut rows).unwrap();
            let want: Vec<u16> = (0..g_rows)
                .filter(|&i| {
                    sparse[g * GRANULE_ROWS + i]
                        .as_ref()
                        .is_some_and(|s| !s.is_empty())
                })
                .map(|i| i as u16)
                .collect();
            assert_eq!(rows, want, "granule {g}");
            assert_eq!(nemp.granule_count(g) as usize, want.len());
        }
    };
    check(&PartReader::open(&dir).unwrap());
    // Legacy standalone layout: the reader opens `col_0.nemp` directly.
    let b = PartBundle::open(&dir).unwrap().unwrap();
    for col in 0..2 {
        for kind in MemberKind::PER_COLUMN {
            if let Some(bytes) = b.read(kind, col).unwrap() {
                fs::write(dir.join(kind.file_name(col)), bytes).unwrap();
            }
        }
    }
    drop(b);
    fs::remove_file(dir.join(BUNDLE_FILE)).unwrap();
    assert!(dir.join("col_0.nemp").exists());
    check(&PartReader::open(&dir).unwrap());
}
