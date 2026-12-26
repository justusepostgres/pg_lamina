//! Reference harness: run queries over part directories, and write test tables.

use std::{fs, path::{Path, PathBuf}, sync::Arc, time::Instant};

use crate::{
    dialect::SqlDialect,
    exec_v2::{try_execute_native_multi_with_stats, CatalogMap},
    format_v2::{reader::PartReader, writer::*, ColType, ColumnMeta, CompressionCodec, PartMetaExt},
    provider_v2::V2TableDesc,
};

/// `LAMINA_TABLES=name=dir1,dir2;name2=dir` `LAMINA_QUERIES=file` `LAMINA_OUT=file` `LAMINA_TRIES=n` `LAMINA_DIALECT=pg|ch`
#[test]
#[ignore]
fn run_parity_queries() {
    let env = |k: &str, d: &str| std::env::var(k).unwrap_or_else(|_| d.to_string());
    let mut catalog = CatalogMap::new();
    for t in env("LAMINA_TABLES", "").split(';') {
        let (name, dirs) = t.split_once('=').unwrap();
        let parts: Vec<Arc<PartReader>> = dirs.split(',').map(|d| Arc::new(PartReader::open(Path::new(d)).unwrap())).collect();
        let first = parts[0].clone();
        catalog.insert(name.to_string(), Arc::new(V2TableDesc {
            table_id: 1,
            name: name.to_string(),
            schema: first.arrow_schema(),
            sort_keys: first.meta().sort_keys.clone(),
            row_count: parts.iter().map(|p| p.meta().row_count).sum(),
            parts,
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        }));
    }
    let dialect = if env("LAMINA_DIALECT", "pg") == "pg" { SqlDialect::Postgres } else { SqlDialect::ClickHouse };
    let tries: usize = env("LAMINA_TRIES", "1").parse().unwrap();
    let workers = std::thread::available_parallelism().unwrap().get();
    let mut out = String::new();
    for (n, q) in fs::read_to_string(env("LAMINA_QUERIES", "")).unwrap().lines().filter(|l| !l.trim().is_empty()).enumerate() {
        let mut best = u128::MAX;
        let mut shown = String::new();
        for _ in 0..tries {
            let t = Instant::now();
            if env("LAMINA_EXPLAIN", "0") == "1" {
                shown = match crate::exec_v2::plan_explain_multi(q, &catalog, dialect) { Ok(s) => s.format_explain_lines().join("; "), Err(e) => format!("error: {}", e.replace('\n', " ")) };
                continue;
            }
            let memory: usize = env("LAMINA_MEMORY_MB", "8192").parse().unwrap();
            let r = try_execute_native_multi_with_stats(q, &catalog, workers, dialect, memory);
            best = best.min(t.elapsed().as_micros());
            shown = match r {
                Ok(Some((rows, _))) => serde_json::to_string(&rows).unwrap(),
                Ok(None) => "fallback".into(),
                Err(e) => format!("error: {}", e.replace('\n', " ")),
            };
        }
        out.push_str(&format!("{n}\t{best}\t{shown}\n"));
    }
    fs::write(env("LAMINA_OUT", ""), out).unwrap();
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 { self.next() % n }
}

fn add(metas: &mut Vec<ColumnMeta>, name: &str, ty: ColType, oid: Option<u32>, nullable: bool, w: WrittenColumn) {
    metas.push(ColumnMeta {
        name: name.into(), col_type: ty, pg_oid: oid.unwrap_or(ty.default_pg_oid()), nullable,
        encoding: w.encoding, codec: w.codec, has_nulls: w.has_nulls, data_bytes: w.data_bytes,
    });
}

fn write_events(dir: &PathBuf, first_id: i64, rows: usize, r: &mut Rng) {
    fs::create_dir_all(dir).unwrap();
    let z = CompressionCodec::Zstd;
    let l = CompressionCodec::Lz4;
    let mut m = Vec::new();
    let valid = |r: &mut Rng, one_in: u64| -> Vec<bool> { (0..rows).map(|_| r.below(one_in) != 0).collect() };
    let id: Vec<i64> = (0..rows as i64).map(|i| first_id + i).collect();
    add(&mut m, "id", ColType::I64, None, false, write_i64_column(dir, 0, &id, None, z).unwrap());
    let b: Vec<bool> = (0..rows).map(|_| r.below(3) == 0).collect();
    let v = valid(r, 5);
    add(&mut m, "flag", ColType::Bool, None, true, write_bool_column(dir, 1, &b, Some(&v), z).unwrap());
    let s: Vec<i16> = (0..rows).map(|_| r.below(40) as i16 - 20).collect();
    add(&mut m, "small", ColType::I16, None, false, write_i16_column(dir, 2, &s, None, l).unwrap());
    let i: Vec<i32> = (0..rows).map(|_| r.below(100000) as i32 - 50000).collect();
    let v = valid(r, 7);
    add(&mut m, "num", ColType::I32, None, true, write_i32_column(dir, 3, &i, Some(&v), z).unwrap());
    let g: Vec<i64> = (0..rows).map(|_| r.next() as i64).collect();
    add(&mut m, "big", ColType::I64, None, false, write_i64_column(dir, 4, &g, None, z).unwrap());
    let f: Vec<f64> = (0..rows).map(|_| match r.below(200) { 0 => f64::NAN, 1 => -0.0, 2 => f64::INFINITY, _ => r.below(1_000_000) as f64 / 64.0 - 5000.0 }).collect();
    let v = valid(r, 9);
    add(&mut m, "ratio", ColType::F64, None, true, write_f64_column(dir, 5, &f, Some(&v), z).unwrap());
    let p: Vec<f64> = (0..rows).map(|_| r.below(4000) as f64 * 0.25).collect();
    add(&mut m, "price", ColType::F64, None, false, write_f64_column(dir, 6, &p, None, l).unwrap());
    let d: Vec<i32> = (0..rows).map(|k| 15800 + (k / 400) as i32 + r.below(3) as i32).collect();
    add(&mut m, "day", ColType::Date32, None, false, write_i32_column(dir, 7, &d, None, z).unwrap());
    let t: Vec<i64> = (0..rows).map(|k| 1_365_120_000_000_000 + k as i64 * 37_000_000 + r.below(1_000_000) as i64).collect();
    let v = valid(r, 50);
    add(&mut m, "at", ColType::TsMicro, None, true, write_i64_column(dir, 8, &t, Some(&v), z).unwrap());
    let words = ["", "alpha", "Beta", "gamma ray", "дельта", "epsilon_5", "100%", "it's", "zeta\\n", "Alpha"];
    let c: Vec<Option<&str>> = (0..rows).map(|_| if r.below(11) == 0 { None } else { Some(words[r.below(10) as usize]) }).collect();
    add(&mut m, "kind", ColType::Utf8, None, true, write_utf8_column(dir, 9, rows, |i| c[i], z).unwrap());
    let u: Vec<String> = (0..rows).map(|k| format!("https://{}.example.com/p/{}?q={:x}", ["www", "shop", "m"][r.below(3) as usize], first_id + k as i64, r.next())).collect();
    add(&mut m, "url", ColType::Utf8, None, false, write_utf8_column(dir, 10, rows, |i| Some(u[i].as_str()), z).unwrap());
    let n: Vec<Option<String>> = (0..rows).map(|_| if r.below(4) == 0 { None } else { Some(format!("note {} {}", r.next(), "x".repeat(r.below(30) as usize))) }).collect();
    add(&mut m, "note", ColType::Utf8, None, true, write_utf8_column(dir, 11, rows, |i| n[i].as_deref(), l).unwrap());
    let e: Vec<String> = (0..rows).map(|_| format!("{:<6}", ["ab", "abc", "b", "zz 1", ""][r.below(5) as usize])).collect();
    add(&mut m, "code", ColType::Utf8, Some(1042), false, write_utf8_column_typed(dir, 12, rows, |i| Some(e[i].as_str()), z, true).unwrap());
    finalize_part_dir(dir, rows as u64, vec![], m, None).unwrap();
}

fn write_items(dir: &PathBuf, rows: usize, r: &mut Rng) {
    fs::create_dir_all(dir).unwrap();
    let z = CompressionCodec::Zstd;
    let mut m = Vec::new();
    let id: Vec<i32> = (0..rows).map(|i| i as i32 * 3 - 300).collect();
    add(&mut m, "item_id", ColType::I32, None, false, write_i32_column(dir, 0, &id, None, z).unwrap());
    let label: Vec<Option<String>> = (0..rows).map(|_| if r.below(8) == 0 { None } else { Some(["alpha", "Beta", "дельта", "none", "it's"][r.below(5) as usize].to_string()) }).collect();
    add(&mut m, "label", ColType::Utf8, None, true, write_utf8_column(dir, 1, rows, |i| label[i].as_deref(), z).unwrap());
    let w: Vec<f64> = (0..rows).map(|_| r.below(100) as f64 / 8.0).collect();
    add(&mut m, "weight", ColType::F64, None, false, write_f64_column(dir, 2, &w, None, z).unwrap());
    let p: Vec<i32> = (0..rows).map(|_| r.below(50) as i32 - 25).collect();
    let v: Vec<bool> = (0..rows).map(|_| r.below(6) != 0).collect();
    add(&mut m, "small", ColType::I32, None, true, write_i32_column(dir, 3, &p, Some(&v), z).unwrap());
    finalize_part_dir(dir, rows as u64, vec![0], m, None).unwrap();
}

/// Writes `events` (three parts) and `items` (one part) below `LAMINA_FIXTURES`.
#[test]
#[ignore]
fn write_parity_fixtures() {
    let root = PathBuf::from(std::env::var("LAMINA_FIXTURES").unwrap());
    let mut r = Rng(0x9E3779B97F4A7C15);
    write_events(&root.join("events/0"), 0, 30000, &mut r);
    write_events(&root.join("events/1"), 30000, 8192, &mut r);
    write_events(&root.join("events/2"), 40000, 301, &mut r);
    write_items(&root.join("items/0"), 500, &mut r);
}
