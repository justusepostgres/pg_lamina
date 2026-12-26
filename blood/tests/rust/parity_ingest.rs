use std::{fs::File, path::PathBuf, sync::Arc, time::Instant};

use arrow::{
    array::*,
    datatypes::{DataType, Field, Int32Type, Schema, TimeUnit},
    record_batch::RecordBatch,
};
type F16 = <arrow::datatypes::Float16Type as ArrowPrimitiveType>::Native;
use parquet::{
    arrow::ArrowWriter,
    basic::{BrotliLevel, Compression, Encoding, GzipLevel, ZstdLevel},
    file::properties::{WriterProperties, WriterVersion},
    schema::types::ColumnPath,
};

use super::*;

fn rnd(s: &mut u64) -> u64 {
    *s = s.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
    (*s >> 29) ^ (*s >> 7)
}

fn batch(n: usize, seed: u64) -> RecordBatch {
    let mut s = seed;
    let mut cols: Vec<(&str, ArrayRef, bool)> = Vec::new();
    macro_rules! opt { ($e:expr) => { (0..n).map(|_| { let r = rnd(&mut s); if r % 11 == 0 { None } else { Some($e(r / 11)) } }).collect::<Vec<_>>() } }
    cols.push(("id", Arc::new(Int32Array::from((0..n as i32).map(|i| (i * 7919) % 1000).collect::<Vec<_>>())), false));
    cols.push(("b", Arc::new(BooleanArray::from(opt!(|r| r % 3 == 0))), true));
    cols.push(("i8", Arc::new(Int8Array::from(opt!(|r| r as i8))), true));
    cols.push(("i16", Arc::new(Int16Array::from(opt!(|r| r as i16))), true));
    cols.push(("i32", Arc::new(Int32Array::from(opt!(|r| r as i32))), true));
    cols.push(("i64", Arc::new(Int64Array::from(opt!(|r: u64| (r as i64).wrapping_mul(-7_046_029_254_386_353_131)))), true));
    cols.push(("small", Arc::new(Int64Array::from(opt!(|r| (r % 50) as i64 - 25))), true));
    cols.push(("u8", Arc::new(UInt8Array::from(opt!(|r| r as u8))), true));
    cols.push(("u16", Arc::new(UInt16Array::from(opt!(|r| r as u16))), true));
    cols.push(("u32", Arc::new(UInt32Array::from(opt!(|r| (r * 77) as u32))), true));
    cols.push(("u64", Arc::new(UInt64Array::from(opt!(|r| r))), true));
    cols.push(("f16", Arc::new(Float16Array::from(opt!(|r| F16::from_bits(r as u16 & 0xFBFF)))), true));
    cols.push(("f32", Arc::new(Float32Array::from(opt!(|r| (r % 9999) as f32 / 7.0 - 300.0))), true));
    cols.push(("f64", Arc::new(Float64Array::from(opt!(|r| match r % 40 { 0 => f64::NAN, 1 => -0.0, 2 => 0.0, 3 => f64::INFINITY, _ => (r % 99999) as f64 / 3.0 - 9000.0 }))), true));
    cols.push(("d", Arc::new(Date32Array::from(opt!(|r| (r % 40000) as i32 - 9000))), true));
    cols.push(("ts_s", Arc::new(TimestampSecondArray::from(opt!(|r| (r % 4_000_000_000) as i64 - 1_000_000_000))), true));
    cols.push(("ts_ms", Arc::new(TimestampMillisecondArray::from(opt!(|r| (r % 4_000_000_000_000) as i64 - 1_000_000_000_000))), true));
    cols.push(("ts_us", Arc::new(TimestampMicrosecondArray::from(opt!(|r| (r as i64) - 1_000_000_000_000))), true));
    cols.push(("ts_ns", Arc::new(TimestampNanosecondArray::from(opt!(|r| (r as i64) - 9_000_000_000_000))), true));
    let words = ["", "żółw", "alpha", "a much longer value that repeats now and then", "日本語テキスト", "x", "alphabet"];
    let t: Vec<Option<String>> = opt!(|r| if r % 5 == 0 { format!("unique-{r}") } else { words[(r % 7) as usize].to_string() });
    cols.push(("t", Arc::new(StringArray::from(t.clone())), true));
    let paths: Vec<Option<String>> = opt!(|r| format!("https://example.com/{}/page/{}?q={}", r % 10, r % 5000, r));
    cols.push(("path", Arc::new(StringArray::from(paths)), true));
    cols.push(("bin", Arc::new(BinaryArray::from_iter(opt!(|r: u64| if r % 9 == 0 { vec![0xFF, b'a', 0xC3] } else { words[(r % 7) as usize].as_bytes().to_vec() }))), true));
    let fixed: Vec<Option<Vec<u8>>> = opt!(|r| format!("{:05}", r % 100000).into_bytes());
    cols.push(("fixed", Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(fixed.iter().map(|x| x.as_deref()), 5).unwrap()), true));
    cols.push(("dict", Arc::new(t.iter().map(|x| x.as_deref()).collect::<DictionaryArray<Int32Type>>()), true));
    cols.push(("none", Arc::new(Int32Array::from(vec![None; n])), true));
    cols.push(("nothing", Arc::new(NullArray::new(n)), true));
    let schema = Schema::new(cols.iter().map(|(n, a, null)| Field::new(*n, a.data_type().clone(), *null)).collect::<Vec<_>>());
    RecordBatch::try_new(Arc::new(schema), cols.into_iter().map(|c| c.1).collect()).unwrap()
}

/// LAMINA_OUT: directory for the files.
#[test]
#[ignore]
fn write_parity_parquet() {
    let out = PathBuf::from(std::env::var("LAMINA_OUT").unwrap());
    let col = |c: &str| ColumnPath::from(c);
    let kinds: Vec<(&str, WriterVersion, bool, Compression, bool)> = vec![
        ("v1_plain", WriterVersion::PARQUET_1_0, false, Compression::UNCOMPRESSED, false),
        ("v1_dict_snappy", WriterVersion::PARQUET_1_0, true, Compression::SNAPPY, false),
        ("v2_dict_zstd", WriterVersion::PARQUET_2_0, true, Compression::ZSTD(ZstdLevel::default()), false),
        ("v2_delta_gzip", WriterVersion::PARQUET_2_0, false, Compression::GZIP(GzipLevel::default()), true),
        ("v1_delta_lz4raw", WriterVersion::PARQUET_1_0, false, Compression::LZ4_RAW, true),
        ("v2_plain_lz4", WriterVersion::PARQUET_2_0, false, Compression::LZ4, false),
        ("v2_none", WriterVersion::PARQUET_2_0, true, Compression::UNCOMPRESSED, false),
        ("v1_brotli", WriterVersion::PARQUET_1_0, true, Compression::BROTLI(BrotliLevel::default()), false),
    ];
    for (i, (name, version, dict, codec, special)) in kinds.into_iter().enumerate() {
        let mut p = WriterProperties::builder()
            .set_writer_version(version)
            .set_dictionary_enabled(dict)
            .set_compression(codec)
            .set_max_row_group_row_count(Some(17_001))
            .set_data_page_row_count_limit(3_000)
            .set_write_batch_size(500);
        if special {
            for c in ["id", "i8", "i16", "i32", "i64", "small", "u8", "u16", "u32", "u64", "d", "ts_s", "ts_ms", "ts_us", "ts_ns", "none"] { p = p.set_column_encoding(col(c), Encoding::DELTA_BINARY_PACKED); }
            for c in ["f16", "f32", "f64", "fixed"] { p = p.set_column_encoding(col(c), Encoding::BYTE_STREAM_SPLIT); }
            p = p.set_column_encoding(col("b"), Encoding::RLE);
            p = p.set_column_encoding(col("t"), Encoding::DELTA_LENGTH_BYTE_ARRAY);
            for c in ["path", "bin", "dict"] { p = p.set_column_encoding(col(c), Encoding::DELTA_BYTE_ARRAY); }
        }
        let b = batch(40_000, 77 + i as u64);
        let mut w = ArrowWriter::try_new(File::create(out.join(format!("{name}.parquet"))).unwrap(), b.schema(), Some(p.build())).unwrap();
        w.write(&b).unwrap();
        w.close().unwrap();
    }
}

/// Columns of text that means numbers, plain and with dictionaries, and numbers to be stored as text.
/// LAMINA_OUT: directory for the file.
#[test]
#[ignore]
fn write_parity_texts() {
    let out = PathBuf::from(std::env::var("LAMINA_OUT").unwrap());
    let n = 40_000;
    let b = batch(n, 5);
    let text = |c: &str| -> ArrayRef { arrow::compute::cast(b.column_by_name(c).unwrap(), &DataType::Utf8).unwrap() };
    let few: Vec<Option<String>> = (0..n).map(|i| if i % 13 == 0 { None } else { Some(format!("{}.5", i % 90)) }).collect();
    let mut cols: Vec<(&str, ArrayRef)> = vec![("few", Arc::new(StringArray::from(few)))];
    for c in ["b", "i16", "i32", "i64", "f64", "d", "ts_us"] { cols.push((c, text(c))); }
    for c in ["i8", "u8", "u16", "u32", "u64", "f16", "f32", "ts_s", "ts_ms", "ts_ns", "nothing"] { cols.push((c, b.column_by_name(c).unwrap().clone())); }
    cols.push(("double", b.column_by_name("f64").unwrap().clone()));
    cols.push(("day", b.column_by_name("d").unwrap().clone()));
    let schema = Schema::new(cols.iter().map(|(n, a)| Field::new(*n, a.data_type().clone(), true)).collect::<Vec<_>>());
    let b = RecordBatch::try_new(Arc::new(schema), cols.into_iter().map(|c| c.1).collect()).unwrap();
    let p = WriterProperties::builder().set_max_row_group_row_count(Some(17_001)).set_data_page_row_count_limit(3_000).build();
    let mut w = ArrowWriter::try_new(File::create(out.join("texts.parquet")).unwrap(), b.schema(), Some(p)).unwrap();
    w.write(&b).unwrap();
    w.close().unwrap();
}

/// LAMINA_IN: values as `tests/parity/generate_casts.py` writes them; LAMINA_OUT: file for the results.
#[test]
#[ignore]
fn run_parity_casts() {
    let mut out = String::new();
    for line in std::fs::read_to_string(std::env::var("LAMINA_IN").unwrap()).unwrap().lines() {
        let f: Vec<&str> = line.split('\t').collect();
        let done = if f[0] == "parse" {
            let text: ArrayRef = Arc::new(StringArray::from(vec![f[2].replace("\\t", "\t").replace("\\n", "\n").replace("\\\\", "\\")]));
            let to = match f[1] { "Bool" => DataType::Boolean, "I16" => DataType::Int16, "I32" => DataType::Int32, "I64" => DataType::Int64, "F64" => DataType::Float64, "Date32" => DataType::Date32, _ => DataType::Timestamp(TimeUnit::Microsecond, None) };
            direct_ingest::coerce_column(&text, &to).ok().map(|a| match f[1] {
                "Bool" => (a.as_boolean().value(0) as i64).to_string(),
                "F64" => (a.as_primitive::<arrow::datatypes::Float64Type>().value(0).to_bits() as i64).to_string(),
                "TsMicro" => a.as_primitive::<arrow::datatypes::TimestampMicrosecondType>().value(0).to_string(),
                "Date32" => a.as_primitive::<arrow::datatypes::Date32Type>().value(0).to_string(),
                _ => arrow::compute::cast(&a, &DataType::Int64).unwrap().as_primitive::<arrow::datatypes::Int64Type>().value(0).to_string(),
            })
        } else {
            let v: i64 = f[3].parse().unwrap();
            let x = f64::from_bits(v as u64);
            let tz = if f[2] == "utc" { Some("UTC") } else { None };
            // Without the time zone database only offsets have names.
            let tz = tz.map(|_| "+00:00");
            let a: ArrayRef = match f[1] {
                "Bool" => Arc::new(BooleanArray::from(vec![v != 0])),
                "U64" => Arc::new(UInt64Array::from(vec![v as u64])),
                "Half" => Arc::new(Float16Array::from(vec![F16::from_f64(x)])),
                "Float" => Arc::new(Float32Array::from(vec![x as f32])),
                "Double" => Arc::new(Float64Array::from(vec![x])),
                "Date" => Arc::new(Date32Array::from(vec![v as i32])),
                "DayMillis" => Arc::new(Date64Array::from(vec![v])),
                "Seconds" => Arc::new(TimestampSecondArray::from(vec![v]).with_timezone_opt(tz)),
                "Millis" => Arc::new(TimestampMillisecondArray::from(vec![v]).with_timezone_opt(tz)),
                "Micros" => Arc::new(TimestampMicrosecondArray::from(vec![v]).with_timezone_opt(tz)),
                "Nanos" => Arc::new(TimestampNanosecondArray::from(vec![v]).with_timezone_opt(tz)),
                _ => Arc::new(Int64Array::from(vec![v])),
            };
            direct_ingest::coerce_column(&a, &DataType::Utf8).ok().map(|a| a.as_string::<i32>().value(0).to_string())
        };
        out.push_str(&done.unwrap_or("error".into()));
        out.push('\n');
    }
    std::fs::write(std::env::var("LAMINA_OUT").unwrap(), out).unwrap();
}

/// LAMINA_IN: file, directory or pattern; LAMINA_KEYS: sort columns; LAMINA_OUT: directory for the parts.
#[test]
#[ignore]
fn run_parity_ingest() {
    let start = Instant::now();
    let out = PathBuf::from(std::env::var("LAMINA_OUT").unwrap());
    let files = expand_local_paths(&std::env::var("LAMINA_IN").unwrap(), true).unwrap();
    let raw: Vec<String> = std::env::var("LAMINA_KEYS").unwrap_or_default().split(',').filter(|s| !s.is_empty()).map(str::to_string).collect();
    let (total, schemas) = inspect_parquet_files(&files).unwrap();
    // "name:oid,..." stands in for schema_table.
    let explicit: Option<Vec<schema::SourceColumn>> = std::env::var("LAMINA_TYPES").ok().map(|t| t.split(',').map(|c| {
        let (name, oid) = c.split_once(':').unwrap();
        let oid: u32 = oid.parse().unwrap();
        let dt = schema::field_type(oid).unwrap();
        schema::SourceColumn { name: name.into(), type_oid: oid, arrow_type: schema::arrow_type_name(&dt).unwrap().to_owned(), attnum: None, atttypmod: None }
    }).collect());
    let (cols, idx, target) = direct_ingest::resolve_columns_for_files(&files, &schemas, explicit.as_deref()).unwrap();
    let keys = direct_ingest::resolve_sort_keys(&raw, &target).unwrap();
    let ords: Vec<usize> = keys.iter().map(|k| target.index_of(k).unwrap()).collect();
    let types: Vec<ColType> = target.fields().iter().map(|f| ColType::from_arrow(f.data_type()).unwrap()).collect();
    let ranges = compute_part_ranges(total);
    let workers = effective_workers();
    let read = |c: usize| read_parquet_column(&files, &idx[c], target.field(c).data_type(), types[c], total, string_width_constraint(&cols[c])).unwrap();
    let (perm, pks) = if ords.is_empty() { (None, None) } else {
        let kc: Vec<FlatColumn> = std::thread::scope(|s| {
            let h: Vec<_> = ords.iter().map(|&i| { let read = &read; s.spawn(move || read(i)) }).collect();
            h.into_iter().map(|h| h.join().unwrap()).collect()
        });
        let kt: Vec<ColType> = ords.iter().map(|&i| types[i]).collect();
        let bp: Vec<bool> = ords.iter().map(|&i| cols[i].type_oid == 1042).collect();
        let (p, x) = sort_keys_and_build_indexes(&kc, &kt, &bp, total, &ranges, workers);
        (Some(p), Some(x))
    };
    println!("sorted after {:?}", start.elapsed());
    let dirs: Vec<PathBuf> = (0..ranges.len()).map(|p| { let d = out.join(p.to_string()); std::fs::create_dir_all(&d).unwrap(); d }).collect();
    let text = Semaphore::new(1);
    let fixed = Semaphore::new(fixed_col_permits(crate::format_v2::block_cache::effective_ram_bytes(), workers));
    let next = AtomicUsize::new(0);
    let done: Vec<Mutex<Option<Vec<WrittenColumn>>>> = (0..cols.len()).map(|_| Mutex::new(None)).collect();
    std::thread::scope(|s| {
        for _ in 0..workers.min(cols.len()).max(1) {
            s.spawn(|| loop {
                let c = next.fetch_add(1, AtomOrd::Relaxed);
                if c >= cols.len() { break; }
                let sem = if types[c] == ColType::Utf8 { &text } else { &fixed };
                sem.acquire();
                let flat = read(c);
                let w = write_flat_column_to_parts(&flat, c, &dirs, &ranges, perm.as_deref(), CompressionCodec::Zstd, cols[c].type_oid == 1042).unwrap();
                drop(flat);
                sem.release();
                *done[c].lock().unwrap() = Some(w);
            });
        }
    });
    let done: Vec<Vec<WrittenColumn>> = done.into_iter().map(|m| m.into_inner().unwrap().unwrap()).collect();
    for (p, &(a, b)) in ranges.iter().enumerate() {
        let metas = (0..cols.len()).map(|c| { let w = &done[c][p]; ColumnMeta { name: cols[c].name.clone(), col_type: types[c], pg_oid: cols[c].type_oid, nullable: true, encoding: w.encoding, codec: w.codec, has_nulls: w.has_nulls, data_bytes: w.data_bytes } }).collect();
        finalize_part_dir(&dirs[p], (b - a) as u64, ords.clone(), metas, pks.as_ref().map(|v| &v[p])).unwrap();
    }
    println!("{total} rows, {} parts in {:?}", ranges.len(), start.elapsed());
}
