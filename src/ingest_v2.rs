//! Key-only parallel sort + late column permutation ingest for Format v2.
//!
//! For Parquet inputs, avoids all temporary disk I/O by:
//! 1. Reading ONLY the sort-key columns in parallel and sorting compact key tuples in RAM.
//! 2. Reading each of the remaining columns independently in parallel across worker threads,
//!    gathering rows via `perm: Vec<u32>` on the fly, and writing `8,192`-row granules
//!    directly into `$PGDATA/pg_lamina/<db_oid>/<table_id>/<part_id>/`.

use std::{
    cmp::Ordering,
    fs::{self, File},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicUsize, Ordering as AtomOrd},
        Condvar, Mutex,
    },
};

use arrow::{
    array::{
        Array, ArrayRef, BooleanArray, Date32Array, Float64Array, Int16Array, Int32Array,
        Int64Array, StringArray, TimestampMicrosecondArray,
    },
    datatypes::{DataType, SchemaRef},
};
use parquet::arrow::{
    arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReaderBuilder},
    ProjectionMask,
};
use pgrx::prelude::*;

use crate::{
    convert::{schema, Result},
    direct_ingest,
    format_v2::{
        index::{KeyValue, PrimaryKeyIndex},
        writer::{
            finalize_part_dir, publish_part_dir, write_bool_column, write_f64_column,
            write_i16_column, write_i32_column, write_i64_column, write_ts_micro_column,
            write_utf8_column, WrittenColumn,
        },
        ColType, ColumnMeta, GRANULE_ROWS,
    },
    native_store,
};

pub(crate) const TARGET_PART_ROWS: usize = 8_388_608; // ~8.39M rows per part (12 parts for 100M rows)
const MAX_PARTS: usize = 16;

/// Ingest parallelism cap. Peak ingest RAM is bounded by the column semaphores in
/// `ingest_parquet_v2` (1 UTF-8 + up to 8 fixed-width columns in flight) and the key sort's
/// 2x copy, not by thread count, so more threads mostly add sort / write throughput.
const MAX_INGEST_WORKERS: usize = 64;

fn effective_workers() -> usize {
    let configured = crate::QUERY_WORKERS.get();
    if configured > 0 {
        (configured as usize).min(MAX_INGEST_WORKERS)
    } else {
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4)
            .min(MAX_INGEST_WORKERS)
    }
}

/// Simple wildcard matcher supporting `*` and `?` for local file globs.
fn glob_matches(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star_pi, mut star_ti) = (None, 0usize);
    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_pi = Some(pi);
            star_ti = ti;
            pi += 1;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

pub(crate) fn expand_local_paths(path: &str, parquet_only: bool) -> Result<Vec<PathBuf>> {
    if path.is_empty() {
        return Err("input path cannot be empty".into());
    }
    let has_glob = path.contains('*') || path.contains('?') || path.contains('[');
    if has_glob {
        let p = Path::new(path);
        let parent = p
            .parent()
            .filter(|d| !d.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let pat = p
            .file_name()
            .and_then(|s| s.to_str())
            .ok_or_else(|| format!("invalid glob path: {path}"))?;
        let mut files = Vec::new();
        for entry in fs::read_dir(parent)
            .map_err(|e| format!("read directory '{}': {e}", parent.display()))?
        {
            let entry = entry?;
            let ep = entry.path();
            if ep.is_file() {
                if let Some(name) = ep.file_name().and_then(|s| s.to_str()) {
                    if glob_matches(pat, name) {
                        files.push(ep);
                    }
                }
            }
        }
        files.sort();
        if files.is_empty() {
            return Err(format!("no files matched pattern '{path}'").into());
        }
        return Ok(files);
    }

    let p = Path::new(path);
    if !p.exists() {
        return Err(format!("input path does not exist: '{path}'").into());
    }
    if p.is_file() {
        return Ok(vec![p.to_path_buf()]);
    }
    let mut files = Vec::new();
    for entry in fs::read_dir(p)? {
        let entry = entry?;
        let ep = entry.path();
        if ep.is_file() {
            if !parquet_only
                || ep
                    .extension()
                    .and_then(|s| s.to_str())
                    .is_some_and(|e| e.eq_ignore_ascii_case("parquet"))
            {
                files.push(ep);
            }
        }
    }
    files.sort();
    if files.is_empty() {
        return Err(format!("no input files found in directory '{path}'").into());
    }
    Ok(files)
}

/// Compact fixed-width sort key for up to 3 integer/date/timestamp/bool sort keys (28 bytes).
#[derive(Clone, Copy)]
struct FastKey3 {
    k0: i64,
    k1: i64,
    k2: i64,
    nulls: u8, // bit 0 = k0 null, bit 1 = k1 null, bit 2 = k2 null (ASC NULLS LAST)
    row_id: u32,
}

impl FastKey3 {
    #[inline]
    fn cmp_key(&self, other: &Self) -> Ordering {
        let n0a = self.nulls & 1;
        let n0b = other.nulls & 1;
        if n0a != n0b {
            return n0a.cmp(&n0b);
        }
        if n0a == 0 {
            let c = self.k0.cmp(&other.k0);
            if c != Ordering::Equal {
                return c;
            }
        }
        let n1a = self.nulls & 2;
        let n1b = other.nulls & 2;
        if n1a != n1b {
            return n1a.cmp(&n1b);
        }
        if n1a == 0 {
            let c = self.k1.cmp(&other.k1);
            if c != Ordering::Equal {
                return c;
            }
        }
        let n2a = self.nulls & 4;
        let n2b = other.nulls & 4;
        if n2a != n2b {
            return n2a.cmp(&n2b);
        }
        if n2a == 0 {
            let c = self.k2.cmp(&other.k2);
            if c != Ordering::Equal {
                return c;
            }
        }
        self.row_id.cmp(&other.row_id)
    }
}

/// Compact fixed-width sort key for 4–5 integer/date/timestamp/bool sort keys (48 bytes).
#[derive(Clone, Copy)]
struct FastKey5 {
    k: [i64; 5],
    nulls: u8, // bits 0..5 = k[i] null (ASC NULLS LAST)
    row_id: u32,
}

impl FastKey5 {
    #[inline]
    fn cmp_key(&self, other: &Self) -> Ordering {
        for i in 0..5 {
            let bit = 1u8 << i;
            let na = self.nulls & bit;
            let nb = other.nulls & bit;
            if na != nb {
                return na.cmp(&nb);
            }
            if na == 0 {
                let c = self.k[i].cmp(&other.k[i]);
                if c != Ordering::Equal {
                    return c;
                }
            }
        }
        self.row_id.cmp(&other.row_id)
    }
}

/// Parallel chunk sort + splitter-based parallel k-way merge.
/// Works for any key type with zero skew and full multi-core scaling.
fn parallel_sort_by<T: Send + Sync + Clone>(
    items: Vec<T>,
    workers: usize,
    cmp: impl Fn(&T, &T) -> Ordering + Send + Sync,
) -> Vec<T> {
    let n = items.len();
    if n <= 65_536 || workers <= 1 {
        let mut v = items;
        v.sort_unstable_by(&cmp);
        return v;
    }
    let w = workers.min(n / 16_384).max(1);
    let mut items = items;
    let chunk_size = n.div_ceil(w);

    // 1. Sort `w` chunks in parallel.
    std::thread::scope(|s| {
        for chunk in items.chunks_mut(chunk_size) {
            let cmp_ref = &cmp;
            s.spawn(move || {
                chunk.sort_unstable_by(cmp_ref);
            });
        }
    });

    if w == 1 {
        return items;
    }

    // 2. Pick `w - 1` balanced splitters by sampling 64 keys per sorted chunk.
    let chunks: Vec<&[T]> = items.chunks(chunk_size).collect();
    let mut samples = Vec::with_capacity(chunks.len() * 64);
    for ch in &chunks {
        let step = (ch.len() / 64).max(1);
        let mut idx = 0;
        while idx < ch.len() {
            samples.push(ch[idx].clone());
            idx += step;
        }
    }
    samples.sort_unstable_by(&cmp);
    let mut splitters = Vec::with_capacity(w - 1);
    for i in 1..w {
        let pos = (i * samples.len()) / w;
        splitters.push(samples[pos].clone());
    }

    // 3. Partition each sorted chunk by the splitters via binary search.
    let mut boundaries: Vec<Vec<usize>> = Vec::with_capacity(chunks.len());
    for ch in &chunks {
        let mut b = Vec::with_capacity(w + 1);
        b.push(0);
        for sp in &splitters {
            b.push(ch.partition_point(|x| cmp(x, sp) == Ordering::Less));
        }
        b.push(ch.len());
        boundaries.push(b);
    }

    // 4. K-way merge each output partition in parallel.
    let mut part_outputs: Vec<Vec<T>> = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(w);
        for p in 0..w {
            let chunks_ref = &chunks;
            let bounds_ref = &boundaries;
            let cmp_ref = &cmp;
            handles.push(s.spawn(move || {
                let total_p: usize = (0..chunks_ref.len())
                    .map(|c| bounds_ref[c][p + 1] - bounds_ref[c][p])
                    .sum();
                let mut out = Vec::with_capacity(total_p);

                // Linear min scan over k <= 32 sorted slices is faster than BinaryHeap.
                let mut cursors: Vec<(usize, usize, usize)> = (0..chunks_ref.len())
                    .filter_map(|c| {
                        let st = bounds_ref[c][p];
                        let en = bounds_ref[c][p + 1];
                        if st < en {
                            Some((c, st, en))
                        } else {
                            None
                        }
                    })
                    .collect();

                while !cursors.is_empty() {
                    if cursors.len() == 1 {
                        let (c, st, en) = cursors[0];
                        out.extend_from_slice(&chunks_ref[c][st..en]);
                        break;
                    }
                    let mut best = 0usize;
                    for i in 1..cursors.len() {
                        let (bc, bst, _) = cursors[best];
                        let (ic, ist, _) = cursors[i];
                        if cmp_ref(&chunks_ref[ic][ist], &chunks_ref[bc][bst]) == Ordering::Less {
                            best = i;
                        }
                    }
                    let (bc, bst, ben) = cursors[best];
                    out.push(chunks_ref[bc][bst].clone());
                    if bst + 1 < ben {
                        cursors[best].1 = bst + 1;
                    } else {
                        cursors.swap_remove(best);
                    }
                }
                out
            }));
        }
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    let mut result = Vec::with_capacity(n);
    for mut part in part_outputs.drain(..) {
        result.append(&mut part);
    }
    result
}

/// Flat UTF-8 column buffer with `u64` offsets (supports > 4 GiB string columns like ClickBench `URL`).
pub(crate) struct FlatUtf8 {
    offsets: Vec<u64>,
    data: Vec<u8>,
    valid: Option<Vec<bool>>,
}

impl FlatUtf8 {
    fn new(row_cap: usize) -> Self {
        let mut offsets = Vec::with_capacity(row_cap + 1);
        offsets.push(0);
        Self {
            offsets,
            data: Vec::new(),
            valid: None,
        }
    }

    fn push_array(&mut self, arr: &StringArray) {
        let n = arr.len();
        let prev_rows = self.offsets.len() - 1;
        if arr.null_count() > 0 && self.valid.is_none() {
            let mut v = vec![true; prev_rows];
            v.reserve(n);
            self.valid = Some(v);
        }
        if let Some(ref mut v) = self.valid {
            for i in 0..n {
                v.push(arr.is_valid(i));
            }
        }
        for i in 0..n {
            if arr.is_valid(i) {
                self.data.extend_from_slice(arr.value(i).as_bytes());
            }
            self.offsets.push(self.data.len() as u64);
        }
    }

    #[inline]
    fn get(&self, row: usize) -> Option<&str> {
        if let Some(ref v) = self.valid {
            if !v[row] {
                return None;
            }
        }
        let s = self.offsets[row] as usize;
        let e = self.offsets[row + 1] as usize;
        // SAFETY: populated exclusively from validated Arrow `StringArray`s.
        Some(unsafe { std::str::from_utf8_unchecked(&self.data[s..e]) })
    }
}

pub(crate) enum FlatColumn {
    Bool(Vec<bool>, Option<Vec<bool>>),
    I16(Vec<i16>, Option<Vec<bool>>),
    I32(Vec<i32>, Option<Vec<bool>>),
    I64(Vec<i64>, Option<Vec<bool>>),
    F64(Vec<f64>, Option<Vec<bool>>),
    Date32(Vec<i32>, Option<Vec<bool>>),
    TsMicro(Vec<i64>, Option<Vec<bool>>),
    Utf8(FlatUtf8),
}

impl FlatColumn {
    pub(crate) fn new(col_type: ColType, cap: usize) -> Self {
        match col_type {
            ColType::Bool => Self::Bool(Vec::with_capacity(cap), None),
            ColType::I16 => Self::I16(Vec::with_capacity(cap), None),
            ColType::I32 => Self::I32(Vec::with_capacity(cap), None),
            ColType::I64 => Self::I64(Vec::with_capacity(cap), None),
            ColType::F64 => Self::F64(Vec::with_capacity(cap), None),
            ColType::Date32 => Self::Date32(Vec::with_capacity(cap), None),
            ColType::TsMicro => Self::TsMicro(Vec::with_capacity(cap), None),
            ColType::Utf8 => Self::Utf8(FlatUtf8::new(cap)),
        }
    }

    pub(crate) fn push_array(&mut self, arr: &ArrayRef) -> std::result::Result<(), String> {
        fn push_nulls(valid: &mut Option<Vec<bool>>, prev_len: usize, arr: &dyn Array) {
            let n = arr.len();
            if arr.null_count() > 0 && valid.is_none() {
                let mut v = vec![true; prev_len];
                v.reserve(n);
                *valid = Some(v);
            }
            if let Some(ref mut v) = valid {
                for i in 0..n {
                    v.push(arr.is_valid(i));
                }
            }
        }

        match self {
            Self::Bool(vals, valid) => {
                let a = arr
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or("expected BooleanArray")?;
                push_nulls(valid, vals.len(), a);
                for i in 0..a.len() {
                    vals.push(a.is_valid(i) && a.value(i));
                }
            }
            Self::I16(vals, valid) => {
                let a = arr
                    .as_any()
                    .downcast_ref::<Int16Array>()
                    .ok_or("expected Int16Array")?;
                push_nulls(valid, vals.len(), a);
                vals.extend_from_slice(a.values());
            }
            Self::I32(vals, valid) => {
                let a = arr
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or("expected Int32Array")?;
                push_nulls(valid, vals.len(), a);
                vals.extend_from_slice(a.values());
            }
            Self::Date32(vals, valid) => {
                let a = arr
                    .as_any()
                    .downcast_ref::<Date32Array>()
                    .ok_or("expected Date32Array")?;
                push_nulls(valid, vals.len(), a);
                vals.extend_from_slice(a.values());
            }
            Self::I64(vals, valid) => {
                let a = arr
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or("expected Int64Array")?;
                push_nulls(valid, vals.len(), a);
                vals.extend_from_slice(a.values());
            }
            Self::TsMicro(vals, valid) => {
                let a = arr
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .ok_or("expected TimestampMicrosecondArray")?;
                push_nulls(valid, vals.len(), a);
                vals.extend_from_slice(a.values());
            }
            Self::F64(vals, valid) => {
                let a = arr
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or("expected Float64Array")?;
                push_nulls(valid, vals.len(), a);
                vals.extend_from_slice(a.values());
            }
            Self::Utf8(buf) => {
                let a = arr
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or("expected StringArray")?;
                buf.push_array(a);
            }
        }
        Ok(())
    }

    fn key_value_at(&self, row: usize) -> KeyValue {
        match self {
            Self::Bool(v, val) => {
                if val.as_ref().is_some_and(|b| !b[row]) {
                    KeyValue::Null
                } else {
                    KeyValue::Bool(v[row])
                }
            }
            Self::I16(v, val) => {
                if val.as_ref().is_some_and(|b| !b[row]) {
                    KeyValue::Null
                } else {
                    KeyValue::I16(v[row])
                }
            }
            Self::I32(v, val) => {
                if val.as_ref().is_some_and(|b| !b[row]) {
                    KeyValue::Null
                } else {
                    KeyValue::I32(v[row])
                }
            }
            Self::Date32(v, val) => {
                if val.as_ref().is_some_and(|b| !b[row]) {
                    KeyValue::Null
                } else {
                    KeyValue::Date32(v[row])
                }
            }
            Self::I64(v, val) => {
                if val.as_ref().is_some_and(|b| !b[row]) {
                    KeyValue::Null
                } else {
                    KeyValue::I64(v[row])
                }
            }
            Self::TsMicro(v, val) => {
                if val.as_ref().is_some_and(|b| !b[row]) {
                    KeyValue::Null
                } else {
                    KeyValue::TsMicro(v[row])
                }
            }
            Self::F64(v, val) => {
                if val.as_ref().is_some_and(|b| !b[row]) {
                    KeyValue::Null
                } else {
                    KeyValue::F64(v[row])
                }
            }
            Self::Utf8(buf) => match buf.get(row) {
                Some(s) => KeyValue::Utf8(s.to_string()),
                None => KeyValue::Null,
            },
        }
    }

    fn int_key_at(&self, row: usize) -> (bool, i64) {
        match self {
            Self::Bool(v, val) => {
                if val.as_ref().is_some_and(|b| !b[row]) {
                    (true, 0)
                } else {
                    (false, i64::from(v[row]))
                }
            }
            Self::I16(v, val) => {
                if val.as_ref().is_some_and(|b| !b[row]) {
                    (true, 0)
                } else {
                    (false, v[row] as i64)
                }
            }
            Self::I32(v, val) | Self::Date32(v, val) => {
                if val.as_ref().is_some_and(|b| !b[row]) {
                    (true, 0)
                } else {
                    (false, v[row] as i64)
                }
            }
            Self::I64(v, val) | Self::TsMicro(v, val) => {
                if val.as_ref().is_some_and(|b| !b[row]) {
                    (true, 0)
                } else {
                    (false, v[row])
                }
            }
            _ => unreachable!("non-integer key"),
        }
    }
}

/// Read a single Parquet column across all `files` into a `FlatColumn`, coerced to `target_dt`.
fn read_parquet_column(
    files: &[PathBuf],
    input_col_idx: usize,
    target_dt: &DataType,
    col_type: ColType,
    total_rows: usize,
) -> std::result::Result<FlatColumn, String> {
    let mut flat = FlatColumn::new(col_type, total_rows);
    for path in files {
        let file = File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| format!("parquet metadata {}: {e}", path.display()))?;
        let mask = ProjectionMask::roots(builder.parquet_schema(), [input_col_idx]);
        let reader = builder
            .with_projection(mask)
            .with_batch_size(65_536)
            .build()
            .map_err(|e| format!("parquet reader {}: {e}", path.display()))?;
        for batch in reader {
            let batch = batch.map_err(|e| format!("read parquet batch: {e}"))?;
            if batch.num_rows() == 0 {
                continue;
            }
            let coerced = direct_ingest::coerce_column(batch.column(0), target_dt)
                .map_err(|e| format!("coerce column: {e}"))?;
            flat.push_array(&coerced)?;
        }
    }
    Ok(flat)
}

/// Write a `FlatColumn` across all parts `part_ranges` (permuted by `perm` if sorted).
fn write_flat_column_to_parts(
    flat: &FlatColumn,
    col_idx: usize,
    col_type: ColType,
    staging_dirs: &[PathBuf],
    part_ranges: &[(usize, usize)],
    perm: Option<&[u32]>,
) -> std::result::Result<Vec<WrittenColumn>, String> {
    let codec = col_type.default_codec();

    // For Utf8 columns across multiple parts, write parts in parallel reading immutable `flat`
    // with zero extra copy of the string buffer!
    if let FlatColumn::Utf8(ref buf) = flat {
        if staging_dirs.len() > 1 {
            return std::thread::scope(|s| {
                let handles: Vec<_> = (0..staging_dirs.len())
                    .map(|p| {
                        let dir = &staging_dirs[p];
                        let (st, en) = part_ranges[p];
                        s.spawn(move || {
                            let n = en - st;
                            match perm {
                                Some(pm) => write_utf8_column(
                                    dir,
                                    col_idx,
                                    n,
                                    |r| buf.get(pm[st + r] as usize),
                                    codec,
                                ),
                                None => {
                                    write_utf8_column(dir, col_idx, n, |r| buf.get(st + r), codec)
                                }
                            }
                        })
                    })
                    .collect();
                let mut out = Vec::with_capacity(handles.len());
                for h in handles {
                    out.push(
                        h.join()
                            .map_err(|_| "part utf8 writer panicked".to_string())??,
                    );
                }
                Ok(out)
            });
        }
    }

    let mut results = Vec::with_capacity(staging_dirs.len());
    for (p, &(st, en)) in part_ranges.iter().enumerate() {
        let dir = &staging_dirs[p];
        let n = en - st;
        let written = match flat {
            FlatColumn::Bool(vals, valid) => {
                if let Some(pm) = perm {
                    let g_vals: Vec<bool> = (st..en).map(|i| vals[pm[i] as usize]).collect();
                    let g_val = valid
                        .as_ref()
                        .map(|v| (st..en).map(|i| v[pm[i] as usize]).collect::<Vec<_>>());
                    write_bool_column(dir, col_idx, &g_vals, g_val.as_deref(), codec)?
                } else {
                    write_bool_column(
                        dir,
                        col_idx,
                        &vals[st..en],
                        valid.as_ref().map(|v| &v[st..en]),
                        codec,
                    )?
                }
            }
            FlatColumn::I16(vals, valid) => {
                if let Some(pm) = perm {
                    let g_vals: Vec<i16> = (st..en).map(|i| vals[pm[i] as usize]).collect();
                    let g_val = valid
                        .as_ref()
                        .map(|v| (st..en).map(|i| v[pm[i] as usize]).collect::<Vec<_>>());
                    write_i16_column(dir, col_idx, &g_vals, g_val.as_deref(), codec)?
                } else {
                    write_i16_column(
                        dir,
                        col_idx,
                        &vals[st..en],
                        valid.as_ref().map(|v| &v[st..en]),
                        codec,
                    )?
                }
            }
            FlatColumn::I32(vals, valid) | FlatColumn::Date32(vals, valid) => {
                if let Some(pm) = perm {
                    let g_vals: Vec<i32> = (st..en).map(|i| vals[pm[i] as usize]).collect();
                    let g_val = valid
                        .as_ref()
                        .map(|v| (st..en).map(|i| v[pm[i] as usize]).collect::<Vec<_>>());
                    write_i32_column(dir, col_idx, &g_vals, g_val.as_deref(), codec)?
                } else {
                    write_i32_column(
                        dir,
                        col_idx,
                        &vals[st..en],
                        valid.as_ref().map(|v| &v[st..en]),
                        codec,
                    )?
                }
            }
            FlatColumn::I64(vals, valid) | FlatColumn::TsMicro(vals, valid) => {
                let write = if matches!(flat, FlatColumn::TsMicro(..)) {
                    write_ts_micro_column
                } else {
                    write_i64_column
                };
                if let Some(pm) = perm {
                    let g_vals: Vec<i64> = (st..en).map(|i| vals[pm[i] as usize]).collect();
                    let g_val = valid
                        .as_ref()
                        .map(|v| (st..en).map(|i| v[pm[i] as usize]).collect::<Vec<_>>());
                    write(dir, col_idx, &g_vals, g_val.as_deref(), codec)?
                } else {
                    write(
                        dir,
                        col_idx,
                        &vals[st..en],
                        valid.as_ref().map(|v| &v[st..en]),
                        codec,
                    )?
                }
            }
            FlatColumn::F64(vals, valid) => {
                if let Some(pm) = perm {
                    let g_vals: Vec<f64> = (st..en).map(|i| vals[pm[i] as usize]).collect();
                    let g_val = valid
                        .as_ref()
                        .map(|v| (st..en).map(|i| v[pm[i] as usize]).collect::<Vec<_>>());
                    write_f64_column(dir, col_idx, &g_vals, g_val.as_deref(), codec)?
                } else {
                    write_f64_column(
                        dir,
                        col_idx,
                        &vals[st..en],
                        valid.as_ref().map(|v| &v[st..en]),
                        codec,
                    )?
                }
            }
            FlatColumn::Utf8(buf) => match perm {
                Some(pm) => {
                    write_utf8_column(dir, col_idx, n, |r| buf.get(pm[st + r] as usize), codec)?
                }
                None => write_utf8_column(dir, col_idx, n, |r| buf.get(st + r), codec)?,
            },
        };
        results.push(written);
    }
    Ok(results)
}

struct Semaphore {
    state: Mutex<usize>,
    cvar: Condvar,
}

impl Semaphore {
    fn new(permits: usize) -> Self {
        Self {
            state: Mutex::new(permits.max(1)),
            cvar: Condvar::new(),
        }
    }

    fn acquire(&self) {
        let mut g = self.state.lock().unwrap();
        while *g == 0 {
            g = self.cvar.wait(g).unwrap();
        }
        *g -= 1;
    }

    fn release(&self) {
        let mut g = self.state.lock().unwrap();
        *g += 1;
        self.cvar.notify_one();
    }
}

/// Compute `perm: Vec<u32>` and per-part `PrimaryKeyIndex` from key columns.
fn sort_keys_and_build_indexes(
    key_cols: &[FlatColumn],
    key_types: &[ColType],
    total_rows: usize,
    part_ranges: &[(usize, usize)],
    workers: usize,
) -> (Vec<u32>, Vec<PrimaryKeyIndex>) {
    let all_int_types = key_types.iter().all(|t| {
        matches!(
            t,
            ColType::Bool
                | ColType::I16
                | ColType::I32
                | ColType::I64
                | ColType::Date32
                | ColType::TsMicro
        )
    });

    let perm: Vec<u32> = if all_int_types && key_types.len() <= 3 {
        let mut keys = Vec::with_capacity(total_rows);
        for r in 0..total_rows {
            let (n0, k0) = key_cols[0].int_key_at(r);
            let (n1, k1) = if key_cols.len() > 1 {
                key_cols[1].int_key_at(r)
            } else {
                (false, 0)
            };
            let (n2, k2) = if key_cols.len() > 2 {
                key_cols[2].int_key_at(r)
            } else {
                (false, 0)
            };
            let nulls = u8::from(n0) | (u8::from(n1) << 1) | (u8::from(n2) << 2);
            keys.push(FastKey3 {
                k0,
                k1,
                k2,
                nulls,
                row_id: r as u32,
            });
        }
        let sorted = parallel_sort_by(keys, workers, FastKey3::cmp_key);
        sorted.into_iter().map(|k| k.row_id).collect()
    } else if all_int_types && key_types.len() <= 5 {
        let mut keys = Vec::with_capacity(total_rows);
        for r in 0..total_rows {
            let mut k = [0i64; 5];
            let mut nulls = 0u8;
            for (i, col) in key_cols.iter().enumerate() {
                let (is_null, val) = col.int_key_at(r);
                k[i] = val;
                if is_null {
                    nulls |= 1u8 << i;
                }
            }
            keys.push(FastKey5 {
                k,
                nulls,
                row_id: r as u32,
            });
        }
        let sorted = parallel_sort_by(keys, workers, FastKey5::cmp_key);
        sorted.into_iter().map(|k| k.row_id).collect()
    } else {
        let mut keys: Vec<(Vec<KeyValue>, u32)> = (0..total_rows)
            .map(|r| {
                let tup = key_cols.iter().map(|c| c.key_value_at(r)).collect();
                (tup, r as u32)
            })
            .collect();
        keys = parallel_sort_by(keys, workers, |a, b| {
            for (x, y) in a.0.iter().zip(b.0.iter()) {
                let c = x.cmp_asc_nulls_last(y);
                if c != Ordering::Equal {
                    return c;
                }
            }
            a.1.cmp(&b.1)
        });
        keys.into_iter().map(|(_, id)| id).collect()
    };

    // Build sparse PrimaryKeyIndex for each part from `key_cols` via `perm`.
    let mut pk_indexes = Vec::with_capacity(part_ranges.len());
    for &(st, en) in part_ranges {
        let mut entries = Vec::new();
        let mut offset = st;
        while offset < en {
            let src_row = perm[offset] as usize;
            let row_vals = key_cols.iter().map(|c| c.key_value_at(src_row)).collect();
            entries.push(row_vals);
            offset += GRANULE_ROWS;
        }
        pk_indexes.push(PrimaryKeyIndex {
            key_types: key_types.to_vec(),
            entries,
        });
    }
    (perm, pk_indexes)
}

/// Metadata for a newly published Format v2 part, ready to insert into `lamina.parts`.
pub(crate) struct WrittenPartRecord {
    pub(crate) part_id: i64,
    pub(crate) rel_path: String,
    pub(crate) row_count: i64,
    pub(crate) byte_size: i64,
    pub(crate) granule_count: i32,
}

/// Write a single Format v2 part from in-memory `FlatColumn` buffers (used by heap conversion,
/// incremental insert flush, append, and rebuild/compaction).
pub(crate) fn write_flat_columns_as_part(
    table_id: i64,
    part_id: i64,
    target_cols: &[schema::SourceColumn],
    col_types: &[ColType],
    sort_key_ordinals: &[usize],
    flat_cols: &[FlatColumn],
    row_count: usize,
    already_sorted: bool,
) -> Result<WrittenPartRecord> {
    if row_count == 0 {
        return Err("cannot write an empty Format v2 part".into());
    }
    let num_cols = target_cols.len();
    let part_ranges = [(0usize, row_count)];

    // Build sparse primary key index (and permutation if not already sorted).
    let (perm, pk_index): (Option<Vec<u32>>, Option<PrimaryKeyIndex>) =
        if sort_key_ordinals.is_empty() {
            (None, None)
        } else if already_sorted {
            let key_types: Vec<ColType> = sort_key_ordinals.iter().map(|&i| col_types[i]).collect();
            let mut entries = Vec::with_capacity(row_count.div_ceil(GRANULE_ROWS));
            let mut offset = 0usize;
            while offset < row_count {
                let row_vals = sort_key_ordinals
                    .iter()
                    .map(|&ord| flat_cols[ord].key_value_at(offset))
                    .collect();
                entries.push(row_vals);
                offset += GRANULE_ROWS;
            }
            (None, Some(PrimaryKeyIndex { key_types, entries }))
        } else {
            let key_types: Vec<ColType> = sort_key_ordinals.iter().map(|&i| col_types[i]).collect();
            // Build permutation by sorting on key columns directly.
            let mut row_ids: Vec<u32> = (0..row_count as u32).collect();
            row_ids.sort_unstable_by(|&a, &b| {
                let ra = a as usize;
                let rb = b as usize;
                for &ord in sort_key_ordinals {
                    let c = flat_cols[ord]
                        .key_value_at(ra)
                        .cmp_asc_nulls_last(&flat_cols[ord].key_value_at(rb));
                    if c != Ordering::Equal {
                        return c;
                    }
                }
                a.cmp(&b)
            });
            let mut entries = Vec::with_capacity(row_count.div_ceil(GRANULE_ROWS));
            let mut offset = 0usize;
            while offset < row_count {
                let src_row = row_ids[offset] as usize;
                let row_vals = sort_key_ordinals
                    .iter()
                    .map(|&ord| flat_cols[ord].key_value_at(src_row))
                    .collect();
                entries.push(row_vals);
                offset += GRANULE_ROWS;
            }
            (Some(row_ids), Some(PrimaryKeyIndex { key_types, entries }))
        };

    let staging_dir = native_store::staging_part_dir(table_id, part_id)?;
    native_store::schedule_remove_on_abort(staging_dir.clone());
    let staging_dirs = [staging_dir.clone()];

    let mut written_cols = Vec::with_capacity(num_cols);
    for c in 0..num_cols {
        let mut cols = write_flat_column_to_parts(
            &flat_cols[c],
            c,
            col_types[c],
            &staging_dirs,
            &part_ranges,
            perm.as_deref(),
        )?;
        written_cols.push(cols.pop().ok_or("missing written column")?);
    }

    let col_metas: Vec<ColumnMeta> = (0..num_cols)
        .map(|c| {
            let w = &written_cols[c];
            ColumnMeta {
                name: target_cols[c].name.clone(),
                col_type: col_types[c],
                pg_oid: target_cols[c].type_oid,
                nullable: true,
                encoding: w.encoding,
                codec: w.codec,
                has_nulls: w.has_nulls,
                data_bytes: w.data_bytes,
            }
        })
        .collect();

    let byte_size = finalize_part_dir(
        &staging_dir,
        row_count as u64,
        sort_key_ordinals.to_vec(),
        col_metas,
        pk_index.as_ref(),
    )?;
    let db_oid = native_store::current_db_oid();
    let rel_path = native_store::part_rel_path(db_oid, table_id, part_id);
    let final_dir = native_store::resolve_part_dir(&rel_path)?;
    publish_part_dir(&staging_dir, &final_dir)?;
    native_store::schedule_remove_on_abort(final_dir);

    Ok(WrittenPartRecord {
        part_id,
        rel_path,
        row_count: row_count as i64,
        byte_size: byte_size as i64,
        granule_count: row_count.div_ceil(GRANULE_ROWS) as i32,
    })
}

const GIB: u64 = 1 << 30;

/// Most rows a host with `host_ram` bytes of (cgroup-aware) RAM ingests as one globally
/// sorted part: one sorted run gives every column a single dictionary and exact part-wide
/// statistics, but ingest memory (dictionaries, sort buffers) grows with the part. `0`
/// below 16 GiB (or unknown RAM): `TARGET_PART_ROWS` parts keep ingest memory bounded.
/// 64M rows from 16 GiB, 128M from 20 GiB (a 100M-row ClickBench load stays one part on
/// 24 / 32 GiB hosts), 256M from 48 GiB.
fn max_single_part_rows(host_ram: Option<u64>) -> usize {
    match host_ram {
        Some(r) if r >= 48 * GIB => 256_000_000,
        Some(r) if r >= 20 * GIB => 128_000_000,
        Some(r) if r >= crate::format_v2::writer::LARGE_HOST_RAM_BYTES => 64_000_000,
        _ => 0,
    }
}

/// Fixed-width columns held in RAM at once during the column pass: about one per 4 GiB
/// of RAM (rounded to nearest; 6 on a 24 GiB host, 8 from ~30 GiB, 1 on a 4 GiB pod),
/// between 1 and `workers.min(8)`; 2 when RAM is unknown.
fn fixed_col_permits(host_ram: Option<u64>, workers: usize) -> usize {
    host_ram
        .map_or(2, |r| (r.saturating_add(2 * GIB) / (4 * GIB)) as usize)
        .clamp(1, workers.clamp(1, 8))
}

/// Partition `total_rows` into granule-aligned part ranges for this host.
fn compute_part_ranges(total_rows: usize) -> Vec<(usize, usize)> {
    compute_part_ranges_for(
        total_rows,
        crate::format_v2::block_cache::effective_ram_bytes(),
    )
}

/// [`compute_part_ranges`] for a host with `host_ram` bytes of usable RAM: one part up to
/// [`max_single_part_rows`] rows, else `1..=MAX_PARTS` parts of about `TARGET_PART_ROWS`
/// rows.
fn compute_part_ranges_for(total_rows: usize, host_ram: Option<u64>) -> Vec<(usize, usize)> {
    if total_rows == 0 {
        return Vec::new();
    }
    if total_rows <= max_single_part_rows(host_ram) {
        return vec![(0, total_rows)];
    }
    let num_parts = (total_rows / TARGET_PART_ROWS).clamp(1, MAX_PARTS);
    if num_parts == 1 {
        return vec![(0, total_rows)];
    }
    let total_granules = total_rows.div_ceil(GRANULE_ROWS);
    let granules_per_part = total_granules.div_ceil(num_parts);
    let mut ranges = Vec::with_capacity(num_parts);
    let mut start = 0usize;
    while start < total_rows {
        let end = (start + granules_per_part * GRANULE_ROWS).min(total_rows);
        ranges.push((start, end));
        start = end;
    }
    ranges
}

pub(crate) fn validate_destination_name(destination: &str) -> Result<()> {
    if !schema::valid_name(destination) {
        return Err(format!(
            "invalid destination table name '{destination}'; must match ^[a-z_][a-z0-9_]{{0,62}}$"
        )
        .into());
    }
    Ok(())
}

/// Ingest a Parquet file / directory / glob directly into Format v2 (`lamina.parts`).
pub(crate) fn ingest_parquet_v2(
    path: &str,
    destination: &str,
    sort_keys: &[String],
    schema_table: Option<pg_sys::Oid>,
) -> Result<i64> {
    validate_destination_name(destination)?;
    let files = expand_local_paths(path, true)?;

    // Inspect schema and row count from Parquet footers (zero data read).
    let mut total_rows: usize = 0;
    let mut input_schema: Option<SchemaRef> = None;
    for fpath in &files {
        let file = File::open(fpath)?;
        let meta = ArrowReaderMetadata::load(&file, Default::default())?;
        if input_schema.is_none() {
            input_schema = Some(meta.schema().clone());
        }
        total_rows += meta.metadata().file_metadata().num_rows() as usize;
    }
    let input_schema = input_schema.ok_or("no parquet files found")?;

    let explicit_cols = match schema_table {
        Some(oid) => Some(schema::inspect_schema_template(oid)?.columns),
        None => None,
    };
    let (target_cols, input_indices, target_schema) =
        direct_ingest::resolve_columns_and_mapping(&input_schema, explicit_cols.as_deref())?;
    let resolved_sort_keys = direct_ingest::resolve_sort_keys(sort_keys, &target_schema)?;
    let sort_key_ordinals: Vec<usize> = resolved_sort_keys
        .iter()
        .map(|k| target_schema.index_of(k).unwrap())
        .collect();
    let col_types: Vec<ColType> = target_schema
        .fields()
        .iter()
        .map(|f| ColType::from_arrow(f.data_type()))
        .collect::<std::result::Result<Vec<_>, _>>()?;

    let source_schema_json = schema::source_schema_to_json(&target_cols);
    let sort_keys_opt: Option<Vec<String>> = if resolved_sort_keys.is_empty() {
        None
    } else {
        Some(resolved_sort_keys.clone())
    };
    let source_label = format!("parquet:{path}");

    // Insert table row inside calling transaction to obtain `table_id`.
    let table_id: i64 = Spi::connect_mut(|client| -> Result<i64> {
        let row = client
            .update(
                "INSERT INTO lamina.tables (name, source_name, row_count, format_version, sort_keys, source_schema)
                 VALUES ($1, $2, $3, 2, $4, $5::jsonb)
                 RETURNING id",
                None,
                &[
                    destination.into(),
                    source_label.as_str().into(),
                    (total_rows as i64).into(),
                    sort_keys_opt.clone().into(),
                    pgrx::JsonB(source_schema_json.clone()).into(),
                ],
            )?
            .first();
        row.get_one::<i64>()?
            .ok_or_else(|| "failed to insert lamina.tables row".into())
    })?;
    native_store::prepare_table_dir(table_id)?;

    if total_rows == 0 {
        return Ok(0);
    }

    let workers = effective_workers();
    let part_ranges = compute_part_ranges(total_rows);
    let num_parts = part_ranges.len();
    let num_cols = target_cols.len();

    // Pass 1: Read ONLY sort-key columns in parallel and sort in RAM.
    let (perm, pk_indexes): (Option<Vec<u32>>, Option<Vec<PrimaryKeyIndex>>) = if !sort_key_ordinals
        .is_empty()
    {
        let key_types: Vec<ColType> = sort_key_ordinals.iter().map(|&i| col_types[i]).collect();
        let key_cols: Vec<FlatColumn> = std::thread::scope(|s| {
            let handles: Vec<_> = sort_key_ordinals
                .iter()
                .map(|&col_ord| {
                    let files_ref = &files;
                    let in_idx = input_indices[col_ord];
                    let dt = target_schema.field(col_ord).data_type().clone();
                    let ct = col_types[col_ord];
                    s.spawn(move || read_parquet_column(files_ref, in_idx, &dt, ct, total_rows))
                })
                .collect();
            let mut cols = Vec::with_capacity(handles.len());
            for h in handles {
                cols.push(h.join().map_err(|_| "key reader panicked".to_string())??);
            }
            Ok::<_, String>(cols)
        })?;
        let (pm, idxs) =
            sort_keys_and_build_indexes(&key_cols, &key_types, total_rows, &part_ranges, workers);
        (Some(pm), Some(idxs))
    } else {
        (None, None)
    };

    // Create staging directories for all parts.
    let mut staging_dirs = Vec::with_capacity(num_parts);
    for p in 0..num_parts {
        let dir = native_store::staging_part_dir(table_id, p as i64)?;
        native_store::schedule_remove_on_abort(dir.clone());
        staging_dirs.push(dir);
    }

    // Pass 2: Column-parallel read + gather + Format v2 write across all worker threads.
    // Allow at most 1 Utf8 column in RAM at a time (its parts are written in parallel across
    // up to 16 threads with zero extra copy) and a RAM-scaled number of fixed-width columns
    // (about one per 4 GiB, at most 8) so peak RAM follows the host's memory.
    let utf8_sem = Semaphore::new(1);
    let fixed_sem = Semaphore::new(fixed_col_permits(
        crate::format_v2::block_cache::effective_ram_bytes(),
        workers,
    ));
    let next_col = AtomicUsize::new(0);
    let written_matrix: Vec<Mutex<Option<Vec<WrittenColumn>>>> =
        (0..num_cols).map(|_| Mutex::new(None)).collect();
    let first_err: Mutex<Option<String>> = Mutex::new(None);

    let thread_count = workers.min(num_cols).max(1);
    std::thread::scope(|s| {
        for _ in 0..thread_count {
            let files_ref = &files;
            let input_indices_ref = &input_indices;
            let target_schema_ref = &target_schema;
            let col_types_ref = &col_types;
            let staging_dirs_ref = &staging_dirs;
            let part_ranges_ref = &part_ranges;
            let perm_ref = perm.as_deref();
            let utf8_sem_ref = &utf8_sem;
            let fixed_sem_ref = &fixed_sem;
            let next_col_ref = &next_col;
            let written_ref = &written_matrix;
            let err_ref = &first_err;

            s.spawn(move || loop {
                if err_ref.lock().unwrap().is_some() {
                    break;
                }
                let c = next_col_ref.fetch_add(1, AtomOrd::Relaxed);
                if c >= num_cols {
                    break;
                }
                let ct = col_types_ref[c];
                let is_utf8 = ct == ColType::Utf8;
                if is_utf8 {
                    utf8_sem_ref.acquire();
                } else {
                    fixed_sem_ref.acquire();
                }
                let res = (|| -> std::result::Result<Vec<WrittenColumn>, String> {
                    let dt = target_schema_ref.field(c).data_type();
                    let flat =
                        read_parquet_column(files_ref, input_indices_ref[c], dt, ct, total_rows)?;
                    write_flat_column_to_parts(
                        &flat,
                        c,
                        ct,
                        staging_dirs_ref,
                        part_ranges_ref,
                        perm_ref,
                    )
                })();
                if is_utf8 {
                    utf8_sem_ref.release();
                } else {
                    fixed_sem_ref.release();
                }
                match res {
                    Ok(cols) => {
                        *written_ref[c].lock().unwrap() = Some(cols);
                    }
                    Err(e) => {
                        let mut g = err_ref.lock().unwrap();
                        if g.is_none() {
                            *g = Some(e);
                        }
                        break;
                    }
                }
            });
        }
    });

    if let Some(e) = first_err.into_inner().unwrap() {
        for dir in &staging_dirs {
            let _ = fs::remove_dir_all(dir);
        }
        return Err(e.into());
    }

    let written_per_col: Vec<Vec<WrittenColumn>> = written_matrix
        .into_iter()
        .map(|m| m.into_inner().unwrap().unwrap())
        .collect();

    // Pass 3: Finalize `primary.idx` + `part.meta`, atomically publish each part, and register in `lamina.parts`.
    let db_oid = native_store::current_db_oid();
    let mut part_records: Vec<(i64, String, i64, i64, i32)> = Vec::with_capacity(num_parts);

    for (p, &(st, en)) in part_ranges.iter().enumerate() {
        let part_rows = (en - st) as u64;
        let granule_count = (part_rows as usize).div_ceil(GRANULE_ROWS) as i32;
        let col_metas: Vec<ColumnMeta> = (0..num_cols)
            .map(|c| {
                let w = &written_per_col[c][p];
                ColumnMeta {
                    name: target_cols[c].name.clone(),
                    col_type: col_types[c],
                    pg_oid: target_cols[c].type_oid,
                    nullable: true,
                    encoding: w.encoding,
                    codec: w.codec,
                    has_nulls: w.has_nulls,
                    data_bytes: w.data_bytes,
                }
            })
            .collect();
        let pk_ref = pk_indexes.as_ref().map(|v| &v[p]);
        let byte_size = finalize_part_dir(
            &staging_dirs[p],
            part_rows,
            sort_key_ordinals.clone(),
            col_metas,
            pk_ref,
        )?;
        let rel_path = native_store::part_rel_path(db_oid, table_id, p as i64);
        let final_dir = native_store::resolve_part_dir(&rel_path)?;
        publish_part_dir(&staging_dirs[p], &final_dir)?;
        native_store::schedule_remove_on_abort(final_dir);
        part_records.push((
            p as i64,
            rel_path,
            part_rows as i64,
            byte_size as i64,
            granule_count,
        ));
    }

    Spi::connect_mut(|client| -> Result<()> {
        for (part_id, rel_path, row_count, byte_size, granule_count) in &part_records {
            client.update(
                "INSERT INTO lamina.parts (table_id, part_id, rel_path, row_count, byte_size, granule_count)
                 VALUES ($1, $2, $3, $4, $5, $6)",
                None,
                &[
                    table_id.into(),
                    (*part_id).into(),
                    rel_path.as_str().into(),
                    (*row_count).into(),
                    (*byte_size).into(),
                    (*granule_count).into(),
                ],
            )?;
        }
        Ok(())
    })?;

    Ok(total_rows as i64)
}

#[cfg(test)]
mod tests {
    use super::{
        compute_part_ranges_for, fixed_col_permits, max_single_part_rows,
        validate_destination_name, GRANULE_ROWS, TARGET_PART_ROWS,
    };

    #[test]
    fn part_ranges_follow_host_ram() {
        const GIB: u64 = 1 << 30;
        let rows = 99_997_497;
        assert_eq!(
            compute_part_ranges_for(rows, Some(24 * GIB)),
            vec![(0, rows)]
        );
        // 32 GiB `c6a.4xlarge` (~31 GiB `MemTotal`) also keeps one part.
        assert_eq!(
            compute_part_ranges_for(rows, Some(31 * GIB)),
            vec![(0, rows)]
        );
        // A 16 GiB pod splits a 100M-row load; 64M rows still fit one part.
        assert!(compute_part_ranges_for(rows, Some(16 * GIB)).len() > 1);
        assert_eq!(
            compute_part_ranges_for(64_000_000, Some(16 * GIB)),
            vec![(0, 64_000_000)]
        );
        assert_eq!(max_single_part_rows(None), 0);
        assert_eq!(max_single_part_rows(Some(16 * GIB - 1)), 0);
        assert_eq!(max_single_part_rows(Some(16 * GIB)), 64_000_000);
        assert_eq!(max_single_part_rows(Some(20 * GIB - 1)), 64_000_000);
        assert_eq!(max_single_part_rows(Some(20 * GIB)), 128_000_000);
        assert_eq!(max_single_part_rows(Some(48 * GIB - 1)), 128_000_000);
        assert_eq!(max_single_part_rows(Some(48 * GIB)), 256_000_000);
        assert_eq!(max_single_part_rows(Some(384 * GIB)), 256_000_000);
        assert_eq!(
            compute_part_ranges_for(200_000_000, Some(384 * GIB)),
            vec![(0, 200_000_000)]
        );
        assert!(compute_part_ranges_for(200_000_000, Some(32 * GIB)).len() > 1);
        for ram in [Some(2 * GIB), Some(4 * GIB), Some(15 * GIB), None] {
            let r = compute_part_ranges_for(rows, ram);
            assert_eq!(r.len(), rows / TARGET_PART_ROWS);
            assert_eq!(r.first().unwrap().0, 0);
            assert_eq!(r.last().unwrap().1, rows);
            assert!(r.windows(2).all(|w| w[0].1 == w[1].0));
            assert!(r[..r.len() - 1]
                .iter()
                .all(|&(s, e)| (e - s).is_multiple_of(GRANULE_ROWS)));
        }
        // Beyond the single-part limit even large hosts split.
        assert!(compute_part_ranges_for(256_000_001, Some(64 * GIB)).len() > 1);
        assert!(compute_part_ranges_for(0, Some(64 * GIB)).is_empty());
        assert_eq!(compute_part_ranges_for(1000, None), vec![(0, 1000)]);
    }

    #[test]
    fn fixed_col_permits_follow_host_ram() {
        const GIB: u64 = 1 << 30;
        // 24 GiB host (~24.7 GiB `MemTotal`), 32 GiB (~31 GiB), 384 GiB, 4 GiB pod.
        assert_eq!(fixed_col_permits(Some(24_700_000_000 / GIB * GIB), 12), 6);
        assert_eq!(fixed_col_permits(Some(24 * GIB), 12), 6);
        assert_eq!(fixed_col_permits(Some(31 * GIB), 16), 8);
        assert_eq!(fixed_col_permits(Some(384 * GIB), 192), 8);
        assert_eq!(fixed_col_permits(Some(4 * GIB), 4), 1);
        assert_eq!(fixed_col_permits(Some(GIB), 4), 1);
        assert_eq!(fixed_col_permits(None, 12), 2);
        // Never more than the workers.
        assert_eq!(fixed_col_permits(Some(384 * GIB), 3), 3);
        assert_eq!(fixed_col_permits(None, 1), 1);
        assert_eq!(fixed_col_permits(Some(64 * GIB), 0), 1);
    }

    #[test]
    fn test_ingest_parquet_destination_validation() {
        for bad in [
            "",
            "BadName",
            "bad-name",
            "1events",
            "events; drop table x",
            &"a".repeat(64),
        ] {
            assert!(
                validate_destination_name(bad).is_err(),
                "expected invalid destination name error for {bad:?}"
            );
        }
        for good in ["events", "events_t5", "_hidden_1"] {
            assert!(
                validate_destination_name(good).is_ok(),
                "expected valid destination name for {good:?}"
            );
        }
    }
}
