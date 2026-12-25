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
        index::{KeyValue, KeyValueBpcharExt, PrimaryKeyIndex},
        writer::{
            finalize_part_dir, publish_part_dir, write_bool_column, write_f64_column,
            write_i16_column, write_i32_column, write_i64_column, write_ts_micro_column,
            write_utf8_column_typed, WrittenColumn,
        },
        ColType, ColTypeExt, ColumnMeta, CompressionCodec, GRANULE_ROWS,
    },
    native_store,
};

pub(crate) const TARGET_PART_ROWS: usize = 8_388_608; // ~8.39M rows per part (12 parts for 100M rows)
const MAX_PARTS: usize = 16;
const MAX_EAGER_CAP: usize = 1_048_576;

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CharClassItem {
    Single(char),
    Range(char, char),
}

impl CharClassItem {
    #[inline]
    fn matches(&self, ch: char) -> bool {
        match *self {
            Self::Single(c) => ch == c,
            Self::Range(lo, hi) => ch >= lo && ch <= hi,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum GlobToken {
    Literal(char),
    Any,
    Star,
    Class {
        negated: bool,
        items: Vec<CharClassItem>,
    },
}

fn parse_char_class(chars: &[char], start_after_open: usize) -> Option<(GlobToken, usize)> {
    let mut i = start_after_open;
    let mut negated = false;
    if i < chars.len() && (chars[i] == '!' || chars[i] == '^') {
        negated = true;
        i += 1;
    }
    let mut items = Vec::new();
    let mut first = true;
    while i < chars.len() {
        if chars[i] == ']' && !first {
            return Some((GlobToken::Class { negated, items }, i + 1));
        }
        first = false;
        if i + 2 < chars.len() && chars[i + 1] == '-' && chars[i + 2] != ']' {
            items.push(CharClassItem::Range(chars[i], chars[i + 2]));
            i += 3;
        } else {
            items.push(CharClassItem::Single(chars[i]));
            i += 1;
        }
    }
    None
}

fn compile_glob(pattern: &str) -> Vec<GlobToken> {
    let chars: Vec<char> = pattern.chars().collect();
    let mut tokens = Vec::with_capacity(chars.len());
    let mut i = 0usize;
    while i < chars.len() {
        match chars[i] {
            '*' => {
                if !matches!(tokens.last(), Some(GlobToken::Star)) {
                    tokens.push(GlobToken::Star);
                }
                i += 1;
            }
            '?' => {
                tokens.push(GlobToken::Any);
                i += 1;
            }
            '[' => {
                if let Some((tok, next_i)) = parse_char_class(&chars, i + 1) {
                    tokens.push(tok);
                    i = next_i;
                } else {
                    tokens.push(GlobToken::Literal('['));
                    i += 1;
                }
            }
            ch => {
                tokens.push(GlobToken::Literal(ch));
                i += 1;
            }
        }
    }
    tokens
}

impl GlobToken {
    #[inline]
    fn matches_char(&self, ch: char) -> bool {
        match self {
            Self::Literal(c) => *c == ch,
            Self::Any => true,
            Self::Star => false,
            Self::Class { negated, items } => {
                let hit = items.iter().any(|it| it.matches(ch));
                if *negated {
                    !hit
                } else {
                    hit
                }
            }
        }
    }
}

/// Wildcard matcher supporting `*`, `?`, and `[...]` character classes/ranges
/// (`[0-1]`, `[a-z]`, `[!...]`, `[^...]`, `[]a]`, `[-a]`, `[a-]`, inverted ranges,
/// and unclosed `[` literal fallback).
fn glob_matches(pattern: &str, text: &str) -> bool {
    let tokens = compile_glob(pattern);
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star_pi, mut star_ti) = (None, 0usize);
    while ti < t.len() {
        if pi < tokens.len() && matches!(tokens[pi], GlobToken::Star) {
            star_pi = Some(pi);
            star_ti = ti;
            pi += 1;
        } else if pi < tokens.len() && tokens[pi].matches_char(t[ti]) {
            pi += 1;
            ti += 1;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }
    while pi < tokens.len() && matches!(tokens[pi], GlobToken::Star) {
        pi += 1;
    }
    pi == tokens.len()
}

pub(crate) fn expand_local_paths(path: &str, parquet_only: bool) -> Result<Vec<PathBuf>> {
    if path.is_empty() {
        return Err("input path cannot be empty".into());
    }
    let p = Path::new(path);
    // Check literal file or directory existence before glob expansion so filenames like
    // `part_[0].parquet` and directory paths like `/data/dir_[1]` work directly.
    if p.is_file() {
        return Ok(vec![p.to_path_buf()]);
    }
    let has_glob = path.contains('*') || path.contains('?') || path.contains('[');
    if has_glob && !p.is_dir() {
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

/// Flat UTF-8 column buffer with `u64` offsets (supports > 4 GiB string columns).
pub(crate) struct FlatUtf8 {
    offsets: Vec<u64>,
    data: Vec<u8>,
    valid: Option<Vec<bool>>,
}

impl FlatUtf8 {
    fn new(row_cap: usize) -> Self {
        let mut offsets = Vec::with_capacity(row_cap.min(MAX_EAGER_CAP).saturating_add(1));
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

    pub(crate) fn push_opt(&mut self, val: Option<&str>) {
        let prev_rows = self.offsets.len() - 1;
        match val {
            Some(s) => {
                if let Some(ref mut v) = self.valid {
                    v.push(true);
                }
                self.data.extend_from_slice(s.as_bytes());
            }
            None => {
                if self.valid.is_none() {
                    let mut v = vec![true; prev_rows];
                    v.push(false);
                    self.valid = Some(v);
                } else if let Some(ref mut v) = self.valid {
                    v.push(false);
                }
            }
        }
        self.offsets.push(self.data.len() as u64);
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
        let initial_cap = cap.min(MAX_EAGER_CAP);
        match col_type {
            ColType::Bool => Self::Bool(Vec::with_capacity(initial_cap), None),
            ColType::I16 => Self::I16(Vec::with_capacity(initial_cap), None),
            ColType::I32 => Self::I32(Vec::with_capacity(initial_cap), None),
            ColType::I64 => Self::I64(Vec::with_capacity(initial_cap), None),
            ColType::F64 => Self::F64(Vec::with_capacity(initial_cap), None),
            ColType::Date32 => Self::Date32(Vec::with_capacity(initial_cap), None),
            ColType::TsMicro => Self::TsMicro(Vec::with_capacity(initial_cap), None),
            ColType::Utf8 => Self::Utf8(FlatUtf8::new(initial_cap)),
        }
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Bool(v, _) => v.len(),
            Self::I16(v, _) => v.len(),
            Self::I32(v, _) | Self::Date32(v, _) => v.len(),
            Self::I64(v, _) | Self::TsMicro(v, _) => v.len(),
            Self::F64(v, _) => v.len(),
            Self::Utf8(buf) => buf.offsets.len() - 1,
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

    pub(crate) fn push_repeated_default(
        &mut self,
        val: &schema::ScalarDefault,
        count: usize,
    ) -> std::result::Result<(), String> {
        #[inline]
        fn push_repeated_valid(
            valid: &mut Option<Vec<bool>>,
            prev_len: usize,
            count: usize,
            is_valid: bool,
        ) {
            if !is_valid && valid.is_none() {
                let mut v = vec![true; prev_len];
                v.resize(prev_len + count, false);
                *valid = Some(v);
            } else if let Some(ref mut v) = valid {
                v.resize(prev_len + count, is_valid);
            }
        }

        if count == 0 {
            return Ok(());
        }
        match (self, val) {
            (Self::Bool(vals, valid), schema::ScalarDefault::Null) => {
                push_repeated_valid(valid, vals.len(), count, false);
                vals.resize(vals.len() + count, false);
            }
            (Self::Bool(vals, valid), schema::ScalarDefault::Bool(b)) => {
                push_repeated_valid(valid, vals.len(), count, true);
                vals.resize(vals.len() + count, *b);
            }
            (Self::I16(vals, valid), schema::ScalarDefault::Null) => {
                push_repeated_valid(valid, vals.len(), count, false);
                vals.resize(vals.len() + count, 0);
            }
            (Self::I16(vals, valid), schema::ScalarDefault::I16(v)) => {
                push_repeated_valid(valid, vals.len(), count, true);
                vals.resize(vals.len() + count, *v);
            }
            (Self::I32(vals, valid), schema::ScalarDefault::Null) => {
                push_repeated_valid(valid, vals.len(), count, false);
                vals.resize(vals.len() + count, 0);
            }
            (Self::I32(vals, valid), schema::ScalarDefault::I32(v)) => {
                push_repeated_valid(valid, vals.len(), count, true);
                vals.resize(vals.len() + count, *v);
            }
            (Self::I64(vals, valid), schema::ScalarDefault::Null) => {
                push_repeated_valid(valid, vals.len(), count, false);
                vals.resize(vals.len() + count, 0);
            }
            (Self::I64(vals, valid), schema::ScalarDefault::I64(v)) => {
                push_repeated_valid(valid, vals.len(), count, true);
                vals.resize(vals.len() + count, *v);
            }
            (Self::F64(vals, valid), schema::ScalarDefault::Null) => {
                push_repeated_valid(valid, vals.len(), count, false);
                vals.resize(vals.len() + count, 0.0);
            }
            (Self::F64(vals, valid), schema::ScalarDefault::F64(v)) => {
                push_repeated_valid(valid, vals.len(), count, true);
                vals.resize(vals.len() + count, *v);
            }
            (Self::Date32(vals, valid), schema::ScalarDefault::Null) => {
                push_repeated_valid(valid, vals.len(), count, false);
                vals.resize(vals.len() + count, 0);
            }
            (Self::Date32(vals, valid), schema::ScalarDefault::Date32(v)) => {
                push_repeated_valid(valid, vals.len(), count, true);
                vals.resize(vals.len() + count, *v);
            }
            (Self::TsMicro(vals, valid), schema::ScalarDefault::Null) => {
                push_repeated_valid(valid, vals.len(), count, false);
                vals.resize(vals.len() + count, 0);
            }
            (Self::TsMicro(vals, valid), schema::ScalarDefault::TsMicro(v)) => {
                push_repeated_valid(valid, vals.len(), count, true);
                vals.resize(vals.len() + count, *v);
            }
            (Self::Utf8(buf), schema::ScalarDefault::Null) => {
                for _ in 0..count {
                    buf.push_opt(None);
                }
            }
            (Self::Utf8(buf), schema::ScalarDefault::Utf8(s)) => {
                for _ in 0..count {
                    buf.push_opt(Some(s.as_str()));
                }
            }
            _ => return Err("default value type mismatch for column".into()),
        }
        Ok(())
    }

    pub(crate) fn push_array_row(
        &mut self,
        arr: &dyn Array,
        row: usize,
    ) -> std::result::Result<(), String> {
        #[inline]
        fn push_null_bit(valid: &mut Option<Vec<bool>>, prev_len: usize, is_valid: bool) {
            if !is_valid && valid.is_none() {
                let mut v = vec![true; prev_len];
                v.push(false);
                *valid = Some(v);
            } else if let Some(ref mut v) = valid {
                v.push(is_valid);
            }
        }

        match self {
            Self::Bool(vals, valid) => {
                let a = arr
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or("expected BooleanArray")?;
                let ok = a.is_valid(row);
                push_null_bit(valid, vals.len(), ok);
                vals.push(ok && a.value(row));
            }
            Self::I16(vals, valid) => {
                let a = arr
                    .as_any()
                    .downcast_ref::<Int16Array>()
                    .ok_or("expected Int16Array")?;
                let ok = a.is_valid(row);
                push_null_bit(valid, vals.len(), ok);
                vals.push(if ok { a.value(row) } else { 0 });
            }
            Self::I32(vals, valid) => {
                let a = arr
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or("expected Int32Array")?;
                let ok = a.is_valid(row);
                push_null_bit(valid, vals.len(), ok);
                vals.push(if ok { a.value(row) } else { 0 });
            }
            Self::Date32(vals, valid) => {
                let a = arr
                    .as_any()
                    .downcast_ref::<Date32Array>()
                    .ok_or("expected Date32Array")?;
                let ok = a.is_valid(row);
                push_null_bit(valid, vals.len(), ok);
                vals.push(if ok { a.value(row) } else { 0 });
            }
            Self::I64(vals, valid) => {
                let a = arr
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or("expected Int64Array")?;
                let ok = a.is_valid(row);
                push_null_bit(valid, vals.len(), ok);
                vals.push(if ok { a.value(row) } else { 0 });
            }
            Self::TsMicro(vals, valid) => {
                let a = arr
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .ok_or("expected TimestampMicrosecondArray")?;
                let ok = a.is_valid(row);
                push_null_bit(valid, vals.len(), ok);
                vals.push(if ok { a.value(row) } else { 0 });
            }
            Self::F64(vals, valid) => {
                let a = arr
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or("expected Float64Array")?;
                let ok = a.is_valid(row);
                push_null_bit(valid, vals.len(), ok);
                vals.push(if ok { a.value(row) } else { 0.0 });
            }
            Self::Utf8(buf) => {
                let a = arr
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or("expected StringArray")?;
                if a.is_valid(row) {
                    buf.push_opt(Some(a.value(row)));
                } else {
                    buf.push_opt(None);
                }
            }
        }
        Ok(())
    }

    pub(crate) fn key_value_at(&self, row: usize) -> KeyValue {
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

#[derive(Clone, Copy)]
enum StringWidthConstraint {
    None,
    Bpchar(usize),
    Varchar(usize),
}

fn string_width_constraint(col: &schema::SourceColumn) -> StringWidthConstraint {
    if let Some(w) = schema::bpchar_width(col.type_oid, col.atttypmod) {
        StringWidthConstraint::Bpchar(w)
    } else if let Some(w) = schema::varchar_width(col.type_oid, col.atttypmod) {
        StringWidthConstraint::Varchar(w)
    } else {
        StringWidthConstraint::None
    }
}

/// Read a single Parquet column across all `files` using each file's resolved `file_col_indices[i]`
/// into a `FlatColumn`, coerced to `target_dt` (and optionally enforcing `char(N)` / `varchar(N)`
/// width constraints for `schema_table` columns).
fn read_parquet_column(
    files: &[PathBuf],
    file_col_indices: &[usize],
    target_dt: &DataType,
    col_type: ColType,
    total_rows: usize,
    width_constraint: StringWidthConstraint,
) -> std::result::Result<FlatColumn, String> {
    if files.len() != file_col_indices.len() {
        return Err(format!(
            "parquet column index count ({}) does not match file count ({})",
            file_col_indices.len(),
            files.len()
        ));
    }
    let mut flat = FlatColumn::new(col_type, total_rows);
    for (path, &input_col_idx) in files.iter().zip(file_col_indices.iter()) {
        let file = File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| format!("parquet metadata {}: {e}", path.display()))?;
        let root_cols = builder.parquet_schema().root_schema().get_fields().len();
        if input_col_idx >= root_cols {
            return Err(format!(
                "parquet column index {input_col_idx} out of bounds for {} ({root_cols} columns)",
                path.display()
            ));
        }
        if let Some(field) = builder.schema().fields().get(input_col_idx) {
            direct_ingest::validate_supported_parquet_type(field.data_type())
                .map_err(|e| e.to_string())?;
        }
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
            let mut coerced = direct_ingest::coerce_column(batch.column(0), target_dt)
                .map_err(|e| format!("coerce column: {e}"))?;
            match width_constraint {
                StringWidthConstraint::None => {}
                StringWidthConstraint::Bpchar(w) => {
                    coerced = direct_ingest::pad_bpchar_array(&coerced, w)
                        .map_err(|e| format!("pad bpchar column: {e}"))?;
                }
                StringWidthConstraint::Varchar(w) => {
                    coerced = direct_ingest::enforce_varchar_array(&coerced, w)
                        .map_err(|e| format!("{e}"))?;
                }
            }
            flat.push_array(&coerced)?;
        }
    }
    if flat.len() != total_rows {
        return Err(format!(
            "parquet decoded row count ({}) does not match metadata total_rows ({total_rows})",
            flat.len()
        ));
    }
    Ok(flat)
}

/// Write a `FlatColumn` across all parts `part_ranges` (permuted by `perm` if sorted).
fn write_flat_column_to_parts(
    flat: &FlatColumn,
    col_idx: usize,
    staging_dirs: &[PathBuf],
    part_ranges: &[(usize, usize)],
    perm: Option<&[u32]>,
    codec: CompressionCodec,
    is_bpchar: bool,
) -> std::result::Result<Vec<WrittenColumn>, String> {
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
                                Some(pm) => write_utf8_column_typed(
                                    dir,
                                    col_idx,
                                    n,
                                    |r| buf.get(pm[st + r] as usize),
                                    codec,
                                    is_bpchar,
                                ),
                                None => write_utf8_column_typed(
                                    dir,
                                    col_idx,
                                    n,
                                    |r| buf.get(st + r),
                                    codec,
                                    is_bpchar,
                                ),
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
                Some(pm) => write_utf8_column_typed(
                    dir,
                    col_idx,
                    n,
                    |r| buf.get(pm[st + r] as usize),
                    codec,
                    is_bpchar,
                )?,
                None => {
                    write_utf8_column_typed(dir, col_idx, n, |r| buf.get(st + r), codec, is_bpchar)?
                }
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
    key_is_bpchar: &[bool],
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
            for (i, (x, y)) in a.0.iter().zip(b.0.iter()).enumerate() {
                let is_bp = key_is_bpchar.get(i).copied().unwrap_or(false);
                let c = x.cmp_asc_nulls_last_bpchar(y, is_bp);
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
#[derive(Debug, Clone)]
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
    codec: CompressionCodec,
) -> Result<WrittenPartRecord> {
    let staging_dir = native_store::staging_part_dir(table_id, part_id)?;
    let db_oid = native_store::current_db_oid();
    let rel_path = native_store::part_rel_path(db_oid, table_id, part_id);
    write_flat_columns_as_part_at(
        staging_dir,
        rel_path,
        part_id,
        target_cols,
        col_types,
        sort_key_ordinals,
        flat_cols,
        row_count,
        already_sorted,
        codec,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn write_flat_columns_as_part_at(
    staging_dir: PathBuf,
    rel_path: String,
    part_id: i64,
    target_cols: &[schema::SourceColumn],
    col_types: &[ColType],
    sort_key_ordinals: &[usize],
    flat_cols: &[FlatColumn],
    row_count: usize,
    already_sorted: bool,
    codec: CompressionCodec,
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
                    let is_bp = target_cols[ord].type_oid == 1042;
                    let c = flat_cols[ord]
                        .key_value_at(ra)
                        .cmp_asc_nulls_last_bpchar(&flat_cols[ord].key_value_at(rb), is_bp);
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

    native_store::schedule_remove_on_abort(staging_dir.clone());
    let staging_dirs = [staging_dir.clone()];

    let mut written_cols = Vec::with_capacity(num_cols);
    for c in 0..num_cols {
        let mut cols = write_flat_column_to_parts(
            &flat_cols[c],
            c,
            &staging_dirs,
            &part_ranges,
            perm.as_deref(),
            codec,
            target_cols[c].type_oid == 1042,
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
/// 64M rows from 16 GiB, 128M from 20 GiB, 256M from 48 GiB.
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
        let end = start
            .saturating_add(granules_per_part.saturating_mul(GRANULE_ROWS))
            .min(total_rows);
        if end <= start {
            break;
        }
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

/// Inspect every Parquet file's schema and validate footer & row-group row counts without reading
/// data pages. Rejects negative counts, row-group sum mismatches, and sums exceeding `u32::MAX` /
/// `i64::MAX`.
fn inspect_parquet_files(files: &[PathBuf]) -> Result<(usize, Vec<SchemaRef>)> {
    let mut total_rows: usize = 0;
    let mut file_schemas: Vec<SchemaRef> = Vec::with_capacity(files.len());
    for fpath in files {
        let file = File::open(fpath)?;
        let meta = ArrowReaderMetadata::load(&file, Default::default())?;
        let parquet_meta = meta.metadata();
        let file_num_rows = parquet_meta.file_metadata().num_rows();
        if file_num_rows < 0 {
            return Err(format!(
                "invalid negative Parquet num_rows ({file_num_rows}) in '{}'",
                fpath.display()
            )
            .into());
        }
        let mut rg_sum: i64 = 0;
        for (rg_idx, rg) in parquet_meta.row_groups().iter().enumerate() {
            let rg_rows = rg.num_rows();
            if rg_rows < 0 {
                return Err(format!(
                    "invalid negative Parquet row_group[{rg_idx}] num_rows ({rg_rows}) in '{}'",
                    fpath.display()
                )
                .into());
            }
            rg_sum = rg_sum.checked_add(rg_rows).ok_or_else(|| {
                format!(
                    "Parquet row_group num_rows sum overflow in '{}'",
                    fpath.display()
                )
            })?;
        }
        if rg_sum != file_num_rows {
            return Err(format!(
                "Parquet metadata row count mismatch in '{}': file num_rows ({file_num_rows}) != sum of row_group num_rows ({rg_sum})",
                fpath.display()
            )
            .into());
        }
        let file_rows_usize = usize::try_from(file_num_rows).map_err(|_| {
            format!(
                "Parquet num_rows ({file_num_rows}) exceeds platform usize in '{}'",
                fpath.display()
            )
        })?;
        total_rows = total_rows.checked_add(file_rows_usize).ok_or_else(|| {
            format!(
                "Parquet total_rows overflow across files (at '{}')",
                fpath.display()
            )
        })?;
        if total_rows > u32::MAX as usize || i64::try_from(total_rows).is_err() {
            return Err(format!(
                "Parquet total_rows ({total_rows}) exceeds maximum supported row count ({})",
                u32::MAX
            )
            .into());
        }
        file_schemas.push(meta.schema().clone());
    }
    Ok((total_rows, file_schemas))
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

    // Inspect every file's schema and row count from Parquet footers (zero data read).
    let (total_rows, file_schemas) = inspect_parquet_files(&files)?;

    let explicit_cols = match schema_table {
        Some(oid) => Some(schema::inspect_schema_template(oid)?.columns),
        None => None,
    };
    let (target_cols, col_file_indices, target_schema) =
        direct_ingest::resolve_columns_for_files(&files, &file_schemas, explicit_cols.as_deref())?;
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
        crate::fdw::auto_create_foreign_table_if_unoccupied(destination, &target_cols)?;
        return Ok(0);
    }

    // Capture storage compression GUC on the active PostgreSQL thread before spawning workers.
    let codec = crate::configured_storage_compression();
    let workers = effective_workers();
    let part_ranges = compute_part_ranges(total_rows);
    let num_parts = part_ranges.len();
    let num_cols = target_cols.len();

    // Pass 1: Read ONLY sort-key columns in parallel and sort in RAM.
    let (perm, pk_indexes): (Option<Vec<u32>>, Option<Vec<PrimaryKeyIndex>>) = if !sort_key_ordinals
        .is_empty()
    {
        let key_types: Vec<ColType> = sort_key_ordinals.iter().map(|&i| col_types[i]).collect();
        let key_is_bpchar: Vec<bool> = sort_key_ordinals
            .iter()
            .map(|&i| target_cols[i].type_oid == 1042)
            .collect();
        let key_cols: Vec<FlatColumn> = std::thread::scope(|s| {
            let handles: Vec<_> = sort_key_ordinals
                .iter()
                .map(|&col_ord| {
                    let files_ref = &files;
                    let file_col_indices = col_file_indices[col_ord].as_slice();
                    let dt = target_schema.field(col_ord).data_type().clone();
                    let ct = col_types[col_ord];
                    let wc = string_width_constraint(&target_cols[col_ord]);
                    s.spawn(move || {
                        read_parquet_column(files_ref, file_col_indices, &dt, ct, total_rows, wc)
                    })
                })
                .collect();
            let mut cols = Vec::with_capacity(handles.len());
            for h in handles {
                cols.push(h.join().map_err(|_| "key reader panicked".to_string())??);
            }
            Ok::<_, String>(cols)
        })?;
        let (pm, idxs) = sort_keys_and_build_indexes(
            &key_cols,
            &key_types,
            &key_is_bpchar,
            total_rows,
            &part_ranges,
            workers,
        );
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
            let col_file_indices_ref = &col_file_indices;
            let target_cols_ref = &target_cols;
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
                    let wc = string_width_constraint(&target_cols_ref[c]);
                    let flat = read_parquet_column(
                        files_ref,
                        col_file_indices_ref[c].as_slice(),
                        dt,
                        ct,
                        total_rows,
                        wc,
                    )?;
                    write_flat_column_to_parts(
                        &flat,
                        c,
                        staging_dirs_ref,
                        part_ranges_ref,
                        perm_ref,
                        codec,
                        target_cols_ref[c].type_oid == 1042,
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

    crate::fdw::auto_create_foreign_table_if_unoccupied(destination, &target_cols)?;

    Ok(total_rows as i64)
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::Arc;

    use arrow::array::{
        BooleanArray, Date32Array, Float64Array, Int16Array, Int32Array, Int64Array, StringArray,
        TimestampMicrosecondArray,
    };

    use super::{
        compute_part_ranges_for, expand_local_paths, fixed_col_permits, glob_matches,
        max_single_part_rows, validate_destination_name, FlatColumn, GRANULE_ROWS,
        TARGET_PART_ROWS,
    };
    use crate::format_v2::ColType;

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

    #[test]
    fn test_glob_matches_character_classes_and_edge_cases() {
        // Basic ranges
        assert!(glob_matches("part_[0-1].parquet", "part_0.parquet"));
        assert!(glob_matches("part_[0-1].parquet", "part_1.parquet"));
        assert!(!glob_matches("part_[0-1].parquet", "part_2.parquet"));
        assert!(glob_matches("shard_[a-c].parquet", "shard_b.parquet"));
        assert!(!glob_matches("shard_[a-c].parquet", "shard_d.parquet"));

        // Negation with ! and ^
        assert!(!glob_matches("part_[!0].parquet", "part_0.parquet"));
        assert!(glob_matches("part_[!0].parquet", "part_1.parquet"));
        assert!(!glob_matches("part_[^0].parquet", "part_0.parquet"));
        assert!(glob_matches("part_[^0].parquet", "part_3.parquet"));

        // Leading ] inside class (`[]a]` and `[!]a]`)
        assert!(glob_matches("x_[]a].parquet", "x_].parquet"));
        assert!(glob_matches("x_[]a].parquet", "x_a.parquet"));
        assert!(!glob_matches("x_[]a].parquet", "x_b.parquet"));
        assert!(!glob_matches("x_[!]a].parquet", "x_].parquet"));
        assert!(glob_matches("x_[!]a].parquet", "x_b.parquet"));

        // Literal '-' at start or end (`[-a]`, `[a-]`)
        assert!(glob_matches("x_[-a].parquet", "x_-.parquet"));
        assert!(glob_matches("x_[-a].parquet", "x_a.parquet"));
        assert!(!glob_matches("x_[-a].parquet", "x_b.parquet"));
        assert!(glob_matches("x_[a-].parquet", "x_-.parquet"));
        assert!(glob_matches("x_[a-].parquet", "x_a.parquet"));

        // Inverted range `[9-0]` matches nothing
        assert!(!glob_matches("part_[9-0].parquet", "part_0.parquet"));
        assert!(!glob_matches("part_[9-0].parquet", "part_5.parquet"));
        assert!(!glob_matches("part_[9-0].parquet", "part_9.parquet"));

        // Unclosed `[` falls back to literal `[`
        assert!(glob_matches("part_[0-1.parquet", "part_[0-1.parquet"));
        assert!(!glob_matches("part_[0-1.parquet", "part_0.parquet"));

        // Literal wildcard chars inside class
        assert!(glob_matches("x_[*].parquet", "x_*.parquet"));
        assert!(!glob_matches("x_[*].parquet", "x_abc.parquet"));
        assert!(glob_matches("x_[?].parquet", "x_?.parquet"));
        assert!(!glob_matches("x_[?].parquet", "x_a.parquet"));

        // Multiple classes + `*` backtracking
        assert!(glob_matches("m_[0-1]_[a-b].parquet", "m_0_a.parquet"));
        assert!(glob_matches("m_[0-1]_[a-b].parquet", "m_1_b.parquet"));
        assert!(!glob_matches("m_[0-1]_[a-b].parquet", "m_2_c.parquet"));
        assert!(glob_matches(
            "*_[0-1]_*.parquet",
            "prefix_0_1_suffix.parquet"
        ));
        assert!(!glob_matches(
            "*_[0-1]_*.parquet",
            "prefix_2_3_suffix.parquet"
        ));
    }

    struct TempDirGuard(std::path::PathBuf);

    impl TempDirGuard {
        fn new(prefix: &str) -> Self {
            let dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join(".local")
                .join(format!("{prefix}_{}", std::process::id()));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn path(&self) -> &std::path::Path {
            &self.0
        }
    }

    impl Drop for TempDirGuard {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn test_expand_local_paths_literal_bracket_file_and_globs() {
        let guard = TempDirGuard::new("pgl_glob_test");
        let dir = guard.path().to_path_buf();
        fs::write(dir.join("part_0.parquet"), b"p0").unwrap();
        fs::write(dir.join("part_1.parquet"), b"p1").unwrap();
        fs::write(dir.join("part_2.parquet"), b"p2").unwrap();
        fs::write(dir.join("part_[0].parquet"), b"lit").unwrap();

        let lit = expand_local_paths(dir.join("part_[0].parquet").to_str().unwrap(), true).unwrap();
        assert_eq!(lit, vec![dir.join("part_[0].parquet")]);

        let rng =
            expand_local_paths(dir.join("part_[0-1].parquet").to_str().unwrap(), true).unwrap();
        assert_eq!(
            rng,
            vec![dir.join("part_0.parquet"), dir.join("part_1.parquet")]
        );

        let inv = expand_local_paths(dir.join("part_[9-0].parquet").to_str().unwrap(), true);
        assert!(inv.is_err());

        let uncl = expand_local_paths(dir.join("part_[0-1.parquet").to_str().unwrap(), true);
        assert!(uncl.is_err());

        let bdir = dir.join("dir_[1]");
        fs::create_dir_all(&bdir).unwrap();
        fs::write(bdir.join("sub.parquet"), b"sub").unwrap();
        fs::write(bdir.join("ignore.txt"), b"txt").unwrap();
        let bdir_files = expand_local_paths(bdir.to_str().unwrap(), true).unwrap();
        assert_eq!(bdir_files, vec![bdir.join("sub.parquet")]);

        let bdir_glob = expand_local_paths(bdir.join("*.parquet").to_str().unwrap(), true).unwrap();
        assert_eq!(bdir_glob, vec![bdir.join("sub.parquet")]);
    }

    #[test]
    fn test_flat_column_push_array_row_all_types_with_nulls() {
        let b_arr: Arc<dyn arrow::array::Array> =
            Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)]));
        let i16_arr: Arc<dyn arrow::array::Array> =
            Arc::new(Int16Array::from(vec![Some(10), None, Some(-5)]));
        let i32_arr: Arc<dyn arrow::array::Array> =
            Arc::new(Int32Array::from(vec![Some(100), None, Some(-50)]));
        let i64_arr: Arc<dyn arrow::array::Array> =
            Arc::new(Int64Array::from(vec![Some(1000), None, Some(-500)]));
        let f64_arr: Arc<dyn arrow::array::Array> =
            Arc::new(Float64Array::from(vec![Some(1.5), None, Some(f64::NAN)]));
        let d32_arr: Arc<dyn arrow::array::Array> =
            Arc::new(Date32Array::from(vec![Some(10), None, Some(20)]));
        let ts_arr: Arc<dyn arrow::array::Array> = Arc::new(TimestampMicrosecondArray::from(vec![
            Some(1000),
            None,
            Some(2000),
        ]));
        let str_arr: Arc<dyn arrow::array::Array> =
            Arc::new(StringArray::from(vec![Some("alpha"), None, Some("gamma")]));

        let mut cols = [
            FlatColumn::new(ColType::Bool, 4),
            FlatColumn::new(ColType::I16, 4),
            FlatColumn::new(ColType::I32, 4),
            FlatColumn::new(ColType::I64, 4),
            FlatColumn::new(ColType::F64, 4),
            FlatColumn::new(ColType::Date32, 4),
            FlatColumn::new(ColType::TsMicro, 4),
            FlatColumn::new(ColType::Utf8, 4),
        ];
        let arrs = [
            &b_arr, &i16_arr, &i32_arr, &i64_arr, &f64_arr, &d32_arr, &ts_arr, &str_arr,
        ];
        for r in [2usize, 0, 1] {
            for (c, arr) in arrs.iter().enumerate() {
                cols[c].push_array_row(arr.as_ref(), r).unwrap();
            }
        }
        assert_eq!(
            cols[0].key_value_at(0),
            crate::format_v2::index::KeyValue::Bool(false)
        );
        assert_eq!(
            cols[0].key_value_at(1),
            crate::format_v2::index::KeyValue::Bool(true)
        );
        assert_eq!(
            cols[0].key_value_at(2),
            crate::format_v2::index::KeyValue::Null
        );
        assert_eq!(
            cols[7].key_value_at(0),
            crate::format_v2::index::KeyValue::Utf8("gamma".into())
        );
        assert_eq!(
            cols[7].key_value_at(1),
            crate::format_v2::index::KeyValue::Utf8("alpha".into())
        );
        assert_eq!(
            cols[7].key_value_at(2),
            crate::format_v2::index::KeyValue::Null
        );
    }

    #[test]
    fn test_multi_file_parquet_swapped_columns_0row_first_and_varchar_width() {
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::arrow_reader::ArrowReaderMetadata;
        use parquet::arrow::ArrowWriter;

        let guard = TempDirGuard::new("pgl_pq_unit");
        let dir = guard.path().to_path_buf();

        let write_pq = |path: &std::path::Path, batch: RecordBatch| {
            let f = std::fs::File::create(path).unwrap();
            let mut w = ArrowWriter::try_new(f, batch.schema(), None).unwrap();
            w.write(&batch).unwrap();
            w.close().unwrap();
        };

        let s_id_name = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let s_name_id = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("id", DataType::Int32, true),
        ]));

        // 0-row first file with (id, name), non-empty second file with swapped (name, id)
        let f0 = dir.join("z1_empty.parquet");
        let b0 = RecordBatch::try_new(
            s_id_name.clone(),
            vec![
                Arc::new(Int32Array::from(Vec::<Option<i32>>::new())),
                Arc::new(StringArray::from(Vec::<Option<&str>>::new())),
            ],
        )
        .unwrap();
        write_pq(&f0, b0);

        let f1 = dir.join("z2_swap.parquet");
        let b1 = RecordBatch::try_new(
            s_name_id,
            vec![
                Arc::new(StringArray::from(vec![Some("ab"), Some("abcd  ")])),
                Arc::new(Int32Array::from(vec![Some(10), Some(20)])),
            ],
        )
        .unwrap();
        write_pq(&f1, b1);

        let files = vec![f0.clone(), f1.clone()];
        let mut schemas = Vec::new();
        let mut total_rows = 0usize;
        for p in &files {
            let file = std::fs::File::open(p).unwrap();
            let meta = ArrowReaderMetadata::load(&file, Default::default()).unwrap();
            schemas.push(meta.schema().clone());
            total_rows += meta.metadata().file_metadata().num_rows() as usize;
        }
        assert_eq!(total_rows, 2);

        let (target_cols, col_file_indices, target_schema) =
            crate::direct_ingest::resolve_columns_for_files(&files, &schemas, None).unwrap();
        assert_eq!(target_cols[0].name, "id");
        assert_eq!(target_cols[1].name, "name");

        let id_flat = super::read_parquet_column(
            &files,
            &col_file_indices[0],
            target_schema.field(0).data_type(),
            ColType::I32,
            total_rows,
            super::StringWidthConstraint::None,
        )
        .unwrap();
        assert_eq!(
            id_flat.key_value_at(0),
            crate::format_v2::index::KeyValue::I32(10)
        );
        assert_eq!(
            id_flat.key_value_at(1),
            crate::format_v2::index::KeyValue::I32(20)
        );

        let name_flat = super::read_parquet_column(
            &files,
            &col_file_indices[1],
            target_schema.field(1).data_type(),
            ColType::Utf8,
            total_rows,
            super::StringWidthConstraint::Varchar(4),
        )
        .unwrap();
        assert_eq!(
            name_flat.key_value_at(0),
            crate::format_v2::index::KeyValue::Utf8("ab".into())
        );
        assert_eq!(
            name_flat.key_value_at(1),
            crate::format_v2::index::KeyValue::Utf8("abcd".into())
        );

        // Overflowing varchar(4) raises explicit error
        let err = match super::read_parquet_column(
            &files,
            &col_file_indices[1],
            target_schema.field(1).data_type(),
            ColType::Utf8,
            total_rows,
            super::StringWidthConstraint::Varchar(1),
        ) {
            Err(e) => e,
            Ok(_) => panic!("expected varchar(1) overflow error"),
        };
        assert_eq!(err, "value too long for type character varying(1)");

        // Out-of-bounds index check never panics
        let oob_err = match super::read_parquet_column(
            &files,
            &[0, 99],
            target_schema.field(0).data_type(),
            ColType::I32,
            total_rows,
            super::StringWidthConstraint::None,
        ) {
            Err(e) => e,
            Ok(_) => panic!("expected out-of-bounds error"),
        };
        assert!(
            oob_err.contains("out of bounds"),
            "unexpected err: {oob_err}"
        );

        // Defense-in-depth: read_parquet_column rejects FixedSizeBinary(0) before reader build/decode.
        let fsb0_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("val", DataType::FixedSizeBinary(0), true),
        ]));
        let f_fsb0 = dir.join("z3_fsb0.parquet");
        {
            let f = std::fs::File::create(&f_fsb0).unwrap();
            let w = ArrowWriter::try_new(f, fsb0_schema, None).unwrap();
            w.close().unwrap();
        }
        let fsb0_err = match super::read_parquet_column(
            &[f_fsb0],
            &[1],
            &DataType::Utf8,
            ColType::Utf8,
            0,
            super::StringWidthConstraint::None,
        ) {
            Err(e) => e,
            Ok(_) => panic!("expected FixedSizeBinary(0) rejection in read_parquet_column"),
        };
        assert!(
            fsb0_err.contains("FixedSizeBinary(0)"),
            "unexpected err: {fsb0_err}"
        );
    }

    struct ThriftCompactWriter {
        buf: Vec<u8>,
        last_id: i16,
    }

    impl ThriftCompactWriter {
        fn new() -> Self {
            Self {
                buf: Vec::new(),
                last_id: 0,
            }
        }

        fn push_uvarint(&mut self, mut n: u64) {
            loop {
                let b = (n & 0x7f) as u8;
                n >>= 7;
                if n != 0 {
                    self.buf.push(b | 0x80);
                } else {
                    self.buf.push(b);
                    break;
                }
            }
        }

        fn zz32(n: i32) -> u64 {
            (((n << 1) ^ (n >> 31)) as u32) as u64
        }

        fn zz64(n: i64) -> u64 {
            ((n << 1) ^ (n >> 63)) as u64
        }

        fn field_header(&mut self, field_id: i16, ftype: u8) {
            let delta = field_id - self.last_id;
            if (1..=15).contains(&delta) {
                self.buf.push(((delta as u8) << 4) | ftype);
            } else {
                self.buf.push(ftype);
                let zz = Self::zz32(field_id as i32);
                self.push_uvarint(zz);
            }
            self.last_id = field_id;
        }

        fn write_i32(&mut self, field_id: i16, val: i32) {
            self.field_header(field_id, 5);
            self.push_uvarint(Self::zz32(val));
        }

        fn write_i64(&mut self, field_id: i16, val: i64) {
            self.field_header(field_id, 6);
            self.push_uvarint(Self::zz64(val));
        }

        fn write_binary(&mut self, field_id: i16, val: &[u8]) {
            self.field_header(field_id, 8);
            self.push_uvarint(val.len() as u64);
            self.buf.extend_from_slice(val);
        }

        fn write_struct(&mut self, field_id: i16, encoded: &[u8]) {
            self.field_header(field_id, 12);
            self.buf.extend_from_slice(encoded);
        }

        fn write_list_i32(&mut self, field_id: i16, items: &[i32]) {
            self.field_header(field_id, 9);
            let n = items.len();
            if n < 15 {
                self.buf.push(((n as u8) << 4) | 5);
            } else {
                self.buf.push(0xf0 | 5);
                self.push_uvarint(n as u64);
            }
            for &x in items {
                self.push_uvarint(Self::zz32(x));
            }
        }

        fn write_list_binary(&mut self, field_id: i16, items: &[&[u8]]) {
            self.field_header(field_id, 9);
            let n = items.len();
            if n < 15 {
                self.buf.push(((n as u8) << 4) | 8);
            } else {
                self.buf.push(0xf0 | 8);
                self.push_uvarint(n as u64);
            }
            for &item in items {
                self.push_uvarint(item.len() as u64);
                self.buf.extend_from_slice(item);
            }
        }

        fn write_list_structs(&mut self, field_id: i16, items: &[Vec<u8>]) {
            self.field_header(field_id, 9);
            let n = items.len();
            if n < 15 {
                self.buf.push(((n as u8) << 4) | 12);
            } else {
                self.buf.push(0xf0 | 12);
                self.push_uvarint(n as u64);
            }
            for item in items {
                self.buf.extend_from_slice(item);
            }
        }

        fn finish(mut self) -> Vec<u8> {
            self.buf.push(0);
            self.buf
        }
    }

    fn write_synthetic_i32_parquet(
        path: &std::path::Path,
        values: &[i32],
        footer_num_rows: i64,
        rg_num_rows: i64,
    ) {
        let mut buf = b"PAR1".to_vec();
        let data_offset = buf.len() as i64;
        let payload_len = (values.len() * 4) as i32;

        let mut dph = ThriftCompactWriter::new();
        dph.write_i32(1, values.len() as i32);
        dph.write_i32(2, 0); // PLAIN
        dph.write_i32(3, 3); // RLE
        dph.write_i32(4, 3); // RLE
        let dph_bytes = dph.finish();

        let mut ph = ThriftCompactWriter::new();
        ph.write_i32(1, 0); // DATA_PAGE
        ph.write_i32(2, payload_len);
        ph.write_i32(3, payload_len);
        ph.write_struct(5, &dph_bytes);
        let ph_bytes = ph.finish();

        buf.extend_from_slice(&ph_bytes);
        for &v in values {
            buf.extend_from_slice(&v.to_le_bytes());
        }
        let total_size = (ph_bytes.len() + values.len() * 4) as i64;

        let mut cmd = ThriftCompactWriter::new();
        cmd.write_i32(1, 1); // INT32
        cmd.write_list_i32(2, &[0]); // PLAIN
        cmd.write_list_binary(3, &[b"id"]);
        cmd.write_i32(4, 0); // UNCOMPRESSED
        cmd.write_i64(5, values.len() as i64);
        cmd.write_i64(6, total_size);
        cmd.write_i64(7, total_size);
        cmd.write_i64(9, data_offset);
        let cmd_bytes = cmd.finish();

        let mut cc = ThriftCompactWriter::new();
        cc.write_i64(2, data_offset);
        cc.write_struct(3, &cmd_bytes);
        let cc_bytes = cc.finish();

        let mut rg = ThriftCompactWriter::new();
        rg.write_list_structs(1, &[cc_bytes]);
        rg.write_i64(2, total_size);
        rg.write_i64(3, rg_num_rows);
        let rg_bytes = rg.finish();

        let mut se_root = ThriftCompactWriter::new();
        se_root.write_binary(4, b"schema");
        se_root.write_i32(5, 1);
        let se_root_bytes = se_root.finish();

        let mut se_col = ThriftCompactWriter::new();
        se_col.write_i32(1, 1); // INT32
        se_col.write_i32(3, 0); // REQUIRED
        se_col.write_binary(4, b"id");
        let se_col_bytes = se_col.finish();

        let mut fmd = ThriftCompactWriter::new();
        fmd.write_i32(1, 1);
        fmd.write_list_structs(2, &[se_root_bytes, se_col_bytes]);
        fmd.write_i64(3, footer_num_rows);
        fmd.write_list_structs(4, &[rg_bytes]);
        let fmd_bytes = fmd.finish();

        buf.extend_from_slice(&fmd_bytes);
        buf.extend_from_slice(&(fmd_bytes.len() as u32).to_le_bytes());
        buf.extend_from_slice(b"PAR1");
        fs::write(path, buf).unwrap();
    }

    #[test]
    fn test_parquet_num_rows_validation_overflow_and_decode_bounds() {
        use arrow::datatypes::DataType;

        let guard = TempDirGuard::new("pgl_num_rows_unit");
        let dir = guard.path().to_path_buf();

        // 1. Negative file_metadata.num_rows (-5) -> explicit error
        let f_neg = dir.join("neg.parquet");
        write_synthetic_i32_parquet(&f_neg, &[42], -5, 1);
        let err_neg = super::inspect_parquet_files(&[f_neg])
            .unwrap_err()
            .to_string();
        assert!(
            err_neg.contains("negative Parquet num_rows (-5)"),
            "unexpected err: {err_neg}"
        );

        // 2. Negative row_group.num_rows (-1) -> explicit error
        let f_neg_rg = dir.join("neg_rg.parquet");
        write_synthetic_i32_parquet(&f_neg_rg, &[42], 1, -1);
        let err_neg_rg = super::inspect_parquet_files(&[f_neg_rg])
            .unwrap_err()
            .to_string();
        assert!(
            err_neg_rg.contains("negative Parquet row_group[0] num_rows (-1)"),
            "unexpected err: {err_neg_rg}"
        );

        // 3. Mismatched rg_sum != file_num_rows (overreported 10_000_000_000 & 2, underreported 0)
        let f_over_big = dir.join("over_big.parquet");
        write_synthetic_i32_parquet(&f_over_big, &[42], 10_000_000_000, 1);
        let err_over_big = super::inspect_parquet_files(&[f_over_big])
            .unwrap_err()
            .to_string();
        assert!(
            err_over_big.contains("row count mismatch"),
            "unexpected err: {err_over_big}"
        );

        let f_over_2 = dir.join("over_2.parquet");
        write_synthetic_i32_parquet(&f_over_2, &[42], 2, 1);
        let err_over_2 = super::inspect_parquet_files(&[f_over_2])
            .unwrap_err()
            .to_string();
        assert!(
            err_over_2.contains("row count mismatch"),
            "unexpected err: {err_over_2}"
        );

        let f_under_0 = dir.join("under_0.parquet");
        write_synthetic_i32_parquet(&f_under_0, &[1, 2], 0, 2);
        let err_under_0 = super::inspect_parquet_files(&[f_under_0])
            .unwrap_err()
            .to_string();
        assert!(
            err_under_0.contains("row count mismatch"),
            "unexpected err: {err_under_0}"
        );

        // 4. Multi-file overflow: two files each claiming 3_000_000_000 rows (> u32::MAX combined)
        //    and two files claiming 5_000_000_000_000_000_000 rows (overflowing i64)
        let f_3b_a = dir.join("f_3b_a.parquet");
        let f_3b_b = dir.join("f_3b_b.parquet");
        write_synthetic_i32_parquet(&f_3b_a, &[1], 3_000_000_000, 3_000_000_000);
        write_synthetic_i32_parquet(&f_3b_b, &[2], 3_000_000_000, 3_000_000_000);
        let err_u32_over = super::inspect_parquet_files(&[f_3b_a, f_3b_b])
            .unwrap_err()
            .to_string();
        assert!(
            err_u32_over.contains("exceeds maximum supported row count"),
            "unexpected err: {err_u32_over}"
        );

        let f_5e18_a = dir.join("f_5e18_a.parquet");
        let f_5e18_b = dir.join("f_5e18_b.parquet");
        write_synthetic_i32_parquet(
            &f_5e18_a,
            &[1],
            5_000_000_000_000_000_000,
            5_000_000_000_000_000_000,
        );
        write_synthetic_i32_parquet(
            &f_5e18_b,
            &[2],
            5_000_000_000_000_000_000,
            5_000_000_000_000_000_000,
        );
        let err_i64_over = super::inspect_parquet_files(&[f_5e18_a, f_5e18_b])
            .unwrap_err()
            .to_string();
        assert!(
            err_i64_over.contains("exceeds maximum supported row count"),
            "unexpected err: {err_i64_over}"
        );

        // 5. Decode length bounds in read_parquet_column (no slice panic)
        let f_one = dir.join("one.parquet");
        write_synthetic_i32_parquet(&f_one, &[99], 1, 1);
        let (rows_ok, _) = super::inspect_parquet_files(std::slice::from_ref(&f_one)).unwrap();
        assert_eq!(rows_ok, 1);

        let err_decode_over = match super::read_parquet_column(
            std::slice::from_ref(&f_one),
            &[0],
            &DataType::Int32,
            ColType::I32,
            2,
            super::StringWidthConstraint::None,
        ) {
            Err(e) => e,
            Ok(_) => panic!("expected decoded row count mismatch for total_rows=2"),
        };
        assert_eq!(
            err_decode_over,
            "parquet decoded row count (1) does not match metadata total_rows (2)"
        );

        let f_two = dir.join("two.parquet");
        write_synthetic_i32_parquet(&f_two, &[10, 20], 2, 2);
        let err_decode_under = match super::read_parquet_column(
            &[f_two],
            &[0],
            &DataType::Int32,
            ColType::I32,
            1,
            super::StringWidthConstraint::None,
        ) {
            Err(e) => e,
            Ok(_) => panic!("expected decoded row count mismatch for total_rows=1"),
        };
        assert_eq!(
            err_decode_under,
            "parquet decoded row count (2) does not match metadata total_rows (1)"
        );

        // 6. Spoofed matching footer+rg (both=2 on 1-value page) never panics in read_parquet_column
        let f_spoof = dir.join("spoof2.parquet");
        write_synthetic_i32_parquet(&f_spoof, &[7], 2, 2);
        let (spoof_rows, _) = super::inspect_parquet_files(std::slice::from_ref(&f_spoof)).unwrap();
        assert_eq!(spoof_rows, 2);
        let spoof_res = super::read_parquet_column(
            &[f_spoof],
            &[0],
            &DataType::Int32,
            ColType::I32,
            2,
            super::StringWidthConstraint::None,
        );
        assert!(spoof_res.is_err(), "expected error on spoofed 1-value page");

        // 7. compute_part_ranges saturation & FlatColumn/FlatUtf8 capacity cap
        assert!(super::compute_part_ranges(0).is_empty());
        assert_eq!(super::compute_part_ranges(1), vec![(0, 1)]);
        let max_ranges = super::compute_part_ranges(usize::MAX);
        assert!(!max_ranges.is_empty());
        assert_eq!(max_ranges.first().unwrap().0, 0);
        assert_eq!(max_ranges.last().unwrap().1, usize::MAX);

        let _capped_i64 = FlatColumn::new(ColType::I64, usize::MAX);
        let _capped_utf8 = FlatColumn::new(ColType::Utf8, usize::MAX);
    }
}
