//! Multi-part test tables and top-K result checks shared by the fast-path tests.

use std::{
    collections::HashMap,
    fs,
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};

use serde_json::Value;

use crate::{
    exec_v2::{
        build_pruned_chunks,
        plan::{
            try_lower_sql, AggItem, GroupKeyExpr, GroupOrderSpec, GroupOutputItem, HavingPred,
            NativePlanKind, NativePred,
        },
        try_execute_native,
    },
    format_v2::{
        index::KeyValue,
        reader::PartReader,
        writer::{
            finalize_part_dir, write_f64_column, write_i16_column, write_i32_column,
            write_i64_column, write_ts_micro_column, write_utf8_column, WrittenColumn,
        },
        ColEncoding, ColType, ColumnMeta, CompressionCodec, PartMetaExt,
    },
    provider_v2::V2TableDesc,
};

static SEQ: AtomicU64 = AtomicU64::new(0);

/// One column's values in one part.
#[derive(Clone)]
pub(super) enum Col {
    I16(Vec<i16>),
    I32(Vec<i32>),
    I64(Vec<i64>),
    F64(Vec<f64>),
    /// Nullable `I32`.
    I32N(Vec<Option<i32>>),
    /// Nullable `I64`.
    I64N(Vec<Option<i64>>),
    /// Nullable `F64`.
    F64N(Vec<Option<f64>>),
    /// Microsecond timestamps.
    Ts(Vec<i64>),
    Str(Vec<String>),
    /// Nullable strings.
    StrN(Vec<Option<String>>),
}

impl Col {
    fn len(&self) -> usize {
        match self {
            Col::I16(v) => v.len(),
            Col::I32(v) => v.len(),
            Col::I64(v) | Col::Ts(v) => v.len(),
            Col::F64(v) => v.len(),
            Col::I32N(v) => v.len(),
            Col::I64N(v) => v.len(),
            Col::F64N(v) => v.len(),
            Col::Str(v) => v.len(),
            Col::StrN(v) => v.len(),
        }
    }
}

/// A table on disk, removed on drop.
pub(super) struct TestTable {
    dir: PathBuf,
    pub(super) desc: V2TableDesc,
}

impl Drop for TestTable {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

impl TestTable {
    /// Table `t` with columns `names`; `parts[p][c]` holds column `c` of part `p`.
    pub(super) fn new(names: &[&str], parts: Vec<Vec<Col>>) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "pg_lamina_testutil_{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        let mut readers = Vec::new();
        let mut total = 0u64;
        for (p, cols) in parts.into_iter().enumerate() {
            let pdir = dir.join(format!("p{p}"));
            fs::create_dir_all(&pdir).unwrap();
            let rows = cols[0].len();
            let z = CompressionCodec::Zstd;
            let mut metas = Vec::new();
            for (c, col) in cols.iter().enumerate() {
                assert_eq!(col.len(), rows);
                let (w, ty): (WrittenColumn, ColType) = match col {
                    Col::I16(v) => (
                        write_i16_column(&pdir, c, v, None, z).unwrap(),
                        ColType::I16,
                    ),
                    Col::I32(v) => (
                        write_i32_column(&pdir, c, v, None, z).unwrap(),
                        ColType::I32,
                    ),
                    Col::I64(v) => (
                        write_i64_column(&pdir, c, v, None, z).unwrap(),
                        ColType::I64,
                    ),
                    Col::F64(v) => (
                        write_f64_column(&pdir, c, v, None, z).unwrap(),
                        ColType::F64,
                    ),
                    Col::I32N(v) => {
                        let (vals, valid) = split_nulls(v);
                        (
                            write_i32_column(&pdir, c, &vals, Some(&valid), z).unwrap(),
                            ColType::I32,
                        )
                    }
                    Col::I64N(v) => {
                        let (vals, valid) = split_nulls(v);
                        (
                            write_i64_column(&pdir, c, &vals, Some(&valid), z).unwrap(),
                            ColType::I64,
                        )
                    }
                    Col::F64N(v) => {
                        let (vals, valid) = split_nulls(v);
                        (
                            write_f64_column(&pdir, c, &vals, Some(&valid), z).unwrap(),
                            ColType::F64,
                        )
                    }
                    Col::Ts(v) => (
                        write_ts_micro_column(&pdir, c, v, None, z).unwrap(),
                        ColType::TsMicro,
                    ),
                    Col::Str(v) => (
                        write_utf8_column(&pdir, c, rows, |r| Some(v[r].as_str()), z).unwrap(),
                        ColType::Utf8,
                    ),
                    Col::StrN(v) => (
                        write_utf8_column(&pdir, c, rows, |r| v[r].as_deref(), z).unwrap(),
                        ColType::Utf8,
                    ),
                };
                metas.push(ColumnMeta {
                    name: names[c].into(),
                    col_type: ty,
                    pg_oid: ty.default_pg_oid(),
                    nullable: true,
                    encoding: w.encoding,
                    codec: w.codec,
                    has_nulls: w.has_nulls,
                    data_bytes: w.data_bytes,
                });
            }
            finalize_part_dir(&pdir, rows as u64, vec![], metas, None).unwrap();
            total += rows as u64;
            readers.push(Arc::new(PartReader::open(&pdir).unwrap()));
        }
        let desc = V2TableDesc {
            table_id: 77,
            name: "t".into(),
            schema: readers[0].meta().arrow_schema(),
            sort_keys: vec![],
            row_count: total,
            parts: readers,
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };
        Self { dir, desc }
    }

    /// Column types of the table.
    pub(super) fn col_types(&self) -> Vec<ColType> {
        self.desc.parts[0]
            .meta()
            .columns
            .iter()
            .map(|c| c.col_type)
            .collect()
    }

    /// Encoding of column `col` in part `part`.
    pub(super) fn encoding(&self, part: usize, col: usize) -> ColEncoding {
        self.desc.parts[part].meta().columns[col].encoding
    }

    /// The lowered `GROUP BY` query `sql`.
    pub(super) fn group_by(&self, sql: &str) -> GroupByQuery {
        let plan = try_lower_sql(sql, &self.desc.name, &self.desc.schema)
            .unwrap_or_else(|| panic!("not lowered: {sql}"));
        let NativePlanKind::GroupBy {
            group_keys,
            aggs,
            outputs,
            having,
            order_by,
            limit,
            offset,
        } = plan.kind
        else {
            panic!("not a GROUP BY: {sql}");
        };
        GroupByQuery {
            filter: plan.filter,
            group_keys,
            aggs,
            outputs,
            having,
            order_by,
            limit,
            offset,
            chunks: build_pruned_chunks(&self.desc.parts, None, 4).unwrap(),
        }
    }

    /// Run the `GROUP BY` fast path `f` directly on the lowered query `sql` over every
    /// granule.
    pub(super) fn fast_path(
        &self,
        f: FastPathFn,
        sql: &str,
        workers: usize,
    ) -> Result<Option<Vec<Vec<KeyValue>>>, String> {
        let q = self.group_by(sql);
        f(
            &self.desc,
            q.filter.as_ref(),
            &q.chunks,
            &q.group_keys,
            &q.aggs,
            &self.col_types(),
            &q.outputs,
            q.having,
            &q.order_by,
            q.limit,
            q.offset,
            workers,
        )
    }

    pub(super) fn run(&self, sql: &str, workers: usize) -> Vec<Value> {
        try_execute_native(
            sql,
            &self.desc,
            workers,
            crate::dialect::SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap_or_else(|| panic!("not native: {sql}"))
    }
}

/// A `GROUP BY` top-K fast path: `(desc, filter, chunks, group keys, aggregates, column
/// types, outputs, having, order by, limit, offset, workers)`, `None` when not applicable.
pub(super) type FastPathFn = fn(
    &V2TableDesc,
    Option<&NativePred>,
    &[(usize, Vec<usize>)],
    &[GroupKeyExpr],
    &[AggItem],
    &[ColType],
    &[GroupOutputItem],
    Option<HavingPred>,
    &[GroupOrderSpec],
    Option<usize>,
    usize,
    usize,
) -> Result<Option<Vec<Vec<KeyValue>>>, String>;

/// An integer output value (any integer-family [`KeyValue`]).
pub(super) fn kv_i64(v: &KeyValue) -> i64 {
    match *v {
        KeyValue::I16(x) => x.into(),
        KeyValue::I32(x) | KeyValue::Date32(x) => x.into(),
        KeyValue::I64(x) | KeyValue::TsMicro(x) => x,
        ref o => panic!("not an integer: {o:?}"),
    }
}

/// A floating-point output value.
pub(super) fn kv_f64(v: &KeyValue) -> f64 {
    match *v {
        KeyValue::F64(x) => x,
        ref o => panic!("not a float: {o:?}"),
    }
}

/// A lowered `GROUP BY` query, for calling a fast path directly.
pub(super) struct GroupByQuery {
    pub(super) filter: Option<NativePred>,
    pub(super) group_keys: Vec<GroupKeyExpr>,
    pub(super) aggs: Vec<AggItem>,
    pub(super) outputs: Vec<GroupOutputItem>,
    pub(super) having: Option<HavingPred>,
    pub(super) order_by: Vec<GroupOrderSpec>,
    pub(super) limit: Option<usize>,
    pub(super) offset: usize,
    /// Every granule (unpruned).
    pub(super) chunks: Vec<(usize, Vec<usize>)>,
}

fn split_nulls<T: Copy + Default>(v: &[Option<T>]) -> (Vec<T>, Vec<bool>) {
    (
        v.iter().map(|x| x.unwrap_or_default()).collect(),
        v.iter().map(Option::is_some).collect(),
    )
}

/// `got` holds exactly the groups ranked `offset .. offset + limit` by `value_col`
/// descending among `want` (ties in any order): the right values in order, and every
/// returned group's value is exact.
pub(super) fn assert_topk_offset<K: std::hash::Hash + Eq + std::fmt::Debug>(
    got: &[Value],
    want: &HashMap<K, u64>,
    offset: usize,
    limit: usize,
    value_col: &str,
    key_of: impl Fn(&Value) -> K,
) {
    let mut want_vals: Vec<u64> = want.values().copied().collect();
    want_vals.sort_unstable_by(|a, b| b.cmp(a));
    let want_vals: Vec<u64> = want_vals.into_iter().skip(offset).take(limit).collect();
    let got_vals: Vec<u64> = got.iter().map(|r| r[value_col].as_u64().unwrap()).collect();
    assert_eq!(got_vals, want_vals, "ranked values");
    for r in got {
        let key = key_of(r);
        assert_eq!(
            want.get(&key).copied(),
            r[value_col].as_u64(),
            "group {key:?}"
        );
    }
}

/// `got` is a valid top-`limit` by `value_col` descending over the exact `want` groups:
/// the right multiset of values, and every returned group's value is exact.
/// `key_of` maps a result row to its group key.
pub(super) fn assert_topk<K: std::hash::Hash + Eq + std::fmt::Debug>(
    got: &[Value],
    want: &HashMap<K, u64>,
    limit: usize,
    value_col: &str,
    key_of: impl Fn(&Value) -> K,
) {
    let mut want_vals: Vec<u64> = want.values().copied().collect();
    want_vals.sort_unstable_by(|a, b| b.cmp(a));
    want_vals.truncate(limit);
    let mut got_vals: Vec<u64> = got.iter().map(|r| r[value_col].as_u64().unwrap()).collect();
    got_vals.sort_unstable_by(|a, b| b.cmp(a));
    assert_eq!(got_vals, want_vals, "value multiset");
    for r in got {
        let key = key_of(r);
        assert_eq!(
            want.get(&key).copied(),
            r[value_col].as_u64(),
            "group {key:?}"
        );
    }
}

/// Deterministic pseudo-random stream (SplitMix64).
pub(super) struct Rng(pub(super) u64);

impl Rng {
    pub(super) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub(super) fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}
