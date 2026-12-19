//! Exact heavy-key top-K: `GROUP BY k0, k1, .. ORDER BY COUNT(*) | COUNT(DISTINCT d) DESC
//! LIMIT n [OFFSET m]` over one part, when a group key is a dictionary column with
//! per-code statistics (row counts, block maxima, top codes and granule spans).
//!
//! A group's metric never exceeds the unfiltered row count of its key code `c`
//! (`count(c)`): `COUNT(*)` of a filtered subset of `c`'s rows is at most `count(c)`, and so
//! is the number of distinct values among them. With `k = n + m`:
//!
//! 1. Seed: evaluate every group whose key code is one of the most frequent codes, scanning
//!    only the granules those codes occur in and only the rows holding them. Their
//!    `k`-th largest metric `L` is a lower bound of the answer's `k`-th value.
//! 2. Candidates: any other group that can beat `L` has a key code with `count(c) > L`.
//!    Only dictionary blocks whose largest count exceeds `L` are read to list them. When
//!    there are none, step 1 is already exact.
//! 3. Evaluate the candidates' groups the same way and keep the top `k` of both steps.
//!
//! Rows are matched on the key's codes before any other column is read (and those codes
//! fill the key's lane, so the key column is decoded once per granule), integer-dictionary
//! keys and `COUNT(DISTINCT)` arguments stay codes, and values are resolved only for the
//! output groups. NULL-free keys of at most 64 bits in all are packed into one `u64`
//! hashed with an integer hasher. Anything unsupported, or a key that is not selective enough, returns
//! `None` and the caller takes the general path.

use std::{
    collections::HashMap,
    hash::{BuildHasher, Hash},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering as AtomOrd},
        Arc,
    },
};

use crate::{
    exec_v2::{
        codes::{
            code_of_view, code_width, decode_codes, load_granules, CodeDict, CodeGranule, ReadAs,
        },
        filter::{eval_pred_on_granule, non_empty_pred, split_conjuncts, Selection},
        filter_excludes_empty_str,
        flat_map::FlatSet,
        group_by::{i64_to_typed_kv, passes_having, update_general_acc, GeneralAcc},
        group_by_fast::FastIntBuildHasher,
        plan::{
            AggItem, AggKind, GroupKeyExpr, GroupOrderSpec, GroupOutputItem, GroupOutputRef,
            HavingPred, NativePred,
        },
        pool::run_parallel,
        scan::{const_granule_i64, fixed_zone_maps, scan_chunks},
    },
    format_v2::{
        index::{FixedZoneMap, KeyValue},
        int_dict::IntDictionary,
        non_empty::NonEmptyIndex,
        raw::{bit_is_set, RawGranule},
        reader::StringDictionary,
        ColType,
    },
    provider_v2::V2TableDesc,
};

/// Most group keys.
const MAX_KEYS: usize = 4;
/// Most candidate key codes in step 3; more means the key is not selective.
const MAX_CANDIDATES: usize = 16_384;
/// Fewest seed codes in step 1.
const MIN_SEED: usize = 32;
/// Most codes of a wide step-1 seed (see [`wide_seed`]).
const WIDE_SEED_CAP: usize = 6_144;

/// How one group key is computed per row and turned back into its output value.
enum Lane {
    Const(i64),
    /// String dictionary code.
    StrCode {
        col: usize,
        dict: Arc<StringDictionary>,
    },
    /// Integer dictionary code (read through a [`ReadAs::Codes`] view).
    IntCode {
        col: usize,
        dict: Arc<IntDictionary>,
        width: usize,
        ty: ColType,
    },
    /// Integer value.
    Int {
        col: usize,
        ty: ColType,
    },
    ExtractMinute(usize),
    DateTruncMinute(usize),
}

impl Lane {
    /// The column the lane reads.
    fn col(&self) -> Option<usize> {
        match self {
            Self::Const(_) => None,
            Self::StrCode { col, .. } | Self::IntCode { col, .. } | Self::Int { col, .. } => {
                Some(*col)
            }
            Self::ExtractMinute(c) | Self::DateTruncMinute(c) => Some(*c),
        }
    }

    /// Value of row `r` (`None` for NULL).
    #[inline]
    fn value(&self, decoded: &[Option<RawGranule<'_>>], r: usize) -> Option<u64> {
        let raw = |c: usize| decoded[c].as_ref().unwrap();
        match self {
            Self::Const(_) => Some(0),
            Self::StrCode { col, .. } => {
                let g = raw(*col);
                g.is_valid(r).then(|| g.dict_code(r).unwrap_or(0) as u64)
            }
            Self::IntCode { col, .. } | Self::Int { col, .. } => {
                raw(*col).get_i64(r).map(|v| v as u64)
            }
            Self::ExtractMinute(c) => raw(*c)
                .get_i64(r)
                .map(|ts| ts.div_euclid(60_000_000).rem_euclid(60) as u64),
            Self::DateTruncMinute(c) => raw(*c)
                .get_i64(r)
                .map(|ts| ts.saturating_sub(ts.rem_euclid(60_000_000)) as u64),
        }
    }

    /// Lane `i` of `keys[j]` from row `rows[j]`, matching [`Self::value`]. NULL-free
    /// fixed-width and dictionary granules are read straight from their slices.
    fn fill(
        &self,
        i: usize,
        decoded: &[Option<RawGranule<'_>>],
        rows: &[u16],
        keys: &mut [GroupKey],
    ) {
        #[inline(always)]
        fn each<const W: usize>(
            bytes: &[u8],
            i: usize,
            rows: &[u16],
            keys: &mut [GroupKey],
            f: impl Fn([u8; W]) -> u64,
        ) {
            let vals = bytes.as_chunks::<W>().0;
            for (k, &r) in keys.iter_mut().zip(rows) {
                k.vals[i] = f(vals[r as usize]);
            }
        }
        let raw = |c: usize| decoded[c].as_ref().unwrap();
        let i16v = |b: [u8; 2]| i64::from(i16::from_le_bytes(b)) as u64;
        let i32v = |b: [u8; 4]| i64::from(i32::from_le_bytes(b)) as u64;
        let i64v = |b: [u8; 8]| u64::from_le_bytes(b);
        let minute = |b: [u8; 8]| {
            let ts = i64::from_le_bytes(b);
            ts.div_euclid(60_000_000).rem_euclid(60) as u64
        };
        let trunc = |b: [u8; 8]| {
            let ts = i64::from_le_bytes(b);
            ts.saturating_sub(ts.rem_euclid(60_000_000)) as u64
        };
        match self {
            Self::Const(_) => {
                for k in keys.iter_mut() {
                    k.vals[i] = 0;
                }
                return;
            }
            Self::StrCode { col, .. } => match raw(*col) {
                RawGranule::Utf8Dict {
                    valid: None,
                    codes_bytes,
                    ..
                } => {
                    return each::<2>(codes_bytes, i, rows, keys, |b| {
                        u64::from(u16::from_le_bytes(b))
                    })
                }
                RawGranule::Utf8Dict32 {
                    valid: None,
                    codes_bytes,
                    ..
                } => {
                    return each::<4>(codes_bytes, i, rows, keys, |b| {
                        u64::from(u32::from_le_bytes(b))
                    })
                }
                _ => {}
            },
            Self::IntCode { col, .. } | Self::Int { col, .. } => match *raw(*col) {
                RawGranule::I16 {
                    valid: None, bytes, ..
                } => return each::<2>(bytes, i, rows, keys, i16v),
                RawGranule::I32 {
                    valid: None, bytes, ..
                }
                | RawGranule::Date32 {
                    valid: None, bytes, ..
                } => return each::<4>(bytes, i, rows, keys, i32v),
                RawGranule::I64 {
                    valid: None, bytes, ..
                }
                | RawGranule::TsMicro {
                    valid: None, bytes, ..
                } => return each::<8>(bytes, i, rows, keys, i64v),
                _ => {}
            },
            Self::ExtractMinute(c) => match *raw(*c) {
                RawGranule::I64 {
                    valid: None, bytes, ..
                }
                | RawGranule::TsMicro {
                    valid: None, bytes, ..
                } => return each::<8>(bytes, i, rows, keys, minute),
                _ => {}
            },
            Self::DateTruncMinute(c) => match *raw(*c) {
                RawGranule::I64 {
                    valid: None, bytes, ..
                }
                | RawGranule::TsMicro {
                    valid: None, bytes, ..
                } => return each::<8>(bytes, i, rows, keys, trunc),
                _ => {}
            },
        }
        for (k, &r) in keys.iter_mut().zip(rows) {
            match self.value(decoded, r as usize) {
                Some(v) => k.vals[i] = v,
                None => k.nulls |= 1 << i,
            }
        }
    }

    /// Output value of lane value `v`.
    fn output(&self, v: Option<u64>) -> Result<KeyValue, String> {
        let Some(v) = v else {
            return Ok(KeyValue::Null);
        };
        Ok(match self {
            Self::Const(k) => KeyValue::I64(*k),
            Self::StrCode { dict, .. } => KeyValue::Utf8(
                String::from_utf8(dict.try_get_bytes(v as u32)?.to_vec())
                    .map_err(|_| "invalid UTF-8 in dictionary")?,
            ),
            Self::IntCode {
                dict, width, ty, ..
            } => i64_to_typed_kv(
                Some(dict.value_unpinned(code_of_view(v as i64, *width))?),
                *ty,
                0,
            ),
            Self::Int { ty, .. } => i64_to_typed_kv(Some(v as i64), *ty, 0),
            Self::ExtractMinute(_) => KeyValue::I32(v as i32),
            Self::DateTruncMinute(_) => KeyValue::TsMicro(v as i64),
        })
    }
}

/// A group: lane values plus a NULL bit per lane.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct GroupKey {
    vals: [u64; MAX_KEYS],
    nulls: u8,
}

/// Mask of the low `bits` bits (`bits <= 64`).
#[inline]
fn low_mask(bits: u32) -> u64 {
    u64::MAX.checked_shr(64 - bits).unwrap_or(0)
}

/// Bit layout of NULL-free [`GroupKey`]s packed into one `u64`: per lane `(shift, bits,
/// sign-extend)`.
struct Packing(Vec<(u32, u32, bool)>);

impl Packing {
    /// The layout of `lanes`, or `None` when a lane may be NULL or they need over 64 bits.
    fn of(lanes: &[Lane], cols: &[crate::format_v2::ColumnMeta]) -> Option<Self> {
        let mut shift = 0u32;
        let mut out = Vec::with_capacity(lanes.len());
        for lane in lanes {
            let (bits, signed) = match lane {
                Lane::Const(_) => (0, false),
                Lane::StrCode { col, dict } => {
                    (!cols[*col].has_nulls).then_some(())?;
                    (
                        u64::BITS - (dict.len() as u64).saturating_sub(1).leading_zeros(),
                        false,
                    )
                }
                Lane::IntCode { col, dict, .. } => {
                    (!cols[*col].has_nulls).then_some(())?;
                    (
                        u64::BITS - (dict.len() as u64).saturating_sub(1).leading_zeros(),
                        false,
                    )
                }
                Lane::Int { col, ty } => {
                    (!cols[*col].has_nulls).then_some(())?;
                    match ty {
                        ColType::Bool => (1, false),
                        ColType::I16 => (16, true),
                        ColType::I32 | ColType::Date32 => (32, true),
                        _ => (64, true),
                    }
                }
                Lane::ExtractMinute(c) => {
                    (!cols[*c].has_nulls).then_some(())?;
                    (6, false)
                }
                Lane::DateTruncMinute(c) => {
                    (!cols[*c].has_nulls).then_some(())?;
                    (64, false)
                }
            };
            out.push((shift, bits, signed));
            shift += bits;
            if shift > 64 {
                return None;
            }
        }
        Some(Self(out))
    }

    #[inline]
    fn pack(&self, k: &GroupKey) -> u64 {
        let mut v = 0u64;
        for (i, &(shift, bits, _)) in self.0.iter().enumerate() {
            if bits > 0 {
                v |= (k.vals[i] & low_mask(bits)) << shift;
            }
        }
        v
    }

    fn unpack(&self, v: u64) -> GroupKey {
        let mut k = GroupKey {
            vals: [0; MAX_KEYS],
            nulls: 0,
        };
        for (i, &(shift, bits, signed)) in self.0.iter().enumerate() {
            if bits == 0 {
                continue;
            }
            let x = (v >> shift) & low_mask(bits);
            k.vals[i] = if signed && bits < 64 {
                (((x << (64 - bits)) as i64) >> (64 - bits)) as u64
            } else {
                x
            };
        }
        k
    }
}

/// How groups are keyed in the hash maps of [`eval_groups`].
trait KeyRepr: Copy + Eq + Hash + Send + Sync {
    type S: BuildHasher + Default + Send;
    /// The keys of `keys` in this representation (`buf` holds converted ones).
    fn convert<'a>(
        keys: &'a [GroupKey],
        buf: &'a mut Vec<Self>,
        p: Option<&Packing>,
    ) -> Result<&'a [Self], String>;
    fn unpack(self, p: Option<&Packing>) -> Result<GroupKey, String>;
}

impl KeyRepr for GroupKey {
    type S = ahash::RandomState;

    fn convert<'a>(
        keys: &'a [GroupKey],
        _: &'a mut Vec<Self>,
        _: Option<&Packing>,
    ) -> Result<&'a [Self], String> {
        Ok(keys)
    }

    fn unpack(self, _: Option<&Packing>) -> Result<GroupKey, String> {
        Ok(self)
    }
}

impl KeyRepr for u64 {
    type S = FastIntBuildHasher;

    fn convert<'a>(
        keys: &'a [GroupKey],
        buf: &'a mut Vec<Self>,
        p: Option<&Packing>,
    ) -> Result<&'a [Self], String> {
        let p = p.ok_or_else(|| "internal: missing key packing".to_string())?;
        buf.clear();
        buf.extend(keys.iter().map(|k| p.pack(k)));
        Ok(buf)
    }

    fn unpack(self, p: Option<&Packing>) -> Result<GroupKey, String> {
        Ok(
            p.ok_or_else(|| "internal: missing key packing".to_string())?
                .unpack(self),
        )
    }
}

struct Plan<'q> {
    part: usize,
    key_col: usize,
    key_dict: CodeDict,
    lanes: Vec<Lane>,
    /// Columns decoded per granule (and how), without the key column when its codes
    /// alone fill lane [`Self::key_lane`].
    scan_reads: Vec<(usize, ReadAs)>,
    key_lane: Option<usize>,
    /// Layout of packed `u64` keys, when every lane fits.
    packing: Option<Packing>,
    aggs: &'q [AggItem],
    col_types: &'q [ColType],
    /// Aggregate ordering the groups (`COUNT(*)` or `COUNT(DISTINCT)`).
    order_agg: usize,
    having: Option<HavingPred>,
    /// A key code no output row can hold (the empty string under `key <> ''`).
    skip_code: Option<u32>,
    acc: AccKind,
    /// [`AccKind::Num`]: summed `(column, added constant)` per slot, and the slot of each
    /// aggregate (`None` for `COUNT(*)`).
    num_cols: Vec<(usize, i64)>,
    num_slot: Vec<Option<usize>>,
    /// [`AccKind::Distinct`]: the `COUNT(DISTINCT)` column (read as codes).
    distinct_col: usize,
}

/// Per-group accumulator chosen for the aggregate list.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AccKind {
    /// Only `COUNT(*)`: one counter.
    Count,
    /// `COUNT(*)` and up to [`MAX_NUM_SLOTS`] integer `SUM` / `AVG`: inline sums.
    Num,
    /// `COUNT(*)` and `COUNT(DISTINCT d)` of one integer-dictionary column: a code set.
    Distinct,
    /// Anything else: [`GeneralAcc`].
    General,
}

/// Most `SUM` / `AVG` slots of [`AccKind::Num`].
const MAX_NUM_SLOTS: usize = 4;

/// Accumulator of one group.
trait Acc: Send + Sized {
    fn new(plan: &Plan<'_>) -> Self;
    fn update(
        &mut self,
        plan: &Plan<'_>,
        decoded: &[Option<RawGranule<'_>>],
        r: usize,
    ) -> Result<(), String>;
    fn merge(&mut self, other: Self);
    /// [`Self::update`] the group of `keys[i]` with row `rs[i]`, for every `i`. `consts`
    /// (per [`Plan::num_cols`] slot, [`AccKind::Num`] only) holds the value of a summed
    /// column that is constant and NULL-free in this granule and was not decoded.
    fn update_rows<K: Copy + Eq + Hash, S: BuildHasher>(
        groups: &mut HashMap<K, Self, S>,
        plan: &Plan<'_>,
        keys: &[K],
        rs: &[u16],
        decoded: &[Option<RawGranule<'_>>],
        _consts: &[Option<i64>; MAX_NUM_SLOTS],
    ) -> Result<(), String> {
        for (key, &r) in keys.iter().zip(rs) {
            groups
                .entry(*key)
                .or_insert_with(|| Self::new(plan))
                .update(plan, decoded, r as usize)?;
        }
        Ok(())
    }
    /// Make [`Self::metric`] and [`Self::output`] exact; called once all rows are in.
    fn finish(&mut self) {}
    fn count_star(&self) -> u64;
    /// Value of the ordering aggregate.
    fn metric(&self, plan: &Plan<'_>) -> u64;
    fn output(&self, plan: &Plan<'_>, ai: usize) -> Result<KeyValue, String>;
}

impl Acc for GeneralAcc {
    fn new(plan: &Plan<'_>) -> Self {
        GeneralAcc::new_typed(plan.aggs, plan.col_types)
    }

    #[inline]
    fn update(
        &mut self,
        plan: &Plan<'_>,
        decoded: &[Option<RawGranule<'_>>],
        r: usize,
    ) -> Result<(), String> {
        update_general_acc(self, plan.aggs, plan.col_types, decoded, r)
    }

    fn merge(&mut self, other: Self) {
        self.merge_from(other);
    }

    fn count_star(&self) -> u64 {
        self.count_star
    }

    fn metric(&self, plan: &Plan<'_>) -> u64 {
        match plan.aggs[plan.order_agg].kind {
            AggKind::CountStar => self.count_star,
            _ => self.distinct_len(plan.order_agg).unwrap_or(0),
        }
    }

    fn output(&self, plan: &Plan<'_>, ai: usize) -> Result<KeyValue, String> {
        GeneralAcc::output(self, ai, plan.aggs, plan.col_types)
    }
}

/// [`AccKind::Count`].
struct CountAcc(u64);

impl Acc for CountAcc {
    fn new(_: &Plan<'_>) -> Self {
        Self(0)
    }

    #[inline]
    fn update(
        &mut self,
        _: &Plan<'_>,
        _: &[Option<RawGranule<'_>>],
        _: usize,
    ) -> Result<(), String> {
        self.0 += 1;
        Ok(())
    }

    fn merge(&mut self, other: Self) {
        self.0 += other.0;
    }

    /// One map update per run of equal keys.
    fn update_rows<K: Copy + Eq + Hash, S: BuildHasher>(
        groups: &mut HashMap<K, Self, S>,
        _: &Plan<'_>,
        keys: &[K],
        _: &[u16],
        _: &[Option<RawGranule<'_>>],
        _: &[Option<i64>; MAX_NUM_SLOTS],
    ) -> Result<(), String> {
        let mut i = 0;
        while let Some(&k) = keys.get(i) {
            let mut j = i + 1;
            while keys.get(j) == Some(&k) {
                j += 1;
            }
            groups.entry(k).or_insert(Self(0)).0 += (j - i) as u64;
            i = j;
        }
        Ok(())
    }

    fn count_star(&self) -> u64 {
        self.0
    }

    fn metric(&self, _: &Plan<'_>) -> u64 {
        self.0
    }

    fn output(&self, _: &Plan<'_>, _: usize) -> Result<KeyValue, String> {
        Ok(KeyValue::I64(self.0 as i64))
    }
}

/// A summed column of one granule: NULL-free integer slices are read directly.
enum NumCol<'a> {
    /// Every row holds this value (granule zone map with `min == max`, no NULLs).
    Const(i64),
    I16(&'a [[u8; 2]]),
    I32(&'a [[u8; 4]]),
    I64(&'a [[u8; 8]]),
    Raw(&'a RawGranule<'a>),
}

impl<'a> NumCol<'a> {
    fn of(raw: &'a RawGranule<'a>) -> Self {
        match *raw {
            RawGranule::I16 {
                valid: None, bytes, ..
            } => Self::I16(bytes.as_chunks::<2>().0),
            RawGranule::I32 {
                valid: None, bytes, ..
            }
            | RawGranule::Date32 {
                valid: None, bytes, ..
            } => Self::I32(bytes.as_chunks::<4>().0),
            RawGranule::I64 {
                valid: None, bytes, ..
            }
            | RawGranule::TsMicro {
                valid: None, bytes, ..
            } => Self::I64(bytes.as_chunks::<8>().0),
            _ => Self::Raw(raw),
        }
    }

    #[inline(always)]
    fn get(&self, r: usize) -> Option<i64> {
        match self {
            Self::Const(v) => Some(*v),
            Self::I16(v) => Some(i64::from(i16::from_le_bytes(v[r]))),
            Self::I32(v) => Some(i64::from(i32::from_le_bytes(v[r]))),
            Self::I64(v) => Some(i64::from_le_bytes(v[r])),
            Self::Raw(g) => g.get_i64(r),
        }
    }
}

/// [`AccKind::Num`]: `(sum, non-NULL count)` per slot.
struct NumAcc {
    count: u64,
    sums: [(i128, u64); MAX_NUM_SLOTS],
}

impl Acc for NumAcc {
    fn new(_: &Plan<'_>) -> Self {
        Self {
            count: 0,
            sums: [(0, 0); MAX_NUM_SLOTS],
        }
    }

    #[inline]
    fn update(
        &mut self,
        plan: &Plan<'_>,
        decoded: &[Option<RawGranule<'_>>],
        r: usize,
    ) -> Result<(), String> {
        self.count += 1;
        for (slot, &(col, add)) in self.sums.iter_mut().zip(&plan.num_cols) {
            if let Some(v) = decoded[col].as_ref().unwrap().get_i64(r) {
                if add != 0 {
                    v.checked_add(add).ok_or("bigint out of range")?;
                }
                slot.0 += i128::from(v) + i128::from(add);
                slot.1 += 1;
            }
        }
        Ok(())
    }

    fn merge(&mut self, other: Self) {
        self.count += other.count;
        for (a, b) in self.sums.iter_mut().zip(other.sums) {
            a.0 += b.0;
            a.1 += b.1;
        }
    }

    /// Columns resolved to slices once per granule, not dispatched per row.
    fn update_rows<K: Copy + Eq + Hash, S: BuildHasher>(
        groups: &mut HashMap<K, Self, S>,
        plan: &Plan<'_>,
        keys: &[K],
        rs: &[u16],
        decoded: &[Option<RawGranule<'_>>],
        consts: &[Option<i64>; MAX_NUM_SLOTS],
    ) -> Result<(), String> {
        let cols: Vec<(NumCol<'_>, i64)> = plan
            .num_cols
            .iter()
            .zip(consts)
            .map(|(&(c, add), k)| {
                if let Some(v) = *k {
                    return Ok((NumCol::Const(v), add));
                }
                let raw = decoded[c].as_ref().ok_or("summed column not decoded")?;
                Ok((NumCol::of(raw), add))
            })
            .collect::<Result<_, String>>()?;
        for (key, &r) in keys.iter().zip(rs) {
            let acc = groups.entry(*key).or_insert_with(|| Self::new(plan));
            acc.count += 1;
            for (slot, (col, add)) in acc.sums.iter_mut().zip(&cols) {
                if let Some(v) = col.get(r as usize) {
                    if *add != 0 {
                        v.checked_add(*add).ok_or("bigint out of range")?;
                    }
                    slot.0 += i128::from(v) + i128::from(*add);
                    slot.1 += 1;
                }
            }
        }
        Ok(())
    }

    fn count_star(&self) -> u64 {
        self.count
    }

    fn metric(&self, _: &Plan<'_>) -> u64 {
        self.count
    }

    fn output(&self, plan: &Plan<'_>, ai: usize) -> Result<KeyValue, String> {
        let Some(slot) = plan.num_slot[ai] else {
            return Ok(KeyValue::I64(self.count as i64));
        };
        let (sum, n) = self.sums[slot];
        Ok(if n == 0 {
            KeyValue::Null
        } else if matches!(plan.aggs[ai].kind, AggKind::AvgCol { .. }) {
            KeyValue::F64(sum as f64 / n as f64)
        } else {
            KeyValue::I64(i64::try_from(sum).map_err(|_| "SUM overflowed i64".to_string())?)
        })
    }
}

/// [`AccKind::Distinct`]: the distinct column's codes in a flat hash set.
struct DistinctAcc {
    count: u64,
    codes: FlatSet<u64>,
}

impl Acc for DistinctAcc {
    fn new(_: &Plan<'_>) -> Self {
        Self {
            count: 0,
            codes: FlatSet::default(),
        }
    }

    #[inline]
    fn update(
        &mut self,
        plan: &Plan<'_>,
        decoded: &[Option<RawGranule<'_>>],
        r: usize,
    ) -> Result<(), String> {
        self.count += 1;
        // A code view: the value is injective in the code, and so is its low 32 bits.
        if let Some(v) = decoded[plan.distinct_col].as_ref().unwrap().get_i64(r) {
            self.codes.insert(u64::from(v as u32));
        }
        Ok(())
    }

    fn merge(&mut self, mut other: Self) {
        self.count += other.count;
        if self.codes.len() < other.codes.len() {
            std::mem::swap(&mut self.codes, &mut other.codes);
        }
        for c in other.codes.iter() {
            self.codes.insert(c);
        }
    }

    fn count_star(&self) -> u64 {
        self.count
    }

    fn metric(&self, plan: &Plan<'_>) -> u64 {
        match plan.aggs[plan.order_agg].kind {
            AggKind::CountStar => self.count,
            _ => self.codes.len() as u64,
        }
    }

    fn output(&self, plan: &Plan<'_>, ai: usize) -> Result<KeyValue, String> {
        Ok(match plan.aggs[ai].kind {
            AggKind::CountDistinct(_) => KeyValue::I64(self.codes.len() as i64),
            _ => KeyValue::I64(self.count as i64),
        })
    }
}

type Groups<K, A> = HashMap<K, A, <K as KeyRepr>::S>;

/// Per-thread state of [`eval_groups`].
struct Scan<K: KeyRepr, A> {
    groups: Groups<K, A>,
    /// Keys of the current granule's selected rows.
    keys: Vec<GroupKey>,
    /// [`Self::keys`] packed (packed representation only).
    packed: Vec<K>,
    /// Candidate rows of the current granule (reused).
    cand: Vec<u16>,
    /// Key codes indexed by row; only the current granule's candidate rows are valid.
    codes: Vec<u32>,
    /// Non-empty rows of the current granule from a `.nemp` bitmask (reused).
    sparse: Vec<u16>,
}

/// The accumulator chosen for an aggregate list, and its inputs (see [`Plan`]).
struct AccPlan {
    kind: AccKind,
    num_cols: Vec<(usize, i64)>,
    num_slot: Vec<Option<usize>>,
    distinct_col: usize,
}

impl AccPlan {
    fn of(kind: AccKind) -> Self {
        Self {
            kind,
            num_cols: Vec::new(),
            num_slot: Vec::new(),
            distinct_col: 0,
        }
    }
}

/// The accumulator for `aggs`, given how each column is read.
fn choose_acc(aggs: &[AggItem], col_types: &[ColType], reads: &[(usize, ReadAs)]) -> AccPlan {
    if aggs.iter().all(|a| matches!(a.kind, AggKind::CountStar)) {
        return AccPlan::of(AccKind::Count);
    }
    let mut distinct = None;
    let mut num_cols = Vec::new();
    let mut num_slot = Vec::with_capacity(aggs.len());
    for a in aggs {
        match a.kind {
            AggKind::CountStar => num_slot.push(None),
            AggKind::SumCol { col, add_const } | AggKind::AvgCol { col, add_const }
                if matches!(col_types[col], ColType::I16 | ColType::I32 | ColType::I64)
                    && distinct.is_none()
                    && num_cols.len() < MAX_NUM_SLOTS =>
            {
                num_slot.push(Some(num_cols.len()));
                num_cols.push((col, add_const));
            }
            AggKind::CountDistinct(d)
                if num_cols.is_empty()
                    && distinct.is_none_or(|x| x == d)
                    && reads.contains(&(d, ReadAs::Codes)) =>
            {
                distinct = Some(d);
            }
            _ => return AccPlan::of(AccKind::General),
        }
    }
    match distinct {
        Some(d) => AccPlan {
            distinct_col: d,
            ..AccPlan::of(AccKind::Distinct)
        },
        None => AccPlan {
            kind: AccKind::Num,
            num_cols,
            num_slot,
            distinct_col: 0,
        },
    }
}

/// `true` when a top-level conjunct of `pred` is a positive `LIKE`.
fn has_positive_like(pred: &NativePred) -> bool {
    let mut conjuncts = Vec::new();
    split_conjuncts(pred, &mut conjuncts);
    conjuncts
        .iter()
        .any(|p| matches!(p, NativePred::Like { negated: false, .. }))
}

/// Columns of `aggs` / `group_keys` that need values (not just codes or validity).
fn needs_values(col: usize, group_keys: &[GroupKeyExpr], aggs: &[AggItem]) -> bool {
    let in_keys = group_keys.iter().any(|gk| match gk {
        GroupKeyExpr::Col(_) | GroupKeyExpr::ConstI64(_) => false,
        GroupKeyExpr::ColAddConst { col: c, .. }
        | GroupKeyExpr::ExtractMinute(c)
        | GroupKeyExpr::DateTruncMinute(c)
        | GroupKeyExpr::RegexpReplace { col: c, .. } => *c == col,
        GroupKeyExpr::CaseWhenZero {
            cond_cols,
            then_col,
            ..
        } => *then_col == col || cond_cols.contains(&col),
    });
    in_keys
        || aggs.iter().any(|a| match a.kind {
            AggKind::CountStar
            | AggKind::CountNull
            | AggKind::CountCol(_)
            | AggKind::CountDistinct(_) => false,
            AggKind::SumCol { col: c, .. }
            | AggKind::AvgCol { col: c, .. }
            | AggKind::AvgOctetLength(c)
            | AggKind::AvgCharLength(c)
            | AggKind::MinCol(c)
            | AggKind::MaxCol(c) => c == col,
        })
}

/// Build the plan, or `None` when the query shape or the part's statistics do not fit.
#[allow(clippy::too_many_arguments)]
fn build_plan<'q>(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    part: usize,
    group_keys: &[GroupKeyExpr],
    aggs: &'q [AggItem],
    col_types: &'q [ColType],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    order_by: &[GroupOrderSpec],
) -> Result<Option<Plan<'q>>, String> {
    let [order] = order_by else {
        return Ok(None);
    };
    let GroupOutputRef::Agg(order_agg) = outputs[order.output_idx].item_ref else {
        return Ok(None);
    };
    if !order.descending
        || !matches!(
            aggs[order_agg].kind,
            AggKind::CountStar | AggKind::CountDistinct(_)
        )
        || group_keys.is_empty()
        || group_keys.len() > MAX_KEYS
    {
        return Ok(None);
    }
    // A positive `LIKE` already narrows the scan to few granules and rows (token index and
    // granule masks): one filtered pass beats seeding on the most frequent keys.
    if filter.is_some_and(has_positive_like) {
        return Ok(None);
    }
    let reader = &desc.parts[part];
    let cols = &reader.meta().columns;

    // Lanes, and how each referenced column is read.
    let mut reads: Vec<(usize, ReadAs)> = Vec::new();
    let mut add_read = |c: usize, how: ReadAs| {
        if !reads.iter().any(|&(rc, _)| rc == c) {
            reads.push((c, how));
        }
    };
    let int_dict_codes = |c: usize| -> Result<Option<(Arc<IntDictionary>, usize)>, String> {
        let Some(width) = cols[c].encoding.int_dict_width() else {
            return Ok(None);
        };
        if needs_values(c, group_keys, aggs) {
            return Ok(None);
        }
        Ok(reader.int_dict(c)?.map(|d| (d.clone(), width)))
    };
    let mut lanes = Vec::with_capacity(group_keys.len());
    for gk in group_keys {
        let lane = match gk {
            GroupKeyExpr::ConstI64(k) => Lane::Const(*k),
            GroupKeyExpr::Col(c) if col_types[*c] == ColType::Utf8 => {
                let Some(dict) = reader.dict(*c)? else {
                    return Ok(None);
                };
                add_read(*c, ReadAs::Values);
                Lane::StrCode {
                    col: *c,
                    dict: dict.clone(),
                }
            }
            GroupKeyExpr::Col(c) if col_types[*c] == ColType::F64 => return Ok(None),
            GroupKeyExpr::Col(c) => match int_dict_codes(*c)? {
                Some((dict, width)) => {
                    add_read(*c, ReadAs::Codes);
                    Lane::IntCode {
                        col: *c,
                        dict,
                        width,
                        ty: col_types[*c],
                    }
                }
                None => {
                    add_read(*c, ReadAs::Values);
                    Lane::Int {
                        col: *c,
                        ty: col_types[*c],
                    }
                }
            },
            GroupKeyExpr::ExtractMinute(c) if col_types[*c] == ColType::TsMicro => {
                add_read(*c, ReadAs::Values);
                Lane::ExtractMinute(*c)
            }
            GroupKeyExpr::DateTruncMinute(c) if col_types[*c] == ColType::TsMicro => {
                add_read(*c, ReadAs::Values);
                Lane::DateTruncMinute(*c)
            }
            _ => return Ok(None),
        };
        lanes.push(lane);
    }
    for a in aggs {
        match a.kind {
            AggKind::CountStar | AggKind::CountNull => {}
            AggKind::CountCol(c) | AggKind::CountDistinct(c) => {
                let how = if int_dict_codes(c)?.is_some() {
                    ReadAs::Codes
                } else {
                    ReadAs::Values
                };
                add_read(c, how);
            }
            AggKind::SumCol { col: c, .. }
            | AggKind::AvgCol { col: c, .. }
            | AggKind::AvgOctetLength(c)
            | AggKind::AvgCharLength(c)
            | AggKind::MinCol(c)
            | AggKind::MaxCol(c) => add_read(c, ReadAs::Values),
        }
    }

    // Key column: the highest-cardinality NULL-free dictionary key with statistics.
    let mut best: Option<(usize, CodeDict)> = None;
    for gk in group_keys {
        let GroupKeyExpr::Col(c) = *gk else {
            continue;
        };
        if cols[c].has_nulls || code_width(cols[c].encoding).is_none() {
            continue;
        }
        let Some(dict) = CodeDict::open(reader, c)? else {
            continue;
        };
        if reader.top_codes(c)?.is_empty() || reader.block_max_count(c, 0)?.is_none() {
            continue;
        }
        if best.as_ref().is_none_or(|(_, b)| dict.len() > b.len()) {
            best = Some((c, dict));
        }
    }
    let Some((key_col, key_dict)) = best else {
        return Ok(None);
    };
    let skip_code = match &key_dict {
        CodeDict::Str(d) if filter_excludes_empty_str(filter, key_col) => d.empty_code(),
        _ => None,
    };
    let AccPlan {
        kind: acc,
        num_cols,
        num_slot,
        distinct_col,
    } = choose_acc(aggs, col_types, &reads);
    // The key's codes (read to select rows anyway) fill its lane, unless another lane or
    // an aggregate reads the column.
    let lane_col = |l: &Lane| match l {
        Lane::Const(_) => None,
        Lane::StrCode { col, .. } | Lane::IntCode { col, .. } | Lane::Int { col, .. } => Some(*col),
        Lane::ExtractMinute(c) | Lane::DateTruncMinute(c) => Some(*c),
    };
    let code_lanes: Vec<usize> = lanes
        .iter()
        .enumerate()
        .filter(|(_, l)| {
            matches!(l, Lane::StrCode { col, .. } | Lane::IntCode { col, .. } if *col == key_col)
        })
        .map(|(i, _)| i)
        .collect();
    let key_uses = lanes
        .iter()
        .filter(|l| lane_col(l) == Some(key_col))
        .count();
    let agg_uses = agg_reads(aggs, key_col);
    let key_lane = match code_lanes.as_slice() {
        [i] if key_uses == 1 && !agg_uses => Some(*i),
        _ => None,
    };
    let scan_reads: Vec<(usize, ReadAs)> = reads
        .iter()
        .copied()
        .filter(|&(c, _)| key_lane.is_none() || c != key_col)
        .collect();
    let packing = Packing::of(&lanes, cols);
    Ok(Some(Plan {
        part,
        key_col,
        key_dict,
        lanes,
        scan_reads,
        key_lane,
        packing,
        aggs,
        col_types,
        order_agg,
        having,
        skip_code,
        acc,
        num_cols,
        num_slot,
        distinct_col,
    }))
}

/// Codes per bit of [`CodeSet`]'s coarse map (`log2`).
const COARSE_SHIFT: u32 = 8;

/// A set of key codes: one bit per code, plus one bit per 256 codes. The coarse map is
/// small enough to stay in L1 and rejects most non-members before the fine bitset (one bit
/// per dictionary code, possibly megabytes) is touched.
struct CodeSet {
    coarse: Vec<u64>,
    fine: Vec<u64>,
}

impl CodeSet {
    /// The set of `codes` below `len` (larger codes occur in no valid row).
    fn new(len: usize, codes: &[u32]) -> Self {
        let mut set = Self {
            coarse: vec![0; (len >> COARSE_SHIFT).div_ceil(64) + 1],
            fine: vec![0; len.div_ceil(64)],
        };
        for &c in codes.iter().filter(|&&c| (c as usize) < len) {
            set.fine[c as usize >> 6] |= 1 << (c & 63);
            let hi = c >> COARSE_SHIFT;
            set.coarse[hi as usize >> 6] |= 1 << (hi & 63);
        }
        set
    }

    #[inline]
    fn contains(&self, c: u32) -> bool {
        let hi = c >> COARSE_SHIFT;
        bit_get(&self.coarse, hi) && bit_get(&self.fine, c)
    }
}

#[inline]
fn bit_get(bits: &[u64], c: u32) -> bool {
    bits.get(c as usize >> 6)
        .is_some_and(|w| w >> (c & 63) & 1 != 0)
}

/// `chunks` restricted to granules where `mask` is set.
pub(super) fn mask_chunks(
    chunks: &[(usize, Vec<usize>)],
    mask: &[bool],
) -> Vec<(usize, Vec<usize>)> {
    chunks
        .iter()
        .map(|(p, gs)| {
            let kept = gs
                .iter()
                .copied()
                .filter(|&g| mask.get(g).copied().unwrap_or(false))
                .collect::<Vec<_>>();
            (*p, kept)
        })
        .filter(|(_, gs)| !gs.is_empty())
        .collect()
}

/// Rows of `gc` whose code is in `member` appended to `rows`, each one's code written to
/// `codes[row]` (`codes` grows to the granule's rows; other entries are left stale). An
/// error when a non-NULL row's code is not below `ndv` (the key dictionary's size).
fn gather_members(
    gc: &CodeGranule<'_>,
    member: &CodeSet,
    ndv: usize,
    rows: &mut Vec<u16>,
    codes: &mut Vec<u32>,
) -> Result<(), String> {
    /// Whether every non-NULL row's code is below `ndv`.
    #[inline(always)]
    fn run<const W: usize>(
        bytes: &[u8],
        dec: impl Fn([u8; W]) -> u32,
        valid: Option<&[u8]>,
        member: &CodeSet,
        ndv: usize,
        rows: &mut Vec<u16>,
        codes: &mut [u32],
    ) -> bool {
        let vals = bytes.as_chunks::<W>().0;
        let mut bad = false;
        match valid {
            None => {
                for (r, &b) in vals.iter().enumerate() {
                    let c = dec(b);
                    bad |= c as usize >= ndv;
                    if member.contains(c) {
                        codes[r] = c;
                        rows.push(r as u16);
                    }
                }
            }
            Some(v) => {
                for (r, &b) in vals.iter().enumerate() {
                    let c = dec(b);
                    if c as usize >= ndv {
                        bad |= bit_is_set(v, r);
                    } else if bit_is_set(v, r) && member.contains(c) {
                        codes[r] = c;
                        rows.push(r as u16);
                    }
                }
            }
        }
        !bad
    }
    let (valid, bytes, width) = gc.parts();
    let n = bytes.len() / width;
    if codes.len() < n {
        codes.resize(n, 0);
    }
    let ok = if width == 2 {
        run::<2>(
            bytes,
            |b| u32::from(u16::from_le_bytes(b)),
            valid,
            member,
            ndv,
            rows,
            codes,
        )
    } else {
        run::<4>(bytes, u32::from_le_bytes, valid, member, ndv, rows, codes)
    };
    if ok {
        Ok(())
    } else {
        Err("dictionary code out of range".into())
    }
}

/// [`gather_members`] restricted to the ascending rows `at` (only their codes are read and
/// checked against `ndv`).
fn gather_members_at(
    gc: &CodeGranule<'_>,
    member: &CodeSet,
    ndv: usize,
    at: &[u16],
    rows: &mut Vec<u16>,
    codes: &mut Vec<u32>,
) -> Result<(), String> {
    let (valid, bytes, width) = gc.parts();
    let n = bytes.len() / width;
    if codes.len() < n {
        codes.resize(n, 0);
    }
    for &r in at {
        let r = r as usize;
        if r >= n {
            return Err("row out of range of the key granule".into());
        }
        if valid.is_some_and(|v| !bit_is_set(v, r)) {
            continue;
        }
        let b = &bytes[r * width..(r + 1) * width];
        let c = if width == 2 {
            u32::from(u16::from_le_bytes([b[0], b[1]]))
        } else {
            u32::from_le_bytes([b[0], b[1], b[2], b[3]])
        };
        if c as usize >= ndv {
            return Err("dictionary code out of range".into());
        }
        if member.contains(c) {
            codes[r] = c;
            rows.push(r as u16);
        }
    }
    Ok(())
}

/// A top-level `col <> ''` conjunct of `filter` answered by `part`'s `.nemp` bitmask.
fn non_empty_conjunct<'f>(
    part: &crate::format_v2::reader::PartReader,
    filter: Option<&'f NativePred>,
) -> Result<Option<(&'f NativePred, Arc<NonEmptyIndex>)>, String> {
    let mut conj = Vec::new();
    if let Some(f) = filter {
        split_conjuncts(f, &mut conj);
    }
    for c in conj {
        if let Some((nemp, true)) = non_empty_pred(part, c)? {
            return Ok(Some((c, nemp)));
        }
    }
    Ok(None)
}

/// Whether an aggregate of `aggs` reads column `col`.
fn agg_reads(aggs: &[AggItem], col: usize) -> bool {
    aggs.iter().any(|a| match a.kind {
        AggKind::CountStar | AggKind::CountNull => false,
        AggKind::CountCol(c)
        | AggKind::CountDistinct(c)
        | AggKind::SumCol { col: c, .. }
        | AggKind::AvgCol { col: c, .. }
        | AggKind::AvgOctetLength(c)
        | AggKind::AvgCharLength(c)
        | AggKind::MinCol(c)
        | AggKind::MaxCol(c) => c == col,
    })
}

/// Exactly evaluate every group whose key code is in `codes`: only granules that may hold
/// one, and only their rows holding one, are read.
fn eval_groups<A: Acc, K: KeyRepr>(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    plan: &Plan<'_>,
    codes: &[u32],
    workers: usize,
) -> Result<Option<Groups<K, A>>, String> {
    let reader = &desc.parts[plan.part];
    let Some(mask) = reader.codes_to_granule_mask(plan.key_col, codes)? else {
        return Ok(None);
    };
    let mut chunks = mask_chunks(chunks, &mask);
    // A `col <> ''` conjunct with a `.nemp` bitmask: granules without a non-empty row are
    // skipped, and sparse granules match the key only at their non-empty rows.
    let nemp_conj = non_empty_conjunct(reader, filter)?;
    if let Some((_, nemp)) = &nemp_conj {
        for (p, gs) in &mut chunks {
            if *p == plan.part {
                gs.retain(|&g| nemp.granule_count(g) > 0);
            }
        }
        chunks.retain(|(_, gs)| !gs.is_empty());
    }
    // String key lanes of NULL-free columns read by nothing else: a granule whose `.nemp`
    // shows no non-empty row holds only `''`, so the lane is filled without decoding.
    let mut empty_lanes: Vec<(usize, usize, u32, Arc<NonEmptyIndex>)> = Vec::new();
    for (i, lane) in plan.lanes.iter().enumerate() {
        let Lane::StrCode { col, dict } = lane else {
            continue;
        };
        let (col, Some(ec)) = (*col, dict.empty_code()) else {
            continue;
        };
        if col == plan.key_col
            || reader.meta().columns[col].has_nulls
            || plan.lanes.iter().filter(|l| l.col() == Some(col)).count() != 1
            || agg_reads(plan.aggs, col)
        {
            continue;
        }
        if let Some(nemp) = reader.non_empty_index(col)? {
            empty_lanes.push((i, col, ec, nemp));
        }
    }
    let member = CodeSet::new(plan.key_dict.len(), codes);
    let num_cols = desc.schema.fields().len();
    // `SUM` / `AVG` columns that are constant and NULL-free in a granule (zone map
    // `min == max`, no NULLs) are added without decoding them, unless a key lane reads them.
    let const_zms: Vec<Option<&[FixedZoneMap]>> = if plan.acc == AccKind::Num {
        plan.num_cols
            .iter()
            .map(|&(c, _)| {
                if c == plan.key_col || plan.lanes.iter().any(|l| l.col() == Some(c)) {
                    return Ok(None);
                }
                fixed_zone_maps(reader, c)
            })
            .collect::<Result<_, String>>()?
    } else {
        Vec::new()
    };
    let maps = scan_chunks(
        desc,
        filter,
        &chunks,
        workers,
        || Scan::<K, A> {
            groups: Groups::<K, A>::default(),
            keys: Vec::new(),
            packed: Vec::new(),
            cand: Vec::new(),
            codes: Vec::new(),
            sparse: Vec::new(),
        },
        |st, p_idx, part, g, pool, preds| {
            let rows = part.meta().granule_row_count(g);
            let mut cand = std::mem::take(&mut st.cand);
            cand.clear();
            // Sparse non-empty rows first: the `<> ''` conjunct then holds for every
            // candidate and is not evaluated again.
            let sparse = match &nemp_conj {
                Some((pred, nemp))
                    if p_idx == plan.part && (nemp.granule_count(g) as usize) * 2 < rows =>
                {
                    nemp.collect_rows(g, rows, &mut st.sparse)?;
                    Some(*pred)
                }
                _ => None,
            };
            let gc = decode_codes(part, &mut pool.cursors, plan.key_col, g, rows)?;
            let ndv = plan.key_dict.len();
            match sparse {
                Some(_) => {
                    gather_members_at(&gc, &member, ndv, &st.sparse, &mut cand, &mut st.codes)?
                }
                None => gather_members(&gc, &member, ndv, &mut cand, &mut st.codes)?,
            }
            if cand.is_empty() {
                st.cand = cand;
                return Ok(());
            }
            let mut sel = Selection::Rows(cand);
            for p in preds {
                if sparse.is_some_and(|done| std::ptr::eq(done, *p)) {
                    continue;
                }
                sel = eval_pred_on_granule(part, &mut pool.cursors, g, rows, p, sel)?;
                if sel.is_empty() {
                    return Ok(());
                }
            }
            let mut consts = [None; MAX_NUM_SLOTS];
            for (slot, &zm) in const_zms.iter().enumerate() {
                consts[slot] = const_granule_i64(zm, g);
            }
            // Lanes whose column is all `''` in this granule (bit `i` = lane `i`).
            let mut empty_lane_bits = 0u32;
            if p_idx == plan.part {
                for (i, _, _, nemp) in &empty_lanes {
                    if nemp.granule_count(g) == 0 {
                        empty_lane_bits |= 1 << i;
                    }
                }
            }
            #[cfg(test)]
            if empty_lane_bits != 0 {
                tests::EMPTY_LANE_GRANULES.fetch_add(1, AtomOrd::Relaxed);
            }
            let any_const = consts.iter().any(Option::is_some);
            let reads_g: Vec<(usize, ReadAs)>;
            let reads: &[(usize, ReadAs)] = if any_const || empty_lane_bits != 0 {
                // A summed column is skipped only when every slot summing it is constant.
                reads_g = plan
                    .scan_reads
                    .iter()
                    .copied()
                    .filter(|&(c, _)| {
                        let mut slots = plan.num_cols.iter().zip(&consts).filter(|(n, _)| n.0 == c);
                        let mut any = false;
                        let all_const = slots.all(|(_, k)| {
                            any = true;
                            k.is_some()
                        });
                        let empty = empty_lanes
                            .iter()
                            .any(|&(i, col, ..)| col == c && empty_lane_bits & (1 << i) != 0);
                        !(any && all_const) && !empty
                    })
                    .collect();
                #[cfg(test)]
                if any_const {
                    tests::CONST_GRANULES.fetch_add(1, AtomOrd::Relaxed);
                }
                &reads_g
            } else {
                &plan.scan_reads
            };
            let decoded = load_granules(part, &mut pool.cursors, reads, g, rows, num_cols)?;
            let all;
            let rs: &[u16] = match &sel {
                Selection::All => {
                    all = (0..rows as u32).map(|r| r as u16).collect::<Vec<_>>();
                    &all
                }
                Selection::Rows(rs) => rs,
                Selection::None => return Ok(()),
            };
            // Keys column by column (one dispatch per lane and granule), then one map
            // update per row (or run of equal keys).
            let keys = &mut st.keys;
            keys.clear();
            keys.resize(
                rs.len(),
                GroupKey {
                    vals: [0; MAX_KEYS],
                    nulls: 0,
                },
            );
            for (i, lane) in plan.lanes.iter().enumerate() {
                if plan.key_lane == Some(i) {
                    for (k, &r) in keys.iter_mut().zip(rs) {
                        k.vals[i] = u64::from(st.codes[r as usize]);
                    }
                } else if empty_lane_bits & (1 << i) != 0 {
                    let ec = empty_lanes.iter().find(|e| e.0 == i).map_or(0, |e| e.2);
                    for k in keys.iter_mut() {
                        k.vals[i] = u64::from(ec);
                    }
                } else {
                    lane.fill(i, &decoded, rs, keys);
                }
            }
            let ks = K::convert(keys, &mut st.packed, plan.packing.as_ref())?;
            A::update_rows(&mut st.groups, plan, ks, rs, &decoded, &consts)?;
            if let Selection::Rows(v) = sel {
                st.cand = v;
            }
            Ok(())
        },
    )?;
    let mut maps = maps.into_iter().map(|st| st.groups);
    let mut total = maps.next().unwrap_or_default();
    for m in maps {
        for (k, acc) in m {
            match total.entry(k) {
                std::collections::hash_map::Entry::Occupied(mut e) => e.get_mut().merge(acc),
                std::collections::hash_map::Entry::Vacant(e) => {
                    e.insert(acc);
                }
            }
        }
    }
    Ok(Some(total))
}

/// The groups passing `HAVING` sorted by metric descending, truncated to `k`.
fn top_groups<A: Acc, K: KeyRepr>(
    plan: &Plan<'_>,
    groups: Groups<K, A>,
    k: usize,
) -> Result<Vec<(u64, GroupKey, A)>, String> {
    let mut v: Vec<(u64, K, A)> = groups
        .into_iter()
        .filter(|(_, acc)| passes_having(plan.having, acc.count_star()))
        .map(|(key, mut acc)| {
            acc.finish();
            (acc.metric(plan), key, acc)
        })
        .collect();
    if v.len() > k {
        v.select_nth_unstable_by(k - 1, |a, b| b.0.cmp(&a.0));
        v.truncate(k);
    }
    v.sort_unstable_by_key(|g| std::cmp::Reverse(g.0));
    v.into_iter()
        .map(|(m, key, acc)| Ok((m, key.unpack(plan.packing.as_ref())?, acc)))
        .collect()
}

/// Key codes outside `seed` (and not `skip_code`) whose row count exceeds `bound`, in code
/// order, or `None` when there are more than [`MAX_CANDIDATES`]. Block counts are read in
/// parallel across `workers`.
fn candidates_above(
    desc: &V2TableDesc,
    plan: &Plan<'_>,
    seed: &[u32],
    bound: u64,
    workers: usize,
) -> Result<Option<Vec<u32>>, String> {
    Ok(codes_above(desc, plan, seed, bound, workers)?
        .map(|v| v.into_iter().map(|(c, _)| c).collect()))
}

/// [`candidates_above`] with each code's row count: `(code, count)` in code order.
fn codes_above(
    desc: &V2TableDesc,
    plan: &Plan<'_>,
    seed: &[u32],
    bound: u64,
    workers: usize,
) -> Result<Option<Vec<(u32, u32)>>, String> {
    let reader = &desc.parts[plan.part];
    let mut blocks = Vec::new();
    for b in 0..plan.key_dict.num_blocks() {
        match reader.block_max_count(plan.key_col, b)? {
            Some(m) if u64::from(m) > bound => blocks.push(b),
            Some(_) => {}
            None => return Ok(None),
        }
    }
    // Every such block holds at least one candidate.
    if blocks.len() > MAX_CANDIDATES {
        return Ok(None);
    }
    let mut seed_sorted = seed.to_vec();
    seed_sorted.sort_unstable();
    let next = AtomicUsize::new(0);
    let found = AtomicUsize::new(0);
    let over = AtomicBool::new(false);
    let parts = run_parallel(workers.clamp(1, blocks.len().max(1)), |_| {
        let mut out: Vec<(usize, Vec<(u32, u32)>)> = Vec::new();
        loop {
            if over.load(AtomOrd::Relaxed) {
                break;
            }
            let i = next.fetch_add(1, AtomOrd::Relaxed);
            let Some(&b) = blocks.get(i) else {
                break;
            };
            let first = plan.key_dict.block_codes(b).start;
            let mut codes = Vec::new();
            for (j, n) in plan.key_dict.block_counts(b)?.iter().enumerate() {
                let c = first + j as u32;
                if u64::from(n) > bound
                    && Some(c) != plan.skip_code
                    && seed_sorted.binary_search(&c).is_err()
                {
                    codes.push((c, n));
                }
            }
            if found.fetch_add(codes.len(), AtomOrd::Relaxed) + codes.len() > MAX_CANDIDATES {
                over.store(true, AtomOrd::Relaxed);
                break;
            }
            out.push((i, codes));
        }
        Ok::<_, String>(out)
    });
    if over.load(AtomOrd::Relaxed) {
        return Ok(None);
    }
    let mut all: Vec<(usize, Vec<(u32, u32)>)> = Vec::new();
    for p in parts {
        all.extend(p?);
    }
    all.sort_unstable_by_key(|(i, _)| *i);
    Ok(Some(all.into_iter().flat_map(|(_, c)| c).collect()))
}

/// Run the heavy-key top-K. `None` when not applicable; otherwise the top `limit + offset`
/// groups (ties arbitrary) as output rows, for the caller to order and slice.
#[allow(clippy::too_many_arguments)]
pub(super) fn run_heavy_topk(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    group_keys: &[GroupKeyExpr],
    aggs: &[AggItem],
    col_types: &[ColType],
    outputs: &[GroupOutputItem],
    having: Option<HavingPred>,
    order_by: &[GroupOrderSpec],
    limit: Option<usize>,
    offset: usize,
    workers: usize,
) -> Result<Option<Vec<Vec<KeyValue>>>, String> {
    let Some(&(part, _)) = chunks.first() else {
        return Ok(None);
    };
    let Some(k) = limit.map(|l| l.saturating_add(offset)) else {
        return Ok(None);
    };
    if k == 0 || chunks.iter().any(|(p, _)| *p != part) {
        return Ok(None);
    }
    let Some(plan) = build_plan(
        desc, filter, part, group_keys, aggs, col_types, outputs, having, order_by,
    )?
    else {
        return Ok(None);
    };
    #[cfg(test)]
    tests::LAST_ACC.with(|a| a.set(Some(plan.acc)));
    #[cfg(test)]
    tests::LAST_PACKED.with(|a| a.set(plan.packing.is_some()));
    fn with_key<A: Acc>(
        desc: &V2TableDesc,
        filter: Option<&NativePred>,
        chunks: &[(usize, Vec<usize>)],
        plan: &Plan<'_>,
        outputs: &[GroupOutputItem],
        k: usize,
        workers: usize,
    ) -> Result<Option<Vec<Vec<KeyValue>>>, String> {
        if plan.packing.is_some() {
            run_plan::<A, u64>(desc, filter, chunks, plan, outputs, k, workers)
        } else {
            run_plan::<A, GroupKey>(desc, filter, chunks, plan, outputs, k, workers)
        }
    }
    match plan.acc {
        AccKind::Count => with_key::<CountAcc>(desc, filter, chunks, &plan, outputs, k, workers),
        AccKind::Num => with_key::<NumAcc>(desc, filter, chunks, &plan, outputs, k, workers),
        AccKind::Distinct => {
            with_key::<DistinctAcc>(desc, filter, chunks, &plan, outputs, k, workers)
        }
        AccKind::General => {
            with_key::<GeneralAcc>(desc, filter, chunks, &plan, outputs, k, workers)
        }
    }
}

/// `true` when `pred` reads a column other than `col`.
fn refs_other_col(pred: &NativePred, col: usize) -> bool {
    match pred {
        NativePred::And(l, r) | NativePred::Or(l, r) => {
            refs_other_col(l, col) || refs_other_col(r, col)
        }
        NativePred::Not(inner) => refs_other_col(inner, col),
        NativePred::Cmp { col: c, .. }
        | NativePred::Between { col: c, .. }
        | NativePred::InList { col: c, .. }
        | NativePred::IsNull { col: c, .. }
        | NativePred::Like { col: c, .. } => *c != col,
    }
}

/// A wider step-1 seed, when the narrow `seed` already makes step 1 read most of the key
/// column and step 3 would likely rescan it: groups are split by other keys or rows by a
/// filter on other columns, so the seed's `k`-th metric (the step-2 bound) can fall far
/// below the top codes' row counts. The wide seed holds every code with more rows than a
/// generous estimate of that bound (`count(k-th top code) / 24`, at least 64), capped at
/// [`WIDE_SEED_CAP`] codes (the most frequent ones). Any seed is exact: step 2 still lists
/// every other code above the actual bound, so step 3 runs whenever the estimate was too
/// high, and not at all when the wide seed holds every candidate.
#[allow(clippy::too_many_arguments)]
fn wide_seed(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    plan: &Plan<'_>,
    top: &[(u32, u32)],
    seed: &[u32],
    k: usize,
    workers: usize,
) -> Result<Option<Vec<u32>>, String> {
    let split = plan.lanes.len() >= 3 || filter.is_some_and(|f| refs_other_col(f, plan.key_col));
    if !split || top.len() < k {
        return Ok(None);
    }
    let reader = &desc.parts[plan.part];
    let Some(mask) = reader.codes_to_granule_mask(plan.key_col, seed)? else {
        return Ok(None);
    };
    let (mut total, mut covered) = (0usize, 0usize);
    for (_, gs) in chunks {
        total += gs.len();
        covered += gs
            .iter()
            .filter(|&&g| mask.get(g).copied().unwrap_or(false))
            .count();
    }
    if covered * 2 < total {
        return Ok(None);
    }
    // Start at `k-th raw count / 24` and double if too many codes qualify, so skewed
    // dictionaries still get a bounded 1-pass wide seed instead of bailing to two passes.
    let mut est = (u64::from(top[k - 1].1) / 24).max(64);
    let mut wide = None;
    for _ in 0..5 {
        if let Some(w) = codes_above(desc, plan, &[], est, workers)? {
            wide = Some(w);
            break;
        }
        est = est.saturating_mul(2);
        if est >= u64::from(top[k - 1].1) {
            break;
        }
    }
    let Some(mut wide) = wide else {
        return Ok(None);
    };
    if wide.len() > WIDE_SEED_CAP {
        wide.select_nth_unstable_by(WIDE_SEED_CAP - 1, |a, b| b.1.cmp(&a.1));
        wide.truncate(WIDE_SEED_CAP);
    }
    let mut codes: Vec<u32> = wide
        .into_iter()
        .map(|(c, _)| c)
        .chain(seed.iter().copied())
        .collect();
    codes.sort_unstable();
    codes.dedup();
    #[cfg(test)]
    tests::WIDE_SEEDS.with(|n| n.set(n.get() + 1));
    Ok((codes.len() > seed.len()).then_some(codes))
}

/// Steps 1-3 of the module docs with accumulator `A`.
fn run_plan<A: Acc, K: KeyRepr>(
    desc: &V2TableDesc,
    filter: Option<&NativePred>,
    chunks: &[(usize, Vec<usize>)],
    plan: &Plan<'_>,
    outputs: &[GroupOutputItem],
    k: usize,
    workers: usize,
) -> Result<Option<Vec<Vec<KeyValue>>>, String> {
    let reader = &desc.parts[plan.part];

    // Step 1: the most frequent key codes.
    let top: Vec<(u32, u32)> = reader
        .top_codes(plan.key_col)?
        .into_iter()
        .filter(|&(c, _)| Some(c) != plan.skip_code)
        .collect();
    let mut seed: Vec<u32> = top
        .iter()
        .map(|&(c, _)| c)
        .take(k.saturating_mul(2).max(MIN_SEED))
        .collect();
    if let Some(wide) = wide_seed(desc, filter, chunks, plan, &top, &seed, k, workers)? {
        seed = wide;
    }
    let Some(seed_groups) = eval_groups::<A, K>(desc, filter, chunks, plan, &seed, workers)? else {
        return Ok(None);
    };
    let mut best = top_groups(plan, seed_groups, k)?;
    // A group beats the seed's k-th metric (0 when the seed has fewer than k groups) only
    // if its key code holds more rows; `HAVING COUNT(*) > n` needs more than n rows.
    let kth = best.get(k - 1).map_or(0, |&(m, ..)| m);
    let having_floor = match plan.having {
        None => 0,
        Some(HavingPred::CountStarGt(n)) => n,
        Some(HavingPred::CountStarGtEq(n)) => n.saturating_sub(1),
    };
    let bound = kth.max(having_floor);

    // Step 2: key codes that could still hold a group above the bound.
    let Some(rest) = candidates_above(desc, plan, &seed, bound, workers)? else {
        return Ok(None);
    };

    // Step 3: evaluate them.
    if !rest.is_empty() {
        #[cfg(test)]
        tests::STEP3_RUNS.with(|n| n.set(n.get() + 1));
        let Some(more) = eval_groups::<A, K>(desc, filter, chunks, plan, &rest, workers)? else {
            return Ok(None);
        };
        let mut all: Groups<GroupKey, A> =
            best.into_iter().map(|(_, key, acc)| (key, acc)).collect();
        all.extend(
            top_groups(plan, more, k)?
                .into_iter()
                .map(|(_, key, acc)| (key, acc)),
        );
        best = top_groups(plan, all, k)?;
    }

    let mut out = Vec::with_capacity(best.len());
    for (_, key, acc) in best {
        let kvs = plan
            .lanes
            .iter()
            .enumerate()
            .map(|(i, lane)| lane.output((key.nulls >> i & 1 == 0).then_some(key.vals[i])))
            .collect::<Result<Vec<_>, String>>()?;
        out.push(
            outputs
                .iter()
                .map(|o| match o.item_ref {
                    GroupOutputRef::Key(ki) => Ok(kvs[ki].clone()),
                    GroupOutputRef::Agg(ai) => acc.output(plan, ai),
                })
                .collect::<Result<Vec<_>, String>>()?,
        );
    }
    Ok(Some(out))
}

#[cfg(test)]
mod tests {
    use std::{
        cell::Cell,
        collections::{HashMap, HashSet},
    };

    /// `date_trunc('minute', ts)` lanes saturate at `i64::MIN` instead of overflowing.
    #[test]
    fn date_trunc_minute_lane_saturates_at_i64_min() {
        use crate::format_v2::raw::RawGranule;
        let vals = [i64::MIN, -1, 59_999_999, 60_000_001];
        let bytes: Vec<u8> = vals.iter().flat_map(|v| v.to_le_bytes()).collect();
        let decoded = vec![Some(RawGranule::TsMicro {
            rows: vals.len(),
            valid: None,
            bytes: &bytes,
        })];
        let lane = super::Lane::DateTruncMinute(0);
        let want = [i64::MIN, -60_000_000, 0, 60_000_000];
        for (r, w) in want.iter().enumerate() {
            assert_eq!(lane.value(&decoded, r), Some(*w as u64), "row {r}");
        }
        let mut keys = vec![
            super::GroupKey {
                vals: [0; super::MAX_KEYS],
                nulls: 0,
            };
            vals.len()
        ];
        lane.fill(0, &decoded, &[0, 1, 2, 3], &mut keys);
        for (k, w) in keys.iter().zip(want) {
            assert_eq!(k.vals[0], w as u64);
        }
    }

    /// A non-NULL key code past the dictionary is an error; NULL rows may hold any code.
    #[test]
    fn gather_members_rejects_out_of_range_codes() {
        use crate::exec_v2::codes::CodeGranule;
        let member = super::CodeSet::new(10, &[1, 3]);
        let (mut rows, mut codes) = (Vec::new(), Vec::new());
        // No NULLs, u16 codes: 1, 3, 4 (in range) then 10 (out of range).
        let mut g = vec![0u8];
        for c in [1u16, 3, 4] {
            g.extend_from_slice(&c.to_le_bytes());
        }
        let ok = CodeGranule::decode(&g, 3, 2).unwrap();
        super::gather_members(&ok, &member, 10, &mut rows, &mut codes).unwrap();
        assert_eq!(rows, vec![0, 1]);
        assert_eq!(&codes[..2], &[1, 3]);
        // Restricted to rows 1 and 2: only row 1 is a member.
        let mut at_rows = Vec::new();
        super::gather_members_at(&ok, &member, 10, &[1, 2], &mut at_rows, &mut codes).unwrap();
        assert_eq!(at_rows, vec![1]);
        assert_eq!(codes[1], 3);
        g.extend_from_slice(&10u16.to_le_bytes());
        let bad = CodeGranule::decode(&g, 4, 2).unwrap();
        let err = super::gather_members(&bad, &member, 10, &mut rows, &mut codes).unwrap_err();
        assert!(err.contains("out of range"), "{err}");
        // With a bitmap: an out-of-range code on a NULL row is fine, on a valid row not.
        for (bitmap, fine) in [(0b0111u8, true), (0b1111, false)] {
            let mut g = vec![1u8, bitmap];
            for c in [1u32, 3, 4, 99] {
                g.extend_from_slice(&c.to_le_bytes());
            }
            let gc = CodeGranule::decode(&g, 4, 4).unwrap();
            rows.clear();
            let res = super::gather_members(&gc, &member, 10, &mut rows, &mut codes);
            assert_eq!(res.is_ok(), fine, "bitmap {bitmap:#b}");
            if fine {
                assert_eq!(rows, vec![0, 1]);
            }
        }
    }

    use serde_json::Value;

    use crate::{
        exec_v2::test_util::{assert_topk_offset, Col, Rng, TestTable},
        format_v2::{index::KeyValue, ColEncoding},
    };

    /// Granules whose constant summed columns were not decoded (any thread).
    pub(super) static CONST_GRANULES: std::sync::atomic::AtomicUsize =
        std::sync::atomic::AtomicUsize::new(0);
    /// Granules where an all-empty string lane was filled without decoding (any thread).
    pub(super) static EMPTY_LANE_GRANULES: std::sync::atomic::AtomicUsize =
        std::sync::atomic::AtomicUsize::new(0);

    thread_local! {
        /// Step-3 passes run by this thread.
        pub(super) static STEP3_RUNS: Cell<usize> = const { Cell::new(0) };
        /// Wide step-1 seeds built by this thread.
        pub(super) static WIDE_SEEDS: Cell<usize> = const { Cell::new(0) };

        /// Accumulator of the last plan run by this thread.
        pub(super) static LAST_ACC: Cell<Option<super::AccKind>> = const { Cell::new(None) };
        /// Whether the last plan run by this thread packed its keys into a `u64`.
        pub(super) static LAST_PACKED: Cell<bool> = const { Cell::new(false) };

    }

    struct Row {
        u: i64,
        p: String,
        m: i16,
        ts: i64,
        x: Option<i32>,
        d: Option<i64>,
    }

    /// Heavy users whose rows are mostly `p = ''`, medium users with non-empty phrases and
    /// a long tail of light users, in shuffled order.
    fn table() -> (TestTable, Vec<Row>) {
        let mut rng = Rng(17);
        let mut rows = Vec::new();
        let mut push = |rng: &mut Rng, u: i64, p: String| {
            rows.push(Row {
                u,
                p,
                m: rng.below(4) as i16,
                ts: 1_600_000_000_000_000 + rng.below(3_600) as i64 * 1_000_000,
                x: (rng.below(9) != 0).then(|| rng.below(2_000) as i32 - 1_000),
                d: (rng.below(7) != 0).then(|| rng.below(400) as i64),
            });
        };
        for i in 0..40i64 {
            for r in 0..4000 - 60 * i {
                let p = if r % 20 == 0 {
                    format!("h{}", r % 3)
                } else {
                    String::new()
                };
                push(&mut rng, 1_000 + i, p);
            }
        }
        for j in 0..50i64 {
            for _ in 0..700 + 3 * j {
                push(&mut rng, 5_000 + j, format!("m{}", j % 5));
            }
        }
        for l in 0..25_000i64 {
            for _ in 0..1 + rng.below(4) {
                let p = match rng.below(3) {
                    0 => String::new(),
                    // Over 4,096 distinct phrases: the dictionary keeps per-code stats.
                    _ => format!("q{}", rng.below(6_000)),
                };
                push(&mut rng, 10_000 + l, p);
            }
        }
        // Fisher-Yates shuffle.
        for i in (1..rows.len()).rev() {
            rows.swap(i, rng.below(i as u64 + 1) as usize);
        }
        let t = TestTable::new(
            &["u", "p", "m", "ts", "x", "d"],
            vec![vec![
                Col::I64(rows.iter().map(|r| r.u).collect()),
                Col::Str(rows.iter().map(|r| r.p.clone()).collect()),
                Col::I16(rows.iter().map(|r| r.m).collect()),
                Col::Ts(rows.iter().map(|r| r.ts).collect()),
                Col::I32N(rows.iter().map(|r| r.x).collect()),
                Col::I64N(rows.iter().map(|r| r.d).collect()),
            ]],
        );
        assert_eq!(t.encoding(0, 0), ColEncoding::IntDictU16);
        assert_eq!(t.encoding(0, 1), ColEncoding::DictU16);
        // Most phrases are empty: `p <> ''` is answered from the `.nemp` bitmask.
        assert!(t.desc.parts[0].non_empty_index(1).unwrap().is_some());
        (t, rows)
    }

    /// Run the fast path directly; also returns the step-3 passes it made.
    fn heavy(t: &TestTable, sql: &str) -> (Option<Vec<Vec<KeyValue>>>, usize) {
        let before = STEP3_RUNS.with(Cell::get);
        let got = t.fast_path(super::run_heavy_topk, sql, 4).unwrap();
        (got, STEP3_RUNS.with(Cell::get) - before)
    }

    fn minute(ts: i64) -> i64 {
        ts.div_euclid(60_000_000).rem_euclid(60)
    }

    fn up(r: &Value, c: &str) -> (i64, String) {
        (r[c].as_i64().unwrap(), r["p"].as_str().unwrap().to_string())
    }

    #[test]
    fn count_star_one_and_two_pass_match_brute_force() {
        let (t, rows) = table();
        let mut all: HashMap<(i64, String), u64> = HashMap::new();
        let mut nonempty: HashMap<(i64, String), u64> = HashMap::new();
        for r in &rows {
            *all.entry((r.u, r.p.clone())).or_default() += 1;
            if !r.p.is_empty() {
                *nonempty.entry((r.u, r.p.clone())).or_default() += 1;
            }
        }
        // Unfiltered: the heavy users' `''` groups win and no other code can beat them.
        let sql = "SELECT u, p, COUNT(*) AS c FROM t GROUP BY u, p ORDER BY c DESC LIMIT 10";
        let (got, step3) = heavy(&t, sql);
        assert!(got.is_some() && step3 == 0, "one pass expected");
        for workers in [1, 4] {
            assert_topk_offset(&t.run(sql, workers), &all, 0, 10, "c", |r| up(r, "u"));
        }
        // `p <> ''`: the narrow seed's filtered groups are small, but it already touches
        // every granule, so the wide seed takes the medium users too: one pass. Sparse
        // granules match keys only at the bitmask's non-empty rows.
        let nemp = t.desc.parts[0].non_empty_index(1).unwrap().unwrap();
        let calls = nemp.collect_calls();
        for (limit, offset) in [(10usize, 0usize), (7, 4), (3, 40)] {
            let sql = format!(
                "SELECT u, p, COUNT(*) AS c FROM t WHERE p <> '' GROUP BY u, p \
                 ORDER BY c DESC LIMIT {limit} OFFSET {offset}"
            );
            let wide = WIDE_SEEDS.with(Cell::get);
            let (got, step3) = heavy(&t, &sql);
            assert!(got.is_some() && step3 == 0, "one pass expected: {sql}");
            assert!(WIDE_SEEDS.with(Cell::get) > wide, "{sql}");
            for workers in [1, 4] {
                assert_topk_offset(&t.run(&sql, workers), &nonempty, offset, limit, "c", |r| {
                    up(r, "u")
                });
            }
        }
        assert!(nemp.collect_calls() > calls, "sparse granules not used");
        // HAVING keeps the medium groups above 710 rows.
        let having: HashMap<(i64, String), u64> = nonempty
            .iter()
            .filter(|(_, &c)| c > 710)
            .map(|(k, &c)| (k.clone(), c))
            .collect();
        let sql = "SELECT u, p, COUNT(*) AS c FROM t WHERE p <> '' GROUP BY u, p \
                   HAVING COUNT(*) > 710 ORDER BY c DESC LIMIT 10";
        assert!(heavy(&t, sql).0.is_some());
        assert_topk_offset(&t.run(sql, 4), &having, 0, 10, "c", |r| up(r, "u"));
        // No group passes: the fast path declines and the general path returns nothing.
        let sql = "SELECT u, p, COUNT(*) AS c FROM t GROUP BY u, p \
                   HAVING COUNT(*) > 100000 ORDER BY c DESC LIMIT 10";
        assert_eq!(heavy(&t, sql).0, Some(vec![]));
        assert!(t.run(sql, 4).is_empty());
    }

    #[test]
    fn expression_keys_and_numeric_aggregates_match_brute_force() {
        let (t, rows) = table();
        // `EXTRACT(MINUTE)` key next to the dictionary keys.
        let mut want: HashMap<(i64, i64, String), u64> = HashMap::new();
        for r in &rows {
            *want.entry((r.u, minute(r.ts), r.p.clone())).or_default() += 1;
        }
        let sql = "SELECT u, EXTRACT(MINUTE FROM ts) AS mi, p, COUNT(*) AS c FROM t \
                   GROUP BY u, mi, p ORDER BY c DESC LIMIT 10";
        assert!(heavy(&t, sql).0.is_some());
        assert_topk_offset(&t.run(sql, 4), &want, 0, 10, "c", |r| {
            (
                r["u"].as_i64().unwrap(),
                r["mi"].as_i64().unwrap(),
                r["p"].as_str().unwrap().to_string(),
            )
        });

        // SUM / AVG / MIN / MAX of a nullable column, with OFFSET, under `p <> ''`.
        #[derive(Default)]
        struct Agg {
            c: u64,
            sum: i64,
            n: u64,
            min: Option<i32>,
            max: Option<i32>,
        }
        let mut groups: HashMap<(i64, i64), Agg> = HashMap::new();
        for r in rows.iter().filter(|r| !r.p.is_empty()) {
            let a = groups.entry((r.m as i64, r.u)).or_default();
            a.c += 1;
            if let Some(x) = r.x {
                a.sum += x as i64;
                a.n += 1;
                a.min = Some(a.min.map_or(x, |m| m.min(x)));
                a.max = Some(a.max.map_or(x, |m| m.max(x)));
            }
        }
        let counts: HashMap<(i64, i64), u64> = groups.iter().map(|(k, a)| (*k, a.c)).collect();
        let sql = "SELECT m, u, COUNT(*) AS c, SUM(x) AS sx, AVG(x) AS ax, MIN(x) AS mn, \
                   MAX(x) AS mx FROM t WHERE p <> '' GROUP BY m, u ORDER BY c DESC LIMIT 10 OFFSET 5";
        assert!(heavy(&t, sql).0.is_some());
        for workers in [1, 4] {
            let got = t.run(sql, workers);
            let key = |r: &Value| (r["m"].as_i64().unwrap(), r["u"].as_i64().unwrap());
            assert_topk_offset(&got, &counts, 5, 10, "c", key);
            for r in &got {
                let a = &groups[&key(r)];
                assert_eq!(r["sx"].as_i64(), (a.n > 0).then_some(a.sum));
                let avg = r["ax"].as_f64().unwrap();
                assert!((avg - a.sum as f64 / a.n as f64).abs() < 1e-9);
                assert_eq!(r["mn"].as_i64(), a.min.map(i64::from));
                assert_eq!(r["mx"].as_i64(), a.max.map(i64::from));
            }
        }
    }

    #[test]
    fn count_distinct_order_matches_brute_force() {
        let (t, rows) = table();
        // Integer-dictionary key with a nullable integer-dictionary distinct argument.
        let mut by_um: HashMap<(i64, i64), HashSet<i64>> = HashMap::new();
        // String key with the empty string filtered out.
        let mut by_pm: HashMap<(String, i64), HashSet<i64>> = HashMap::new();
        for r in &rows {
            let s = by_um.entry((r.u, r.m as i64)).or_default();
            if let Some(d) = r.d {
                s.insert(d);
            }
            if !r.p.is_empty() {
                let s = by_pm.entry((r.p.clone(), r.m as i64)).or_default();
                if let Some(d) = r.d {
                    s.insert(d);
                }
            }
        }
        let want: HashMap<(i64, i64), u64> = by_um
            .into_iter()
            .map(|(k, s)| (k, s.len() as u64))
            .collect();
        let sql = "SELECT u, m, COUNT(DISTINCT d) AS dd FROM t GROUP BY u, m \
                   ORDER BY dd DESC LIMIT 10";
        assert!(heavy(&t, sql).0.is_some());
        for workers in [1, 4] {
            assert_topk_offset(&t.run(sql, workers), &want, 0, 10, "dd", |r| {
                (r["u"].as_i64().unwrap(), r["m"].as_i64().unwrap())
            });
        }
        let want: HashMap<(String, i64), u64> = by_pm
            .into_iter()
            .map(|(k, s)| (k, s.len() as u64))
            .collect();
        let sql = "SELECT p, m, COUNT(DISTINCT d) AS dd FROM t WHERE p <> '' GROUP BY p, m \
                   ORDER BY dd DESC LIMIT 5 OFFSET 2";
        assert!(heavy(&t, sql).0.is_some());
        assert_topk_offset(&t.run(sql, 4), &want, 2, 5, "dd", |r| {
            (
                r["p"].as_str().unwrap().to_string(),
                r["m"].as_i64().unwrap(),
            )
        });
    }

    fn last_acc() -> Option<super::AccKind> {
        LAST_ACC.with(Cell::get)
    }

    /// Each aggregate list gets its specialized accumulator, and all match brute force.
    #[test]
    fn inline_accumulators_match_brute_force() {
        use super::AccKind;
        let (t, rows) = table();

        let sql = "SELECT u, p, COUNT(*) AS c FROM t WHERE p <> '' GROUP BY u, p \
                   ORDER BY c DESC LIMIT 10";
        assert!(heavy(&t, sql).0.is_some());
        assert_eq!(last_acc(), Some(AccKind::Count));

        // COUNT(*) + SUM / AVG (one with an added constant) of a nullable column.
        #[derive(Default)]
        struct Agg {
            c: u64,
            sum: i64,
            n: u64,
        }
        let mut groups: HashMap<(i64, i64), Agg> = HashMap::new();
        for r in rows.iter().filter(|r| !r.p.is_empty()) {
            let a = groups.entry((r.m as i64, r.u)).or_default();
            a.c += 1;
            if let Some(x) = r.x {
                a.sum += x as i64;
                a.n += 1;
            }
        }
        let counts: HashMap<(i64, i64), u64> = groups.iter().map(|(k, a)| (*k, a.c)).collect();
        let sql = "SELECT m, u, COUNT(*) AS c, SUM(x) AS sx, AVG(x) AS ax, SUM(x + 3) AS s3 \
                   FROM t WHERE p <> '' GROUP BY m, u ORDER BY c DESC LIMIT 10 OFFSET 2";
        assert!(heavy(&t, sql).0.is_some());
        assert_eq!(last_acc(), Some(AccKind::Num));
        for workers in [1, 4] {
            let got = t.run(sql, workers);
            let key = |r: &Value| (r["m"].as_i64().unwrap(), r["u"].as_i64().unwrap());
            assert_topk_offset(&got, &counts, 2, 10, "c", key);
            for r in &got {
                let a = &groups[&key(r)];
                assert_eq!(r["sx"].as_i64(), (a.n > 0).then_some(a.sum));
                assert_eq!(
                    r["s3"].as_i64(),
                    (a.n > 0).then_some(a.sum + 3 * a.n as i64)
                );
                let avg = r["ax"].as_f64().unwrap();
                assert!((avg - a.sum as f64 / a.n as f64).abs() < 1e-9);
            }
        }

        // COUNT(*) next to COUNT(DISTINCT) of an integer-dictionary column, both orders.
        let mut by_u: HashMap<i64, (u64, HashSet<i64>)> = HashMap::new();
        for r in &rows {
            let e = by_u.entry(r.u).or_default();
            e.0 += 1;
            if let Some(d) = r.d {
                e.1.insert(d);
            }
        }
        for order in ["c", "dd"] {
            let sql = format!(
                "SELECT u, COUNT(*) AS c, COUNT(DISTINCT d) AS dd FROM t GROUP BY u \
                 ORDER BY {order} DESC LIMIT 7"
            );
            assert!(heavy(&t, &sql).0.is_some());
            assert_eq!(last_acc(), Some(AccKind::Distinct));
            let want: HashMap<i64, u64> = by_u
                .iter()
                .map(|(k, (c, s))| (*k, if order == "c" { *c } else { s.len() as u64 }))
                .collect();
            for workers in [1, 4] {
                let got = t.run(&sql, workers);
                assert_topk_offset(&got, &want, 0, 7, order, |r| r["u"].as_i64().unwrap());
                for r in &got {
                    let (c, set) = &by_u[&r["u"].as_i64().unwrap()];
                    assert_eq!(r["c"].as_u64(), Some(*c));
                    assert_eq!(r["dd"].as_u64(), Some(set.len() as u64));
                }
            }
        }

        let sql = "SELECT u, MIN(x) AS mn, COUNT(*) AS c FROM t GROUP BY u ORDER BY c DESC LIMIT 5";
        assert!(heavy(&t, sql).0.is_some());
        assert_eq!(last_acc(), Some(AccKind::General));
    }

    /// `COUNT(DISTINCT)` in the flat-set accumulator under filters on non-key columns: the
    /// predicates run on the key's candidate rows only (`Selection::Rows`), and the fast
    /// path's own rows match brute force.
    #[test]
    fn flat_set_distinct_under_row_filters_matches_brute_force() {
        use super::AccKind;
        let (t, rows) = table();
        let keep = |r: &Row| r.x.is_some_and(|x| x > 100) && r.m != 2;
        let mut by_u: HashMap<i64, (u64, HashSet<i64>)> = HashMap::new();
        let mut by_p: HashMap<String, (u64, HashSet<i64>)> = HashMap::new();
        for r in rows.iter().filter(|r| keep(r)) {
            let e = by_u.entry(r.u).or_default();
            e.0 += 1;
            e.1.extend(r.d);
            if !r.p.is_empty() {
                let e = by_p.entry(r.p.clone()).or_default();
                e.0 += 1;
                e.1.extend(r.d);
            }
        }
        let check = |got: &[Vec<KeyValue>], want: &dyn Fn(&KeyValue) -> (u64, usize)| {
            for r in got {
                let (c, n) = want(&r[0]);
                assert_eq!(r[1], KeyValue::I64(c as i64), "{r:?}");
                assert_eq!(r[2], KeyValue::I64(n as i64), "{r:?}");
            }
        };
        for order in ["c", "dd"] {
            let sql = format!(
                "SELECT u, COUNT(*) AS c, COUNT(DISTINCT d) AS dd FROM t \
                 WHERE x > 100 AND m <> 2 GROUP BY u ORDER BY {order} DESC LIMIT 8"
            );
            let got = heavy(&t, &sql).0.expect("fast path");
            assert_eq!(last_acc(), Some(AccKind::Distinct));
            assert_eq!(got.len(), 8);
            check(&got, &|k| {
                let KeyValue::I64(u) = k else { panic!("{k:?}") };
                let (c, s) = &by_u[u];
                (*c, s.len())
            });
            let want: HashMap<i64, u64> = by_u
                .iter()
                .map(|(k, (c, s))| (*k, if order == "c" { *c } else { s.len() as u64 }))
                .collect();
            for workers in [1, 4] {
                assert_topk_offset(&t.run(&sql, workers), &want, 0, 8, order, |r| {
                    r["u"].as_i64().unwrap()
                });
            }

            let sql = format!(
                "SELECT p, COUNT(*) AS c, COUNT(DISTINCT d) AS dd FROM t \
                 WHERE p <> '' AND x > 100 AND m <> 2 GROUP BY p ORDER BY {order} DESC LIMIT 6"
            );
            let got = heavy(&t, &sql).0.expect("fast path");
            assert_eq!(last_acc(), Some(AccKind::Distinct));
            check(&got, &|k| {
                let KeyValue::Utf8(p) = k else {
                    panic!("{k:?}")
                };
                let (c, s) = &by_p[p];
                (*c, s.len())
            });
            let want: HashMap<String, u64> = by_p
                .iter()
                .map(|(k, (c, s))| (k.clone(), if order == "c" { *c } else { s.len() as u64 }))
                .collect();
            assert_topk_offset(&t.run(&sql, 4), &want, 0, 6, order, |r| {
                r["p"].as_str().unwrap().to_string()
            });
        }
    }

    /// A nullable key lane takes the per-row path; NULL keys group apart from values.
    #[test]
    fn nullable_key_lane_matches_brute_force() {
        let (t, rows) = table();
        let mut want: HashMap<(i64, Option<i64>), u64> = HashMap::new();
        for r in &rows {
            *want.entry((r.u, r.x.map(i64::from))).or_default() += 1;
        }
        let sql = "SELECT u, x, COUNT(*) AS c FROM t GROUP BY u, x ORDER BY c DESC LIMIT 10";
        assert!(heavy(&t, sql).0.is_some());
        for workers in [1, 4] {
            assert_topk_offset(&t.run(sql, workers), &want, 0, 10, "c", |r| {
                (r["u"].as_i64().unwrap(), r["x"].as_i64())
            });
        }
    }

    /// A positive `LIKE` conjunct sends the query to the general path; `NOT LIKE` does not.
    #[test]
    fn positive_like_declines() {
        let (t, rows) = table();
        let sql = "SELECT u, p, COUNT(*) AS c FROM t WHERE p LIKE '%q1%' GROUP BY u, p \
                   ORDER BY c DESC LIMIT 10";
        assert!(heavy(&t, sql).0.is_none());
        let mut want: HashMap<(i64, String), u64> = HashMap::new();
        for r in rows.iter().filter(|r| r.p.contains("q1")) {
            *want.entry((r.u, r.p.clone())).or_default() += 1;
        }
        assert_topk_offset(&t.run(sql, 4), &want, 0, 10, "c", |r| up(r, "u"));

        let sql = "SELECT u, p, COUNT(*) AS c FROM t WHERE p NOT LIKE '%q1%' GROUP BY u, p \
                   ORDER BY c DESC LIMIT 10";
        assert!(heavy(&t, sql).0.is_some());
        let mut want: HashMap<(i64, String), u64> = HashMap::new();
        for r in rows.iter().filter(|r| !r.p.contains("q1")) {
            *want.entry((r.u, r.p.clone())).or_default() += 1;
        }
        assert_topk_offset(&t.run(sql, 4), &want, 0, 10, "c", |r| up(r, "u"));
    }

    #[test]
    fn code_set_matches_naive_membership() {
        let mut rng = Rng(23);
        for len in [1usize, 63, 64, 255, 256, 257, 10_000, 100_003] {
            let codes: Vec<u32> = (0..rng.below(300))
                .map(|_| rng.below(len as u64 + 5) as u32)
                .collect();
            let set = super::CodeSet::new(len, &codes);
            let want: HashSet<u32> = codes
                .iter()
                .copied()
                .filter(|&c| (c as usize) < len)
                .collect();
            for c in 0..len as u32 + 600 {
                assert_eq!(set.contains(c), want.contains(&c), "len {len} code {c}");
            }
            assert!(!set.contains(u32::MAX));
        }
    }

    /// Users in row order with a mostly empty phrase `p` and a label `e` that is non-empty
    /// only in the first granule: an `e` lane is filled from the bitmask in every later
    /// granule, and a `p` key under `p <> ''` reads codes only at non-empty rows.
    #[test]
    fn non_empty_bitmask_lanes_and_keys_match_brute_force() {
        let mut rng = Rng(29);
        let (mut us, mut ps, mut es) = (Vec::new(), Vec::new(), Vec::new());
        let mut push = |rng: &mut Rng, u: i64| {
            let i = us.len();
            us.push(u);
            ps.push(if rng.below(5) == 0 {
                format!("q{}", rng.below(5_000))
            } else {
                String::new()
            });
            es.push(if i < crate::format_v2::GRANULE_ROWS {
                format!("e{}", rng.below(3))
            } else {
                String::new()
            });
        };
        for i in 0..30i64 {
            for _ in 0..3_000 - 50 * i {
                push(&mut rng, 1_000 + i);
            }
        }
        for l in 0..20_000i64 {
            for _ in 0..1 + rng.below(3) {
                push(&mut rng, 10_000 + l);
            }
        }
        let t = TestTable::new(
            &["u", "p", "e"],
            vec![vec![
                Col::I64(us.clone()),
                Col::Str(ps.clone()),
                Col::Str(es.clone()),
            ]],
        );
        let part = &t.desc.parts[0];
        assert!(part.non_empty_index(1).unwrap().is_some());
        assert!(part.non_empty_index(2).unwrap().is_some());

        let mut by_ue: HashMap<(i64, String), u64> = HashMap::new();
        let mut by_p: HashMap<String, u64> = HashMap::new();
        for i in 0..us.len() {
            *by_ue.entry((us[i], es[i].clone())).or_default() += 1;
            if !ps[i].is_empty() {
                *by_p.entry(ps[i].clone()).or_default() += 1;
            }
        }
        let sql = "SELECT u, e, COUNT(*) AS c FROM t GROUP BY u, e ORDER BY c DESC LIMIT 10";
        let skipped = EMPTY_LANE_GRANULES.load(super::AtomOrd::Relaxed);
        assert!(heavy(&t, sql).0.is_some());
        assert!(EMPTY_LANE_GRANULES.load(super::AtomOrd::Relaxed) > skipped);
        for workers in [1, 4] {
            assert_topk_offset(&t.run(sql, workers), &by_ue, 0, 10, "c", |r| {
                (
                    r["u"].as_i64().unwrap(),
                    r["e"].as_str().unwrap().to_string(),
                )
            });
        }
        let sql =
            "SELECT p, COUNT(*) AS c FROM t WHERE p <> '' GROUP BY p ORDER BY c DESC LIMIT 10";
        let nemp = part.non_empty_index(1).unwrap().unwrap();
        let calls = nemp.collect_calls();
        assert!(heavy(&t, sql).0.is_some());
        assert!(nemp.collect_calls() > calls);
        for workers in [1, 4] {
            assert_topk_offset(&t.run(sql, workers), &by_p, 0, 10, "c", |r| {
                r["p"].as_str().unwrap().to_string()
            });
        }
    }

    /// A flat key distribution leaves too many candidates: the fast path declines and the
    /// general path answers.
    #[test]
    fn unselective_key_falls_back() {
        let n_users = 70_000i64;
        let mut us = Vec::new();
        let mut ps = Vec::new();
        for r in 0..4 {
            for u in 0..n_users {
                us.push(u * 7 + 3);
                ps.push(if r == 0 {
                    format!("p{}", u % 50)
                } else {
                    String::new()
                });
            }
        }
        let t = TestTable::new(
            &["u", "p"],
            vec![vec![Col::I64(us.clone()), Col::Str(ps.clone())]],
        );
        assert_eq!(t.encoding(0, 0), ColEncoding::IntDictU32);
        let sql = "SELECT u, p, COUNT(*) AS c FROM t GROUP BY u, p ORDER BY c DESC LIMIT 10";
        assert!(heavy(&t, sql).0.is_none());
        let mut want: HashMap<(i64, String), u64> = HashMap::new();
        for (u, p) in us.into_iter().zip(ps) {
            *want.entry((u, p)).or_default() += 1;
        }
        assert_topk_offset(&t.run(sql, 4), &want, 0, 10, "c", |r| up(r, "u"));
    }

    fn plan_of(t: &TestTable, sql: &str) -> super::Plan<'static> {
        let q = t.group_by(sql);
        let aggs: &'static [crate::exec_v2::plan::AggItem] = Box::leak(q.aggs.into_boxed_slice());
        let types: &'static [crate::format_v2::ColType] =
            Box::leak(t.col_types().into_boxed_slice());
        super::build_plan(
            &t.desc,
            q.filter.as_ref(),
            0,
            &q.group_keys,
            aggs,
            types,
            &q.outputs,
            q.having,
            &q.order_by,
        )
        .unwrap()
        .expect("plan")
    }

    /// The key column is read once per granule: its codes fill its lane, and it is left
    /// out of the per-granule reads unless an aggregate needs its values.
    #[test]
    fn key_column_is_not_decoded_twice() {
        let (t, _) = table();
        let plan = plan_of(
            &t,
            "SELECT u, p, COUNT(*) AS c FROM t GROUP BY u, p ORDER BY c DESC LIMIT 10",
        );
        assert!(plan.key_lane.is_some());
        assert!(plan.scan_reads.iter().all(|&(c, _)| c != plan.key_col));
        // `SUM(u)` needs the values of key `u`.
        let plan = plan_of(
            &t,
            "SELECT u, m, COUNT(*) AS c, SUM(u) AS su FROM t GROUP BY u, m \
             ORDER BY c DESC LIMIT 10",
        );
        assert_eq!(plan.key_col, 0);
        assert!(plan.key_lane.is_none());
        assert!(plan.scan_reads.iter().any(|&(c, _)| c == 0));
    }

    /// Parallel candidate listing equals the sequential definition for any worker count.
    #[test]
    fn parallel_candidates_match_sequential() {
        let (t, _) = table();
        for sql in [
            "SELECT u, p, COUNT(*) AS c FROM t GROUP BY u, p ORDER BY c DESC LIMIT 10",
            "SELECT p, m, COUNT(*) AS c FROM t WHERE p <> '' GROUP BY p, m \
             ORDER BY c DESC LIMIT 10",
        ] {
            let plan = plan_of(&t, sql);
            let counts = plan.key_dict.all_counts().unwrap();
            let seed: Vec<u32> = (0..counts.len() as u32).step_by(7).take(40).collect();
            for bound in [0u64, 1, 3, 50, 700, 5_000] {
                let want: Vec<u32> = counts
                    .iter()
                    .enumerate()
                    .map(|(c, &n)| (c as u32, n))
                    .filter(|&(c, n)| {
                        u64::from(n) > bound && Some(c) != plan.skip_code && !seed.contains(&c)
                    })
                    .map(|(c, _)| c)
                    .collect();
                for workers in [1, 4] {
                    let got =
                        super::candidates_above(&t.desc, &plan, &seed, bound, workers).unwrap();
                    if want.len() > super::MAX_CANDIDATES {
                        assert!(got.is_none());
                    } else {
                        assert_eq!(got.as_ref(), Some(&want), "bound {bound} workers {workers}");
                    }
                }
            }
        }
    }

    /// NULL-free keys fitting 64 bits are packed into one `u64` (and unpacked exactly,
    /// negative values included); sums read straight from NULL-free slices (and through
    /// the general getter for a nullable column) match brute force.
    #[test]
    fn packed_keys_and_direct_sums_match_brute_force() {
        use super::AccKind;
        let (t, rows) = table();
        #[derive(Default)]
        struct Agg {
            c: u64,
            su: i128,
            sm: i64,
            sx: i64,
            nx: u64,
        }
        let mut groups: HashMap<(i64, i64), Agg> = HashMap::new();
        for r in rows.iter().filter(|r| !r.p.is_empty()) {
            let a = groups.entry((r.u, r.m as i64 - 2)).or_default();
            a.c += 1;
            a.su += r.u as i128;
            a.sm += r.m as i64 - 2;
            if let Some(x) = r.x {
                a.sx += x as i64;
                a.nx += 1;
            }
        }
        let counts: HashMap<(i64, i64), u64> = groups.iter().map(|(k, a)| (*k, a.c)).collect();
        // `m - 2` is not a plain column: use `m` and shift the expectation instead.
        let sql = "SELECT u, m, COUNT(*) AS c, SUM(u) AS su, SUM(m) AS sm, SUM(x) AS sx \
                   FROM t WHERE p <> '' GROUP BY u, m ORDER BY c DESC LIMIT 12 OFFSET 3";
        // `SUM(u)` makes `u` a 64-bit value lane: 80 bits with `m`, not packed.
        let packed_sql = sql.replace(" SUM(u) AS su,", "");
        for (sql, packed) in [(sql.to_string(), false), (packed_sql, true)] {
            assert!(heavy(&t, &sql).0.is_some());
            assert_eq!(last_acc(), Some(AccKind::Num));
            assert_eq!(LAST_PACKED.with(Cell::get), packed, "{sql}");
            for workers in [1, 4] {
                let got = t.run(&sql, workers);
                let key = |r: &Value| (r["u"].as_i64().unwrap(), r["m"].as_i64().unwrap() - 2);
                assert_topk_offset(&got, &counts, 3, 12, "c", key);
                for r in &got {
                    let a = &groups[&key(r)];
                    if !packed {
                        assert_eq!(r["su"].as_i64().unwrap() as i128, a.su);
                    }
                    assert_eq!(r["sm"].as_i64(), Some(a.sm + 2 * a.c as i64));
                    assert_eq!(r["sx"].as_i64(), (a.nx > 0).then_some(a.sx));
                }
            }
        }

        // Packed string-code + minute + negative `I16` keys round-trip.
        let mut want: HashMap<(String, i64, i64), u64> = HashMap::new();
        for r in rows.iter().filter(|r| !r.p.is_empty()) {
            *want
                .entry((r.p.clone(), minute(r.ts), r.m as i64))
                .or_default() += 1;
        }
        let sql = "SELECT p, EXTRACT(MINUTE FROM ts) AS mi, m, COUNT(*) AS c FROM t \
                   WHERE p <> '' GROUP BY p, mi, m ORDER BY c DESC LIMIT 10";
        assert!(heavy(&t, sql).0.is_some());
        assert!(LAST_PACKED.with(Cell::get));
        for workers in [1, 4] {
            assert_topk_offset(&t.run(sql, workers), &want, 0, 10, "c", |r| {
                (
                    r["p"].as_str().unwrap().to_string(),
                    r["mi"].as_i64().unwrap(),
                    r["m"].as_i64().unwrap(),
                )
            });
        }

        // A nullable lane keeps the general key.
        let sql = "SELECT u, x, COUNT(*) AS c FROM t GROUP BY u, x ORDER BY c DESC LIMIT 10";
        assert!(heavy(&t, sql).0.is_some());
        assert!(!LAST_PACKED.with(Cell::get));
    }

    #[test]
    fn packing_round_trips_signed_lanes() {
        let p = super::Packing(vec![
            (0, 16, true),
            (16, 6, false),
            (22, 32, true),
            (54, 0, false),
        ]);
        for (a, b, c) in [
            (-1i64, 0u64, i32::MIN as i64),
            (i16::MIN as i64, 59, -7),
            (i16::MAX as i64, 1, i32::MAX as i64),
        ] {
            let k = super::GroupKey {
                vals: [a as u64, b, c as u64, 0],
                nulls: 0,
            };
            assert!(p.unpack(p.pack(&k)) == k);
        }
    }

    /// Key `u` (integer dictionary): 20 heavy users whose rows mostly fail `x = 1`, 40
    /// medium users whose pass rates fall as their totals rise, 200 light users that pass
    /// fully, and a tail; shuffled. `s` is constant (`7`) in the first 6 granules, so
    /// their `SUM(s)` comes from zone maps.
    fn wide_table() -> (TestTable, Vec<(i64, i32, i64)>) {
        let mut rng = Rng(23);
        let mut keys: Vec<(i64, i32)> = Vec::new();
        for h in 0..20i64 {
            for r in 0..3_000 {
                keys.push((h, i32::from(r < 5)));
            }
        }
        for j in 0..40i64 {
            for r in 0..200 + j {
                keys.push((100 + j, i32::from(r < 100 + (40 - j) * 2)));
            }
        }
        for l in 0..200i64 {
            for _ in 0..90 {
                keys.push((1_000 + l, 3));
            }
        }
        for t in 0..3_000i64 {
            for _ in 0..1 + rng.below(3) {
                keys.push((10_000 + t, rng.below(4) as i32));
            }
        }
        for i in (1..keys.len()).rev() {
            keys.swap(i, rng.below(i as u64 + 1) as usize);
        }
        let rows: Vec<(i64, i32, i64)> = keys
            .iter()
            .enumerate()
            .map(|(i, &(u, x))| {
                let s = if i < 6 * 8192 { 7 } else { (i % 11) as i64 - 5 };
                (u, x, s)
            })
            .collect();
        let t = TestTable::new(
            &["u", "x", "s"],
            vec![vec![
                Col::I64(rows.iter().map(|r| r.0 * 1_000_003).collect()),
                Col::I32(rows.iter().map(|r| r.1).collect()),
                Col::I64(rows.iter().map(|r| r.2).collect()),
            ]],
        );
        assert!(t.encoding(0, 0).int_dict_width().is_some());
        (t, rows)
    }

    #[test]
    fn wide_seed_one_pass_and_fallback_match_brute_force() {
        let (t, rows) = wide_table();
        let brute = |keep: &dyn Fn(i32) -> bool| {
            let mut m: HashMap<i64, u64> = HashMap::new();
            for r in rows.iter().filter(|r| keep(r.1)) {
                *m.entry(r.0 * 1_000_003).or_default() += 1;
            }
            m
        };
        // `x = 1`: the medium users win; the narrow seed (heavy users + the 12 largest
        // medium ones) would leave the other medium users to step 3, the wide seed (every
        // code above 3,000 / 24 rows) holds them all: one pass.
        let want = brute(&|x| x == 1);
        for (limit, offset) in [(10usize, 0usize), (5, 7)] {
            let sql = format!(
                "SELECT u, COUNT(*) AS c FROM t WHERE x = 1 GROUP BY u \
                 ORDER BY c DESC LIMIT {limit} OFFSET {offset}"
            );
            let wide = WIDE_SEEDS.with(Cell::get);
            let (got, step3) = heavy(&t, &sql);
            assert!(got.is_some(), "{sql}");
            assert_eq!(step3, 0, "one pass expected: {sql}");
            assert!(WIDE_SEEDS.with(Cell::get) > wide);
            for workers in [1, 4] {
                assert_topk_offset(&t.run(&sql, workers), &want, offset, limit, "c", |r| {
                    r["u"].as_i64().unwrap()
                });
            }
        }
        // `x = 3`: only the light users (90 rows, below the 125-row estimate) pass, so the
        // wide seed's bound is low and step 3 still evaluates them: exact either way.
        let want = brute(&|x| x == 3);
        let sql = "SELECT u, COUNT(*) AS c FROM t WHERE x = 3 GROUP BY u ORDER BY c DESC LIMIT 12";
        let (got, step3) = heavy(&t, sql);
        assert!(got.is_some());
        assert_eq!(step3, 1, "fallback to step 3 expected");
        for workers in [1, 4] {
            assert_topk_offset(&t.run(sql, workers), &want, 0, 12, "c", |r| {
                r["u"].as_i64().unwrap()
            });
        }
    }

    #[test]
    fn constant_granule_sums_match_brute_force() {
        let (t, rows) = wide_table();
        #[derive(Default)]
        struct Agg {
            c: u64,
            sum: i64,
        }
        for add in [0i64, 3] {
            let mut groups: HashMap<i64, Agg> = HashMap::new();
            for r in rows.iter().filter(|r| r.1 >= 1) {
                let a = groups.entry(r.0 * 1_000_003).or_default();
                a.c += 1;
                a.sum += r.2 + add;
            }
            let counts: HashMap<i64, u64> = groups.iter().map(|(k, a)| (*k, a.c)).collect();
            let arg = if add == 0 {
                "s".to_string()
            } else {
                format!("s + {add}")
            };
            let sql = format!(
                "SELECT u, COUNT(*) AS c, SUM({arg}) AS ss, AVG({arg}) AS sa FROM t \
                 WHERE x >= 1 GROUP BY u ORDER BY c DESC LIMIT 15"
            );
            let before = CONST_GRANULES.load(std::sync::atomic::Ordering::Relaxed);
            assert!(heavy(&t, &sql).0.is_some(), "{sql}");
            assert_eq!(LAST_ACC.with(Cell::get), Some(super::AccKind::Num));
            assert!(
                CONST_GRANULES.load(std::sync::atomic::Ordering::Relaxed) > before,
                "{sql}"
            );
            for workers in [1, 4] {
                let got = t.run(&sql, workers);
                assert_topk_offset(&got, &counts, 0, 15, "c", |r| r["u"].as_i64().unwrap());
                for r in &got {
                    let a = &groups[&r["u"].as_i64().unwrap()];
                    assert_eq!(r["ss"].as_i64(), Some(a.sum), "{sql}");
                    let avg = r["sa"].as_f64().unwrap();
                    assert!((avg - a.sum as f64 / a.c as f64).abs() < 1e-9, "{sql}");
                }
            }
        }
    }
}
