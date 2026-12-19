//! Per-granule zone maps (`.mm`) and sparse primary-key index (`primary.idx`)
//! for O(log G) granule pruning in Format v2.

use std::cmp::Ordering;

use crate::format_v2::{
    ColType, BLOOM_BYTES_PER_GRANULE, FIXED_ZM_ENTRY_BYTES, STRING_ZM_ENTRY_BYTES,
    STRING_ZM_PREFIX_LEN,
};

/// Two 16-bit hash positions (`0..65536`) for a 3-byte trigram from a single 32-bit multiply.
#[inline]
pub(crate) fn trigram_bloom_bits(b0: u8, b1: u8, b2: u8) -> (usize, usize) {
    let w = (b0 as u32) | ((b1 as u32) << 8) | ((b2 as u32) << 16);
    let h = w.wrapping_mul(0x9E37_79B1);
    let h1 = (h >> 16) as usize;
    let h2 = ((h ^ (h >> 11)) & 0xFFFF) as usize;
    (h1, h2)
}

/// Insert all 3-byte trigrams of `s` into a 65,536-bit (8 KiB) per-granule Bloom filter.
#[inline]
pub(crate) fn trigram_bloom_insert(bf: &mut [u8; BLOOM_BYTES_PER_GRANULE], s: &[u8]) {
    if s.len() < 3 {
        return;
    }
    let mut w = ((s[0] as u32) << 8) | ((s[1] as u32) << 16);
    for &b in &s[2..] {
        w = (w >> 8) | ((b as u32) << 16);
        let h = w.wrapping_mul(0x9E37_79B1);
        let h1 = (h >> 16) as usize;
        let h2 = ((h ^ (h >> 11)) & 0xFFFF) as usize;
        bf[h1 >> 3] |= 1u8 << (h1 & 7);
        bf[h2 >> 3] |= 1u8 << (h2 & 7);
    }
}

/// Returns `true` if `needle` (length >= 3) may appear in the granule represented by `bf`.
/// Zero false negatives: if `false`, NO row in the granule can contain `needle`.
#[inline]
pub(crate) fn trigram_bloom_may_contain(bf: &[u8], needle: &[u8]) -> bool {
    if needle.len() < 3 || bf.len() < BLOOM_BYTES_PER_GRANULE {
        return true;
    }
    for w in needle.windows(3) {
        let (h1, h2) = trigram_bloom_bits(w[0], w[1], w[2]);
        if (bf[h1 >> 3] & (1u8 << (h1 & 7))) == 0 || (bf[h2 >> 3] & (1u8 << (h2 & 7))) == 0 {
            return false;
        }
    }
    true
}

/// PostgreSQL `float8` total order:
/// `-Infinity < finite (-0.0 == +0.0) < +Infinity < NaN (all NaNs equal)`.
#[inline]
pub(crate) fn pg_f64_cmp(a: f64, b: f64) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        // `partial_cmp` treats -0.0 == +0.0 and -Inf < finite < +Inf.
        (false, false) => a.partial_cmp(&b).unwrap_or(Ordering::Equal),
    }
}

#[inline]
pub(crate) fn pg_f64_min(a: f64, b: f64) -> f64 {
    if pg_f64_cmp(a, b) == Ordering::Greater {
        b
    } else {
        a
    }
}

#[inline]
pub(crate) fn pg_f64_max(a: f64, b: f64) -> f64 {
    if pg_f64_cmp(a, b) == Ordering::Less {
        b
    } else {
        a
    }
}

/// Canonical bit pattern for `f64` hashing/deduplication:
/// collapses `-0.0` to `+0.0` and all `NaN` payloads/signs to `f64::NAN`.
#[inline]
pub(crate) fn canonical_f64_bits(v: f64) -> u64 {
    if v == 0.0 {
        0.0f64.to_bits()
    } else if v.is_nan() {
        f64::NAN.to_bits()
    } else {
        v.to_bits()
    }
}

/// Scalar value representation used in zone maps, primary-key indexes, and predicate pruning.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum KeyValue {
    Null,
    Bool(bool),
    I16(i16),
    I32(i32),
    I64(i64),
    F64(f64),
    Date32(i32),
    TsMicro(i64),
    Utf8(String),
}

impl KeyValue {
    /// SQL ASC NULLS LAST comparison (matches `pg_lamina` sort order).
    pub(crate) fn cmp_asc_nulls_last(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Null, Self::Null) => Ordering::Equal,
            (Self::Null, _) => Ordering::Greater,
            (_, Self::Null) => Ordering::Less,
            (Self::Bool(a), Self::Bool(b)) => a.cmp(b),
            (Self::I16(a), Self::I16(b)) => a.cmp(b),
            (Self::I32(a), Self::I32(b)) => a.cmp(b),
            (Self::I64(a), Self::I64(b)) => a.cmp(b),
            (Self::F64(a), Self::F64(b)) => pg_f64_cmp(*a, *b),
            (Self::Date32(a), Self::Date32(b)) => a.cmp(b),
            (Self::TsMicro(a), Self::TsMicro(b)) => a.cmp(b),
            (Self::Utf8(a), Self::Utf8(b)) => a.as_bytes().cmp(b.as_bytes()),
            _ => Ordering::Equal,
        }
    }

    pub(crate) fn to_raw_i64(&self) -> Option<i64> {
        match self {
            Self::Bool(v) => Some(if *v { 1 } else { 0 }),
            Self::I16(v) => Some(*v as i64),
            Self::I32(v) => Some(*v as i64),
            Self::I64(v) => Some(*v),
            Self::Date32(v) => Some(*v as i64),
            Self::TsMicro(v) => Some(*v),
            _ => None,
        }
    }
}

/// Per-granule zone map for fixed-width columns (36 bytes/granule).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FixedZoneMap {
    pub(crate) null_count: u32,
    /// Raw little-endian 8-byte representation (i64 for ints/date/ts/bool, f64::to_bits for f64).
    pub(crate) min_raw: [u8; 8],
    pub(crate) max_raw: [u8; 8],
    /// Raw little-endian 16-byte sum (`i128` for integer/date/ts/bool, `f64` in low 8 bytes for f64).
    pub(crate) sum_raw: [u8; 16],
}

impl FixedZoneMap {
    pub(crate) fn write_to(&self, buf: &mut Vec<u8>) {
        buf.extend_from_slice(&self.null_count.to_le_bytes());
        buf.extend_from_slice(&self.min_raw);
        buf.extend_from_slice(&self.max_raw);
        buf.extend_from_slice(&self.sum_raw);
    }

    pub(crate) fn read_from(slice: &[u8]) -> Self {
        Self {
            null_count: u32::from_le_bytes(slice[0..4].try_into().unwrap()),
            min_raw: slice[4..12].try_into().unwrap(),
            max_raw: slice[12..20].try_into().unwrap(),
            sum_raw: slice[20..36].try_into().unwrap(),
        }
    }

    pub(crate) fn min_i64(&self) -> i64 {
        i64::from_le_bytes(self.min_raw)
    }

    pub(crate) fn max_i64(&self) -> i64 {
        i64::from_le_bytes(self.max_raw)
    }

    pub(crate) fn min_f64(&self) -> f64 {
        f64::from_le_bytes(self.min_raw)
    }

    pub(crate) fn max_f64(&self) -> f64 {
        f64::from_le_bytes(self.max_raw)
    }

    pub(crate) fn sum_i128(&self) -> i128 {
        i128::from_le_bytes(self.sum_raw)
    }

    pub(crate) fn sum_f64(&self) -> f64 {
        f64::from_le_bytes(self.sum_raw[0..8].try_into().unwrap())
    }
}

/// Bytes of one [`LenZoneMap`] entry.
pub(crate) const LEN_ZM_ENTRY_BYTES: usize = 24;

/// Per-granule length summary of a string column with a `.lbin` length subcolumn
/// (`col_<n>.lmm`, 24 bytes/granule): answers `SUM` / `AVG` of `length` / `octet_length`
/// and `col <> ''` counts for whole granules without reading any per-row data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct LenZoneMap {
    /// Sum of `octet_length` over non-NULL rows.
    pub(crate) sum_byte_len: u64,
    /// Sum of `length` (UTF-8 characters) over non-NULL rows.
    pub(crate) sum_char_len: u64,
    /// Non-NULL rows with a non-empty value.
    pub(crate) non_empty_count: u32,
    pub(crate) null_count: u32,
}

impl LenZoneMap {
    pub(crate) fn write_to(&self, buf: &mut Vec<u8>) {
        buf.extend_from_slice(&self.sum_byte_len.to_le_bytes());
        buf.extend_from_slice(&self.sum_char_len.to_le_bytes());
        buf.extend_from_slice(&self.non_empty_count.to_le_bytes());
        buf.extend_from_slice(&self.null_count.to_le_bytes());
    }

    pub(crate) fn read_from(b: &[u8; LEN_ZM_ENTRY_BYTES]) -> Self {
        Self {
            sum_byte_len: u64::from_le_bytes(b[0..8].try_into().unwrap()),
            sum_char_len: u64::from_le_bytes(b[8..16].try_into().unwrap()),
            non_empty_count: u32::from_le_bytes(b[16..20].try_into().unwrap()),
            null_count: u32::from_le_bytes(b[20..24].try_into().unwrap()),
        }
    }

    /// Decode a whole `.lmm` file, checking it holds exactly `granules` entries whose
    /// counts fit a granule.
    pub(crate) fn decode_all(bytes: &[u8], granules: usize) -> Result<Vec<Self>, String> {
        let (entries, rest) = bytes.as_chunks::<LEN_ZM_ENTRY_BYTES>();
        if !rest.is_empty() || entries.len() != granules {
            return Err("corrupt .lmm file length".into());
        }
        let out: Vec<Self> = entries.iter().map(Self::read_from).collect();
        let max = crate::format_v2::GRANULE_ROWS as u64;
        if out.iter().any(|z| {
            z.non_empty_count as u64 + z.null_count as u64 > max || z.sum_char_len > z.sum_byte_len
        }) {
            return Err("corrupt .lmm entry".into());
        }
        Ok(out)
    }
}

/// Per-granule sound prefix zone map for UTF-8 string columns (40 bytes/granule).
/// `min_prefix` is a truncated lower bound; `max_prefix` is incremented if truncated
/// (or flagged `max_unbounded` when `max_len == u16::MAX` and all 16 bytes are 0xFF).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StringZoneMap {
    pub(crate) null_count: u32,
    pub(crate) min_prefix_len: u16,
    pub(crate) max_prefix_len: u16, // u16::MAX signals unbounded upper bound
    pub(crate) min_prefix: [u8; STRING_ZM_PREFIX_LEN],
    pub(crate) max_prefix: [u8; STRING_ZM_PREFIX_LEN],
}

const STRING_ZM_HAS_EMPTY_BIT: u16 = 0x8000;
const STRING_ZM_LEN_MASK: u16 = 0x7FFF;

impl StringZoneMap {
    /// Construct a `StringZoneMap` storing `min_non_empty` (minimum non-empty string)
    /// and a `has_empty` flag in bit 15 of `min_prefix_len` (zero extra bytes!).
    pub(crate) fn from_min_max_with_empty(
        null_count: u32,
        has_empty: bool,
        min_non_empty: Option<&[u8]>,
        max_s: Option<&[u8]>,
    ) -> Self {
        let mut min_prefix = [0u8; STRING_ZM_PREFIX_LEN];
        let mut max_prefix = [0u8; STRING_ZM_PREFIX_LEN];
        let raw_min_len = match min_non_empty {
            Some(b) => {
                let n = b.len().min(STRING_ZM_PREFIX_LEN);
                min_prefix[..n].copy_from_slice(&b[..n]);
                n as u16
            }
            None => 0,
        };
        let min_prefix_len = raw_min_len
            | if has_empty {
                STRING_ZM_HAS_EMPTY_BIT
            } else {
                0
            };
        let max_prefix_len = match max_s {
            Some(b) => {
                if b.len() <= STRING_ZM_PREFIX_LEN {
                    max_prefix[..b.len()].copy_from_slice(b);
                    b.len() as u16
                } else {
                    max_prefix.copy_from_slice(&b[..STRING_ZM_PREFIX_LEN]);
                    // Increment prefix to produce a sound upper bound.
                    let mut carried = false;
                    for byte in max_prefix.iter_mut().rev() {
                        if *byte < 0xFF {
                            *byte += 1;
                            carried = true;
                            break;
                        }
                        *byte = 0;
                    }
                    if carried {
                        STRING_ZM_PREFIX_LEN as u16
                    } else {
                        u16::MAX
                    }
                }
            }
            None => 0,
        };
        Self {
            null_count,
            min_prefix_len,
            max_prefix_len,
            min_prefix,
            max_prefix,
        }
    }

    pub(crate) fn has_empty(&self) -> bool {
        (self.min_prefix_len & STRING_ZM_HAS_EMPTY_BIT) != 0
    }

    pub(crate) fn min_bytes(&self) -> &[u8] {
        if self.has_empty() {
            &[]
        } else {
            let len = (self.min_prefix_len & STRING_ZM_LEN_MASK) as usize;
            &self.min_prefix[..len]
        }
    }

    /// Lower-bound prefix across all *non-empty* strings in this granule, or `None` if
    /// the granule contains no non-empty strings at all.
    pub(crate) fn min_non_empty_bytes(&self) -> Option<&[u8]> {
        let len = (self.min_prefix_len & STRING_ZM_LEN_MASK) as usize;
        if len == 0 {
            None
        } else {
            Some(&self.min_prefix[..len])
        }
    }

    pub(crate) fn max_bytes(&self) -> Option<&[u8]> {
        if self.max_prefix_len == u16::MAX {
            None
        } else {
            Some(&self.max_prefix[..self.max_prefix_len as usize])
        }
    }

    pub(crate) fn write_to(&self, buf: &mut Vec<u8>) {
        buf.extend_from_slice(&self.null_count.to_le_bytes());
        buf.extend_from_slice(&self.min_prefix_len.to_le_bytes());
        buf.extend_from_slice(&self.max_prefix_len.to_le_bytes());
        buf.extend_from_slice(&self.min_prefix);
        buf.extend_from_slice(&self.max_prefix);
    }

    pub(crate) fn read_from(slice: &[u8]) -> Self {
        Self {
            null_count: u32::from_le_bytes(slice[0..4].try_into().unwrap()),
            min_prefix_len: u16::from_le_bytes(slice[4..6].try_into().unwrap()),
            max_prefix_len: u16::from_le_bytes(slice[6..8].try_into().unwrap()),
            min_prefix: slice[8..8 + STRING_ZM_PREFIX_LEN].try_into().unwrap(),
            max_prefix: slice[8 + STRING_ZM_PREFIX_LEN..STRING_ZM_ENTRY_BYTES]
                .try_into()
                .unwrap(),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) enum ColumnZoneMaps {
    Fixed(Vec<FixedZoneMap>),
    Utf8(Vec<StringZoneMap>),
}

impl ColumnZoneMaps {
    pub(crate) fn decode(col_type: ColType, bytes: &[u8]) -> Result<Self, String> {
        if col_type.is_fixed_width() {
            if bytes.len() % FIXED_ZM_ENTRY_BYTES != 0 {
                return Err("corrupt fixed .mm file length".into());
            }
            let entries = bytes
                .chunks_exact(FIXED_ZM_ENTRY_BYTES)
                .map(FixedZoneMap::read_from)
                .collect();
            Ok(Self::Fixed(entries))
        } else {
            if bytes.len() % STRING_ZM_ENTRY_BYTES != 0 {
                return Err("corrupt string .mm file length".into());
            }
            let entries = bytes
                .chunks_exact(STRING_ZM_ENTRY_BYTES)
                .map(StringZoneMap::read_from)
                .collect();
            Ok(Self::Utf8(entries))
        }
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Fixed(v) => v.len(),
            Self::Utf8(v) => v.len(),
        }
    }

    /// Returns `true` if granule `g` may satisfy `col <op> lit` (conservative: never false-negative).
    pub(crate) fn may_match_eq(
        &self,
        col_type: ColType,
        g: usize,
        val: &KeyValue,
        granule_rows: usize,
    ) -> bool {
        match (self, val) {
            (Self::Fixed(v), _) => {
                let zm = v[g];
                if zm.null_count as usize == granule_rows {
                    return false;
                }
                if col_type == ColType::F64 {
                    let KeyValue::F64(x) = val else { return true };
                    pg_f64_cmp(*x, zm.min_f64()) != Ordering::Less
                        && pg_f64_cmp(*x, zm.max_f64()) != Ordering::Greater
                } else if let Some(x) = val.to_raw_i64() {
                    x >= zm.min_i64() && x <= zm.max_i64()
                } else {
                    true
                }
            }
            (Self::Utf8(v), KeyValue::Utf8(s)) => {
                let zm = v[g];
                if zm.null_count as usize == granule_rows {
                    return false;
                }
                let b = s.as_bytes();
                if b < zm.min_bytes() {
                    return false;
                }
                if let Some(max_b) = zm.max_bytes() {
                    if b > max_b {
                        return false;
                    }
                }
                true
            }
            _ => true,
        }
    }

    pub(crate) fn may_match_range(
        &self,
        col_type: ColType,
        g: usize,
        lo: Option<(&KeyValue, bool)>, // (bound, inclusive)
        hi: Option<(&KeyValue, bool)>,
        granule_rows: usize,
    ) -> bool {
        match self {
            Self::Fixed(v) => {
                let zm = v[g];
                if zm.null_count as usize == granule_rows {
                    return false;
                }
                if col_type == ColType::F64 {
                    if let Some((KeyValue::F64(l), inc)) = lo {
                        let ord = pg_f64_cmp(zm.max_f64(), *l);
                        if if inc {
                            ord == Ordering::Less
                        } else {
                            ord != Ordering::Greater
                        } {
                            return false;
                        }
                    }
                    if let Some((KeyValue::F64(h), inc)) = hi {
                        let ord = pg_f64_cmp(zm.min_f64(), *h);
                        if if inc {
                            ord == Ordering::Greater
                        } else {
                            ord != Ordering::Less
                        } {
                            return false;
                        }
                    }
                    true
                } else {
                    if let Some((l, inc)) = lo {
                        if let Some(lv) = l.to_raw_i64() {
                            if if inc {
                                zm.max_i64() < lv
                            } else {
                                zm.max_i64() <= lv
                            } {
                                return false;
                            }
                        }
                    }
                    if let Some((h, inc)) = hi {
                        if let Some(hv) = h.to_raw_i64() {
                            if if inc {
                                zm.min_i64() > hv
                            } else {
                                zm.min_i64() >= hv
                            } {
                                return false;
                            }
                        }
                    }
                    true
                }
            }
            Self::Utf8(v) => {
                let zm = v[g];
                if zm.null_count as usize == granule_rows {
                    return false;
                }
                if let Some((KeyValue::Utf8(l), inc)) = lo {
                    if let Some(max_b) = zm.max_bytes() {
                        if if inc {
                            max_b < l.as_bytes()
                        } else {
                            max_b <= l.as_bytes()
                        } {
                            return false;
                        }
                    }
                }
                if let Some((KeyValue::Utf8(h), _inc)) = hi {
                    // min_bytes is a truncated lower bound; only safe to prune when min_bytes > h.
                    if zm.min_bytes() > h.as_bytes() {
                        return false;
                    }
                }
                true
            }
        }
    }
}

/// Sparse primary-key index (`primary.idx`): stores the first row's sort-key tuple
/// for each granule `0..granule_count`.
#[derive(Debug, Clone)]
pub(crate) struct PrimaryKeyIndex {
    pub(crate) key_types: Vec<ColType>,
    /// `entries[granule][key_pos]`
    pub(crate) entries: Vec<Vec<KeyValue>>,
}

impl PrimaryKeyIndex {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(b"IDX1");
        buf.extend_from_slice(&(self.key_types.len() as u32).to_le_bytes());
        buf.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
        for kt in &self.key_types {
            buf.push(match kt {
                ColType::Bool => 1,
                ColType::I16 => 2,
                ColType::I32 => 3,
                ColType::I64 => 4,
                ColType::F64 => 5,
                ColType::Date32 => 6,
                ColType::TsMicro => 7,
                ColType::Utf8 => 8,
            });
        }
        for row in &self.entries {
            for val in row {
                match val {
                    KeyValue::Null => buf.push(0),
                    KeyValue::Bool(v) => {
                        buf.push(1);
                        buf.push(u8::from(*v));
                    }
                    KeyValue::I16(v) => {
                        buf.push(1);
                        buf.extend_from_slice(&v.to_le_bytes());
                    }
                    KeyValue::I32(v) | KeyValue::Date32(v) => {
                        buf.push(1);
                        buf.extend_from_slice(&v.to_le_bytes());
                    }
                    KeyValue::I64(v) | KeyValue::TsMicro(v) => {
                        buf.push(1);
                        buf.extend_from_slice(&v.to_le_bytes());
                    }
                    KeyValue::F64(v) => {
                        buf.push(1);
                        buf.extend_from_slice(&v.to_le_bytes());
                    }
                    KeyValue::Utf8(s) => {
                        buf.push(1);
                        buf.extend_from_slice(&(s.len() as u32).to_le_bytes());
                        buf.extend_from_slice(s.as_bytes());
                    }
                }
            }
        }
        buf
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() < 12 || &bytes[..4] != b"IDX1" {
            return Err("invalid primary.idx header".into());
        }
        let num_keys = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        let num_entries = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
        let mut pos = 12;
        if bytes.len() < pos + num_keys {
            return Err("truncated primary.idx key types".into());
        }
        let mut key_types = Vec::with_capacity(num_keys);
        for &tag in &bytes[pos..pos + num_keys] {
            key_types.push(match tag {
                1 => ColType::Bool,
                2 => ColType::I16,
                3 => ColType::I32,
                4 => ColType::I64,
                5 => ColType::F64,
                6 => ColType::Date32,
                7 => ColType::TsMicro,
                8 => ColType::Utf8,
                other => return Err(format!("unknown primary.idx key type tag {other}")),
            });
        }
        pos += num_keys;
        let mut entries = Vec::with_capacity(num_entries);
        for _ in 0..num_entries {
            let mut row = Vec::with_capacity(num_keys);
            for &kt in &key_types {
                if pos >= bytes.len() {
                    return Err("truncated primary.idx entry".into());
                }
                let present = bytes[pos];
                pos += 1;
                if present == 0 {
                    row.push(KeyValue::Null);
                    continue;
                }
                let val = match kt {
                    ColType::Bool => {
                        let v = bytes[pos] != 0;
                        pos += 1;
                        KeyValue::Bool(v)
                    }
                    ColType::I16 => {
                        let v = i16::from_le_bytes(bytes[pos..pos + 2].try_into().unwrap());
                        pos += 2;
                        KeyValue::I16(v)
                    }
                    ColType::I32 => {
                        let v = i32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap());
                        pos += 4;
                        KeyValue::I32(v)
                    }
                    ColType::Date32 => {
                        let v = i32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap());
                        pos += 4;
                        KeyValue::Date32(v)
                    }
                    ColType::I64 => {
                        let v = i64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
                        pos += 8;
                        KeyValue::I64(v)
                    }
                    ColType::TsMicro => {
                        let v = i64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
                        pos += 8;
                        KeyValue::TsMicro(v)
                    }
                    ColType::F64 => {
                        let v = f64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
                        pos += 8;
                        KeyValue::F64(v)
                    }
                    ColType::Utf8 => {
                        let len =
                            u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
                        pos += 4;
                        let s = std::str::from_utf8(&bytes[pos..pos + len])
                            .map_err(|e| format!("invalid utf8 in primary.idx: {e}"))?
                            .to_string();
                        pos += len;
                        KeyValue::Utf8(s)
                    }
                };
                row.push(val);
            }
            entries.push(row);
        }
        Ok(Self { key_types, entries })
    }

    /// Binary search for the range of granules `[lo, hi)` that could contain rows matching
    /// an equality prefix `prefix` (e.g. `[CounterID=62]` or `[CounterID=62, EventDate=2013-07-15]`).
    pub(crate) fn range_for_prefix(&self, prefix: &[KeyValue]) -> (usize, usize) {
        if self.entries.is_empty() || prefix.is_empty() || prefix.len() > self.key_types.len() {
            return (0, self.entries.len());
        }
        let cmp_prefix = |row: &[KeyValue]| -> Ordering {
            for (a, b) in row.iter().zip(prefix.iter()) {
                let ord = a.cmp_asc_nulls_last(b);
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            Ordering::Equal
        };
        // First granule whose start key >= prefix.
        // Because values equal to `prefix` could start in the *previous* granule (whose first
        // row was < prefix), we include `first.saturating_sub(1)`.
        let first = self
            .entries
            .partition_point(|row| cmp_prefix(row) == Ordering::Less);
        let lo = first.saturating_sub(1);
        // First granule whose start key > prefix: no rows >= this granule can match.
        let hi = self
            .entries
            .partition_point(|row| cmp_prefix(row) != Ordering::Greater);
        (lo, hi)
    }
}
