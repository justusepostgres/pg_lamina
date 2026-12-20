//! Thin wrapper re-exporting Verus-verified `lamina_core::index` primitives and adding
//! PostgreSQL `bpchar` (`char(N)`) trailing-space-insensitive comparison/pruning helpers.

use std::cmp::Ordering;

use lamina_core::format::ColType;
pub(crate) use lamina_core::index::*;

#[inline]
pub(crate) fn pg_f64_min(a: f64, b: f64) -> f64 {
    f64::from_bits(pg_f64_min_bits(a.to_bits(), b.to_bits()))
}

#[inline]
pub(crate) fn pg_f64_max(a: f64, b: f64) -> f64 {
    f64::from_bits(pg_f64_max_bits(a.to_bits(), b.to_bits()))
}

/// Canonical bit pattern for `f64` hashing/deduplication:
/// collapses `-0.0` to `+0.0` and all `NaN` payloads/signs to `f64::NAN`.
#[inline]
pub(crate) fn canonical_f64_bits(v: f64) -> u64 {
    canonical_pg_f64_bits(v)
}

/// Trim trailing ASCII spaces (`0x20`) for PostgreSQL `bpchar` (`char(N)`) comparison semantics.
#[inline]
pub(crate) fn trim_bpchar_bytes(mut b: &[u8]) -> &[u8] {
    while let Some((&last, rest)) = b.split_last() {
        if last == b' ' {
            b = rest;
        } else {
            break;
        }
    }
    b
}

pub(crate) trait KeyValueBpcharExt {
    fn cmp_asc_nulls_last_bpchar(&self, other: &Self, is_bpchar: bool) -> Ordering;
}

impl KeyValueBpcharExt for KeyValue {
    fn cmp_asc_nulls_last_bpchar(&self, other: &Self, is_bpchar: bool) -> Ordering {
        if !is_bpchar {
            match (self, other) {
                (Self::I16(a), Self::I32(b)) => (*a as i64).cmp(&(*b as i64)),
                (Self::I16(a), Self::I64(b)) => (*a as i64).cmp(b),
                (Self::I32(a), Self::I16(b)) => (*a as i64).cmp(&(*b as i64)),
                (Self::I32(a), Self::I64(b)) => (*a as i64).cmp(b),
                (Self::I64(a), Self::I16(b)) => a.cmp(&(*b as i64)),
                (Self::I64(a), Self::I32(b)) => a.cmp(&(*b as i64)),
                _ => self.cmp_asc_nulls_last_pg(other),
            }
        } else {
            match (self, other) {
                (Self::Utf8(a), Self::Utf8(b)) => {
                    trim_bpchar_bytes(a.as_bytes()).cmp(trim_bpchar_bytes(b.as_bytes()))
                }
                _ => self.cmp_asc_nulls_last_bpchar(other, false),
            }
        }
    }
}

pub(crate) trait ColumnZoneMapsBpcharExt {
    fn may_match_eq_typed(
        &self,
        col_type: ColType,
        is_bpchar: bool,
        g: usize,
        val: &KeyValue,
        granule_rows: usize,
    ) -> bool;

    fn may_match_range_typed(
        &self,
        col_type: ColType,
        is_bpchar: bool,
        g: usize,
        lo: Option<(&KeyValue, bool)>,
        hi: Option<(&KeyValue, bool)>,
        granule_rows: usize,
    ) -> bool;
}

impl ColumnZoneMapsBpcharExt for ColumnZoneMaps {
    fn may_match_eq_typed(
        &self,
        col_type: ColType,
        is_bpchar: bool,
        g: usize,
        val: &KeyValue,
        granule_rows: usize,
    ) -> bool {
        if !is_bpchar {
            return self.may_match_eq(col_type, g, val, granule_rows);
        }
        match (self, val) {
            (Self::Utf8(v), KeyValue::Utf8(s)) => {
                let zm = v[g];
                if zm.null_count as usize == granule_rows {
                    return false;
                }
                let b = trim_bpchar_bytes(s.as_bytes());
                let min_b = trim_bpchar_bytes(zm.min_bytes());
                if b < min_b {
                    return false;
                }
                if let Some(max_b) = zm.max_bytes() {
                    // Do NOT trim trailing spaces from `max_b` for bpchar: `writer.rs` already
                    // trimmed `max_s` before `from_min_max_with_empty`, and prefix increment of a
                    // `> 16`-byte value ending in `0x1F` produces a synthetic `0x20` at byte 15.
                    if b > max_b {
                        return false;
                    }
                }
                true
            }
            _ => self.may_match_eq(col_type, g, val, granule_rows),
        }
    }

    fn may_match_range_typed(
        &self,
        col_type: ColType,
        is_bpchar: bool,
        g: usize,
        lo: Option<(&KeyValue, bool)>,
        hi: Option<(&KeyValue, bool)>,
        granule_rows: usize,
    ) -> bool {
        if !is_bpchar {
            return self.may_match_range(col_type, g, lo, hi, granule_rows);
        }
        match self {
            Self::Utf8(v) => {
                let zm = v[g];
                if zm.null_count as usize == granule_rows {
                    return false;
                }
                if let Some((KeyValue::Utf8(l), inc)) = lo {
                    let lb = trim_bpchar_bytes(l.as_bytes());
                    if let Some(max_b) = zm.max_bytes() {
                        // Do NOT trim `max_b` for bpchar (preserves `0x1F -> 0x20` prefix carries).
                        if if inc { max_b < lb } else { max_b <= lb } {
                            return false;
                        }
                    }
                }
                if let Some((KeyValue::Utf8(h), _inc)) = hi {
                    let hb = trim_bpchar_bytes(h.as_bytes());
                    let min_b = trim_bpchar_bytes(zm.min_bytes());
                    if min_b > hb {
                        return false;
                    }
                }
                true
            }
            _ => self.may_match_range(col_type, g, lo, hi, granule_rows),
        }
    }
}

pub(crate) trait PrimaryKeyIndexBpcharExt {
    fn range_for_prefix_typed(&self, prefix: &[KeyValue], key_is_bpchar: &[bool])
        -> (usize, usize);
}

impl PrimaryKeyIndexBpcharExt for PrimaryKeyIndex {
    fn range_for_prefix_typed(
        &self,
        prefix: &[KeyValue],
        key_is_bpchar: &[bool],
    ) -> (usize, usize) {
        if !key_is_bpchar.iter().any(|&b| b)
            && !prefix.iter().any(|k| matches!(k, KeyValue::F64(_)))
        {
            return self.range_for_prefix(prefix);
        }
        if self.entries.is_empty() || prefix.is_empty() || prefix.len() > self.key_types.len() {
            return (0, self.entries.len());
        }
        let cmp_prefix = |row: &[KeyValue]| -> Ordering {
            for (i, (a, b)) in row.iter().zip(prefix.iter()).enumerate() {
                let is_bp = key_is_bpchar.get(i).copied().unwrap_or(false);
                let ord = a.cmp_asc_nulls_last_bpchar(b, is_bp);
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            Ordering::Equal
        };
        let first = self
            .entries
            .partition_point(|row| cmp_prefix(row) == Ordering::Less);
        let lo = first.saturating_sub(1);
        let hi = self
            .entries
            .partition_point(|row| cmp_prefix(row) != Ordering::Greater);
        (lo, hi)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bpchar_trim_zonemap_and_primary_index() {
        assert_eq!(trim_bpchar_bytes(b"a   "), b"a");
        assert_eq!(trim_bpchar_bytes(b"    "), b"");
        assert_eq!(trim_bpchar_bytes(b" a "), b" a");
        assert_eq!(trim_bpchar_bytes(b"a\t  "), b"a\t");

        assert_eq!(
            KeyValue::Utf8("a   ".into())
                .cmp_asc_nulls_last_bpchar(&KeyValue::Utf8("a".into()), true),
            Ordering::Equal
        );
        assert_eq!(
            KeyValue::Utf8("    ".into())
                .cmp_asc_nulls_last_bpchar(&KeyValue::Utf8("".into()), true),
            Ordering::Equal
        );
        assert_eq!(
            KeyValue::Utf8("a\t  ".into())
                .cmp_asc_nulls_last_bpchar(&KeyValue::Utf8("a   ".into()), true),
            Ordering::Greater
        );

        let zm = ColumnZoneMaps::Utf8(vec![
            StringZoneMap::from_min_max_with_empty(0, false, Some(b"a"), Some(b"a")),
            StringZoneMap::from_min_max_with_empty(0, true, Some(b"b"), Some(b"c")),
        ]);
        assert!(zm.may_match_eq_typed(ColType::Utf8, true, 0, &KeyValue::Utf8("a   ".into()), 4));
        assert!(zm.may_match_eq_typed(ColType::Utf8, true, 0, &KeyValue::Utf8("a".into()), 4));
        assert!(!zm.may_match_eq_typed(ColType::Utf8, true, 0, &KeyValue::Utf8("".into()), 4));
        assert!(zm.may_match_eq_typed(ColType::Utf8, true, 1, &KeyValue::Utf8("    ".into()), 4));
        assert!(zm.may_match_range_typed(
            ColType::Utf8,
            true,
            0,
            Some((&KeyValue::Utf8("a     ".into()), true)),
            Some((&KeyValue::Utf8("b ".into()), true)),
            4
        ));

        let idx = PrimaryKeyIndex {
            key_types: vec![ColType::Utf8],
            entries: vec![
                vec![KeyValue::Utf8("a   ".into())],
                vec![KeyValue::Utf8("b   ".into())],
            ],
        };
        assert_eq!(
            idx.range_for_prefix_typed(&[KeyValue::Utf8("a".into())], &[true]),
            (0, 1)
        );
        assert_eq!(
            idx.range_for_prefix_typed(&[KeyValue::Utf8("b".into())], &[true]),
            (0, 2)
        );
    }

    #[test]
    fn t5_r3_gap01_bpchar_zonemap_0x1f_and_0xff_prefix_carries() {
        let s_1f = "aaaaaaaaaaaaaaa\x1fa";
        let s_base = "aaaaaaaaaaaaaaa";
        let s_10 = "aaaaaaaaaaaaaaa\x10";
        let mut b_ff_1f = vec![b'a'; 14];
        b_ff_1f.extend_from_slice(&[0x1F, 0xFF, b'a']);
        let b_all_ff = [0xFFu8; 17];
        let zm = ColumnZoneMaps::Utf8(vec![
            StringZoneMap::from_min_max_with_empty(
                0,
                false,
                Some(s_base.as_bytes()),
                Some(s_1f.as_bytes()),
            ),
            StringZoneMap::from_min_max_with_empty(0, false, Some(b"a"), Some(&b_ff_1f)),
            StringZoneMap::from_min_max_with_empty(0, false, Some(b"x"), Some(&b_all_ff)),
            StringZoneMap::from_min_max_with_empty(0, false, Some(b"ab"), Some(b"ab")),
            StringZoneMap::from_min_max_with_empty(0, true, None, Some(b"")),
        ]);

        let max_of = |g: usize| match &zm {
            ColumnZoneMaps::Utf8(v) => v[g].max_bytes(),
            ColumnZoneMaps::Fixed(_) => None,
        };
        assert_eq!(max_of(0), Some(b"aaaaaaaaaaaaaaa ".as_slice()));
        assert!(zm.may_match_eq_typed(ColType::Utf8, true, 0, &KeyValue::Utf8(s_1f.into()), 10));
        assert!(zm.may_match_eq_typed(
            ColType::Utf8,
            true,
            0,
            &KeyValue::Utf8(format!("{s_1f}   ")),
            10
        ));
        assert!(!zm.may_match_eq_typed(ColType::Utf8, true, 0, &KeyValue::Utf8("b".into()), 10));
        assert!(zm.may_match_range_typed(
            ColType::Utf8,
            true,
            0,
            Some((&KeyValue::Utf8(s_base.into()), false)),
            None,
            10
        ));
        assert!(zm.may_match_range_typed(
            ColType::Utf8,
            true,
            0,
            Some((&KeyValue::Utf8(s_1f.into()), true)),
            None,
            10
        ));
        assert!(zm.may_match_range_typed(
            ColType::Utf8,
            true,
            0,
            Some((&KeyValue::Utf8(s_10.into()), false)),
            None,
            10
        ));

        let mut expected_carry = vec![b'a'; 14];
        expected_carry.extend_from_slice(&[0x20, 0x00]);
        assert_eq!(max_of(1), Some(expected_carry.as_slice()));
        assert!(zm.may_match_range_typed(
            ColType::Utf8,
            true,
            1,
            Some((&KeyValue::Utf8("aaaaaaaaaaaaaa\x1f".into()), false)),
            None,
            10
        ));

        assert_eq!(max_of(2), None);
        assert!(zm.may_match_range_typed(
            ColType::Utf8,
            true,
            2,
            Some((&KeyValue::Utf8("zzzzzzzzzzzzzzzzzz".into()), false)),
            None,
            10
        ));

        assert!(zm.may_match_eq_typed(ColType::Utf8, true, 3, &KeyValue::Utf8("ab   ".into()), 10));
        assert!(!zm.may_match_eq_typed(ColType::Utf8, true, 3, &KeyValue::Utf8("ac".into()), 10));
        assert!(zm.may_match_eq_typed(ColType::Utf8, true, 4, &KeyValue::Utf8("    ".into()), 10));
        assert!(!zm.may_match_eq_typed(ColType::Utf8, true, 4, &KeyValue::Utf8("a".into()), 10));
    }
}
