//! Compact dictionary-code access for one part.
//!
//! `IntDictU16` / `IntDictU32` integer columns and `DictU16` / `DictU32` string columns
//! store one code per row (`flags | optional null bitmap | LE codes`). Reading the codes
//! directly skips expanding a granule into values, which for an integer dictionary means
//! touching one `.idict` block per distinct code of the granule. Within one part, code
//! equality is value equality and (for integer dictionaries) code order is value order, so
//! grouping, distinct counting and comparisons can run on codes and resolve values only for
//! the few rows or groups that reach the output.

use std::{
    collections::{btree_map::Entry, BTreeMap},
    sync::Arc,
};

use crate::format::{
    dict::BlockCounts,
    index::KeyValue,
    int_dict::IntDictionary,
    raw::{bit_is_set, filter_codes, RawBlockCursor, RawGranule},
    reader::{PartReader, StringDictionary},
    ColEncoding, ColType,
};

/// Cursor-map key offset of code cursors: a column can have a code cursor and an expanding
/// cursor in the same map.
const CODES_CURSOR_BASE: usize = 1 << (usize::BITS - 2);

/// Code width in bytes of a dictionary-encoded column, `None` for other encodings.
pub(crate) fn code_width(enc: ColEncoding) -> Option<usize> {
    match enc {
        ColEncoding::DictU16 => Some(2),
        ColEncoding::DictU32 => Some(4),
        e => e.int_dict_width(),
    }
}

/// `true` for `IntDictU16` / `IntDictU32` columns of `part`.
#[inline]
pub(crate) fn is_int_dict(part: &PartReader, col: usize) -> bool {
    part.meta().columns[col].encoding.int_dict_width().is_some()
}

/// One granule of dictionary codes.
pub(crate) struct CodeGranule<'a> {
    valid: Option<&'a [u8]>,
    codes: &'a [u8],
    width: usize,
}

impl<'a> CodeGranule<'a> {
    /// Split a raw code granule of `rows` rows and `width`-byte codes.
    pub(crate) fn decode(slice: &'a [u8], rows: usize, width: usize) -> Result<Self, String> {
        const TRUNCATED: &str = "truncated dictionary code granule";
        let flags = *slice.first().ok_or(TRUNCATED)?;
        let (valid, payload) = if flags & 1 != 0 {
            let bm = rows.div_ceil(8);
            (
                Some(slice.get(1..1 + bm).ok_or(TRUNCATED)?),
                slice.get(1 + bm..).ok_or(TRUNCATED)?,
            )
        } else {
            (None, &slice[1..])
        };
        let codes = payload
            .get(..rows.checked_mul(width).ok_or(TRUNCATED)?)
            .ok_or(TRUNCATED)?;
        Ok(Self {
            valid,
            codes,
            width,
        })
    }

    /// `(null bitmap, little-endian code bytes, code width)` for direct slice loops.
    #[inline]
    pub(crate) fn parts(&self) -> (Option<&'a [u8]>, &'a [u8], usize) {
        (self.valid, self.codes, self.width)
    }

    #[inline]
    pub(crate) fn has_nulls(&self) -> bool {
        self.valid.is_some()
    }

    #[inline]
    pub(crate) fn is_valid(&self, r: usize) -> bool {
        self.valid.is_none_or(|bm| bit_is_set(bm, r))
    }

    /// Code of row `r` (NULL rows hold an arbitrary code).
    #[inline]
    pub(crate) fn code(&self, r: usize) -> u32 {
        if self.width == 2 {
            u16::from_le_bytes([self.codes[r * 2], self.codes[r * 2 + 1]]) as u32
        } else {
            u32::from_le_bytes(self.codes[r * 4..r * 4 + 4].try_into().unwrap())
        }
    }

    /// Code of row `r`, `None` when NULL.
    #[inline]
    pub(crate) fn get(&self, r: usize) -> Option<u32> {
        self.is_valid(r).then(|| self.code(r))
    }

    /// Append every valid row (restricted to `in_sel`) whose code satisfies `keep`.
    pub(crate) fn filter(
        &self,
        in_sel: Option<&[u16]>,
        out_rows: &mut Vec<u16>,
        keep: impl FnMut(u32) -> bool,
    ) {
        if self.width == 2 {
            filter_codes(
                self.codes.as_chunks::<2>().0,
                |b| u16::from_le_bytes(b) as u32,
                self.valid,
                in_sel,
                out_rows,
                keep,
            );
        } else {
            filter_codes(
                self.codes.as_chunks::<4>().0,
                u32::from_le_bytes,
                self.valid,
                in_sel,
                out_rows,
                keep,
            );
        }
    }
}

/// Load granule `g` of `col` through the code cursor of `cursors`; returns its slice
/// bounds in the cursor's active block.
fn load_codes(
    part: &PartReader,
    cursors: &mut BTreeMap<usize, RawBlockCursor>,
    col: usize,
    g: usize,
) -> Result<(usize, usize), String> {
    let cur = match cursors.entry(CODES_CURSOR_BASE + col) {
        Entry::Occupied(e) => e.into_mut(),
        Entry::Vacant(e) => e.insert(RawBlockCursor::open_codes(part, col)?),
    };
    cur.load_granule(part.marks(col)?, g)
}

/// Codes of granule `g` of the dictionary-encoded column `col` (integer or string).
pub(crate) fn decode_codes<'a>(
    part: &PartReader,
    cursors: &'a mut BTreeMap<usize, RawBlockCursor>,
    col: usize,
    g: usize,
    rows: usize,
) -> Result<CodeGranule<'a>, String> {
    let width =
        code_width(part.meta().columns[col].encoding).ok_or("column is not dictionary-encoded")?;
    let (st, en) = load_codes(part, cursors, col, g)?;
    CodeGranule::decode(
        cursors[&(CODES_CURSOR_BASE + col)].slice(st, en),
        rows,
        width,
    )
}

/// How [`load_granules`] reads a column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadAs {
    /// Values, as [`crate::exec::filter::decode_col`] decodes them.
    Values,
    /// The codes of an integer or string dictionary, viewed as an `I16` (`u16` codes) or
    /// `I32` (`u32` codes) granule: `get_i64` returns a value that is injective in the code
    /// (see [`code_of_view`]), and NULL rows stay NULL.
    Codes,
}

/// Dictionary code of a value read from a [`ReadAs::Codes`] view of `width`-byte codes.
#[inline]
pub(crate) fn code_of_view(v: i64, width: usize) -> u32 {
    if width == 2 {
        v as i16 as u16 as u32
    } else {
        v as i32 as u32
    }
}

/// Decode granule `g` of every `(col, how)` into a vector indexed by column
/// (`num_schema_cols` entries; unrequested columns are `None`). A column must appear once.
pub(crate) fn load_granules<'a>(
    part: &PartReader,
    cursors: &'a mut BTreeMap<usize, RawBlockCursor>,
    cols: &[(usize, ReadAs)],
    g: usize,
    rows: usize,
    num_schema_cols: usize,
) -> Result<Vec<Option<RawGranule<'a>>>, String> {
    let mut ranges = Vec::with_capacity(cols.len());
    for &(c, how) in cols {
        let cm = &part.meta().columns[c];
        let (key, st, en) = match how {
            ReadAs::Codes => {
                let (st, en) = load_codes(part, cursors, c, g)?;
                (CODES_CURSOR_BASE + c, st, en)
            }
            ReadAs::Values => {
                let cur = match cursors.entry(c) {
                    Entry::Occupied(e) => e.into_mut(),
                    Entry::Vacant(e) => e.insert(RawBlockCursor::open(part, c)?),
                };
                let (st, en) = cur.load_granule(part.marks(c)?, g)?;
                if cm.col_type == ColType::Utf8 && cm.encoding == ColEncoding::Plain {
                    cur.prepare_utf8_offsets(st, en, rows)?;
                }
                (c, st, en)
            }
        };
        ranges.push((c, how, key, st, en));
    }
    let mut decoded: Vec<Option<RawGranule<'a>>> = (0..num_schema_cols).map(|_| None).collect();
    for (c, how, key, st, en) in ranges {
        if decoded[c].is_some() {
            return Err("internal: duplicate column in load_granules".into());
        }
        let cm = &part.meta().columns[c];
        let cur = &cursors[&key];
        let sl = cur.slice(st, en);
        decoded[c] = Some(match how {
            ReadAs::Codes => {
                let ty = match code_width(cm.encoding) {
                    Some(2) => ColType::I16,
                    Some(_) => ColType::I32,
                    None => return Err("code view of a non-dictionary column".into()),
                };
                RawGranule::decode_with_offsets(ty, ColEncoding::Plain, None, rows, sl, &[], 0)?
            }
            ReadAs::Values => RawGranule::decode_with_offsets(
                cm.col_type,
                cm.encoding,
                part.dict(c)?.cloned(),
                rows,
                sl,
                cur.utf8_offsets(),
                cur.utf8_data_rel(),
            )?,
        });
    }
    Ok(decoded)
}

/// The dictionary of a dictionary-encoded column with per-code row counts.
pub(crate) enum CodeDict {
    Str(Arc<StringDictionary>),
    Int(Arc<IntDictionary>),
}

impl CodeDict {
    /// The dictionary of `col` in `part`, `None` unless it has per-code row counts.
    pub(crate) fn open(part: &PartReader, col: usize) -> Result<Option<Self>, String> {
        if !crate::dict_code_counts_enabled() {
            return Ok(None);
        }
        if let Some(d) = part.int_dict(col)? {
            if d.has_code_counts() {
                return Ok(Some(Self::Int(d.clone())));
            }
            return Ok(None);
        }
        Ok(match part.dict(col)? {
            Some(d) if d.has_code_counts() => Some(Self::Str(d.clone())),
            _ => None,
        })
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Str(d) => d.len(),
            Self::Int(d) => d.len(),
        }
    }

    pub(crate) fn num_blocks(&self) -> usize {
        match self {
            Self::Str(d) => d.num_blocks(),
            Self::Int(d) => d.num_blocks(),
        }
    }

    pub(crate) fn block_codes(&self, b: usize) -> std::ops::Range<u32> {
        match self {
            Self::Str(d) => d.block_codes(b),
            Self::Int(d) => d.block_codes(b),
        }
    }

    pub(crate) fn block_counts(&self, b: usize) -> Result<BlockCounts, String> {
        match self {
            Self::Str(d) => d.block_counts(b),
            Self::Int(d) => d.block_counts(b),
        }
    }

    /// Row count of every code.
    pub(crate) fn all_counts(&self) -> Result<Vec<u32>, String> {
        let mut out = Vec::with_capacity(self.len());
        for b in 0..self.num_blocks() {
            out.extend(self.block_counts(b)?.iter());
        }
        if out.len() != self.len() {
            return Err("dictionary counts do not cover every code".into());
        }
        Ok(out)
    }

    /// The code of the empty string (string dictionaries only).
    pub(crate) fn empty_code(&self) -> Option<u32> {
        match self {
            Self::Str(d) => d.empty_code(),
            Self::Int(_) => None,
        }
    }

    /// Output value of `code` for a column of type `ty`.
    pub(crate) fn key_value(&self, code: u32, ty: ColType) -> Result<KeyValue, String> {
        Ok(match self {
            Self::Str(d) => KeyValue::Utf8(
                String::from_utf8(d.try_get_bytes(code)?.to_vec())
                    .map_err(|_| "invalid UTF-8 in dictionary")?,
            ),
            Self::Int(d) => {
                crate::exec::group_by::i64_to_typed_kv(Some(d.value_unpinned(code)?), ty, 0)
            }
        })
    }
}
