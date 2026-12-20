//! Pure-Rust Format v2 metadata types, constants, and granule framing records.

use vstd::prelude::*;

pub const FORMAT_MAGIC: &[u8; 4] = b"LMN2";
pub const FORMAT_VERSION: u32 = 1;
pub const GRANULE_ROWS: usize = 8_192;
pub const TARGET_BLOCK_BYTES: usize = 256 * 1024;
pub const FIXED_ZM_ENTRY_BYTES: usize = 36;
pub const BLOOM_BYTES_PER_GRANULE: usize = 8192; // 65,536 bits (8 KiB) per 8,192-row granule

verus! {

pub const STRING_ZM_PREFIX_LEN: usize = 16;
pub const STRING_ZM_ENTRY_BYTES: usize = 4 + 2 + 2 + STRING_ZM_PREFIX_LEN * 2; // 40 bytes

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColType {
    Bool,
    I16,
    I32,
    I64,
    F64,
    Date32,
    TsMicro,
    Utf8,
}

} // verus!

impl ColType {
    pub fn default_pg_oid(self) -> u32 {
        match self {
            Self::Bool => 16,
            Self::I16 => 21,
            Self::I32 => 23,
            Self::I64 => 20,
            Self::F64 => 701,
            Self::Date32 => 1082,
            Self::TsMicro => 1114,
            Self::Utf8 => 25,
        }
    }

    /// Byte width of an integer-family column's native values (`None` for `Bool`, `F64`, `Utf8`).
    pub fn native_int_width(self) -> Option<usize> {
        match self {
            Self::I16 => Some(2),
            Self::I32 | Self::Date32 => Some(4),
            Self::I64 | Self::TsMicro => Some(8),
            _ => None,
        }
    }

    pub fn is_fixed_width(self) -> bool {
        !matches!(self, Self::Utf8)
    }

    /// Default codec: Zstd gives compact disk footprint; sparse/dict UTF-8 columns
    /// auto-switch to LZ4 in the writer.
    pub fn default_codec(self) -> CompressionCodec {
        CompressionCodec::Zstd
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColEncoding {
    Plain = 0,
    DictU16 = 1,
    DictU32 = 2,
    FrameOfRef = 3,
    IntDictU16 = 4,
    IntDictU32 = 5,
}

impl ColEncoding {
    /// Code width in bytes of an integer dictionary encoding.
    #[inline]
    pub fn int_dict_width(self) -> Option<usize> {
        match self {
            Self::IntDictU16 => Some(2),
            Self::IntDictU32 => Some(4),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompressionCodec {
    Lz4,
    Zstd,
}

#[derive(Debug, Clone)]
pub struct ColumnMeta {
    pub name: String,
    pub col_type: ColType,
    pub pg_oid: u32,
    pub nullable: bool,
    pub encoding: ColEncoding,
    pub codec: CompressionCodec,
    pub has_nulls: bool,
    pub data_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct PartMeta {
    pub version: u32,
    pub row_count: u64,
    pub granule_rows: u32,
    pub granule_count: u32,
    pub sort_keys: Vec<usize>,
    pub columns: Vec<ColumnMeta>,
}

verus! {

pub const MARK_ENTRY_BYTES: usize = 24;

/// Number of rows in `granule` given `row_count` total rows and `granule_rows` per granule.
pub fn granule_row_count(row_count: usize, granule_rows: usize, granule: usize) -> (res: usize)
    ensures
        res <= granule_rows,
        res <= row_count,
{
    if granule_rows == 0 || granule > row_count / granule_rows {
        0
    } else {
        proof {
            assert(granule * granule_rows <= row_count) by (nonlinear_arith)
                requires
                    granule <= row_count / granule_rows,
                    granule_rows > 0,
            ;
        }
        let start = granule * granule_rows;
        let rem = row_count - start;
        if rem < granule_rows {
            rem
        } else {
            granule_rows
        }
    }
}

pub open spec fn spec_le_u16(x: u16) -> Seq<u8> {
    seq![(x & 0xffu16) as u8, ((x >> 8u16) & 0xffu16) as u8]
}

pub open spec fn spec_from_le_u16(s: Seq<u8>) -> u16
    recommends
        s.len() >= 2,
{
    (s[0] as u16) | ((s[1] as u16) << 8u16)
}

pub open spec fn spec_le_u32(x: u32) -> Seq<u8> {
    seq![
        (x & 0xffu32) as u8,
        ((x >> 8u32) & 0xffu32) as u8,
        ((x >> 16u32) & 0xffu32) as u8,
        ((x >> 24u32) & 0xffu32) as u8,
    ]
}

pub open spec fn spec_from_le_u32(s: Seq<u8>) -> u32
    recommends
        s.len() >= 4,
{
    (s[0] as u32) | ((s[1] as u32) << 8u32) | ((s[2] as u32) << 16u32) | ((s[3] as u32) << 24u32)
}

pub open spec fn spec_le_u64(x: u64) -> Seq<u8> {
    seq![
        (x & 0xffu64) as u8,
        ((x >> 8u64) & 0xffu64) as u8,
        ((x >> 16u64) & 0xffu64) as u8,
        ((x >> 24u64) & 0xffu64) as u8,
        ((x >> 32u64) & 0xffu64) as u8,
        ((x >> 40u64) & 0xffu64) as u8,
        ((x >> 48u64) & 0xffu64) as u8,
        ((x >> 56u64) & 0xffu64) as u8,
    ]
}

pub open spec fn spec_from_le_u64(s: Seq<u8>) -> u64
    recommends
        s.len() >= 8,
{
    (s[0] as u64) | ((s[1] as u64) << 8u64) | ((s[2] as u64) << 16u64) | ((s[3] as u64) << 24u64)
        | ((s[4] as u64) << 32u64) | ((s[5] as u64) << 40u64) | ((s[6] as u64) << 48u64)
        | ((s[7] as u64) << 56u64)
}

pub proof fn lemma_le_u16_roundtrip(x: u16)
    ensures
        spec_le_u16(x).len() == 2,
        spec_from_le_u16(spec_le_u16(x)) == x,
{
    assert(((((x & 0xffu16) as u8) as u16) | ((((x >> 8u16) & 0xffu16) as u8) as u16) << 8u16) == x)
        by (bit_vector);
}

pub proof fn lemma_from_le_u16_roundtrip(s: Seq<u8>)
    requires
        s.len() >= 2,
    ensures
        spec_le_u16(spec_from_le_u16(s)) =~= s.subrange(0, 2),
{
    let s0 = s[0];
    let s1 = s[1];
    assert(
        ((((s0 as u16) | ((s1 as u16) << 8u16)) & 0xffu16) as u8) == s0
        && (((((s0 as u16) | ((s1 as u16) << 8u16)) >> 8u16) & 0xffu16) as u8) == s1
    ) by (bit_vector);
}

pub proof fn lemma_le_u32_roundtrip(x: u32)
    ensures
        spec_le_u32(x).len() == 4,
        spec_from_le_u32(spec_le_u32(x)) == x,
{
    assert(((((x & 0xffu32) as u8) as u32) | (((((x >> 8u32) & 0xffu32) as u8) as u32) << 8u32)
        | (((((x >> 16u32) & 0xffu32) as u8) as u32) << 16u32)
        | (((((x >> 24u32) & 0xffu32) as u8) as u32) << 24u32)) == x) by (bit_vector);
}

pub proof fn lemma_from_le_u32_roundtrip(s: Seq<u8>)
    requires
        s.len() >= 4,
    ensures
        spec_le_u32(spec_from_le_u32(s)) =~= s.subrange(0, 4),
{
    let s0 = s[0];
    let s1 = s[1];
    let s2 = s[2];
    let s3 = s[3];
    assert(
        ((((s0 as u32) | ((s1 as u32) << 8u32) | ((s2 as u32) << 16u32) | ((s3 as u32) << 24u32)) & 0xffu32) as u8) == s0
        && (((((s0 as u32) | ((s1 as u32) << 8u32) | ((s2 as u32) << 16u32) | ((s3 as u32) << 24u32)) >> 8u32) & 0xffu32) as u8) == s1
        && (((((s0 as u32) | ((s1 as u32) << 8u32) | ((s2 as u32) << 16u32) | ((s3 as u32) << 24u32)) >> 16u32) & 0xffu32) as u8) == s2
        && (((((s0 as u32) | ((s1 as u32) << 8u32) | ((s2 as u32) << 16u32) | ((s3 as u32) << 24u32)) >> 24u32) & 0xffu32) as u8) == s3
    ) by (bit_vector);
}

pub proof fn lemma_le_u64_roundtrip(x: u64)
    ensures
        spec_le_u64(x).len() == 8,
        spec_from_le_u64(spec_le_u64(x)) == x,
{
    assert(((((x & 0xffu64) as u8) as u64) | (((((x >> 8u64) & 0xffu64) as u8) as u64) << 8u64)
        | (((((x >> 16u64) & 0xffu64) as u8) as u64) << 16u64)
        | (((((x >> 24u64) & 0xffu64) as u8) as u64) << 24u64)
        | (((((x >> 32u64) & 0xffu64) as u8) as u64) << 32u64)
        | (((((x >> 40u64) & 0xffu64) as u8) as u64) << 40u64)
        | (((((x >> 48u64) & 0xffu64) as u8) as u64) << 48u64)
        | (((((x >> 56u64) & 0xffu64) as u8) as u64) << 56u64)) == x) by (bit_vector);
}

pub proof fn lemma_from_le_u64_roundtrip(s: Seq<u8>)
    requires
        s.len() >= 8,
    ensures
        spec_le_u64(spec_from_le_u64(s)) =~= s.subrange(0, 8),
{
    let s0 = s[0];
    let s1 = s[1];
    let s2 = s[2];
    let s3 = s[3];
    let s4 = s[4];
    let s5 = s[5];
    let s6 = s[6];
    let s7 = s[7];
    let x = (s0 as u64) | ((s1 as u64) << 8u64) | ((s2 as u64) << 16u64) | ((s3 as u64) << 24u64)
        | ((s4 as u64) << 32u64) | ((s5 as u64) << 40u64) | ((s6 as u64) << 48u64)
        | ((s7 as u64) << 56u64);
    assert(
        ((x & 0xffu64) as u8) == s0
        && (((x >> 8u64) & 0xffu64) as u8) == s1
        && (((x >> 16u64) & 0xffu64) as u8) == s2
        && (((x >> 24u64) & 0xffu64) as u8) == s3
        && (((x >> 32u64) & 0xffu64) as u8) == s4
        && (((x >> 40u64) & 0xffu64) as u8) == s5
        && (((x >> 48u64) & 0xffu64) as u8) == s6
        && (((x >> 56u64) & 0xffu64) as u8) == s7
    ) by (bit_vector)
        requires
            x == ((s0 as u64) | ((s1 as u64) << 8u64) | ((s2 as u64) << 16u64)
                | ((s3 as u64) << 24u64) | ((s4 as u64) << 32u64) | ((s5 as u64) << 40u64)
                | ((s6 as u64) << 48u64) | ((s7 as u64) << 56u64));
}

#[inline]
pub fn push_u16_le(buf: &mut Vec<u8>, x: u16)
    ensures
        final(buf)@ =~= old(buf)@ + spec_le_u16(x),
{
    proof {
        assert((x & 0xffu16) < 256 && ((x >> 8u16) & 0xffu16) < 256) by (bit_vector);
    }
    buf.push((x & 0xffu16) as u8);
    buf.push(((x >> 8u16) & 0xffu16) as u8);
}

#[inline]
pub fn push_u32_le(buf: &mut Vec<u8>, x: u32)
    ensures
        final(buf)@ =~= old(buf)@ + spec_le_u32(x),
{
    proof {
        assert((x & 0xffu32) < 256 && ((x >> 8u32) & 0xffu32) < 256
            && ((x >> 16u32) & 0xffu32) < 256 && ((x >> 24u32) & 0xffu32) < 256) by (bit_vector);
    }
    buf.push((x & 0xffu32) as u8);
    buf.push(((x >> 8u32) & 0xffu32) as u8);
    buf.push(((x >> 16u32) & 0xffu32) as u8);
    buf.push(((x >> 24u32) & 0xffu32) as u8);
}

#[inline]
pub fn push_u64_le(buf: &mut Vec<u8>, x: u64)
    ensures
        final(buf)@ =~= old(buf)@ + spec_le_u64(x),
{
    proof {
        assert((x & 0xffu64) < 256 && ((x >> 8u64) & 0xffu64) < 256
            && ((x >> 16u64) & 0xffu64) < 256 && ((x >> 24u64) & 0xffu64) < 256
            && ((x >> 32u64) & 0xffu64) < 256 && ((x >> 40u64) & 0xffu64) < 256
            && ((x >> 48u64) & 0xffu64) < 256 && ((x >> 56u64) & 0xffu64) < 256) by (bit_vector);
    }
    buf.push((x & 0xffu64) as u8);
    buf.push(((x >> 8u64) & 0xffu64) as u8);
    buf.push(((x >> 16u64) & 0xffu64) as u8);
    buf.push(((x >> 24u64) & 0xffu64) as u8);
    buf.push(((x >> 32u64) & 0xffu64) as u8);
    buf.push(((x >> 40u64) & 0xffu64) as u8);
    buf.push(((x >> 48u64) & 0xffu64) as u8);
    buf.push(((x >> 56u64) & 0xffu64) as u8);
}

#[inline]
pub fn read_u16_le(slice: &[u8], off: usize) -> (x: u16)
    requires
        off + 2 <= slice@.len(),
    ensures
        x == spec_from_le_u16(slice@.subrange(off as int, (off + 2) as int)),
{
    (slice[off] as u16) | ((slice[off + 1] as u16) << 8u16)
}

#[inline]
pub fn read_u32_le(slice: &[u8], off: usize) -> (x: u32)
    requires
        off + 4 <= slice@.len(),
    ensures
        x == spec_from_le_u32(slice@.subrange(off as int, (off + 4) as int)),
{
    (slice[off] as u32) | ((slice[off + 1] as u32) << 8u32) | ((slice[off + 2] as u32) << 16u32)
        | ((slice[off + 3] as u32) << 24u32)
}

#[inline]
pub fn read_u64_le(slice: &[u8], off: usize) -> (x: u64)
    requires
        off + 8 <= slice@.len(),
    ensures
        x == spec_from_le_u64(slice@.subrange(off as int, (off + 8) as int)),
{
    (slice[off] as u64) | ((slice[off + 1] as u64) << 8u64) | ((slice[off + 2] as u64) << 16u64)
        | ((slice[off + 3] as u64) << 24u64) | ((slice[off + 4] as u64) << 32u64)
        | ((slice[off + 5] as u64) << 40u64) | ((slice[off + 6] as u64) << 48u64)
        | ((slice[off + 7] as u64) << 56u64)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MarkEntry {
    pub block_offset: u64,
    pub compressed_len: u32,
    pub uncompressed_len: u32,
    pub offset_in_block: u32,
    pub granule_len: u32,
}

pub open spec fn spec_mark_entry_valid(m: MarkEntry) -> bool {
    (m.offset_in_block as int) + (m.granule_len as int) <= (m.uncompressed_len as int)
}

pub open spec fn spec_mark_entry_to_bytes(m: MarkEntry) -> Seq<u8> {
    spec_le_u64(m.block_offset)
        + spec_le_u32(m.compressed_len)
        + spec_le_u32(m.uncompressed_len)
        + spec_le_u32(m.offset_in_block)
        + spec_le_u32(m.granule_len)
}

pub open spec fn spec_mark_entry_from_bytes(s: Seq<u8>) -> MarkEntry
    recommends
        s.len() >= MARK_ENTRY_BYTES,
{
    MarkEntry {
        block_offset: spec_from_le_u64(s.subrange(0, 8)),
        compressed_len: spec_from_le_u32(s.subrange(8, 12)),
        uncompressed_len: spec_from_le_u32(s.subrange(12, 16)),
        offset_in_block: spec_from_le_u32(s.subrange(16, 20)),
        granule_len: spec_from_le_u32(s.subrange(20, 24)),
    }
}

pub proof fn lemma_mark_entry_roundtrip(m: MarkEntry)
    ensures
        spec_mark_entry_to_bytes(m).len() == MARK_ENTRY_BYTES,
        spec_mark_entry_from_bytes(spec_mark_entry_to_bytes(m)) == m,
{
    lemma_le_u64_roundtrip(m.block_offset);
    lemma_le_u32_roundtrip(m.compressed_len);
    lemma_le_u32_roundtrip(m.uncompressed_len);
    lemma_le_u32_roundtrip(m.offset_in_block);
    lemma_le_u32_roundtrip(m.granule_len);
    let s = spec_mark_entry_to_bytes(m);
    assert(s.subrange(0, 8) =~= spec_le_u64(m.block_offset));
    assert(s.subrange(8, 12) =~= spec_le_u32(m.compressed_len));
    assert(s.subrange(12, 16) =~= spec_le_u32(m.uncompressed_len));
    assert(s.subrange(16, 20) =~= spec_le_u32(m.offset_in_block));
    assert(s.subrange(20, 24) =~= spec_le_u32(m.granule_len));
}

impl MarkEntry {
    pub fn write_to(&self, buf: &mut Vec<u8>)
        ensures
            final(buf)@ =~= old(buf)@ + spec_mark_entry_to_bytes(*self),
    {
        push_u64_le(buf, self.block_offset);
        push_u32_le(buf, self.compressed_len);
        push_u32_le(buf, self.uncompressed_len);
        push_u32_le(buf, self.offset_in_block);
        push_u32_le(buf, self.granule_len);
    }

    pub fn read_from(slice: &[u8]) -> (res: Result<Self, String>)
        ensures
            res is Ok <==> (
                slice@.len() >= MARK_ENTRY_BYTES
                && spec_mark_entry_valid(spec_mark_entry_from_bytes(slice@.subrange(0, MARK_ENTRY_BYTES as int)))
            ),
            res matches Ok(m) ==> (
                slice@.len() >= MARK_ENTRY_BYTES
                && spec_mark_entry_valid(m)
                && m == spec_mark_entry_from_bytes(slice@.subrange(0, MARK_ENTRY_BYTES as int))
            ),
    {
        if slice.len() < MARK_ENTRY_BYTES {
            return Err("truncated MarkEntry".to_string());
        }
        let block_offset = read_u64_le(slice, 0);
        let compressed_len = read_u32_le(slice, 8);
        let uncompressed_len = read_u32_le(slice, 12);
        let offset_in_block = read_u32_le(slice, 16);
        let granule_len = read_u32_le(slice, 20);
        let end = match offset_in_block.checked_add(granule_len) {
            Some(e) => e,
            None => return Err("corrupt MarkEntry: granule offset overflow".to_string()),
        };
        if end > uncompressed_len {
            return Err("corrupt MarkEntry: granule exceeds block".to_string());
        }
        let m = Self {
            block_offset,
            compressed_len,
            uncompressed_len,
            offset_in_block,
            granule_len,
        };
        proof {
            let sub = slice@.subrange(0, MARK_ENTRY_BYTES as int);
            assert(sub.subrange(0, 8) =~= slice@.subrange(0, 8));
            assert(sub.subrange(8, 12) =~= slice@.subrange(8, 12));
            assert(sub.subrange(12, 16) =~= slice@.subrange(12, 16));
            assert(sub.subrange(16, 20) =~= slice@.subrange(16, 20));
            assert(sub.subrange(20, 24) =~= slice@.subrange(20, 24));
        }
        Ok(m)
    }
}

} // verus!

impl PartMeta {
    pub fn granule_row_count(&self, granule: usize) -> usize {
        if self.granule_rows == 0 {
            return 0;
        }
        granule_row_count(self.row_count as usize, self.granule_rows as usize, granule)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn granule_row_count_boundaries() {
        assert_eq!(granule_row_count(0, 8192, 0), 0);
        assert_eq!(granule_row_count(8192, 8192, 0), 8192);
        assert_eq!(granule_row_count(8192, 8192, 1), 0);
        assert_eq!(granule_row_count(8192 * 2 + 123, 8192, 0), 8192);
        assert_eq!(granule_row_count(8192 * 2 + 123, 8192, 2), 123);
        assert_eq!(granule_row_count(8192 * 2 + 123, 8192, 3), 0);
        assert_eq!(granule_row_count(100, 8192, usize::MAX), 0);
    }
}
