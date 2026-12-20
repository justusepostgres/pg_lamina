use std::sync::Arc;

use lamina_core::{
    agg::agg_granule_row_count,
    codec::{
        bit_is_set, copy_bits, decode_utf8_legacy_offsets, decode_utf8_legacy_offsets_i32_into,
        decode_utf8_legacy_offsets_u32_into, decode_utf8_varint_offsets,
        decode_utf8_varint_offsets_i32_into, decode_utf8_varint_offsets_u32_into,
        decode_varint_u32, encode_varint_u32, is_valid_utf8, pack_bitmap, parse_nulls,
        scan_nonempty_varint, validate_utf8_offsets_i32, validate_utf8_segments_i32,
        NullBitmapBuilder, RawGranule, RawLenGranule, StringDictionary,
    },
    format::{
        granule_row_count, ColEncoding, ColType, MarkEntry, GRANULE_ROWS, MARK_ENTRY_BYTES,
        STRING_ZM_ENTRY_BYTES,
    },
    index::{ColumnZoneMaps, KeyValue, PrimaryKeyIndex, StringZoneMap},
    writer_core::{
        encode_f64_granule, encode_int_granule, encode_len_subcolumn_granule,
        encode_string_dict_payload, encode_utf8_dict_granule, encode_utf8_plain_granule,
        BlockFraming,
    },
};

#[test]
fn varint_roundtrip_and_corruption_cases() {
    let cases = [
        0u32,
        1,
        127,
        128,
        16_383,
        16_384,
        (1 << 21) - 1,
        1 << 21,
        (1 << 28) - 1,
        1 << 28,
        u32::MAX,
    ];
    for &x in &cases {
        let mut buf = Vec::new();
        encode_varint_u32(x, &mut buf);
        buf.extend_from_slice(&[0xAA, 0xBB]);
        let (decoded, used) = decode_varint_u32(&buf).unwrap();
        assert_eq!(decoded, x);
        assert_eq!(used, buf.len() - 2);
    }

    // Empty and truncated varints
    assert!(decode_varint_u32(&[]).is_err());
    assert!(decode_varint_u32(&[0x80]).is_err());
    assert!(decode_varint_u32(&[0x80, 0x80, 0x80, 0x80]).is_err());

    // Non-canonical trailing 0x00
    assert!(decode_varint_u32(&[0x80, 0x00]).is_err());
    assert!(decode_varint_u32(&[0x81, 0x80, 0x00]).is_err());
    assert!(decode_varint_u32(&[0x80, 0x80, 0x80, 0x80, 0x00]).is_err());

    // Overflow (> u32::MAX)
    assert!(decode_varint_u32(&[0x80, 0x80, 0x80, 0x80, 0x10]).is_err());
    assert!(decode_varint_u32(&[0xFF, 0xFF, 0xFF, 0xFF, 0x7F]).is_err());
    assert!(decode_varint_u32(&[0x80, 0x80, 0x80, 0x80, 0x80, 0x01]).is_err());
}

#[test]
fn offset_decoders_overflow_and_noncanonical_rejection() {
    // rows = usize::MAX must never panic or OOM
    assert!(decode_utf8_varint_offsets(&[0x00], usize::MAX).is_err());
    assert!(decode_utf8_legacy_offsets(&[0, 0, 0, 0], usize::MAX).is_err());

    let mut u32_offs = Vec::new();
    assert!(decode_utf8_varint_offsets_u32_into(&[0x00], usize::MAX, &mut u32_offs).is_err());
    assert!(decode_utf8_legacy_offsets_u32_into(&[0, 0, 0, 0], usize::MAX, &mut u32_offs).is_err());

    let mut i32_offs = vec![0];
    assert!(decode_utf8_varint_offsets_i32_into(&[0x00], usize::MAX, 0, &mut i32_offs).is_err());
    assert!(
        decode_utf8_legacy_offsets_i32_into(&[0, 0, 0, 0], usize::MAX, 0, &mut i32_offs).is_err()
    );
    assert!(validate_utf8_offsets_i32(&[0], usize::MAX, 0).is_err());

    // Non-canonical varint [0x80, 0x00] rejected by both decoder and scan_nonempty_varint
    assert!(decode_utf8_varint_offsets(&[0x80, 0x00], 1).is_err());
    let mut nonempty = Vec::new();
    assert!(!scan_nonempty_varint(&[2, 0x80, 0x00], 1, &mut nonempty));
    assert!(nonempty.is_empty());

    // 5th-byte overflow rejected by scan_nonempty_varint
    assert!(!scan_nonempty_varint(
        &[2, 0x80, 0x80, 0x80, 0x80, 0x10],
        1,
        &mut nonempty
    ));
    assert!(!scan_nonempty_varint(&[2, 0x00], 65_537, &mut nonempty));
    // Truncated data payload rejected by scan_nonempty_varint
    assert!(!scan_nonempty_varint(
        &[2, 0x05, b'a', b'b'],
        1,
        &mut nonempty
    ));
}

#[test]
fn utf8_validation_and_segment_boundaries() {
    assert!(is_valid_utf8(b""));
    assert!(is_valid_utf8(b"hello pure ascii 123"));
    assert!(is_valid_utf8("héllo 🚀 世界".as_bytes()));

    // Invalid sequences: overlong, surrogate, > U+10FFFF, bare continuation, truncated
    assert!(!is_valid_utf8(&[0x80]));
    assert!(!is_valid_utf8(&[0xC0, 0xAF]));
    assert!(!is_valid_utf8(&[0xC1, 0xBF]));
    assert!(!is_valid_utf8(&[0xE0, 0x80, 0xAF]));
    assert!(!is_valid_utf8(&[0xED, 0xA0, 0x80]));
    assert!(!is_valid_utf8(&[0xF4, 0x90, 0x80, 0x80]));
    assert!(!is_valid_utf8(&[0xF0, 0x9F, 0x9A]));
    assert!(!is_valid_utf8(&[0xF8, 0x88, 0x80, 0x80, 0x80]));

    let data = "aé🚀".as_bytes(); // 1 + 2 + 4 = 7 bytes
    assert!(validate_utf8_segments_i32(&[0, 1, 3, 7], 0, 0, data).is_ok());
    assert!(validate_utf8_segments_i32(&[10, 11, 13, 17], 0, 10, data).is_ok());
    // Splitting 'é' (at byte 2) or '🚀' (at byte 4) must fail
    assert!(validate_utf8_segments_i32(&[0, 2, 7], 0, 0, data).is_err());
    assert!(validate_utf8_segments_i32(&[0, 3, 4, 7], 0, 0, data).is_err());
    // Out-of-bounds offset must fail
    assert!(validate_utf8_segments_i32(&[0, 8], 0, 0, data).is_err());
}

#[test]
fn string_dictionary_validation_and_bounds() {
    let valid_raw = encode_string_dict_payload(&["", "alpha", "🚀"], 16).unwrap();
    let dict = StringDictionary::from_decompressed(&valid_raw).unwrap();
    assert_eq!(dict.len(), 3);
    assert_eq!(dict.empty_code(), Some(0));
    assert_eq!(dict.try_get_bytes(0).unwrap(), b"");
    assert_eq!(dict.try_get_bytes(2).unwrap(), "🚀".as_bytes());
    assert!(dict.try_get_bytes(3).is_err());

    // Invalid UTF-8 in dict entry
    let mut bad_utf8 = Vec::new();
    bad_utf8.extend_from_slice(&1u32.to_le_bytes());
    bad_utf8.extend_from_slice(&0u32.to_le_bytes());
    bad_utf8.extend_from_slice(&2u32.to_le_bytes());
    bad_utf8.extend_from_slice(&[0xFF, 0xFE]);
    assert!(StringDictionary::from_decompressed(&bad_utf8).is_err());

    // Offset splitting a multi-byte UTF-8 char
    let mut split_char = Vec::new();
    split_char.extend_from_slice(&2u32.to_le_bytes());
    split_char.extend_from_slice(&0u32.to_le_bytes());
    split_char.extend_from_slice(&1u32.to_le_bytes());
    split_char.extend_from_slice(&2u32.to_le_bytes());
    split_char.extend_from_slice("é".as_bytes());
    assert!(StringDictionary::from_decompressed(&split_char).is_err());

    // Count > 65_536 rejected
    let mut too_many = Vec::new();
    too_many.extend_from_slice(&65_537u32.to_le_bytes());
    assert!(StringDictionary::from_decompressed(&too_many).is_err());
}

#[test]
fn raw_granule_and_len_granule_corruption_resilience() {
    // Huge rows must fail cleanly without overflow panic
    assert!(RawGranule::decode_with_offsets(
        ColType::I64,
        ColEncoding::Plain,
        None,
        usize::MAX / 2,
        &[0u8; 16],
        &[],
        0
    )
    .is_err());
    assert!(RawLenGranule::decode(usize::MAX / 2, &[0u8; 16]).is_err());

    // DictU16 out-of-range code rejected
    let dict = Arc::new(
        StringDictionary::from_decompressed(&encode_string_dict_payload(&["ok"], 8).unwrap())
            .unwrap(),
    );
    let mut bad_dict_granule = vec![0u8]; // no nulls
    bad_dict_granule.extend_from_slice(&1u16.to_le_bytes()); // code 1 >= dict.len() == 1
    assert!(RawGranule::decode_with_offsets(
        ColType::Utf8,
        ColEncoding::DictU16,
        Some(dict.clone()),
        1,
        &bad_dict_granule,
        &[],
        0
    )
    .is_err());

    // All-null DictU16 with empty dict succeeds
    let empty_dict = Arc::new(
        StringDictionary::from_decompressed(&encode_string_dict_payload(&[], 0).unwrap()).unwrap(),
    );
    let mut all_null_dict = vec![1u8, 0u8]; // has_nulls, 1 row null (bit 0 = 0)
    all_null_dict.extend_from_slice(&0u16.to_le_bytes());
    let g = RawGranule::decode_with_offsets(
        ColType::Utf8,
        ColEncoding::DictU16,
        Some(empty_dict),
        1,
        &all_null_dict,
        &[],
        0,
    )
    .unwrap();
    assert_eq!(g.get_str_bytes(0), None);
}

#[test]
fn mark_entry_block_framing_and_encode_plain_checks() {
    let valid = MarkEntry {
        block_offset: 128,
        compressed_len: 40,
        uncompressed_len: 100,
        offset_in_block: 30,
        granule_len: 70,
    };
    let mut buf = Vec::new();
    valid.write_to(&mut buf);
    assert_eq!(buf.len(), MARK_ENTRY_BYTES);
    assert_eq!(MarkEntry::read_from(&buf).unwrap(), valid);

    // Truncated MarkEntry
    assert!(MarkEntry::read_from(&buf[..23]).is_err());

    // offset_in_block + granule_len > uncompressed_len
    let mut bad_end = Vec::new();
    MarkEntry {
        block_offset: 0,
        compressed_len: 10,
        uncompressed_len: 100,
        offset_in_block: 50,
        granule_len: 51,
    }
    .write_to(&mut bad_end);
    assert!(MarkEntry::read_from(&bad_end).is_err());

    // offset_in_block + granule_len u32 overflow
    let mut bad_overflow = Vec::new();
    MarkEntry {
        block_offset: 0,
        compressed_len: 10,
        uncompressed_len: u32::MAX,
        offset_in_block: u32::MAX,
        granule_len: 1,
    }
    .write_to(&mut bad_overflow);
    assert!(MarkEntry::read_from(&bad_overflow).is_err());

    // BlockFraming with huge target_block_bytes must not OOM/panic
    let mut framing = BlockFraming::new(usize::MAX);
    framing.push_granule_to_pending(b"hello").unwrap();
    framing.commit_flushed_block(3).unwrap();
    assert_eq!(framing.mrk_buf().len(), MARK_ENTRY_BYTES);
    assert!(MarkEntry::read_from(framing.mrk_buf()).is_ok());

    // encode_utf8_plain_granule succeeds and returns Result
    let mut gbuf = Vec::new();
    let mut vbuf = Vec::new();
    let mut obuf = Vec::new();
    let mut bbuf = Vec::new();
    let (zm, nulls, max_len) = encode_utf8_plain_granule(
        2,
        |i| if i == 0 { Some("hi") } else { None },
        &mut gbuf,
        &mut vbuf,
        &mut obuf,
        &mut bbuf,
        None,
    )
    .unwrap();
    assert_eq!(nulls, 1);
    assert_eq!(max_len, 2);
    assert_eq!(zm.null_count, 1);
}

#[test]
fn bitmap_bijection_and_null_builder_bounds() {
    for len in 0..=65usize {
        let bits: Vec<bool> = (0..len).map(|i| (i * 7 + 3) % 5 < 2).collect();
        let mut out = vec![0xAAu8];
        pack_bitmap(&bits, &mut out);
        let bm = &out[1..];
        assert_eq!(bm.len(), len.div_ceil(8));
        for (i, &expected) in bits.iter().enumerate() {
            assert_eq!(bit_is_set(bm, i), expected);
        }
        // Trailing padding bits must be 0
        for k in len..(bm.len() * 8) {
            assert!(!bit_is_set(bm, k));
        }
    }

    // copy_bits aligned and unaligned + error bounds
    let src = [0b1011_0101u8, 0b0000_0011u8];
    let mut dst = [0u8; 3];
    copy_bits(&src, &mut dst, 3, 10).unwrap();
    for i in 0..10 {
        assert_eq!(bit_is_set(&dst, 3 + i), bit_is_set(&src, i));
    }
    assert!(copy_bits(&[0u8; 1], &mut dst, 0, 9).is_err());
    assert!(copy_bits(&src, &mut dst, 20, 5).is_err());

    // parse_nulls bounds & NullBitmapBuilder::is_valid out-of-bounds safety
    let mut nb = NullBitmapBuilder::new(8);
    assert!(parse_nulls(&[1, 0xFF], 8, &mut nb, 1).is_err());
    assert!(parse_nulls(&[1, 0xFF], 8, &mut nb, usize::MAX).is_err());
    assert!(parse_nulls(&[1, 0xFF], 8, &mut nb, 0).is_ok());
    assert!(!nb.is_valid(100));
}

#[test]
fn primary_key_index_corruption_and_nan_roundtrip() {
    // 0-key OOM DoS input: magic IDX1, num_keys=0, num_entries=u32::MAX
    let dos_0keys = b"IDX1\x00\x00\x00\x00\xff\xff\xff\xff";
    assert!(PrimaryKeyIndex::decode(dos_0keys).is_err());

    // 1-key OOM DoS input on short buffer
    let dos_1key = b"IDX1\x01\x00\x00\x00\xff\xff\xff\xff\x04";
    assert!(PrimaryKeyIndex::decode(dos_1key).is_err());

    // Full multi-type round-trip including F64(NaN) and -0.0
    let nan_bits: u64 = 0x7FF8_1234_5678_9ABCu64;
    let neg_zero_bits: u64 = (-0.0f64).to_bits();
    let idx = PrimaryKeyIndex {
        key_types: vec![
            ColType::Bool,
            ColType::I16,
            ColType::I32,
            ColType::I64,
            ColType::F64,
            ColType::Date32,
            ColType::TsMicro,
            ColType::Utf8,
        ],
        entries: vec![
            vec![
                KeyValue::Bool(true),
                KeyValue::I16(-42),
                KeyValue::I32(123_456),
                KeyValue::I64(-9_999_999_999),
                KeyValue::F64(f64::from_bits(nan_bits)),
                KeyValue::Date32(19_000),
                KeyValue::TsMicro(1_700_000_000_000_000),
                KeyValue::Utf8("hello 🚀".to_string()),
            ],
            vec![
                KeyValue::Null,
                KeyValue::Null,
                KeyValue::Null,
                KeyValue::Null,
                KeyValue::F64(f64::from_bits(neg_zero_bits)),
                KeyValue::Null,
                KeyValue::Null,
                KeyValue::Null,
            ],
        ],
    };
    let encoded = idx.encode();
    let decoded = PrimaryKeyIndex::decode(&encoded).unwrap();
    assert_eq!(decoded.key_types, idx.key_types);
    assert_eq!(decoded.entries.len(), 2);
    match (&decoded.entries[0][4], &decoded.entries[1][4]) {
        (KeyValue::F64(a), KeyValue::F64(b)) => {
            assert_eq!(a.to_bits(), nan_bits);
            assert_eq!(b.to_bits(), neg_zero_bits);
        }
        other => panic!("unexpected F64 variants: {other:?}"),
    }
    assert_eq!(
        decoded.entries[0][7],
        KeyValue::Utf8("hello 🚀".to_string())
    );

    // Trailing garbage rejected
    let mut with_trailing = encoded.clone();
    with_trailing.push(0);
    assert!(PrimaryKeyIndex::decode(&with_trailing).is_err());

    // Invalid present flag (> 1) rejected
    let mut bad_present = encoded.clone();
    // Header (12) + 8 key_types (8) = byte 20 is first present flag
    bad_present[20] = 2;
    assert!(PrimaryKeyIndex::decode(&bad_present).is_err());

    // Invalid Bool byte (> 1) rejected
    let mut bad_bool = encoded.clone();
    bad_bool[21] = 2;
    assert!(PrimaryKeyIndex::decode(&bad_bool).is_err());

    // Invalid UTF-8 in Utf8 key rejected
    let single_utf8 = PrimaryKeyIndex {
        key_types: vec![ColType::Utf8],
        entries: vec![vec![KeyValue::Utf8("abc".into())]],
    };
    let mut bad_utf8_idx = single_utf8.encode();
    let last = bad_utf8_idx.len() - 1;
    bad_utf8_idx[last] = 0xFF;
    assert!(PrimaryKeyIndex::decode(&bad_utf8_idx).is_err());
}

#[test]
fn string_zone_map_read_from_validation() {
    let valid = StringZoneMap::from_min_max_with_empty(2, true, Some(b"abc"), Some(&[0xFFu8; 20]));
    let mut buf = Vec::new();
    valid.write_to(&mut buf);
    assert_eq!(buf.len(), STRING_ZM_ENTRY_BYTES);
    assert_eq!(StringZoneMap::read_from(&buf).unwrap(), valid);

    // Short slice
    assert!(StringZoneMap::read_from(&buf[..39]).is_err());

    // Invalid min_prefix_len = 17
    let mut bad_min = buf.clone();
    bad_min[4..6].copy_from_slice(&17u16.to_le_bytes());
    assert!(StringZoneMap::read_from(&bad_min).is_err());

    // Invalid min_prefix_len = 0x8011 (has_empty + 17)
    let mut bad_min_empty = buf.clone();
    bad_min_empty[4..6].copy_from_slice(&0x8011u16.to_le_bytes());
    assert!(StringZoneMap::read_from(&bad_min_empty).is_err());

    // Invalid max_prefix_len = 17 and 0xFFFE
    let mut bad_max = buf.clone();
    bad_max[6..8].copy_from_slice(&17u16.to_le_bytes());
    assert!(StringZoneMap::read_from(&bad_max).is_err());
    assert!(ColumnZoneMaps::decode(ColType::Utf8, &bad_max).is_err());

    bad_max[6..8].copy_from_slice(&0xFFFEu16.to_le_bytes());
    assert!(StringZoneMap::read_from(&bad_max).is_err());
}

#[test]
fn granule_row_count_zero_guard_and_offset_base_boundaries() {
    // BUG-7: granule_rows == 0 must return 0 cleanly instead of panicking with divide-by-zero.
    assert_eq!(granule_row_count(0, 0, 0), 0);
    assert_eq!(granule_row_count(10, 0, 0), 0);
    assert_eq!(granule_row_count(10, 0, 5), 0);
    assert_eq!(agg_granule_row_count(10, 0, 0), 0);

    // CG-5: decode_utf8_varint_offsets_i32_into with negative base and base_offset > 0 overflow.
    let mut payload = Vec::new();
    encode_varint_u32(1, &mut payload);
    payload.push(b'a');

    let mut offsets = vec![0i32];
    assert!(decode_utf8_varint_offsets_i32_into(&payload, 1, -1, &mut offsets).is_err());
    assert!(decode_utf8_varint_offsets_i32_into(&payload, 1, i32::MAX, &mut offsets).is_err());
    assert!(validate_utf8_segments_i32(&[0, 1], 0, -1, b"a").is_err());

    // Valid non-zero base_offset round-trip
    let mut offs_pos = vec![10i32];
    let data_start = decode_utf8_varint_offsets_i32_into(&payload, 1, 10, &mut offs_pos).unwrap();
    assert_eq!(offs_pos, vec![10, 11]);
    assert!(validate_utf8_segments_i32(&offs_pos, 0, 10, &payload[data_start..]).is_ok());
}

#[test]
fn writer_core_zero_row_and_all_null_granule_encoders() {
    // CG-5: 0-row granules across all writer_core encoders.
    let mut gbuf = Vec::new();
    let (zm_i, nulls_i) = encode_int_granule::<i32>(
        &[],
        Some(&[]),
        |&v| i64::from(v),
        |v, b| b.extend_from_slice(&v.to_le_bytes()),
        &mut gbuf,
    );
    assert_eq!(zm_i.null_count, 0);
    assert!(!nulls_i);
    assert_eq!(gbuf, vec![0]);

    let (zm_f, nulls_f) = encode_f64_granule(&[], Some(&[]), &mut gbuf);
    assert_eq!(zm_f.null_count, 0);
    assert!(!nulls_f);
    assert_eq!(gbuf, vec![0]);

    let mut vbuf = Vec::new();
    let mut obuf = Vec::new();
    let mut bbuf = Vec::new();
    let mut cbuf = Vec::new();
    let (zm_u, nulls_u, max_len_u) = encode_utf8_plain_granule(
        0,
        |_| None,
        &mut gbuf,
        &mut vbuf,
        &mut obuf,
        &mut bbuf,
        None,
    )
    .unwrap();
    assert_eq!(zm_u.null_count, 0);
    assert_eq!(nulls_u, 0);
    assert_eq!(max_len_u, 0);
    assert_eq!(gbuf, vec![2]);

    let (zm_d, nulls_d) = encode_utf8_dict_granule(0, |_| None, &mut gbuf, &mut vbuf, &mut cbuf);
    assert_eq!(zm_d.null_count, 0);
    assert!(!nulls_d);
    assert_eq!(gbuf, vec![0]);

    let mut lbuf = Vec::new();
    encode_len_subcolumn_granule(0, 0, 0, &vbuf, &obuf, &bbuf, &mut lbuf);
    assert_eq!(lbuf, vec![0b10]);

    // CG-5: 8,192-row all-NULL plain granules across int, f64, and utf8 encoders.
    let n = GRANULE_ROWS;
    let all_false = vec![false; n];
    let zeros_i32 = vec![0i32; n];
    let (zm_i_null, has_nulls_i) = encode_int_granule(
        &zeros_i32,
        Some(&all_false),
        |&v| i64::from(v),
        |v, b| b.extend_from_slice(&v.to_le_bytes()),
        &mut gbuf,
    );
    assert!(has_nulls_i);
    assert_eq!(zm_i_null.null_count as usize, n);
    let rg_i =
        RawGranule::decode_with_offsets(ColType::I32, ColEncoding::Plain, None, n, &gbuf, &[], 0)
            .unwrap();
    assert!(!rg_i.is_valid(0) && !rg_i.is_valid(n - 1));

    let zeros_f64 = vec![0.0f64; n];
    let (zm_f_null, has_nulls_f) = encode_f64_granule(&zeros_f64, Some(&all_false), &mut gbuf);
    assert!(has_nulls_f);
    assert_eq!(zm_f_null.null_count as usize, n);
    assert!(!zm_f_null.f64_has_nan());
    let rg_f =
        RawGranule::decode_with_offsets(ColType::F64, ColEncoding::Plain, None, n, &gbuf, &[], 0)
            .unwrap();
    assert!(!rg_f.is_valid(0) && !rg_f.is_valid(n - 1));

    let (zm_u_null, nulls_u_cnt, max_len_null) = encode_utf8_plain_granule(
        n,
        |_| None,
        &mut gbuf,
        &mut vbuf,
        &mut obuf,
        &mut bbuf,
        None,
    )
    .unwrap();
    assert_eq!(nulls_u_cnt as usize, n);
    assert_eq!(zm_u_null.null_count as usize, n);
    assert_eq!(max_len_null, 0);
    let utf8_offs = vec![0u32; n + 1];
    let rg_u = RawGranule::decode_with_offsets(
        ColType::Utf8,
        ColEncoding::Plain,
        None,
        n,
        &gbuf,
        &utf8_offs,
        gbuf.len(),
    )
    .unwrap();
    assert!(!rg_u.is_valid(0) && !rg_u.is_valid(n - 1));
    encode_len_subcolumn_granule(n, nulls_u_cnt, max_len_null, &vbuf, &obuf, &bbuf, &mut lbuf);
    let lg = RawLenGranule::decode(n, &lbuf).unwrap();
    assert_eq!(lg.get_char_len(0), None);
    assert_eq!(lg.get_char_len(n - 1), None);
}
