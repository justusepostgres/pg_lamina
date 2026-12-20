use lamina_core::agg::{
    collapse_rle_runs, flush_rle_run, pg_f64_max, pg_f64_min, push_rle_run, step_rle_run,
    utf8_char_len, ColAggExactBits, ColAggState, RleRun,
};
use lamina_core::codec::{
    decode_utf8_varint_offsets_u32_into, extract_delimited_field_bytes, is_ascii_bytes,
    scan_nonempty_varint, slice_before_ascii_byte, split_at_ascii_byte, strip_ascii_prefix,
};
use lamina_core::index::pg_f64_cmp;
use std::cmp::Ordering;

fn encode_varint_u32(mut v: u32, out: &mut Vec<u8>) {
    loop {
        let b = (v & 0x7F) as u8;
        v >>= 7;
        if v == 0 {
            out.push(b);
            break;
        } else {
            out.push(b | 0x80);
        }
    }
}

fn build_varint_utf8_granule(strings: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(2u8); // bit 0 = 0 (no nulls), bit 1 = 1 (varint lengths)
    for s in strings {
        encode_varint_u32(s.len() as u32, &mut out);
    }
    for s in strings {
        out.extend_from_slice(s);
    }
    out
}

fn assert_col_agg_pg_equiv(a: &ColAggState, b: &ColAggState) {
    assert_eq!(a.count, b.count);
    assert_eq!(a.sum_i128, b.sum_i128);
    assert_eq!(a.sum_char_len, b.sum_char_len);
    assert_eq!(a.min_i64, b.min_i64);
    assert_eq!(a.max_i64, b.max_i64);
    assert_eq!(a.min_str, b.min_str);
    assert_eq!(a.max_str, b.max_str);
    match (a.min_f64, b.min_f64) {
        (None, None) => {}
        (Some(x), Some(y)) => assert_eq!(
            pg_f64_cmp(x, y),
            Ordering::Equal,
            "min_f64 mismatch: {x:?} vs {y:?}"
        ),
        _ => panic!(
            "min_f64 presence mismatch: {:?} vs {:?}",
            a.min_f64, b.min_f64
        ),
    }
    match (a.max_f64, b.max_f64) {
        (None, None) => {}
        (Some(x), Some(y)) => assert_eq!(
            pg_f64_cmp(x, y),
            Ordering::Equal,
            "max_f64 mismatch: {x:?} vs {y:?}"
        ),
        _ => panic!(
            "max_f64 presence mismatch: {:?} vs {:?}",
            a.max_f64, b.max_f64
        ),
    }
}

#[test]
fn col_agg_state_merge_identity_commutativity_associativity() {
    let id = ColAggState::new();

    let mut s1 = ColAggState::new();
    s1.count = 10;
    s1.sum_i128 = -1_000_000_000_000;
    s1.sum_char_len = 42;
    s1.min_i64 = Some(-50);
    s1.max_i64 = Some(100);
    s1.min_f64 = Some(-0.0);
    s1.max_f64 = Some(f64::INFINITY);
    s1.min_str = Some(b"alpha".to_vec());
    s1.max_str = Some(b"omega".to_vec());

    let mut s2 = ColAggState::new();
    s2.count = 5;
    s2.sum_i128 = 2_500_000_000_000;
    s2.sum_char_len = 19;
    s2.min_i64 = Some(-100);
    s2.max_i64 = Some(75);
    s2.min_f64 = Some(0.0);
    s2.max_f64 = Some(f64::from_bits(0x7FF8_0000_0000_0001)); // +NaN payload 1
    s2.min_str = Some(b"al".to_vec());
    s2.max_str = Some("🚀".as_bytes().to_vec());

    let mut s3 = ColAggState::new();
    s3.count = 7;
    s3.sum_i128 = i128::MAX - 3_000_000_000_000;
    s3.sum_char_len = 100;
    s3.min_i64 = Some(0);
    s3.max_i64 = Some(500);
    s3.min_f64 = Some(-12.5);
    s3.max_f64 = Some(f64::from_bits(0xFFF8_0000_0000_0099)); // -NaN payload 99
    s3.min_str = Some(b"beta".to_vec());
    s3.max_str = Some(b"zeta".to_vec());

    // Identity: a + id == a and id + a == a (bitwise identical)
    let mut s1_id = s1.clone();
    s1_id.merge(&id);
    assert_eq!(s1_id.count, s1.count);
    assert_eq!(s1_id.sum_i128, s1.sum_i128);
    assert_eq!(s1_id.sum_char_len, s1.sum_char_len);
    assert_eq!(s1_id.min_i64, s1.min_i64);
    assert_eq!(s1_id.max_i64, s1.max_i64);
    assert_eq!(
        s1_id.min_f64.map(f64::to_bits),
        s1.min_f64.map(f64::to_bits)
    );
    assert_eq!(
        s1_id.max_f64.map(f64::to_bits),
        s1.max_f64.map(f64::to_bits)
    );
    assert_eq!(s1_id.min_str, s1.min_str);
    assert_eq!(s1_id.max_str, s1.max_str);

    let mut id_s1 = id.clone();
    id_s1.merge(&s1);
    assert_eq!(
        id_s1.min_f64.map(f64::to_bits),
        s1.min_f64.map(f64::to_bits)
    );
    assert_eq!(
        id_s1.max_f64.map(f64::to_bits),
        s1.max_f64.map(f64::to_bits)
    );
    assert_eq!(id_s1.min_str, s1.min_str);
    assert_eq!(id_s1.max_str, s1.max_str);

    // Commutativity modulo PG float8 equivalence (including -0.0 vs +0.0 and NaN payloads)
    let mut s12 = s1.clone();
    s12.merge(&s2);
    let mut s21 = s2.clone();
    s21.merge(&s1);
    assert_col_agg_pg_equiv(&s12, &s21);
    assert_eq!(pg_f64_min(-0.0, 0.0), 0.0);
    assert_eq!(
        pg_f64_cmp(pg_f64_max(f64::INFINITY, f64::NAN), f64::NAN),
        Ordering::Equal
    );

    // Associativity: (s1 + s2) + s3 == s1 + (s2 + s3)
    let mut lhs = s1.clone();
    lhs.merge(&s2);
    lhs.merge(&s3);

    let mut s23 = s2.clone();
    s23.merge(&s3);
    let mut rhs = s1.clone();
    rhs.merge(&s23);
    assert_col_agg_pg_equiv(&lhs, &rhs);

    // ColAggExactBits direct merge at u64::MAX identity boundary
    let mut max_cnt = ColAggExactBits::new();
    max_cnt.count = u64::MAX;
    max_cnt.sum_i128 = i128::MIN;
    let empty_bits = ColAggExactBits::new();
    max_cnt.merge(&empty_bits);
    assert_eq!(max_cnt.count, u64::MAX);
    assert_eq!(max_cnt.sum_i128, i128::MIN);
}

#[test]
fn scan_nonempty_varint_equivalence_and_rejection() {
    // 1. Mixed empty, ASCII, 2-byte/4-byte UTF-8, and >128-byte (multi-byte varint) strings
    let long_s = vec![b'x'; 300];
    let rows_data: Vec<&[u8]> = vec![
        b"",
        b"a",
        b"",
        "例え".as_bytes(),
        b"",
        long_s.as_slice(),
        "🚀".as_bytes(),
        b"",
    ];
    let granule = build_varint_utf8_granule(&rows_data);

    let mut fast_out = vec![999u16];
    assert!(scan_nonempty_varint(
        &granule,
        rows_data.len(),
        &mut fast_out
    ));

    let mut offsets = Vec::new();
    let ds = decode_utf8_varint_offsets_u32_into(&granule[1..], rows_data.len(), &mut offsets)
        .expect("full decode should succeed");
    assert!(offsets[rows_data.len()] as usize <= granule[1..].len() - ds);

    let mut expected = vec![999u16];
    for r in 0..rows_data.len() {
        if offsets[r] < offsets[r + 1] {
            expected.push(r as u16);
        }
    }
    assert_eq!(fast_out, expected);

    // 2. Full 8,192-row granule equivalence
    let mut big_strings: Vec<Vec<u8>> = Vec::with_capacity(8192);
    for i in 0..8192 {
        if i % 3 == 0 {
            big_strings.push(Vec::new());
        } else if i % 5 == 0 {
            big_strings.push(vec![b'z'; 140]);
        } else {
            big_strings.push(format!("v{i}").into_bytes());
        }
    }
    let big_refs: Vec<&[u8]> = big_strings.iter().map(Vec::as_slice).collect();
    let big_granule = build_varint_utf8_granule(&big_refs);
    let mut out_8k = Vec::new();
    assert!(scan_nonempty_varint(&big_granule, 8192, &mut out_8k));
    decode_utf8_varint_offsets_u32_into(&big_granule[1..], 8192, &mut offsets).unwrap();
    let expected_8k: Vec<u16> = (0..8192)
        .filter(|&r| offsets[r] < offsets[r + 1])
        .map(|r| r as u16)
        .collect();
    assert_eq!(out_8k, expected_8k);

    // 3. rows == 0 boundary
    let mut out_zero = vec![7u16];
    assert!(scan_nonempty_varint(&[2u8], 0, &mut out_zero));
    assert_eq!(out_zero, vec![7u16]);

    // 4. Rejection & exact rollback of pre-existing elements in `out`
    let pre = vec![11u16, 22u16];
    let mut out_err = pre.clone();

    // Empty slice
    assert!(!scan_nonempty_varint(&[], 0, &mut out_err));
    assert_eq!(out_err, pre);

    // rows > 65_536
    assert!(!scan_nonempty_varint(&[2u8; 70_000], 65_537, &mut out_err));
    assert_eq!(out_err, pre);

    // has_nulls bit set (flags & 1 != 0)
    assert!(!scan_nonempty_varint(&[3u8, 1u8, b'a'], 1, &mut out_err));
    assert_eq!(out_err, pre);

    // legacy offsets bit (flags & 2 == 0)
    assert!(!scan_nonempty_varint(&[0u8, 0, 0, 0, 0], 1, &mut out_err));
    assert_eq!(out_err, pre);

    // Truncated payload after non-empty varint (claims 5 bytes, only 2 bytes follow)
    assert!(!scan_nonempty_varint(
        &[2u8, 1u8, 5u8, b'a', b'b'],
        2,
        &mut out_err
    ));
    assert_eq!(out_err, pre);

    // Single string length > i32::MAX (0x8000_0000 in LEB128 = [0x80, 0x80, 0x80, 0x80, 0x08])
    let mut over_i32 = vec![2u8, 1u8];
    encode_varint_u32(0x8000_0000, &mut over_i32);
    assert!(!scan_nonempty_varint(&over_i32, 2, &mut out_err));
    assert_eq!(out_err, pre);

    // Cumulative total_bytes overflow > u32::MAX across 3 valid <= i32::MAX lengths
    let mut over_u32_total = vec![2u8];
    encode_varint_u32(i32::MAX as u32, &mut over_u32_total);
    encode_varint_u32(i32::MAX as u32, &mut over_u32_total);
    encode_varint_u32(10, &mut over_u32_total);
    assert!(!scan_nonempty_varint(&over_u32_total, 3, &mut out_err));
    assert_eq!(out_err, pre);
}

#[test]
fn rle_run_collapse_and_u32_max_overflow_guard() {
    let keys = vec![
        (10i64, 1i32),
        (10, 1),
        (10, 1),
        (20, -2),
        (10, 1),
        (20, -2),
        (20, -2),
    ];

    // Collapse via verified collapse_rle_runs preserving existing prefix
    let mut collapsed = vec![RleRun {
        k0: 99,
        k1: 99,
        cnt: 5,
    }];
    collapse_rle_runs(&keys, &mut collapsed);
    assert_eq!(
        collapsed,
        vec![
            RleRun {
                k0: 99,
                k1: 99,
                cnt: 5
            },
            RleRun {
                k0: 10,
                k1: 1,
                cnt: 3
            },
            RleRun {
                k0: 20,
                k1: -2,
                cnt: 1
            },
            RleRun {
                k0: 10,
                k1: 1,
                cnt: 1
            },
            RleRun {
                k0: 20,
                k1: -2,
                cnt: 2
            },
        ]
    );

    // Check push_rle_run + flush_rle_run matches naive counts
    let mut pushed = Vec::new();
    let mut prev: Option<RleRun<i64, i32>> = None;
    for &(k0, k1) in &keys {
        push_rle_run(&mut prev, k0, k1, |r| pushed.push(r));
    }
    if let Some(last) = flush_rle_run(&mut prev) {
        pushed.push(last);
    }
    assert!(prev.is_none());
    assert_eq!(pushed, collapsed[1..]);

    // Single-key RleRun<u32, ()> also works generically
    let mut single_runs: Vec<RleRun<u32>> = Vec::new();
    collapse_rle_runs(&[(5u32, ()), (5, ()), (7, ())], &mut single_runs);
    assert_eq!(
        single_runs,
        vec![
            RleRun {
                k0: 5,
                k1: (),
                cnt: 2
            },
            RleRun {
                k0: 7,
                k1: (),
                cnt: 1
            },
        ]
    );

    // u32::MAX - 1 -> u32::MAX increments without flushing;
    // u32::MAX + 1 MUST flush the u32::MAX run and start a fresh cnt = 1 run (no wraparound!).
    let mut sat = Some(RleRun {
        k0: 42i64,
        k1: 7i32,
        cnt: u32::MAX - 1,
    });
    assert_eq!(step_rle_run(&mut sat, 42, 7), None);
    assert_eq!(
        sat,
        Some(RleRun {
            k0: 42,
            k1: 7,
            cnt: u32::MAX
        })
    );
    let flushed = step_rle_run(&mut sat, 42, 7);
    assert_eq!(
        flushed,
        Some(RleRun {
            k0: 42,
            k1: 7,
            cnt: u32::MAX
        })
    );
    assert_eq!(
        sat,
        Some(RleRun {
            k0: 42,
            k1: 7,
            cnt: 1
        })
    );
}

#[test]
fn utf8_char_len_and_ascii_delimiter_field_preservation() {
    let samples = [
        "",
        "hello world",
        "café naïve",
        "日本語テキスト",
        "🚀🔥✨𝄞",
        "mix: ASCII + é + 中 + 🚀!",
    ];
    for s in samples {
        assert_eq!(utf8_char_len(s.as_bytes()), s.chars().count());
    }
    // Non-UTF-8 arbitrary bytes never panic and respect res <= len
    let raw = [0xFFu8, 0x80, 0x81, b'a', 0xC0, 0x80];
    assert!(utf8_char_len(&raw) <= raw.len());

    // ASCII prefix & delimiter helpers preserve valid UTF-8
    assert!(is_ascii_bytes(b"https://www."));
    assert!(!is_ascii_bytes("https://例".as_bytes()));

    // General delimited-field extractor: ^https?://(?:www\.)?([^/]+)/.*$
    let url_prefixes: &[(&[u8], bool)] = &[
        (b"http", false),
        (b"s", true),
        (b"://", false),
        (b"www.", true),
    ];
    let url_utf8 = "https://www.例え.jp/パス/🚀?q=1";
    let host = extract_delimited_field_bytes(url_utf8.as_bytes(), url_prefixes, b'/').unwrap();
    assert_eq!(std::str::from_utf8(host).unwrap(), "例え.jp");

    let url_emoji = "http://🚀.test/a/b";
    assert_eq!(
        std::str::from_utf8(
            extract_delimited_field_bytes(url_emoji.as_bytes(), url_prefixes, b'/').unwrap()
        )
        .unwrap(),
        "🚀.test"
    );

    // Optional prefix consumed before empty capture => returns None (delegate to regex backtracking)
    assert_eq!(
        extract_delimited_field_bytes(b"http://www./path", url_prefixes, b'/'),
        None
    );

    // No optional prefix consumed + empty capture => returns Some(input) unchanged
    let url_empty_host = "http:///path/to/res";
    assert_eq!(
        std::str::from_utf8(
            extract_delimited_field_bytes(url_empty_host.as_bytes(), url_prefixes, b'/').unwrap()
        )
        .unwrap(),
        url_empty_host
    );

    // Non-URL delimited pattern: ^user:(?:admin_)?([^:]+):.*$
    let user_prefixes: &[(&[u8], bool)] = &[(b"user:", false), (b"admin_", true)];
    assert_eq!(
        std::str::from_utf8(
            extract_delimited_field_bytes("user:admin_例え:42".as_bytes(), user_prefixes, b':')
                .unwrap()
        )
        .unwrap(),
        "例え"
    );
    assert_eq!(
        std::str::from_utf8(
            extract_delimited_field_bytes("other:abc:42".as_bytes(), user_prefixes, b':').unwrap()
        )
        .unwrap(),
        "other:abc:42"
    );

    // strip_ascii_prefix rejects non-ASCII prefixes
    assert_eq!(strip_ascii_prefix("éabc".as_bytes(), "é".as_bytes()), None);
    assert_eq!(
        strip_ascii_prefix("https://🚀".as_bytes(), b"https://")
            .map(|b| std::str::from_utf8(b).unwrap()),
        Some("🚀")
    );

    // slice_before_ascii_byte rejects OOB and non-ASCII index inside multibyte scalar
    let emoji = "🚀/ok".as_bytes(); // emoji is 4 bytes, '/' is at index 4
    assert_eq!(slice_before_ascii_byte(emoji, 1), None);
    assert_eq!(slice_before_ascii_byte(emoji, 10), None);
    assert_eq!(
        slice_before_ascii_byte(emoji, 4).map(|b| std::str::from_utf8(b).unwrap()),
        Some("🚀")
    );

    // split_at_ascii_byte rejects delim >= 0x80 and preserves valid UTF-8 on both halves
    assert_eq!(split_at_ascii_byte("aéb".as_bytes(), 0xC3), None);
    let (before, after) = split_at_ascii_byte("例え/パス🚀".as_bytes(), b'/').unwrap();
    assert_eq!(std::str::from_utf8(before).unwrap(), "例え");
    assert_eq!(std::str::from_utf8(after).unwrap(), "パス🚀");
}
