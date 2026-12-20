use lamina_core::agg::{
    accumulate_fixed_zone_map, accumulate_fixed_zone_maps, accumulate_fixed_zone_maps_f64_checked,
    f64_sum_merge, f64_sum_step, pg_f64_max, pg_f64_min, ColAggState,
};
use lamina_core::filter_zm::{may_match_cmp, may_match_neq, CmpOp};
use lamina_core::format::{ColType, BLOOM_BYTES_PER_GRANULE};
use lamina_core::index::{
    pg_f64_cmp, trigram_bloom_bits, trigram_bloom_insert, trigram_bloom_may_contain,
    ColumnZoneMaps, FixedZoneMap, KeyValue, PrimaryKeyIndex, StringZoneMap,
};
use lamina_core::writer_core::{encode_bool_granule, encode_f64_granule, encode_int_granule};
use std::cmp::Ordering;

#[test]
fn zone_map_oob_and_null_count_underflow_guards() {
    let zm = FixedZoneMap {
        null_count: 10,
        min_raw: 5i64.to_le_bytes(),
        max_raw: 20i64.to_le_bytes(),
        sum_raw: 100i128.to_le_bytes(),
    };
    let czm = ColumnZoneMaps::Fixed(vec![zm]);

    // Out-of-bounds granule index must conservatively return true (never panic).
    assert!(czm.may_match_eq(ColType::I64, 1, &KeyValue::I64(999), 8));
    assert!(czm.may_match_range(
        ColType::I64,
        5,
        Some((&KeyValue::I64(100), true)),
        Some((&KeyValue::I64(200), true)),
        8,
    ));
    assert!(may_match_neq(&czm, ColType::I64, 99, &KeyValue::I64(5), 8));
    assert!(may_match_cmp(
        &czm,
        ColType::I64,
        1,
        CmpOp::Gt,
        &KeyValue::I64(999),
        8
    ));

    // null_count >= granule_rows (including > granule_rows and granule_rows == 0)
    // must return false without panicking/underflowing.
    assert!(!czm.may_match_eq(ColType::I64, 0, &KeyValue::I64(10), 10));
    assert!(!czm.may_match_eq(ColType::I64, 0, &KeyValue::I64(10), 8));
    assert!(!czm.may_match_eq(ColType::I64, 0, &KeyValue::I64(10), 0));
    assert!(!czm.may_match_range(ColType::I64, 0, None, None, 8));
    assert!(!may_match_neq(&czm, ColType::I64, 0, &KeyValue::I64(10), 8));
    assert!(!may_match_neq(&czm, ColType::I64, 0, &KeyValue::I64(10), 0));

    // Same for StringZoneMap.
    let szm = StringZoneMap::from_min_max_with_empty(12, false, Some(b"a"), Some(b"z"));
    let sczm = ColumnZoneMaps::Utf8(vec![szm]);
    assert!(sczm.may_match_eq(ColType::Utf8, 2, &KeyValue::Utf8("x".into()), 8));
    assert!(may_match_neq(
        &sczm,
        ColType::Utf8,
        2,
        &KeyValue::Utf8("a".into()),
        8
    ));
    assert!(!sczm.may_match_eq(ColType::Utf8, 0, &KeyValue::Utf8("b".into()), 8));
    assert!(!may_match_neq(
        &sczm,
        ColType::Utf8,
        0,
        &KeyValue::Utf8("a".into()),
        8
    ));

    // accumulate_fixed_zone_map must ignore granules with null_count >= g_rows without underflow.
    let mut st = ColAggState::new();
    accumulate_fixed_zone_map(&mut st, ColType::I64, &zm, 8);
    assert_eq!(st.count, 0);
    assert_eq!(st.sum_i128, 0);
    assert_eq!(st.min_i64, None);
    assert_eq!(st.max_i64, None);
}

#[test]
fn f64_nan_and_signed_zero_zone_map_and_pruning() {
    let mut buf = Vec::new();

    // 1) All-NaN granule (no NULLs), including -NaN payload.
    let neg_nan = f64::from_bits(0xFFF8_0000_0000_0123);
    let (zm_all_nan, has_nulls) = encode_f64_granule(&[f64::NAN, neg_nan], None, &mut buf);
    assert!(!has_nulls);
    assert_eq!(zm_all_nan.null_count, 0);
    assert!(zm_all_nan.f64_has_nan());
    assert!(zm_all_nan.min_f64().is_nan());
    assert!(zm_all_nan.max_f64().is_nan());
    assert!(zm_all_nan.sum_f64().is_nan());

    let czm_all_nan = ColumnZoneMaps::Fixed(vec![zm_all_nan]);
    assert!(czm_all_nan.may_match_eq(ColType::F64, 0, &KeyValue::F64(f64::NAN), 2));
    assert!(czm_all_nan.may_match_eq(ColType::F64, 0, &KeyValue::F64(neg_nan), 2));
    assert!(!czm_all_nan.may_match_eq(ColType::F64, 0, &KeyValue::F64(0.0), 2));
    // Under PostgreSQL ordering NaN > finite, so x > 100.0 must NOT prune all-NaN!
    assert!(czm_all_nan.may_match_range(
        ColType::F64,
        0,
        Some((&KeyValue::F64(100.0), false)),
        None,
        2
    ));
    assert!(may_match_cmp(
        &czm_all_nan,
        ColType::F64,
        0,
        CmpOp::Gt,
        &KeyValue::F64(1e300),
        2
    ));
    // Range check with NaN remains conservative (zero false negatives) when f64_has_nan is set.
    assert!(czm_all_nan.may_match_range(
        ColType::F64,
        0,
        None,
        Some((&KeyValue::F64(100.0), true)),
        2
    ));
    assert!(may_match_neq(
        &czm_all_nan,
        ColType::F64,
        0,
        &KeyValue::F64(f64::NAN),
        2
    ));

    // 2) Mixed NaN + finite granule: tight finite [min, max], f64_has_nan() == true.
    let (zm_mixed, has_nulls) = encode_f64_granule(
        &[-5.0, f64::NAN, 10.0, 0.0],
        Some(&[true, true, true, false]),
        &mut buf,
    );
    assert!(has_nulls);
    assert_eq!(zm_mixed.null_count, 1);
    assert!(zm_mixed.f64_has_nan());
    assert_eq!(zm_mixed.min_f64(), -5.0);
    assert_eq!(zm_mixed.max_f64(), 10.0);
    assert!(zm_mixed.sum_f64().is_nan());

    let czm_mixed = ColumnZoneMaps::Fixed(vec![zm_mixed]);
    // Finite eq outside [-5.0, 10.0] CAN still be pruned!
    assert!(!czm_mixed.may_match_eq(ColType::F64, 0, &KeyValue::F64(50.0), 4));
    assert!(czm_mixed.may_match_eq(ColType::F64, 0, &KeyValue::F64(10.0), 4));
    assert!(czm_mixed.may_match_eq(ColType::F64, 0, &KeyValue::F64(f64::NAN), 4));
    // Range with lower bound >= 50.0 matches NaN (> +Inf in PG)!
    assert!(czm_mixed.may_match_range(
        ColType::F64,
        0,
        Some((&KeyValue::F64(50.0), true)),
        None,
        4
    ));
    // Range with upper bound <= -10.0 stays conservative when f64_has_nan() is set (-NaN < -10 under total_cmp).
    assert!(czm_mixed.may_match_range(
        ColType::F64,
        0,
        None,
        Some((&KeyValue::F64(-10.0), true)),
        4
    ));

    // 3) Signed zero -0.0 and +0.0 soundness under both pg_f64_cmp and total_cmp.
    assert_eq!(pg_f64_cmp(-0.0, 0.0), Ordering::Equal);
    assert_eq!(pg_f64_cmp(f64::INFINITY, f64::NAN), Ordering::Less);
    assert_eq!(pg_f64_cmp(f64::NAN, neg_nan), Ordering::Equal);

    let (zm_neg_zero, _) = encode_f64_granule(&[-0.0], None, &mut buf);
    let czm_nz = ColumnZoneMaps::Fixed(vec![zm_neg_zero]);
    assert!(czm_nz.may_match_eq(ColType::F64, 0, &KeyValue::F64(0.0), 1));
    assert!(czm_nz.may_match_eq(ColType::F64, 0, &KeyValue::F64(-0.0), 1));
    // Under total_cmp(-0.0, 0.0) == Less -> x < +0.0 is conservative true;
    // under both total_cmp and pg_f64_cmp, -0.0 > -0.0 is false;
    // on [+0.0], x > -0.0 stays true because total_cmp(+0.0, -0.0) == Greater.
    assert!(czm_nz.may_match_range(ColType::F64, 0, None, Some((&KeyValue::F64(0.0), false)), 1));
    assert!(!czm_nz.may_match_range(
        ColType::F64,
        0,
        Some((&KeyValue::F64(-0.0), false)),
        None,
        1
    ));
    let (zm_pos_zero, _) = encode_f64_granule(&[0.0], None, &mut buf);
    let czm_pz = ColumnZoneMaps::Fixed(vec![zm_pos_zero]);
    assert!(czm_pz.may_match_range(
        ColType::F64,
        0,
        Some((&KeyValue::F64(-0.0), false)),
        None,
        1
    ));
    // Single constant +0.0 granule querying x != +0.0 can safely prune because both bits and value match.
    assert!(!may_match_neq(
        &czm_pz,
        ColType::F64,
        0,
        &KeyValue::F64(0.0),
        1
    ));
    // Querying x != -0.0 on [+0.0] keeps conservative true because total_cmp(+0.0, -0.0) != Equal.
    assert!(may_match_neq(
        &czm_pz,
        ColType::F64,
        0,
        &KeyValue::F64(-0.0),
        1
    ));

    // 4) [Inf, -Inf] granule without NaN.
    let (zm_inf, _) = encode_f64_granule(&[f64::INFINITY, f64::NEG_INFINITY], None, &mut buf);
    assert!(!zm_inf.f64_has_nan());
    assert_eq!(zm_inf.min_f64(), f64::NEG_INFINITY);
    assert_eq!(zm_inf.max_f64(), f64::INFINITY);
    let czm_inf = ColumnZoneMaps::Fixed(vec![zm_inf]);
    assert!(!czm_inf.may_match_eq(ColType::F64, 0, &KeyValue::F64(f64::NAN), 2));
    assert!(czm_inf.may_match_eq(ColType::F64, 0, &KeyValue::F64(f64::NEG_INFINITY), 2));
}

#[test]
fn string_zone_map_empty_carry_and_corrupt_bounds() {
    let zm = StringZoneMap::from_min_max_with_empty(
        1,
        true,
        Some(b"0123456789abcdef_tail"),
        Some(b"0123456789abcdeg_tail"),
    );
    assert!(zm.has_empty());
    assert_eq!(zm.min_bytes(), b"");
    assert_eq!(
        zm.min_non_empty_bytes(),
        Some(b"0123456789abcdef".as_slice())
    );
    assert!(zm.max_bytes().unwrap() >= b"0123456789abcdeg_tail".as_slice());

    let mut raw = Vec::new();
    zm.write_to(&mut raw);
    let decoded = StringZoneMap::read_from(&raw).unwrap();
    assert_eq!(decoded.null_count, 1);
    assert!(decoded.has_empty());
    assert_eq!(decoded.min_bytes(), b"");
    assert_eq!(decoded.min_non_empty_bytes(), zm.min_non_empty_bytes());
    assert_eq!(decoded.max_bytes(), zm.max_bytes());

    let czm = ColumnZoneMaps::Utf8(vec![decoded]);
    assert!(czm.may_match_eq(ColType::Utf8, 0, &KeyValue::Utf8(String::new()), 4));
    assert!(!czm.may_match_eq(ColType::Utf8, 0, &KeyValue::Utf8("1".into()), 4));
    assert!(czm.may_match_eq(
        ColType::Utf8,
        0,
        &KeyValue::Utf8("0123456789abcdef_mid".into()),
        4
    ));
    let zm_no_empty = StringZoneMap::from_min_max_with_empty(
        0,
        false,
        Some(b"0123456789abcdef_tail"),
        Some(b"0123456789abcdeg_tail"),
    );
    let czm_ne = ColumnZoneMaps::Utf8(vec![zm_no_empty]);
    assert!(!czm_ne.may_match_eq(ColType::Utf8, 0, &KeyValue::Utf8("0".into()), 4));
    assert!(!czm_ne.may_match_eq(ColType::Utf8, 0, &KeyValue::Utf8(String::new()), 4));

    // All-0xFF >16-byte max produces unbounded sentinel (u16::MAX => max_bytes() == None).
    let long_ff = vec![0xFFu8; 20];
    let zm_unbounded =
        StringZoneMap::from_min_max_with_empty(0, false, Some(b"abc"), Some(&long_ff));
    assert_eq!(zm_unbounded.max_bytes(), None);
    let czm_u = ColumnZoneMaps::Utf8(vec![zm_unbounded]);
    assert!(czm_u.may_match_eq(ColType::Utf8, 0, &KeyValue::Utf8("\u{10FFFF}".into()), 2));

    // Corrupt prefix lengths must return Err on decode.
    let mut bad = [0u8; 40];
    bad[4..6].copy_from_slice(&17u16.to_le_bytes());
    assert!(StringZoneMap::read_from(&bad).is_err());
    let mut bad_max = [0u8; 40];
    bad_max[6..8].copy_from_slice(&17u16.to_le_bytes());
    assert!(StringZoneMap::read_from(&bad_max).is_err());
}

#[test]
fn primary_key_index_f64_total_order_and_range_for_prefix() {
    let neg_nan = f64::from_bits(0xFFF8_0000_0000_0001);
    let pos_nan = f64::from_bits(0x7FF8_0000_0000_0001);
    let ordered = [
        KeyValue::F64(neg_nan),
        KeyValue::F64(f64::NEG_INFINITY),
        KeyValue::F64(-1.0),
        KeyValue::F64(-0.0),
        KeyValue::F64(0.0),
        KeyValue::F64(1.0),
        KeyValue::F64(f64::INFINITY),
        KeyValue::F64(pos_nan),
        KeyValue::Null,
    ];
    for i in 0..ordered.len() {
        assert_eq!(ordered[i].cmp_asc_nulls_last(&ordered[i]), Ordering::Equal);
        for j in (i + 1)..ordered.len() {
            assert_eq!(ordered[i].cmp_asc_nulls_last(&ordered[j]), Ordering::Less);
            assert_eq!(
                ordered[j].cmp_asc_nulls_last(&ordered[i]),
                Ordering::Greater
            );
        }
    }

    // Multi-granule duplicate prefix spanning boundary & encoded round-trip.
    let idx = PrimaryKeyIndex {
        key_types: vec![ColType::I32, ColType::F64],
        entries: vec![
            vec![KeyValue::I32(10), KeyValue::F64(-1.0)],
            vec![KeyValue::I32(20), KeyValue::F64(-0.0)],
            vec![KeyValue::I32(20), KeyValue::F64(0.0)],
            vec![KeyValue::I32(20), KeyValue::F64(5.0)],
            vec![KeyValue::I32(30), KeyValue::Null],
        ],
    };
    let decoded = PrimaryKeyIndex::decode(&idx.encode()).unwrap();
    // Rows with counter=20 can exist in granule 0 (tail before granule 1 starts at 20), 1, 2, 3.
    assert_eq!(decoded.range_for_prefix(&[KeyValue::I32(20)]), (0, 4));
    assert_eq!(
        decoded.range_for_prefix(&[KeyValue::I32(20), KeyValue::F64(0.0)]),
        (1, 3)
    );
    assert_eq!(
        decoded.range_for_prefix(&[KeyValue::I32(20), KeyValue::F64(-0.0)]),
        (0, 2)
    );
    assert_eq!(decoded.range_for_prefix(&[KeyValue::I32(5)]), (0, 0));
    assert_eq!(decoded.range_for_prefix(&[KeyValue::I32(99)]), (4, 5));
    assert_eq!(decoded.range_for_prefix(&[]), (0, 5));
    assert_eq!(
        decoded.range_for_prefix(&[KeyValue::I32(20), KeyValue::F64(0.0), KeyValue::I32(1)]),
        (0, 5)
    );

    let empty_idx = PrimaryKeyIndex {
        key_types: vec![ColType::I32],
        entries: vec![],
    };
    assert_eq!(empty_idx.range_for_prefix(&[KeyValue::I32(1)]), (0, 0));
}

#[test]
fn trigram_bloom_filter_adversarial_substrings() {
    let mut bf = [0u8; BLOOM_BYTES_PER_GRANULE];
    let inputs: &[&[u8]] = &[
        b"",
        b"ab",
        b"abc",
        b"hello\x00world\xff\xff\x01crab",
        "path/with/🦀/emoji/and/accents/café/trigrams".as_bytes(),
        &[0x00, 0xFF, 0x00, 0xFF, 0x7F, 0x80],
    ];
    for &s in inputs {
        trigram_bloom_insert(&mut bf, s);
    }
    for &s in inputs {
        assert!(trigram_bloom_may_contain(&bf, s));
        for start in 0..s.len() {
            for end in start..=s.len() {
                assert!(
                    trigram_bloom_may_contain(&bf, &s[start..end]),
                    "false negative on substring {start}..{end}"
                );
            }
        }
    }
    // Short bloom buffer returns conservative true without panicking.
    assert!(trigram_bloom_may_contain(&[0u8; 10], b"abcdef"));
    let (h1, h2) = trigram_bloom_bits(0, 255, 128);
    assert!((h1 >> 3) < BLOOM_BYTES_PER_GRANULE);
    assert!((h2 >> 3) < BLOOM_BYTES_PER_GRANULE);
}

#[test]
fn zone_map_zero_data_read_agg_matches_naive_scan_all_types() {
    let mut buf = Vec::new();
    let granule_rows = 4u32;

    // Multi-granule I64 with partial last granule, all-NULL middle granule, and extreme values.
    let g0 = [Some(i64::MAX), None, Some(i64::MIN), Some(42)];
    let g1 = [None, None, None, None];
    let g2 = [Some(-7), Some(13)]; // partial last granule (total 10 rows)
    let mut entries_i64 = Vec::new();
    for g in [&g0[..], &g1[..], &g2[..]] {
        let vals: Vec<i64> = g.iter().map(|x| x.unwrap_or(0)).collect();
        let valids: Vec<bool> = g.iter().map(|x| x.is_some()).collect();
        let (zm, _) = encode_int_granule(
            &vals,
            Some(&valids),
            |x| *x,
            |x, out| out.extend_from_slice(&x.to_le_bytes()),
            &mut buf,
        );
        entries_i64.push(zm);
    }

    let mut zm_state = ColAggState::new();
    accumulate_fixed_zone_maps(&mut zm_state, ColType::I64, &entries_i64, 10, granule_rows);

    let all_i64: Vec<Option<i64>> = [g0.as_slice(), g1.as_slice(), g2.as_slice()].concat();
    let exp_count = all_i64.iter().filter(|x| x.is_some()).count() as u64;
    let exp_sum: i128 = all_i64.iter().flatten().map(|&x| x as i128).sum();
    let exp_min = all_i64.iter().flatten().copied().min();
    let exp_max = all_i64.iter().flatten().copied().max();
    assert_eq!(zm_state.count, exp_count);
    assert_eq!(zm_state.sum_i128, exp_sum);
    assert_eq!(zm_state.min_i64, exp_min);
    assert_eq!(zm_state.max_i64, exp_max);

    // Bool granules.
    let (bz0, _) = encode_bool_granule(&[false, true, false], Some(&[true, false, true]), &mut buf);
    let (bz1, _) = encode_bool_granule(&[true, false], None, &mut buf);
    let mut bool_st = ColAggState::new();
    accumulate_fixed_zone_maps(&mut bool_st, ColType::Bool, &[bz0, bz1], 5, 3);
    assert_eq!(bool_st.count, 4);
    assert_eq!(bool_st.sum_i128, 1);
    assert_eq!(bool_st.min_i64, Some(0));
    assert_eq!(bool_st.max_i64, Some(1));

    // Multi-granule F64: mixed NaN+finite + all-NULL + all-NaN + [-Inf, +Inf].
    let fg0 = [Some(3.5), Some(f64::NAN), None, Some(-2.0)];
    let fg1 = [None, None, None, None];
    let fg2 = [Some(f64::from_bits(0xFFF8_0000_0000_0001))]; // partial last granule, single -NaN
    let mut entries_f64 = Vec::new();
    for g in [&fg0[..], &fg1[..], &fg2[..]] {
        let vals: Vec<f64> = g.iter().map(|x| x.unwrap_or(0.0)).collect();
        let valids: Vec<bool> = g.iter().map(|x| x.is_some()).collect();
        let (zm, _) = encode_f64_granule(&vals, Some(&valids), &mut buf);
        entries_f64.push(zm);
    }
    let mut f64_st = ColAggState::new();
    accumulate_fixed_zone_maps(&mut f64_st, ColType::F64, &entries_f64, 9, granule_rows);

    let mut naive = ColAggState::new();
    for &v in fg0.iter().chain(fg1.iter()).chain(fg2.iter()).flatten() {
        naive.count += 1;
        naive.sum_f64 += v;
        naive.min_f64 = Some(naive.min_f64.map_or(v, |c| pg_f64_min(c, v)));
        naive.max_f64 = Some(naive.max_f64.map_or(v, |c| pg_f64_max(c, v)));
    }
    assert_eq!(f64_st.count, naive.count);
    assert!(f64_st.sum_f64.is_nan() && naive.sum_f64.is_nan());
    assert_eq!(
        pg_f64_cmp(f64_st.min_f64.unwrap(), naive.min_f64.unwrap()),
        Ordering::Equal
    );
    assert_eq!(
        pg_f64_cmp(f64_st.max_f64.unwrap(), naive.max_f64.unwrap()),
        Ordering::Equal
    );

    // ColAggState::merge consistency on F64 when one side has NaN min/max (all-NaN partition)
    // and the other side has finite min/max.
    let mut p_nan = ColAggState::new();
    accumulate_fixed_zone_maps(&mut p_nan, ColType::F64, &entries_f64[2..3], 1, 4);
    let mut p_fin = ColAggState::new();
    let (zm_fin, _) = encode_f64_granule(&[10.0, -5.0], None, &mut buf);
    accumulate_fixed_zone_maps(&mut p_fin, ColType::F64, &[zm_fin], 2, 4);

    p_nan.merge(&p_fin);
    assert_eq!(p_nan.count, 3);
    assert_eq!(p_nan.min_f64, Some(-5.0));
    assert!(p_nan.max_f64.unwrap().is_nan());
    assert!(p_nan.sum_f64.is_nan());

    // 0-row table produces empty state without panic.
    let mut empty_st = ColAggState::new();
    accumulate_fixed_zone_maps(&mut empty_st, ColType::F64, &[], 0, 1024);
    assert_eq!(empty_st.count, 0);
    assert_eq!(empty_st.min_f64, None);
    assert_eq!(empty_st.max_f64, None);
}

#[test]
fn f64_overflow_not_masked_by_nan() {
    let mut buf = Vec::new();

    // 1) Granule 0 overflows finite -> +Inf; Granule 1 is NaN.
    let (zm_ovf, _) = encode_f64_granule(&[1e308, 1e308], None, &mut buf);
    assert!(zm_ovf.f64_overflow());
    assert!(!zm_ovf.f64_has_nan());

    let (zm_nan, _) = encode_f64_granule(&[f64::NAN], None, &mut buf);
    assert!(!zm_nan.f64_overflow());
    assert!(zm_nan.f64_has_nan());

    let mut st = ColAggState::new();
    let mut ovf = false;
    accumulate_fixed_zone_maps_f64_checked(&mut st, &mut ovf, &[zm_ovf, zm_nan], 3, 2);
    assert!(
        ovf,
        "overflow in granule 0 must not be masked by NaN in granule 1"
    );
    assert!(st.sum_f64.is_nan());

    // 2) Cross-granule finite overflow before NaN granule (neither single granule overflows alone).
    let (zm_a, _) = encode_f64_granule(&[1e308], None, &mut buf);
    let (zm_b, _) = encode_f64_granule(&[1e308], None, &mut buf);
    assert!(!zm_a.f64_overflow());
    assert!(!zm_b.f64_overflow());
    let mut st2 = ColAggState::new();
    let mut ovf2 = false;
    accumulate_fixed_zone_maps_f64_checked(&mut st2, &mut ovf2, &[zm_a, zm_b, zm_nan], 3, 1);
    assert!(
        ovf2,
        "cross-granule finite overflow must not be masked by subsequent NaN"
    );

    // 3) Single granule with overflow BEFORE NaN flags overflow; NaN BEFORE overflow does not.
    let (zm_ovf_first, _) = encode_f64_granule(&[1e308, 1e308, f64::NAN], None, &mut buf);
    assert!(zm_ovf_first.f64_overflow());
    assert!(zm_ovf_first.f64_has_nan());

    let (zm_nan_first, _) = encode_f64_granule(&[f64::NAN, 1e308, 1e308], None, &mut buf);
    assert!(!zm_nan_first.f64_overflow());
    assert!(zm_nan_first.f64_has_nan());

    // 4) Explicit Infinity + finite does not flag overflow.
    let (zm_inf, _) = encode_f64_granule(&[f64::INFINITY, 1e308], None, &mut buf);
    assert!(!zm_inf.f64_overflow());
    let mut st3 = ColAggState::new();
    let mut ovf3 = false;
    accumulate_fixed_zone_maps_f64_checked(&mut st3, &mut ovf3, &[zm_inf], 2, 2);
    assert!(!ovf3);
    assert_eq!(st3.sum_f64, f64::INFINITY);

    // 5) Direct f64_sum_step / f64_sum_merge helpers preserve overflow across NaN.
    let mut s_lhs = 0.0;
    let mut o_lhs = false;
    f64_sum_step(&mut s_lhs, &mut o_lhs, 1e308);
    f64_sum_step(&mut s_lhs, &mut o_lhs, 1e308);
    assert!(o_lhs);
    let mut s_rhs = 0.0;
    let mut o_rhs = false;
    f64_sum_step(&mut s_rhs, &mut o_rhs, f64::NAN);
    assert!(!o_rhs);
    f64_sum_merge(&mut s_lhs, &mut o_lhs, s_rhs, o_rhs);
    assert!(o_lhs);
}
