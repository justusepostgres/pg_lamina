"""Tier 3 (Cross-Feature Pairwise Integration) E2E tests for F1..F13."""
from __future__ import annotations

import datetime as dt
import json
import math
from pathlib import Path
import re
import struct
import tomllib

from . import helpers, oracle
from .isolation import VerusTestContext, sql_literal
from .registry import test_case


# ---------------------------------------------------------------------------
# Helpers local to Tier 3
# ---------------------------------------------------------------------------


def _pg_major() -> str:
    import os

    return os.environ.get("PG_MAJOR", "17").strip() or "17"


def _make_source_table_from_series(
    ctx: VerusTestContext,
    table_name: str,
    ddl_cols: str,
    select_expr: str,
    start_i: int,
    end_i: int,
) -> str:
    q = ctx.qname(table_name)
    ctx.exec_sql(
        f"""
        CREATE TABLE {q} ({ddl_cols});
        INSERT INTO {q}
        SELECT {select_expr}
        FROM generate_series({start_i}, {end_i}) AS g(i);
        """
    )
    return q


def _parse_mark_entries(mrk_bytes: bytes) -> list[dict[str, int]]:
    entry_size = 24
    assert len(mrk_bytes) % entry_size == 0, (
        f"Corrupt .mrk byte length {len(mrk_bytes)} (not divisible by {entry_size})"
    )
    entries: list[dict[str, int]] = []
    for off in range(0, len(mrk_bytes), entry_size):
        block_offset, comp_len, uncomp_len, off_in_block, granule_len = struct.unpack(
            "<QIIII", mrk_bytes[off : off + entry_size]
        )
        entries.append(
            {
                "block_offset": block_offset,
                "compressed_len": comp_len,
                "uncompressed_len": uncomp_len,
                "offset_in_block": off_in_block,
                "granule_len": granule_len,
            }
        )
    return entries


# ===========================================================================
# Tier 3: Cross-Feature Pairwise Integration (15 tests covering F1..F13)
# ===========================================================================


@test_case(
    id="t3_f05_f04_f07_f08_f09_f11_lamina_core_pipeline",
    tier=3,
    feature="F5",
    related_features=("F4", "F7", "F8", "F9", "F11"),
    description="Pure lamina_core end-to-end pipeline: encode -> BlockFraming/MarkEntry -> PK/StringZM/Bloom prune -> varint decode -> ColAggState::merge",
)
def t3_f05_f04_f07_f08_f09_f11_lamina_core_pipeline(ctx: VerusTestContext) -> None:
    rust_src = r"""
use std::collections::BTreeMap;
use lamina_core::agg::{utf8_char_len, ColAggState};
use lamina_core::codec::{
    decode_utf8_varint_offsets, parse_nulls, validate_utf8_segments_i32, NullBitmapBuilder,
};
use lamina_core::filter_zm::may_match_neq;
use lamina_core::format::{ColType, BLOOM_BYTES_PER_GRANULE, MARK_ENTRY_BYTES};
use lamina_core::index::{
    trigram_bloom_may_contain, ColumnZoneMaps, KeyValue, PrimaryKeyIndex,
};
use lamina_core::writer_core::{encode_utf8_plain_granule, BlockFraming};
use lamina_core::format::MarkEntry;

#[test]
fn t3_lamina_core_full_pipeline() {
    let g0_msgs: [Option<&str>; 4] = [
        Some(""),
        Some("alpha_needle_0123456789abcdef"),
        None,
        Some("alpha_tail_0123456789abcdef"),
    ];
    let g1_msgs: [Option<&str>; 2] = [
        Some("zebra_0123456789abcdef"),
        Some("zebra_end_0123456789abcdef"),
    ];

    let mut g0_buf = Vec::new();
    let mut g1_buf = Vec::new();
    let mut valid_buf = Vec::new();
    let mut offs_buf = Vec::new();
    let mut bytes_buf = Vec::new();
    let mut bf0 = [0u8; BLOOM_BYTES_PER_GRANULE];
    let mut bf1 = [0u8; BLOOM_BYTES_PER_GRANULE];

    let (zm0, null_cnt0, _) = encode_utf8_plain_granule(
        g0_msgs.len(),
        |r| g0_msgs[r],
        &mut g0_buf,
        &mut valid_buf,
        &mut offs_buf,
        &mut bytes_buf,
        Some(&mut bf0),
    )
    .unwrap();
    assert_eq!(null_cnt0, 1);

    let (zm1, null_cnt1, _) = encode_utf8_plain_granule(
        g1_msgs.len(),
        |r| g1_msgs[r],
        &mut g1_buf,
        &mut valid_buf,
        &mut offs_buf,
        &mut bytes_buf,
        Some(&mut bf1),
    )
    .unwrap();
    assert_eq!(null_cnt1, 0);

    // Pack through BlockFraming with small target block size to force multi-block flush
    let mut framing = BlockFraming::new(40);
    let mut blocks_by_offset: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
    for payload in [&g0_buf, &g1_buf] {
        if framing.should_flush_before_push(payload.len()) {
            let off = framing.bin_offset();
            let raw = framing.pending_raw().to_vec();
            let len = raw.len();
            blocks_by_offset.insert(off, raw);
            framing.commit_flushed_block(len).unwrap();
        }
        framing.push_granule_to_pending(payload).unwrap();
        if framing.should_flush_after_push() {
            let off = framing.bin_offset();
            let raw = framing.pending_raw().to_vec();
            let len = raw.len();
            blocks_by_offset.insert(off, raw);
            framing.commit_flushed_block(len).unwrap();
        }
    }
    if framing.has_pending() {
        let off = framing.bin_offset();
        let raw = framing.pending_raw().to_vec();
        let len = raw.len();
        blocks_by_offset.insert(off, raw);
        framing.commit_flushed_block(len).unwrap();
    }

    let mrk = framing.mrk_buf();
    assert_eq!(mrk.len(), 2 * MARK_ENTRY_BYTES);
    let mut reconstructed = Vec::new();
    for chunk in mrk.chunks_exact(MARK_ENTRY_BYTES) {
        let m = MarkEntry::read_from(chunk).unwrap();
        assert!(m.offset_in_block + m.granule_len <= m.uncompressed_len);
        let blk = blocks_by_offset.get(&m.block_offset).expect("block_offset present");
        let start = m.offset_in_block as usize;
        let end = start + m.granule_len as usize;
        reconstructed.push(blk[start..end].to_vec());
    }
    assert_eq!(reconstructed[0], g0_buf);
    assert_eq!(reconstructed[1], g1_buf);

    // PrimaryKeyIndex encode/decode + range_for_prefix
    let pk = PrimaryKeyIndex {
        key_types: vec![ColType::I64],
        entries: vec![vec![KeyValue::I64(10)], vec![KeyValue::I64(100)]],
    };
    let pk_dec = PrimaryKeyIndex::decode(&pk.encode()).unwrap();
    assert_eq!(pk_dec.range_for_prefix(&[KeyValue::I64(105)]), (1, 2));
    assert_eq!(pk_dec.range_for_prefix(&[KeyValue::I64(12)]), (0, 1));

    // ColumnZoneMaps serialization/deserialization + StringZoneMap pruning
    let mut mm_bytes = Vec::new();
    zm0.write_to(&mut mm_bytes);
    zm1.write_to(&mut mm_bytes);
    let czm = ColumnZoneMaps::decode(ColType::Utf8, &mm_bytes).unwrap();
    assert!(czm.may_match_eq(ColType::Utf8, 0, &KeyValue::Utf8("".into()), 4));
    assert!(!czm.may_match_eq(ColType::Utf8, 1, &KeyValue::Utf8("".into()), 2));
    assert!(may_match_neq(&czm, ColType::Utf8, 0, &KeyValue::Utf8("".into()), 4));
    assert!(may_match_neq(&czm, ColType::Utf8, 1, &KeyValue::Utf8("".into()), 2));

    // Trigram Bloom filter check
    assert!(trigram_bloom_may_contain(&bf0, b"needle"));
    assert!(!trigram_bloom_may_contain(&bf1, b"needle"));

    // Decode surviving granules -> validate UTF-8 segments -> per-granule ColAggState -> merge
    let granule_rows = [g0_msgs.len(), g1_msgs.len()];
    let total_rows: usize = granule_rows.iter().sum();
    let mut null_builder = NullBitmapBuilder::new(total_rows);
    let mut cursor = 0usize;
    let mut merged = ColAggState::new();
    let mut expected_char_len: i128 = 0;

    for (g, payload) in reconstructed.iter().enumerate() {
        let rows = granule_rows[g];
        let rem = parse_nulls(payload, rows, &mut null_builder, cursor).unwrap();
        let (offs, data_start) = decode_utf8_varint_offsets(rem, rows).unwrap();
        let data = &rem[data_start..];
        validate_utf8_segments_i32(&offs, 0, 0, data).unwrap();

        let mut st_g = ColAggState::new();
        for r in 0..rows {
            if null_builder.is_valid(cursor + r) {
                let s_bytes = &data[offs[r] as usize..offs[r + 1] as usize];
                let s_vec = s_bytes.to_vec();
                st_g.count += 1;
                let clen = utf8_char_len(s_bytes) as i128;
                st_g.sum_char_len += clen;
                expected_char_len += clen;
                if st_g.min_str.as_ref().map_or(true, |cur| &s_vec < cur) {
                    st_g.min_str = Some(s_vec.clone());
                }
                if st_g.max_str.as_ref().map_or(true, |cur| &s_vec > cur) {
                    st_g.max_str = Some(s_vec);
                }
            }
        }
        merged.merge(&st_g);
        cursor += rows;
    }

    assert_eq!(merged.count, 5);
    assert_eq!(merged.sum_char_len, expected_char_len);
    assert_eq!(merged.min_str.as_deref(), Some(b"".as_slice()));
    assert_eq!(
        merged.max_str.as_deref(),
        Some(b"zebra_end_0123456789abcdef".as_slice())
    );
}
"""
    res = helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)
    assert res.ok


@test_case(
    id="t3_f08_f07_f10_f02_pg_multi_granule_composite_pk_zm",
    tier=3,
    feature="F8",
    related_features=("F7", "F10", "F2"),
    description="PG 17 multi-granule composite PK (tenant_id, tag) + StringZoneMap + FixedZoneMap + 0-data-read unfiltered aggs",
)
def t3_f08_f07_f10_f02_pg_multi_granule_composite_pk_zm(ctx: VerusTestContext) -> None:
    src = _make_source_table_from_series(
        ctx,
        "src_pk_zm",
        "tenant_id integer, tag text, val bigint, score double precision",
        """
        ((i - 1) / 2500)::integer,
        CASE
            WHEN i % 29 = 0 THEN NULL
            WHEN i % 23 = 0 THEN ''
            ELSE 't_' || chr(97 + (i % 6)) || '_' || lpad((i % 200)::text, 16, '0')
        END,
        CASE WHEN i % 17 = 0 THEN NULL ELSE (i * 11 - 50000)::bigint END,
        CASE WHEN i % 19 = 0 THEN NULL ELSE ((i % 500) - 250)::double precision * 0.5 END
        """,
        1,
        25_000,
    )
    lname = ctx.lamina_name("pk_zm")
    ctx.exec_sql(
        f"SELECT lamina.convert_table_sorted({sql_literal(src)}::regclass, {sql_literal(lname)}, ARRAY['tenant_id', 'tag']);"
    )

    parts = helpers.get_parts(ctx.cfg, lname)
    assert len(parts) == 1, parts
    assert parts[0]["granule_count"] == 4, parts[0]
    pdir = helpers.resolve_part_dir(ctx.cfg, parts[0]["rel_path"])
    pinfo = helpers.inspect_part_dir(pdir)
    assert pinfo["has_primary_idx"] is True, pinfo
    for col_i in range(4):
        assert f"col_{col_i}.mm" in pinfo["file_sizes"], pinfo["file_sizes"]

    queries = [
        (
            f"SELECT count(*) AS n, sum(val) AS sv, min(score) AS mns, max(score) AS mxs "
            f"FROM {lname} WHERE tenant_id = 4 AND tag >= 't_b' AND tag <= 't_d' AND val >= 0",
            ("n", "sv"),
            ("mns", "mxs"),
        ),
        (
            f"SELECT count(*) AS n, count(val) AS cv FROM {lname} WHERE tenant_id = 7 AND tag = ''",
            ("n", "cv"),
            (),
        ),
        (
            f"SELECT count(*) AS n, count(val) AS cv, min(val) AS mnv, max(val) AS mxv, "
            f"sum(val) AS sv, avg(val) AS av, min(score) AS mns, max(score) AS mxs FROM {lname}",
            ("n", "cv", "mnv", "mxv", "sv"),
            ("av", "mns", "mxs"),
        ),
    ]
    for q_lamina, int_cols, float_cols in queries:
        prof = oracle.profile_lamina(ctx.cfg, q_lamina, schema=ctx.schema_name)
        assert prof.get("engine") == "native_v2", prof
        oracle.assert_lamina_matches_oracle(
            ctx.cfg,
            q_lamina,
            q_lamina.replace(lname, src),
            schema=ctx.schema_name,
            int_cols=int_cols,
            float_cols=float_cols,
            context=q_lamina,
        )


@test_case(
    id="t3_f13_f07_f08_f11_f02_pg_multipart_lifecycle_parallel",
    tier=3,
    feature="F13",
    related_features=("F7", "F8", "F11", "F2"),
    description="PG 17 convert_sorted -> insert+reconcile -> update/delete+reconcile -> append_table -> compact_table with workers=1 vs 4",
)
def t3_f13_f07_f08_f11_f02_pg_multipart_lifecycle_parallel(ctx: VerusTestContext) -> None:
    src = _make_source_table_from_series(
        ctx,
        "src_life",
        "k integer, tag text, v bigint",
        "(i % 12)::integer, 'tag_' || chr(97 + (i % 16)) || '_' || (i % 100)::text, (i * 3)::bigint",
        1,
        20_000,
    )
    lname = ctx.lamina_name("life")
    ctx.exec_sql(
        f"SELECT lamina.convert_table_sorted({sql_literal(src)}::regclass, {sql_literal(lname)}, ARRAY['k', 'tag']);"
    )

    # Step A: INSERT 3,000 rows -> reconcile_table (incremental Part 1)
    ctx.exec_sql(
        f"""
        INSERT INTO {src}
        SELECT (i % 12)::integer, 'tag_' || chr(97 + (i % 16)) || '_' || (i % 100)::text, (i * 3)::bigint
        FROM generate_series(20001, 23000) AS g(i);
        SELECT lamina.reconcile_table({sql_literal(lname)});
        """
    )
    parts_a = helpers.get_parts(ctx.cfg, lname)
    assert len(parts_a) == 2, parts_a

    # Step B: UPDATE + DELETE -> reconcile_table (FullRebuild -> single new part)
    ctx.exec_sql(
        f"""
        UPDATE {src} SET v = v + 100 WHERE k = 3;
        DELETE FROM {src} WHERE k = 9;
        SELECT lamina.reconcile_table({sql_literal(lname)});
        """
    )
    parts_b = helpers.get_parts(ctx.cfg, lname)
    assert len(parts_b) == 1, parts_b
    max_part_b = parts_b[0]["part_id"]
    assert max_part_b > max(p["part_id"] for p in parts_a), (parts_a, parts_b)

    # Step C: append_table from stg (with identical stg_copy for PG oracle)
    stg = _make_source_table_from_series(
        ctx,
        "stg_life",
        "k integer, tag text, v bigint",
        "(i % 12)::integer, 'tag_' || chr(97 + (i % 16)) || '_' || (i % 100)::text, (i * 5)::bigint",
        1,
        4_000,
    )
    stg_copy = _make_source_table_from_series(
        ctx,
        "stg_life_copy",
        "k integer, tag text, v bigint",
        "(i % 12)::integer, 'tag_' || chr(97 + (i % 16)) || '_' || (i % 100)::text, (i * 5)::bigint",
        1,
        4_000,
    )
    ctx.exec_sql(f"SELECT lamina.append_table({sql_literal(stg)}::regclass, {sql_literal(lname)}, 'drop');")
    parts_c = helpers.get_parts(ctx.cfg, lname)
    assert len(parts_c) == 2, parts_c

    agg_sql = (
        f"SELECT k, count(*) AS cnt, sum(v) AS sm, min(v) AS mn, max(v) AS mx "
        f"FROM {lname} WHERE k = 5 AND tag >= 'tag_a' AND tag <= 'tag_m' "
        f"GROUP BY k HAVING count(*) > 5 ORDER BY k"
    )
    oracle_union_sql = (
        f"SELECT k, count(*) AS cnt, sum(v) AS sm, min(v) AS mn, max(v) AS mx "
        f"FROM (SELECT * FROM {src} UNION ALL SELECT * FROM {stg_copy}) AS u "
        f"WHERE k = 5 AND tag >= 'tag_a' AND tag <= 'tag_m' "
        f"GROUP BY k HAVING count(*) > 5 ORDER BY k"
    )

    for workers in (1, 4):
        with ctx.open_session() as sess:
            sess.execute(f"SET lamina.query_workers = {workers};")
            prof = oracle.profile_lamina(sess, agg_sql)
            assert prof.get("engine") == "native_v2", prof
            oracle.assert_lamina_matches_oracle(
                sess,
                agg_sql,
                oracle_union_sql,
                ordered=True,
                int_cols=("k", "cnt", "sm", "mn", "mx"),
                context=f"multipart_workers_{workers}",
            )

    # Step D: compact_table rebuilds source_table heap (`src`) and preserves appended part
    ctx.exec_sql(f"SELECT lamina.compact_table({sql_literal(lname)});")
    meta = helpers.get_table_meta(ctx.cfg, lname)
    assert meta is not None
    parts_d = helpers.get_parts(ctx.cfg, lname)
    assert len(parts_d) == 2, parts_d
    assert max(p["part_id"] for p in parts_d) > max(p["part_id"] for p in parts_c), (parts_c, parts_d)
    assert sorted(helpers.list_on_disk_part_ids(ctx.cfg, meta["id"])) == sorted(
        p["part_id"] for p in parts_d
    )

    with ctx.open_session() as sess:
        sess.execute("SET lamina.query_workers = 4;")
        prof = oracle.profile_lamina(sess, agg_sql)
        assert prof.get("engine") == "native_v2", prof
        oracle.assert_lamina_matches_oracle(
            sess,
            agg_sql,
            oracle_union_sql,
            ordered=True,
            int_cols=("k", "cnt", "sm", "mn", "mx"),
            context="post_compact_src",
        )


@test_case(
    id="t3_f09_f07_f12_f11_f04_pg_wide_plain_bloom_nonempty_avg_len",
    tier=3,
    feature="F9",
    related_features=("F7", "F12", "F11", "F4"),
    description="PG 17 null-free >=66k distinct >=16B Plain UTF-8 (.bf + .lbin): Trigram Bloom + StringZM + scan_nonempty + avg(char/octet_length)",
)
def t3_f09_f07_f12_f11_f04_pg_wide_plain_bloom_nonempty_avg_len(ctx: VerusTestContext) -> None:
    src = _make_source_table_from_series(
        ctx,
        "src_wide_bf",
        "id bigint, s text",
        """
        i::bigint,
        CASE
            WHEN i % 20 = 0 THEN ''
            ELSE 'https://cdn.lamina.db/bucket-' || (i % 100)::text || '/obj-' || lpad(i::text, 12, '0') || '-αβγ'
        END
        """,
        1,
        70_000,
    )
    lname = ctx.lamina_name("wide_bf")
    ctx.exec_sql(
        f"SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});"
    )

    parts = helpers.get_parts(ctx.cfg, lname)
    assert len(parts) == 1, parts
    pinfo = helpers.inspect_part_dir(helpers.resolve_part_dir(ctx.cfg, parts[0]["rel_path"]))
    col1_meta = pinfo["meta"]["columns"][1]
    assert col1_meta["encoding"] == "Plain", col1_meta
    assert "col_1.bf" in pinfo["file_sizes"], pinfo["file_sizes"]
    assert "col_1.lbin" in pinfo["file_sizes"], pinfo["file_sizes"]

    queries = [
        (
            f"SELECT count(*) AS cnt, avg(char_length(s)) AS avg_ch, avg(octet_length(s)) AS avg_oct "
            f"FROM {lname} WHERE s LIKE '%bucket-42%' AND s <> ''",
            ("cnt",),
            ("avg_ch", "avg_oct"),
        ),
        (
            f"SELECT count(*) AS cnt FROM {lname} "
            f"WHERE s LIKE '%-αβγ' AND s >= 'https://cdn.lamina.db/bucket-5'",
            ("cnt",),
            (),
        ),
        (
            f"SELECT count(*) AS cnt FROM {lname} WHERE s <> ''",
            ("cnt",),
            (),
        ),
    ]
    with ctx.open_session() as sess:
        sess.execute("SET lamina.query_workers = 4;")
        for q_lamina, int_cols, float_cols in queries:
            prof = oracle.profile_lamina(sess, q_lamina)
            assert prof.get("engine") == "native_v2", prof
            oracle.assert_lamina_matches_oracle(
                sess,
                q_lamina,
                q_lamina.replace(lname, src),
                int_cols=int_cols,
                float_cols=float_cols,
                context=q_lamina,
            )


@test_case(
    id="t3_f12_f11_f05_f04_pg_empty_run16_multiblock_varint",
    tier=3,
    feature="F12",
    related_features=("F11", "F5", "F4"),
    description="PG 17 EmptyRun16 ('' runs spanning granule boundary) + multi-block >=128B 2-byte LEB128 varints + MarkEntry audit",
)
def t3_f12_f11_f05_f04_pg_empty_run16_multiblock_varint(ctx: VerusTestContext) -> None:
    src = _make_source_table_from_series(
        ctx,
        "src_rle_mb",
        "k0 bigint, ts timestamp, s text",
        """
        CASE
            WHEN i BETWEEN 8180 AND 8210 OR i BETWEEN 16375 AND 16395 THEN 77::bigint
            ELSE ((i - 1) / 400)::bigint
        END,
        CASE
            WHEN i BETWEEN 8180 AND 8210 OR i BETWEEN 16375 AND 16395 THEN '2026-06-01 00:15:00'::timestamp
            ELSE '2026-06-01 00:00:00'::timestamp + ((i % 4) || ' minutes')::interval
        END,
        CASE
            WHEN i BETWEEN 8180 AND 8210 OR i BETWEEN 16375 AND 16395 OR i % 5 = 0 THEN ''
            ELSE repeat('x', 130) || '_' || i::text
        END
        """,
        1,
        26_000,
    )
    lname = ctx.lamina_name("rle_mb")
    ctx.exec_sql(
        f"SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});"
    )

    parts = helpers.get_parts(ctx.cfg, lname)
    assert len(parts) == 1, parts
    pdir = helpers.resolve_part_dir(ctx.cfg, parts[0]["rel_path"])
    mrk_bytes = helpers.read_part_member(pdir, "col_2.mrk")
    marks = _parse_mark_entries(mrk_bytes)
    assert len(marks) == 4, marks
    distinct_blocks = {m["block_offset"] for m in marks}
    assert len(distinct_blocks) >= 2, f"Expected multi-block col_2.mrk, got {marks}"
    for m in marks:
        assert m["offset_in_block"] + m["granule_len"] <= m["uncompressed_len"], m

    q18_sql = (
        f"SELECT k0, EXTRACT(MINUTE FROM ts) AS m, s, count(*) AS cnt "
        f"FROM {lname} GROUP BY k0, EXTRACT(MINUTE FROM ts), s "
        f"ORDER BY cnt DESC, k0 ASC, m ASC, s ASC LIMIT 30"
    )
    nonempty_sql = f"SELECT count(*) AS cnt FROM {lname} WHERE s <> ''"

    with ctx.open_session() as sess:
        sess.execute("SET lamina.query_workers = 4;")
        prof1 = oracle.profile_lamina(sess, q18_sql)
        assert prof1.get("engine") == "native_v2", prof1
        oracle.assert_lamina_matches_oracle(
            sess,
            q18_sql,
            q18_sql.replace(lname, src),
            ordered=True,
            int_cols=("k0", "m", "cnt"),
            context="empty_run16_multiblock",
        )
        prof2 = oracle.profile_lamina(sess, nonempty_sql)
        assert prof2.get("engine") == "native_v2", prof2
        oracle.assert_lamina_matches_oracle(
            sess,
            nonempty_sql,
            nonempty_sql.replace(lname, src),
            int_cols=("cnt",),
            context="nonempty_multiblock",
        )


@test_case(
    id="t3_f13_f02_f06_f07_f08_pg_parquet_sorted_pk_zm_profile",
    tier=3,
    feature="F13",
    related_features=("F2", "F6", "F7", "F8"),
    description="PG 17 ingest_parquet with sort_keys -> primary.idx + .mm inspection + composite PK/StringZM queries",
)
def t3_f13_f02_f06_f07_f08_pg_parquet_sorted_pk_zm_profile(ctx: VerusTestContext) -> None:
    n = 20_000
    base_dt = dt.datetime(2026, 6, 1, 0, 0, 0)
    grps: list[int] = []
    tags: list[str | None] = []
    tss: list[dt.datetime] = []
    vals: list[float | None] = []

    for i in range(n):
        # Deliberately unsorted order in input Parquet
        g = (i * 7) % 20
        grps.append(g)
        if i % 37 == 0:
            tags.append(None)
        elif i % 29 == 0:
            tags.append("")
        else:
            tags.append(f"t_{i % 3}")
        tss.append(base_dt + dt.timedelta(seconds=i))
        vals.append(None if i % 23 == 0 else (i % 100) * 0.25)

    tmp = ctx.make_tmp_dir("pq_sorted")
    pq_path = helpers.write_parquet_file(
        tmp / "unsorted.parquet",
        [
            ("grp", "i32", grps),
            ("tag", "utf8", tags),
            ("ts", "timestamp", tss),
            ("val", "f64", vals),
        ],
        row_group_size=6500,
    )
    lname = ctx.lamina_name("pq_sorted")
    ctx.exec_sql(
        f"SELECT lamina.ingest_parquet({sql_literal(str(pq_path))}, {sql_literal(lname)}, ARRAY['grp', 'tag'], NULL);"
    )

    parts = helpers.get_parts(ctx.cfg, lname)
    assert len(parts) == 1, parts
    gcount = parts[0]["granule_count"]
    assert gcount == 3, parts[0]
    pdir = helpers.resolve_part_dir(ctx.cfg, parts[0]["rel_path"])
    pinfo = helpers.inspect_part_dir(pdir)
    assert pinfo["has_primary_idx"] is True, pinfo

    for col_idx, ct in ((0, "i64"), (1, "utf8"), (3, "f64")):
        mm_path = pdir / f"col_{col_idx}.mm"
        assert len(helpers.read_part_member(pdir, mm_path.name)) > 0, f"Missing {mm_path}"
        entries = helpers.read_zone_map_entries(mm_path, ct)
        assert len(entries) == gcount, (col_idx, len(entries), gcount)

    # Exact Python ground truth
    matching_g12_t1 = [
        v for g, t, v in zip(grps, tags, vals) if g == 12 and t == "t_1"
    ]
    cnt_g12_t1 = len(matching_g12_t1)
    assert cnt_g12_t1 > 0
    nonnull_g12_t1 = [v for v in matching_g12_t1 if v is not None]
    sum_g12_t1 = sum(nonnull_g12_t1) if nonnull_g12_t1 else None
    cnt_range = sum(1 for t in tags if t is not None and "t_0" <= t <= "t_2")
    cnt_empty = sum(1 for t in tags if t == "")
    cnt_null = sum(1 for t in tags if t is None)

    checks = [
        (
            f"SELECT count(*) AS n, sum(val) AS sv FROM {lname} WHERE grp = 12 AND tag = 't_1'",
            [{"n": cnt_g12_t1, **({"sv": sum_g12_t1} if sum_g12_t1 is not None else {})}],
            ("n",),
            ("sv",),
        ),
        (
            f"SELECT count(*) AS n FROM {lname} WHERE tag BETWEEN 't_0' AND 't_2'",
            [{"n": cnt_range}],
            ("n",),
            (),
        ),
        (
            f"SELECT count(*) AS n FROM {lname} WHERE tag = ''",
            [{"n": cnt_empty}],
            ("n",),
            (),
        ),
        (
            f"SELECT count(*) AS n FROM {lname} WHERE tag IS NULL",
            [{"n": cnt_null}],
            ("n",),
            (),
        ),
    ]
    for q_sql, expected, int_cols, float_cols in checks:
        prof = oracle.profile_lamina(ctx.cfg, q_sql, schema=ctx.schema_name)
        assert prof.get("engine") == "native_v2", prof
        actual = oracle.query_lamina(ctx.cfg, q_sql, schema=ctx.schema_name)
        oracle.compare_results(
            actual,
            expected,
            int_cols=int_cols,
            float_cols=float_cols,
            context=q_sql,
        )


@test_case(
    id="t3_f10_f05_f11_f02_pg_f64_nan_null_zero_filtered_unfiltered",
    tier=3,
    feature="F10",
    related_features=("F5", "F11", "F2"),
    description="PG 17 4-granule F64 (all-NaN, all-0.0/-0.0, all-NULL, mixed NaN/±Inf/NULL): .mm/.mrk inspection + filtered & 0-data-read aggs",
)
def t3_f10_f05_f11_f02_pg_f64_nan_null_zero_filtered_unfiltered(ctx: VerusTestContext) -> None:
    src = _make_source_table_from_series(
        ctx,
        "src_f64_edge",
        "id int, f double precision",
        """
        i,
        CASE
            WHEN i <= 8192 THEN 'NaN'::float8
            WHEN i <= 16384 THEN (CASE WHEN i % 2 = 0 THEN 0.0::float8 ELSE (-0.0)::float8 END)
            WHEN i <= 24576 THEN NULL::float8
            ELSE (CASE i % 6
                WHEN 0 THEN -12.5::float8
                WHEN 1 THEN 42.25::float8
                WHEN 2 THEN 'NaN'::float8
                WHEN 3 THEN '-Infinity'::float8
                WHEN 4 THEN 'Infinity'::float8
                ELSE NULL::float8
            END)
        END
        """,
        1,
        32_768,
    )
    lname = ctx.lamina_name("f64_edge")
    ctx.exec_sql(
        f"SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});"
    )

    parts = helpers.get_parts(ctx.cfg, lname)
    assert len(parts) == 1, parts
    pdir = helpers.resolve_part_dir(ctx.cfg, parts[0]["rel_path"])
    entries = helpers.read_zone_map_entries(pdir / "col_1.mm", "f64")
    assert len(entries) == 4, entries
    # G0: 100% NaN, 0 NULLs
    assert entries[0]["null_count"] == 0, entries[0]
    assert math.isnan(entries[0]["min"]) and math.isnan(entries[0]["max"]) and math.isnan(entries[0]["sum"]), entries[0]
    # G1: 100% +/-0.0, 0 NULLs
    assert entries[1]["null_count"] == 0, entries[1]
    assert entries[1]["min"] == 0.0 and entries[1]["max"] == 0.0 and entries[1]["sum"] == 0.0, entries[1]
    # G2: 100% NULL
    assert entries[2]["null_count"] == 8192, entries[2]

    marks = _parse_mark_entries(helpers.read_part_member(pdir, "col_1.mrk"))
    assert len(marks) == 4, marks
    for m in marks:
        assert m["offset_in_block"] + m["granule_len"] <= m["uncompressed_len"], m

    queries = [
        f"SELECT count(*) AS n, count(f) AS cf, min(f) AS mn, max(f) AS mx, sum(f) AS sm FROM {lname}",
        f"SELECT count(*) AS n, count(f) AS cf, min(f) AS mn, max(f) AS mx, sum(f) AS sm FROM {lname} WHERE f <> 0.0",
        f"SELECT count(*) AS n, count(f) AS cf, min(f) AS mn, max(f) AS mx, sum(f) AS sm FROM {lname} WHERE f > 0.0",
        f"SELECT count(*) AS n, count(f) AS cf, min(f) AS mn, max(f) AS mx FROM {lname} WHERE f IS NOT NULL",
    ]
    for workers in (1, 4):
        with ctx.open_session() as sess:
            sess.execute(f"SET lamina.query_workers = {workers};")
            for q_sql in queries:
                prof = oracle.profile_lamina(sess, q_sql)
                assert prof.get("engine") == "native_v2", prof
                oracle.assert_lamina_matches_oracle(
                    sess,
                    q_sql,
                    q_sql.replace(lname, src),
                    int_cols=("n", "cf"),
                    float_cols=("mn", "mx", "sm"),
                    context=f"f64_w{workers}: {q_sql}",
                )


@test_case(
    id="t3_f12_f04_f07_f11_pg_regexp_replace_dict_utf8_having_order",
    tier=3,
    feature="F12",
    related_features=("F4", "F7", "F11"),
    description="PG 17 DictU16 multibyte UTF-8 REGEXP_REPLACE + StringZM filter + GROUP BY HAVING ORDER BY LIMIT",
)
def t3_f12_f04_f07_f11_pg_regexp_replace_dict_utf8_having_order(ctx: VerusTestContext) -> None:
    src = _make_source_table_from_series(
        ctx,
        "src_rx_dict",
        "id bigint, s text, v bigint",
        """
        i::bigint,
        CASE
            WHEN i % 41 = 0 THEN NULL
            WHEN i % 31 = 0 THEN ''
            ELSE 'dept:αβγ_🚀_' || (i % 40)::text || ':team_' || (i % 3)::text
        END,
        (i * 7)::bigint
        """,
        1,
        20_000,
    )
    lname = ctx.lamina_name("rx_dict")
    ctx.exec_sql(
        f"SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});"
    )

    parts = helpers.get_parts(ctx.cfg, lname)
    assert len(parts) == 1, parts
    pinfo = helpers.inspect_part_dir(helpers.resolve_part_dir(ctx.cfg, parts[0]["rel_path"]))
    assert pinfo["meta"]["columns"][1]["encoding"] == "DictU16", pinfo["meta"]["columns"][1]
    assert "col_1.dict" in pinfo["file_sizes"], pinfo["file_sizes"]

    q_sql = (
        f"SELECT REGEXP_REPLACE(s, '^dept:([^:]+):.*$', '\\1') AS dept, "
        f"count(*) AS cnt, min(v) AS mn, max(v) AS mx, avg(octet_length(s)) AS av_oct "
        f"FROM {lname} WHERE s >= 'dept:' AND s <> '' "
        f"GROUP BY dept HAVING count(*) > 50 ORDER BY dept ASC LIMIT 15"
    )
    with ctx.open_session() as sess:
        sess.execute("SET lamina.query_workers = 4;")
        prof = oracle.profile_lamina(sess, q_sql)
        assert prof.get("engine") == "native_v2", prof
        oracle.assert_lamina_matches_oracle(
            sess,
            q_sql,
            q_sql.replace(lname, src),
            ordered=True,
            int_cols=("cnt", "mn", "mx"),
            float_cols=("av_oct",),
            context="regexp_replace_dict_utf8",
        )


@test_case(
    id="t3_f01_f02_f03_toolchain_rustc_and_verus_consistency",
    tier=3,
    feature="F1",
    related_features=("F2", "F3"),
    description="Standalone lamina_core tests + pg_lamina pg17 cargo tests + vstd/Verus pin consistency + scripts/verify-verus.sh",
)
def t3_f01_f02_f03_toolchain_rustc_and_verus_consistency(ctx: VerusTestContext) -> None:
    root = helpers.repo_root()
    target_dir = helpers.e2e_tmp_root() / "target"

    res_core = helpers.run_cargo_local(
        ["test", "-p", "lamina_core", "--no-default-features", "--locked"],
        env={"CARGO_TARGET_DIR": str(target_dir)},
    )
    assert res_core.ok

    pg_feat = f"pg{_pg_major()}"
    res_lib = helpers.run_cargo_local(
        ["test", "--lib", "--locked", "--no-default-features", "--features", pg_feat],
        env={"CARGO_TARGET_DIR": str(target_dir)},
    )
    assert res_lib.ok

    core_toml = tomllib.loads((root / "crates" / "lamina_core" / "Cargo.toml").read_text(encoding="utf-8"))
    assert core_toml["dependencies"]["vstd"] == "=0.0.0-2026-12-13-1030", core_toml
    vscript = (root / "scripts" / "verify-verus.sh").read_text(encoding="utf-8")
    ci_yml = (root / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert 'VERUS_VERSION="0.2026.12.13.c2ee748"' in vscript
    assert 'REQUIRED_RUST="1.100.1"' in vscript
    assert "0.2026.12.13.c2ee748" in ci_yml
    assert "1.100.1" in ci_yml

    res_verus = helpers.run_verify_verus(check=False)
    combined = res_verus.stdout + "\n" + res_verus.stderr
    assert res_verus.returncode == 0, f"verify-verus.sh failed (rc={res_verus.returncode}):\n{combined}"
    assert "0 errors" in combined, combined


@test_case(
    id="t3_f06_f04_f05_f07_f10_lamina_core_framing_zm_pk_roundtrip",
    tier=3,
    feature="F6",
    related_features=("F4", "F5", "F7", "F10"),
    description="Pure lamina_core roundtrip: i64/f64(all-NaN,mixed)/utf8(0xFF) encode -> BlockFraming -> ColumnZoneMaps -> PrimaryKeyIndex (all 8 ColTypes + NaN)",
)
def t3_f06_f04_f05_f07_f10_lamina_core_framing_zm_pk_roundtrip(ctx: VerusTestContext) -> None:
    rust_src = r"""
use std::collections::BTreeMap;
use lamina_core::codec::{
    decode_utf8_varint_offsets, parse_nulls, validate_utf8_offsets_i32, NullBitmapBuilder,
};
use lamina_core::format::{ColType, MarkEntry, MARK_ENTRY_BYTES};
use lamina_core::index::{ColumnZoneMaps, KeyValue, PrimaryKeyIndex};
use lamina_core::writer_core::{
    encode_f64_granule, encode_int_granule, encode_utf8_plain_granule, BlockFraming,
};

#[test]
fn t3_framing_zm_pk_roundtrip() {
    let i0 = [10i64, -20, 30, 0];
    let v_i0 = [true, true, false, true];
    let i1 = [100i64, 200];
    let mut g_i0 = Vec::new();
    let mut g_i1 = Vec::new();
    let (iz0, _) = encode_int_granule(&i0, Some(&v_i0), |&x| x, |x, b| b.extend_from_slice(&x.to_le_bytes()), &mut g_i0);
    let (iz1, _) = encode_int_granule(&i1, None, |&x| x, |x, b| b.extend_from_slice(&x.to_le_bytes()), &mut g_i1);

    let f0 = [f64::NAN, f64::from_bits(0x7FF8_0000_0000_0123)];
    let f1 = [-0.0f64, 0.0f64, f64::NEG_INFINITY, f64::INFINITY, f64::NAN];
    let v_f1 = [true, true, false, true, true];
    let mut g_f0 = Vec::new();
    let mut g_f1 = Vec::new();
    let (fz0, _) = encode_f64_granule(&f0, None, &mut g_f0);
    let (fz1, _) = encode_f64_granule(&f1, Some(&v_f1), &mut g_f1);

    let s0_raw = [Some(""), None, Some("prefix_0123456789_beyond_16")];
    let s1_raw = [Some("zzzz_prefix_0123456789_more"), Some("ω_tail")];
    let mut g_s0 = Vec::new();
    let mut g_s1 = Vec::new();
    let mut valid_buf = Vec::new();
    let mut offs_buf = Vec::new();
    let mut bytes_buf = Vec::new();
    let (sz0, _, _) = encode_utf8_plain_granule(s0_raw.len(), |r| s0_raw[r], &mut g_s0, &mut valid_buf, &mut offs_buf, &mut bytes_buf, None).unwrap();
    let (sz1, _, _) = encode_utf8_plain_granule(s1_raw.len(), |r| s1_raw[r], &mut g_s1, &mut valid_buf, &mut offs_buf, &mut bytes_buf, None).unwrap();

    // Frame all 6 payloads through BlockFraming::new(64)
    let mut framing = BlockFraming::new(64);
    let mut blocks: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
    let payloads = [&g_i0, &g_i1, &g_f0, &g_f1, &g_s0, &g_s1];
    for p in payloads {
        if framing.should_flush_before_push(p.len()) {
            let off = framing.bin_offset();
            let raw = framing.pending_raw().to_vec();
            let len = raw.len();
            blocks.insert(off, raw);
            framing.commit_flushed_block(len).unwrap();
        }
        framing.push_granule_to_pending(p).unwrap();
        if framing.should_flush_after_push() {
            let off = framing.bin_offset();
            let raw = framing.pending_raw().to_vec();
            let len = raw.len();
            blocks.insert(off, raw);
            framing.commit_flushed_block(len).unwrap();
        }
    }
    if framing.has_pending() {
        let off = framing.bin_offset();
        let raw = framing.pending_raw().to_vec();
        let len = raw.len();
        blocks.insert(off, raw);
        framing.commit_flushed_block(len).unwrap();
    }

    let mrk = framing.mrk_buf();
    assert_eq!(mrk.len(), 6 * MARK_ENTRY_BYTES);
    let mut unpacked = Vec::new();
    for (idx, chunk) in mrk.chunks_exact(MARK_ENTRY_BYTES).enumerate() {
        let m = MarkEntry::read_from(chunk).unwrap();
        assert!(m.offset_in_block + m.granule_len <= m.uncompressed_len);
        let blk = blocks.get(&m.block_offset).unwrap();
        let slice = blk[m.offset_in_block as usize..(m.offset_in_block + m.granule_len) as usize].to_vec();
        assert_eq!(&slice, payloads[idx]);
        unpacked.push(slice);
    }

    // Parse utf8 granules back out with parse_nulls + decode_utf8_varint_offsets + validate_utf8_offsets_i32
    let mut nb = NullBitmapBuilder::new(5);
    let rem0 = parse_nulls(&unpacked[4], 3, &mut nb, 0).unwrap();
    let (o0, d0) = decode_utf8_varint_offsets(rem0, 3).unwrap();
    validate_utf8_offsets_i32(&o0, 3, rem0.len() - d0).unwrap();
    assert!(nb.is_valid(0) && !nb.is_valid(1) && nb.is_valid(2));

    let rem1 = parse_nulls(&unpacked[5], 2, &mut nb, 3).unwrap();
    let (o1, d1) = decode_utf8_varint_offsets(rem1, 2).unwrap();
    validate_utf8_offsets_i32(&o1, 2, rem1.len() - d1).unwrap();

    // ColumnZoneMaps roundtrip for Fixed (I64 + F64) and Utf8
    let mut iz_bytes = Vec::new();
    iz0.write_to(&mut iz_bytes);
    iz1.write_to(&mut iz_bytes);
    let dec_iz = ColumnZoneMaps::decode(ColType::I64, &iz_bytes).unwrap();
    assert_eq!(dec_iz.len(), 2);

    let mut fz_bytes = Vec::new();
    fz0.write_to(&mut fz_bytes);
    fz1.write_to(&mut fz_bytes);
    let dec_fz = ColumnZoneMaps::decode(ColType::F64, &fz_bytes).unwrap();
    assert!(dec_fz.may_match_eq(ColType::F64, 0, &KeyValue::F64(f64::NAN), 2));
    assert!(!dec_fz.may_match_eq(ColType::F64, 0, &KeyValue::F64(0.0), 2));

    let mut sz_bytes = Vec::new();
    sz0.write_to(&mut sz_bytes);
    sz1.write_to(&mut sz_bytes);
    let dec_sz = ColumnZoneMaps::decode(ColType::Utf8, &sz_bytes).unwrap();
    assert!(dec_sz.may_match_eq(ColType::Utf8, 0, &KeyValue::Utf8("".into()), 3));
    assert!(!dec_sz.may_match_eq(ColType::Utf8, 1, &KeyValue::Utf8("".into()), 2));

    // PrimaryKeyIndex covering all 8 ColTypes + Null + F64(NaN)
    let pk = PrimaryKeyIndex {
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
                KeyValue::Bool(false),
                KeyValue::I16(-5),
                KeyValue::I32(10),
                KeyValue::I64(100),
                KeyValue::F64(-0.0),
                KeyValue::Date32(19000),
                KeyValue::TsMicro(1_700_000_000_000_000),
                KeyValue::Utf8("alpha_🚀".into()),
            ],
            vec![
                KeyValue::Bool(true),
                KeyValue::I16(i16::MAX),
                KeyValue::I32(i32::MAX),
                KeyValue::I64(i64::MAX),
                KeyValue::F64(f64::NAN),
                KeyValue::Date32(20000),
                KeyValue::TsMicro(1_800_000_000_000_000),
                KeyValue::Null,
            ],
        ],
    };
    let pk_dec = PrimaryKeyIndex::decode(&pk.encode()).unwrap();
    assert_eq!(pk_dec.key_types, pk.key_types);
    assert_eq!(pk_dec.entries.len(), 2);
    for (r_a, r_b) in pk.entries.iter().zip(pk_dec.entries.iter()) {
        for (va, vb) in r_a.iter().zip(r_b.iter()) {
            match (va, vb) {
                (KeyValue::F64(x), KeyValue::F64(y)) => assert_eq!(x.to_bits(), y.to_bits()),
                _ => assert_eq!(va, vb),
            }
        }
    }
}
"""
    res = helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)
    assert res.ok


@test_case(
    id="t3_f12_f07_f05_f04_lamina_core_nonempty_zm_bitmap_varint",
    tier=3,
    feature="F12",
    related_features=("F7", "F5", "F4"),
    description="lamina_core scan_nonempty_varint vs StringZoneMap has_empty + parse_nulls + decode_utf8_varint_offsets + validate_utf8_segments_i32",
)
def t3_f12_f07_f05_f04_lamina_core_nonempty_zm_bitmap_varint(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::codec::{
    decode_utf8_varint_offsets, parse_nulls, scan_nonempty_varint, validate_utf8_segments_i32,
    NullBitmapBuilder,
};
use lamina_core::writer_core::encode_utf8_plain_granule;

#[test]
fn t3_nonempty_zm_bitmap_varint() {
    let long_utf8 = format!("{}🚀_日本", "x".repeat(130));
    let g0: Vec<Option<&str>> = vec![Some("alpha"), Some(long_utf8.as_str()), Some("omega")];
    let g1: Vec<Option<&str>> = vec![Some(""), Some(long_utf8.as_str()), Some(""), Some("mid")];
    let g2: Vec<Option<&str>> = vec![Some(""), Some(""), Some("")];
    let g3: Vec<Option<&str>> = vec![Some(""), None, Some("valid_ñ"), None];

    let granules = [&g0, &g1, &g2, &g3];
    let mut valid_buf = Vec::new();
    let mut offs_buf = Vec::new();
    let mut bytes_buf = Vec::new();

    for (idx, g) in granules.iter().enumerate() {
        let mut buf = Vec::new();
        let (zm, null_cnt, _) = encode_utf8_plain_granule(
            g.len(),
            |r| g[r],
            &mut buf,
            &mut valid_buf,
            &mut offs_buf,
            &mut bytes_buf,
            None,
        )
        .unwrap();

        match idx {
            0 => {
                assert!(!zm.has_empty());
                assert_eq!(zm.min_non_empty_bytes(), Some(b"alpha".as_slice()));
                assert_eq!(null_cnt, 0);
            }
            1 => {
                assert!(zm.has_empty());
                assert_eq!(zm.min_non_empty_bytes(), Some(b"mid".as_slice()));
                assert_eq!(null_cnt, 0);
            }
            2 => {
                assert!(zm.has_empty());
                assert_eq!(zm.min_non_empty_bytes(), None);
                assert_eq!(null_cnt, 0);
            }
            3 => {
                assert!(zm.has_empty());
                assert_eq!(zm.min_non_empty_bytes(), Some(b"valid_\xc3\xb1".as_slice()));
                assert_eq!(null_cnt, 2);
            }
            _ => unreachable!(),
        }

        let mut fast_out = vec![999u16];
        let used_fast = scan_nonempty_varint(&buf, g.len(), &mut fast_out);
        if idx < 3 {
            assert!(used_fast, "granule {idx} must take scan_nonempty_varint");
            let mut nb = NullBitmapBuilder::new(g.len());
            let rem = parse_nulls(&buf, g.len(), &mut nb, 0).unwrap();
            let (offs, data_start) = decode_utf8_varint_offsets(rem, g.len()).unwrap();
            let data = &rem[data_start..];
            validate_utf8_segments_i32(&offs, 0, 0, data).unwrap();
            let mut expected_idx = Vec::new();
            for r in 0..g.len() {
                if offs[r + 1] > offs[r] {
                    expected_idx.push(r as u16);
                }
            }
            assert_eq!(&fast_out[1..], expected_idx.as_slice());
        } else {
            assert!(!used_fast, "nullable granule must reject scan_nonempty_varint");
            assert_eq!(fast_out, vec![999u16], "out must stay untouched on false");
            let mut nb = NullBitmapBuilder::new(g.len());
            let rem = parse_nulls(&buf, g.len(), &mut nb, 0).unwrap();
            let (offs, data_start) = decode_utf8_varint_offsets(rem, g.len()).unwrap();
            let data = &rem[data_start..];
            validate_utf8_segments_i32(&offs, 0, 0, data).unwrap();
            for (r, opt) in g.iter().enumerate() {
                match opt {
                    Some(s) => {
                        assert!(nb.is_valid(r));
                        assert_eq!(&data[offs[r] as usize..offs[r + 1] as usize], s.as_bytes());
                    }
                    None => assert!(!nb.is_valid(r)),
                }
            }
        }
    }
}
"""
    res = helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)
    assert res.ok


@test_case(
    id="t3_f11_f10_f12_lamina_core_merge_zm_char_len_partition_equiv",
    tier=3,
    feature="F11",
    related_features=("F10", "F12"),
    description="ColAggState::merge associativity/commutativity across 3 granules vs sequential accumulate_fixed_zone_maps & utf8_char_len",
)
def t3_f11_f10_f12_lamina_core_merge_zm_char_len_partition_equiv(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::agg::{
    accumulate_fixed_zone_map, accumulate_fixed_zone_maps, utf8_char_len, ColAggState,
};
use lamina_core::format::{ColType, GRANULE_ROWS};
use lamina_core::writer_core::{encode_f64_granule, encode_int_granule};

#[test]
fn t3_merge_zm_char_len_partition_equiv() {
    let n = 20_000usize;
    let mut i_vals = Vec::with_capacity(n);
    let mut i_valids = Vec::with_capacity(n);
    let mut f_vals = Vec::with_capacity(n);
    let mut f_valids = Vec::with_capacity(n);
    let mut s_vals: Vec<Option<String>> = Vec::with_capacity(n);

    for i in 0..n {
        if i % 19 == 0 {
            i_vals.push(0i64);
            i_valids.push(false);
        } else {
            i_vals.push((i as i64) * 7 - 50_000);
            i_valids.push(true);
        }

        if i % 23 == 0 {
            f_vals.push(0.0);
            f_valids.push(false);
        } else if i % 17 == 0 {
            f_vals.push(f64::NAN);
            f_valids.push(true);
        } else if i % 11 == 0 {
            f_vals.push(-0.0);
            f_valids.push(true);
        } else {
            f_vals.push(((i % 500) as f64 - 200.0) * 0.25);
            f_valids.push(true);
        }

        if i % 29 == 0 {
            s_vals.push(None);
        } else if i % 13 == 0 {
            s_vals.push(Some(String::new()));
        } else {
            let s = match i % 4 {
                0 => format!("ascii_{i}"),
                1 => format!("éñ_{i}"),
                2 => format!("日本語_{i}"),
                _ => format!("🚀_mix_{i}"),
            };
            s_vals.push(Some(s));
        }
    }

    let bounds = [(0, GRANULE_ROWS), (GRANULE_ROWS, 2 * GRANULE_ROWS), (2 * GRANULE_ROWS, n)];
    let mut izm = Vec::new();
    let mut fzm = Vec::new();
    let mut tmp_buf = Vec::new();

    for &(lo, hi) in &bounds {
        let (ez, _) = encode_int_granule(
            &i_vals[lo..hi],
            Some(&i_valids[lo..hi]),
            |&x| x,
            |x, b| b.extend_from_slice(&x.to_le_bytes()),
            &mut tmp_buf,
        );
        izm.push(ez);
        let (ef, _) = encode_f64_granule(&f_vals[lo..hi], Some(&f_valids[lo..hi]), &mut tmp_buf);
        fzm.push(ef);
    }

    // Integer zone-map sequential vs ((s0 + s1) + s2) and (s2 + (s1 + s0))
    let mut seq_i = ColAggState::new();
    accumulate_fixed_zone_maps(&mut seq_i, ColType::I64, &izm, n as u64, GRANULE_ROWS as u32);
    let mut i_parts = [ColAggState::new(), ColAggState::new(), ColAggState::new()];
    for (g, &(lo, hi)) in bounds.iter().enumerate() {
        accumulate_fixed_zone_map(&mut i_parts[g], ColType::I64, &izm[g], hi - lo);
    }
    let mut lr_i = ColAggState::new();
    lr_i.merge(&i_parts[0]);
    lr_i.merge(&i_parts[1]);
    lr_i.merge(&i_parts[2]);
    let mut rl_i = ColAggState::new();
    let mut r10 = ColAggState::new();
    r10.merge(&i_parts[1]);
    r10.merge(&i_parts[0]);
    rl_i.merge(&i_parts[2]);
    rl_i.merge(&r10);
    assert_eq!(seq_i, lr_i);
    assert_eq!(seq_i, rl_i);

    // F64 zone-map sequential vs parallel merge (accounting for NaN semantics)
    let mut seq_f = ColAggState::new();
    accumulate_fixed_zone_maps(&mut seq_f, ColType::F64, &fzm, n as u64, GRANULE_ROWS as u32);
    let mut f_parts = [ColAggState::new(), ColAggState::new(), ColAggState::new()];
    for (g, &(lo, hi)) in bounds.iter().enumerate() {
        accumulate_fixed_zone_map(&mut f_parts[g], ColType::F64, &fzm[g], hi - lo);
    }
    let mut lr_f = ColAggState::new();
    lr_f.merge(&f_parts[0]);
    lr_f.merge(&f_parts[1]);
    lr_f.merge(&f_parts[2]);
    let mut rl_f = ColAggState::new();
    let mut rf10 = ColAggState::new();
    rf10.merge(&f_parts[1]);
    rf10.merge(&f_parts[0]);
    rl_f.merge(&f_parts[2]);
    rl_f.merge(&rf10);
    assert_eq!(seq_f.count, lr_f.count);
    assert_eq!(seq_f.count, rl_f.count);
    assert!(seq_f.max_f64.unwrap().is_nan() && lr_f.max_f64.unwrap().is_nan() && rl_f.max_f64.unwrap().is_nan());
    assert_eq!(seq_f.min_f64.unwrap().to_bits(), lr_f.min_f64.unwrap().to_bits());
    assert_eq!(seq_f.min_f64.unwrap().to_bits(), rl_f.min_f64.unwrap().to_bits());
    assert!(seq_f.sum_f64.is_nan() && lr_f.sum_f64.is_nan() && rl_f.sum_f64.is_nan());

    // String utf8_char_len sequential vs 3-granule merge
    let mut seq_s = ColAggState::new();
    let mut expected_chars: i128 = 0;
    let mut s_parts = [ColAggState::new(), ColAggState::new(), ColAggState::new()];
    for (g, &(lo, hi)) in bounds.iter().enumerate() {
        for opt in &s_vals[lo..hi] {
            if let Some(s) = opt {
                let cl = utf8_char_len(s.as_bytes()) as i128;
                assert_eq!(cl, s.chars().count() as i128);
                expected_chars += cl;
                let sb = s.as_bytes().to_vec();
                for st in [&mut seq_s, &mut s_parts[g]] {
                    st.count += 1;
                    st.sum_char_len += cl;
                    if st.min_str.as_ref().map_or(true, |cur| &sb < cur) {
                        st.min_str = Some(sb.clone());
                    }
                    if st.max_str.as_ref().map_or(true, |cur| &sb > cur) {
                        st.max_str = Some(sb.clone());
                    }
                }
            }
        }
    }
    let mut lr_s = ColAggState::new();
    lr_s.merge(&s_parts[0]);
    lr_s.merge(&s_parts[1]);
    lr_s.merge(&s_parts[2]);
    let mut rl_s = ColAggState::new();
    let mut rs10 = ColAggState::new();
    rs10.merge(&s_parts[1]);
    rs10.merge(&s_parts[0]);
    rl_s.merge(&s_parts[2]);
    rl_s.merge(&rs10);
    assert_eq!(seq_s, lr_s);
    assert_eq!(seq_s, rl_s);
    assert_eq!(seq_s.sum_char_len, expected_chars);
    assert_eq!(seq_s.min_str.as_deref(), Some(b"".as_slice()));
}
"""
    res = helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)
    assert res.ok


@test_case(
    id="t3_f13_f06_f08_f07_pg_tx_protocol_reconcile_pruning",
    tier=3,
    feature="F13",
    related_features=("F6", "F8", "F7"),
    description="PG 17 reconcile lifecycle -> inspect Part 2 primary.idx & col_1.mm bytes directly via lamina_core + tx_protocol invariants",
)
def t3_f13_f06_f08_f07_pg_tx_protocol_reconcile_pruning(ctx: VerusTestContext) -> None:
    src = _make_source_table_from_series(
        ctx,
        "src_tx_prune",
        "k bigint, s text",
        "(i % 100)::bigint, chr(97 + (i % 26)) || '_' || lpad((i % 1000)::text, 8, '0')",
        1,
        18_000,
    )
    lname = ctx.lamina_name("tx_prune")
    ctx.exec_sql(
        f"SELECT lamina.convert_table_sorted({sql_literal(src)}::regclass, {sql_literal(lname)}, ARRAY['k', 's']);"
    )
    meta = helpers.get_table_meta(ctx.cfg, lname)
    assert meta is not None
    tid = meta["id"]
    assert helpers.list_on_disk_part_ids(ctx.cfg, tid) == [0]

    # Insert 500 -> incremental reconcile (Part 1)
    ctx.exec_sql(
        f"""
        INSERT INTO {src}
        SELECT (i % 100)::bigint, chr(97 + (i % 26)) || '_' || lpad((i % 1000)::text, 8, '0')
        FROM generate_series(18001, 18500) AS g(i);
        SELECT lamina.reconcile_table({sql_literal(lname)});
        """
    )
    assert helpers.list_on_disk_part_ids(ctx.cfg, tid) == [0, 1]

    # Delete 1,500 + update 200 -> FullRebuild (Part 2; Parts 0 & 1 removed)
    ctx.exec_sql(
        f"""
        DELETE FROM {src} WHERE k < 9;
        UPDATE {src} SET s = 'm_' || lpad(k::text, 8, '0') WHERE k = 42;
        SELECT lamina.reconcile_table({sql_literal(lname)});
        """
    )
    parts_after = helpers.get_parts(ctx.cfg, lname)
    assert len(parts_after) == 1, parts_after
    part2_id = parts_after[0]["part_id"]
    assert part2_id == 2, parts_after
    assert helpers.list_on_disk_part_ids(ctx.cfg, tid) == [2]

    sync_state = helpers.get_sync_state(ctx.cfg, lname)
    assert sync_state is not None
    assert sync_state["next_part_id"] > part2_id, sync_state

    pdir = helpers.resolve_part_dir(ctx.cfg, parts_after[0]["rel_path"])
    pk_raw = helpers.read_part_member(pdir, "primary.idx")
    mm_raw = helpers.read_part_member(pdir, "col_1.mm")
    assert len(pk_raw) > 0 and len(mm_raw) > 0
    tmp_idx = ctx.make_tmp_dir("t3_f13_idx")
    pk_path = tmp_idx / "primary.idx"
    mm_path = tmp_idx / "col_1.mm"
    pk_path.write_bytes(pk_raw)
    mm_path.write_bytes(mm_raw)
    gcount = parts_after[0]["granule_count"]
    row_count = parts_after[0]["row_count"]

    q_sql = f"SELECT count(*) AS cnt FROM {lname} WHERE k = 42 AND s >= 'a' AND s <= 'm'"
    prof = oracle.profile_lamina(ctx.cfg, q_sql, schema=ctx.schema_name)
    assert prof.get("engine") == "native_v2", prof
    oracle.assert_lamina_matches_oracle(
        ctx.cfg,
        q_sql,
        q_sql.replace(lname, src),
        schema=ctx.schema_name,
        int_cols=("cnt",),
        context="tx_protocol_reconcile_pruning",
    )

    # Feed real on-disk Part 2 primary.idx and col_1.mm directly to lamina_core
    rust_src = f"""
use lamina_core::format::ColType;
use lamina_core::index::{{ColumnZoneMaps, KeyValue, PrimaryKeyIndex}};
use lamina_core::tx_protocol::{{decide_reconcile_action, next_part_id_floor, ReconcileAction}};

#[test]
fn t3_verify_part2_disk_indexes_and_tx_protocol() {{
    let pk_bytes = std::fs::read({json.dumps(pk_path.as_posix())}).unwrap();
    let mm_bytes = std::fs::read({json.dumps(mm_path.as_posix())}).unwrap();

    let pk = PrimaryKeyIndex::decode(&pk_bytes).unwrap();
    assert_eq!(pk.key_types, vec![ColType::I64, ColType::Utf8]);
    assert_eq!(pk.entries.len(), {gcount});
    let (lo, hi) = pk.range_for_prefix(&[KeyValue::I64(42)]);
    assert!(lo < hi && hi <= {gcount});

    let czm = ColumnZoneMaps::decode(ColType::Utf8, &mm_bytes).unwrap();
    assert_eq!(czm.len(), {gcount});
    let lo_s = KeyValue::Utf8("a".into());
    let hi_s = KeyValue::Utf8("m".into());
    let any_match = (lo..hi).any(|g| {{
        let g_rows = if g + 1 < {gcount} {{ 8192 }} else {{ ({row_count} - g * 8192).max(1) }};
        czm.may_match_range(ColType::Utf8, g, Some((&lo_s, true)), Some((&hi_s, true)), g_rows)
    }});
    assert!(any_match, "Expected at least one granule in [lo, hi) to match s in [a, m]");

    assert_eq!(next_part_id_floor({sync_state["next_part_id"]}, {part2_id + 1}), {sync_state["next_part_id"]});
    assert_eq!(decide_reconcile_action(false, true, 0, 1, true, 8), ReconcileAction::FullRebuild);
    assert_eq!(decide_reconcile_action(false, false, 0, 1, true, 8), ReconcileAction::NoOp);
}}
"""
    res = helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)
    assert res.ok


@test_case(
    id="t3_f04_f09_f07_f02_pg_dict_vs_plain_bloom_codecs",
    tier=3,
    feature="F4",
    related_features=("F9", "F7", "F2"),
    description="PG 17 single table mixing DictU16 (.dict) and high-card Plain+Bloom+Len (.bf+.lbin) under lz4 & zstd",
)
def t3_f04_f09_f07_f02_pg_dict_vs_plain_bloom_codecs(ctx: VerusTestContext) -> None:
    src = _make_source_table_from_series(
        ctx,
        "src_mixed_codecs",
        "id bigint, col_dict text, col_plain text",
        """
        i::bigint,
        CASE WHEN i % 100 = 0 THEN '' ELSE 'cat_🚀_' || lpad((i % 150)::text, 2, '0') END,
        'https://storage.lamina.dev/seg-' || (i % 25)::text || '/item-' || lpad(i::text, 10, '0')
        """,
        1,
        66_000,
    )

    for codec in ("lz4", "zstd"):
        lname = ctx.lamina_name(f"mixed_{codec}")
        with ctx.open_session() as sess:
            sess.execute(f"SET lamina.storage_compression = {sql_literal(codec)};")
            sess.execute(
                f"SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});"
            )

        parts = helpers.get_parts(ctx.cfg, lname)
        assert len(parts) == 1, parts
        pinfo = helpers.inspect_part_dir(helpers.resolve_part_dir(ctx.cfg, parts[0]["rel_path"]))
        cols_meta = pinfo["meta"]["columns"]
        assert cols_meta[1]["encoding"] == "DictU16", cols_meta[1]
        assert cols_meta[2]["encoding"] == "Plain", cols_meta[2]
        assert "col_1.dict" in pinfo["file_sizes"], pinfo["file_sizes"]
        assert "col_1.bf" not in pinfo["file_sizes"], pinfo["file_sizes"]
        assert "col_2.bf" in pinfo["file_sizes"], pinfo["file_sizes"]
        assert "col_2.lbin" in pinfo["file_sizes"], pinfo["file_sizes"]
        assert "col_2.dict" not in pinfo["file_sizes"], pinfo["file_sizes"]

        q_sql = (
            f"SELECT count(*) AS cnt, count(DISTINCT col_dict) AS dd, avg(length(col_plain)) AS alen "
            f"FROM {lname} WHERE col_dict = 'cat_🚀_07' AND col_plain LIKE '%/seg-19/%' AND col_dict <> ''"
        )
        prof = oracle.profile_lamina(ctx.cfg, q_sql, schema=ctx.schema_name)
        assert prof.get("engine") == "native_v2", prof
        oracle.assert_lamina_matches_oracle(
            ctx.cfg,
            q_sql,
            q_sql.replace(lname, src),
            schema=ctx.schema_name,
            int_cols=("cnt", "dd"),
            float_cols=("alen",),
            context=f"mixed_codecs_{codec}",
        )


@test_case(
    id="t3_f08_f06_f10_f03_f01_lamina_core_pk_f64_nan_spec_parity",
    tier=3,
    feature="F8",
    related_features=("F6", "F10", "F3", "F1"),
    description="lamina_core 4-granule (F64, Utf8) PK + FixedZoneMap + StringZoneMap zero-false-negative parity & index.rs Verus spec check",
)
def t3_f08_f06_f10_f03_f01_lamina_core_pk_f64_nan_spec_parity(ctx: VerusTestContext) -> None:
    index_rs = (helpers.repo_root() / "crates" / "lamina_core" / "src" / "index.rs").read_text(
        encoding="utf-8"
    )
    assert "verus!" in index_rs
    for sym in ("PrimaryKeyIndexBits", "StringZoneMap", "FixedZoneMap", "range_for_prefix"):
        assert sym in index_rs, f"Missing {sym} in crates/lamina_core/src/index.rs"

    rust_src = r"""
use std::cmp::Ordering;
use lamina_core::filter_zm::may_match_neq;
use lamina_core::format::ColType;
use lamina_core::index::{ColumnZoneMaps, KeyValue, PrimaryKeyIndex, StringZoneMap};
use lamina_core::writer_core::encode_f64_granule;

#[test]
fn t3_pk_f64_nan_spec_parity() {
    let g_f64: [&[f64]; 4] = [
        &[f64::NEG_INFINITY, -0.0],
        &[0.0, f64::INFINITY],
        &[f64::NAN],
        &[0.0], // represents Null in PK slot
    ];
    let g_str: [&[&str]; 4] = [
        &["a", "b"],
        &["c", "d"],
        &["e"],
        &["z"],
    ];

    let mut fzm_bytes = Vec::new();
    let mut szm_bytes = Vec::new();
    let mut tmp = Vec::new();
    for g in 0..4 {
        let valids_all_null = [false];
        let valids_opt = if g == 3 { Some(&valids_all_null[..]) } else { None };
        let (fz, _) = encode_f64_granule(g_f64[g], valids_opt, &mut tmp);
        fz.write_to(&mut fzm_bytes);
        let sz = StringZoneMap::from_min_max_with_empty(
            0,
            false,
            Some(g_str[g][0].as_bytes()),
            Some(g_str[g][g_str[g].len() - 1].as_bytes()),
        );
        sz.write_to(&mut szm_bytes);
    }

    let pk = PrimaryKeyIndex {
        key_types: vec![ColType::F64, ColType::Utf8],
        entries: vec![
            vec![KeyValue::F64(f64::NEG_INFINITY), KeyValue::Utf8("a".into())],
            vec![KeyValue::F64(0.0), KeyValue::Utf8("c".into())],
            vec![KeyValue::F64(f64::NAN), KeyValue::Utf8("e".into())],
            vec![KeyValue::Null, KeyValue::Utf8("z".into())],
        ],
    };
    for i in 0..3 {
        assert_eq!(
            pk.entries[i][0].cmp_asc_nulls_last(&pk.entries[i + 1][0]),
            Ordering::Less
        );
    }

    let pk_dec = PrimaryKeyIndex::decode(&pk.encode()).unwrap();
    let fczm = ColumnZoneMaps::decode(ColType::F64, &fzm_bytes).unwrap();
    let sczm = ColumnZoneMaps::decode(ColType::Utf8, &szm_bytes).unwrap();
    assert_eq!(sczm.len(), 4);

    // Zero false negatives for -0.0 (PG equality with 0.0!), 0.0, NaN, and Null
    for &(probe_val, expected_granule, g_rows) in &[
        (-0.0f64, 0usize, 2usize),
        (0.0f64, 1usize, 2usize),
        (f64::NAN, 2usize, 1usize),
    ] {
        let kv = KeyValue::F64(probe_val);
        let (lo, hi) = pk_dec.range_for_prefix(std::slice::from_ref(&kv));
        assert!(lo <= expected_granule && expected_granule < hi, "PK missed granule {expected_granule} for {probe_val}");
        assert!(fczm.may_match_eq(ColType::F64, expected_granule, &kv, g_rows));
    }

    // Null lookup in PK
    let (nlo, nhi) = pk_dec.range_for_prefix(&[KeyValue::Null]);
    assert!(nlo <= 3 && 3 < nhi);

    // may_match_neq soundness: G2 (all-NaN) must NOT prune `f <> 0.0`, while G0 (has -Inf and -0.0) also must NOT prune `f <> 0.0`
    assert!(may_match_neq(&fczm, ColType::F64, 2, &KeyValue::F64(0.0), 1));
    assert!(may_match_neq(&fczm, ColType::F64, 0, &KeyValue::F64(0.0), 2));
}
"""
    res = helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)
    assert res.ok
