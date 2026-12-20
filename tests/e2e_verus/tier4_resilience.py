"""Tier 4 (Real-World Application Scenarios & Resilience) E2E tests."""
from __future__ import annotations

import datetime as dt
import math
import os
from pathlib import Path
import re
import shutil
import socket
import struct
import subprocess
import tempfile
import threading
import time
import tomllib

from . import helpers, oracle
from .isolation import VerusTestContext, sql_ident, sql_literal
from .pg_client import PgConfig, PostgresSession, PsqlError, createdb, pg_ctl, pg_isready, run_psql
from .registry import test_case
from .tier2_adversarial import _assert_sql_error, _check_external_body_policy, _strip_rust_comments


def _pg_major() -> str:
    return os.environ.get("PG_MAJOR", "17").strip() or "17"


def _free_tcp_port(avoid: int = 55437) -> int:
    for _ in range(32):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            port = int(sock.getsockname()[1])
        if port != avoid:
            return port
    raise RuntimeError("Failed to find a free TCP port != 55437")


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


# ===========================================================================
# Tier 4: Real-World Application Scenarios (7 scenarios)
# ===========================================================================


@test_case(
    id="t4_s01_multi_granule_log_analytics",
    tier=4,
    feature="F9",
    related_features=("F4", "F5", "F7", "F8", "F11", "F12"),
    description="Scenario 1: 30k-row 4-granule sorted log analytics (PK + StringZM + Plain/Bloom + length subcol + parallel GROUP BY)",
)
def t4_s01_multi_granule_log_analytics(ctx: VerusTestContext) -> None:
    src = _make_source_table_from_series(
        ctx,
        "src_logs",
        "service text, ts timestamp, severity integer, message text, bytes_sent bigint",
        """
        CASE i % 10
            WHEN 0 THEN ''
            WHEN 1 THEN 'api'
            WHEN 2 THEN 'auth'
            WHEN 3 THEN 'zzzz_long_prefix_0123456789'
            WHEN 4 THEN NULL
            ELSE 'svc_' || (i % 5)::text
        END,
        '2026-06-01 00:00:00'::timestamp + ((i % 3600) || ' seconds')::interval,
        (i % 5)::integer,
        CASE
            WHEN i % 29 = 0 THEN NULL
            WHEN i % 23 = 0 THEN ''
            WHEN i % 97 = 0 THEN '🚀日志-needle99-' || lpad(i::text, 16, '0')
            ELSE '🚀日志-event-' || lpad(i::text, 18, '0') || '-ok'
        END,
        (128 + (i % 4096))::bigint
        """,
        1,
        30_000,
    )
    lname = ctx.lamina_name("s01_logs")
    ctx.exec_sql(
        f"SELECT lamina.convert_table_sorted({sql_literal(src)}::regclass, {sql_literal(lname)}, ARRAY['service', 'ts']);"
    )

    parts = helpers.get_parts(ctx.cfg, lname)
    assert len(parts) == 1, parts
    assert parts[0]["granule_count"] == 4, parts[0]
    pinfo = helpers.inspect_part_dir(helpers.resolve_part_dir(ctx.cfg, parts[0]["rel_path"]))
    assert pinfo["has_primary_idx"] is True, pinfo
    assert pinfo["meta"]["columns"][3]["encoding"] == "Plain", pinfo["meta"]["columns"][3]
    assert "col_3.bf" in pinfo["file_sizes"], pinfo["file_sizes"]
    assert "col_3.lbin" in pinfo["file_sizes"], pinfo["file_sizes"]
    assert "col_3.lmrk" in pinfo["file_sizes"], pinfo["file_sizes"]

    queries = [
        (
            f"SELECT count(*) AS cnt, sum(bytes_sent) AS sb "
            f"FROM {lname} WHERE service = 'auth' AND message LIKE '%needle99%' AND message <> ''",
            ("cnt", "sb"),
            (),
            False,
        ),
        (
            f"SELECT service, count(*) AS cnt, avg(length(message)) AS alen, avg(octet_length(message)) AS aoct "
            f"FROM {lname} WHERE service >= 'api' AND message <> '' "
            f"GROUP BY service ORDER BY service ASC",
            ("cnt",),
            ("alen", "aoct"),
            True,
        ),
        (
            f"SELECT count(*) AS n, count(bytes_sent) AS cb, min(bytes_sent) AS mn, "
            f"max(bytes_sent) AS mx, sum(bytes_sent) AS sm FROM {lname}",
            ("n", "cb", "mn", "mx", "sm"),
            (),
            False,
        ),
    ]

    results_by_worker: dict[int, list[list[dict[str, object]]]] = {}
    for workers in (1, 4):
        worker_res: list[list[dict[str, object]]] = []
        with ctx.open_session() as sess:
            sess.execute(f"SET lamina.query_workers = {workers};")
            for q_sql, int_cols, float_cols, ordered in queries:
                prof = oracle.profile_lamina(sess, q_sql)
                assert prof.get("engine") == "native_v2", prof
                actual = oracle.assert_lamina_matches_oracle(
                    sess,
                    q_sql,
                    q_sql.replace(lname, src),
                    ordered=ordered,
                    int_cols=int_cols,
                    float_cols=float_cols,
                    context=f"s01_w{workers}: {q_sql}",
                )
                worker_res.append(actual)
        results_by_worker[workers] = worker_res

    for idx, (_q, int_cols, float_cols, ordered) in enumerate(queries):
        oracle.compare_results(
            results_by_worker[1][idx],
            results_by_worker[4][idx],
            ordered=ordered,
            int_cols=int_cols,
            float_cols=float_cols,
            context=f"s01_w1_vs_w4_q{idx}",
        )


@test_case(
    id="t4_s02_financial_f64_nan_telemetry",
    tier=4,
    feature="F10",
    related_features=("F5", "F11"),
    description="Scenario 2: 32,768-row 4-granule F64 telemetry (all-0.0, all-NaN, mixed NaN/±Inf/-0.0/NULL, all-NULL) + 0-data-read & filtered aggs",
)
def t4_s02_financial_f64_nan_telemetry(ctx: VerusTestContext) -> None:
    src = _make_source_table_from_series(
        ctx,
        "src_fin_f64",
        "acct_id integer, seq_id integer, price double precision",
        """
        (i % 8)::integer,
        i::integer,
        CASE
            WHEN i <= 8192 THEN 0.0::float8
            WHEN i <= 16384 THEN 'NaN'::float8
            WHEN i <= 24576 THEN (CASE i % 7
                WHEN 0 THEN 'NaN'::float8
                WHEN 1 THEN NULL::float8
                WHEN 2 THEN (-0.0)::float8
                WHEN 3 THEN '-Infinity'::float8
                WHEN 4 THEN 'Infinity'::float8
                WHEN 5 THEN -25.5::float8
                ELSE 100.25::float8
            END)
            ELSE NULL::float8
        END
        """,
        1,
        32_768,
    )
    lname = ctx.lamina_name("s02_fin")
    ctx.exec_sql(
        f"SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});"
    )

    parts = helpers.get_parts(ctx.cfg, lname)
    assert len(parts) == 1, parts
    assert parts[0]["granule_count"] == 4, parts[0]
    pdir = helpers.resolve_part_dir(ctx.cfg, parts[0]["rel_path"])
    zm = helpers.read_zone_map_entries(pdir / "col_2.mm", "f64")
    assert len(zm) == 4, zm
    # G0: all 0.0
    assert zm[0]["null_count"] == 0 and zm[0]["min"] == 0.0 and zm[0]["max"] == 0.0 and zm[0]["sum"] == 0.0, zm[0]
    # G1: all NaN, null_count == 0
    assert zm[1]["null_count"] == 0, zm[1]
    assert math.isnan(zm[1]["min"]) and math.isnan(zm[1]["max"]) and math.isnan(zm[1]["sum"]), zm[1]
    # G3: all NULL
    assert zm[3]["null_count"] == 8192, zm[3]

    queries = [
        (
            f"SELECT count(*) AS n, count(price) AS cp, min(price) AS mn, max(price) AS mx, sum(price) AS sm FROM {lname}",
            ("n", "cp"),
            ("mn", "mx", "sm"),
            False,
        ),
        (
            f"SELECT count(*) AS n, count(price) AS cp, min(price) AS mn, max(price) AS mx, sum(price) AS sm "
            f"FROM {lname} WHERE price <> 0.0",
            ("n", "cp"),
            ("mn", "mx", "sm"),
            False,
        ),
        (
            f"SELECT count(*) AS n, min(price) AS mn, max(price) AS mx, sum(price) AS sm "
            f"FROM {lname} WHERE price > 0.0",
            ("n",),
            ("mn", "mx", "sm"),
            False,
        ),
        (
            f"SELECT count(*) AS n, min(price) AS mn, max(price) AS mx "
            f"FROM {lname} WHERE price < 0.0",
            ("n",),
            ("mn", "mx"),
            False,
        ),
        (
            f"SELECT count(*) AS n, sum(price) AS sm FROM {lname} WHERE price BETWEEN -30.0 AND 150.0",
            ("n",),
            ("sm",),
            False,
        ),
        (
            f"SELECT count(*) AS n FROM {lname} WHERE price IS NULL",
            ("n",),
            (),
            False,
        ),
        (
            f"SELECT count(*) AS n FROM {lname} WHERE price IS NOT NULL",
            ("n",),
            (),
            False,
        ),
        (
            f"SELECT acct_id, count(*) AS cnt, count(price) AS cp, min(price) AS mn, max(price) AS mx, sum(price) AS sm "
            f"FROM {lname} GROUP BY acct_id ORDER BY acct_id ASC",
            ("acct_id", "cnt", "cp"),
            ("mn", "mx", "sm"),
            True,
        ),
        (
            f"SELECT price, count(*) AS cnt FROM {lname} GROUP BY price",
            ("cnt",),
            ("price",),
            False,
        ),
        (
            f"SELECT seq_id, price FROM {lname} WHERE price >= 0.0 ORDER BY price ASC, seq_id ASC LIMIT 1",
            ("seq_id",),
            ("price",),
            True,
        ),
        (
            f"SELECT count(DISTINCT price) AS cd FROM {lname}",
            ("cd",),
            (),
            False,
        ),
        (
            f"SELECT count(*) AS n, count(price) AS cp FROM {lname} WHERE NOT (price = 0.0)",
            ("n", "cp"),
            (),
            False,
        ),
        (
            f"SELECT count(*) AS n, count(price) AS cp FROM {lname} WHERE NOT (price = 0.0 AND acct_id = 1)",
            ("n", "cp"),
            (),
            False,
        ),
    ]

    # Sub-workload 1: PG heap -> convert_table for GROUP BY MIN/MAX(f64) with NaN (no Infinity)
    src_gb = ctx.qname("src_s02_gb")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src_gb} (grp integer, p double precision);
        INSERT INTO {src_gb} VALUES
            (1, 1.0),
            (1, 'NaN'::float8),
            (2, 'NaN'::float8),
            (3, (-0.0)::float8),
            (3, 0.0::float8);
        """
    )
    lname_gb = ctx.lamina_name("s02_gb")
    ctx.exec_sql(
        f"SELECT lamina.convert_table({sql_literal(src_gb)}::regclass, {sql_literal(lname_gb)});"
    )

    # Sub-workload 2: PG heap -> convert_table for multi-granule ORDER BY f64 LIMIT 1 (-0.0 vs +0.0)
    src_topk = ctx.qname("src_s02_topk")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src_topk} (id integer, p double precision);
        INSERT INTO {src_topk}
        SELECT i::integer, (-0.0)::float8 FROM generate_series(1, 8192) AS g(i);
        INSERT INTO {src_topk} VALUES (0, 0.0::float8);
        """
    )
    lname_topk = ctx.lamina_name("s02_topk")
    ctx.exec_sql(
        f"SELECT lamina.convert_table({sql_literal(src_topk)}::regclass, {sql_literal(lname_topk)});"
    )

    # Sub-workload 3: Parquet -> ingest_parquet with explicit -0.0, +0.0, -NaN (0xFFF8000000000001), +NaN, +Inf
    neg_nan = struct.unpack("<d", struct.pack("<Q", 0xFFF8_0000_0000_0001))[0]
    pos_nan = struct.unpack("<d", struct.pack("<Q", 0x7FF8_0000_0000_0042))[0]
    tmp_dir = ctx.make_tmp_dir("s02_pq")
    pq_path = helpers.write_parquet_file(
        tmp_dir / "s02_f64_edge.parquet",
        [
            ("id", "i64", [1, 2, 3, 4, 5]),
            ("p", "f64", [-0.0, 0.0, neg_nan, pos_nan, float("inf")]),
        ],
    )
    lname_pq = ctx.lamina_name("s02_pq")
    ctx.exec_sql(
        f"SELECT lamina.ingest_parquet({sql_literal(str(pq_path))}, {sql_literal(lname_pq)}, NULL, NULL);"
    )
    src_pq = ctx.qname("src_s02_pq")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src_pq} (id bigint, p double precision);
        INSERT INTO {src_pq} VALUES
            (1, (-0.0)::float8),
            (2, 0.0::float8),
            (3, 'NaN'::float8),
            (4, 'NaN'::float8),
            (5, 'Infinity'::float8);
        """
    )

    # Sub-workload 4: Multi-granule nullable SQL 3VL WHERE NOT (...) matrix with asymmetric NULLs
    src_not3vl = ctx.qname("src_s02_not3vl")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src_not3vl} (seq integer, id integer, tag text, p double precision);
        INSERT INTO {src_not3vl}
        SELECT
            i::integer,
            CASE WHEN i % 3 = 0 THEN NULL::integer WHEN i % 2 = 0 THEN 2 ELSE 1 END,
            CASE WHEN i % 5 = 0 THEN NULL::text WHEN i % 4 = 0 THEN 'delta' WHEN i % 4 = 1 THEN 'alpha' WHEN i % 4 = 2 THEN 'beta' ELSE 'gamma' END,
            CASE i % 6
                WHEN 0 THEN 0.0::float8
                WHEN 1 THEN (-0.0)::float8
                WHEN 2 THEN 5.0::float8
                WHEN 3 THEN 'NaN'::float8
                WHEN 4 THEN NULL::float8
                ELSE -2.5::float8
            END
        FROM generate_series(1, 8192) AS g(i);
        INSERT INTO {src_not3vl} VALUES
            (8193, 1, 'alpha', 0.0::float8),
            (8194, 2, 'beta', (-0.0)::float8),
            (8195, NULL, 'alpha', 0.0::float8),
            (8196, 1, 'gamma', 5.0::float8),
            (8197, 2, 'delta', 'NaN'::float8),
            (8198, NULL, 'alpha', 5.0::float8),
            (8199, 1, NULL, NULL::float8),
            (8200, 2, 'beta', NULL::float8),
            (8201, NULL, NULL, NULL::float8);
        """
    )
    lname_not3vl = ctx.lamina_name("s02_not3vl")
    ctx.exec_sql(
        f"SELECT lamina.convert_table({sql_literal(src_not3vl)}::regclass, {sql_literal(lname_not3vl)});"
    )

    not3vl_preds = (
        "NOT (p = 0.0)",
        "NOT (p > 0.0)",
        "NOT (id = 1)",
        "NOT (tag = 'alpha')",
        "NOT (p = 0.0 AND id = 1)",
        "NOT (p = 0.0 OR id = 1)",
        "NOT (id IS NULL)",
        "NOT (id IS NOT NULL)",
        "NOT (NOT (p = 0.0))",
        "NOT (p = 0.0) AND id = 1",
        "NOT (p BETWEEN -1.0 AND 1.0)",
        "NOT (tag IN ('alpha', 'beta'))",
        "NOT (tag LIKE '%alp%')",
    )

    extra_checks = [
        (
            f"SELECT grp, count(p) AS cp, min(p) AS mn, max(p) AS mx, sum(p) AS sm, count(DISTINCT p) AS dp "
            f"FROM {lname_gb} GROUP BY grp ORDER BY grp ASC",
            src_gb,
            lname_gb,
            ("grp", "cp", "dp"),
            ("mn", "mx", "sm"),
            True,
        ),
        (
            f"SELECT id, p FROM {lname_topk} ORDER BY p ASC, id ASC LIMIT 1",
            src_topk,
            lname_topk,
            ("id",),
            ("p",),
            True,
        ),
        (
            f"SELECT id, p FROM {lname_topk} ORDER BY p DESC, id ASC LIMIT 1",
            src_topk,
            lname_topk,
            ("id",),
            ("p",),
            True,
        ),
        (
            f"SELECT p, count(*) AS cnt FROM {lname_pq} GROUP BY p",
            src_pq,
            lname_pq,
            ("cnt",),
            ("p",),
            False,
        ),
        (
            f"SELECT id FROM {lname_pq} ORDER BY p DESC, id ASC LIMIT 1",
            src_pq,
            lname_pq,
            ("id",),
            (),
            True,
        ),
        (
            f"SELECT p, count(*) AS cnt FROM {lname_pq} GROUP BY p ORDER BY p DESC",
            src_pq,
            lname_pq,
            ("cnt",),
            ("p",),
            True,
        ),
    ]
    for pred in not3vl_preds:
        extra_checks.append(
            (
                f"SELECT count(*) AS n, count(id) AS ci, count(tag) AS ct, count(p) AS cp, sum(id) AS si "
                f"FROM {lname_not3vl} WHERE {pred}",
                src_not3vl,
                lname_not3vl,
                ("n", "ci", "ct", "cp", "si"),
                (),
                False,
            )
        )
        extra_checks.append(
            (
                f"SELECT seq FROM {lname_not3vl} WHERE {pred} AND seq > 8192 ORDER BY seq ASC",
                src_not3vl,
                lname_not3vl,
                ("seq",),
                (),
                True,
            )
        )

    for workers in (1, 4):
        with ctx.open_session() as sess:
            sess.execute(f"SET lamina.query_workers = {workers};")
            for q_sql, int_cols, float_cols, ordered in queries:
                prof = oracle.profile_lamina(sess, q_sql)
                assert prof.get("engine") == "native_v2", prof
                oracle.assert_lamina_matches_oracle(
                    sess,
                    q_sql,
                    q_sql.replace(lname, src),
                    ordered=ordered,
                    int_cols=int_cols,
                    float_cols=float_cols,
                    context=f"s02_w{workers}: {q_sql}",
                )
            for q_sql, src_tbl, lam_tbl, int_cols, float_cols, ordered in extra_checks:
                prof = oracle.profile_lamina(sess, q_sql)
                assert prof.get("engine") == "native_v2", prof
                oracle.assert_lamina_matches_oracle(
                    sess,
                    q_sql,
                    q_sql.replace(lam_tbl, src_tbl),
                    ordered=ordered,
                    int_cols=int_cols,
                    float_cols=float_cols,
                    context=f"s02_extra_w{workers}: {q_sql}",
                )


@test_case(
    id="t4_s03_corrupt_disk_and_fuzzing",
    tier=4,
    feature="F6",
    related_features=("F4", "F5"),
    description="Scenario 3: SplitMix64 + header-seeded PRNG fuzzing (3000+ iters) on lamina_core parsers + 7 never-queried PG tables with corrupted disk files",
)
def t4_s03_corrupt_disk_and_fuzzing(ctx: VerusTestContext) -> None:
    # Part A: Deterministic SplitMix64 PRNG + header-seeded + boundary mutation fuzzing in lamina_core
    rust_src = r"""
use lamina_core::codec::{
    decode_utf8_legacy_offsets, decode_utf8_varint_offsets, validate_utf8_segments_i32,
    StringDictionary,
};
use lamina_core::format::{ColType, MarkEntry};
use lamina_core::index::{ColumnZoneMaps, PrimaryKeyIndex, StringZoneMap};
use lamina_core::writer_core::BlockFraming;

struct SplitMix64(u64);

impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn fill_bytes(&mut self, buf: &mut [u8]) {
        for chunk in buf.chunks_mut(8) {
            let v = self.next_u64().to_le_bytes();
            let n = chunk.len();
            chunk.copy_from_slice(&v[..n]);
        }
    }
}

#[test]
fn t4_fuzz_and_boundary_corruptions() {
    let mut rng = SplitMix64(0xDEAD_BEEF_CAFE_BABEu64);
    let mut buf = vec![0u8; 256];

    // Pass 1: Raw arbitrary byte fuzzing (2048 iterations)
    for iter in 0..2048usize {
        let len = (rng.next_u64() as usize) % 256;
        rng.fill_bytes(&mut buf[..len]);
        let slice = &buf[..len];
        let rows = ((rng.next_u64() as usize) % 32).max(1);

        let _ = decode_utf8_varint_offsets(slice, rows);
        let _ = decode_utf8_legacy_offsets(slice, rows);
        let _ = StringDictionary::from_decompressed(slice);
        let _ = PrimaryKeyIndex::decode(slice);
        let _ = ColumnZoneMaps::decode(ColType::Utf8, slice);
        let _ = ColumnZoneMaps::decode(ColType::I64, slice);
        let _ = ColumnZoneMaps::decode(ColType::F64, slice);
        let _ = StringZoneMap::read_from(slice);
        let _ = MarkEntry::read_from(slice);

        // Exercise validate_utf8_segments_i32 on adversarial offsets
        let offs = [
            0i32,
            (iter as i32) % 17 - 3,
            ((rng.next_u64() as i32) & 0xFF),
            i32::MAX,
        ];
        let _ = validate_utf8_segments_i32(&offs, iter % 4, (iter as i32) % 5 - 1, slice);
    }

    // Pass 2: Header-seeded fuzzing (1024 iterations) to exercise post-header paths
    let mut pk_post_header_errs = 0usize;
    let mut dict_post_header_errs = 0usize;
    let mut legacy_post_header_errs = 0usize;

    for iter in 0..1024usize {
        // 2a. PrimaryKeyIndex::decode with valid b"IDX1" + small num_keys / num_entries
        let mut pk_buf = Vec::with_capacity(128);
        pk_buf.extend_from_slice(b"IDX1");
        let num_keys = ((rng.next_u64() % 4) + 1) as u32;
        let num_entries = (rng.next_u64() % 12) as u32;
        pk_buf.extend_from_slice(&num_keys.to_le_bytes());
        pk_buf.extend_from_slice(&num_entries.to_le_bytes());
        for _ in 0..num_keys {
            if iter % 10 == 0 {
                pk_buf.push((rng.next_u64() & 0xFF) as u8);
            } else {
                pk_buf.push(((rng.next_u64() % 8) + 1) as u8);
            }
        }
        let tail_len = (rng.next_u64() as usize) % 64;
        let start_tail = pk_buf.len();
        pk_buf.resize(start_tail + tail_len, 0);
        rng.fill_bytes(&mut pk_buf[start_tail..]);
        if let Err(msg) = PrimaryKeyIndex::decode(&pk_buf) {
            assert_ne!(msg, "invalid primary.idx header");
            pk_post_header_errs += 1;
        }

        // 2b. StringDictionary::from_decompressed with valid count <= 16
        let count = (rng.next_u64() % 17) as usize;
        let mut dict_buf = Vec::with_capacity(160);
        dict_buf.extend_from_slice(&(count as u32).to_le_bytes());
        if iter % 2 == 0 {
            let mut off = 0u32;
            dict_buf.extend_from_slice(&off.to_le_bytes());
            for _ in 0..count {
                off = off.saturating_add((rng.next_u64() % 12) as u32);
                dict_buf.extend_from_slice(&off.to_le_bytes());
            }
        } else {
            if iter % 4 == 1 {
                dict_buf.extend_from_slice(&0u32.to_le_bytes());
            } else {
                dict_buf.extend_from_slice(&((rng.next_u64() & 0xFFFF) as u32).to_le_bytes());
            }
            for _ in 0..count {
                dict_buf.extend_from_slice(&((rng.next_u64() & 0xFF) as u32).to_le_bytes());
            }
        }
        let pay_len = (rng.next_u64() as usize) % 80;
        let pstart = dict_buf.len();
        dict_buf.resize(pstart + pay_len, 0);
        rng.fill_bytes(&mut dict_buf[pstart..]);
        match StringDictionary::from_decompressed(&dict_buf) {
            Ok(dict) => {
                let _ = dict.try_get_bytes(0);
                let _ = dict.try_get_bytes(u16::MAX);
            }
            Err(msg) => {
                assert_ne!(msg, "dict entry count exceeds u16 range");
                dict_post_header_errs += 1;
            }
        }

        // 2c. decode_utf8_legacy_offsets with valid initial 0u32 offset
        let rows = ((rng.next_u64() % 16) + 1) as usize;
        let mut leg_buf = Vec::with_capacity(160);
        leg_buf.extend_from_slice(&0u32.to_le_bytes());
        if iter % 2 == 0 {
            let mut off = 0u32;
            for _ in 0..rows {
                off = off.saturating_add((rng.next_u64() % 16) as u32);
                leg_buf.extend_from_slice(&off.to_le_bytes());
            }
        } else {
            for _ in 0..rows {
                leg_buf.extend_from_slice(&((rng.next_u64() & 0xFFFF_FFFF) as u32).to_le_bytes());
            }
        }
        let leg_pay = (rng.next_u64() as usize) % 96;
        let lstart = leg_buf.len();
        leg_buf.resize(lstart + leg_pay, 0);
        rng.fill_bytes(&mut leg_buf[lstart..]);
        if let Err(msg) = decode_utf8_legacy_offsets(&leg_buf, rows) {
            assert_ne!(msg, "non-zero initial utf8 legacy offset");
            legacy_post_header_errs += 1;
        }
    }
    assert!(pk_post_header_errs > 100);
    assert!(dict_post_header_errs > 100);
    assert!(legacy_post_header_errs > 100);

    // Targeted OOM / overflow / boundary corruptions
    let mut oom_pk = Vec::with_capacity(32);
    oom_pk.extend_from_slice(b"IDX1");
    oom_pk.extend_from_slice(&1u32.to_le_bytes());        // num_keys = 1
    oom_pk.extend_from_slice(&u32::MAX.to_le_bytes());   // num_entries = u32::MAX
    oom_pk.push(4u8);                                    // ColType::I64
    oom_pk.extend_from_slice(&[0u8; 19]);
    let oom_err = PrimaryKeyIndex::decode(&oom_pk).unwrap_err();
    assert!(
        oom_err.contains("truncated") || oom_err.contains("overflow"),
        "unexpected oom_pk error: {oom_err}"
    );

    let mut huge_dict = Vec::new();
    huge_dict.extend_from_slice(&65_537u32.to_le_bytes());
    huge_dict.extend_from_slice(&[0u8; 32]);
    assert!(StringDictionary::from_decompressed(&huge_dict).is_err());

    let mut bad_mark = Vec::new();
    bad_mark.extend_from_slice(&0u64.to_le_bytes());
    bad_mark.extend_from_slice(&10u32.to_le_bytes());
    bad_mark.extend_from_slice(&100u32.to_le_bytes());
    bad_mark.extend_from_slice(&90u32.to_le_bytes());
    bad_mark.extend_from_slice(&20u32.to_le_bytes()); // 90 + 20 > 100
    assert!(MarkEntry::read_from(&bad_mark).is_err());

    let mut framing = BlockFraming::new(64);
    framing.push_granule_to_pending(&[1u8, 2, 3]).unwrap();
    assert!(framing.commit_flushed_block(usize::MAX).is_err());
}
"""
    res = helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)
    assert res.ok

    # Part B: Live PG 7 separate NEVER-BEFORE-QUERIED tables with corrupted disk artifacts
    src_small = _make_source_table_from_series(
        ctx,
        "src_corrupt_small",
        "k int, s text",
        "i, 'dict_val_' || (i % 8)::text",
        1,
        200,
    )
    src_bf = _make_source_table_from_series(
        ctx,
        "src_corrupt_bf",
        "k int, s text",
        "i, 'plain_long_prefix_' || lpad(i::text, 16, '0') || '_needle'",
        1,
        66_000,
    )
    src_clean = _make_source_table_from_series(
        ctx,
        "src_clean_ref",
        "k int, s text",
        "i, 'ok_' || i::text",
        1,
        50,
    )

    t_meta = ctx.lamina_name("c_meta")
    t_pk = ctx.lamina_name("c_pk")
    t_mrk = ctx.lamina_name("c_mrk")
    t_bin = ctx.lamina_name("c_bin")
    t_mm = ctx.lamina_name("c_mm")
    t_dict = ctx.lamina_name("c_dict")
    t_bf = ctx.lamina_name("c_bf")
    t_clean = ctx.lamina_name("c_clean")

    for ln in (t_meta, t_pk, t_mrk, t_bin, t_mm, t_dict):
        ctx.exec_sql(
            f"SELECT lamina.convert_table_sorted({sql_literal(src_small)}::regclass, {sql_literal(ln)}, ARRAY['k']);"
        )
    ctx.exec_sql(
        f"SELECT lamina.convert_table_sorted({sql_literal(src_bf)}::regclass, {sql_literal(t_bf)}, ARRAY['k']);"
    )
    ctx.exec_sql(
        f"SELECT lamina.convert_table({sql_literal(src_clean)}::regclass, {sql_literal(t_clean)});"
    )

    def _pdir(ln: str) -> Path:
        ps = helpers.get_parts(ctx.cfg, ln)
        assert len(ps) == 1
        return helpers.resolve_part_dir(ctx.cfg, ps[0]["rel_path"])

    # Corrupt each table's target file BEFORE any query runs against it.
    # For bundled parts (PR #12), unpack sibling metadata before removing part.bundle so
    # PartReader reaches the exact target corrupted member.
    for t_unbundle in (t_pk, t_mrk, t_mm):
        td = _pdir(t_unbundle)
        bp = td / "part.bundle"
        if bp.is_file():
            for mname, mbytes in helpers._read_bundle_members(td).items():
                (td / mname).write_bytes(mbytes)
            bp.unlink()
    (_pdir(t_meta) / "part.meta").write_bytes(b"BAD!" + b"\xff\xff\xff\x7f")
    (_pdir(t_pk) / "primary.idx").write_bytes(b"\xff\xff\xff\xff" * 4)
    (_pdir(t_mrk) / "col_0.mrk").write_bytes(b"\x01\x02\x03")
    (_pdir(t_bin) / "col_0.bin").write_bytes(b"\xde\xad\xbe\xef" * 16)
    (_pdir(t_mm) / "col_1.mm").write_bytes(b"\x00" * 13)
    (_pdir(t_dict) / "col_1.dict").write_bytes(b"\x00\x00\x01\x00" + b"\xff" * 16)
    bf_pdir = _pdir(t_bf)
    assert (bf_pdir / "col_1.bf").is_file()
    (bf_pdir / "col_1.bf").write_bytes(b"NOT_ZSTD_CORRUPT_BLOOM")

    corrupt_queries = [
        (f"SELECT count(*) FROM {t_meta}", "part.meta"),
        (f"SELECT count(*) FROM {t_pk} WHERE k = 10", "primary.idx"),
        (f"SELECT count(*) FROM {t_mrk} WHERE k >= 0", "marks"),
        (f"SELECT sum(k) FROM {t_bin} WHERE k > 50", "pread"),
        (f"SELECT count(*) FROM {t_mm} WHERE s = 'dict_val_1'", ".mm"),
        (f"SELECT count(*) FROM {t_dict} WHERE s = 'dict_val_1'", "zstd"),
        (f"SELECT count(*) FROM {t_bf} WHERE s LIKE '%needle%'", "zstd decompress failed"),
    ]

    with ctx.open_session(on_error_stop=False) as sess:
        for q_sql, expected_substr in corrupt_queries:
            _assert_sql_error(
                ctx,
                f"SELECT q::text FROM lamina.query({sql_literal(q_sql)}) AS q;",
                sess=sess,
                expected_substr=expected_substr,
            )
            assert sess.execute("SELECT 1;", check=True).stdout.strip() == "1"

        assert pg_isready(ctx.cfg), "PostgreSQL unhealthy after corrupt disk queries"
        oracle.assert_lamina_matches_oracle(
            sess,
            f"SELECT count(*) AS cnt, sum(k) AS sm FROM {t_clean}",
            f"SELECT count(*) AS cnt, sum(k) AS sm FROM {src_clean}",
            int_cols=("cnt", "sm"),
            context="clean_table_after_corrupt_queries",
        )


@test_case(
    id="t4_s04_concurrent_dml_reconcile_rollback",
    tier=4,
    feature="F13",
    related_features=("F2",),
    description="Scenario 4: Concurrent disjoint-ID DML racing reconcile_table & compact_table + BEGIN/ROLLBACK atomicity",
)
def t4_s04_concurrent_dml_reconcile_rollback(ctx: VerusTestContext) -> None:
    # Part A: Concurrent DML + reconcile_table / compact_table
    src = _make_source_table_from_series(
        ctx,
        "src_conc",
        "id integer PRIMARY KEY, grp integer, payload text, amount bigint",
        "i::integer, (i % 10)::integer, 'init_' || i::text, (i * 10)::bigint",
        1,
        5_000,
    )
    lname = ctx.lamina_name("s04_conc")
    ctx.exec_sql(
        f"SELECT lamina.convert_table_sorted({sql_literal(src)}::regclass, {sql_literal(lname)}, ARRAY['grp', 'id']);"
    )

    barrier = threading.Barrier(4, timeout=60.0)
    errors: list[tuple[str, BaseException]] = []
    err_lock = threading.Lock()

    def _record_err(name: str, exc: BaseException) -> None:
        with err_lock:
            errors.append((name, exc))

    def worker_even() -> None:
        try:
            with ctx.open_session() as sess:
                barrier.wait()
                for b in range(5):
                    base_id = 10_000 + b * 40
                    lo = b * 1000 + 2
                    hi = (b + 1) * 1000
                    sess.execute(
                        f"""
                        INSERT INTO {src}
                        SELECT g, g % 10, 'w1_' || g::text, g * 3
                        FROM generate_series({base_id}, {base_id + 39}) AS g;
                        UPDATE {src}
                        SET amount = amount + 7, payload = 'u_even_' || id::text
                        WHERE id >= {lo} AND id < {hi} AND id % 2 = 0;
                        """
                    )
        except BaseException as exc:
            _record_err("worker_even", exc)

    def worker_odd() -> None:
        try:
            with ctx.open_session() as sess:
                barrier.wait()
                for b in range(5):
                    lo = b * 1000 + 1
                    hi = (b + 1) * 1000
                    sess.execute(
                        f"""
                        UPDATE {src}
                        SET amount = amount + 13, payload = 'u_odd_' || id::text
                        WHERE id >= {lo} AND id < {hi} AND id % 2 = 1 AND id % 5 <> 0;
                        DELETE FROM {src}
                        WHERE id >= {lo} AND id < {hi} AND id % 2 = 1 AND id % 5 = 0;
                        """
                    )
        except BaseException as exc:
            _record_err("worker_odd", exc)

    def reconciler_1() -> None:
        try:
            with ctx.open_session() as sess:
                barrier.wait()
                for _ in range(5):
                    sess.execute(f"SELECT lamina.reconcile_table({sql_literal(lname)});")
                    time.sleep(0.02)
        except BaseException as exc:
            _record_err("reconciler_1", exc)

    def reconciler_2() -> None:
        try:
            with ctx.open_session() as sess:
                barrier.wait()
                for idx in range(5):
                    fn = "compact_table" if idx % 2 == 0 else "reconcile_table"
                    sess.execute(f"SELECT lamina.{fn}({sql_literal(lname)});")
                    time.sleep(0.02)
        except BaseException as exc:
            _record_err("reconciler_2", exc)

    threads = [
        threading.Thread(target=worker_even),
        threading.Thread(target=worker_odd),
        threading.Thread(target=reconciler_1),
        threading.Thread(target=reconciler_2),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=120.0)
        assert not t.is_alive(), "Concurrent DML/reconcile thread hung"

    assert not errors, f"Concurrent thread errors: {errors}"

    ctx.exec_sql(f"SELECT lamina.reconcile_table({sql_literal(lname)});")
    sync = helpers.get_sync_state(ctx.cfg, lname)
    assert sync is not None
    assert sync["pending_inserts"] == 0, sync
    assert sync["needs_rebuild"] is False, sync
    parts = helpers.get_parts(ctx.cfg, lname)
    pids = [p["part_id"] for p in parts]
    assert pids == sorted(pids) and len(pids) == len(set(pids)), pids
    if pids:
        assert sync["next_part_id"] > max(pids), (sync, pids)

    verify_sql = f"SELECT id, grp, payload, amount FROM {lname} ORDER BY id ASC"
    oracle.assert_lamina_matches_oracle(
        ctx.cfg,
        verify_sql,
        verify_sql.replace(lname, src),
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "grp", "amount"),
        context="concurrent_dml_reconcile_parity",
    )

    # Part B: Rollback atomicity for convert_table_sorted and ingest_parquet
    src2 = _make_source_table_from_series(
        ctx,
        "src_rb",
        "id int, tag text",
        "i, 'rb_' || i::text",
        1,
        100,
    )
    lname_rb1 = ctx.lamina_name("rb_conv")
    lname_rb2 = ctx.lamina_name("rb_pq")
    tmp = ctx.make_tmp_dir("rb_pq")
    pq_path = helpers.write_parquet_file(tmp / "rb.parquet", [("id", "i32", [1, 2, 3])])

    db_oid = helpers.get_current_db_oid(ctx.cfg)
    pg_lamina_db_dir = helpers.get_pg_data_dir(ctx.cfg) / "pg_lamina" / str(db_oid)
    existing_tids = (
        {p.name for p in pg_lamina_db_dir.iterdir() if p.is_dir()}
        if pg_lamina_db_dir.is_dir()
        else set()
    )
    delta_before = {
        line.strip()
        for line in ctx.exec_sql(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'lamina' AND tablename LIKE '_delta_%';"
        ).stdout.splitlines()
        if line.strip()
    }

    with ctx.open_session() as sess:
        sess.execute(
            f"""
            BEGIN;
            SELECT lamina.convert_table_sorted({sql_literal(src2)}::regclass, {sql_literal(lname_rb1)}, ARRAY['id']);
            ROLLBACK;
            BEGIN;
            SELECT lamina.ingest_parquet({sql_literal(str(pq_path))}, {sql_literal(lname_rb2)}, NULL, NULL);
            ROLLBACK;
            """
        )

    for rb_name in (lname_rb1, lname_rb2):
        assert helpers.get_table_meta(ctx.cfg, rb_name) is None, rb_name
        assert helpers.get_parts(ctx.cfg, rb_name) == [], rb_name
        assert helpers.get_sync_state(ctx.cfg, rb_name) is None, rb_name
    assert helpers.list_source_triggers(ctx.cfg, src2) == []

    delta_after = {
        line.strip()
        for line in ctx.exec_sql(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'lamina' AND tablename LIKE '_delta_%';"
        ).stdout.splitlines()
        if line.strip()
    }
    assert delta_after == delta_before, (delta_before, delta_after)

    if pg_lamina_db_dir.is_dir():
        live_tids = {
            line.strip()
            for line in ctx.exec_sql("SELECT id::text FROM lamina.tables;").stdout.splitlines()
            if line.strip()
        }
        after_tids = {p.name for p in pg_lamina_db_dir.iterdir() if p.is_dir()}
        stray = after_tids - existing_tids - live_tids - {"_tmp"}
        assert not stray, f"Leftover directories after ROLLBACK: {stray}"


@test_case(
    id="t4_s05_crash_recovery_orphan_survival",
    tier=4,
    feature="F13",
    related_features=("F2",),
    description="Scenario 5: Ephemeral PG 17 cluster SIGQUIT crash (pg_ctl -m immediate) leaving orphan part dir + restart/orphan survival & parity",
)
def t4_s05_crash_recovery_orphan_survival(ctx: VerusTestContext) -> None:
    pg_bin = ctx.cfg.pg_bin
    port = _free_tcp_port(avoid=int(ctx.cfg.port) if str(ctx.cfg.port).isdigit() else 55437)

    base_tmp = Path(tempfile.mkdtemp(prefix="lmn5_"))
    sock_dir = base_tmp / "s"
    pgdata = base_tmp / "d"
    if (
        len(str(pgdata / "pg_lamina" / "engine.sock").encode("utf-8")) > 103
        or len(str(sock_dir / f".s.PGSQL.{port}").encode("utf-8")) > 103
    ):
        shutil.rmtree(base_tmp, ignore_errors=True)
        base_tmp = Path(tempfile.mkdtemp(prefix="lmn5_", dir="/tmp"))
        sock_dir = base_tmp / "s"
        pgdata = base_tmp / "d"

    sock_dir.mkdir(parents=True, exist_ok=True)
    assert len(str(sock_dir / f".s.PGSQL.{port}").encode("utf-8")) <= 103
    assert len(str(pgdata / "pg_lamina" / "engine.sock").encode("utf-8")) <= 103

    ephem_cfg = PgConfig(
        pg_bin=pg_bin,
        host=str(sock_dir),
        port=str(port),
        user="postgres",
        database="lamina_crash_test",
    )
    log_file = base_tmp / "pg.log"

    try:
        initdb_proc = subprocess.run(
            [
                ephem_cfg.binary("initdb"),
                "-D",
                str(pgdata),
                "-U",
                "postgres",
                "--auth-local=trust",
                "--auth-host=reject",
                "--encoding=UTF8",
                "--locale=C",
                "--data-checksums",
            ],
            capture_output=True,
            text=True,
            timeout=60.0,
            check=True,
        )
        assert initdb_proc.returncode == 0

        conf_path = pgdata / "postgresql.conf"
        with conf_path.open("a", encoding="utf-8") as fh:
            fh.write(
                "\n"
                "listen_addresses = ''\n"
                f"unix_socket_directories = '{sock_dir.as_posix()}'\n"
                f"port = {port}\n"
                "shared_preload_libraries = 'pg_lamina'\n"
                "lamina.reconcile_interval_ms = 0\n"
                "shared_buffers = '128MB'\n"
                "max_parallel_workers_per_gather = 4\n"
                "wal_level = replica\n"
            )

        pg_ctl(ephem_cfg, "start", data_dir=pgdata, log_file=log_file)
        for _ in range(40):
            if pg_isready(ephem_cfg):
                break
            time.sleep(0.1)
        assert pg_isready(ephem_cfg), f"Ephemeral PG failed to become ready:\n{log_file.read_text(errors='ignore')}"

        createdb(ephem_cfg, "lamina_crash_test")
        run_psql(ephem_cfg, "CREATE EXTENSION pg_lamina;")

        # Phase 1: Uncommitted reconcile_table -> SIGQUIT crash leaving orphan 1/ on disk
        run_psql(
            ephem_cfg,
            """
            CREATE TABLE heap_t (id integer, grp text, val bigint);
            INSERT INTO heap_t
            SELECT g, 'g_' || (g % 5)::text, (g * 10)::bigint
            FROM generate_series(1, 3000) AS g;
            SELECT lamina.convert_table_sorted('heap_t'::regclass, 'crash_tbl', ARRAY['grp']);
            INSERT INTO heap_t
            SELECT g, 'g_' || (g % 5)::text, (g * 10)::bigint
            FROM generate_series(3001, 3500) AS g;
            """,
        )
        meta1 = helpers.get_table_meta(ephem_cfg, "crash_tbl")
        assert meta1 is not None
        tid1 = meta1["id"]
        assert helpers.list_on_disk_part_ids(ephem_cfg, tid1) == [0]

        sess_uncommitted = PostgresSession(ephem_cfg)
        try:
            sess_uncommitted.execute(
                """
                BEGIN;
                SELECT lamina.reconcile_table('crash_tbl');
                """
            )
            deadline = time.monotonic() + 10.0
            disk_pids: list[int] = []
            while time.monotonic() < deadline:
                disk_pids = helpers.list_on_disk_part_ids(ephem_cfg, tid1)
                if 1 in disk_pids:
                    break
                time.sleep(0.05)
            assert 1 in disk_pids, f"Expected uncommitted orphan dir 1/ on disk, got {disk_pids}"

            # Fire SIGQUIT immediate stop while reconcile_table txn is still uncommitted
            pg_ctl(ephem_cfg, "stop", data_dir=pgdata, mode="immediate")
        finally:
            sess_uncommitted._abort_process()

        # Restart and inspect pre-crash committed catalog + surviving orphan dir
        pg_ctl(ephem_cfg, "start", data_dir=pgdata, log_file=log_file)
        for _ in range(40):
            if pg_isready(ephem_cfg):
                break
            time.sleep(0.1)
        assert pg_isready(ephem_cfg)

        parts_post_crash = helpers.get_parts(ephem_cfg, "crash_tbl")
        assert [p["part_id"] for p in parts_post_crash] == [0], parts_post_crash
        assert 0 in helpers.list_on_disk_part_ids(ephem_cfg, tid1)
        pre_crash_cnt = oracle.query_lamina(ephem_cfg, "SELECT count(*) AS n FROM crash_tbl")
        assert pre_crash_cnt == [{"n": 3000}], pre_crash_cnt

        # Reconcile removes orphan cleanly and publishes monotonic part_id >= 1
        run_psql(ephem_cfg, "SELECT lamina.reconcile_table('crash_tbl');")
        parts_recovered = helpers.get_parts(ephem_cfg, "crash_tbl")
        pids_rec = [p["part_id"] for p in parts_recovered]
        assert pids_rec == sorted(pids_rec) and max(pids_rec) >= 1, parts_recovered
        prof = oracle.profile_lamina(ephem_cfg, "SELECT count(*) AS n FROM crash_tbl")
        assert prof.get("engine") == "native_v2", prof
        oracle.assert_lamina_matches_oracle(
            ephem_cfg,
            "SELECT id, grp, val FROM crash_tbl ORDER BY id ASC",
            "SELECT id, grp, val FROM heap_t ORDER BY id ASC",
            ordered=True,
            int_cols=("id", "val"),
            context="s05_phase1_orphan_recovery",
        )

        # Phase 2a: Explicit pre-existing orphan dir at next_part_id before reconcile_table
        sync2 = helpers.get_sync_state(ephem_cfg, "crash_tbl")
        assert sync2 is not None
        next_pid = sync2["next_part_id"]
        orphan_dir = helpers.table_storage_dir(ephem_cfg, tid1) / str(next_pid)
        orphan_dir.mkdir(parents=True, exist_ok=True)
        (orphan_dir / "stale.bin").write_bytes(b"orphan_junk")
        run_psql(
            ephem_cfg,
            """
            INSERT INTO heap_t
            SELECT g, 'g_' || (g % 5)::text, (g * 10)::bigint
            FROM generate_series(3501, 3600) AS g;
            SELECT lamina.reconcile_table('crash_tbl');
            """,
        )
        oracle.assert_lamina_matches_oracle(
            ephem_cfg,
            "SELECT id, grp, val FROM crash_tbl ORDER BY id ASC",
            "SELECT id, grp, val FROM heap_t ORDER BY id ASC",
            ordered=True,
            int_cols=("id", "val"),
            context="s05_phase2a_preexisting_orphan",
        )

        # Phase 2b: Deterministic uncommitted ingest_parquet -> pg_ctl -m immediate stop leaving orphan part dir
        n_big = 40_000
        pq_big = helpers.write_parquet_file(
            base_tmp / "big_crash.parquet",
            [
                ("id", "i64", list(range(n_big))),
                ("grp", "i32", [i % 16 for i in range(n_big)]),
                ("tag", "utf8", [f"row_tag_{i % 64}_{i}" for i in range(n_big)]),
            ],
            row_group_size=20_000,
        )
        bg_sql = (
            f"SELECT lamina.ingest_parquet({sql_literal(str(pq_big))}, 'pq_crash_tbl', ARRAY['grp', 'id'], NULL);"
        )
        db_oid = helpers.get_current_db_oid(ephem_cfg)
        db_storage = pgdata / "pg_lamina" / str(db_oid)
        before_tids = (
            {p.name for p in db_storage.iterdir() if p.is_dir() and p.name != "_tmp"}
            if db_storage.is_dir()
            else set()
        )

        sess_pq = PostgresSession(ephem_cfg)
        try:
            sess_pq.execute(
                f"""
                BEGIN;
                {bg_sql}
                """
            )
            after_tids = (
                {p.name for p in db_storage.iterdir() if p.is_dir() and p.name != "_tmp"}
                if db_storage.is_dir()
                else set()
            )
            new_tids = after_tids - before_tids
            assert len(new_tids) == 1, (
                f"Expected 1 new uncommitted table dir, got before={before_tids}, after={after_tids}"
            )
            pq_orphan_tid = next(iter(new_tids))
            pq_orphan_part0_dirs = [
                p
                for p in (db_storage / pq_orphan_tid).iterdir()
                if p.is_dir() and re.match(r"^0(?:_g[0-9A-Za-z_-]+)?$", p.name)
            ]
            assert len(pq_orphan_part0_dirs) == 1, (
                f"Expected published uncommitted part dir 0[_g*] under {db_storage / pq_orphan_tid}, "
                f"got {[p.name for p in (db_storage / pq_orphan_tid).iterdir()]}"
            )

            # Fire SIGQUIT immediate stop while ingest_parquet txn is still uncommitted
            pg_ctl(ephem_cfg, "stop", data_dir=pgdata, mode="immediate")
        finally:
            sess_pq._abort_process()

        pg_ctl(ephem_cfg, "start", data_dir=pgdata, log_file=log_file)
        for _ in range(40):
            if pg_isready(ephem_cfg):
                break
            time.sleep(0.1)
        assert pg_isready(ephem_cfg)

        pq_meta = helpers.get_table_meta(ephem_cfg, "pq_crash_tbl")
        assert pq_meta is None, f"Expected pq_crash_tbl to be rolled back after crash, got {pq_meta}"
        # PR #13 cleans up uncommitted orphan directories on crash recovery, so pq_orphan_part0 may
        # already be removed; either way re-ingesting must succeed cleanly without os error 66.
        _ = pq_orphan_part0_dirs

        # Re-ingesting must succeed cleanly without os error 66 and match oracle parity
        run_psql(ephem_cfg, bg_sql)
        pq_cnt = oracle.query_lamina(ephem_cfg, "SELECT count(*) AS n FROM pq_crash_tbl")
        assert pq_cnt == [{"n": n_big}], pq_cnt
        pq_prof = oracle.profile_lamina(ephem_cfg, "SELECT count(*) AS n FROM pq_crash_tbl WHERE grp = 7")
        assert pq_prof.get("engine") == "native_v2", pq_prof
        pq_agg_sql = "SELECT grp, count(*) AS cnt, sum(id) AS sm FROM pq_crash_tbl GROUP BY grp ORDER BY grp ASC"
        pq_oracle_sql = (
            f"SELECT (i % 16)::integer AS grp, count(*)::bigint AS cnt, sum(i)::bigint AS sm "
            f"FROM generate_series(0, {n_big - 1}) AS g(i) GROUP BY (i % 16)::integer ORDER BY grp ASC"
        )
        pq_agg_prof = oracle.profile_lamina(ephem_cfg, pq_agg_sql)
        assert pq_agg_prof.get("engine") == "native_v2", pq_agg_prof
        oracle.assert_lamina_matches_oracle(
            ephem_cfg,
            pq_agg_sql,
            pq_oracle_sql,
            ordered=True,
            int_cols=("grp", "cnt", "sm"),
            context="s05_phase2b_pq_crash_recovery",
        )
    finally:
        try:
            if pgdata.is_dir() and (pgdata / "postmaster.pid").is_file():
                pg_ctl(ephem_cfg, "stop", data_dir=pgdata, mode="immediate", check=False)
        except Exception:
            pass
        shutil.rmtree(base_tmp, ignore_errors=True)


@test_case(
    id="t4_s06_multipart_parquet_append_compact",
    tier=4,
    feature="F12",
    related_features=("F4", "F7", "F8", "F11", "F13"),
    description="Scenario 6: Multi-part Parquet glob ingest + append_table + heap compact_table + EmptyRun16/REGEXP_REPLACE UTF-8 analytics",
)
def t4_s06_multipart_parquet_append_compact(ctx: VerusTestContext) -> None:
    tmp = ctx.make_tmp_dir("pq_glob")
    t0 = dt.datetime(2026, 6, 1, 0, 10, 0)
    t1 = dt.datetime(2026, 6, 1, 0, 20, 0)

    k0_a: list[int] = []
    ts_a: list[dt.datetime] = []
    url_a: list[str | None] = []
    tag_a: list[str] = []
    for i in range(10_000):
        if i < 8_500:
            k0_a.append(1)
            ts_a.append(t0)
            url_a.append("")
            tag_a.append("")
        else:
            k0_a.append(2 + (i % 4))
            ts_a.append(t1 if i % 2 == 0 else t0)
            if i % 31 == 0:
                url_a.append(None)
            elif i % 3 == 0:
                url_a.append(f"https://例え.jp/🚀/path_{i % 15}")
            else:
                url_a.append(f"https://api.example.com/v1/res_{i % 20}")
            tag_a.append("" if i % 11 == 0 else f"tag_{i % 5}")

    k0_b: list[int] = []
    ts_b: list[dt.datetime] = []
    url_b: list[str | None] = []
    tag_b: list[str] = []
    for i in range(6_000):
        k0_b.append(2 + (i % 4))
        ts_b.append(t0 if i % 3 == 0 else t1)
        if i % 29 == 0:
            url_b.append("")
        elif i % 5 == 0:
            url_b.append(f"https://例え.jp/🚀/extra_{i % 10}")
        else:
            url_b.append(f"https://cdn.example.org/assets/{i % 12}")
        tag_b.append("" if i % 29 == 0 else f"tag_{i % 5}")

    helpers.write_parquet_file(
        tmp / "part_a.parquet",
        [("k0", "i64", k0_a), ("ts", "timestamp", ts_a), ("url", "utf8", url_a), ("tag", "utf8", tag_a)],
        row_group_size=5000,
    )
    helpers.write_parquet_file(
        tmp / "part_b.parquet",
        [("k0", "i64", k0_b), ("ts", "timestamp", ts_b), ("url", "utf8", url_b), ("tag", "utf8", tag_b)],
        row_group_size=5000,
    )

    pq_tbl = ctx.lamina_name("s06_pq")
    glob_pat = str(tmp / "*.parquet")
    ctx.exec_sql(
        f"SELECT lamina.ingest_parquet({sql_literal(glob_pat)}, {sql_literal(pq_tbl)}, ARRAY['k0', 'ts'], NULL);"
    )

    # Mirror rows in PG heap oracle + append batch
    heap_pq_oracle = _make_source_table_from_series(
        ctx,
        "heap_pq_oracle",
        "k0 bigint, ts timestamp, url text, tag text",
        """
        CASE WHEN i <= 8500 THEN 1::bigint ELSE (2 + ((i - 1) % 4))::bigint END,
        CASE WHEN i <= 8500 THEN '2026-06-01 00:10:00'::timestamp
             WHEN (i - 1) % 2 = 0 THEN '2026-06-01 00:20:00'::timestamp
             ELSE '2026-06-01 00:10:00'::timestamp END,
        CASE WHEN i <= 8500 THEN ''
             WHEN (i - 1) % 31 = 0 THEN NULL
             WHEN (i - 1) % 3 = 0 THEN 'https://例え.jp/🚀/path_' || ((i - 1) % 15)::text
             ELSE 'https://api.example.com/v1/res_' || ((i - 1) % 20)::text END,
        CASE WHEN i <= 8500 THEN ''
             WHEN (i - 1) % 11 = 0 THEN ''
             ELSE 'tag_' || ((i - 1) % 5)::text END
        """,
        1,
        10_000,
    )
    ctx.exec_sql(
        f"""
        INSERT INTO {heap_pq_oracle}
        SELECT
            (2 + ((i - 1) % 4))::bigint,
            CASE WHEN (i - 1) % 3 = 0 THEN '2026-06-01 00:10:00'::timestamp ELSE '2026-06-01 00:20:00'::timestamp END,
            CASE
                WHEN (i - 1) % 29 = 0 THEN ''
                WHEN (i - 1) % 5 = 0 THEN 'https://例え.jp/🚀/extra_' || ((i - 1) % 10)::text
                ELSE 'https://cdn.example.org/assets/' || ((i - 1) % 12)::text
            END,
            CASE
                WHEN (i - 1) % 29 = 0 THEN ''
                ELSE 'tag_' || ((i - 1) % 5)::text
            END
        FROM generate_series(1, 6000) AS g(i);
        """
    )

    stg_append = _make_source_table_from_series(
        ctx,
        "stg_s06",
        "k0 bigint, ts timestamp, url text, tag text",
        "(10 + (i % 3))::bigint, '2026-06-01 00:30:00'::timestamp, 'https://例え.jp/🚀/app_' || (i % 8)::text, 'app_' || (i % 4)::text",
        1,
        1_500,
    )
    stg_append_copy = _make_source_table_from_series(
        ctx,
        "stg_s06_copy",
        "k0 bigint, ts timestamp, url text, tag text",
        "(10 + (i % 3))::bigint, '2026-06-01 00:30:00'::timestamp, 'https://例え.jp/🚀/app_' || (i % 8)::text, 'app_' || (i % 4)::text",
        1,
        1_500,
    )
    ctx.exec_sql(
        f"SELECT lamina.append_table({sql_literal(stg_append)}::regclass, {sql_literal(pq_tbl)}, 'drop');"
    )
    pq_parts = helpers.get_parts(ctx.cfg, pq_tbl)
    assert len(pq_parts) >= 2, pq_parts

    # Heap-backed convert_table_sorted + append_table x2 + compact_table
    heap_tbl = ctx.lamina_name("s06_heap")
    ctx.exec_sql(
        f"SELECT lamina.convert_table_sorted({sql_literal(heap_pq_oracle)}::regclass, {sql_literal(heap_tbl)}, ARRAY['k0', 'ts']);"
    )
    stg_h1 = _make_source_table_from_series(
        ctx,
        "stg_h1",
        "k0 bigint, ts timestamp, url text, tag text",
        "10::bigint, '2026-06-01 00:30:00'::timestamp, 'https://例え.jp/🚀/h1_' || (i % 5)::text, 'h1_' || (i % 3)::text",
        1,
        500,
    )
    stg_h1_copy = _make_source_table_from_series(
        ctx,
        "stg_h1_copy",
        "k0 bigint, ts timestamp, url text, tag text",
        "10::bigint, '2026-06-01 00:30:00'::timestamp, 'https://例え.jp/🚀/h1_' || (i % 5)::text, 'h1_' || (i % 3)::text",
        1,
        500,
    )
    stg_h2 = _make_source_table_from_series(
        ctx,
        "stg_h2",
        "k0 bigint, ts timestamp, url text, tag text",
        "11::bigint, '2026-06-01 00:30:00'::timestamp, '', ''",
        1,
        500,
    )
    stg_h2_copy = _make_source_table_from_series(
        ctx,
        "stg_h2_copy",
        "k0 bigint, ts timestamp, url text, tag text",
        "11::bigint, '2026-06-01 00:30:00'::timestamp, '', ''",
        1,
        500,
    )
    ctx.exec_sql(
        f"""
        SELECT lamina.append_table({sql_literal(stg_h1)}::regclass, {sql_literal(heap_tbl)}, 'drop');
        SELECT lamina.append_table({sql_literal(stg_h2)}::regclass, {sql_literal(heap_tbl)}, 'drop');
        """
    )
    assert len(helpers.get_parts(ctx.cfg, heap_tbl)) == 3
    ctx.exec_sql(f"SELECT lamina.compact_table({sql_literal(heap_tbl)});")
    heap_parts_after = helpers.get_parts(ctx.cfg, heap_tbl)
    assert len(heap_parts_after) == 2, heap_parts_after
    assert all(p["part_id"] >= 3 for p in heap_parts_after), heap_parts_after

    # Verify EmptyRun16 precondition (!any_nulls on k0, ts, tag) while url retains NULLs
    for tbl_name in (pq_tbl, heap_tbl):
        tbl_parts = helpers.get_parts(ctx.cfg, tbl_name)
        assert any(
            helpers.inspect_part_dir(helpers.resolve_part_dir(ctx.cfg, p["rel_path"]))["meta"]["columns"][2]["has_nulls"]
            for p in tbl_parts
        ), f"Expected url column to retain NULLs in {tbl_name}"
        for p in tbl_parts:
            cols_meta = helpers.inspect_part_dir(helpers.resolve_part_dir(ctx.cfg, p["rel_path"]))["meta"]["columns"]
            assert not cols_meta[0]["has_nulls"], cols_meta[0]
            assert not cols_meta[1]["has_nulls"], cols_meta[1]
            assert not cols_meta[3]["has_nulls"], cols_meta[3]

    def _run_suite(target_lname: str, oracle_sql_sub: str, label: str) -> None:
        q1 = (
            f"SELECT k0, EXTRACT(MINUTE FROM ts) AS m, url, count(*) AS cnt "
            f"FROM {target_lname} GROUP BY k0, EXTRACT(MINUTE FROM ts), url "
            f"ORDER BY cnt DESC, k0 ASC, m ASC, url ASC LIMIT 25"
        )
        q2 = (
            f"SELECT REGEXP_REPLACE(url, '^https?://([^/]+)/.*$', '\\1') AS host, "
            f"count(*) AS cnt, avg(length(url)) AS alen, avg(octet_length(url)) AS aoct "
            f"FROM {target_lname} WHERE url IS NOT NULL AND url <> '' "
            f"GROUP BY host ORDER BY host ASC"
        )
        q3_empty_run16 = (
            f"SELECT k0, EXTRACT(MINUTE FROM ts) AS m, tag, count(*) AS cnt "
            f"FROM {target_lname} GROUP BY k0, EXTRACT(MINUTE FROM ts), tag "
            f"ORDER BY cnt DESC, k0 ASC, m ASC, tag ASC LIMIT 30"
        )
        for q_sql, ordered, int_cols, float_cols in (
            (q1, True, ("k0", "m", "cnt"), ()),
            (q2, True, ("cnt",), ("alen", "aoct")),
            (q3_empty_run16, True, ("k0", "m", "cnt"), ()),
        ):
            prof = oracle.profile_lamina(ctx.cfg, q_sql, schema=ctx.schema_name)
            assert prof.get("engine") == "native_v2", prof
            oracle.assert_lamina_matches_oracle(
                ctx.cfg,
                q_sql,
                q_sql.replace(f"FROM {target_lname}", f"FROM {oracle_sql_sub}"),
                schema=ctx.schema_name,
                ordered=ordered,
                int_cols=int_cols,
                float_cols=float_cols,
                context=f"{label}: {q_sql}",
            )

    _run_suite(pq_tbl, f"(SELECT * FROM {heap_pq_oracle} UNION ALL SELECT * FROM {stg_append_copy}) AS _u", "s06_pq")
    _run_suite(
        heap_tbl,
        f"(SELECT * FROM {heap_pq_oracle} UNION ALL SELECT * FROM {stg_h1_copy} UNION ALL SELECT * FROM {stg_h2_copy}) AS _uh",
        "s06_heap",
    )


@test_case(
    id="t4_s07_full_ci_reproducibility",
    tier=4,
    feature="F3",
    related_features=("F1", "F2"),
    description="Scenario 7: Full CI & reproducibility workflow (lamina_core tests, pg_lamina tests, cargo fmt, verify-verus, lexer cheat scan, ci.yml)",
)
def t4_s07_full_ci_reproducibility(ctx: VerusTestContext) -> None:
    root = helpers.repo_root()
    target_dir = helpers.e2e_tmp_root() / "target"

    res_core = helpers.run_cargo_local(
        ["test", "-p", "lamina_core", "--locked"],
        env={"CARGO_TARGET_DIR": str(target_dir)},
    )
    assert res_core.ok

    pg_feat = f"pg{_pg_major()}"
    res_lib = helpers.run_cargo_local(
        ["test", "--lib", "--locked", "--no-default-features", "--features", pg_feat],
        env={"CARGO_TARGET_DIR": str(target_dir)},
    )
    assert res_lib.ok

    res_fmt = helpers.run_cargo_local(
        ["fmt", "--all", "--", "--check"],
        env={"CARGO_TARGET_DIR": str(target_dir)},
    )
    assert res_fmt.ok

    # Lexer-aware scan of crates/lamina_core/src for admit/assume/external/external_body/assume_specification
    bad_pat = re.compile(r"\b(?:r#)?(?:admit|assume)\s*(?:::\s*<[^>]*>\s*)?\(")
    paren_ext_pat = re.compile(
        r"\b(?:r#)?(?:verifier|verus_builtin)\s*\(\s*(?:r#)?external(?:_body)?\b"
    )
    hits: list[str] = []
    for rs_path in sorted((root / "crates" / "lamina_core" / "src").rglob("*.rs")):
        raw = rs_path.read_text(encoding="utf-8")
        masked = _strip_rust_comments(raw, mask_literals=True)
        masked_lines = masked.splitlines()
        for pat in (bad_pat, paren_ext_pat):
            for m in pat.finditer(masked):
                lineno = masked.count("\n", 0, m.start()) + 1
                snippet = (
                    masked_lines[lineno - 1].strip()
                    if 0 < lineno <= len(masked_lines)
                    else m.group(0)
                )
                hits.append(f"{rs_path.name}:{lineno}: {snippet}")
        hits.extend(_check_external_body_policy(rs_path, raw))
    assert not hits, "Forbidden admit/assume/external in lamina_core:\n" + "\n".join(hits)

    # Validate .github/workflows/ci.yml
    ci_text = (root / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    m_verus = re.search(r"(?ms)^  verus:\n(.*?)(?=^  [a-zA-Z0-9_-]+:\n|\Z)", ci_text)
    assert m_verus is not None, "Missing jobs.verus in ci.yml"
    verus_block = m_verus.group(1)
    assert 'toolchain: "1.100.1"' in verus_block
    assert "~/.verus/0.2026.12.13.c2ee748" in verus_block
    assert "bash scripts/verify-verus.sh" in verus_block
    assert "continue-on-error: true" not in verus_block

    m_native = re.search(r"(?ms)^  native-ubuntu:\n(.*?)(?=^  [a-zA-Z0-9_-]+:\n|\Z)", ci_text)
    assert m_native is not None, "Missing jobs.native-ubuntu in ci.yml"
    native_block = m_native.group(1)
    assert "cargo fmt --all -- --check" in native_block
    assert "cargo build --release --locked --no-default-features --features" in native_block

    m_rel = re.search(r"(?ms)^  release:\n(.*?)(?=^  [a-zA-Z0-9_-]+:\n|\Z)", ci_text)
    assert m_rel is not None, "Missing jobs.release in ci.yml"
    m_needs = re.search(r"needs:\s*\[([^\]]+)\]", m_rel.group(1))
    assert m_needs is not None and "verus" in [x.strip() for x in m_needs.group(1).split(",")]

    core_toml = tomllib.loads((root / "crates" / "lamina_core" / "Cargo.toml").read_text(encoding="utf-8"))
    assert core_toml["dependencies"]["vstd"] == "=0.0.0-2026-12-13-1030"

    res_verus = helpers.run_verify_verus(check=False)
    combined = res_verus.stdout + "\n" + res_verus.stderr
    assert res_verus.returncode == 0, f"verify-verus.sh failed (rc={res_verus.returncode}):\n{combined}"
    assert "0 errors" in combined, combined


@test_case(
    id="t4_s08_savepoint_and_16part_autocompact",
    tier=4,
    feature="F13",
    related_features=("F2",),
    description="CG-2/CG-3 coverage: nested SAVEPOINT/ROLLBACK TO/RELEASE + 16-part COMPACT_PART_THRESHOLD auto-rebuild on 17th insert",
)
def t4_s08_savepoint_and_16part_autocompact(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_sp16")
    lname = ctx.lamina_name("sp16")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id integer, v bigint);
        INSERT INTO {src} VALUES (1, 10), (2, 20);
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )
    meta = helpers.get_table_meta(ctx.cfg, lname)
    assert meta is not None
    tid = meta["id"]

    # CG-2: Nested savepoints + reconcile_table rollback + outer commit
    with ctx.open_session() as sess:
        sess.execute(
            f"""
            BEGIN;
            INSERT INTO {src} VALUES (3, 30);
            SAVEPOINT sp1;
            INSERT INTO {src} VALUES (4, 40);
            SAVEPOINT sp2;
            SELECT lamina.reconcile_table({sql_literal(lname)});
            ROLLBACK TO SAVEPOINT sp2;
            RELEASE SAVEPOINT sp1;
            COMMIT;
            """,
            check=True,
        )
        # Reconcile committed row (3, 30) and row (4, 40) from sp1, then test outer ROLLBACK
        sess.execute(
            f"SELECT lamina.reconcile_table({sql_literal(lname)});",
            check=True,
        )
        parts_after_sp = [p["part_id"] for p in helpers.get_parts(ctx.cfg, lname)]
        assert helpers.list_on_disk_part_ids(ctx.cfg, tid) == parts_after_sp

        sess.execute(
            f"""
            BEGIN;
            INSERT INTO {src} VALUES (5, 50);
            SELECT lamina.reconcile_table({sql_literal(lname)});
            ROLLBACK;
            """,
            check=True,
        )
        assert [p["part_id"] for p in helpers.get_parts(ctx.cfg, lname)] == parts_after_sp
        assert helpers.list_on_disk_part_ids(ctx.cfg, tid) == parts_after_sp

    # CG-3: Reach 16 parts via incremental flushes, then 17th insert triggers FullRebuild auto-compact
    cur_parts = len(helpers.get_parts(ctx.cfg, lname))
    next_id = 10
    while cur_parts < 16:
        ctx.exec_sql(
            f"""
            INSERT INTO {src} VALUES ({next_id}, {next_id * 10});
            SELECT lamina.reconcile_table({sql_literal(lname)});
            """
        )
        next_id += 1
        cur_parts = len(helpers.get_parts(ctx.cfg, lname))
    assert cur_parts == 16, f"Expected 16 parts before threshold, got {cur_parts}"

    ctx.exec_sql(
        f"""
        INSERT INTO {src} VALUES ({next_id}, {next_id * 10});
        SELECT lamina.reconcile_table({sql_literal(lname)});
        """
    )
    parts_compacted = helpers.get_parts(ctx.cfg, lname)
    assert len(parts_compacted) == 1, f"Expected auto-compaction to 1 part, got {parts_compacted}"
    assert parts_compacted[0]["part_id"] >= 16, parts_compacted
    assert helpers.list_on_disk_part_ids(ctx.cfg, tid) == [parts_compacted[0]["part_id"]]

    oracle.assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, v FROM {lname} ORDER BY id ASC",
        f"SELECT id, v FROM {src} ORDER BY id ASC",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "v"),
    )


@test_case(
    id="t4_s09_prepare_xact_bgworker_and_no_preload",
    tier=4,
    feature="F13",
    related_features=("F2",),
    description="BUG-1/CG-1 coverage: PREPARE TRANSACTION clean ERROR without SIGABRT, live reconcile_interval_ms=50 bgworker, and shared_preload_libraries='' fallback",
)
def t4_s09_prepare_xact_bgworker_and_no_preload(ctx: VerusTestContext) -> None:
    pg_bin = ctx.cfg.pg_bin or ""
    port1 = _free_tcp_port(avoid=int(ctx.cfg.port))
    port2 = _free_tcp_port(avoid=port1)

    base_tmp = Path(tempfile.mkdtemp(prefix="lmn9_"))
    if len(str(base_tmp / "d1" / "pg_lamina" / "engine.sock").encode("utf-8")) > 103:
        shutil.rmtree(base_tmp, ignore_errors=True)
        base_tmp = Path(tempfile.mkdtemp(prefix="lmn9_", dir="/tmp"))

    try:
        # --- Cluster 1: shared_preload_libraries='pg_lamina', reconcile_interval_ms=50, max_prepared_transactions=10 ---
        sock1 = base_tmp / "s1"
        pgdata1 = base_tmp / "d1"
        sock1.mkdir(parents=True, exist_ok=True)
        log1 = base_tmp / "pg1.log"
        cfg1 = PgConfig(
            pg_bin=pg_bin,
            host=str(sock1),
            port=str(port1),
            user="postgres",
            database="lamina_t9_bg",
        )
        subprocess.run(
            [
                cfg1.binary("initdb"),
                "-D",
                str(pgdata1),
                "-U",
                "postgres",
                "--auth-local=trust",
                "--auth-host=reject",
                "--encoding=UTF8",
                "--locale=C",
            ],
            capture_output=True,
            text=True,
            timeout=60.0,
            check=True,
        )
        with (pgdata1 / "postgresql.conf").open("a", encoding="utf-8") as fh:
            fh.write(
                "\n"
                "listen_addresses = ''\n"
                f"unix_socket_directories = '{sock1.as_posix()}'\n"
                f"port = {port1}\n"
                "shared_preload_libraries = 'pg_lamina'\n"
                "lamina.reconcile_interval_ms = 50\n"
                "max_prepared_transactions = 10\n"
                "shared_buffers = '64MB'\n"
            )
        pg_ctl(cfg1, "start", data_dir=pgdata1, log_file=log1)
        for _ in range(40):
            if pg_isready(cfg1):
                break
            time.sleep(0.1)
        assert pg_isready(cfg1), log1.read_text(errors="ignore")
        createdb(cfg1, "lamina_t9_bg")
        run_psql(cfg1, "CREATE EXTENSION pg_lamina;")

        run_psql(
            cfg1,
            """
            CREATE TABLE t_bg (id integer, val bigint);
            INSERT INTO t_bg VALUES (1, 10), (2, 20);
            SELECT lamina.convert_table('t_bg'::regclass, 'l_bg');
            """,
        )
        meta_bg = helpers.get_table_meta(cfg1, "l_bg")
        assert meta_bg is not None
        tid_bg = meta_bg["id"]

        # BUG-1: PREPARE TRANSACTION with pending fs ops must return clean SQL ERROR (no SIGABRT!)
        prep_res = run_psql(
            cfg1,
            """
            BEGIN;
            INSERT INTO t_bg VALUES (999, 999);
            SELECT lamina.reconcile_table('l_bg');
            PREPARE TRANSACTION 't5_probe_2pc';
            """,
            check=False,
        )
        assert prep_res.returncode != 0, "Expected PREPARE TRANSACTION with pending fs ops to error"
        assert "PREPARE TRANSACTION" in prep_res.stderr, prep_res.stderr
        assert pg_isready(cfg1), "PostgreSQL crashed after PREPARE TRANSACTION!"
        log1_text = log1.read_text(errors="ignore")
        assert "Abort trap" not in log1_text and "failed to initiate panic" not in log1_text, log1_text
        assert helpers.list_on_disk_part_ids(cfg1, tid_bg) == [
            p["part_id"] for p in helpers.get_parts(cfg1, "l_bg")
        ]

        # CG-1: Live bgworker auto-reconcile (reconcile_interval_ms = 50) after INSERT + UPDATE + SAVEPOINT
        run_psql(
            cfg1,
            """
            BEGIN;
            INSERT INTO t_bg VALUES (3, 30);
            SAVEPOINT sp_a;
            INSERT INTO t_bg VALUES (4, 40);
            ROLLBACK TO SAVEPOINT sp_a;
            UPDATE t_bg SET val = 200 WHERE id = 2;
            COMMIT;
            """,
        )
        deadline = time.monotonic() + 15.0
        synced = False
        while time.monotonic() < deadline:
            st = helpers.get_sync_state(cfg1, "l_bg")
            if st is not None and not st["needs_rebuild"] and st["pending_inserts"] == 0:
                synced = True
                break
            time.sleep(0.1)
        assert synced, f"Live bgworker auto-reconcile did not complete in time: {helpers.get_sync_state(cfg1, 'l_bg')}"
        oracle.assert_lamina_matches_oracle(
            cfg1,
            "SELECT id, val FROM l_bg ORDER BY id ASC",
            "SELECT id, val FROM t_bg ORDER BY id ASC",
            ordered=True,
            int_cols=("id", "val"),
            context="s09_live_bgworker_autoreconcile",
        )

        # BUG-I5-1 bgworker regression: append_table rows must survive auto-reconcile DELETE rebuilds
        run_psql(
            cfg1,
            """
            CREATE TABLE t_bg_app_s1 (id integer, val bigint);
            INSERT INTO t_bg_app_s1 SELECT g, g * 10 FROM generate_series(1, 50) g;
            CREATE TABLE t_bg_app_s2 (id integer, val bigint);
            INSERT INTO t_bg_app_s2 SELECT g, g * 10 FROM generate_series(51, 100) g;
            CREATE TABLE t_bg_app_s2_copy AS TABLE t_bg_app_s2;
            SELECT lamina.convert_table('t_bg_app_s1'::regclass, 'l_bg_app');
            SELECT lamina.append_table('t_bg_app_s2'::regclass, 'l_bg_app', 'drop');
            DELETE FROM t_bg_app_s1 WHERE id = 1;
            """,
        )
        deadline = time.monotonic() + 15.0
        synced = False
        while time.monotonic() < deadline:
            st = helpers.get_sync_state(cfg1, "l_bg_app")
            if st is not None and not st["needs_rebuild"] and st["pending_inserts"] == 0:
                synced = True
                break
            time.sleep(0.1)
        assert synced, f"Live bgworker auto-reconcile (BUG-I5-1 #1) did not complete: {helpers.get_sync_state(cfg1, 'l_bg_app')}"
        oracle.assert_lamina_matches_oracle(
            cfg1,
            "SELECT id, val FROM l_bg_app ORDER BY id ASC",
            "SELECT id, val FROM t_bg_app_s1 UNION ALL SELECT id, val FROM t_bg_app_s2_copy ORDER BY id ASC",
            ordered=True,
            int_cols=("id", "val"),
            context="s09_bgworker_append_after_first_delete",
        )
        # Second DELETE must ALSO preserve appended rows
        run_psql(cfg1, "DELETE FROM t_bg_app_s1 WHERE id = 2;")
        deadline = time.monotonic() + 15.0
        synced = False
        while time.monotonic() < deadline:
            st = helpers.get_sync_state(cfg1, "l_bg_app")
            if st is not None and not st["needs_rebuild"] and st["pending_inserts"] == 0:
                synced = True
                break
            time.sleep(0.1)
        assert synced, f"Live bgworker auto-reconcile (BUG-I5-1 #2) did not complete: {helpers.get_sync_state(cfg1, 'l_bg_app')}"
        oracle.assert_lamina_matches_oracle(
            cfg1,
            "SELECT id, val FROM l_bg_app ORDER BY id ASC",
            "SELECT id, val FROM t_bg_app_s1 UNION ALL SELECT id, val FROM t_bg_app_s2_copy ORDER BY id ASC",
            ordered=True,
            int_cols=("id", "val"),
            context="s09_bgworker_append_after_second_delete",
        )

        # Finding #5 E2E: unique _g<gen> path + savepoint/full rollback bgworker cache eviction
        run_psql(
            cfg1,
            """
            CREATE TABLE t_abort (id integer, v text);
            INSERT INTO t_abort VALUES (1, 'committed_v1');
            SELECT lamina.convert_table('t_abort'::regclass, 'l_abort');
            """,
        )
        parts_abort_init = helpers.get_parts(cfg1, "l_abort")
        assert len(parts_abort_init) == 1
        assert re.search(r"_g[0-9A-Za-z_-]+$", parts_abort_init[0]["rel_path"]), parts_abort_init

        with PostgresSession(cfg1) as sess_sp:
            sess_sp.execute(
                """
                BEGIN;
                SAVEPOINT sp1;
                INSERT INTO t_abort VALUES (2, 'sp_stale');
                SELECT lamina.reconcile_table('l_abort');
                """,
                check=True,
            )
            sp_parts = helpers.get_parts(sess_sp, "l_abort")
            sp_p1 = [p for p in sp_parts if p["part_id"] == 1]
            assert len(sp_p1) == 1, sp_parts
            rel_path_sp = sp_p1[0]["rel_path"]
            assert helpers.resolve_part_dir(cfg1, rel_path_sp).is_dir()
            # Warm bgworker part_cache & BIN_FILE_CACHE on the savepoint part
            sp_rows = oracle.query_lamina(sess_sp, "SELECT id, v FROM l_abort ORDER BY id ASC")
            assert sp_rows == [{"id": 1, "v": "committed_v1"}, {"id": 2, "v": "sp_stale"}], sp_rows

            sess_sp.execute("ROLLBACK TO SAVEPOINT sp1;", check=True)
            assert not helpers.resolve_part_dir(cfg1, rel_path_sp).exists(), (
                f"Savepoint-rolled-back dir still exists: {rel_path_sp}"
            )
            sess_sp.execute(
                """
                INSERT INTO t_abort VALUES (3, 'fresh_row');
                SELECT lamina.reconcile_table('l_abort');
                COMMIT;
                """,
                check=True,
            )
        new_parts = [p for p in helpers.get_parts(cfg1, "l_abort") if p["part_id"] == 1]
        assert len(new_parts) == 1 and new_parts[0]["rel_path"] != rel_path_sp, (
            rel_path_sp,
            new_parts,
        )
        assert oracle.query_lamina(cfg1, "SELECT id, v FROM l_abort ORDER BY id ASC") == [
            {"id": 1, "v": "committed_v1"},
            {"id": 3, "v": "fresh_row"},
        ]

        with PostgresSession(cfg1) as sess_rb:
            sess_rb.execute(
                """
                BEGIN;
                UPDATE t_abort SET v = 'aborted_rebuild' WHERE id = 1;
                SELECT lamina.reconcile_table('l_abort');
                """,
                check=True,
            )
            rb_rows = oracle.query_lamina(sess_rb, "SELECT id, v FROM l_abort ORDER BY id ASC")
            assert rb_rows == [
                {"id": 1, "v": "aborted_rebuild"},
                {"id": 3, "v": "fresh_row"},
            ], rb_rows
            sess_rb.execute("ROLLBACK;", check=True)
        run_psql(
            cfg1,
            """
            UPDATE t_abort SET v = 'committed_rebuild' WHERE id = 1;
            SELECT lamina.reconcile_table('l_abort');
            """,
        )
        assert oracle.query_lamina(cfg1, "SELECT id, v FROM l_abort ORDER BY id ASC") == [
            {"id": 1, "v": "committed_rebuild"},
            {"id": 3, "v": "fresh_row"},
        ]

        # Finding #9 E2E: transient Err(err_msg) in pg_lamina_reconcile_db_main sets needs_retry=true
        # and keeps _dirty/<db_oid> until source_relid is restored
        run_psql(
            cfg1,
            """
            CREATE TABLE t_err (id integer, val bigint);
            INSERT INTO t_err VALUES (1, 10);
            SELECT lamina.convert_table('t_err'::regclass, 'l_err');
            UPDATE lamina.tables SET source_relid = NULL WHERE name = 'l_err';
            INSERT INTO t_err VALUES (2, 20);
            """,
        )
        deadline = time.monotonic() + 10.0
        saw_err = False
        while time.monotonic() < deadline:
            st_err = helpers.get_sync_state(cfg1, "l_err")
            if st_err is not None and st_err.get("last_error"):
                saw_err = True
                break
            time.sleep(0.05)
        assert saw_err, f"Expected bgworker to record last_error: {helpers.get_sync_state(cfg1, 'l_err')}"

        db_oid1 = helpers.get_current_db_oid(cfg1)
        dirty_dir1 = pgdata1 / "pg_lamina" / "_dirty"
        time.sleep(0.15)  # > 3x reconcile_interval_ms = 50ms
        assert (dirty_dir1 / str(db_oid1)).exists() or (dirty_dir1 / f".inflight_{db_oid1}").exists(), (
            f"Dirty marker dropped after bgworker Err(err_msg): {list(dirty_dir1.iterdir()) if dirty_dir1.is_dir() else None}"
        )

        # Restore source_relid directly in catalog (no DML/DDL triggers fired, no restart) -> worker must retry and clear
        run_psql(cfg1, "UPDATE lamina.tables SET source_relid = 't_err'::regclass WHERE name = 'l_err';")
        deadline = time.monotonic() + 10.0
        recovered = False
        while time.monotonic() < deadline:
            st_rec = helpers.get_sync_state(cfg1, "l_err")
            if (
                st_rec is not None
                and not st_rec["needs_rebuild"]
                and st_rec["pending_inserts"] == 0
                and st_rec.get("last_error") is None
            ):
                recovered = True
                break
            time.sleep(0.05)
        assert recovered, f"Bgworker did not retry after Err(err_msg): {helpers.get_sync_state(cfg1, 'l_err')}"
        assert oracle.query_lamina(cfg1, "SELECT count(*) AS n, sum(val) AS s FROM l_err") == [
            {"n": 2, "s": 30}
        ]
        pg_ctl(cfg1, "stop", data_dir=pgdata1, mode="fast")

        # --- Cluster 2: shared_preload_libraries = '' (in-process fallback without bgworker socket) ---
        sock2 = base_tmp / "s2"
        pgdata2 = base_tmp / "d2"
        sock2.mkdir(parents=True, exist_ok=True)
        log2 = base_tmp / "pg2.log"
        cfg2 = PgConfig(
            pg_bin=pg_bin,
            host=str(sock2),
            port=str(port2),
            user="postgres",
            database="lamina_t9_nopreload",
        )
        subprocess.run(
            [
                cfg2.binary("initdb"),
                "-D",
                str(pgdata2),
                "-U",
                "postgres",
                "--auth-local=trust",
                "--auth-host=reject",
                "--encoding=UTF8",
                "--locale=C",
            ],
            capture_output=True,
            text=True,
            timeout=60.0,
            check=True,
        )
        with (pgdata2 / "postgresql.conf").open("a", encoding="utf-8") as fh:
            fh.write(
                "\n"
                "listen_addresses = ''\n"
                f"unix_socket_directories = '{sock2.as_posix()}'\n"
                f"port = {port2}\n"
                "shared_preload_libraries = ''\n"
                "shared_buffers = '64MB'\n"
            )
        pg_ctl(cfg2, "start", data_dir=pgdata2, log_file=log2)
        for _ in range(40):
            if pg_isready(cfg2):
                break
            time.sleep(0.1)
        assert pg_isready(cfg2), log2.read_text(errors="ignore")
        createdb(cfg2, "lamina_t9_nopreload")
        run_psql(cfg2, "CREATE EXTENSION pg_lamina;")
        assert not (pgdata2 / "pg_lamina" / "engine.sock").exists()

        run_psql(
            cfg2,
            """
            CREATE TABLE t_np (k integer, v bigint, s text);
            INSERT INTO t_np SELECT g % 4, g::bigint * 10, 's_' || (g % 3)::text
            FROM generate_series(1, 200) AS g;
            SELECT lamina.convert_table('t_np'::regclass, 'l_np');
            """,
        )
        for q, ordered, int_cols in (
            ("SELECT count(*) AS cnt, sum(v) AS sv FROM l_np", False, ("cnt", "sv")),
            ("SELECT k, count(*) AS cnt, sum(v) AS sv FROM l_np GROUP BY k ORDER BY k ASC", True, ("k", "cnt", "sv")),
            ("SELECT k, v, s FROM l_np WHERE k = 1 ORDER BY v ASC LIMIT 5", True, ("k", "v")),
        ):
            oracle.assert_lamina_matches_oracle(
                cfg2,
                q,
                q.replace("l_np", "t_np"),
                ordered=ordered,
                int_cols=int_cols,
                context=f"s09_no_preload: {q}",
            )
        pg_ctl(cfg2, "stop", data_dir=pgdata2, mode="fast")
    finally:
        for d, c in (("d1", port1), ("d2", port2)):
            p = base_tmp / d
            if (p / "postmaster.pid").is_file():
                subprocess.run(
                    [
                        str(Path(pg_bin) / "pg_ctl") if pg_bin else "pg_ctl",
                        "-D",
                        str(p),
                        "-m",
                        "immediate",
                        "-w",
                        "stop",
                    ],
                    capture_output=True,
                )
        shutil.rmtree(base_tmp, ignore_errors=True)


def _wait_ungranted_lock(
    ctx: VerusTestContext,
    rel_qname: str,
    mode: str = "AccessExclusiveLock",
    timeout_s: float = 10.0,
) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        res = ctx.exec_sql(
            f"""
            SELECT count(*)
            FROM pg_locks
            WHERE relation = {sql_literal(rel_qname)}::regclass
              AND mode = {sql_literal(mode)}
              AND NOT granted;
            """
        )
        if res.stdout.strip() == "1":
            return
        time.sleep(0.05)
    raise AssertionError(f"Timed out waiting for ungranted {mode} on {rel_qname}")


@test_case(
    id="t4_s10_snapshot_freshness_post_lock",
    tier=4,
    feature="F13",
    related_features=("F2",),
    description="Issue #2: convert_table and append_table capture post-lock snapshot after waiting on concurrent READ COMMITTED writers",
)
def t4_s10_snapshot_freshness_post_lock(ctx: VerusTestContext) -> None:
    # Subtest 1: convert_table waits on concurrent READ COMMITTED writer holding RowExclusiveLock
    src = ctx.qname("src_s10_conv")
    dst = ctx.lamina_name("s10_conv")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id integer, tag text);
        INSERT INTO {src} VALUES (1, 'init');
        """
    )

    with ctx.open_session() as sess_w:
        sess_w.execute("BEGIN; INSERT INTO src_s10_conv VALUES (2, 'concurrent_commit');", check=True)
        conv_err: list[BaseException] = []

        def _run_convert() -> None:
            try:
                with ctx.open_session() as sess_c:
                    sess_c.execute(
                        f"SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(dst)});",
                        check=True,
                    )
            except BaseException as exc:  # noqa: BLE001
                conv_err.append(exc)

        th = threading.Thread(target=_run_convert, daemon=True)
        th.start()
        _wait_ungranted_lock(ctx, src, "AccessExclusiveLock")
        sess_w.execute("COMMIT;", check=True)
        th.join(timeout=15.0)
        assert not th.is_alive(), "convert_table thread timed out"
        assert not conv_err, f"convert_table failed: {conv_err[0]}"

    assert oracle.query_lamina(ctx.cfg, f"SELECT id, tag FROM {dst} ORDER BY id ASC") == [
        {"id": 1, "tag": "init"},
        {"id": 2, "tag": "concurrent_commit"},
    ]
    meta = helpers.get_table_meta(ctx.cfg, dst)
    assert meta is not None and meta["row_count"] == 2, meta

    # Subtest 2: append_table(..., 'drop') and append_table(..., 'truncate') wait on concurrent writer
    for mode, stg_name, base_id in (("drop", "stg_s10_drop", 10), ("truncate", "stg_s10_trunc", 30)):
        stg_q = ctx.qname(stg_name)
        ctx.exec_sql(
            f"""
            CREATE TABLE {stg_q} (id integer, tag text);
            INSERT INTO {stg_q} VALUES ({base_id}, '{mode}_s1');
            """
        )
        with ctx.open_session() as sess_w:
            sess_w.execute(
                f"BEGIN; INSERT INTO {stg_q} VALUES ({base_id + 1}, '{mode}_s2');",
                check=True,
            )
            app_err: list[BaseException] = []

            def _run_append(stg=stg_q, m=mode) -> None:
                try:
                    with ctx.open_session() as sess_a:
                        sess_a.execute(
                            f"SELECT lamina.append_table({sql_literal(stg)}::regclass, {sql_literal(dst)}, {sql_literal(m)});",
                            check=True,
                        )
                except BaseException as exc:  # noqa: BLE001
                    app_err.append(exc)

            th = threading.Thread(target=_run_append, daemon=True)
            th.start()
            _wait_ungranted_lock(ctx, stg_q, "AccessExclusiveLock")
            sess_w.execute("COMMIT;", check=True)
            th.join(timeout=15.0)
            assert not th.is_alive(), f"append_table({mode}) thread timed out"
            assert not app_err, f"append_table({mode}) failed: {app_err[0]}"

        if mode == "drop":
            assert ctx.exec_sql(f"SELECT to_regclass({sql_literal(stg_q)}) IS NULL;").stdout.strip() == "t"
        else:
            assert ctx.exec_sql(f"SELECT count(*) FROM {stg_q};").stdout.strip() == "0"

    actual_rows = oracle.query_lamina(ctx.cfg, f"SELECT id, tag FROM {dst} ORDER BY id ASC")
    expected_rows = [
        {"id": 1, "tag": "init"},
        {"id": 2, "tag": "concurrent_commit"},
        {"id": 10, "tag": "drop_s1"},
        {"id": 11, "tag": "drop_s2"},
        {"id": 30, "tag": "truncate_s1"},
        {"id": 31, "tag": "truncate_s2"},
    ]
    assert actual_rows == expected_rows, f"actual={actual_rows} expected={expected_rows}"


@test_case(
    id="t4_s11_isolation_rejection_concurrent_rebuild_delete",
    tier=4,
    feature="F13",
    related_features=("F2",),
    description="Issue #7: REPEATABLE READ / SERIALIZABLE entrypoints rejected cleanly across concurrent rebuilds/deletes, READ COMMITTED with prior XID stays consistent",
)
def t4_s11_isolation_rejection_concurrent_rebuild_delete(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_s11")
    stg = ctx.qname("stg_s11")
    unrel = ctx.qname("unrel_s11")
    dst = ctx.lamina_name("s11_tbl")
    bad_dst = ctx.lamina_name("s11_bad")
    bad_dst2 = ctx.lamina_name("s11_bad2")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id integer, v integer);
        INSERT INTO {src} SELECT g, g * 10 FROM generate_series(1, 100) g;
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(dst)});
        CREATE TABLE {stg} (id integer, v integer);
        INSERT INTO {stg} VALUES (101, 1010);
        CREATE TABLE {unrel} (x integer);
        """
    )

    # Subtest 1: Concurrent REPEATABLE READ / SERIALIZABLE readers across rebuild & delete
    for iso_level in ("REPEATABLE READ", "SERIALIZABLE"):
        with ctx.open_session() as sess_r, ctx.open_session() as sess_w:
            sess_r.execute(f"BEGIN ISOLATION LEVEL {iso_level}; SELECT 1;", check=True)
            sess_w.execute(
                f"""
                UPDATE {src} SET v = v + 1 WHERE id <= 10;
                SELECT lamina.reconcile_table({sql_literal(dst)});
                """,
                check=True,
            )
            _assert_sql_error(
                ctx,
                f"SELECT * FROM lamina.query({sql_literal(f'SELECT count(*) AS n FROM {dst}')});",
                sess=sess_r,
                expected_substr="READ COMMITTED",
            )
            sess_r.execute("ROLLBACK;", check=True)

        # Subtest 2: All 9 entrypoints rejected in this isolation level
        entrypoints = [
            f"SELECT * FROM lamina.query({sql_literal(f'SELECT count(*) FROM {dst}')});",
            f"SELECT * FROM lamina.profile_query({sql_literal(f'SELECT count(*) FROM {dst}')});",
            f"SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(bad_dst)});",
            f"SELECT lamina.convert_table_sorted({sql_literal(src)}::regclass, {sql_literal(bad_dst2)}, ARRAY['id']);",
            f"SELECT lamina.append_table({sql_literal(stg)}::regclass, {sql_literal(dst)}, 'keep');",
            f"SELECT lamina.reconcile_table({sql_literal(dst)});",
            f"SELECT lamina.flush_table({sql_literal(dst)});",
            f"SELECT lamina.compact_table({sql_literal(dst)});",
            "SELECT lamina.reconcile_all();",
        ]
        for stmt in entrypoints:
            with ctx.open_session() as sess_iso:
                sess_iso.execute(f"BEGIN ISOLATION LEVEL {iso_level}; SELECT 1;", check=True)
                _assert_sql_error(ctx, stmt, sess=sess_iso, expected_substr="READ COMMITTED")
                sess_iso.execute("ROLLBACK;", check=True)

    # Subtest 3: Concurrent READ COMMITTED reader with prior XID across rebuild & delete
    with ctx.open_session() as sess_rc, ctx.open_session() as sess_w:
        sess_rc.execute(f"BEGIN; INSERT INTO {unrel} VALUES (1);", check=True)
        sess_w.execute(
            f"""
            UPDATE {src} SET v = v + 5 WHERE id <= 5;
            SELECT lamina.reconcile_table({sql_literal(dst)});
            """,
            check=True,
        )
        rows = oracle.query_lamina(sess_rc, f"SELECT count(*) AS n FROM {dst}")
        assert rows == [{"n": 100}], rows

        # Concurrent delete in sess_w while sess_rc holds an open READ COMMITTED tx with prior XID
        sess_w.execute(f"DELETE FROM lamina.tables WHERE name = {sql_literal(dst)};", check=True)
        _assert_sql_error(
            ctx,
            f"SELECT * FROM lamina.query({sql_literal(f'SELECT count(*) AS n FROM {dst}')});",
            sess=sess_rc,
            expected_substr="not found",
        )
        sess_rc.execute("ROLLBACK;", check=True)

    # Repeat concurrent DELETE test while a REPEATABLE READ reader has frozen snapshot
    ctx.exec_sql(f"SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(dst)});")
    with ctx.open_session() as sess_rr, ctx.open_session() as sess_w:
        sess_rr.execute("BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1;", check=True)
        sess_w.execute(f"DELETE FROM lamina.tables WHERE name = {sql_literal(dst)};", check=True)
        _assert_sql_error(
            ctx,
            f"SELECT * FROM lamina.query({sql_literal(f'SELECT count(*) AS n FROM {dst}')});",
            sess=sess_rr,
            expected_substr="READ COMMITTED",
        )
        sess_rr.execute("ROLLBACK;", check=True)
    assert pg_isready(ctx.cfg)


@test_case(
    id="t4_s12_append_integrity_and_heap_rewrite",
    tier=4,
    feature="F13",
    related_features=("F2",),
    description="Issues #1 & #10: self-append guard, schema_changed is_appended preservation/recovery, live bgworker auto-reconcile on ALTER TABLE rewrite, and no-preload fresh-session ALTER TABLE auto-load",
)
def t4_s12_append_integrity_and_heap_rewrite(ctx: VerusTestContext) -> None:
    # --- Part 1: Self-append guard across drop/truncate/keep ---
    src = ctx.qname("src_s12_self")
    dst = ctx.lamina_name("s12_self")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id integer, val text);
        INSERT INTO {src} VALUES (1, 'a'), (2, 'b');
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(dst)});
        """
    )
    for mode in ("drop", "truncate", "keep"):
        _assert_sql_error(
            ctx,
            f"SELECT lamina.append_table({sql_literal(src)}::regclass, {sql_literal(dst)}, {sql_literal(mode)});",
            expected_substr="cannot append linked source heap table",
        )
    assert ctx.exec_sql(f"SELECT count(*) FROM {src};").stdout.strip() == "2"
    meta_self = helpers.get_table_meta(ctx.cfg, dst)
    assert meta_self is not None and meta_self["row_count"] == 2, meta_self
    assert len(helpers.get_parts(ctx.cfg, dst)) == 1

    # --- Part 1b: Concurrency / Lock-Order Freedom (no 40P01 deadlocks) ---
    def _wait_blocked_query(substr: str, timeout_s: float = 10.0) -> None:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            res = ctx.exec_sql(
                f"""
                SELECT count(*)
                FROM pg_stat_activity
                WHERE datname = current_database()
                  AND pid <> pg_backend_pid()
                  AND state = 'active'
                  AND wait_event_type = 'Lock'
                  AND query LIKE {sql_literal(f'%{substr}%')};
                """
            )
            if int(res.stdout.strip() or "0") >= 1:
                return
            time.sleep(0.05)
        raise AssertionError(f"Timed out waiting for lock-blocked query matching {substr!r}")

    dl_src = ctx.qname("dl_src_s12")
    dl_ext = ctx.qname("dl_ext_s12")
    dl_dst = ctx.lamina_name("s12_dl")
    ctx.exec_sql(
        f"""
        CREATE TABLE {dl_src} (id integer, val text);
        INSERT INTO {dl_src} VALUES (1, 'a');
        SELECT lamina.convert_table({sql_literal(dl_src)}::regclass, {sql_literal(dl_dst)});
        CREATE TABLE {dl_ext} (id integer, val text);
        INSERT INTO {dl_ext} VALUES (2, 'b');
        """
    )

    # 1b-i: Session A (BEGIN; INSERT) -> Session B (append_table) -> Session A (reconcile_table; COMMIT)
    with ctx.open_session() as sess_a:
        sess_a.execute(f"BEGIN; INSERT INTO {dl_src} VALUES (3, 'c');", check=True)
        err_b: list[BaseException] = []

        def _run_dl_append() -> None:
            try:
                with ctx.open_session() as sess_b:
                    sess_b.execute(
                        f"SELECT lamina.append_table({sql_literal(dl_ext)}::regclass, {sql_literal(dl_dst)}, 'keep');",
                        check=True,
                    )
            except BaseException as exc:  # noqa: BLE001
                err_b.append(exc)

        th_b = threading.Thread(target=_run_dl_append, daemon=True)
        th_b.start()
        _wait_blocked_query("append_table")
        sess_a.execute(f"SELECT lamina.reconcile_table({sql_literal(dl_dst)}); COMMIT;", check=True)
        th_b.join(timeout=15.0)
        assert not th_b.is_alive(), "concurrent append_table timed out"
        assert not err_b, f"concurrent append_table vs INSERT+reconcile failed (deadlock?): {err_b[0]}"

    assert oracle.query_lamina(ctx.cfg, f"SELECT id, val FROM {dl_dst} ORDER BY id ASC") == [
        {"id": 1, "val": "a"},
        {"id": 2, "val": "b"},
        {"id": 3, "val": "c"},
    ]

    # 1b-ii: Session A (BEGIN; INSERT) -> Session B (reconcile_table) -> Session A (reconcile_table; COMMIT)
    with ctx.open_session() as sess_a:
        sess_a.execute(f"BEGIN; INSERT INTO {dl_src} VALUES (4, 'd');", check=True)
        err_b2: list[BaseException] = []

        def _run_dl_reconcile() -> None:
            try:
                with ctx.open_session() as sess_b:
                    sess_b.execute(
                        f"SELECT lamina.reconcile_table({sql_literal(dl_dst)});",
                        check=True,
                    )
            except BaseException as exc:  # noqa: BLE001
                err_b2.append(exc)

        th_b2 = threading.Thread(target=_run_dl_reconcile, daemon=True)
        th_b2.start()
        _wait_blocked_query("reconcile_table")
        sess_a.execute(f"SELECT lamina.reconcile_table({sql_literal(dl_dst)}); COMMIT;", check=True)
        th_b2.join(timeout=15.0)
        assert not th_b2.is_alive(), "concurrent reconcile_table timed out"
        assert not err_b2, f"concurrent reconcile_table vs INSERT+reconcile failed (deadlock?): {err_b2[0]}"

    assert oracle.query_lamina(ctx.cfg, f"SELECT id, val FROM {dl_dst} ORDER BY id ASC") == [
        {"id": 1, "val": "a"},
        {"id": 2, "val": "b"},
        {"id": 3, "val": "c"},
        {"id": 4, "val": "d"},
    ]

    # 1b-iii: Multi-worker concurrency stress (4 append_table + 4 INSERT+reconcile_table)
    stress_exts = []
    for i in range(4):
        qext = ctx.qname(f"dl_stress_ext_{i}")
        stress_exts.append(qext)
        ctx.exec_sql(
            f"""
            CREATE TABLE {qext} (id integer, val text);
            INSERT INTO {qext} VALUES ({100 + i}, 'ext_{i}');
            """
        )

    barrier = threading.Barrier(8, timeout=30.0)
    stress_errs: list[BaseException] = []
    stress_lock = threading.Lock()

    def _stress_append(ext_q: str) -> None:
        try:
            with ctx.open_session() as s:
                barrier.wait()
                s.execute(
                    f"SELECT lamina.append_table({sql_literal(ext_q)}::regclass, {sql_literal(dl_dst)}, 'drop');",
                    check=True,
                )
        except BaseException as exc:  # noqa: BLE001
            with stress_lock:
                stress_errs.append(exc)

    def _stress_insert_reconcile(row_id: int) -> None:
        try:
            with ctx.open_session() as s:
                barrier.wait()
                s.execute(
                    f"""
                    BEGIN;
                    INSERT INTO {dl_src} VALUES ({row_id}, 'ins_{row_id}');
                    SELECT lamina.reconcile_table({sql_literal(dl_dst)});
                    COMMIT;
                    """,
                    check=True,
                )
        except BaseException as exc:  # noqa: BLE001
            with stress_lock:
                stress_errs.append(exc)

    threads = [threading.Thread(target=_stress_append, args=(q,)) for q in stress_exts] + [
        threading.Thread(target=_stress_insert_reconcile, args=(200 + i,)) for i in range(4)
    ]
    for th in threads:
        th.start()
    for th in threads:
        th.join(timeout=30.0)
        assert not th.is_alive(), "concurrency stress thread timed out"
    assert not stress_errs, f"concurrency stress errors (expected 0 deadlocks): {stress_errs}"
    stress_rows = oracle.query_lamina(ctx.cfg, f"SELECT count(*) AS n FROM {dl_dst}")
    assert stress_rows == [{"n": 12}], stress_rows

    # --- Part 2: schema_changed is_appended preservation + NOT NULL error & recovery ---
    ae_src = ctx.qname("src_s12_ae")
    ae_stg = ctx.qname("stg_s12_ae")
    ae_dst = ctx.lamina_name("s12_ae")
    ctx.exec_sql(
        f"""
        CREATE TABLE {ae_src} (id integer, drop_me integer, val text);
        INSERT INTO {ae_src} VALUES (1, 10, 'h1'), (2, 20, 'h2');
        SELECT lamina.convert_table_sorted({sql_literal(ae_src)}::regclass, {sql_literal(ae_dst)}, ARRAY['id']);
        CREATE TABLE {ae_stg} (id integer, drop_me integer, val text);
        INSERT INTO {ae_stg} VALUES (3, 30, 'a1'), (4, 40, 'a2');
        SELECT lamina.append_table({sql_literal(ae_stg)}::regclass, {sql_literal(ae_dst)}, 'drop');
        TRUNCATE {ae_src};
        INSERT INTO {ae_src} VALUES (1, 10, 'h1'), (2, 20, 'h2');
        ALTER TABLE {ae_src} DROP COLUMN drop_me;
        ALTER TABLE {ae_src} ADD COLUMN tag text DEFAULT 'dflt';
        ALTER TABLE {ae_src} ALTER COLUMN id TYPE bigint;
        SELECT lamina.reconcile_table({sql_literal(ae_dst)});
        """
    )
    ae_rows = oracle.query_lamina(ctx.cfg, f"SELECT id, tag, val FROM {ae_dst} ORDER BY id ASC")
    assert ae_rows == [
        {"id": 1, "tag": "dflt", "val": "h1"},
        {"id": 2, "tag": "dflt", "val": "h2"},
        {"id": 3, "tag": "dflt", "val": "a1"},
        {"id": 4, "tag": "dflt", "val": "a2"},
    ], ae_rows
    ae_parts = helpers.get_parts(ctx.cfg, ae_dst)
    app_rel_res = ctx.exec_sql(
        f"""
        SELECT p.rel_path
        FROM lamina.parts p JOIN lamina.tables t ON t.id = p.table_id
        WHERE t.name = {sql_literal(ae_dst)} AND p.is_appended
        ORDER BY p.part_id;
        """
    )
    old_app_rel = [r.strip() for r in app_rel_res.stdout.splitlines() if r.strip()]
    assert len(old_app_rel) == 1, ae_parts
    meta_ae = helpers.get_table_meta(ctx.cfg, ae_dst)
    assert meta_ae is not None
    assert helpers.list_on_disk_part_ids(ctx.cfg, meta_ae["id"]) == [
        p["part_id"] for p in ae_parts
    ]

    # Trigger clean NOT NULL failure on appended migration, then recover by adding DEFAULT
    ctx.exec_sql(
        f"""
        TRUNCATE {ae_src};
        ALTER TABLE {ae_src} ADD COLUMN req integer NOT NULL;
        """
    )
    _assert_sql_error(
        ctx,
        f"SELECT lamina.reconcile_table({sql_literal(ae_dst)});",
        expected_substr="has no default value",
    )
    cur_app_rel = [
        r.strip()
        for r in ctx.exec_sql(
            f"""
            SELECT p.rel_path
            FROM lamina.parts p JOIN lamina.tables t ON t.id = p.table_id
            WHERE t.name = {sql_literal(ae_dst)} AND p.is_appended
            ORDER BY p.part_id;
            """
        ).stdout.splitlines()
        if r.strip()
    ]
    assert cur_app_rel == old_app_rel
    ctx.exec_sql(
        f"""
        INSERT INTO {ae_src} (id, val, tag, req) VALUES (1, 'h1', 'dflt', 100);
        ALTER TABLE {ae_src} ALTER COLUMN req SET DEFAULT 555;
        SELECT lamina.reconcile_table({sql_literal(ae_dst)});
        """
    )
    rec_rows = oracle.query_lamina(ctx.cfg, f"SELECT id, req FROM {ae_dst} ORDER BY id ASC")
    assert rec_rows == [
        {"id": 1, "req": 100},
        {"id": 3, "req": 555},
        {"id": 4, "req": 555},
    ], rec_rows

    # --- Part 2b: RENAME COLUMN on sorted table with is_appended parts preserves sort_keys & PrimaryKeyIndex ---
    sk_src = ctx.qname("src_s12_sk_ren")
    sk_stg = ctx.qname("stg_s12_sk_ren")
    sk_dst = ctx.lamina_name("s12_sk_ren")
    ctx.exec_sql(
        f"""
        CREATE TABLE {sk_src} (id integer, k2 text, val text);
        INSERT INTO {sk_src} VALUES (2, 'b', 'h2'), (1, 'a', 'h1');
        SELECT lamina.convert_table_sorted({sql_literal(sk_src)}::regclass, {sql_literal(sk_dst)}, ARRAY['id', 'k2']);
        CREATE TABLE {sk_stg} (id integer, k2 text, val text);
        INSERT INTO {sk_stg} VALUES (4, 'd', 'a4'), (3, 'c', 'a3');
        SELECT lamina.append_table({sql_literal(sk_stg)}::regclass, {sql_literal(sk_dst)}, 'drop');
        ALTER TABLE {sk_src} RENAME COLUMN id TO item_id;
        ALTER TABLE {sk_src} RENAME COLUMN k2 TO k2_ren;
        SELECT lamina.reconcile_table({sql_literal(sk_dst)});
        """
    )
    sk_meta = helpers.get_table_meta(ctx.cfg, sk_dst)
    assert sk_meta is not None and sk_meta["sort_keys"] == ["item_id", "k2_ren"], sk_meta
    sk_parts = helpers.get_parts(ctx.cfg, sk_dst)
    assert len(sk_parts) == 2, sk_parts
    for p in sk_parts:
        p_info = helpers.inspect_part_dir(helpers.resolve_part_dir(ctx.cfg, p["rel_path"]))
        assert p_info["meta"]["sort_keys"] == [0, 1], p_info["meta"]
        assert p_info["has_primary_idx"] is True, p_info
    assert oracle.query_lamina(
        ctx.cfg, f"SELECT item_id, k2_ren, val FROM {sk_dst} WHERE item_id = 3"
    ) == [{"item_id": 3, "k2_ren": "c", "val": "a3"}]
    assert oracle.query_lamina(
        ctx.cfg, f"SELECT item_id, k2_ren, val FROM {sk_dst} ORDER BY item_id ASC"
    ) == [
        {"item_id": 1, "k2_ren": "a", "val": "h1"},
        {"item_id": 2, "k2_ren": "b", "val": "h2"},
        {"item_id": 3, "k2_ren": "c", "val": "a3"},
        {"item_id": 4, "k2_ren": "d", "val": "a4"},
    ]

    # --- Part 3 & 4: Isolated clusters for live bgworker (#10 + #1) and shared_preload_libraries='' ---
    pg_bin = ctx.cfg.pg_bin or ""
    port1 = _free_tcp_port(avoid=int(ctx.cfg.port))
    port2 = _free_tcp_port(avoid=port1)

    base_tmp = Path(tempfile.mkdtemp(prefix="lmn10_"))
    if len(str(base_tmp / "d1" / "pg_lamina" / "engine.sock").encode("utf-8")) > 103:
        shutil.rmtree(base_tmp, ignore_errors=True)
        base_tmp = Path(tempfile.mkdtemp(prefix="lmn10_", dir="/tmp"))

    try:
        # Cluster 1: live bgworker with reconcile_interval_ms = 50
        sock1 = base_tmp / "s1"
        pgdata1 = base_tmp / "d1"
        sock1.mkdir(parents=True, exist_ok=True)
        log1 = base_tmp / "pg1.log"
        cfg1 = PgConfig(
            pg_bin=pg_bin,
            host=str(sock1),
            port=str(port1),
            user="postgres",
            database="lamina_t12_bg",
        )
        subprocess.run(
            [
                cfg1.binary("initdb"),
                "-D",
                str(pgdata1),
                "-U",
                "postgres",
                "--auth-local=trust",
                "--auth-host=reject",
                "--encoding=UTF8",
                "--locale=C",
            ],
            capture_output=True,
            text=True,
            timeout=60.0,
            check=True,
        )
        with (pgdata1 / "postgresql.conf").open("a", encoding="utf-8") as fh:
            fh.write(
                "\n"
                "listen_addresses = ''\n"
                f"unix_socket_directories = '{sock1.as_posix()}'\n"
                f"port = {port1}\n"
                "shared_preload_libraries = 'pg_lamina'\n"
                "lamina.reconcile_interval_ms = 50\n"
                "shared_buffers = '64MB'\n"
            )
        pg_ctl(cfg1, "start", data_dir=pgdata1, log_file=log1)
        for _ in range(40):
            if pg_isready(cfg1):
                break
            time.sleep(0.1)
        assert pg_isready(cfg1), log1.read_text(errors="ignore")
        createdb(cfg1, "lamina_t12_bg")
        run_psql(cfg1, "CREATE EXTENSION pg_lamina;")

        # 3a. Live bgworker auto-reconciles schema-preserving ALTER TABLE rewrite (no manual reconcile, no DML)
        run_psql(
            cfg1,
            """
            CREATE TABLE t_bg_rew (id integer, val text);
            INSERT INTO t_bg_rew VALUES (1, 'alpha'), (2, 'beta');
            SELECT lamina.convert_table('t_bg_rew'::regclass, 'l_bg_rew');

            CREATE TABLE t_bg_app_rew (id integer, val text);
            INSERT INTO t_bg_app_rew VALUES (1, 'heap_one');
            SELECT lamina.convert_table('t_bg_app_rew'::regclass, 'l_bg_app_rew');
            CREATE TABLE t_bg_app_stg (id integer, val text);
            INSERT INTO t_bg_app_stg VALUES (2, 'app_two');
            SELECT lamina.append_table('t_bg_app_stg'::regclass, 'l_bg_app_rew', 'drop');
            """,
        )

        run_psql(
            cfg1,
            """
            ALTER TABLE t_bg_rew ALTER COLUMN val TYPE text USING upper(val);
            ALTER TABLE t_bg_app_rew ALTER COLUMN val TYPE text USING upper(val);
            """,
        )

        for lname in ("l_bg_rew", "l_bg_app_rew"):
            deadline = time.monotonic() + 15.0
            synced = False
            while time.monotonic() < deadline:
                st = helpers.get_sync_state(cfg1, lname)
                if st is not None and not st["needs_rebuild"] and st["pending_inserts"] == 0:
                    synced = True
                    break
                time.sleep(0.05)
            assert synced, f"Live bgworker did not auto-reconcile {lname}: {helpers.get_sync_state(cfg1, lname)}"

        assert oracle.query_lamina(cfg1, "SELECT id, val FROM l_bg_rew ORDER BY id ASC") == [
            {"id": 1, "val": "ALPHA"},
            {"id": 2, "val": "BETA"},
        ]
        assert oracle.query_lamina(cfg1, "SELECT id, val FROM l_bg_app_rew ORDER BY id ASC") == [
            {"id": 1, "val": "HEAP_ONE"},
            {"id": 2, "val": "app_two"},
        ]

        # 3b. Live bgworker clean Err(err_msg) on NOT NULL without default leaves 0 leaked part dirs
        run_psql(
            cfg1,
            """
            TRUNCATE t_bg_app_rew;
            ALTER TABLE t_bg_app_rew ADD COLUMN req integer NOT NULL;
            """,
        )
        tid_bg_app = helpers.get_table_meta(cfg1, "l_bg_app_rew")["id"]
        deadline = time.monotonic() + 10.0
        saw_err = False
        while time.monotonic() < deadline:
            st = helpers.get_sync_state(cfg1, "l_bg_app_rew")
            if st is not None and st.get("last_error"):
                saw_err = True
                break
            time.sleep(0.05)
        assert saw_err, helpers.get_sync_state(cfg1, "l_bg_app_rew")
        assert helpers.list_on_disk_part_ids(cfg1, tid_bg_app) == [
            p["part_id"] for p in helpers.get_parts(cfg1, "l_bg_app_rew")
        ]

        run_psql(
            cfg1,
            """
            INSERT INTO t_bg_app_rew (id, val, req) VALUES (1, 'HEAP_ONE', 11);
            ALTER TABLE t_bg_app_rew ALTER COLUMN req SET DEFAULT 42;
            """,
        )
        deadline = time.monotonic() + 15.0
        recovered = False
        while time.monotonic() < deadline:
            st = helpers.get_sync_state(cfg1, "l_bg_app_rew")
            if (
                st is not None
                and not st["needs_rebuild"]
                and st["pending_inserts"] == 0
                and st.get("last_error") is None
            ):
                recovered = True
                break
            time.sleep(0.05)
        assert recovered, helpers.get_sync_state(cfg1, "l_bg_app_rew")
        assert oracle.query_lamina(cfg1, "SELECT id, val, req FROM l_bg_app_rew ORDER BY id ASC") == [
            {"id": 1, "val": "HEAP_ONE", "req": 11},
            {"id": 2, "val": "app_two", "req": 42},
        ]
        pg_ctl(cfg1, "stop", data_dir=pgdata1, mode="fast")

        # Cluster 2: shared_preload_libraries = '' — fresh psql session runs ALTER TABLE as VERY FIRST command
        sock2 = base_tmp / "s2"
        pgdata2 = base_tmp / "d2"
        sock2.mkdir(parents=True, exist_ok=True)
        log2 = base_tmp / "pg2.log"
        cfg2 = PgConfig(
            pg_bin=pg_bin,
            host=str(sock2),
            port=str(port2),
            user="postgres",
            database="lamina_t12_np",
        )
        subprocess.run(
            [
                cfg2.binary("initdb"),
                "-D",
                str(pgdata2),
                "-U",
                "postgres",
                "--auth-local=trust",
                "--auth-host=reject",
                "--encoding=UTF8",
                "--locale=C",
            ],
            capture_output=True,
            text=True,
            timeout=60.0,
            check=True,
        )
        with (pgdata2 / "postgresql.conf").open("a", encoding="utf-8") as fh:
            fh.write(
                "\n"
                "listen_addresses = ''\n"
                f"unix_socket_directories = '{sock2.as_posix()}'\n"
                f"port = {port2}\n"
                "shared_preload_libraries = ''\n"
                "shared_buffers = '64MB'\n"
            )
        pg_ctl(cfg2, "start", data_dir=pgdata2, log_file=log2)
        for _ in range(40):
            if pg_isready(cfg2):
                break
            time.sleep(0.1)
        assert pg_isready(cfg2), log2.read_text(errors="ignore")
        createdb(cfg2, "lamina_t12_np")
        run_psql(
            cfg2,
            """
            CREATE EXTENSION pg_lamina;
            CREATE TABLE t_np_rew (id integer, val text);
            INSERT INTO t_np_rew VALUES (1, 'hello'), (2, 'world');
            SELECT lamina.convert_table('t_np_rew'::regclass, 'l_np_rew');
            """,
        )
        # Fresh session: ALTER TABLE is the very first statement (pg_lamina not yet loaded!)
        run_psql(cfg2, "ALTER TABLE t_np_rew ALTER COLUMN val TYPE text USING upper(val);")
        st_np = helpers.get_sync_state(cfg2, "l_np_rew")
        assert st_np is not None and st_np["needs_rebuild"] is True, st_np
        run_psql(cfg2, "SELECT lamina.reconcile_table('l_np_rew');")
        assert oracle.query_lamina(cfg2, "SELECT id, val FROM l_np_rew ORDER BY id ASC") == [
            {"id": 1, "val": "HELLO"},
            {"id": 2, "val": "WORLD"},
        ]
        pg_ctl(cfg2, "stop", data_dir=pgdata2, mode="fast")
    finally:
        for d in ("d1", "d2"):
            p = base_tmp / d
            if (p / "postmaster.pid").is_file():
                subprocess.run(
                    [
                        str(Path(pg_bin) / "pg_ctl") if pg_bin else "pg_ctl",
                        "-D",
                        str(p),
                        "-m",
                        "immediate",
                        "-w",
                        "stop",
                    ],
                    capture_output=True,
                )
        shutil.rmtree(base_tmp, ignore_errors=True)


@test_case(
    id="t4_s13_missing_parts_tablesample_and_v1",
    tier=4,
    feature="F2",
    related_features=("F3", "F13"),
    description="Findings #6, #13, #14: missing-part diagnostics & rebuild recovery (bgworker + pg_dump/pg_restore fallback), TABLESAMPLE/alias rejection, and format_version=1 diagnostics",
)
def t4_s13_missing_parts_tablesample_and_v1(ctx: VerusTestContext) -> None:
    # 1. Finding #6: Heap-backed missing non-appended part -> query error -> reconcile_table & compact_table rebuild
    src = ctx.qname("s13_heap_src")
    dst = ctx.lamina_name("s13_heap_dst")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id integer, val text);
        INSERT INTO {src} VALUES (1, 'a'), (2, 'b'), (3, 'c');
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(dst)});
        """
    )
    assert oracle.query_lamina(ctx.cfg, f"SELECT count(*) AS n FROM {dst}") == [{"n": 3}]

    parts = helpers.get_parts(ctx.cfg, dst)
    assert len(parts) == 1, parts
    part_dir = helpers.resolve_part_dir(ctx.cfg, parts[0]["rel_path"])
    assert part_dir.is_dir(), part_dir
    shutil.rmtree(part_dir)

    for sql_call in (
        f"SELECT q::text FROM lamina.query({sql_literal(f'SELECT count(*) FROM {dst}')}) AS q;",
        f"SELECT lamina.profile_query({sql_literal(f'SELECT count(*) FROM {dst}')})::text;",
    ):
        err = _assert_sql_error(ctx, sql_call, expected_substr="missing Format v2 part data")
        assert "$PGDATA/pg_lamina/" in err, err
        assert "not WAL-logged" in err, err
        assert "lamina.reconcile_table" in err, err

    # reconcile_table rebuilds missing non-appended parts from the linked heap source.
    ctx.exec_sql(f"SELECT lamina.reconcile_table({sql_literal(dst)});")
    assert oracle.query_lamina(ctx.cfg, f"SELECT id, val FROM {dst} ORDER BY id") == [
        {"id": 1, "val": "a"},
        {"id": 2, "val": "b"},
        {"id": 3, "val": "c"},
    ]

    # Delete newly rebuilt part dir and verify compact_table also rebuilds non-appended parts cleanly.
    parts_after_rec = helpers.get_parts(ctx.cfg, dst)
    assert len(parts_after_rec) == 1, parts_after_rec
    shutil.rmtree(helpers.resolve_part_dir(ctx.cfg, parts_after_rec[0]["rel_path"]))
    ctx.exec_sql(f"SELECT lamina.compact_table({sql_literal(dst)});")
    assert oracle.query_lamina(ctx.cfg, f"SELECT count(*) AS n FROM {dst}") == [{"n": 3}]

    # 2. Finding #6: Missing is_appended part cannot be reconstructed from linked heap
    stg = ctx.qname("s13_app_stg")
    ctx.exec_sql(
        f"""
        CREATE TABLE {stg} (id integer, val text);
        INSERT INTO {stg} VALUES (4, 'd'), (5, 'e');
        SELECT lamina.append_table({sql_literal(stg)}::regclass, {sql_literal(dst)}, 'drop');
        """
    )
    app_rel = ctx.exec_sql(
        f"""
        SELECT p.rel_path
        FROM lamina.parts p
        JOIN lamina.tables t ON t.id = p.table_id
        WHERE t.name = {sql_literal(dst)} AND p.is_appended
        ORDER BY p.part_id
        LIMIT 1;
        """
    ).stdout.strip()
    assert app_rel, "expected an is_appended part"
    shutil.rmtree(helpers.resolve_part_dir(ctx.cfg, app_rel))

    for fn in ("reconcile_table", "compact_table"):
        err = _assert_sql_error(
            ctx,
            f"SELECT lamina.{fn}({sql_literal(dst)});",
            expected_substr="missing appended Format v2 part data",
        )
        assert "is_appended" in err, err
        assert "cannot be reconstructed" in err, err

    ctx.exec_sql(f"DELETE FROM lamina.tables WHERE name = {sql_literal(dst)};")

    # 3. Finding #6: Parquet-ingested table with missing part dir
    pq_path = helpers.e2e_tmp_root() / f"s13_pq_{os.getpid()}.parquet"
    helpers.write_parquet_file(
        pq_path,
        [("id", "int64", [10, 20]), ("val", "utf8", ["p1", "p2"])],
    )
    pq_dst = ctx.lamina_name("s13_pq_dst")
    try:
        ctx.exec_sql(
            f"SELECT lamina.ingest_parquet({sql_literal(str(pq_path))}, {sql_literal(pq_dst)});"
        )
        pq_parts = helpers.get_parts(ctx.cfg, pq_dst)
        assert len(pq_parts) == 1, pq_parts
        shutil.rmtree(helpers.resolve_part_dir(ctx.cfg, pq_parts[0]["rel_path"]))

        for sql_call in (
            f"SELECT q::text FROM lamina.query({sql_literal(f'SELECT count(*) FROM {pq_dst}')}) AS q;",
            f"SELECT lamina.profile_query({sql_literal(f'SELECT count(*) FROM {pq_dst}')})::text;",
            f"SELECT lamina.reconcile_table({sql_literal(pq_dst)});",
            f"SELECT lamina.compact_table({sql_literal(pq_dst)});",
        ):
            err = _assert_sql_error(ctx, sql_call, expected_substr="missing Format v2 part data")
            assert "no linked source heap table" in err, err
            assert "ingest_parquet" in err, err
    finally:
        ctx.exec_sql(f"DELETE FROM lamina.tables WHERE name = {sql_literal(pq_dst)};")
        pq_path.unlink(missing_ok=True)

    # 4. Finding #13: TABLESAMPLE and table column alias lists rejected in bgworker path
    for bad_sql in (
        f"SELECT count(*) FROM {dst} TABLESAMPLE SYSTEM (10)",
        f"SELECT count(*) FROM {dst} TABLESAMPLE BERNOULLI (25) REPEATABLE (1)",
        f"WITH c AS (SELECT id FROM {dst} TABLESAMPLE SYSTEM (10)) SELECT count(*) FROM c",
        f"SELECT count(*) FROM {dst} WHERE id = ANY (SELECT id FROM {dst} TABLESAMPLE SYSTEM (10))",
        f"SELECT x FROM {dst} AS a(x)",
        f"SELECT x FROM (SELECT id FROM {dst}) AS s(x)",
    ):
        expected = "TABLESAMPLE" if "TABLESAMPLE" in bad_sql else "table column alias lists"
        _assert_sql_error(
            ctx,
            f"SELECT q::text FROM lamina.query({sql_literal(bad_sql)}) AS q;",
            expected_substr=expected,
        )
        _assert_sql_error(
            ctx,
            f"SELECT lamina.profile_query({sql_literal(bad_sql)})::text;",
            expected_substr=expected,
        )

    # 5. Finding #14: format_version = 1 diagnostics across entrypoints + reconcile_all() safety
    v1_name = ctx.lamina_name("s13_v1_tbl")
    ctx.exec_sql(
        f"INSERT INTO lamina.tables (name, source_name, row_count, format_version, source_relid) "
        f"VALUES ({sql_literal(v1_name)}, {sql_literal(src)}, 3, 1, {sql_literal(src)}::regclass);"
    )
    try:
        for sql_call in (
            f"SELECT q::text FROM lamina.query({sql_literal(f'SELECT count(*) FROM {v1_name}')}) AS q;",
            f"SELECT lamina.profile_query({sql_literal(f'SELECT count(*) FROM {v1_name}')})::text;",
            f"SELECT lamina.append_table({sql_literal(src)}::regclass, {sql_literal(v1_name)}, 'keep');",
            f"SELECT lamina.reconcile_table({sql_literal(v1_name)});",
            f"SELECT lamina.flush_table({sql_literal(v1_name)});",
            f"SELECT lamina.compact_table({sql_literal(v1_name)});",
        ):
            err = _assert_sql_error(ctx, sql_call, expected_substr="Format v1")
            assert "0.4.0" in err, err
        ctx.exec_sql("SELECT lamina.reconcile_all();")
    finally:
        ctx.exec_sql(f"DELETE FROM lamina.tables WHERE name = {sql_literal(v1_name)};")

    # 6. Finding #6 + #13: Real pg_dump/pg_restore + in-process fallback (shared_preload_libraries = '')
    pg_bin = ctx.cfg.pg_bin or ""
    port = _free_tcp_port(avoid=int(ctx.cfg.port))
    base_tmp = Path(tempfile.mkdtemp(prefix="lmn13_"))
    if len(str(base_tmp / "d" / "pg_lamina" / "engine.sock").encode("utf-8")) > 103:
        shutil.rmtree(base_tmp, ignore_errors=True)
        base_tmp = Path(tempfile.mkdtemp(prefix="lmn13_", dir="/tmp"))

    try:
        sock = base_tmp / "s"
        pgdata = base_tmp / "d"
        sock.mkdir(parents=True, exist_ok=True)
        log = base_tmp / "pg.log"
        cfg_db1 = PgConfig(
            pg_bin=pg_bin,
            host=str(sock),
            port=str(port),
            user="postgres",
            database="lmn_dump_src",
        )
        cfg_db2 = PgConfig(
            pg_bin=pg_bin,
            host=str(sock),
            port=str(port),
            user="postgres",
            database="lmn_dump_dst",
        )
        subprocess.run(
            [
                cfg_db1.binary("initdb"),
                "-D",
                str(pgdata),
                "-U",
                "postgres",
                "--auth-local=trust",
                "--auth-host=reject",
                "--encoding=UTF8",
                "--locale=C",
            ],
            capture_output=True,
            text=True,
            timeout=60.0,
            check=True,
        )
        with (pgdata / "postgresql.conf").open("a", encoding="utf-8") as fh:
            fh.write(
                "\n"
                "listen_addresses = ''\n"
                f"unix_socket_directories = '{sock.as_posix()}'\n"
                f"port = {port}\n"
                "shared_preload_libraries = ''\n"
                "shared_buffers = '64MB'\n"
            )
        pg_ctl(cfg_db1, "start", data_dir=pgdata, log_file=log)
        for _ in range(40):
            if pg_isready(cfg_db1):
                break
            time.sleep(0.1)
        assert pg_isready(cfg_db1), log.read_text(errors="ignore")

        createdb(cfg_db1, "lmn_dump_src")
        createdb(cfg_db2, "lmn_dump_dst")
        pq_dump_path = base_tmp / "dump.parquet"
        helpers.write_parquet_file(pq_dump_path, [("id", "int64", [1, 2])])
        run_psql(
            cfg_db1,
            f"""
            CREATE EXTENSION pg_lamina;
            CREATE TABLE src_dump (id integer, val text);
            INSERT INTO src_dump VALUES (1, 'x'), (2, 'y');
            SELECT lamina.convert_table('src_dump'::regclass, 'tbl_dump');
            SELECT lamina.ingest_parquet({sql_literal(str(pq_dump_path))}, 'tbl_pq_dump');
            """,
        )
        db1_parts = helpers.get_parts(cfg_db1, "tbl_dump")
        assert len(db1_parts) == 1, db1_parts
        db1_part_dir = pgdata / db1_parts[0]["rel_path"]
        assert db1_part_dir.is_dir(), db1_part_dir

        dump_file = base_tmp / "db1.dump"
        subprocess.run(
            [
                cfg_db1.binary("pg_dump"),
                "-h",
                cfg_db1.host,
                "-p",
                cfg_db1.port,
                "-U",
                cfg_db1.user,
                "-Fc",
                "-f",
                str(dump_file),
                "lmn_dump_src",
            ],
            capture_output=True,
            text=True,
            timeout=60.0,
            check=True,
        )
        subprocess.run(
            [
                cfg_db2.binary("pg_restore"),
                "-h",
                cfg_db2.host,
                "-p",
                cfg_db2.port,
                "-U",
                cfg_db2.user,
                "-d",
                "lmn_dump_dst",
                str(dump_file),
            ],
            capture_output=True,
            text=True,
            timeout=60.0,
            check=True,
        )

        # 6a. Same-cluster pg_dump -> pg_restore WITHOUT deleting db1's part directory on disk:
        # lmn_dump_dst must NEVER silently read lmn_dump_src's pg_lamina/<db1_oid>/ files,
        # and heap-backed tbl_dump must give heap convert_table advice (not ingest_parquet).
        assert db1_part_dir.is_dir(), db1_part_dir
        res_q = run_psql(
            cfg_db2,
            "SELECT q::text FROM lamina.query('SELECT count(*) FROM tbl_dump') AS q;",
            check=False,
        )
        assert res_q.returncode != 0 and "missing Format v2 part data" in res_q.stderr, res_q.stderr
        assert "$PGDATA/pg_lamina/" in res_q.stderr, res_q.stderr
        assert "lamina.convert_table" in res_q.stderr, res_q.stderr
        assert "ingest_parquet" not in res_q.stderr, res_q.stderr
        assert "reconcile_table" not in res_q.stderr, res_q.stderr

        res_pq = run_psql(
            cfg_db2,
            "SELECT q::text FROM lamina.query('SELECT count(*) FROM tbl_pq_dump') AS q;",
            check=False,
        )
        assert res_pq.returncode != 0 and "missing Format v2 part data" in res_pq.stderr, res_pq.stderr
        assert "lamina.ingest_parquet" in res_pq.stderr, res_pq.stderr

        for fn in ("reconcile_table", "compact_table"):
            res_op = run_psql(cfg_db2, f"SELECT lamina.{fn}('tbl_dump');", check=False)
            assert res_op.returncode != 0, f"{fn} unexpectedly succeeded: {res_op.stdout}"
            assert "pg_dump/pg_restore" in res_op.stderr, res_op.stderr
            assert "missing Format v2 part data" in res_op.stderr, res_op.stderr

        # Deleting restored catalog rows in lmn_dump_dst must NOT delete lmn_dump_src's files on disk,
        # and must cleanly detach restored triggers from lmn_dump_dst's src_dump so re-convert works.
        run_psql(
            cfg_db2,
            """
            INSERT INTO src_dump VALUES (3, 'z');
            DELETE FROM lamina.tables WHERE name IN ('tbl_dump', 'tbl_pq_dump');
            SELECT lamina.convert_table('src_dump'::regclass, 'tbl_dump');
            """,
        )
        assert db1_part_dir.is_dir(), f"db1 part dir was deleted by db2: {db1_part_dir}"
        assert run_psql(
            cfg_db1,
            "SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM tbl_dump') AS q;",
        ).stdout.strip() == "2"
        assert run_psql(
            cfg_db2,
            "SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM tbl_dump') AS q;",
        ).stdout.strip() == "3"

        # In-process fallback also rejects TABLESAMPLE cleanly.
        res_ts = run_psql(
            cfg_db2,
            "SELECT q::text FROM lamina.query('SELECT count(*) FROM tbl_dump TABLESAMPLE SYSTEM (10)') AS q;",
            check=False,
        )
        assert res_ts.returncode != 0 and "TABLESAMPLE" in res_ts.stderr, res_ts.stderr

        pg_ctl(cfg_db1, "stop", data_dir=pgdata, mode="fast")

        # 6b. Cross-cluster pg_dump -> pg_restore + source_relid collision with lamina._delta_1 (bgworker enabled)
        port2 = _free_tcp_port(avoid=port)
        pgdata2 = base_tmp / "d2"
        sock2 = base_tmp / "s2"
        sock2.mkdir(parents=True, exist_ok=True)
        log2 = base_tmp / "pg2.log"
        cfg_other = PgConfig(
            pg_bin=pg_bin,
            host=str(sock2),
            port=str(port2),
            user="postgres",
            database="lmn_dump_other",
        )
        subprocess.run(
            [
                cfg_other.binary("initdb"),
                "-D",
                str(pgdata2),
                "-U",
                "postgres",
                "--auth-local=trust",
                "--auth-host=reject",
                "--encoding=UTF8",
                "--locale=C",
            ],
            capture_output=True,
            text=True,
            timeout=60.0,
            check=True,
        )
        with (pgdata2 / "postgresql.conf").open("a", encoding="utf-8") as fh:
            fh.write(
                "\n"
                "listen_addresses = ''\n"
                f"unix_socket_directories = '{sock2.as_posix()}'\n"
                f"port = {port2}\n"
                "shared_preload_libraries = 'pg_lamina'\n"
                "lamina.reconcile_interval_ms = 50\n"
                "shared_buffers = '64MB'\n"
            )
        pg_ctl(cfg_other, "start", data_dir=pgdata2, log_file=log2)
        for _ in range(40):
            if pg_isready(cfg_other):
                break
            time.sleep(0.1)
        assert pg_isready(cfg_other), log2.read_text(errors="ignore")
        createdb(cfg_other, "lmn_dump_other")
        subprocess.run(
            [
                cfg_other.binary("pg_restore"),
                "-h",
                cfg_other.host,
                "-p",
                cfg_other.port,
                "-U",
                cfg_other.user,
                "-d",
                "lmn_dump_other",
                str(dump_file),
            ],
            capture_output=True,
            text=True,
            timeout=60.0,
            check=True,
        )

        try:
            # Verify restored heap table never gets reconcile_table/ingest_parquet advice and never wipes row_count.
            res_other_q = run_psql(
                cfg_other,
                "SELECT q::text FROM lamina.query('SELECT count(*) FROM tbl_dump') AS q;",
                check=False,
            )
            assert (
                res_other_q.returncode != 0
                and "missing Format v2 part data" in res_other_q.stderr
            ), res_other_q.stderr
            assert "lamina.convert_table" in res_other_q.stderr, res_other_q.stderr
            assert "reconcile_table" not in res_other_q.stderr, res_other_q.stderr
            assert "ingest_parquet" not in res_other_q.stderr, res_other_q.stderr

            for fn in ("reconcile_table", "compact_table"):
                res_other_op = run_psql(
                    cfg_other, f"SELECT lamina.{fn}('tbl_dump');", check=False
                )
                assert res_other_op.returncode != 0, (
                    f"{fn} unexpectedly succeeded after cross-cluster restore: {res_other_op.stdout}"
                )
                assert "pg_dump/pg_restore" in res_other_op.stderr, res_other_op.stderr

            assert (
                run_psql(
                    cfg_other,
                    "SELECT row_count FROM lamina.tables WHERE name = 'tbl_dump';",
                ).stdout.strip()
                == "2"
            )

            # append_table on a reserved relation returns explicit reserved-schema diagnostic.
            res_resv_app = run_psql(
                cfg_other,
                "SELECT lamina.append_table('lamina._delta_1'::regclass, 'tbl_dump', 'keep');",
                check=False,
            )
            assert res_resv_app.returncode != 0, res_resv_app.stdout
            assert "does not exist or is in a reserved schema" in res_resv_app.stderr, (
                res_resv_app.stderr
            )

            # Non-reserved user table decoy colliding with tbl_dump.source_relid:
            # ALTER TABLE RENAME TO / ADD COLUMN / ALTER COLUMN TYPE (rewrite) and DROP TABLE
            # must NEVER hijack source_name, set needs_rebuild, trigger bgworker overwrite,
            # or detach/drop lamina._delta_1 on tbl_dump.
            run_psql(
                cfg_other,
                """
                CREATE TABLE public.decoy (id integer, val text);
                INSERT INTO public.decoy VALUES (999, 'decoy');
                UPDATE lamina.tables
                SET source_relid = 'public.decoy'::regclass::oid
                WHERE name = 'tbl_dump';
                ALTER TABLE public.decoy RENAME TO decoy2;
                """,
            )
            time.sleep(0.5)
            run_psql(
                cfg_other,
                """
                ALTER TABLE public.decoy2 ADD COLUMN z integer;
                ALTER TABLE public.decoy2 ALTER COLUMN val TYPE varchar(100) USING val::varchar(100);
                """,
            )
            time.sleep(0.5)
            decoy_ddl_state = run_psql(
                cfg_other,
                """
                SELECT t.source_name || '|' || t.row_count::text || '|' || s.needs_rebuild::text
                       || '|' || COALESCE(t.delta_table, '<NULL>')
                       || '|' || (pg_catalog.to_regclass('lamina._delta_1') IS NOT NULL)::text
                FROM lamina.tables t
                JOIN lamina.sync_state s ON s.table_id = t.id
                WHERE t.name = 'tbl_dump';
                """,
            ).stdout.strip()
            assert decoy_ddl_state == "public.src_dump|2|false|_delta_1|true", decoy_ddl_state

            for fn in ("reconcile_table", "compact_table"):
                res_decoy_op = run_psql(
                    cfg_other, f"SELECT lamina.{fn}('tbl_dump');", check=False
                )
                assert res_decoy_op.returncode != 0, (
                    f"{fn} unexpectedly succeeded on public.decoy2 OID collision"
                )
                assert "public.decoy2" in res_decoy_op.stderr, res_decoy_op.stderr
                assert "pg_dump/pg_restore" in res_decoy_op.stderr, res_decoy_op.stderr

            run_psql(cfg_other, "DROP TABLE public.decoy2;")
            after_decoy_drop = run_psql(
                cfg_other,
                """
                SELECT (t.source_relid IS NOT NULL)::text || '|' || t.source_name
                       || '|' || t.row_count::text
                       || '|' || COALESCE(t.delta_table, '<NULL>')
                       || '|' || (pg_catalog.to_regclass('lamina._delta_1') IS NOT NULL)::text
                FROM lamina.tables t
                WHERE t.name = 'tbl_dump';
                """,
            ).stdout.strip()
            assert after_decoy_drop == "true|public.src_dump|2|_delta_1|true", after_decoy_drop

            # Deterministically verify explicit lamina._delta_1 OID-collision rejection regardless of OID allocation.
            run_psql(
                cfg_other,
                "UPDATE lamina.tables SET source_relid = 'lamina._delta_1'::regclass WHERE name = 'tbl_dump';",
            )
            res_col_q = run_psql(
                cfg_other,
                "SELECT q::text FROM lamina.query('SELECT count(*) FROM tbl_dump') AS q;",
                check=False,
            )
            assert res_col_q.returncode != 0 and "lamina.convert_table" in res_col_q.stderr, (
                res_col_q.stderr
            )
            assert "reconcile_table" not in res_col_q.stderr, res_col_q.stderr

            for fn in ("reconcile_table", "compact_table"):
                res_col_op = run_psql(
                    cfg_other, f"SELECT lamina.{fn}('tbl_dump');", check=False
                )
                assert res_col_op.returncode != 0, (
                    f"{fn} unexpectedly succeeded on lamina._delta_1 OID collision"
                )
                assert "lamina._delta_1" in res_col_op.stderr, res_col_op.stderr
                assert "pg_dump/pg_restore" in res_col_op.stderr, res_col_op.stderr

            assert (
                run_psql(
                    cfg_other,
                    "SELECT row_count FROM lamina.tables WHERE name = 'tbl_dump';",
                ).stdout.strip()
                == "2"
            )

            # append_table on a reserved relation returns explicit reserved-schema diagnostic.
            res_resv_app = run_psql(
                cfg_other,
                "SELECT lamina.append_table('lamina._delta_1'::regclass, 'tbl_dump', 'keep');",
                check=False,
            )
            assert res_resv_app.returncode != 0, res_resv_app.stdout
            assert "does not exist or is in a reserved schema" in res_resv_app.stderr, (
                res_resv_app.stderr
            )

            # Non-reserved user table decoy colliding with tbl_dump.source_relid:
            # ALTER TABLE RENAME TO / ADD COLUMN / ALTER COLUMN TYPE (rewrite) and DROP TABLE
            # must NEVER hijack source_name, set needs_rebuild, trigger bgworker overwrite,
            # or detach/drop lamina._delta_1 on tbl_dump.
            run_psql(
                cfg_other,
                """
                CREATE TABLE public.decoy (id integer, val text);
                INSERT INTO public.decoy VALUES (999, 'decoy');
                UPDATE lamina.tables
                SET source_relid = 'public.decoy'::regclass::oid
                WHERE name = 'tbl_dump';
                ALTER TABLE public.decoy RENAME TO decoy2;
                """,
            )
            time.sleep(0.5)
            run_psql(
                cfg_other,
                """
                ALTER TABLE public.decoy2 ADD COLUMN z integer;
                ALTER TABLE public.decoy2 ALTER COLUMN val TYPE varchar(100) USING val::varchar(100);
                """,
            )
            time.sleep(0.5)
            decoy_ddl_state = run_psql(
                cfg_other,
                """
                SELECT t.source_name || '|' || t.row_count::text || '|' || s.needs_rebuild::text
                       || '|' || COALESCE(t.delta_table, '<NULL>')
                       || '|' || (pg_catalog.to_regclass('lamina._delta_1') IS NOT NULL)::text
                FROM lamina.tables t
                JOIN lamina.sync_state s ON s.table_id = t.id
                WHERE t.name = 'tbl_dump';
                """,
            ).stdout.strip()
            assert decoy_ddl_state == "public.src_dump|2|false|_delta_1|true", decoy_ddl_state

            for fn in ("reconcile_table", "compact_table"):
                res_decoy_op = run_psql(
                    cfg_other, f"SELECT lamina.{fn}('tbl_dump');", check=False
                )
                assert res_decoy_op.returncode != 0, (
                    f"{fn} unexpectedly succeeded on public.decoy2 OID collision"
                )
                assert "public.decoy2" in res_decoy_op.stderr, res_decoy_op.stderr
                assert "pg_dump/pg_restore" in res_decoy_op.stderr, res_decoy_op.stderr

            run_psql(cfg_other, "DROP TABLE public.decoy2;")
            after_decoy_drop = run_psql(
                cfg_other,
                """
                SELECT (t.source_relid IS NOT NULL)::text || '|' || t.source_name
                       || '|' || t.row_count::text
                       || '|' || COALESCE(t.delta_table, '<NULL>')
                       || '|' || (pg_catalog.to_regclass('lamina._delta_1') IS NOT NULL)::text
                FROM lamina.tables t
                WHERE t.name = 'tbl_dump';
                """,
            ).stdout.strip()
            assert after_decoy_drop == "true|public.src_dump|2|_delta_1|true", after_decoy_drop
        finally:
            pg_ctl(cfg_other, "stop", data_dir=pgdata2, mode="fast")
    finally:
        for ddir in (base_tmp / "d", base_tmp / "d2"):
            if (ddir / "postmaster.pid").is_file():
                subprocess.run(
                    [
                        str(Path(pg_bin) / "pg_ctl") if pg_bin else "pg_ctl",
                        "-D",
                        str(ddir),
                        "-m",
                        "immediate",
                        "-w",
                        "stop",
                    ],
                    capture_output=True,
                )
        shutil.rmtree(base_tmp, ignore_errors=True)

