"""Tier 5: White-Box Adversarial Hardening — 15 targeted tests (T5-01 .. T5-15)."""
from __future__ import annotations

import os
from pathlib import Path
import time

from .cluster import MACOS_SUN_LEN, allocate_free_port, lamina_db_dir
from .concurrent import wait_until
from .oracle import (
    assert_lamina_matches_oracle,
    assert_oracle_error,
    assert_overflow_safe,
    query_lamina,
)
from .pg_client import PsqlError, query_scalar, run_sql, sql_ident, sql_literal
from .registry import TestContext, register_test


@register_test(
    test_id="T5-01",
    tier=5,
    bug_ids=("B04", "B10"),
    name="T5_01_i32_distinct_all_null_groups",
    description="run_i32_distinct_num preserves all-NULL dist_col groups (smallint, integer, date) when need_nums=false and on NULL-key fallback",
    requires_extension=False,
)
def test_t5_01(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="s smallint, i integer, d date, bi bigint",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, 1, '2024-01-01', NULL),
            (1, 1, '2024-01-01', NULL),
            (2, 2, '2024-01-02', 10),
            (3, 3, '2024-01-03', NULL),
            (3, 3, '2024-01-03', 20);
        """,
        prefix="t5_01",
    )
    for col in ("s", "i", "d"):
        assert_lamina_matches_oracle(
            cfg,
            f"SELECT {col}, count(DISTINCT bi) AS c FROM {l} GROUP BY {col}",
            f"SELECT {col}, count(DISTINCT bi) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY {col}",
            int_cols=("c", col) if col != "d" else ("c",),
            oracle_only=ctx.oracle_only,
            context=f"T5-01 {col} distinct without count(*)",
        )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT s, count(*) AS cnt, count(DISTINCT bi) AS c FROM {l} GROUP BY s",
        f"SELECT s, count(*) AS cnt, count(DISTINCT bi) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY s",
        int_cols=("s", "cnt", "c"),
        oracle_only=ctx.oracle_only,
        context="T5-01 s distinct with count(*)",
    )

    # Also cover NULL group key fallback (run_i64_general)
    _, sch2, h2, l2 = ctx.setup_converted_table(
        cfg=cfg,
        columns_sql="s smallint, bi bigint",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, NULL),
            (NULL, NULL),
            (2, 5);
        """,
        prefix="t5_01n",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT s, count(DISTINCT bi) AS c FROM {l2} GROUP BY s",
        f"SELECT s, count(DISTINCT bi) AS c FROM {sql_ident(sch2)}.{sql_ident(h2)} GROUP BY s",
        int_cols=("s", "c"),
        oracle_only=ctx.oracle_only,
        context="T5-01 NULL key fallback",
    )


@register_test(
    test_id="T5-02",
    tier=5,
    bug_ids=("B04", "B10"),
    name="T5_02_utf8_distinct_all_null_and_fused_nonempty",
    description="run_utf8_distinct_i64 preserves all-NULL dist_col groups, NULL keys, fused_nonempty (WHERE txt <> ''), and Top-K",
    requires_extension=False,
)
def test_t5_02(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="txt text, bi bigint",
        rows_sql="""
        INSERT INTO {heap} VALUES
            ('only_null', NULL),
            ('only_null', NULL),
            (NULL, NULL),
            (NULL, NULL),
            ('', 1),
            ('has_val', 10),
            ('has_val', NULL),
            ('has_val', 10);
        """,
        prefix="t5_02",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT txt, count(DISTINCT bi) AS c FROM {l} GROUP BY txt",
        f"SELECT txt, count(DISTINCT bi) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY txt",
        int_cols=("c",),
        oracle_only=ctx.oracle_only,
        context="T5-02 utf8 distinct all-null + NULL key",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT txt, count(DISTINCT bi) AS c FROM {l} WHERE txt <> '' GROUP BY txt",
        f"SELECT txt, count(DISTINCT bi) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE txt <> '' GROUP BY txt",
        int_cols=("c",),
        oracle_only=ctx.oracle_only,
        context="T5-02 utf8 distinct fused_nonempty",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT txt, count(DISTINCT bi) AS c FROM {l} GROUP BY txt ORDER BY c DESC, txt ASC NULLS LAST LIMIT 4",
        f"SELECT txt, count(DISTINCT bi) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY txt ORDER BY c DESC, txt ASC NULLS LAST LIMIT 4",
        ordered=True,
        int_cols=("c",),
        oracle_only=ctx.oracle_only,
        context="T5-02 utf8 distinct top-k",
    )


@register_test(
    test_id="T5-03",
    tier=5,
    bug_ids=("B18", "B13"),
    name="T5_03_ingest_parquet_destination_validation",
    description="lamina.ingest_parquet rejects invalid/mixed-case destination names via valid_name and accepts valid lowercase names",
    requires_extension=True,
)
def test_t5_03(ctx: TestContext) -> None:
    ctx.require_extension("ingest_parquet requires pg_lamina")
    ctx.ensure_extension()
    pq = ctx.fixtures_dir / "events.parquet"
    assert pq.exists(), f"Missing fixture: {pq}"
    sch = ctx.new_schema("t5_03")
    run_sql(
        ctx.cfg,
        f"""
        CREATE TABLE {sql_ident(sch)}.src_events (
            id bigint, counter_id integer, region_id integer, event_date date,
            event_time timestamp, phrase text, url text, amount double precision
        );
        """,
    )
    for bad_name in ("BadName", "bad-name", "", "1events"):
        try:
            run_sql(
                ctx.cfg,
                f"SELECT lamina.ingest_parquet({sql_literal(str(pq))}, {sql_literal(bad_name)}, NULL, {sql_literal(sch + '.src_events')}::regclass);",
            )
            raise AssertionError(f"Expected ingest_parquet to reject invalid destination {bad_name!r}")
        except PsqlError as exc:
            msg = str(exc).lower()
            assert "invalid destination table name" in msg or "valid" in msg or "must match" in msg, (
                f"Unexpected error for bad destination {bad_name!r}: {exc}"
            )

    good_name = ctx.track_lamina_table(f"events_t5_{sch}")
    run_sql(
        ctx.cfg,
        f"SELECT lamina.ingest_parquet({sql_literal(str(pq))}, {sql_literal(good_name)}, NULL, {sql_literal(sch + '.src_events')}::regclass);",
    )
    rows = query_lamina(ctx.cfg, f"SELECT count(*) AS c FROM {good_name}")
    assert rows == [{"c": 4}], f"Expected 4 rows from {good_name}, got {rows}"


@register_test(
    test_id="T5-04",
    tier=5,
    bug_ids=("B13", "B09"),
    name="T5_04_group_by_negative_zero_parenthesized_ordinals",
    description="GROUP BY -1, (-1), -(1), 0, (0), (99) raise ordinal error matching PG17; (1), +1, (+1), and alias precedence match PG17",
    requires_extension=False,
)
def test_t5_04(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="col integer, b integer",
        rows_sql="INSERT INTO {heap} VALUES (1, 10), (2, 20), (1, 30);",
        prefix="t5_04",
    )
    for bad_lam, bad_ora in (
        (f"SELECT -1 AS k, count(*) AS c FROM {l} GROUP BY -1", f"SELECT -1 AS k, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY -1"),
        (f"SELECT -1 AS k, count(*) AS c FROM {l} GROUP BY (-1)", f"SELECT -1 AS k, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY (-1)"),
        (f"SELECT -1 AS k, count(*) AS c FROM {l} GROUP BY -(1)", f"SELECT -1 AS k, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY -(1)"),
        (f"SELECT 0 AS k, count(*) AS c FROM {l} GROUP BY 0", f"SELECT 0 AS k, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY 0"),
        (f"SELECT 0 AS k, count(*) AS c FROM {l} GROUP BY (0)", f"SELECT 0 AS k, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY (0)"),
        (f"SELECT 99 AS k, count(*) AS c FROM {l} GROUP BY (99)", f"SELECT 99 AS k, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY (99)"),
        (f"SELECT b, count(*) AS c FROM {l} GROUP BY (col)", f"SELECT b, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY (col)"),
        (f"SELECT col, count(*) AS c FROM {l} GROUP BY +1", f"SELECT col, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY +1"),
    ):
        assert_oracle_error(cfg, bad_lam, bad_ora, oracle_only=ctx.oracle_only, context=f"T5-04 error {bad_lam}")

    for good_lam, good_ora, ordered in (
        (f"SELECT 1 AS k, count(*) AS c FROM {l} GROUP BY +1", f"SELECT 1 AS k, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY +1", False),
        (f"SELECT 1 AS k, count(*) AS c FROM {l} GROUP BY (+1)", f"SELECT 1 AS k, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY (+1)", False),
        (f"SELECT col, count(*) AS c FROM {l} GROUP BY (1)", f"SELECT col, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY (1)", False),
        (f"SELECT col + 1 AS col, count(*) AS c FROM {l} GROUP BY col + 1 ORDER BY col DESC", f"SELECT col + 1 AS col, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY col + 1 ORDER BY col DESC", True),
    ):
        assert_lamina_matches_oracle(
            cfg,
            good_lam,
            good_ora,
            ordered=ordered,
            int_cols=("k", "c", "col"),
            oracle_only=ctx.oracle_only,
            context=f"T5-04 good {good_lam}",
        )


@register_test(
    test_id="T5-05",
    tier=5,
    bug_ids=("B17",),
    name="T5_05_timestamp_leap_second_and_rollover",
    description="TIMESTAMP :60 leap-second rollover (12:00:60, 12:00:60.5, 23:59:60), 24:00:00, .9999999 rounding rollover, and invalid boundary rejections",
    requires_extension=False,
)
def test_t5_05(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id integer, ts timestamp",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, '2024-02-29 12:01:00'),
            (2, '2024-02-29 12:01:00.5'),
            (3, '2024-03-01 00:00:00'),
            (4, '2024-02-29 12:01:01'),
            (5, '2024-02-29 13:00:01');
        """,
        prefix="t5_05",
    )
    for lit in (
        "2024-02-29 12:00:60",
        "2024-02-29 12:00:60.5",
        "2024-02-29 12:00:60.9999999",
        "2024-02-29 12:59:60.9999999",
        "2024-02-29 23:59:60",
        "2024-02-29 23:59:60.0000005",
        "2024-02-29 24:00:00",
        "2024-02-29 23:59:59.9999999",
    ):
        assert_lamina_matches_oracle(
            cfg,
            f"SELECT id, ts FROM {l} WHERE ts = {sql_literal(lit)} ORDER BY id",
            f"SELECT id, ts FROM {sql_ident(sch)}.{sql_ident(h)} WHERE ts = {sql_literal(lit)} ORDER BY id",
            ordered=True,
            int_cols=("id",),
            timestamp_cols=("ts",),
            oracle_only=ctx.oracle_only,
            context=f"T5-05 valid rollover {lit}",
        )
    for bad_lit in (
        "2024-02-29 24:00:60",
        "2024-02-29 23:59:60.5",
        "2024-02-29 23:59:60.000001",
        "2024-02-29 23:59:60.9999999",
        "2024-02-29 12:00:61",
    ):
        assert_oracle_error(
            cfg,
            f"SELECT count(*) AS c FROM {l} WHERE ts = {sql_literal(bad_lit)}",
            f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE ts = {sql_literal(bad_lit)}",
            oracle_only=ctx.oracle_only,
            context=f"T5-05 reject {bad_lit}",
        )


@register_test(
    test_id="T5-06",
    tier=5,
    bug_ids=("B05", "B10"),
    name="T5_06_min_max_boolean_error",
    description="MIN(boolean) and MAX(boolean) raise errors matching PG17",
    requires_extension=False,
)
def test_t5_06(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="b boolean",
        rows_sql="INSERT INTO {heap} VALUES (true), (false), (NULL);",
        prefix="t5_06",
    )
    for fn in ("min", "max"):
        assert_oracle_error(
            cfg,
            f"SELECT {fn}(b) AS v FROM {l}",
            f"SELECT {fn}(b) AS v FROM {sql_ident(sch)}.{sql_ident(h)}",
            oracle_only=ctx.oracle_only,
            context=f"T5-06 {fn}(boolean)",
        )


@register_test(
    test_id="T5-07",
    tier=5,
    bug_ids=("B12", "B05"),
    name="T5_07_dict_u16_fast_paths_and_regexp_edge",
    description="Exercise DictU16 fast paths, run_i64_count_topk_radix, REGEXP_REPLACE edge cases, avg(length(txt)), and fail-closed backreference rejection",
    requires_extension=False,
)
def test_t5_07(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id integer, k1 integer, k2 integer, s smallint, host text, url text, txt text",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, 1, 10, 1, 'example.com', 'https://www.example.com/a', 'alpha'),
            (2, 1, 10, 1, 'example.com', 'https://www.example.com/b', 'abz'),
            (3, 1, 20, 2, 'foo.org', 'http://www./foo', 'a\nb'),
            (4, 2, 20, 2, 'foo.org', 'https://foo.org/x', 'héllo'),
            (5, 2, 20, 2, 'bar.net', 'http://bar.net/y', 'ABC'),
            (6, 2, 30, 3, 'bar.net', '', 'bb'),
            (7, 3, 30, 3, 'baz.io', NULL, NULL),
            (8, 3, 30, 3, 'example.com', 'https://example.com/z', 'a');
        """,
        prefix="t5_07",
    )
    queries = [
        ("topk_utf8", f"SELECT host, count(*) AS c FROM {l} GROUP BY host ORDER BY c DESC, host ASC NULLS LAST LIMIT 3", f"SELECT host, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY host ORDER BY c DESC, host ASC NULLS LAST LIMIT 3", True, ("c",), ()),
        ("regexp_host_agg", f"SELECT regexp_replace(url, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS h, avg(octet_length(url)) AS av, count(*) AS c, min(url) AS mn FROM {l} WHERE url <> '' GROUP BY h ORDER BY h", f"SELECT regexp_replace(url, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS h, avg(octet_length(url)) AS av, count(*) AS c, min(url) AS mn FROM {sql_ident(sch)}.{sql_ident(h)} WHERE url <> '' GROUP BY h ORDER BY h", True, ("c",), ("av",)),
        ("rx_caret", f"SELECT regexp_replace(txt, '^a', 'X') AS r, count(*) AS c FROM {l} GROUP BY r", f"SELECT regexp_replace(txt, '^a', 'X') AS r, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY r", False, ("c",), ()),
        ("rx_b_star", f"SELECT regexp_replace(txt, 'b*', 'X') AS r, count(*) AS c FROM {l} GROUP BY r", f"SELECT regexp_replace(txt, 'b*', 'X') AS r, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY r", False, ("c",), ()),
        ("rx_icase", f"SELECT regexp_replace(txt, '(?i)abc', 'X') AS r, count(*) AS c FROM {l} GROUP BY r", f"SELECT regexp_replace(txt, '(?i)abc', 'X') AS r, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY r", False, ("c",), ()),
        ("rx_mb_dot", f"SELECT regexp_replace(txt, 'h.llo', 'X') AS r, count(*) AS c FROM {l} GROUP BY r", f"SELECT regexp_replace(txt, 'h.llo', 'X') AS r, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY r", False, ("c",), ()),
        ("rx_caret_nl", f"SELECT regexp_replace(txt, '^b', 'X') AS r, count(*) AS c FROM {l} GROUP BY r", f"SELECT regexp_replace(txt, '^b', 'X') AS r, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY r", False, ("c",), ()),
        ("rx_alt_cap", f"SELECT regexp_replace(txt, '(a)|(z)', '\\1-\\2') AS r, count(*) AS c FROM {l} GROUP BY r", f"SELECT regexp_replace(txt, '(a)|(z)', '\\1-\\2') AS r, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY r", False, ("c",), ()),
        ("avg_char_len", f"SELECT s, avg(length(txt)) AS av, count(*) AS c FROM {l} GROUP BY s", f"SELECT s, avg(length(txt)) AS av, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY s", False, ("s", "c"), ("av",)),
        ("int_plus_str", f"SELECT k1, host, count(*) AS c FROM {l} GROUP BY k1, host", f"SELECT k1, host, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY k1, host", False, ("k1", "c"), ()),
        ("u128_count", f"SELECT k1, k2, count(*) AS c FROM {l} GROUP BY k1, k2", f"SELECT k1, k2, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY k1, k2", False, ("k1", "k2", "c"), ()),
        ("u128_inline", f"SELECT k1, k2, sum(s) AS sm, avg(id) AS av, count(*) AS c FROM {l} GROUP BY k1, k2", f"SELECT k1, k2, sum(s) AS sm, avg(id) AS av, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY k1, k2", False, ("k1", "k2", "sm", "c"), ("av",)),
        ("i64_topk_add", f"SELECT s + 1 AS sp, count(*) AS c FROM {l} GROUP BY s + 1 ORDER BY c DESC, sp ASC NULLS LAST LIMIT 2", f"SELECT s + 1 AS sp, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY s + 1 ORDER BY c DESC, sp ASC NULLS LAST LIMIT 2", True, ("sp", "c"), ()),
    ]
    for label, lam_sql, ora_sql, ordered, ic, fc in queries:
        assert_lamina_matches_oracle(
            cfg,
            lam_sql,
            ora_sql,
            ordered=ordered,
            int_cols=ic,
            float_cols=fc,
            oracle_only=ctx.oracle_only,
            context=f"T5-07 {label}",
        )

    if not ctx.oracle_only:
        try:
            query_lamina(cfg, f"SELECT regexp_replace(txt, '(.)\\1', 'X') AS r, count(*) AS c FROM {l} GROUP BY r")
            raise AssertionError("Expected backreference regex (.)\\1 to fail closed cleanly")
        except PsqlError:
            pass


@register_test(
    test_id="T5-08",
    tier=5,
    bug_ids=("B06", "B07"),
    name="T5_08_f64_special_topk_ordering",
    description="ORDER BY f64 Top-K (ASC NULLS FIRST, DESC NULLS LAST) and GROUP BY f64 mixing -0.0, 0.0, -Inf, +Inf, NaN, NULL",
    requires_extension=False,
)
def test_t5_08(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id integer, f double precision",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, -0.0),
            (2, 0.0),
            (3, '-Infinity'::float8),
            (4, 'Infinity'::float8),
            (5, 'NaN'::float8),
            (6, NULL),
            (7, -1.5),
            (8, 1.5);
        """,
        prefix="t5_08",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT id, f FROM {l} ORDER BY f ASC NULLS FIRST, id ASC LIMIT 5",
        f"SELECT id, f FROM {sql_ident(sch)}.{sql_ident(h)} ORDER BY f ASC NULLS FIRST, id ASC LIMIT 5",
        ordered=True,
        int_cols=("id",),
        float_cols=("f",),
        oracle_only=ctx.oracle_only,
        context="T5-08 ASC NULLS FIRST",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT id, f FROM {l} ORDER BY f DESC NULLS LAST, id ASC LIMIT 5",
        f"SELECT id, f FROM {sql_ident(sch)}.{sql_ident(h)} ORDER BY f DESC NULLS LAST, id ASC LIMIT 5",
        ordered=True,
        int_cols=("id",),
        float_cols=("f",),
        oracle_only=ctx.oracle_only,
        context="T5-08 DESC NULLS LAST",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT f, count(*) AS c FROM {l} GROUP BY f",
        f"SELECT f, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY f",
        int_cols=("c",),
        float_cols=("f",),
        oracle_only=ctx.oracle_only,
        context="T5-08 GROUP BY f",
    )


@register_test(
    test_id="T5-09",
    tier=5,
    bug_ids=("B03", "B06", "B07"),
    name="T5_09_multi_granule_3vl_not_f64_pruning",
    description="Sorted >16,384-row table across multiple granules testing 3VL NOT pushdown over Float64 (-0.0, 0.0, NaN, Inf, NULL)",
    requires_extension=False,
)
def test_t5_09(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id integer, f double precision",
        rows_sql="""
        INSERT INTO {heap}
        SELECT g,
               CASE (g % 10)
                   WHEN 0 THEN -0.0::float8
                   WHEN 1 THEN 0.0::float8
                   WHEN 2 THEN 'NaN'::float8
                   WHEN 3 THEN 'Infinity'::float8
                   WHEN 4 THEN '-Infinity'::float8
                   WHEN 5 THEN NULL::float8
                   WHEN 6 THEN -0.5::float8
                   WHEN 7 THEN 0.5::float8
                   ELSE (g % 50)::float8
               END
        FROM generate_series(1, 16500) AS g;
        """,
        sort_keys=("f", "id"),
        prefix="t5_09",
    )
    for pred in (
        "NOT (f = 0.0)",
        "NOT (f BETWEEN -1.0 AND 1.0)",
        "NOT (f IN (-0.0, 'NaN'::float8))",
        "NOT (f IS NULL AND id > 0)",
    ):
        assert_lamina_matches_oracle(
            cfg,
            f"SELECT count(*) AS c FROM {l} WHERE {pred}",
            f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE {pred}",
            int_cols=("c",),
            oracle_only=ctx.oracle_only,
            context=f"T5-09 {pred}",
        )


@register_test(
    test_id="T5-10",
    tier=5,
    bug_ids=("B14", "B03"),
    name="T5_10_varint_long_strings_and_dict_like",
    description="135-byte varint strings and DictU16 column with LIKE '%', NOT LIKE '%', NOT (LIKE '%'), LIKE '', cross-boundary LIKE, and fail-closed LIKE 'val\\_%'",
    requires_extension=False,
)
def test_t5_10(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id integer, long_txt text, dict_txt text",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, repeat('a', 130) || 'bcdef', 'val_1'),
            (2, repeat('x', 135), 'val_2'),
            (3, '', ''),
            (4, NULL, NULL),
            (5, repeat('m', 129) || 'b' || 'c' || repeat('n', 4), 'val_1'),
            (6, repeat('z', 135), 'val_2');
        """,
        prefix="t5_10",
    )
    for pred in (
        "long_txt LIKE '%'",
        "long_txt NOT LIKE '%'",
        "NOT (long_txt LIKE '%')",
        "long_txt LIKE ''",
        "long_txt LIKE '%bc%'",
        "dict_txt LIKE '%'",
        "dict_txt NOT LIKE '%'",
        "NOT (dict_txt LIKE '%')",
        "dict_txt LIKE ''",
    ):
        assert_lamina_matches_oracle(
            cfg,
            f"SELECT count(*) AS c FROM {l} WHERE {pred}",
            f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE {pred}",
            int_cols=("c",),
            oracle_only=ctx.oracle_only,
            context=f"T5-10 {pred}",
        )
    if not ctx.oracle_only:
        try:
            query_lamina(cfg, f"SELECT count(*) AS c FROM {l} WHERE dict_txt LIKE 'val\\_%'")
            raise AssertionError("Expected escaped LIKE 'val\\_%' to fail closed cleanly")
        except PsqlError:
            pass


@register_test(
    test_id="T5-11",
    tier=5,
    bug_ids=("B08", "B09", "B11"),
    name="T5_11_col_add_const_and_empty_table",
    description="ColAddConst boundary near i16/i32 MIN/MAX and 0-row converted table ungrouped/grouped/scan queries",
    requires_extension=False,
)
def test_t5_11(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="s smallint, i integer",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (32767, 2147483647),
            (-32768, -2147483648),
            (10, 20);
        """,
        prefix="t5_11",
    )
    assert_overflow_safe(
        cfg,
        f"SELECT s + 1 AS sk, count(*) AS c FROM {l} GROUP BY s + 1",
        f"SELECT (s::bigint + 1) AS sk, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY (s::bigint + 1)",
        int_cols=("c",),
        numeric_cols=("sk",),
        oracle_only=ctx.oracle_only,
        context="T5-11 i16 s + 1 at 32767",
    )
    assert_overflow_safe(
        cfg,
        f"SELECT i + 1 AS ik, count(*) AS c FROM {l} GROUP BY i + 1",
        f"SELECT (i::bigint + 1) AS ik, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY (i::bigint + 1)",
        int_cols=("c",),
        numeric_cols=("ik",),
        oracle_only=ctx.oracle_only,
        context="T5-11 i32 i + 1 at i32::MAX",
    )

    _, sch_e, h_e, l_e = ctx.setup_converted_table(
        cfg=cfg,
        columns_sql="s smallint, txt text",
        rows_sql="",
        prefix="t5_11e",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(*) AS c, count(s) AS cs, sum(s) AS sm, avg(s) AS av, min(s) AS mn, max(s) AS mx FROM {l_e}",
        f"SELECT count(*) AS c, count(s) AS cs, sum(s) AS sm, avg(s) AS av, min(s) AS mn, max(s) AS mx FROM {sql_ident(sch_e)}.{sql_ident(h_e)}",
        int_cols=("c", "cs", "sm", "mn", "mx"),
        float_cols=("av",),
        oracle_only=ctx.oracle_only,
        context="T5-11 0-row ungrouped aggs",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT s, count(*) AS c FROM {l_e} GROUP BY s",
        f"SELECT s, count(*) AS c FROM {sql_ident(sch_e)}.{sql_ident(h_e)} GROUP BY s",
        int_cols=("s", "c"),
        oracle_only=ctx.oracle_only,
        context="T5-11 0-row group by",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT s, txt FROM {l_e}",
        f"SELECT s, txt FROM {sql_ident(sch_e)}.{sql_ident(h_e)}",
        int_cols=("s",),
        oracle_only=ctx.oracle_only,
        context="T5-11 0-row scan",
    )


@register_test(
    test_id="T5-12",
    tier=5,
    bug_ids=("B15", "B01", "B02"),
    name="T5_12_pg_basebackup_long_pgdata_relocation",
    description="Relocate PGDATA via pg_basebackup into >105-byte path, start bgworker, query existing parts, run DML + reconcile_table",
    requires_extension=True,
    requires_bgworker=True,
)
def test_t5_12(ctx: TestContext) -> None:
    ctx.require_extension("pg_basebackup relocation requires pg_lamina")
    src_cl = ctx.new_ephemeral_cluster(profile="standard", reconcile_interval_ms=0)
    db_cfg = ctx.new_db("t5_12", cluster=src_cl)
    _, sch, h, l = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id integer, grp text, val bigint",
        rows_sql="INSERT INTO {heap} VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30);",
        lamina_name="reloc_tbl",
        sort_keys=("id",),
        prefix="t5_12",
    )
    assert query_lamina(db_cfg, f"SELECT count(*) AS c, sum(val) AS s FROM {l}") == [{"c": 3, "s": 60}]

    reloc_base = src_cl.paths.root / ("reloc_long_" + "x" * 95)
    reloc_pgdata = reloc_base / "pgdata"
    reloc_sock = src_cl.paths.root / "rs"
    reloc_log = src_cl.paths.root / "reloc.log"
    reloc_base.mkdir(parents=True, exist_ok=True)
    reloc_sock.mkdir(parents=True, exist_ok=True)
    os.chmod(reloc_sock, 0o700)
    assert len(str(reloc_pgdata / "pg_lamina" / "engine.sock")) > MACOS_SUN_LEN

    bb = src_cl._run_pg_bin(
        "pg_basebackup",
        [
            "-h",
            str(src_cl.sock_dir),
            "-p",
            str(src_cl.port),
            "-U",
            "postgres",
            "-D",
            str(reloc_pgdata),
            "-X",
            "stream",
            "-c",
            "fast",
            "-Fp",
            "--no-password",
        ],
        timeout=90.0,
    )
    assert bb.returncode == 0, f"pg_basebackup failed: {bb.stderr or bb.stdout}"

    stop_src = src_cl._run_pg_bin("pg_ctl", ["-D", str(src_cl.pgdata), "-m", "fast", "-w", "stop"], timeout=45.0)
    assert stop_src.returncode == 0, f"Failed to stop source cluster: {stop_src.stderr or stop_src.stdout}"

    reloc_port = allocate_free_port()
    with (reloc_pgdata / "postgresql.conf").open("a", encoding="utf-8") as fh:
        fh.write(
            "\n# --- relocated long PGDATA override ---\n"
            f"unix_socket_directories = '{reloc_sock}'\n"
            f"port = {reloc_port}\n"
            "lamina.reconcile_interval_ms = 200\n"
        )

    reloc_started = False
    try:
        st = src_cl._run_pg_bin(
            "pg_ctl",
            ["-D", str(reloc_pgdata), "-l", str(reloc_log), "-w", "-t", "30", "start"],
            timeout=45.0,
        )
        assert st.returncode == 0, (
            f"Relocated pg_ctl start failed: {st.stderr or st.stdout}\n"
            f"log:\n{reloc_log.read_text(encoding='utf-8', errors='replace') if reloc_log.exists() else ''}"
        )
        reloc_started = True
        reloc_cfg = db_cfg.__class__(
            pg_bin=src_cl.pg_bin,
            host=str(reloc_sock),
            port=reloc_port,
            user="postgres",
            database=db_cfg.database,
        )

        def _bgw_up() -> bool:
            c1 = query_scalar(
                reloc_cfg,
                "SELECT count(*) FROM pg_stat_activity WHERE backend_type LIKE '%pg_lamina%worker%' OR backend_type LIKE '%pg_lamina%launcher%';",
            )
            return int(c1) >= 1

        wait_until(_bgw_up, timeout=8.0, poll_interval=0.1, desc="relocated bgworker startup")

        assert query_lamina(reloc_cfg, f"SELECT count(*) AS c, sum(val) AS s FROM {l}") == [{"c": 3, "s": 60}]
        run_sql(
            reloc_cfg,
            f"""
            INSERT INTO {sql_ident(sch)}.{sql_ident(h)} VALUES (4, 'c', 40);
            UPDATE {sql_ident(sch)}.{sql_ident(h)} SET val = 15 WHERE id = 1;
            DELETE FROM {sql_ident(sch)}.{sql_ident(h)} WHERE id = 2;
            SELECT lamina.reconcile_table({sql_literal(l)});
            """,
        )
        assert_lamina_matches_oracle(
            reloc_cfg,
            f"SELECT grp, count(*) AS c, sum(val) AS s FROM {l} GROUP BY grp",
            f"SELECT grp, count(*) AS c, sum(val) AS s FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY grp",
            int_cols=("c", "s"),
            context="T5-12 post-relocation DML + reconcile",
        )
    finally:
        if reloc_started:
            src_cl._run_pg_bin(
                "pg_ctl",
                ["-D", str(reloc_pgdata), "-m", "immediate", "-w", "stop"],
                timeout=30.0,
            )


@register_test(
    test_id="T5-13",
    tier=5,
    bug_ids=("B01", "B10"),
    name="T5_13_nested_savepoints_truncate_lamina_tables",
    description="Nested SAVEPOINT + TRUNCATE lamina.tables RESTART IDENTITY CASCADE + convert_table + DELETE + ROLLBACK TO SAVEPOINT + COMMIT preserves live table and files",
    requires_extension=True,
)
def test_t5_13(ctx: TestContext) -> None:
    ctx.require_extension("nested savepoints require pg_lamina")
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id integer, v bigint",
        rows_sql="INSERT INTO {heap} VALUES (1, 100), (2, 200);",
        prefix="t5_13",
    )
    _, sch2, h2, _ = ctx.setup_converted_table(
        cfg=cfg,
        columns_sql="id integer, v bigint",
        rows_sql="INSERT INTO {heap} VALUES (10, 1000);",
        prefix="t5_13b",
    )
    db_dir = ctx.db_storage_dir(cfg)
    tid_before = int(query_scalar(cfg, f"SELECT id FROM lamina.tables WHERE name = {sql_literal(l)};"))
    part_dir_before = db_dir / str(tid_before)
    assert part_dir_before.exists() and any(part_dir_before.iterdir())

    run_sql(
        cfg,
        f"""
        BEGIN;
        SAVEPOINT sp1;
        TRUNCATE lamina.tables RESTART IDENTITY CASCADE;
        SAVEPOINT sp2;
        SELECT lamina.convert_table({sql_literal(sch2 + '.' + h2)}::regclass, 'temp_sp2_tbl');
        DELETE FROM lamina.tables WHERE name = 'temp_sp2_tbl';
        ROLLBACK TO SAVEPOINT sp2;
        ROLLBACK TO SAVEPOINT sp1;
        RELEASE SAVEPOINT sp1;
        COMMIT;
        """,
    )
    assert part_dir_before.exists() and any(part_dir_before.iterdir()), (
        f"Live table directory missing after nested savepoint rollback: {part_dir_before}"
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(*) AS c, sum(v) AS s FROM {l}",
        f"SELECT count(*) AS c, sum(v) AS s FROM {sql_ident(sch)}.{sql_ident(h)}",
        int_cols=("c", "s"),
        context="T5-13 post nested savepoint rollback",
    )


@register_test(
    test_id="T5-14",
    tier=5,
    bug_ids=("B16", "B01", "B02"),
    name="T5_14_drop_sort_key_add_same_col_dml_compact",
    description="Convert sorted by (k1, id), DROP COLUMN k1, ADD COLUMN k1 text, INSERT, reconcile_table, UPDATE, DELETE, compact_table with PG17 parity",
    requires_extension=True,
)
def test_t5_14(ctx: TestContext) -> None:
    ctx.require_extension("schema evolution + compact_table requires pg_lamina")
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id integer, k1 integer, v bigint",
        rows_sql="INSERT INTO {heap} VALUES (1, 10, 100), (2, 20, 200), (3, 10, 300);",
        sort_keys=("k1", "id"),
        prefix="t5_14",
    )
    run_sql(
        cfg,
        f"""
        ALTER TABLE {sql_ident(sch)}.{sql_ident(h)} DROP COLUMN k1;
        ALTER TABLE {sql_ident(sch)}.{sql_ident(h)} ADD COLUMN k1 text DEFAULT 'new';
        INSERT INTO {sql_ident(sch)}.{sql_ident(h)} (id, v, k1) VALUES (4, 400, 'alpha'), (5, 500, 'beta');
        SELECT lamina.reconcile_table({sql_literal(l)});
        """,
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT k1, count(*) AS c, sum(v) AS s FROM {l} GROUP BY k1",
        f"SELECT k1, count(*) AS c, sum(v) AS s FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY k1",
        int_cols=("c", "s"),
        context="T5-14 after drop+add+insert+reconcile",
    )
    run_sql(
        cfg,
        f"""
        UPDATE {sql_ident(sch)}.{sql_ident(h)} SET v = 150, k1 = 'updated' WHERE id = 1;
        DELETE FROM {sql_ident(sch)}.{sql_ident(h)} WHERE id = 2;
        SELECT lamina.reconcile_table({sql_literal(l)});
        SELECT lamina.compact_table({sql_literal(l)});
        """,
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT k1, count(*) AS c, sum(v) AS s FROM {l} GROUP BY k1",
        f"SELECT k1, count(*) AS c, sum(v) AS s FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY k1",
        int_cols=("c", "s"),
        context="T5-14 after update+delete+compact",
    )


@register_test(
    test_id="T5-15",
    tier=5,
    bug_ids=("B10",),
    name="T5_15_drop_schema_lamina_cascade_atomic",
    description="DROP SCHEMA lamina CASCADE errors cleanly because extension pg_lamina requires it, leaving converted tables and files intact",
    requires_extension=True,
)
def test_t5_15(ctx: TestContext) -> None:
    ctx.require_extension("DROP SCHEMA lamina CASCADE test requires pg_lamina")
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id integer, v bigint",
        rows_sql="INSERT INTO {heap} VALUES (1, 42), (2, 58);",
        prefix="t5_15",
    )
    try:
        run_sql(cfg, "DROP SCHEMA lamina CASCADE;")
        raise AssertionError("Expected DROP SCHEMA lamina CASCADE to fail")
    except PsqlError as exc:
        msg = str(exc).lower()
        assert "pg_lamina" in msg or "extension" in msg or "requires it" in msg, (
            f"Unexpected DROP SCHEMA error: {exc}"
        )

    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(*) AS c, sum(v) AS s FROM {l}",
        f"SELECT count(*) AS c, sum(v) AS s FROM {sql_ident(sch)}.{sql_ident(h)}",
        int_cols=("c", "s"),
        context="T5-15 intact after failed DROP SCHEMA",
    )
