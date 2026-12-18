"""Tier 3: Cross-Feature Combinations — 24 pairwise tests (T3-01 .. T3-24)."""
from __future__ import annotations

from .concurrent import WorkerTask, run_concurrent, wait_until
from .oracle import (
    assert_lamina_matches_oracle,
    assert_oracle_error,
    assert_overflow_safe,
    compare_results,
    profile_lamina,
    query_lamina,
    query_pg_oracle,
)
from .pg_client import PostgresSession, query_scalar, run_sql, sql_ident, sql_literal
from .registry import TestContext, register_test


@register_test(
    test_id="T3-01",
    tier=3,
    bug_ids=("B03", "B04", "B05", "B06", "B07", "B11", "B12", "B14"),
    name="T3_01_query_workers_1_vs_8",
    description="query_workers=1 vs query_workers=8 across all SQL fixes (3VL NOT, NaN, -0.0, COUNT(DISTINCT f64), COUNT(NULL), REGEXP_REPLACE, LIKE '%', i64::MIN)",
    requires_extension=False,
)
def test_t3_01(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id int, bi bigint, f double precision, url text, txt text",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, -9223372036854775808, -0.0, 'http://www./foo', 'alpha'),
            (2, 0, 0.0, 'https://example.com/a' || chr(10) || 'b', ''),
            (3, 100, 'NaN'::double precision, 'abc', NULL),
            (4, NULL, 1.5, 'https://www./bar', 'beta'),
            (5, 100, 'Infinity'::double precision, 'a_promo', 'gamma');
        """,
        prefix="t3_01",
    )
    queries = [
        (f"SELECT count(*) AS c FROM {l} WHERE NOT (id = 1)", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE NOT (id = 1)", ("c",), ()),
        (f"SELECT count(DISTINCT f) AS d, count(NULL) AS cn, min(f) AS mn, max(f) AS mx, sum(f) AS sm FROM {l}", f"SELECT count(DISTINCT f) AS d, count(NULL) AS cn, min(f) AS mn, max(f) AS mx, sum(f) AS sm FROM {sql_ident(sch)}.{sql_ident(h)}", ("d", "cn"), ("mn", "mx", "sm")),
        (f"SELECT count(*) AS c FROM {l} WHERE txt LIKE '%' AND bi >= -9223372036854775808", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE txt LIKE '%' AND bi >= -9223372036854775808", ("c",), ()),
        (f"SELECT REGEXP_REPLACE(url, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS host, count(*) AS c FROM {l} GROUP BY host ORDER BY host NULLS LAST", f"SELECT REGEXP_REPLACE(url, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS host, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY host ORDER BY host NULLS LAST", ("c",), ()),
    ]
    if ctx.oracle_only:
        for l_sql, o_sql, ic, fc in queries:
            assert_lamina_matches_oracle(cfg, l_sql, o_sql, oracle_only=True, int_cols=ic, float_cols=fc)
        return

    with PostgresSession(cfg) as sess:
        for workers in (1, 8):
            sess.execute(f"BEGIN; SET LOCAL lamina.query_workers = {workers};")
            for l_sql, o_sql, ic, fc in queries:
                assert_lamina_matches_oracle(sess, l_sql, o_sql, int_cols=ic, float_cols=fc, context=f"workers={workers}")
            sess.execute("COMMIT;")


@register_test(
    test_id="T3-02",
    tier=3,
    bug_ids=("B10", "B15"),
    name="T3_02_bgworker_on_vs_off_part_cache_invalidation",
    description="bgworker ON vs OFF across TRUNCATE lamina.tables CASCADE and same table_id reuse",
    requires_bgworker=True,
)
def test_t3_02(ctx: TestContext) -> None:
    ctx.require_extension("requires pg_lamina bgworker")
    # 1. Preloaded cluster (bgworker ON)
    db_on = ctx.new_db("t3_02_on")
    sch = ctx.new_schema("c1", cfg=db_on)
    run_sql(db_on, f"CREATE TABLE {sql_ident(sch)}.h1 (id int, v text); INSERT INTO {sql_ident(sch)}.h1 VALUES (1, 'first'); SELECT lamina.convert_table({sql_literal(sch + '.h1')}::regclass, 't_reuse');")
    assert query_lamina(db_on, "SELECT id, v FROM t_reuse") == [{"id": 1, "v": "first"}]
    run_sql(db_on, "TRUNCATE lamina.tables RESTART IDENTITY CASCADE;")
    run_sql(db_on, f"CREATE TABLE {sql_ident(sch)}.h2 (id int, v text); INSERT INTO {sql_ident(sch)}.h2 VALUES (2, 'second'); SELECT lamina.convert_table({sql_literal(sch + '.h2')}::regclass, 't_reuse');")
    assert query_lamina(db_on, "SELECT id, v FROM t_reuse") == [{"id": 2, "v": "second"}]

    # 2. Non-preloaded cluster (bgworker OFF -> in-process fallback)
    cl_off = ctx.new_ephemeral_cluster(profile="oracle_only")
    db_off = ctx.new_db("t3_02_off", install_extension=False, cluster=cl_off)
    run_sql(db_off, "CREATE EXTENSION pg_lamina;")
    sch2 = ctx.new_schema("c2", cfg=db_off)
    run_sql(db_off, f"CREATE TABLE {sql_ident(sch2)}.h1 (id int, v text); INSERT INTO {sql_ident(sch2)}.h1 VALUES (1, 'off1'); SELECT lamina.convert_table({sql_literal(sch2 + '.h1')}::regclass, 't_reuse');")
    assert query_lamina(db_off, "SELECT id, v FROM t_reuse") == [{"id": 1, "v": "off1"}]
    run_sql(db_off, "TRUNCATE lamina.tables RESTART IDENTITY CASCADE;")
    run_sql(db_off, f"CREATE TABLE {sql_ident(sch2)}.h2 (id int, v text); INSERT INTO {sql_ident(sch2)}.h2 VALUES (2, 'off2'); SELECT lamina.convert_table({sql_literal(sch2 + '.h2')}::regclass, 't_reuse');")
    assert query_lamina(db_off, "SELECT id, v FROM t_reuse") == [{"id": 2, "v": "off2"}]
    cl_off.cleanup()


@register_test(
    test_id="T3-03",
    tier=3,
    bug_ids=("B06", "B07", "B16"),
    name="T3_03_drop_column_reconcile_nan_neg_zero",
    description="ALTER TABLE DROP COLUMN + INSERT NaN/-0.0 + reconcile_table + query",
    requires_extension=False,
)
def test_t3_03(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id int, extra text, f double precision",
        rows_sql="INSERT INTO {heap} VALUES (1, 'drop', -0.0), (2, 'drop', 1.0);",
        prefix="t3_03",
    )
    run_sql(cfg, f"ALTER TABLE {sql_ident(sch)}.{sql_ident(h)} DROP COLUMN extra; INSERT INTO {sql_ident(sch)}.{sql_ident(h)} (id, f) VALUES (3, 'NaN'::double precision), (4, 0.0);")
    if not ctx.oracle_only:
        run_sql(cfg, f"SELECT lamina.reconcile_table({sql_literal(l)});")
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(DISTINCT f) AS d, min(f) AS mn, max(f) AS mx FROM {l}",
        f"SELECT count(DISTINCT f) AS d, min(f) AS mn, max(f) AS mx FROM {sql_ident(sch)}.{sql_ident(h)}",
        oracle_only=ctx.oracle_only,
        int_cols=("d",),
        float_cols=("mn", "mx"),
    )


@register_test(
    test_id="T3-04",
    tier=3,
    bug_ids=("B01", "B10"),
    name="T3_04_savepoints_reconcile_then_drop_extension",
    description="Savepoint-rolled-back reconcile + DELETE followed by DROP EXTENSION CASCADE and reinstall",
)
def test_t3_04(ctx: TestContext) -> None:
    ctx.require_extension("savepoints + DROP EXTENSION requires pg_lamina")
    db_cfg = ctx.new_db("t3_04")
    _, sch, _, lname = ctx.setup_converted_table(cfg=db_cfg, columns_sql="id int", rows_sql="INSERT INTO {heap} VALUES (1);", lamina_name="t_sp_ext")
    run_sql(db_cfg, f"UPDATE {sql_ident(sch)}.h SET id = 2;")
    with PostgresSession(db_cfg) as sess:
        sess.execute("BEGIN;")
        sess.execute("SAVEPOINT s1;")
        sess.execute(f"SELECT lamina.reconcile_table({sql_literal(lname)});")
        sess.execute(f"DELETE FROM lamina.tables WHERE name = {sql_literal(lname)};")
        sess.execute("ROLLBACK TO SAVEPOINT s1;")
        sess.execute("COMMIT;")
    run_sql(db_cfg, "DROP EXTENSION pg_lamina CASCADE;")
    db_dir = ctx.db_storage_dir(db_cfg)
    assert not db_dir.exists() or not any(db_dir.iterdir()), f"Orphaned files in {db_dir}"
    run_sql(db_cfg, "CREATE EXTENSION pg_lamina;")
    run_sql(db_cfg, f"SELECT lamina.convert_table({sql_literal(sch + '.h')}::regclass, 't_sp_ext');")
    assert_lamina_matches_oracle(db_cfg, "SELECT id FROM t_sp_ext ORDER BY id", f"SELECT id FROM {sql_ident(sch)}.h ORDER BY id", ordered=True, int_cols=("id",))


@register_test(
    test_id="T3-05",
    tier=3,
    bug_ids=("B02", "B15"),
    name="T3_05_concurrent_dml_storm_with_bgworker_autoreconcile",
    description="Concurrent UPDATE + INSERT storm while bgworker auto-reconciler is running (interval=200ms)",
    requires_bgworker=True,
    requires_long_pgdata=True,
)
def test_t3_05(ctx: TestContext) -> None:
    lcl = ctx.get_long_cluster()
    db_cfg = ctx.new_db("t3_05", cluster=lcl)
    _, sch, _, lname = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, val int",
        rows_sql="INSERT INTO {heap} SELECT g, g FROM generate_series(1, 20) AS g;",
        lamina_name="t_storm",
    )

    def _inserter(start: int) -> None:
        with PostgresSession(db_cfg, application_name=f"storm_{start}") as s:
            s.execute(f"SET search_path TO {sql_ident(sch)}, public;")
            for i in range(start, start + 25):
                s.execute(f"INSERT INTO h VALUES ({i}, {i});")

    def _updater() -> None:
        with PostgresSession(db_cfg, application_name="storm_upd") as s:
            s.execute(f"SET search_path TO {sql_ident(sch)}, public;")
            s.execute("UPDATE h SET val = val + 1 WHERE id <= 5;")

    outcomes = run_concurrent(
        [
            WorkerTask("ins1", lambda: _inserter(100)),
            WorkerTask("ins2", lambda: _inserter(200)),
            WorkerTask("upd", _updater),
        ],
        use_barrier=True,
        timeout=30.0,
    )
    for o in outcomes:
        assert o.ok, f"Worker {o.name} failed: {o.error}"

    expected = query_pg_oracle(db_cfg, f"SELECT count(*) AS c, sum(val) AS s FROM {sql_ident(sch)}.h")

    def _matches() -> bool:
        try:
            actual = query_lamina(db_cfg, f"SELECT count(*) AS c, sum(val) AS s FROM {lname}")
            compare_results(actual, expected, int_cols=("c", "s"), context="T3-05")
            return True
        except AssertionError:
            return False

    wait_until(
        _matches,
        timeout=10.0,
        poll_interval=0.2,
        desc="bgworker storm convergence",
    )


@register_test(
    test_id="T3-06",
    tier=3,
    bug_ids=("B03", "B06", "B07"),
    name="T3_06_not_3vl_with_nan_neg_zero_null",
    description="WHERE NOT (f = 0.0) and WHERE NOT (f > 1.0) on table with -0.0, 0.0, NaN, NULL",
    requires_extension=False,
)
def test_t3_06(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id int, f double precision",
        rows_sql="INSERT INTO {heap} VALUES (1, -0.0), (2, 0.0), (3, 'NaN'::double precision), (4, 2.0), (5, NULL);",
        prefix="t3_06",
    )
    for pred in ("NOT (f = 0.0)", "NOT (f > 1.0)"):
        assert_lamina_matches_oracle(
            cfg,
            f"SELECT id FROM {l} WHERE {pred} ORDER BY id",
            f"SELECT id FROM {sql_ident(sch)}.{sql_ident(h)} WHERE {pred} ORDER BY id",
            oracle_only=ctx.oracle_only,
            ordered=True,
            int_cols=("id",),
        )


@register_test(
    test_id="T3-07",
    tier=3,
    bug_ids=("B04", "B06", "B07"),
    name="T3_07_groupby_f64_count_distinct_nan_neg_zero",
    description="GROUP BY k with COUNT(DISTINCT f), SUM/MIN/MAX and GROUP BY f across -0.0, 0.0, NaN, NULL",
    requires_extension=False,
)
def test_t3_07(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="k int, f double precision",
        rows_sql="INSERT INTO {heap} VALUES (1, -0.0), (1, 0.0), (1, 'NaN'::double precision), (1, 'NaN'::double precision), (2, NULL), (2, 3.0);",
        prefix="t3_07",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT k, count(DISTINCT f) AS d, sum(f) AS sm, min(f) AS mn, max(f) AS mx FROM {l} GROUP BY k ORDER BY k",
        f"SELECT k, count(DISTINCT f) AS d, sum(f) AS sm, min(f) AS mn, max(f) AS mx FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY k ORDER BY k",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("k", "d"),
        float_cols=("sm", "mn", "mx"),
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT f, count(*) AS c FROM {l} GROUP BY f",
        f"SELECT f, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY f",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
        float_cols=("f",),
    )


@register_test(
    test_id="T3-08",
    tier=3,
    bug_ids=("B06", "B07"),
    name="T3_08_sorted_convert_append_nan_neg_zero",
    description="convert_table_sorted + append_table with NaN, -0.0, NULL and Top-K range query",
    requires_extension=False,
)
def test_t3_08(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id int, f double precision",
        rows_sql="INSERT INTO {heap} VALUES (1, -0.0), (2, 10.0), (3, NULL);",
        sort_keys=("f", "id"),
        prefix="t3_08",
    )
    run_sql(
        cfg,
        f"CREATE TABLE {sql_ident(sch)}.h2 (LIKE {sql_ident(sch)}.{sql_ident(h)}); "
        f"INSERT INTO {sql_ident(sch)}.h2 VALUES (4, 0.0), (5, 'NaN'::double precision), (6, 5.0);",
    )
    if not ctx.oracle_only:
        run_sql(cfg, f"SELECT lamina.append_table({sql_literal(sch + '.h2')}::regclass, {sql_literal(l)}, 'keep');")
    union_ora = f"(SELECT id, f FROM {sql_ident(sch)}.{sql_ident(h)} UNION ALL SELECT id, f FROM {sql_ident(sch)}.h2)"
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT id, f FROM {l} WHERE f >= 0.0 ORDER BY f ASC, id ASC LIMIT 5",
        f"SELECT id, f FROM {union_ora} u WHERE f >= 0.0 ORDER BY f ASC, id ASC LIMIT 5",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("id",),
        float_cols=("f",),
    )


@register_test(
    test_id="T3-09",
    tier=3,
    bug_ids=("B04", "B06", "B12", "B14"),
    name="T3_09_mixed_lz4_zstd_multipart_queries",
    description="Part 0 zstd + Part 1 lz4 mixed-codec queries (COUNT DISTINCT f64, LIKE '%', REGEXP_REPLACE, NaN)",
    requires_extension=False,
)
def test_t3_09(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id int, f double precision, url text",
        rows_sql="INSERT INTO {heap} VALUES (1, 1.5, 'http://www./p0'), (2, 'NaN'::double precision, 'abc');",
        prefix="t3_09",
    )
    if not ctx.oracle_only:
        with PostgresSession(cfg) as sess:
            sess.execute(f"SET lamina.storage_compression = 'lz4'; INSERT INTO {sql_ident(sch)}.{sql_ident(h)} VALUES (3, 2.5, 'https://a.com/p1'), (4, -0.0, 'http://www./p2'); SELECT lamina.reconcile_table({sql_literal(l)});")
    else:
        run_sql(cfg, f"INSERT INTO {sql_ident(sch)}.{sql_ident(h)} VALUES (3, 2.5, 'https://a.com/p1'), (4, -0.0, 'http://www./p2');")

    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(DISTINCT f) AS d, sum(f) AS sm FROM {l} WHERE url LIKE '%'",
        f"SELECT count(DISTINCT f) AS d, sum(f) AS sm FROM {sql_ident(sch)}.{sql_ident(h)} WHERE url LIKE '%'",
        oracle_only=ctx.oracle_only,
        int_cols=("d",),
        float_cols=("sm",),
    )
    expr = r"REGEXP_REPLACE(url, '^https?://(?:www\.)?([^/]+)/.*$', '\1')"
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT {expr} AS h, count(*) AS c FROM {l} GROUP BY h ORDER BY h",
        f"SELECT {expr} AS h, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY h ORDER BY h",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("c",),
    )


@register_test(
    test_id="T3-10",
    tier=3,
    bug_ids=("B03", "B12", "B14"),
    name="T3_10_dict_u16_vs_plain_strings_like_regex",
    description="DictU16 low-cardinality vs Plain high-cardinality string columns with LIKE '%', NOT LIKE, REGEXP_REPLACE",
    requires_extension=False,
)
def test_t3_10(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id int, low_card text, high_card text",
        rows_sql="""
        INSERT INTO {heap}
        SELECT g,
               CASE WHEN g % 3 = 0 THEN NULL WHEN g % 2 = 0 THEN 'foo_tag' ELSE 'bar_tag' END,
               'http://www./' || repeat('x', 80) || '_' || g::text
        FROM generate_series(1, 200) AS g;
        """,
        prefix="t3_10",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(*) AS c FROM {l} WHERE low_card LIKE '%' AND NOT (low_card LIKE '%foo%')",
        f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE low_card LIKE '%' AND NOT (low_card LIKE '%foo%')",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
    )
    expr = r"REGEXP_REPLACE(high_card, '^https?://(?:www\.)?([^/]+)/.*$', '\1')"
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT {expr} AS h, count(*) AS c FROM {l} GROUP BY h",
        f"SELECT {expr} AS h, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY h",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
    )


@register_test(
    test_id="T3-11",
    tier=3,
    bug_ids=("B03", "B05"),
    name="T3_11_count_null_not_3vl_having",
    description="COUNT(NULL) + WHERE NOT (i = 0) + HAVING COUNT(*) > 2",
    requires_extension=False,
)
def test_t3_11(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="k int, i int",
        rows_sql="INSERT INTO {heap} VALUES (1, 1), (1, 2), (1, 3), (1, NULL), (2, 0), (2, 1), (3, 1), (3, 2), (3, 3);",
        prefix="t3_11",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT k, count(NULL) AS cn, count(*) AS c FROM {l} WHERE NOT (i = 0) GROUP BY k HAVING count(*) > 2 ORDER BY k",
        f"SELECT k, count(NULL) AS cn, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE NOT (i = 0) GROUP BY k HAVING count(*) > 2 ORDER BY k",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("k", "cn", "c"),
    )


@register_test(
    test_id="T3-12",
    tier=3,
    bug_ids=("B09", "B11"),
    name="T3_12_min_ints_with_groupby_col_plus_const",
    description="i16::MIN filter combined with GROUP BY s + 1 at 32767 overflow boundary",
    requires_extension=False,
)
def test_t3_12(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="s smallint",
        rows_sql="INSERT INTO {heap} VALUES (-32768), (0), (32767);",
        prefix="t3_12",
    )
    assert_overflow_safe(
        cfg,
        f"SELECT s + 1 AS k, count(*) AS c FROM {l} WHERE s >= -32768 GROUP BY s + 1 ORDER BY k",
        f"SELECT s::bigint + 1 AS k, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE s >= -32768 GROUP BY s::bigint + 1 ORDER BY k",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("k", "c"),
    )


@register_test(
    test_id="T3-13",
    tier=3,
    bug_ids=("B08", "B11"),
    name="T3_13_i64_min_filter_with_groupby_sum_bigint_overflow",
    description="i64::MIN filter combined with GROUP BY SUM(bigint) overflow",
    requires_extension=False,
)
def test_t3_13(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="k int, bi bigint",
        rows_sql="INSERT INTO {heap} VALUES (1, -9223372036854775808), (1, 9223372036854775807), (2, 9223372036854775807), (2, 9223372036854775807);",
        prefix="t3_13",
    )
    assert_overflow_safe(
        cfg,
        f"SELECT k, sum(bi) AS s FROM {l} WHERE bi >= -9223372036854775808 GROUP BY k ORDER BY k",
        f"SELECT k, sum(bi::numeric) AS s FROM {sql_ident(sch)}.{sql_ident(h)} WHERE bi >= -9223372036854775808 GROUP BY k ORDER BY k",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("k",),
        numeric_cols=("s",),
    )


@register_test(
    test_id="T3-14",
    tier=3,
    bug_ids=("B12", "B13"),
    name="T3_14_groupby_alias_precedence_with_regexp_replace",
    description="SELECT REGEXP_REPLACE(url, ...) AS tag GROUP BY tag resolves to table column tag (ERROR); non-shadowing alias succeeds",
    requires_extension=False,
)
def test_t3_14(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="tag text, url text",
        rows_sql="INSERT INTO {heap} VALUES ('t1', 'http://www./a'), ('t2', 'http://www./b');",
        prefix="t3_14",
    )
    assert_oracle_error(
        cfg,
        f"SELECT REGEXP_REPLACE(url, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS tag, count(*) FROM {l} GROUP BY tag",
        f"SELECT REGEXP_REPLACE(url, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS tag, count(*) FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY tag",
        oracle_only=ctx.oracle_only,
        context="T3-14 shadowing alias",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT REGEXP_REPLACE(url, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS host, count(*) AS c FROM {l} GROUP BY host ORDER BY host",
        f"SELECT REGEXP_REPLACE(url, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS host, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY host ORDER BY host",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("c",),
        context="T3-14 non-shadowing alias",
    )


@register_test(
    test_id="T3-15",
    tier=3,
    bug_ids=("B03", "B17"),
    name="T3_15_invalid_date_inside_not_or",
    description="WHERE NOT (d = '2024-02-31' OR i = 1) raises calendar date validation ERROR",
    requires_extension=False,
)
def test_t3_15(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="i int, d date",
        rows_sql="INSERT INTO {heap} VALUES (1, '2024-02-29');",
        prefix="t3_15",
    )
    assert_oracle_error(
        cfg,
        f"SELECT count(*) FROM {l} WHERE NOT (d = '2024-02-31' OR i = 1)",
        f"SELECT count(*) FROM {sql_ident(sch)}.{sql_ident(h)} WHERE NOT (d = '2024-02-31' OR i = 1)",
        oracle_only=ctx.oracle_only,
    )


@register_test(
    test_id="T3-16",
    tier=3,
    bug_ids=("B15", "B16"),
    name="T3_16_drop_column_compact_table_bgworker",
    description="DROP COLUMN + INSERT + compact_table + query via long-$PGDATA bgworker",
    requires_bgworker=True,
    requires_long_pgdata=True,
)
def test_t3_16(ctx: TestContext) -> None:
    lcl = ctx.get_long_cluster()
    db_cfg = ctx.new_db("t3_16", cluster=lcl)
    _, sch, h, l = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, legacy text, score double precision",
        rows_sql="INSERT INTO {heap} VALUES (1, 'old', 10.0);",
        lamina_name="t_cmp_drop",
    )
    run_sql(
        db_cfg,
        f"ALTER TABLE {sql_ident(sch)}.{sql_ident(h)} DROP COLUMN legacy; "
        f"INSERT INTO {sql_ident(sch)}.{sql_ident(h)} (id, score) VALUES (2, 20.0); "
        f"SELECT lamina.compact_table({sql_literal(l)});",
    )
    assert_lamina_matches_oracle(
        db_cfg,
        f"SELECT id, score FROM {l} ORDER BY id",
        f"SELECT id, score FROM {sql_ident(sch)}.{sql_ident(h)} ORDER BY id",
        ordered=True,
        int_cols=("id",),
        float_cols=("score",),
    )


@register_test(
    test_id="T3-17",
    tier=3,
    bug_ids=("B01", "B02"),
    name="T3_17_savepoint_heap_dml_then_reconcile",
    description="BEGIN; INSERT INTO h; SAVEPOINT s1; UPDATE h; ROLLBACK TO s1; COMMIT; reconcile_table",
)
def test_t3_17(ctx: TestContext) -> None:
    ctx.require_extension("heap trigger + savepoint requires pg_lamina")
    db_cfg = ctx.new_db("t3_17")
    _, sch, h, l = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, v text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'init');",
        lamina_name="t_sp_dml",
    )
    with PostgresSession(db_cfg) as sess:
        sess.execute(f"SET search_path TO {sql_ident(sch)}, public;")
        sess.execute("BEGIN;")
        sess.execute(f"INSERT INTO {sql_ident(h)} VALUES (2, 'kept');")
        sess.execute("SAVEPOINT s1;")
        sess.execute(f"UPDATE {sql_ident(h)} SET v = 'rolled_back' WHERE id = 1;")
        sess.execute("ROLLBACK TO SAVEPOINT s1;")
        sess.execute("COMMIT;")
    run_sql(db_cfg, f"SELECT lamina.reconcile_table({sql_literal(l)});")
    assert_lamina_matches_oracle(
        db_cfg,
        f"SELECT id, v FROM {l} ORDER BY id",
        f"SELECT id, v FROM {sql_ident(sch)}.{sql_ident(h)} ORDER BY id",
        ordered=True,
        int_cols=("id",),
    )


@register_test(
    test_id="T3-18",
    tier=3,
    bug_ids=("B04", "B06", "B07", "B14"),
    name="T3_18_ingest_parquet_plus_append_table",
    description="ingest_parquet(events.parquet) + append_table with NaN, -0.0, 0.0, NULL + full PG17 oracle parity",
)
def test_t3_18(ctx: TestContext) -> None:
    ctx.require_extension("ingest_parquet + append_table requires pg_lamina")
    ctx.ensure_extension()
    pq = ctx.fixtures_dir / "events.parquet"
    sch = ctx.new_schema("t3_18")
    lname = ctx.track_lamina_table(f"ev_app_{sch}")
    run_sql(
        ctx.cfg,
        f"""
        CREATE TABLE {sql_ident(sch)}.src_events (
            id bigint, counter_id integer, region_id integer, event_date date,
            event_time timestamp, phrase text, url text, amount double precision
        );
        SELECT lamina.ingest_parquet({sql_literal(str(pq))}, {sql_literal(lname)}, NULL, {sql_literal(sch + '.src_events')}::regclass);
        INSERT INTO {sql_ident(sch)}.src_events VALUES
            (1, 10, 100, '2026-01-01', '2026-01-01 10:01:00', '', 'https://example.com/a', 10.5),
            (2, 10, 100, '2026-01-01', '2026-01-01 10:01:30', 'rust', 'https://google.com/search?q=rust', 20.5),
            (3, 10, 200, '2026-01-02', '2026-01-02 11:05:00', 'rust', 'https://example.com/b', 30.0),
            (4, 20, 100, '2026-01-02', '2026-01-02 12:15:00', 'postgres', 'https://pg.org/docs', 40.0);
        CREATE TABLE {sql_ident(sch)}.extra (LIKE {sql_ident(sch)}.src_events);
        INSERT INTO {sql_ident(sch)}.extra VALUES
            (100, 10, 1, '2026-01-01', '2026-01-01 10:00:00', 'extra', 'http://www./x', 'NaN'::double precision),
            (101, 20, 2, '2026-01-02', '2026-01-02 10:00:00', NULL, NULL, -0.0),
            (102, 20, 3, '2026-01-03', '2026-01-03 10:00:00', 'zero', 'https://a.com/z', 0.0);
        SELECT lamina.append_table({sql_literal(sch + '.extra')}::regclass, {sql_literal(lname)}, 'keep');
        """,
    )
    ora_union = f"(SELECT * FROM {sql_ident(sch)}.src_events UNION ALL SELECT * FROM {sql_ident(sch)}.extra) u"
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(*) AS c, count(DISTINCT amount) AS da, min(amount) AS mn, max(amount) AS mx, sum(amount) AS sm "
        f"FROM {lname} WHERE NOT (region_id = 1) OR url LIKE '%'",
        f"SELECT count(*) AS c, count(DISTINCT amount) AS da, min(amount) AS mn, max(amount) AS mx, sum(amount) AS sm "
        f"FROM {ora_union} WHERE NOT (region_id = 1) OR url LIKE '%'",
        int_cols=("c", "da"),
        float_cols=("mn", "mx", "sm"),
        context="T3-18 filtered aggs",
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT amount, count(*) AS c FROM {lname} GROUP BY amount ORDER BY amount ASC NULLS LAST",
        f"SELECT amount, count(*) AS c FROM {ora_union} GROUP BY amount ORDER BY amount ASC NULLS LAST",
        ordered=True,
        int_cols=("c",),
        float_cols=("amount",),
        context="T3-18 groupby amount",
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(*) AS c FROM {lname} WHERE url NOT LIKE '%'",
        f"SELECT count(*) AS c FROM {ora_union} WHERE url NOT LIKE '%'",
        int_cols=("c",),
        context="T3-18 url not like",
    )


@register_test(
    test_id="T3-19",
    tier=3,
    bug_ids=("B16",),
    name="T3_19_17_incremental_flushes_after_drop_column",
    description="DROP COLUMN followed by 17 INSERT + reconcile_table cycles triggering auto-compaction",
    requires_extension=False,
)
def test_t3_19(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id int, dropped_col text, v int",
        rows_sql="INSERT INTO {heap} VALUES (0, 'x', 0);",
        prefix="t3_19",
    )
    run_sql(cfg, f"ALTER TABLE {sql_ident(sch)}.{sql_ident(h)} DROP COLUMN dropped_col;")
    for step in range(1, 18):
        run_sql(cfg, f"INSERT INTO {sql_ident(sch)}.{sql_ident(h)} (id, v) VALUES ({step}, {step * 10});")
        if not ctx.oracle_only:
            run_sql(cfg, f"SELECT lamina.reconcile_table({sql_literal(l)});")
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(*) AS c, sum(v) AS s FROM {l}",
        f"SELECT count(*) AS c, sum(v) AS s FROM {sql_ident(sch)}.{sql_ident(h)}",
        oracle_only=ctx.oracle_only,
        int_cols=("c", "s"),
    )


@register_test(
    test_id="T3-20",
    tier=3,
    bug_ids=("B03", "B04"),
    name="T3_20_date_trunc_extract_count_distinct_f64_not",
    description="DATE_TRUNC('minute', ts) and EXTRACT(MINUTE FROM ts) with COUNT(DISTINCT f) and WHERE NOT (b = false)",
    requires_extension=False,
)
def test_t3_20(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id int, b boolean, ts timestamp, f double precision",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, true, '2026-01-01 10:05:10', 1.5),
            (2, true, '2026-01-01 10:05:45', 2.5),
            (3, false, '2026-01-01 10:05:50', 9.5),
            (4, NULL, '2026-01-01 10:05:55', 8.5),
            (5, true, '2026-01-01 10:06:10', 1.5);
        """,
        prefix="t3_20",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT date_trunc('minute', ts) AS m, count(DISTINCT f) AS d FROM {l} WHERE NOT (b = false) GROUP BY m ORDER BY m",
        f"SELECT date_trunc('minute', ts) AS m, count(DISTINCT f) AS d FROM {sql_ident(sch)}.{sql_ident(h)} WHERE NOT (b = false) GROUP BY m ORDER BY m",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("d",),
        timestamp_cols=("m",),
    )


@register_test(
    test_id="T3-21",
    tier=3,
    bug_ids=("B03", "B14"),
    name="T3_21_case_when_zero_like_percent_nulls",
    description="GROUP BY CASE WHEN s = 0 THEN txt ELSE 'x' END with WHERE txt LIKE '%' and NULLs",
    requires_extension=False,
)
def test_t3_21(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="s int, txt text",
        rows_sql="INSERT INTO {heap} VALUES (0, 'hit1'), (0, 'hit2'), (1, 'miss'), (0, NULL), (2, '');",
        prefix="t3_21",
    )
    expr = "CASE WHEN s = 0 THEN txt ELSE 'x' END"
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT {expr} AS k, count(*) AS c FROM {l} WHERE txt LIKE '%' GROUP BY k ORDER BY k",
        f"SELECT {expr} AS k, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE txt LIKE '%' GROUP BY k ORDER BY k",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("c",),
    )


@register_test(
    test_id="T3-22",
    tier=3,
    bug_ids=("B06", "B07", "B15"),
    name="T3_22_profile_query_bgworker_nan_neg_zero",
    description="lamina.profile_query on NaN/-0.0 aggregates under long-$PGDATA bgworker",
    requires_bgworker=True,
    requires_long_pgdata=True,
)
def test_t3_22(ctx: TestContext) -> None:
    lcl = ctx.get_long_cluster()
    db_cfg = ctx.new_db("t3_22", cluster=lcl)
    _, sch, h, l = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, f double precision",
        rows_sql="INSERT INTO {heap} VALUES (1, -0.0), (2, 0.0), (3, 'NaN'::double precision);",
        lamina_name="t_prof",
    )
    prof = profile_lamina(db_cfg, f"SELECT min(f) AS mn, max(f) AS mx, count(DISTINCT f) AS d FROM {l}")
    assert prof.get("engine") == "native_v2", f"Unexpected engine: {prof}"
    expected = query_pg_oracle(db_cfg, f"SELECT min(f) AS mn, max(f) AS mx, count(DISTINCT f) AS d FROM {sql_ident(sch)}.{sql_ident(h)}")
    compare_results(prof["rows"], expected, int_cols=("d",), float_cols=("mn", "mx"), context="T3-22 profile_query")


@register_test(
    test_id="T3-23",
    tier=3,
    bug_ids=("B01",),
    name="T3_23_truncate_heap_savepoint_rollback_repopulate",
    description="TRUNCATE heap + savepoint-rolled-back reconcile_table + INSERT + reconcile_table",
)
def test_t3_23(ctx: TestContext) -> None:
    ctx.require_extension("heap truncate + savepoint requires pg_lamina")
    db_cfg = ctx.new_db("t3_23")
    _, sch, h, l = ctx.setup_converted_table(cfg=db_cfg, columns_sql="id int", rows_sql="INSERT INTO {heap} VALUES (1), (2);", lamina_name="t_trsp")
    run_sql(db_cfg, f"TRUNCATE {sql_ident(sch)}.{sql_ident(h)};")
    with PostgresSession(db_cfg) as sess:
        sess.execute("BEGIN;")
        sess.execute("SAVEPOINT s1;")
        sess.execute(f"SELECT lamina.reconcile_table({sql_literal(l)});")
        sess.execute("ROLLBACK TO SAVEPOINT s1;")
        sess.execute("COMMIT;")
    run_sql(db_cfg, f"INSERT INTO {sql_ident(sch)}.{sql_ident(h)} VALUES (10), (20); SELECT lamina.reconcile_table({sql_literal(l)});")
    assert_lamina_matches_oracle(db_cfg, f"SELECT id FROM {l} ORDER BY id", f"SELECT id FROM {sql_ident(sch)}.{sql_ident(h)} ORDER BY id", ordered=True, int_cols=("id",))


@register_test(
    test_id="T3-24",
    tier=3,
    bug_ids=("B10", "B15"),
    name="T3_24_drop_extension_with_bgworker_reuse",
    description="Query via bgworker, DROP EXTENSION CASCADE, CREATE EXTENSION, convert new table, query via bgworker",
    requires_bgworker=True,
    requires_long_pgdata=True,
)
def test_t3_24(ctx: TestContext) -> None:
    lcl = ctx.get_long_cluster()
    db_cfg = ctx.new_db("t3_24", cluster=lcl)
    sch = ctx.new_schema("ext_bg", cfg=db_cfg)
    run_sql(db_cfg, f"CREATE TABLE {sql_ident(sch)}.h (id int, v text); INSERT INTO {sql_ident(sch)}.h VALUES (1, 'before'); SELECT lamina.convert_table({sql_literal(sch + '.h')}::regclass, 't_ext_bg');")
    assert query_lamina(db_cfg, "SELECT id, v FROM t_ext_bg") == [{"id": 1, "v": "before"}]

    run_sql(db_cfg, "DROP EXTENSION pg_lamina CASCADE;")
    run_sql(db_cfg, "CREATE EXTENSION pg_lamina;")
    run_sql(db_cfg, f"TRUNCATE {sql_ident(sch)}.h; INSERT INTO {sql_ident(sch)}.h VALUES (2, 'after'); SELECT lamina.convert_table({sql_literal(sch + '.h')}::regclass, 't_ext_bg');")
    assert query_lamina(db_cfg, "SELECT id, v FROM t_ext_bg") == [{"id": 2, "v": "after"}]
