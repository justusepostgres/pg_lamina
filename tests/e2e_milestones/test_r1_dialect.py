"""Tier 1 & Tier 2 E2E tests for F1: ClickHouse vs Postgres SQL dialect compatibility."""
from __future__ import annotations

import datetime as dt
import math
from decimal import Decimal

from . import PgOracle, TestContext, feature, tier


# ---------------------------------------------------------------------------
# Tier 1: Core Happy Paths (>= 5 tests for F1)
# ---------------------------------------------------------------------------


@tier(1)
@feature("F1")
def test_f1_division_clickhouse_vs_postgres(ctx: TestContext) -> None:
    """5 / 2 yields float 2.5 in ClickHouse vs integer 2 in Postgres; 5.0 / 2 yields 2.5 in both."""
    oracle = PgOracle(ctx)
    loaded = oracle.load_heap_and_lamina(
        table_name="div_nums",
        columns_sql="id integer, num integer, denom integer",
        rows=[
            {"id": 1, "num": 5, "denom": 2},
            {"id": 2, "num": 7, "denom": 4},
            {"id": 3, "num": -9, "denom": 2},
            {"id": 4, "num": 8, "denom": 4},
        ],
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    # Scalar expression comparison
    ch_scalar = ctx.query_lamina(
        "SELECT 5 / 2 AS div_int, 5.0 / 2 AS div_flt",
        dialect="clickhouse",
    )
    assert len(ch_scalar) == 1
    assert math.isclose(float(ch_scalar[0]["div_int"]), 2.5, rel_tol=1e-9, abs_tol=1e-9)
    assert math.isclose(float(ch_scalar[0]["div_flt"]), 2.5, rel_tol=1e-9, abs_tol=1e-9)

    pg_scalar = ctx.query_lamina(
        "SELECT 5 / 2 AS div_int, 5.0 / 2 AS div_flt",
        dialect="postgres",
    )
    assert pg_scalar == [{"div_int": 2, "div_flt": Decimal("2.5")}]

    # Table column division against PgOracle
    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT id, num / denom AS q_div, (num * 1.0) / denom AS q_flt "
            f"FROM {lam} ORDER BY id ASC"
        ),
        pg_sql=(
            f"SELECT id, (num::double precision / denom::double precision) AS q_div, "
            f"(num * 1.0) / denom AS q_flt "
            f"FROM {heap} ORDER BY id ASC"
        ),
        dialect="clickhouse",
        ordered=True,
        int_cols=("id",),
        float_cols=("q_div", "q_flt"),
        context="clickhouse column float division",
    )

    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT id, num / denom AS q_div, (num * 1.0) / denom AS q_flt "
            f"FROM {lam} ORDER BY id ASC"
        ),
        pg_sql=(
            f"SELECT id, num / denom AS q_div, (num * 1.0) / denom AS q_flt "
            f"FROM {heap} ORDER BY id ASC"
        ),
        dialect="postgres",
        ordered=True,
        int_cols=("id", "q_div"),
        float_cols=("q_flt",),
        context="postgres column integer division",
    )


@tier(1)
@feature("F1")
def test_f1_prewhere_filter_rewrite(ctx: TestContext) -> None:
    """ClickHouse PREWHERE rewrites to filter before aggregation and matches PG WHERE."""
    oracle = PgOracle(ctx)
    rows = [
        {
            "id": i,
            "category": ("compute", "storage", "analytics")[i % 3],
            "val": (i * 7) % 100,
            "active": (i % 4 != 0),
        }
        for i in range(1, 241)
    ]
    loaded = oracle.load_heap_and_lamina(
        table_name="prewhere_tbl",
        columns_sql="id integer, category text, val integer, active boolean",
        rows=rows,
        sort_keys=("category", "id"),
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT id, category, val FROM {lam} "
            f"PREWHERE category = 'compute' AND val >= 50 "
            f"ORDER BY id ASC LIMIT 30"
        ),
        pg_sql=(
            f"SELECT id, category, val FROM {heap} "
            f"WHERE category = 'compute' AND val >= 50 "
            f"ORDER BY id ASC LIMIT 30"
        ),
        dialect="clickhouse",
        ordered=True,
        int_cols=("id", "val"),
        context="PREWHERE row filter",
    )

    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT category, count() AS cnt, sum(val) AS sum_val "
            f"FROM {lam} PREWHERE active = true "
            f"GROUP BY category ORDER BY category ASC"
        ),
        pg_sql=(
            f"SELECT category, count(*) AS cnt, sum(val) AS sum_val "
            f"FROM {heap} WHERE active = true "
            f"GROUP BY category ORDER BY category ASC"
        ),
        dialect="clickhouse",
        ordered=True,
        int_cols=("cnt", "sum_val"),
        context="PREWHERE with aggregation",
    )


@tier(1)
@feature("F1")
def test_f1_limit_offset_comma_vs_postgres(ctx: TestContext) -> None:
    """ClickHouse LIMIT offset, count matches Postgres LIMIT count OFFSET offset."""
    oracle = PgOracle(ctx)
    rows = [{"id": i, "tag": f"row_{i:02d}"} for i in range(1, 31)]
    loaded = oracle.load_heap_and_lamina(
        table_name="limit_tbl",
        columns_sql="id integer, tag text",
        rows=rows,
        sort_keys=("id",),
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, tag FROM {lam} ORDER BY id ASC LIMIT 5, 7",
        pg_sql=f"SELECT id, tag FROM {heap} ORDER BY id ASC LIMIT 7 OFFSET 5",
        dialect="clickhouse",
        ordered=True,
        int_cols=("id",),
        context="ClickHouse LIMIT offset, count",
    )

    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, tag FROM {lam} ORDER BY id ASC LIMIT 0, 4",
        pg_sql=f"SELECT id, tag FROM {heap} ORDER BY id ASC LIMIT 4 OFFSET 0",
        dialect="clickhouse",
        ordered=True,
        int_cols=("id",),
        context="ClickHouse LIMIT 0, 4",
    )

    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, tag FROM {lam} ORDER BY id ASC LIMIT 7 OFFSET 5",
        pg_sql=f"SELECT id, tag FROM {heap} ORDER BY id ASC LIMIT 7 OFFSET 5",
        dialect="postgres",
        ordered=True,
        int_cols=("id",),
        context="Postgres LIMIT count OFFSET offset",
    )


@tier(1)
@feature("F1")
def test_f1_order_by_nulls_last_default_clickhouse(ctx: TestContext) -> None:
    """ORDER BY x DESC defaults to NULLS LAST in ClickHouse vs NULLS FIRST in Postgres."""
    oracle = PgOracle(ctx)
    rows = [
        {"id": 1, "score": 10},
        {"id": 2, "score": None},
        {"id": 3, "score": 50},
        {"id": 4, "score": 30},
        {"id": 5, "score": None},
        {"id": 6, "score": 20},
    ]
    loaded = oracle.load_heap_and_lamina(
        table_name="nulls_order_tbl",
        columns_sql="id integer, score integer",
        rows=rows,
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    # ClickHouse defaults both DESC and ASC to NULLS LAST
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, score FROM {lam} ORDER BY score DESC, id ASC",
        pg_sql=f"SELECT id, score FROM {heap} ORDER BY score DESC NULLS LAST, id ASC",
        dialect="clickhouse",
        ordered=True,
        int_cols=("id", "score"),
        context="ClickHouse ORDER BY DESC defaults NULLS LAST",
    )

    # Postgres defaults DESC to NULLS FIRST
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, score FROM {lam} ORDER BY score DESC, id ASC",
        pg_sql=f"SELECT id, score FROM {heap} ORDER BY score DESC, id ASC",
        dialect="postgres",
        ordered=True,
        int_cols=("id", "score"),
        context="Postgres ORDER BY DESC defaults NULLS FIRST",
    )

    # Explicit NULLS FIRST overrides ClickHouse default
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, score FROM {lam} ORDER BY score DESC NULLS FIRST, id ASC",
        pg_sql=f"SELECT id, score FROM {heap} ORDER BY score DESC NULLS FIRST, id ASC",
        dialect="clickhouse",
        ordered=True,
        int_cols=("id", "score"),
        context="ClickHouse explicit NULLS FIRST override",
    )


@tier(1)
@feature("F1")
def test_f1_clickhouse_functions_count_uniq_start_length(ctx: TestContext) -> None:
    """ClickHouse count(), uniqExact(), toStartOfMinute(), length() vs octet_length()."""
    oracle = PgOracle(ctx)
    rows = [
        {"id": 1, "grp": "alpha", "uid": 10, "ts": dt.datetime(2024, 5, 1, 10, 15, 12), "label": "abc"},
        {"id": 2, "grp": "alpha", "uid": 10, "ts": dt.datetime(2024, 5, 1, 10, 15, 59), "label": "café"},
        {"id": 3, "grp": "alpha", "uid": 20, "ts": dt.datetime(2024, 5, 1, 10, 15, 0), "label": "🚀"},
        {"id": 4, "grp": "beta", "uid": 30, "ts": dt.datetime(2024, 5, 1, 11, 42, 33), "label": "hi"},
        {"id": 5, "grp": "beta", "uid": None, "ts": dt.datetime(2024, 5, 1, 11, 42, 45), "label": "日本語"},
    ]
    loaded = oracle.load_heap_and_lamina(
        table_name="ch_funcs_tbl",
        columns_sql="id integer, grp text, uid integer, ts timestamp, label text",
        rows=rows,
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT grp, toStartOfMinute(ts) AS min_bucket, "
            f"count() AS cnt, uniqExact(uid) AS uniq_users, "
            f"max(length(label)) AS max_bytes, max(octet_length(label)) AS max_octets "
            f"FROM {lam} GROUP BY grp, toStartOfMinute(ts) ORDER BY grp ASC"
        ),
        pg_sql=(
            f"SELECT grp, date_trunc('minute', ts) AS min_bucket, "
            f"count(*) AS cnt, count(DISTINCT uid) AS uniq_users, "
            f"max(octet_length(label)) AS max_bytes, max(octet_length(label)) AS max_octets "
            f"FROM {heap} GROUP BY grp, date_trunc('minute', ts) ORDER BY grp ASC"
        ),
        dialect="clickhouse",
        ordered=True,
        int_cols=("cnt", "uniq_users", "max_bytes", "max_octets"),
        timestamp_cols=("min_bucket",),
        context="ClickHouse count/uniqExact/toStartOfMinute/length",
    )


# ---------------------------------------------------------------------------
# Tier 2: Edge Cases & Negative/Error Paths (>= 5 tests for F1)
# ---------------------------------------------------------------------------


@tier(2)
@feature("F1")
def test_f1_limit_zero_and_negative_null_errors(ctx: TestContext) -> None:
    """Zero/past-end limits return empty results; negative or NULL limits reject cleanly."""
    oracle = PgOracle(ctx)
    loaded = oracle.load_heap_and_lamina(
        table_name="lim_edge_tbl",
        columns_sql="id integer, v text",
        rows=[{"id": i, "v": f"v{i}"} for i in range(1, 11)],
        sort_keys=("id",),
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    # Zero & past-end limits
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, v FROM {lam} ORDER BY id LIMIT 0",
        pg_sql=f"SELECT id, v FROM {heap} ORDER BY id LIMIT 0",
        dialect="postgres",
        ordered=True,
        context="LIMIT 0 postgres",
    )
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, v FROM {lam} ORDER BY id LIMIT 0, 0",
        pg_sql=f"SELECT id, v FROM {heap} ORDER BY id LIMIT 0 OFFSET 0",
        dialect="clickhouse",
        ordered=True,
        context="LIMIT 0, 0 clickhouse",
    )
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, v FROM {lam} ORDER BY id LIMIT 100, 5",
        pg_sql=f"SELECT id, v FROM {heap} ORDER BY id LIMIT 5 OFFSET 100",
        dialect="clickhouse",
        ordered=True,
        context="LIMIT offset past end",
    )

    # Negative and NULL limits must error cleanly
    oracle.assert_sql_error(
        f"SELECT id FROM {lam} ORDER BY id LIMIT -1",
        via_lamina=True,
        dialect="clickhouse",
        expected_substrings=("non-negative", "limit", "parse", "negative"),
        context="LIMIT -1 clickhouse",
    )
    oracle.assert_sql_error(
        f"SELECT id FROM {lam} ORDER BY id LIMIT -1",
        via_lamina=True,
        dialect="postgres",
        expected_substrings=("non-negative", "limit", "negative"),
        context="LIMIT -1 postgres",
    )
    oracle.assert_sql_error(
        f"SELECT id FROM {lam} ORDER BY id LIMIT -1, 5",
        via_lamina=True,
        dialect="clickhouse",
        expected_substrings=("non-negative", "offset", "limit", "parse", "negative"),
        context="LIMIT -1, 5 clickhouse",
    )
    oracle.assert_sql_error(
        f"SELECT id FROM {lam} ORDER BY id LIMIT 5 OFFSET -2",
        via_lamina=True,
        dialect="postgres",
        expected_substrings=("non-negative", "offset", "negative"),
        context="OFFSET -2 postgres",
    )
    oracle.assert_sql_error(
        f"SELECT id FROM {lam} ORDER BY id LIMIT NULL",
        via_lamina=True,
        dialect="clickhouse",
        expected_substrings=("null", "limit"),
        context="LIMIT NULL clickhouse",
    )

    # Backend remains healthy
    assert ctx.query_lamina("SELECT 1 AS ok", dialect="clickhouse") == [{"ok": 1}]


@tier(2)
@feature("F1")
def test_f1_division_by_zero_and_null(ctx: TestContext) -> None:
    """NULL division yields NULL; postgres 5/0 & clickhouse intDiv(5,0) error; clickhouse 5/0 yields Infinity."""
    oracle = PgOracle(ctx)
    loaded = oracle.load_heap_and_lamina(
        table_name="div_edge_tbl",
        columns_sql="id integer, a integer, b integer",
        rows=[
            {"id": 1, "a": None, "b": 2},
            {"id": 2, "a": 5, "b": None},
            {"id": 3, "a": 6, "b": 3},
        ],
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    # NULL propagation in both dialects
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, a / b AS q FROM {lam} ORDER BY id ASC",
        pg_sql=f"SELECT id, (a::double precision / b::double precision) AS q FROM {heap} ORDER BY id ASC",
        dialect="clickhouse",
        ordered=True,
        int_cols=("id",),
        float_cols=("q",),
        context="NULL division clickhouse",
    )
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, a / b AS q FROM {lam} ORDER BY id ASC",
        pg_sql=f"SELECT id, a / b AS q FROM {heap} ORDER BY id ASC",
        dialect="postgres",
        ordered=True,
        int_cols=("id", "q"),
        context="NULL division postgres",
    )

    # Integer division by zero raises clean error
    oracle.assert_sql_error(
        "SELECT 5 / 0 AS v",
        via_lamina=True,
        dialect="postgres",
        expected_substrings=("division by zero", "zero"),
        context="postgres 5 / 0 error",
    )
    oracle.assert_sql_error(
        "SELECT intDiv(5, 0) AS v",
        via_lamina=True,
        dialect="clickhouse",
        expected_substrings=("division by zero", "zero"),
        context="clickhouse intDiv(5, 0) error",
    )
    assert ctx.query_lamina("SELECT intDivOrZero(5, 0) AS v", dialect="clickhouse") == [{"v": 0}]

    # ClickHouse 5 / 0 promotes to IEEE-754 float division -> Infinity / -Infinity / NaN
    ch_div0 = ctx.query_lamina(
        "SELECT 5 / 0 AS pos_inf, -5 / 0 AS neg_inf, 0 / 0 AS nan_val",
        dialect="clickhouse",
    )
    assert ch_div0 == [{"pos_inf": "Infinity", "neg_inf": "-Infinity", "nan_val": "NaN"}]


@tier(2)
@feature("F1")
def test_f1_prewhere_with_where_having_and_pg_rejection(ctx: TestContext) -> None:
    """PREWHERE + WHERE + HAVING works in ClickHouse; PREWHERE and LIMIT o, n reject in Postgres dialect."""
    oracle = PgOracle(ctx)
    rows = [
        {"id": 1, "status": "ok", "grp": "a", "amount": 15},
        {"id": 2, "status": "ok", "grp": "a", "amount": 25},
        {"id": 3, "status": "err", "grp": "a", "amount": 35},
        {"id": 4, "status": "ok", "grp": "b", "amount": 5},
        {"id": 5, "status": "ok", "grp": "b", "amount": 12},
        {"id": 6, "status": "ok", "grp": "c", "amount": 50},
        {"id": 7, "status": "ok", "grp": "c", "amount": 60},
    ]
    loaded = oracle.load_heap_and_lamina(
        table_name="prewhere_comb_tbl",
        columns_sql="id integer, status text, grp text, amount integer",
        rows=rows,
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT grp, count() AS cnt, sum(amount) AS total_amt "
            f"FROM {lam} PREWHERE status = 'ok' "
            f"WHERE amount >= 10 "
            f"GROUP BY grp HAVING count() >= 2 "
            f"ORDER BY grp ASC"
        ),
        pg_sql=(
            f"SELECT grp, count(*) AS cnt, sum(amount) AS total_amt "
            f"FROM {heap} WHERE status = 'ok' AND amount >= 10 "
            f"GROUP BY grp HAVING count(*) >= 2 "
            f"ORDER BY grp ASC"
        ),
        dialect="clickhouse",
        ordered=True,
        int_cols=("cnt", "total_amt"),
        context="PREWHERE + WHERE + GROUP BY + HAVING",
    )

    oracle.assert_sql_error(
        f"SELECT id FROM {lam} PREWHERE status = 'ok'",
        via_lamina=True,
        dialect="postgres",
        expected_substrings=("parse", "postgres", "expected"),
        context="PREWHERE rejected in postgres dialect",
    )
    oracle.assert_sql_error(
        f"SELECT id FROM {lam} ORDER BY id LIMIT 1, 2",
        via_lamina=True,
        dialect="postgres",
        expected_substrings=("parse", "postgres", "expected"),
        context="LIMIT o, n rejected in postgres dialect",
    )


@tier(2)
@feature("F1")
def test_f1_utf8_length_vs_octet_length_and_length_utf8(ctx: TestContext) -> None:
    """Multi-byte UTF-8: ClickHouse length() == octet_length() != lengthUTF8(), while Postgres length() == char_length()."""
    oracle = PgOracle(ctx)
    rows = [
        {"id": 1, "txt": "🚀é"},       # 4 + 2 = 6 bytes, 2 chars
        {"id": 2, "txt": "café"},     # 5 bytes, 4 chars
        {"id": 3, "txt": "🚀日本語"},  # 4 + 9 = 13 bytes, 4 chars
        {"id": 4, "txt": ""},         # 0 bytes, 0 chars
        {"id": 5, "txt": None},       # NULL
    ]
    loaded = oracle.load_heap_and_lamina(
        table_name="utf8_len_tbl",
        columns_sql="id integer, txt text",
        rows=rows,
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    ch_actual = oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT id, length(txt) AS byte_len, octet_length(txt) AS oct_len, "
            f"lengthUTF8(txt) AS char_len FROM {lam} ORDER BY id ASC"
        ),
        pg_sql=(
            f"SELECT id, octet_length(txt) AS byte_len, octet_length(txt) AS oct_len, "
            f"char_length(txt) AS char_len FROM {heap} ORDER BY id ASC"
        ),
        dialect="clickhouse",
        ordered=True,
        int_cols=("id", "byte_len", "oct_len", "char_len"),
        context="ClickHouse UTF-8 byte vs char lengths",
    )
    assert ch_actual[0] == {"id": 1, "byte_len": 6, "oct_len": 6, "char_len": 2}
    assert ch_actual[2] == {"id": 3, "byte_len": 13, "oct_len": 13, "char_len": 4}

    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT id, length(txt) AS char_len, octet_length(txt) AS oct_len "
            f"FROM {lam} ORDER BY id ASC"
        ),
        pg_sql=(
            f"SELECT id, length(txt) AS char_len, octet_length(txt) AS oct_len "
            f"FROM {heap} ORDER BY id ASC"
        ),
        dialect="postgres",
        ordered=True,
        int_cols=("id", "char_len", "oct_len"),
        context="Postgres UTF-8 char vs byte lengths",
    )


@tier(2)
@feature("F1")
def test_f1_invalid_sql_non_select_multistatement_and_dialect_guc(ctx: TestContext) -> None:
    """Syntax errors, non-SELECT, multi-statement SQL, and invalid lamina.sql_dialect fail cleanly."""
    oracle = PgOracle(ctx)

    for dialect in ("clickhouse", "postgres"):
        oracle.assert_sql_error(
            "SELECT * FROM ( WHERE",
            via_lamina=True,
            dialect=dialect,
            expected_substrings=("parse", "sql"),
            context=f"syntax error ({dialect})",
        )
        oracle.assert_sql_error(
            "INSERT INTO bogus VALUES (1)",
            via_lamina=True,
            dialect=dialect,
            expected_substrings=("select", "only"),
            context=f"non-SELECT INSERT ({dialect})",
        )
        oracle.assert_sql_error(
            "DROP TABLE bogus",
            via_lamina=True,
            dialect=dialect,
            expected_substrings=("select", "only"),
            context=f"non-SELECT DROP ({dialect})",
        )
        oracle.assert_sql_error(
            "SELECT 1 AS a; SELECT 2 AS b",
            via_lamina=True,
            dialect=dialect,
            expected_substrings=("single", "statement"),
            context=f"multi-statement ({dialect})",
        )
        oracle.assert_sql_error(
            "",
            via_lamina=True,
            dialect=dialect,
            expected_substrings=("single", "statement", "analytical"),
            context=f"empty SQL ({dialect})",
        )

    oracle.assert_sql_error(
        "SET lamina.sql_dialect = 'mysql';",
        via_lamina=False,
        expected_substrings=("invalid value", "lamina.sql_dialect"),
        context="unsupported lamina.sql_dialect value",
    )

    assert ctx.query_lamina("SELECT 42 AS healthy", dialect="clickhouse") == [{"healthy": 42}]


@tier(2)
@feature("F1")
def test_f1_is_distinct_from_precedence_both_dialects(ctx: TestContext) -> None:
    """IS [NOT] DISTINCT FROM binds tighter than NOT/AND/OR while preserving explicit parens in both dialects."""
    oracle = PgOracle(ctx)
    rows = [
        {"id": 1, "a": 1, "b": 2, "c": 1, "d": 1, "e": 0, "svc": "alpha_1", "v": 10},
        {"id": 2, "a": 0, "b": 99, "c": 0, "d": 0, "e": 0, "svc": "beta_1", "v": -5},
        {"id": 3, "a": 1, "b": 99, "c": 2, "d": 3, "e": 1, "svc": "gamma_1", "v": 0},
        {"id": 4, "a": None, "b": 2, "c": None, "d": None, "e": 0, "svc": None, "v": 7},
        {"id": 5, "a": None, "b": 99, "c": 1, "d": 2, "e": 1, "svc": "", "v": 3},
    ]
    loaded = oracle.load_heap_and_lamina(
        table_name="distinct_prec_tbl",
        columns_sql="id integer, a integer, b integer, c integer, d integer, e integer, svc text, v integer",
        rows=rows,
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    dim = oracle.load_heap_and_lamina(
        table_name="distinct_prec_dim",
        columns_sql="id integer, x integer, y integer",
        rows=[
            {"id": 1, "x": 1, "y": 1},
            {"id": 2, "x": 0, "y": 99},
            {"id": 4, "x": None, "y": 1},
        ],
    )
    dlam = dim["lamina"]
    dheap = dim["qualified_heap"]

    shared_queries = [
        (
            "IS NOT DISTINCT FROM AND",
            "SELECT id, a, b FROM {tbl} WHERE a IS NOT DISTINCT FROM 1 AND b = 2 ORDER BY id ASC",
            ("id", "a", "b"),
        ),
        (
            "IS NOT DISTINCT FROM NULL OR",
            "SELECT svc, sum(v) AS s FROM {tbl} WHERE svc IS NOT DISTINCT FROM NULL OR svc = 'beta_1' GROUP BY svc ORDER BY svc ASC NULLS LAST",
            ("s",),
        ),
        (
            "IS DISTINCT FROM OR IN list",
            "SELECT svc, sum(v) AS s FROM {tbl} WHERE svc IS DISTINCT FROM 'alpha_1' OR svc IN ('beta_1', 'gamma_1') GROUP BY svc ORDER BY svc ASC NULLS LAST",
            ("s",),
        ),
        (
            "IS DISTINCT FROM AND IS DISTINCT FROM OR",
            "SELECT id FROM {tbl} WHERE a IS DISTINCT FROM b AND c IS DISTINCT FROM d OR e = 1 ORDER BY id ASC",
            ("id",),
        ),
        (
            "NOT IS DISTINCT FROM AND",
            "SELECT id FROM {tbl} WHERE NOT a IS DISTINCT FROM 1 AND b = 2 ORDER BY id ASC",
            ("id",),
        ),
        (
            "HAVING IS DISTINCT FROM OR",
            "SELECT svc, sum(v) AS s FROM {tbl} GROUP BY svc HAVING svc IS NOT DISTINCT FROM 'alpha_1' OR sum(v) < 0 ORDER BY svc ASC NULLS LAST",
            ("s",),
        ),
        (
            "SELECT IS DISTINCT FROM AND expression",
            "SELECT id, (a IS DISTINCT FROM 1 AND b = 2) AS flag FROM {tbl} ORDER BY id ASC",
            ("id",),
        ),
    ]

    for dialect in ("postgres", "clickhouse"):
        for label, tpl, ints in shared_queries:
            oracle.assert_lamina_matches_pg(
                lamina_sql=tpl.format(tbl=lam),
                pg_sql=tpl.format(tbl=heap),
                dialect=dialect,
                ordered=True,
                int_cols=ints,
                context=f"{label} ({dialect})",
            )

        # Parenthesized boolean RHS must remain grouped inside IS DISTINCT FROM
        oracle.assert_lamina_matches_pg(
            lamina_sql=f"SELECT id FROM {lam} WHERE (a = 1) IS DISTINCT FROM (b = 2 AND c = 1) ORDER BY id ASC",
            pg_sql=f"SELECT id FROM {heap} WHERE (a = 1) IS DISTINCT FROM (b = 2 AND c = 1) ORDER BY id ASC",
            dialect=dialect,
            ordered=True,
            int_cols=("id",),
            context=f"parenthesized boolean RHS ({dialect})",
        )

        # JOIN ON with IS NOT DISTINCT FROM AND
        oracle.assert_lamina_matches_pg(
            lamina_sql=(
                f"SELECT t.id AS id, d.y AS y FROM {lam} t "
                f"JOIN {dlam} d ON t.a IS NOT DISTINCT FROM d.x AND d.y = 1 "
                f"ORDER BY t.id ASC"
            ),
            pg_sql=(
                f"SELECT t.id AS id, d.y AS y FROM {heap} t "
                f"JOIN {dheap} d ON t.a IS NOT DISTINCT FROM d.x AND d.y = 1 "
                f"ORDER BY t.id ASC"
            ),
            dialect=dialect,
            ordered=True,
            int_cols=("id", "y"),
            context=f"JOIN ON IS NOT DISTINCT FROM AND ({dialect})",
        )

    # ClickHouse PREWHERE with IS NOT DISTINCT FROM OR
    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT id, svc FROM {lam} "
            f"PREWHERE svc IS NOT DISTINCT FROM NULL OR svc = 'beta_1' "
            f"WHERE v <> 0 ORDER BY id ASC"
        ),
        pg_sql=(
            f"SELECT id, svc FROM {heap} "
            f"WHERE (svc IS NOT DISTINCT FROM NULL OR svc = 'beta_1') AND v <> 0 "
            f"ORDER BY id ASC"
        ),
        dialect="clickhouse",
        ordered=True,
        int_cols=("id",),
        context="ClickHouse PREWHERE IS NOT DISTINCT FROM OR",
    )
