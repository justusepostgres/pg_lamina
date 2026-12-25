"""Tier 1 & Tier 2 E2E tests for F3: Hash JOIN (INNER & LEFT)."""
from __future__ import annotations

from . import (
    PgOracle,
    TestContext,
    feature,
    generate_star_schema_dataset,
    tier,
)


def _load_star_schema(oracle: PgOracle) -> dict[str, dict[str, str]]:
    ds = generate_star_schema_dataset(num_events=20_000, num_users=500, num_products=100, seed=42)
    users = oracle.load_heap_and_lamina(
        table_name="dim_users",
        columns_sql=ds["dim_users"]["columns_sql"],
        columns=ds["dim_users"]["columns"],
        rows=ds["dim_users"]["rows"],
        sort_keys=("user_id",),
    )
    products = oracle.load_heap_and_lamina(
        table_name="dim_products",
        columns_sql=ds["dim_products"]["columns_sql"],
        columns=ds["dim_products"]["columns"],
        rows=ds["dim_products"]["rows"],
        sort_keys=("product_id",),
    )
    events = oracle.load_heap_and_lamina(
        table_name="events",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_date", "event_id"),
    )
    return {"users": users, "products": products, "events": events}


# ---------------------------------------------------------------------------
# Tier 1: Core Happy Paths (>= 5 tests for F3)
# ---------------------------------------------------------------------------


@tier(1)
@feature("F3")
def test_f3_inner_join_on_and_oracle_parity(ctx: TestContext) -> None:
    """INNER JOIN with ON predicate, aliases, and qualified columns matches PgOracle."""
    oracle = PgOracle(ctx)
    tables = _load_star_schema(oracle)
    ev_l, ev_h = tables["events"]["lamina"], tables["events"]["qualified_heap"]
    us_l, us_h = tables["users"]["lamina"], tables["users"]["qualified_heap"]

    lam_sql = (
        f"SELECT e.event_id AS event_id, e.user_id AS user_id, "
        f"u.country AS country, u.tier AS tier, e.amount AS amount, e.code AS code "
        f"FROM {ev_l} e INNER JOIN {us_l} u ON e.user_id = u.user_id "
        f"WHERE e.event_id <= 5000 "
        f"ORDER BY e.event_id ASC LIMIT 500"
    )
    pg_sql = (
        f"SELECT e.event_id AS event_id, e.user_id AS user_id, "
        f"u.country AS country, u.tier AS tier, e.amount AS amount, e.code AS code "
        f"FROM {ev_h} e INNER JOIN {us_h} u ON e.user_id = u.user_id "
        f"WHERE e.event_id <= 5000 "
        f"ORDER BY e.event_id ASC LIMIT 500"
    )
    for dialect in ("postgres", "clickhouse"):
        oracle.assert_lamina_matches_pg(
            lamina_sql=lam_sql,
            pg_sql=pg_sql,
            dialect=dialect,
            ordered=True,
            int_cols=("event_id", "user_id"),
            float_cols=("amount",),
            bpchar_cols=("code",),
            context=f"INNER JOIN ON ({dialect})",
        )


@tier(1)
@feature("F3")
def test_f3_left_join_unmatched_left_rows_null(ctx: TestContext) -> None:
    """LEFT JOIN preserves unmatched and NULL-keyed left rows with NULL right columns."""
    oracle = PgOracle(ctx)
    tables = _load_star_schema(oracle)
    ev_l, ev_h = tables["events"]["lamina"], tables["events"]["qualified_heap"]
    us_l, us_h = tables["users"]["lamina"], tables["users"]["qualified_heap"]

    # Detail check over first 1000 events (includes user_id IS NULL and unmatched user_id > 500)
    lam_detail = (
        f"SELECT e.event_id AS event_id, e.user_id AS user_id, "
        f"u.user_id AS matched_uid, u.country AS country, u.is_vip AS is_vip "
        f"FROM {ev_l} e LEFT JOIN {us_l} u ON e.user_id = u.user_id "
        f"WHERE e.event_id <= 1000 ORDER BY e.event_id ASC"
    )
    pg_detail = (
        f"SELECT e.event_id AS event_id, e.user_id AS user_id, "
        f"u.user_id AS matched_uid, u.country AS country, u.is_vip AS is_vip "
        f"FROM {ev_h} e LEFT JOIN {us_h} u ON e.user_id = u.user_id "
        f"WHERE e.event_id <= 1000 ORDER BY e.event_id ASC"
    )
    actual = oracle.assert_lamina_matches_pg(
        lamina_sql=lam_detail,
        pg_sql=pg_detail,
        dialect="postgres",
        ordered=True,
        int_cols=("event_id", "user_id", "matched_uid"),
        context="LEFT JOIN detail unmatched NULLs",
    )
    assert len(actual) == 1000
    assert any(r["user_id"] is not None and r["matched_uid"] is None for r in actual)
    assert any(r["user_id"] is None and r["matched_uid"] is None for r in actual)

    # Aggregate verification across all 20,000 events filtering on NULL right side
    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT count(*) AS total_rows, "
            f"count(u.user_id) AS matched_rows, "
            f"sum(CASE WHEN u.user_id IS NULL THEN 1 ELSE 0 END) AS unmatched_rows "
            f"FROM {ev_l} e LEFT JOIN {us_l} u ON e.user_id = u.user_id"
        ),
        pg_sql=(
            f"SELECT count(*) AS total_rows, "
            f"count(u.user_id) AS matched_rows, "
            f"sum(CASE WHEN u.user_id IS NULL THEN 1 ELSE 0 END) AS unmatched_rows "
            f"FROM {ev_h} e LEFT JOIN {us_h} u ON e.user_id = u.user_id"
        ),
        dialect="postgres",
        int_cols=("total_rows", "matched_rows", "unmatched_rows"),
        context="LEFT JOIN matched vs unmatched aggregate counts",
    )


@tier(1)
@feature("F3")
def test_f3_multi_match_join_cardinality(ctx: TestContext) -> None:
    """1-to-many and many-to-many join keys produce exact multiplicative cardinality."""
    oracle = PgOracle(ctx)
    left_loaded = oracle.load_heap_and_lamina(
        table_name="mm_left",
        columns_sql="lid integer, k integer, ltag text",
        rows=[
            {"lid": 1, "k": 10, "ltag": "L1"},
            {"lid": 2, "k": 10, "ltag": "L2"},
            {"lid": 3, "k": 20, "ltag": "L3"},
            {"lid": 4, "k": 30, "ltag": "L4"},
        ],
    )
    right_loaded = oracle.load_heap_and_lamina(
        table_name="mm_right",
        columns_sql="rid integer, k integer, rtag text",
        rows=[
            {"rid": 101, "k": 10, "rtag": "R1"},
            {"rid": 102, "k": 10, "rtag": "R2"},
            {"rid": 103, "k": 10, "rtag": "R3"},
            {"rid": 104, "k": 20, "rtag": "R4"},
            {"rid": 105, "k": 40, "rtag": "R5"},
        ],
    )
    ll, lh = left_loaded["lamina"], left_loaded["qualified_heap"]
    rl, rh = right_loaded["lamina"], right_loaded["qualified_heap"]

    inner_rows = oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT l.lid AS lid, r.rid AS rid, l.k AS k, l.ltag AS ltag, r.rtag AS rtag "
            f"FROM {ll} l INNER JOIN {rl} r ON l.k = r.k "
            f"ORDER BY l.lid ASC, r.rid ASC"
        ),
        pg_sql=(
            f"SELECT l.lid AS lid, r.rid AS rid, l.k AS k, l.ltag AS ltag, r.rtag AS rtag "
            f"FROM {lh} l INNER JOIN {rh} r ON l.k = r.k "
            f"ORDER BY l.lid ASC, r.rid ASC"
        ),
        dialect="postgres",
        ordered=True,
        int_cols=("lid", "rid", "k"),
        context="many-to-many INNER JOIN cardinality",
    )
    assert len(inner_rows) == 7  # 2*3 + 1*1

    left_rows = oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT l.lid AS lid, r.rid AS rid, l.k AS k, l.ltag AS ltag, r.rtag AS rtag "
            f"FROM {ll} l LEFT JOIN {rl} r ON l.k = r.k "
            f"ORDER BY l.lid ASC, r.rid ASC NULLS LAST"
        ),
        pg_sql=(
            f"SELECT l.lid AS lid, r.rid AS rid, l.k AS k, l.ltag AS ltag, r.rtag AS rtag "
            f"FROM {lh} l LEFT JOIN {rh} r ON l.k = r.k "
            f"ORDER BY l.lid ASC, r.rid ASC NULLS LAST"
        ),
        dialect="postgres",
        ordered=True,
        int_cols=("lid", "rid", "k"),
        context="many-to-many LEFT JOIN cardinality",
    )
    assert len(left_rows) == 8


@tier(1)
@feature("F3")
def test_f3_chained_three_table_star_schema_join(ctx: TestContext) -> None:
    """Chained 3-table star-schema join (events -> dim_users -> dim_products) matches PgOracle."""
    oracle = PgOracle(ctx)
    tables = _load_star_schema(oracle)
    ev_l, ev_h = tables["events"]["lamina"], tables["events"]["qualified_heap"]
    us_l, us_h = tables["users"]["lamina"], tables["users"]["qualified_heap"]
    pr_l, pr_h = tables["products"]["lamina"], tables["products"]["qualified_heap"]

    lam_sql = (
        f"SELECT e.event_id AS event_id, u.country AS country, u.tier AS tier, "
        f"p.category AS category, p.brand AS brand, p.unit_price AS unit_price, "
        f"e.qty AS qty, e.amount AS amount, e.code AS code "
        f"FROM {ev_l} e "
        f"INNER JOIN {us_l} u ON e.user_id = u.user_id "
        f"LEFT JOIN {pr_l} p ON e.product_id = p.product_id "
        f"WHERE e.event_id <= 4000 "
        f"ORDER BY e.event_id ASC LIMIT 1000"
    )
    pg_sql = (
        f"SELECT e.event_id AS event_id, u.country AS country, u.tier AS tier, "
        f"p.category AS category, p.brand AS brand, p.unit_price AS unit_price, "
        f"e.qty AS qty, e.amount AS amount, e.code AS code "
        f"FROM {ev_h} e "
        f"INNER JOIN {us_h} u ON e.user_id = u.user_id "
        f"LEFT JOIN {pr_h} p ON e.product_id = p.product_id "
        f"WHERE e.event_id <= 4000 "
        f"ORDER BY e.event_id ASC LIMIT 1000"
    )
    actual = oracle.assert_lamina_matches_pg(
        lamina_sql=lam_sql,
        pg_sql=pg_sql,
        dialect="postgres",
        ordered=True,
        int_cols=("event_id", "qty"),
        float_cols=("unit_price", "amount"),
        bpchar_cols=("brand", "code"),
        context="chained 3-table star-schema join",
    )
    assert len(actual) == 1000


@tier(1)
@feature("F3")
def test_f3_join_with_where_pushdown_group_by_having(ctx: TestContext) -> None:
    """JOIN combined with WHERE predicate pushdown, GROUP BY, HAVING, and ORDER BY matches PgOracle."""
    oracle = PgOracle(ctx)
    tables = _load_star_schema(oracle)
    ev_l, ev_h = tables["events"]["lamina"], tables["events"]["qualified_heap"]
    us_l, us_h = tables["users"]["lamina"], tables["users"]["qualified_heap"]
    pr_l, pr_h = tables["products"]["lamina"], tables["products"]["qualified_heap"]

    lam_sql = (
        f"SELECT u.country AS country, p.category AS category, "
        f"count(*) AS cnt, sum(e.qty) AS sum_qty, sum(e.amount) AS sum_amt, "
        f"avg(p.unit_price) AS avg_price "
        f"FROM {ev_l} e "
        f"INNER JOIN {us_l} u ON e.user_id = u.user_id "
        f"INNER JOIN {pr_l} p ON e.product_id = p.product_id "
        f"WHERE e.is_paid = true AND u.is_vip = true AND e.event_date >= DATE '2024-02-01' "
        f"GROUP BY u.country, p.category "
        f"HAVING count(*) >= 3 "
        f"ORDER BY u.country ASC NULLS LAST, p.category ASC NULLS LAST"
    )
    pg_sql = (
        f"SELECT u.country AS country, p.category AS category, "
        f"count(*) AS cnt, sum(e.qty) AS sum_qty, sum(e.amount) AS sum_amt, "
        f"avg(p.unit_price) AS avg_price "
        f"FROM {ev_h} e "
        f"INNER JOIN {us_h} u ON e.user_id = u.user_id "
        f"INNER JOIN {pr_h} p ON e.product_id = p.product_id "
        f"WHERE e.is_paid = true AND u.is_vip = true AND e.event_date >= DATE '2024-02-01' "
        f"GROUP BY u.country, p.category "
        f"HAVING count(*) >= 3 "
        f"ORDER BY u.country ASC NULLS LAST, p.category ASC NULLS LAST"
    )
    for dialect in ("postgres", "clickhouse"):
        oracle.assert_lamina_matches_pg(
            lamina_sql=lam_sql,
            pg_sql=pg_sql,
            dialect=dialect,
            ordered=True,
            int_cols=("cnt", "sum_qty"),
            float_cols=("sum_amt", "avg_price"),
            context=f"JOIN + WHERE + GROUP BY + HAVING ({dialect})",
        )


# ---------------------------------------------------------------------------
# Tier 2: Edge Cases & Negative/Error Paths (>= 5 tests for F3)
# ---------------------------------------------------------------------------


@tier(2)
@feature("F3")
def test_f3_null_join_keys_never_match(ctx: TestContext) -> None:
    """NULL join keys never match NULL in INNER or LEFT JOIN (SQL NULL != NULL)."""
    oracle = PgOracle(ctx)
    left_loaded = oracle.load_heap_and_lamina(
        table_name="null_key_l",
        columns_sql="id integer, k integer, lval text",
        rows=[
            {"id": 1, "k": None, "lval": "lnull1"},
            {"id": 2, "k": None, "lval": "lnull2"},
            {"id": 3, "k": 1, "lval": "l1"},
            {"id": 4, "k": 2, "lval": "l2"},
        ],
    )
    right_loaded = oracle.load_heap_and_lamina(
        table_name="null_key_r",
        columns_sql="id integer, k integer, rval text",
        rows=[
            {"id": 10, "k": None, "rval": "rnull1"},
            {"id": 11, "k": None, "rval": "rnull2"},
            {"id": 12, "k": 1, "rval": "r1"},
        ],
    )
    ll, lh = left_loaded["lamina"], left_loaded["qualified_heap"]
    rl, rh = right_loaded["lamina"], right_loaded["qualified_heap"]

    inner_res = oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT l.id AS lid, r.id AS rid, l.k AS k, l.lval AS lval, r.rval AS rval "
            f"FROM {ll} l INNER JOIN {rl} r ON l.k = r.k ORDER BY l.id ASC"
        ),
        pg_sql=(
            f"SELECT l.id AS lid, r.id AS rid, l.k AS k, l.lval AS lval, r.rval AS rval "
            f"FROM {lh} l INNER JOIN {rh} r ON l.k = r.k ORDER BY l.id ASC"
        ),
        dialect="postgres",
        ordered=True,
        int_cols=("lid", "rid", "k"),
        context="NULL join keys INNER JOIN",
    )
    assert len(inner_res) == 1

    left_res = oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT l.id AS lid, r.id AS rid, l.k AS k, l.lval AS lval, r.rval AS rval "
            f"FROM {ll} l LEFT JOIN {rl} r ON l.k = r.k ORDER BY l.id ASC"
        ),
        pg_sql=(
            f"SELECT l.id AS lid, r.id AS rid, l.k AS k, l.lval AS lval, r.rval AS rval "
            f"FROM {lh} l LEFT JOIN {rh} r ON l.k = r.k ORDER BY l.id ASC"
        ),
        dialect="postgres",
        ordered=True,
        int_cols=("lid", "rid", "k"),
        context="NULL join keys LEFT JOIN",
    )
    assert len(left_res) == 4
    assert all(r["rid"] is None and r["rval"] is None for r in left_res if r["k"] is None)


@tier(2)
@feature("F3")
def test_f3_empty_right_table(ctx: TestContext) -> None:
    """Empty right table yields 0 rows for INNER JOIN and all NULL-padded left rows for LEFT JOIN."""
    oracle = PgOracle(ctx)
    left_loaded = oracle.load_heap_and_lamina(
        table_name="nonempty_l",
        columns_sql="id integer, k integer, lval text",
        rows=[{"id": i, "k": i % 5, "lval": f"row{i}"} for i in range(1, 26)],
    )
    right_loaded = oracle.load_heap_and_lamina(
        table_name="empty_r",
        columns_sql="id integer, k integer, rval text",
        rows=[],
    )
    ll, lh = left_loaded["lamina"], left_loaded["qualified_heap"]
    rl, rh = right_loaded["lamina"], right_loaded["qualified_heap"]

    inner_res = oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT l.id AS lid, r.rval AS rval FROM {ll} l INNER JOIN {rl} r ON l.k = r.k",
        pg_sql=f"SELECT l.id AS lid, r.rval AS rval FROM {lh} l INNER JOIN {rh} r ON l.k = r.k",
        dialect="postgres",
        int_cols=("lid",),
        context="empty right table INNER JOIN",
    )
    assert inner_res == []

    left_res = oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT l.id AS lid, l.lval AS lval, r.id AS rid, r.rval AS rval "
            f"FROM {ll} l LEFT JOIN {rl} r ON l.k = r.k ORDER BY l.id ASC"
        ),
        pg_sql=(
            f"SELECT l.id AS lid, l.lval AS lval, r.id AS rid, r.rval AS rval "
            f"FROM {lh} l LEFT JOIN {rh} r ON l.k = r.k ORDER BY l.id ASC"
        ),
        dialect="postgres",
        ordered=True,
        int_cols=("lid", "rid"),
        context="empty right table LEFT JOIN",
    )
    assert len(left_res) == 25
    assert all(r["rid"] is None and r["rval"] is None for r in left_res)


@tier(2)
@feature("F3")
def test_f3_empty_left_table(ctx: TestContext) -> None:
    """Empty left table yields 0 rows for both INNER JOIN and LEFT JOIN."""
    oracle = PgOracle(ctx)
    left_loaded = oracle.load_heap_and_lamina(
        table_name="empty_l",
        columns_sql="id integer, k integer, lval text",
        rows=[],
    )
    right_loaded = oracle.load_heap_and_lamina(
        table_name="nonempty_r",
        columns_sql="id integer, k integer, rval text",
        rows=[{"id": i, "k": i, "rval": f"r{i}"} for i in range(1, 21)],
    )
    ll, lh = left_loaded["lamina"], left_loaded["qualified_heap"]
    rl, rh = right_loaded["lamina"], right_loaded["qualified_heap"]

    for join_kw in ("INNER JOIN", "LEFT JOIN"):
        res = oracle.assert_lamina_matches_pg(
            lamina_sql=f"SELECT l.id AS lid, r.rval AS rval FROM {ll} l {join_kw} {rl} r ON l.k = r.k",
            pg_sql=f"SELECT l.id AS lid, r.rval AS rval FROM {lh} l {join_kw} {rh} r ON l.k = r.k",
            dialect="postgres",
            int_cols=("lid",),
            context=f"empty left table {join_kw}",
        )
        assert res == []


@tier(2)
@feature("F3")
def test_f3_using_clause_and_self_join_distinct_aliases(ctx: TestContext) -> None:
    """JOIN USING (col) coalesces join key and self-join with distinct aliases matches PgOracle."""
    oracle = PgOracle(ctx)
    a_loaded = oracle.load_heap_and_lamina(
        table_name="using_a",
        columns_sql="id integer, k integer, aval text",
        rows=[
            {"id": 1, "k": 10, "aval": "a1"},
            {"id": 2, "k": 20, "aval": "a2"},
            {"id": 3, "k": 30, "aval": "a3"},
        ],
    )
    b_loaded = oracle.load_heap_and_lamina(
        table_name="using_b",
        columns_sql="id integer, k integer, bval text",
        rows=[
            {"id": 101, "k": 10, "bval": "b1"},
            {"id": 102, "k": 20, "bval": "b2"},
            {"id": 103, "k": 40, "bval": "b4"},
        ],
    )
    al, ah = a_loaded["lamina"], a_loaded["qualified_heap"]
    bl, bh = b_loaded["lamina"], b_loaded["qualified_heap"]

    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT k, a.id AS aid, a.aval AS aval, b.id AS bid, b.bval AS bval "
            f"FROM {al} a LEFT JOIN {bl} b USING (k) ORDER BY k ASC"
        ),
        pg_sql=(
            f"SELECT k, a.id AS aid, a.aval AS aval, b.id AS bid, b.bval AS bval "
            f"FROM {ah} a LEFT JOIN {bh} b USING (k) ORDER BY k ASC"
        ),
        dialect="postgres",
        ordered=True,
        int_cols=("k", "aid", "bid"),
        context="LEFT JOIN USING (k)",
    )

    # Self-join with distinct aliases
    self_loaded = oracle.load_heap_and_lamina(
        table_name="self_tbl",
        columns_sql="id integer, grp text, val integer",
        rows=[
            {"id": 1, "grp": "x", "val": 10},
            {"id": 2, "grp": "x", "val": 20},
            {"id": 3, "grp": "x", "val": 30},
            {"id": 4, "grp": "y", "val": 40},
        ],
    )
    sl, sh = self_loaded["lamina"], self_loaded["qualified_heap"]
    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT a.id AS id_a, b.id AS id_b, a.grp AS grp, (a.val + b.val) AS pair_sum "
            f"FROM {sl} a INNER JOIN {sl} b ON a.grp = b.grp AND a.id < b.id "
            f"ORDER BY a.id ASC, b.id ASC"
        ),
        pg_sql=(
            f"SELECT a.id AS id_a, b.id AS id_b, a.grp AS grp, (a.val + b.val) AS pair_sum "
            f"FROM {sh} a INNER JOIN {sh} b ON a.grp = b.grp AND a.id < b.id "
            f"ORDER BY a.id ASC, b.id ASC"
        ),
        dialect="postgres",
        ordered=True,
        int_cols=("id_a", "id_b", "pair_sum"),
        context="self-join with distinct aliases",
    )


@tier(2)
@feature("F3")
def test_f3_join_errors_unsupported_types_ambiguous_missing(ctx: TestContext) -> None:
    """Unsupported JOIN types, ambiguous columns, missing tables/columns, and unaliased self-joins fail cleanly."""
    oracle = PgOracle(ctx)
    t1 = oracle.load_heap_and_lamina(
        table_name="err_j1",
        columns_sql="id integer, k integer",
        rows=[{"id": 1, "k": 10}],
    )["lamina"]
    t2 = oracle.load_heap_and_lamina(
        table_name="err_j2",
        columns_sql="id integer, k integer",
        rows=[{"id": 2, "k": 10}],
    )["lamina"]

    # Unsupported join types
    for bad_join in (
        f"SELECT a.id AS id FROM {t1} a RIGHT JOIN {t2} b ON a.k = b.k",
        f"SELECT a.id AS id FROM {t1} a FULL OUTER JOIN {t2} b ON a.k = b.k",
        f"SELECT a.id AS id FROM {t1} a NATURAL JOIN {t2} b",
        f"SELECT a.id AS id FROM {t1} a GLOBAL INNER JOIN {t2} b ON a.k = b.k",
        f"SELECT a.id AS id FROM {t1} a ASOF JOIN {t2} b ON a.k = b.k",
    ):
        oracle.assert_sql_error(
            bad_join,
            via_lamina=True,
            dialect="clickhouse",
            context=f"unsupported join: {bad_join[:60]}",
        )

    # Ambiguous unqualified column, missing table, missing column, unaliased self-join
    for bad_ref in (
        f"SELECT k FROM {t1} a INNER JOIN {t2} b ON a.k = b.k",
        f"SELECT a.id FROM {t1} a INNER JOIN no_such_table_xyz b ON a.k = b.k",
        f"SELECT a.id FROM {t1} a INNER JOIN {t2} b ON a.k = b.missing_col",
        f"SELECT id FROM {t1} INNER JOIN {t1} ON {t1}.k = {t1}.k",
    ):
        oracle.assert_sql_error(
            bad_ref,
            via_lamina=True,
            dialect="postgres",
            context=f"invalid join ref: {bad_ref[:60]}",
        )

    assert ctx.query_lamina(
        f"SELECT a.id AS id FROM {t1} a INNER JOIN {t2} b ON a.k = b.k",
        dialect="postgres",
    ) == [{"id": 1}]


@tier(2)
@feature("F3")
def test_f3_join_sum_i64_overflow_and_cancellation(ctx: TestContext) -> None:
    """Generic SumAcc rejects i64 overflow on JOIN/FILTER/multi-granule merge and allows cancellation."""
    oracle = PgOracle(ctx)
    facts = oracle.load_heap_and_lamina(
        table_name="sum_ov_facts",
        columns_sql="id bigint, grp text, v bigint",
        rows=[
            {"id": 1, "grp": "a", "v": 9_223_372_036_854_775_800},
            {"id": 2, "grp": "a", "v": 100},
            {"id": 3, "grp": "b", "v": 10},
            {"id": 4, "grp": "b", "v": 20},
            {"id": 5, "grp": "c", "v": None},
            {"id": 6, "grp": "cancel", "v": 9_223_372_036_854_775_800},
            {"id": 7, "grp": "cancel", "v": 100},
            {"id": 8, "grp": "cancel", "v": -200},
        ],
    )
    dim = oracle.load_heap_and_lamina(
        table_name="sum_ov_dim",
        columns_sql="grp text",
        rows=[
            {"grp": "a"},
            {"grp": "b"},
            {"grp": "c"},
            {"grp": "cancel"},
        ],
    )
    # Multi-granule (>8192 rows) table whose sum overflows i64 only across granules via SumAcc::merge
    mg_rows = [{"id": i, "grp": "big", "v": 1_100_000_000_000_000} for i in range(9000)]
    mg = oracle.load_heap_and_lamina(
        table_name="sum_ov_mg",
        columns_sql="id bigint, grp text, v bigint",
        rows=mg_rows,
        sort_keys=("id",),
    )

    fl, fh = facts["lamina"], facts["qualified_heap"]
    dl, dh = dim["lamina"], dim["qualified_heap"]
    ml = mg["lamina"]

    overflow_queries = [
        f"SELECT f.grp AS grp, sum(f.v) AS s FROM {fl} f JOIN {dl} d ON f.grp = d.grp WHERE f.grp = 'a' GROUP BY f.grp",
        f"SELECT sum(f.v) AS s FROM {fl} f JOIN {dl} d ON f.grp = d.grp WHERE f.grp = 'a'",
        f"SELECT f.grp AS grp, sum(f.v) FILTER (WHERE f.v > 0) AS s FROM {fl} f WHERE f.grp = 'a' GROUP BY f.grp",
        f"SELECT m.grp AS grp, sum(m.v) AS s FROM {ml} m JOIN {dl} d ON m.grp = d.grp OR d.grp = 'a' GROUP BY m.grp",
    ]
    for q in overflow_queries:
        for dialect in ("clickhouse", "postgres"):
            oracle.assert_sql_error(
                q,
                expected_substrings=("SUM overflowed i64",),
                via_lamina=True,
                dialect=dialect,
                context=f"SumAcc overflow ({dialect}): {q[:70]}",
            )

    # Intermediate overflow that cancels out to fit in i64 succeeds and matches PgOracle
    for dialect in ("clickhouse", "postgres"):
        oracle.assert_lamina_matches_pg(
            lamina_sql=(
                f"SELECT f.grp AS grp, sum(f.v) AS s "
                f"FROM {fl} f JOIN {dl} d ON f.grp = d.grp "
                f"WHERE f.grp IN ('b', 'cancel') "
                f"GROUP BY f.grp ORDER BY f.grp"
            ),
            pg_sql=(
                f"SELECT f.grp AS grp, sum(f.v) AS s "
                f"FROM {fh} f JOIN {dh} d ON f.grp = d.grp "
                f"WHERE f.grp IN ('b', 'cancel') "
                f"GROUP BY f.grp ORDER BY f.grp"
            ),
            dialect=dialect,
            ordered=True,
            int_cols=("s",),
            context=f"JOIN SumAcc i128 cancellation ({dialect})",
        )
