"""Tier 1 & Tier 2 E2E tests for F5: WITH TOTALS & ROLLUP."""
from __future__ import annotations

from . import (
    GRANULE_ROWS,
    PgOracle,
    TestContext,
    feature,
    generate_star_schema_dataset,
    tier,
)


def _load_rollup_sample(oracle: PgOracle) -> tuple[str, str]:
    rows = [
        {"id": 1, "region": "us", "category": "compute", "qty": 2, "amount": 10.0},
        {"id": 2, "region": "us", "category": "compute", "qty": 3, "amount": 20.0},
        {"id": 3, "region": "us", "category": "storage", "qty": 5, "amount": 50.0},
        {"id": 4, "region": "eu", "category": "compute", "qty": 4, "amount": 40.0},
        {"id": 5, "region": "eu", "category": "storage", "qty": 1, "amount": 15.0},
        {"id": 6, "region": "eu", "category": "storage", "qty": 2, "amount": 25.0},
    ]
    loaded = oracle.load_heap_and_lamina(
        table_name="rollup_sales",
        columns_sql="id integer, region text, category text, qty integer, amount double precision",
        rows=rows,
    )
    return loaded["lamina"], loaded["qualified_heap"]


# ---------------------------------------------------------------------------
# Tier 1: Core Happy Paths (>= 5 tests for F5)
# ---------------------------------------------------------------------------


@tier(1)
@feature("F5")
def test_f5_group_by_rollup_pg_oracle_parity(ctx: TestContext) -> None:
    """GROUP BY ROLLUP(region, category) matches PgOracle in postgres and clickhouse dialects."""
    oracle = PgOracle(ctx)
    lam, heap = _load_rollup_sample(oracle)

    sql_tpl = (
        "SELECT region, category, count(*) AS cnt, sum(qty) AS sum_qty, sum(amount) AS sum_amt "
        "FROM {tbl} GROUP BY ROLLUP(region, category)"
    )
    for dialect in ("postgres", "clickhouse"):
        actual = oracle.assert_lamina_matches_pg(
            lamina_sql=sql_tpl.format(tbl=lam),
            pg_sql=sql_tpl.format(tbl=heap),
            dialect=dialect,
            int_cols=("cnt", "sum_qty"),
            float_cols=("sum_amt",),
            context=f"GROUP BY ROLLUP(region, category) ({dialect})",
        )
        # 4 detail groups + 2 region subtotals + 1 grand total = 7 rows
        assert len(actual) == 7


@tier(1)
@feature("F5")
def test_f5_clickhouse_with_rollup_syntax(ctx: TestContext) -> None:
    """ClickHouse GROUP BY a, b WITH ROLLUP matches PostgreSQL GROUP BY ROLLUP(a, b)."""
    oracle = PgOracle(ctx)
    lam, heap = _load_rollup_sample(oracle)

    actual = oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT region, category, count() AS cnt, sum(qty) AS sum_qty, sum(amount) AS sum_amt "
            f"FROM {lam} GROUP BY region, category WITH ROLLUP"
        ),
        pg_sql=(
            f"SELECT region, category, count(*) AS cnt, sum(qty) AS sum_qty, sum(amount) AS sum_amt "
            f"FROM {heap} GROUP BY ROLLUP(region, category)"
        ),
        dialect="clickhouse",
        int_cols=("cnt", "sum_qty"),
        float_cols=("sum_amt",),
        context="ClickHouse GROUP BY region, category WITH ROLLUP",
    )
    assert len(actual) == 7


@tier(1)
@feature("F5")
def test_f5_clickhouse_single_key_with_totals(ctx: TestContext) -> None:
    """ClickHouse GROUP BY region WITH TOTALS emits detail groups plus grand total row."""
    oracle = PgOracle(ctx)
    lam, heap = _load_rollup_sample(oracle)

    actual = oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT region, count() AS cnt, sum(qty) AS sum_qty, sum(amount) AS sum_amt "
            f"FROM {lam} GROUP BY region WITH TOTALS"
        ),
        pg_sql=(
            f"SELECT region, count(*) AS cnt, sum(qty) AS sum_qty, sum(amount) AS sum_amt "
            f"FROM {heap} GROUP BY GROUPING SETS ((region), ())"
        ),
        dialect="clickhouse",
        int_cols=("cnt", "sum_qty"),
        float_cols=("sum_amt",),
        context="ClickHouse single-key WITH TOTALS",
    )
    # 2 regions ('us', 'eu') + 1 totals row (region=None) = 3 rows
    assert len(actual) == 3
    totals_rows = [r for r in actual if r["region"] is None]
    assert len(totals_rows) == 1
    assert totals_rows[0]["cnt"] == 6
    assert totals_rows[0]["sum_qty"] == 17


@tier(1)
@feature("F5")
def test_f5_clickhouse_multi_key_with_totals(ctx: TestContext) -> None:
    """ClickHouse GROUP BY a, b WITH TOTALS emits detail groups + single grand-total row (no intermediate subtotals)."""
    oracle = PgOracle(ctx)
    lam, heap = _load_rollup_sample(oracle)

    actual = oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT region, category, count() AS cnt, sum(qty) AS sum_qty, sum(amount) AS sum_amt "
            f"FROM {lam} GROUP BY region, category WITH TOTALS"
        ),
        pg_sql=(
            f"SELECT region, category, count(*) AS cnt, sum(qty) AS sum_qty, sum(amount) AS sum_amt "
            f"FROM {heap} GROUP BY GROUPING SETS ((region, category), ())"
        ),
        dialect="clickhouse",
        int_cols=("cnt", "sum_qty"),
        float_cols=("sum_amt",),
        context="ClickHouse multi-key WITH TOTALS",
    )
    # 4 detail groups + 1 grand total = 5 rows (no intermediate (region, NULL) rows)
    assert len(actual) == 5
    totals_rows = [r for r in actual if r["region"] is None and r["category"] is None]
    assert len(totals_rows) == 1
    assert totals_rows[0]["cnt"] == 6
    assert totals_rows[0]["sum_qty"] == 17
    assert all((r["region"] is None) == (r["category"] is None) for r in actual)


@tier(1)
@feature("F5")
def test_f5_rollup_multi_aggregates_having_and_order_by(ctx: TestContext) -> None:
    """ROLLUP with SUM/COUNT/MIN/MAX/AVG, HAVING, and ORDER BY matches PgOracle."""
    oracle = PgOracle(ctx)
    lam, heap = _load_rollup_sample(oracle)

    sql_tpl = (
        "SELECT region, category, "
        "count(*) AS cnt, sum(qty) AS sum_qty, "
        "min(amount) AS min_amt, max(amount) AS max_amt, avg(amount) AS avg_amt "
        "FROM {tbl} "
        "GROUP BY ROLLUP(region, category) "
        "HAVING count(*) >= 2 "
        "ORDER BY region ASC NULLS LAST, category ASC NULLS LAST"
    )
    for dialect in ("postgres", "clickhouse"):
        oracle.assert_lamina_matches_pg(
            lamina_sql=sql_tpl.format(tbl=lam),
            pg_sql=sql_tpl.format(tbl=heap),
            dialect=dialect,
            ordered=True,
            int_cols=("cnt", "sum_qty"),
            float_cols=("min_amt", "max_amt", "avg_amt"),
            context=f"ROLLUP multi-aggregates + HAVING + ORDER BY ({dialect})",
        )


# ---------------------------------------------------------------------------
# Tier 2: Edge Cases & Negative/Error Paths (>= 5 tests for F5)
# ---------------------------------------------------------------------------


@tier(2)
@feature("F5")
def test_f5_rollup_and_totals_with_null_grouping_keys(ctx: TestContext) -> None:
    """ROLLUP and WITH TOTALS preserve real NULL data groups separately from super-aggregate NULL rows."""
    oracle = PgOracle(ctx)
    rows = [
        {"id": 1, "region": "us", "category": "a", "qty": 10},
        {"id": 2, "region": None, "category": "a", "qty": 20},
        {"id": 3, "region": None, "category": None, "qty": 30},
        {"id": 4, "region": "eu", "category": None, "qty": 40},
    ]
    loaded = oracle.load_heap_and_lamina(
        table_name="rollup_null_keys",
        columns_sql="id integer, region text, category text, qty integer",
        rows=rows,
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    # 1-key ROLLUP: real region=NULL group (qty=50) AND grand total (qty=100) both have region=None
    res_1 = oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT region, count(*) AS cnt, sum(qty) AS sum_qty "
            f"FROM {lam} GROUP BY ROLLUP(region)"
        ),
        pg_sql=(
            f"SELECT region, count(*) AS cnt, sum(qty) AS sum_qty "
            f"FROM {heap} GROUP BY ROLLUP(region)"
        ),
        dialect="postgres",
        int_cols=("cnt", "sum_qty"),
        context="ROLLUP(region) with real NULL group",
    )
    null_region_rows = [r for r in res_1 if r["region"] is None]
    assert len(null_region_rows) == 2

    # 2-key ROLLUP with NULLs in both columns
    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT region, category, count(*) AS cnt, sum(qty) AS sum_qty "
            f"FROM {lam} GROUP BY ROLLUP(region, category)"
        ),
        pg_sql=(
            f"SELECT region, category, count(*) AS cnt, sum(qty) AS sum_qty "
            f"FROM {heap} GROUP BY ROLLUP(region, category)"
        ),
        dialect="postgres",
        int_cols=("cnt", "sum_qty"),
        context="ROLLUP(region, category) with NULL data keys",
    )

    # WITH TOTALS with real NULL group
    res_tot = oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT region, count() AS cnt, sum(qty) AS sum_qty "
            f"FROM {lam} GROUP BY region WITH TOTALS"
        ),
        pg_sql=(
            f"SELECT region, count(*) AS cnt, sum(qty) AS sum_qty "
            f"FROM {heap} GROUP BY GROUPING SETS ((region), ())"
        ),
        dialect="clickhouse",
        int_cols=("cnt", "sum_qty"),
        context="WITH TOTALS with real NULL group",
    )
    assert len([r for r in res_tot if r["region"] is None]) == 2


@tier(2)
@feature("F5")
def test_f5_empty_table_rollup_and_with_totals(ctx: TestContext) -> None:
    """Empty 0-row table ROLLUP emits 1 grand-total row matching PgOracle; WITH TOTALS executes cleanly."""
    oracle = PgOracle(ctx)
    loaded = oracle.load_heap_and_lamina(
        table_name="rollup_empty_tbl",
        columns_sql="id integer, region text, category text, qty integer",
        rows=[],
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    res_rollup = oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT region, category, count(*) AS cnt, sum(qty) AS sum_qty "
            f"FROM {lam} GROUP BY ROLLUP(region, category)"
        ),
        pg_sql=(
            f"SELECT region, category, count(*) AS cnt, sum(qty) AS sum_qty "
            f"FROM {heap} GROUP BY ROLLUP(region, category)"
        ),
        dialect="postgres",
        int_cols=("cnt", "sum_qty"),
        context="empty table GROUP BY ROLLUP",
    )
    assert res_rollup == [{"region": None, "category": None, "cnt": 0, "sum_qty": None}]

    # WITH TOTALS on empty table must execute cleanly without crashing (0 rows or 1 grand-total row)
    res_totals = ctx.query_lamina(
        f"SELECT region, count() AS cnt, sum(qty) AS sum_qty FROM {lam} GROUP BY region WITH TOTALS",
        dialect="clickhouse",
    )
    assert len(res_totals) in (0, 1)
    if len(res_totals) == 1:
        assert res_totals[0]["region"] is None
        assert res_totals[0]["cnt"] == 0


@tier(2)
@feature("F5")
def test_f5_single_group_and_multi_granule_rollup(ctx: TestContext) -> None:
    """Single-group ROLLUP and 20,000-row multi-granule ROLLUP match PgOracle accurately."""
    oracle = PgOracle(ctx)
    single_loaded = oracle.load_heap_and_lamina(
        table_name="rollup_single_grp",
        columns_sql="id integer, region text, category text, qty integer",
        rows=[
            {"id": 1, "region": "only", "category": "one", "qty": 7},
            {"id": 2, "region": "only", "category": "one", "qty": 8},
        ],
    )
    sl, sh = single_loaded["lamina"], single_loaded["qualified_heap"]
    single_res = oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT region, category, count(*) AS cnt, sum(qty) AS sum_qty "
            f"FROM {sl} GROUP BY ROLLUP(region, category)"
        ),
        pg_sql=(
            f"SELECT region, category, count(*) AS cnt, sum(qty) AS sum_qty "
            f"FROM {sh} GROUP BY ROLLUP(region, category)"
        ),
        dialect="postgres",
        int_cols=("cnt", "sum_qty"),
        context="single-group ROLLUP",
    )
    assert len(single_res) == 3

    # Multi-granule (> 8192 rows) star-schema events ROLLUP
    num_events = 20_000
    assert num_events > 2 * GRANULE_ROWS
    ev_ds = generate_star_schema_dataset(num_events=num_events, seed=42)["events"]
    mg_loaded = oracle.load_heap_and_lamina(
        table_name="rollup_mg_events",
        columns_sql=ev_ds["columns_sql"],
        columns=ev_ds["columns"],
        rows=ev_ds["rows"],
        sort_keys=("region", "event_id"),
    )
    ml, mh = mg_loaded["lamina"], mg_loaded["qualified_heap"]
    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT region, is_paid, count(*) AS cnt, "
            f"sum(qty) AS sum_qty, sum(amount) AS sum_amt "
            f"FROM {ml} GROUP BY ROLLUP(region, is_paid)"
        ),
        pg_sql=(
            f"SELECT region, is_paid, count(*) AS cnt, "
            f"sum(qty) AS sum_qty, sum(amount) AS sum_amt "
            f"FROM {mh} GROUP BY ROLLUP(region, is_paid)"
        ),
        dialect="postgres",
        int_cols=("cnt", "sum_qty"),
        float_cols=("sum_amt",),
        context="multi-granule 20k-row ROLLUP",
    )


@tier(2)
@feature("F5")
def test_f5_three_key_partial_and_constant_rollup(ctx: TestContext) -> None:
    """3-key ROLLUP(a, b, c), partial rollup a, ROLLUP(b, c), and constant-key ROLLUP match PgOracle."""
    oracle = PgOracle(ctx)
    rows = [
        {"id": 1, "k1": "A", "k2": "X", "k3": 1, "val": 10},
        {"id": 2, "k1": "A", "k2": "X", "k3": 2, "val": 20},
        {"id": 3, "k1": "A", "k2": "Y", "k3": 1, "val": 30},
        {"id": 4, "k1": "B", "k2": "X", "k3": 1, "val": 40},
        {"id": 5, "k1": "B", "k2": "Y", "k3": 2, "val": 50},
    ]
    loaded = oracle.load_heap_and_lamina(
        table_name="rollup_3k_tbl",
        columns_sql="id integer, k1 text, k2 text, k3 integer, val integer",
        rows=rows,
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    # 3-key ROLLUP(k1, k2, k3)
    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT k1, k2, k3, count(*) AS cnt, sum(val) AS sum_val "
            f"FROM {lam} GROUP BY ROLLUP(k1, k2, k3)"
        ),
        pg_sql=(
            f"SELECT k1, k2, k3, count(*) AS cnt, sum(val) AS sum_val "
            f"FROM {heap} GROUP BY ROLLUP(k1, k2, k3)"
        ),
        dialect="postgres",
        int_cols=("k3", "cnt", "sum_val"),
        context="3-key ROLLUP(k1, k2, k3)",
    )

    # Partial ROLLUP: k1, ROLLUP(k2, k3) (no grand total across k1)
    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT k1, k2, k3, count(*) AS cnt, sum(val) AS sum_val "
            f"FROM {lam} GROUP BY k1, ROLLUP(k2, k3)"
        ),
        pg_sql=(
            f"SELECT k1, k2, k3, count(*) AS cnt, sum(val) AS sum_val "
            f"FROM {heap} GROUP BY k1, ROLLUP(k2, k3)"
        ),
        dialect="postgres",
        int_cols=("k3", "cnt", "sum_val"),
        context="partial GROUP BY k1, ROLLUP(k2, k3)",
    )

    # Constant key inside ROLLUP + empty grouping set ()
    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT k1, 1 + 1 AS const_k, count(*) AS cnt, sum(val) AS sum_val "
            f"FROM {lam} GROUP BY ROLLUP(k1, 1 + 1)"
        ),
        pg_sql=(
            f"SELECT k1, 1 + 1 AS const_k, count(*) AS cnt, sum(val) AS sum_val "
            f"FROM {heap} GROUP BY ROLLUP(k1, 1 + 1)"
        ),
        dialect="postgres",
        int_cols=("const_k", "cnt", "sum_val"),
        context="constant-key ROLLUP(k1, 1 + 1)",
    )
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT count(*) AS cnt, sum(val) AS sum_val FROM {lam} GROUP BY ()",
        pg_sql=f"SELECT count(*) AS cnt, sum(val) AS sum_val FROM {heap} GROUP BY ()",
        dialect="postgres",
        int_cols=("cnt", "sum_val"),
        context="empty grouping set GROUP BY ()",
    )


@tier(2)
@feature("F5")
def test_f5_invalid_with_totals_and_postgres_dialect_rejection(ctx: TestContext) -> None:
    """WITH TOTALS without GROUP BY and WITH TOTALS / WITH ROLLUP in postgres dialect fail cleanly."""
    oracle = PgOracle(ctx)
    lam, _ = _load_rollup_sample(oracle)

    # WITH TOTALS without GROUP BY
    oracle.assert_sql_error(
        f"SELECT count(*) AS cnt FROM {lam} WITH TOTALS",
        via_lamina=True,
        dialect="clickhouse",
        context="WITH TOTALS without GROUP BY",
    )

    # ClickHouse-only modifiers rejected in postgres dialect
    oracle.assert_sql_error(
        f"SELECT region, count(*) AS cnt FROM {lam} GROUP BY region WITH TOTALS",
        via_lamina=True,
        dialect="postgres",
        context="WITH TOTALS rejected in postgres dialect",
    )
    oracle.assert_sql_error(
        f"SELECT region, category, count(*) AS cnt FROM {lam} GROUP BY region, category WITH ROLLUP",
        via_lamina=True,
        dialect="postgres",
        context="WITH ROLLUP rejected in postgres dialect",
    )

    # Missing column inside ROLLUP
    oracle.assert_sql_error(
        f"SELECT region, count(*) AS cnt FROM {lam} GROUP BY ROLLUP(region, no_such_col)",
        via_lamina=True,
        dialect="postgres",
        context="unknown column in ROLLUP",
    )

    # Healthy query afterwards
    assert ctx.query_lamina(
        f"SELECT count(*) AS cnt FROM {lam}",
        dialect="postgres",
    ) == [{"cnt": 6}]


@tier(2)
@feature("F5")
def test_f5_rollup_and_totals_sum_i64_overflow_and_cancellation(ctx: TestContext) -> None:
    """ROLLUP / WITH ROLLUP / WITH TOTALS reject i64 SUM overflow while allowing i128 cancellation."""
    oracle = PgOracle(ctx)
    ov_tbl = oracle.load_heap_and_lamina(
        table_name="rollup_sum_ov",
        columns_sql="id bigint, grp text, v bigint",
        rows=[
            {"id": 1, "grp": "a", "v": 9_223_372_036_854_775_800},
            {"id": 2, "grp": "b", "v": 100},
        ],
    )
    ol = ov_tbl["lamina"]
    for sql, dialect in (
        (f"SELECT grp, sum(v) AS s FROM {ol} GROUP BY ROLLUP(grp)", "postgres"),
        (f"SELECT grp, sum(v) AS s FROM {ol} GROUP BY ROLLUP(grp)", "clickhouse"),
        (f"SELECT grp, sum(v) AS s FROM {ol} GROUP BY grp WITH ROLLUP", "clickhouse"),
        (f"SELECT grp, sum(v) AS s FROM {ol} GROUP BY grp WITH TOTALS", "clickhouse"),
    ):
        oracle.assert_sql_error(
            sql,
            expected_substrings=("SUM overflowed i64",),
            via_lamina=True,
            dialect=dialect,
            context=f"ROLLUP/TOTALS overflow ({dialect})",
        )

    # Individual groups fit in i64, intermediate merge a+b overflows i64, grand total cancels with c
    cancel_tbl = oracle.load_heap_and_lamina(
        table_name="rollup_sum_cancel",
        columns_sql="id bigint, grp text, v bigint",
        rows=[
            {"id": 1, "grp": "a", "v": 9_223_372_036_854_775_800},
            {"id": 2, "grp": "b", "v": 100},
            {"id": 3, "grp": "c", "v": -200},
        ],
    )
    cl, ch = cancel_tbl["lamina"], cancel_tbl["qualified_heap"]
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT grp, sum(v) AS s FROM {cl} GROUP BY ROLLUP(grp) ORDER BY grp NULLS LAST",
        pg_sql=f"SELECT grp, sum(v) AS s FROM {ch} GROUP BY ROLLUP(grp) ORDER BY grp NULLS LAST",
        dialect="postgres",
        ordered=True,
        int_cols=("s",),
        context="ROLLUP intermediate i128 cancellation",
    )
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT grp, sum(v) AS s FROM {cl} GROUP BY grp WITH TOTALS ORDER BY grp NULLS LAST",
        pg_sql=f"SELECT grp, sum(v) AS s FROM {ch} GROUP BY GROUPING SETS ((grp), ()) ORDER BY grp NULLS LAST",
        dialect="clickhouse",
        ordered=True,
        int_cols=("s",),
        context="WITH TOTALS intermediate i128 cancellation",
    )
