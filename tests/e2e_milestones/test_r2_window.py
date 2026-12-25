"""Tier 1 & Tier 2 E2E tests for F4: Window functions (OVER & named WINDOW)."""
from __future__ import annotations

from . import PgOracle, TestContext, feature, tier


# ---------------------------------------------------------------------------
# Tier 1: Core Happy Paths (>= 5 tests for F4)
# ---------------------------------------------------------------------------


@tier(1)
@feature("F4")
def test_f4_ranking_functions_partition_order(ctx: TestContext) -> None:
    """row_number(), rank(), and dense_rank() with PARTITION BY + ORDER BY match PgOracle."""
    oracle = PgOracle(ctx)
    rows = [
        {"emp_id": 1, "dept": "eng", "salary": 150},
        {"emp_id": 2, "dept": "eng", "salary": 120},
        {"emp_id": 3, "dept": "eng", "salary": 150},
        {"emp_id": 4, "dept": "eng", "salary": 100},
        {"emp_id": 5, "dept": "sales", "salary": 110},
        {"emp_id": 6, "dept": "sales", "salary": 110},
        {"emp_id": 7, "dept": "sales", "salary": 90},
        {"emp_id": 8, "dept": "ops", "salary": 130},
    ]
    loaded = oracle.load_heap_and_lamina(
        table_name="win_rank_tbl",
        columns_sql="emp_id integer, dept text, salary integer",
        rows=rows,
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    sql_tpl = (
        "SELECT emp_id, dept, salary, "
        "row_number() OVER (PARTITION BY dept ORDER BY salary DESC, emp_id ASC) AS rn, "
        "rank() OVER (PARTITION BY dept ORDER BY salary DESC) AS rnk, "
        "dense_rank() OVER (PARTITION BY dept ORDER BY salary DESC) AS drnk "
        "FROM {tbl} ORDER BY emp_id ASC"
    )
    for dialect in ("postgres", "clickhouse"):
        oracle.assert_lamina_matches_pg(
            lamina_sql=sql_tpl.format(tbl=lam),
            pg_sql=sql_tpl.format(tbl=heap),
            dialect=dialect,
            ordered=True,
            int_cols=("emp_id", "salary", "rn", "rnk", "drnk"),
            context=f"ranking window functions ({dialect})",
        )


@tier(1)
@feature("F4")
def test_f4_lag_and_lead_with_offsets_and_defaults(ctx: TestContext) -> None:
    """lag() and lead() with 1/2/3 arguments (offsets and default values) match PgOracle."""
    oracle = PgOracle(ctx)
    rows = [
        {"id": 1, "grp": "a", "seq": 10, "val": 100},
        {"id": 2, "grp": "a", "seq": 20, "val": 200},
        {"id": 3, "grp": "a", "seq": 30, "val": None},
        {"id": 4, "grp": "a", "seq": 40, "val": 400},
        {"id": 5, "grp": "b", "seq": 1, "val": 50},
        {"id": 6, "grp": "b", "seq": 2, "val": 60},
    ]
    loaded = oracle.load_heap_and_lamina(
        table_name="win_lag_lead_tbl",
        columns_sql="id integer, grp text, seq integer, val integer",
        rows=rows,
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    sql_tpl = (
        "SELECT id, grp, seq, val, "
        "lag(val) OVER (PARTITION BY grp ORDER BY seq ASC) AS lag1, "
        "lag(val, 2, -1) OVER (PARTITION BY grp ORDER BY seq ASC) AS lag2_def, "
        "lead(val) OVER (PARTITION BY grp ORDER BY seq ASC) AS lead1, "
        "lead(val, 2, 999) OVER (PARTITION BY grp ORDER BY seq ASC) AS lead2_def "
        "FROM {tbl} ORDER BY id ASC"
    )
    oracle.assert_lamina_matches_pg(
        lamina_sql=sql_tpl.format(tbl=lam),
        pg_sql=sql_tpl.format(tbl=heap),
        dialect="postgres",
        ordered=True,
        int_cols=("id", "seq", "val", "lag1", "lag2_def", "lead1", "lead2_def"),
        context="lag/lead offsets and defaults",
    )


@tier(1)
@feature("F4")
def test_f4_first_value_and_last_value_with_frames(ctx: TestContext) -> None:
    """first_value() and last_value() with explicit ROWS frame specs match PgOracle."""
    oracle = PgOracle(ctx)
    rows = [
        {"id": 1, "grp": "x", "seq": 1, "tag": "alpha", "score": 10},
        {"id": 2, "grp": "x", "seq": 2, "tag": "beta", "score": 25},
        {"id": 3, "grp": "x", "seq": 3, "tag": "gamma", "score": 15},
        {"id": 4, "grp": "y", "seq": 1, "tag": "delta", "score": 40},
        {"id": 5, "grp": "y", "seq": 2, "tag": "epsilon", "score": 30},
    ]
    loaded = oracle.load_heap_and_lamina(
        table_name="win_fl_tbl",
        columns_sql="id integer, grp text, seq integer, tag text, score integer",
        rows=rows,
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    sql_tpl = (
        "SELECT id, grp, seq, "
        "first_value(tag) OVER (PARTITION BY grp ORDER BY seq ASC "
        "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS first_tag, "
        "last_value(tag) OVER (PARTITION BY grp ORDER BY seq ASC "
        "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS last_tag, "
        "last_value(score) OVER (PARTITION BY grp ORDER BY seq ASC "
        "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cur_last_score "
        "FROM {tbl} ORDER BY id ASC"
    )
    oracle.assert_lamina_matches_pg(
        lamina_sql=sql_tpl.format(tbl=lam),
        pg_sql=sql_tpl.format(tbl=heap),
        dialect="postgres",
        ordered=True,
        int_cols=("id", "seq", "cur_last_score"),
        context="first_value/last_value with frame specs",
    )


@tier(1)
@feature("F4")
def test_f4_windowed_aggregates_rows_between(ctx: TestContext) -> None:
    """Windowed sum, count, avg, min, max over ROWS BETWEEN frames match PgOracle."""
    oracle = PgOracle(ctx)
    rows = [
        {"id": 1, "grp": "a", "seq": 1, "amount": 10.0},
        {"id": 2, "grp": "a", "seq": 2, "amount": 20.0},
        {"id": 3, "grp": "a", "seq": 3, "amount": None},
        {"id": 4, "grp": "a", "seq": 4, "amount": 40.0},
        {"id": 5, "grp": "b", "seq": 1, "amount": 5.0},
        {"id": 6, "grp": "b", "seq": 2, "amount": 15.0},
    ]
    loaded = oracle.load_heap_and_lamina(
        table_name="win_agg_tbl",
        columns_sql="id integer, grp text, seq integer, amount double precision",
        rows=rows,
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    sql_tpl = (
        "SELECT id, grp, seq, "
        "sum(amount) OVER (PARTITION BY grp ORDER BY seq ASC ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS win_sum, "
        "count(*) OVER (PARTITION BY grp ORDER BY seq ASC ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS win_cnt_all, "
        "count(amount) OVER (PARTITION BY grp ORDER BY seq ASC ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS win_cnt_amt, "
        "avg(amount) OVER (PARTITION BY grp ORDER BY seq ASC ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS win_avg, "
        "min(amount) OVER (PARTITION BY grp ORDER BY seq ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS run_min, "
        "max(amount) OVER (ORDER BY id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS global_max "
        "FROM {tbl} ORDER BY id ASC"
    )
    oracle.assert_lamina_matches_pg(
        lamina_sql=sql_tpl.format(tbl=lam),
        pg_sql=sql_tpl.format(tbl=heap),
        dialect="postgres",
        ordered=True,
        int_cols=("id", "seq", "win_cnt_all", "win_cnt_amt"),
        float_cols=("win_sum", "win_avg", "run_min", "global_max"),
        context="windowed sum/count/avg/min/max ROWS BETWEEN",
    )


@tier(1)
@feature("F4")
def test_f4_named_window_reused_across_functions(ctx: TestContext) -> None:
    """Named WINDOW w AS (...) clauses reused across multiple window functions match PgOracle."""
    oracle = PgOracle(ctx)
    rows = [
        {"id": 1, "grp": "p1", "seq": 1, "val": 10},
        {"id": 2, "grp": "p1", "seq": 2, "val": 25},
        {"id": 3, "grp": "p1", "seq": 3, "val": 15},
        {"id": 4, "grp": "p2", "seq": 1, "val": 50},
        {"id": 5, "grp": "p2", "seq": 2, "val": 75},
    ]
    loaded = oracle.load_heap_and_lamina(
        table_name="win_named_tbl",
        columns_sql="id integer, grp text, seq integer, val integer",
        rows=rows,
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    sql_tpl = (
        "SELECT id, grp, seq, val, "
        "row_number() OVER w AS rn, "
        "sum(val) OVER w AS run_sum, "
        "lag(val, 1, 0) OVER w AS prev_val, "
        "first_value(val) OVER w AS first_v, "
        "count(*) OVER w_all AS part_cnt "
        "FROM {tbl} "
        "WINDOW w AS (PARTITION BY grp ORDER BY seq ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
        "w_all AS (PARTITION BY grp) "
        "ORDER BY id ASC"
    )
    oracle.assert_lamina_matches_pg(
        lamina_sql=sql_tpl.format(tbl=lam),
        pg_sql=sql_tpl.format(tbl=heap),
        dialect="postgres",
        ordered=True,
        int_cols=("id", "seq", "val", "rn", "run_sum", "prev_val", "first_v", "part_cnt"),
        context="named WINDOW w reused across functions",
    )


# ---------------------------------------------------------------------------
# Tier 2: Edge Cases & Negative/Error Paths (>= 5 tests for F4)
# ---------------------------------------------------------------------------


@tier(2)
@feature("F4")
def test_f4_ties_and_null_ordering_in_window(ctx: TestContext) -> None:
    """Tied ORDER BY values and NULLs distinguish row_number, rank, and dense_rank accurately."""
    oracle = PgOracle(ctx)
    rows = [
        {"id": 1, "grp": "g", "score": 100},
        {"id": 2, "grp": "g", "score": 100},
        {"id": 3, "grp": "g", "score": 80},
        {"id": 4, "grp": "g", "score": None},
        {"id": 5, "grp": "g", "score": None},
        {"id": 6, "grp": "g", "score": 90},
    ]
    loaded = oracle.load_heap_and_lamina(
        table_name="win_ties_tbl",
        columns_sql="id integer, grp text, score integer",
        rows=rows,
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    sql_tpl = (
        "SELECT id, score, "
        "row_number() OVER (PARTITION BY grp ORDER BY score DESC NULLS LAST, id ASC) AS rn, "
        "rank() OVER (PARTITION BY grp ORDER BY score DESC NULLS LAST) AS rnk_nulls_last, "
        "dense_rank() OVER (PARTITION BY grp ORDER BY score DESC NULLS LAST) AS drnk_nulls_last, "
        "rank() OVER (PARTITION BY grp ORDER BY score ASC NULLS FIRST) AS rnk_nulls_first "
        "FROM {tbl} ORDER BY id ASC"
    )
    oracle.assert_lamina_matches_pg(
        lamina_sql=sql_tpl.format(tbl=lam),
        pg_sql=sql_tpl.format(tbl=heap),
        dialect="postgres",
        ordered=True,
        int_cols=("id", "score", "rn", "rnk_nulls_last", "drnk_nulls_last", "rnk_nulls_first"),
        context="window ties and NULLS FIRST/LAST ordering",
    )


@tier(2)
@feature("F4")
def test_f4_single_row_and_empty_table_partitions(ctx: TestContext) -> None:
    """Empty tables return 0 rows and single-row partitions evaluate boundary window defaults."""
    oracle = PgOracle(ctx)
    empty_loaded = oracle.load_heap_and_lamina(
        table_name="win_empty_tbl",
        columns_sql="id integer, grp text, val integer",
        rows=[],
    )
    el, eh = empty_loaded["lamina"], empty_loaded["qualified_heap"]

    empty_res = oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT id, row_number() OVER (PARTITION BY grp ORDER BY id) AS rn, "
            f"sum(val) OVER (PARTITION BY grp) AS s FROM {el}"
        ),
        pg_sql=(
            f"SELECT id, row_number() OVER (PARTITION BY grp ORDER BY id) AS rn, "
            f"sum(val) OVER (PARTITION BY grp) AS s FROM {eh}"
        ),
        dialect="postgres",
        int_cols=("id", "rn", "s"),
        context="empty table window",
    )
    assert empty_res == []

    single_loaded = oracle.load_heap_and_lamina(
        table_name="win_single_tbl",
        columns_sql="id integer, grp text, val integer",
        rows=[
            {"id": 1, "grp": "solo_a", "val": 42},
            {"id": 2, "grp": "solo_b", "val": 77},
        ],
    )
    sl, sh = single_loaded["lamina"], single_loaded["qualified_heap"]
    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT id, grp, "
            f"row_number() OVER (PARTITION BY grp ORDER BY id) AS rn, "
            f"rank() OVER (PARTITION BY grp ORDER BY id) AS rnk, "
            f"dense_rank() OVER (PARTITION BY grp ORDER BY id) AS drnk, "
            f"lag(val, 1, -1) OVER (PARTITION BY grp ORDER BY id) AS prev_v, "
            f"lead(val, 1, -1) OVER (PARTITION BY grp ORDER BY id) AS next_v, "
            f"first_value(val) OVER (PARTITION BY grp ORDER BY id) AS fv, "
            f"last_value(val) OVER (PARTITION BY grp ORDER BY id) AS lv, "
            f"sum(val) OVER (PARTITION BY grp) AS s "
            f"FROM {sl} ORDER BY id ASC"
        ),
        pg_sql=(
            f"SELECT id, grp, "
            f"row_number() OVER (PARTITION BY grp ORDER BY id) AS rn, "
            f"rank() OVER (PARTITION BY grp ORDER BY id) AS rnk, "
            f"dense_rank() OVER (PARTITION BY grp ORDER BY id) AS drnk, "
            f"lag(val, 1, -1) OVER (PARTITION BY grp ORDER BY id) AS prev_v, "
            f"lead(val, 1, -1) OVER (PARTITION BY grp ORDER BY id) AS next_v, "
            f"first_value(val) OVER (PARTITION BY grp ORDER BY id) AS fv, "
            f"last_value(val) OVER (PARTITION BY grp ORDER BY id) AS lv, "
            f"sum(val) OVER (PARTITION BY grp) AS s "
            f"FROM {sh} ORDER BY id ASC"
        ),
        dialect="postgres",
        ordered=True,
        int_cols=("id", "rn", "rnk", "drnk", "prev_v", "next_v", "fv", "lv", "s"),
        context="single-row partitions",
    )


@tier(2)
@feature("F4")
def test_f4_null_partition_keys_grouped_together(ctx: TestContext) -> None:
    """All rows with NULL PARTITION BY keys belong to a single SQL partition."""
    oracle = PgOracle(ctx)
    rows = [
        {"id": 1, "grp": None, "seq": 10, "val": 5},
        {"id": 2, "grp": "a", "seq": 1, "val": 100},
        {"id": 3, "grp": None, "seq": 20, "val": 15},
        {"id": 4, "grp": None, "seq": 30, "val": 25},
        {"id": 5, "grp": "a", "seq": 2, "val": 200},
    ]
    loaded = oracle.load_heap_and_lamina(
        table_name="win_null_part_tbl",
        columns_sql="id integer, grp text, seq integer, val integer",
        rows=rows,
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    sql_tpl = (
        "SELECT id, grp, seq, "
        "row_number() OVER (PARTITION BY grp ORDER BY seq ASC) AS rn, "
        "count(*) OVER (PARTITION BY grp) AS part_cnt, "
        "sum(val) OVER (PARTITION BY grp ORDER BY seq ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS run_sum, "
        "lag(val, 1, -1) OVER (PARTITION BY grp ORDER BY seq ASC) AS prev_val "
        "FROM {tbl} ORDER BY id ASC"
    )
    oracle.assert_lamina_matches_pg(
        lamina_sql=sql_tpl.format(tbl=lam),
        pg_sql=sql_tpl.format(tbl=heap),
        dialect="postgres",
        ordered=True,
        int_cols=("id", "seq", "rn", "part_cnt", "run_sum", "prev_val"),
        context="NULL partition keys grouped together",
    )


@tier(2)
@feature("F4")
def test_f4_running_and_sliding_rows_and_range_frames(ctx: TestContext) -> None:
    """Sliding ROWS frames vs peer-aware RANGE frames (with ties) match PgOracle."""
    oracle = PgOracle(ctx)
    rows = [
        {"id": 1, "grp": "k", "ord_k": 10, "val": 1},
        {"id": 2, "grp": "k", "ord_k": 20, "val": 2},
        {"id": 3, "grp": "k", "ord_k": 20, "val": 4},
        {"id": 4, "grp": "k", "ord_k": 30, "val": 8},
        {"id": 5, "grp": "k", "ord_k": 40, "val": 16},
    ]
    loaded = oracle.load_heap_and_lamina(
        table_name="win_frames_tbl",
        columns_sql="id integer, grp text, ord_k integer, val integer",
        rows=rows,
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    sql_tpl = (
        "SELECT id, ord_k, val, "
        "sum(val) OVER (PARTITION BY grp ORDER BY ord_k ASC, id ASC "
        "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS slide_sum, "
        "sum(val) OVER (PARTITION BY grp ORDER BY ord_k ASC, id ASC "
        "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS tail_sum, "
        "sum(val) OVER (PARTITION BY grp ORDER BY ord_k ASC "
        "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS range_peer_sum "
        "FROM {tbl} ORDER BY id ASC"
    )
    oracle.assert_lamina_matches_pg(
        lamina_sql=sql_tpl.format(tbl=lam),
        pg_sql=sql_tpl.format(tbl=heap),
        dialect="postgres",
        ordered=True,
        int_cols=("id", "ord_k", "val", "slide_sum", "tail_sum", "range_peer_sum"),
        context="ROWS sliding/tail vs RANGE peer-inclusive frames",
    )


@tier(2)
@feature("F4")
def test_f4_window_errors_invalid_frame_arity_missing_over_where_having(ctx: TestContext) -> None:
    """Invalid frames, negative frame offsets, wrong arity, missing OVER, and window in WHERE/HAVING fail cleanly."""
    oracle = PgOracle(ctx)
    lam = oracle.load_heap_and_lamina(
        table_name="win_err_tbl",
        columns_sql="id integer, val integer",
        rows=[{"id": 1, "val": 10}, {"id": 2, "val": 20}],
    )["lamina"]

    bad_queries = (
        f"SELECT id, sum(val) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 1 PRECEDING) AS s FROM {lam}",
        f"SELECT id, sum(val) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED FOLLOWING AND CURRENT ROW) AS s FROM {lam}",
        f"SELECT id, sum(val) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED PRECEDING) AS s FROM {lam}",
        f"SELECT id, sum(val) OVER (ORDER BY id ROWS BETWEEN -1 PRECEDING AND CURRENT ROW) AS s FROM {lam}",
        f"SELECT id, row_number(val) OVER (ORDER BY id) AS rn FROM {lam}",
        f"SELECT row_number() AS rn FROM {lam}",
        f"SELECT lag(val) AS l FROM {lam}",
        f"SELECT id FROM {lam} WHERE row_number() OVER (ORDER BY id) = 1",
        f"SELECT id, count(*) AS c FROM {lam} GROUP BY id HAVING row_number() OVER (ORDER BY id) = 1",
    )
    for bad_sql in bad_queries:
        oracle.assert_sql_error(
            bad_sql,
            via_lamina=True,
            dialect="postgres",
            context=f"invalid window query: {bad_sql[:60]}",
        )

    assert ctx.query_lamina(
        f"SELECT id, row_number() OVER (ORDER BY id) AS rn FROM {lam} ORDER BY id",
        dialect="postgres",
    ) == [{"id": 1, "rn": 1}, {"id": 2, "rn": 2}]


@tier(2)
@feature("F4")
def test_f4_window_sum_bigint_overflow_errors_cleanly(ctx: TestContext) -> None:
    """Window SUM(bigint) exceeding i64 range raises SUM overflowed i64 instead of silently wrapping."""
    oracle = PgOracle(ctx)
    lam = oracle.load_heap_and_lamina(
        table_name="win_sum_ov",
        columns_sql="id integer, grp text, val bigint",
        rows=[
            {"id": 1, "grp": "g1", "val": 5_000_000_000_000_000_000},
            {"id": 2, "grp": "g1", "val": 5_000_000_000_000_000_000},
            {"id": 3, "grp": "g2", "val": 9_223_372_036_854_775_807},
            {"id": 4, "grp": "g2", "val": 1},
            {"id": 5, "grp": "g3", "val": -5_000_000_000_000_000_000},
            {"id": 6, "grp": "g3", "val": -5_000_000_000_000_000_000},
        ],
    )["lamina"]

    for dialect in ("postgres", "clickhouse"):
        for sql in (
            f"SELECT id, sum(val) OVER (PARTITION BY grp ORDER BY id) AS ws FROM {lam} ORDER BY id",
            f"SELECT id, sum(val) OVER (PARTITION BY grp) AS ws FROM {lam} ORDER BY id",
        ):
            oracle.assert_sql_error(
                sql,
                expected_substrings=("SUM overflowed i64",),
                via_lamina=True,
                dialect=dialect,
                context=f"window sum(bigint) overflow ({dialect})",
            )
