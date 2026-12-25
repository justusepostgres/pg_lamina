"""Tier 1 & Tier 2 E2E tests for Feature F7: generic Top-K & Memory Cap."""
from __future__ import annotations

from typing import Any

from . import (
    PgOracle,
    TestContext,
    feature,
    generate_edge_types_dataset,
    generate_star_schema_dataset,
    sql_literal,
    tier,
)


def _generate_wide_payload_rows(num_rows: int = 30000, payload_len: int = 250) -> list[dict[str, Any]]:
    """Generate deterministic rows with ~250-byte text payloads (~7.5 MB total at 30k rows)."""
    pad = "x" * max(10, payload_len - 20)
    rows: list[dict[str, Any]] = []
    for i in range(1, num_rows + 1):
        rows.append(
            {
                "id": i,
                "grp": f"g_{i % 50}",
                "score": float((i * 37) % 10007) + (i % 7) * 0.25,
                "payload": f"row_{i:06d}_{pad}",
            }
        )
    return rows


# ---------------------------------------------------------------------------
# Tier 1 — Core Happy Paths (5 tests)
# ---------------------------------------------------------------------------


@tier(1)
@feature("F7", "F3")
def test_f7_t1_generic_streaming_topk_parity(ctx: TestContext) -> None:
    """Streaming Top-K in generic (JOIN + expr + ORDER BY + LIMIT/OFFSET) matches PgOracle."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=25000, num_users=250, num_products=50, seed=701)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_topk",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")
    us = oracle.load_heap_and_lamina(
        table_name="us_topk",
        columns_sql=ds["dim_users"]["columns_sql"],
        columns=ds["dim_users"]["columns"],
        rows=ds["dim_users"]["rows"],
        sort_keys=("user_id",),
    )
    ctx.track_foreign_table(us["lamina"], schema_name="public")

    lamina_top15 = (
        f"SELECT e.event_id, u.country, (e.amount * 1.1) AS adj "
        f"FROM {ev['lamina']} e INNER JOIN {us['lamina']} u ON e.user_id = u.user_id "
        f"ORDER BY adj DESC NULLS LAST, e.event_id ASC LIMIT 15"
    )
    heap_top15 = (
        f"SELECT e.event_id, u.country, (e.amount * 1.1) AS adj "
        f"FROM {ev['heap']} e INNER JOIN {us['heap']} u ON e.user_id = u.user_id "
        f"ORDER BY adj DESC NULLS LAST, e.event_id ASC LIMIT 15"
    )
    oracle.assert_lamina_matches_pg(
        lamina_top15,
        heap_top15,
        dialect="postgres",
        ordered=True,
        int_cols=("event_id",),
        float_cols=("adj",),
    )

    lamina_offset = (
        f"SELECT e.event_id, u.tier, (e.amount * 1.1) AS adj "
        f"FROM {ev['lamina']} e LEFT JOIN {us['lamina']} u ON e.user_id = u.user_id "
        f"ORDER BY adj DESC NULLS LAST, e.event_id ASC LIMIT 25 OFFSET 10"
    )
    heap_offset = (
        f"SELECT e.event_id, u.tier, (e.amount * 1.1) AS adj "
        f"FROM {ev['heap']} e LEFT JOIN {us['heap']} u ON e.user_id = u.user_id "
        f"ORDER BY adj DESC NULLS LAST, e.event_id ASC LIMIT 25 OFFSET 10"
    )
    oracle.assert_lamina_matches_pg(
        lamina_offset,
        heap_offset,
        dialect="postgres",
        ordered=True,
        int_cols=("event_id",),
        float_cols=("adj",),
    )


@tier(1)
@feature("F7")
def test_f7_t1_early_stop_limit_without_order(ctx: TestContext) -> None:
    """Unordered LIMIT stops early without hitting MAX_RESULT_ROWS=10000 on 25,000 rows."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=25000, num_users=50, num_products=20, seed=702)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_early",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")

    # >16,000 rows match is_paid = true, exceeding MAX_RESULT_ROWS=10_000 without LIMIT
    rows = ctx.query_lamina(
        f"SELECT event_id, (amount * 2.0) AS dbl_amt FROM {ev['lamina']} "
        f"WHERE is_paid = true LIMIT 10",
        dialect="postgres",
    )
    assert len(rows) == 10, f"Expected exactly 10 rows from early LIMIT, got {len(rows)}"

    ids = [int(r["event_id"]) for r in rows]
    assert len(set(ids)) == len(ids), f"Duplicate event_ids returned: {ids!r}"
    id_list = ", ".join(str(i) for i in ids)
    oracle_rows = ctx.query_pg(
        f"SELECT event_id, (amount * 2.0) AS dbl_amt FROM {ev['heap']} "
        f"WHERE is_paid = true AND event_id IN ({id_list})"
    )
    oracle.assert_rows_equal(
        rows,
        oracle_rows,
        ordered=False,
        int_cols=("event_id",),
        float_cols=("dbl_amt",),
    )


@tier(1)
@feature("F7", "F1")
def test_f7_t1_topk_multi_key_nulls_both_dialects(ctx: TestContext) -> None:
    """Multi-key Top-K respects NULLS FIRST/LAST in postgres and LIMIT o, n in clickhouse."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=25000, num_users=50, num_products=20, seed=703)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_nulls_topk",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")

    pg_lamina = (
        f"SELECT event_id, region, (amount + 1.0) AS adj FROM {ev['lamina']} "
        f"ORDER BY region ASC NULLS FIRST, adj DESC NULLS LAST, event_id ASC LIMIT 20"
    )
    pg_heap = (
        f"SELECT event_id, region, (amount + 1.0) AS adj FROM {ev['heap']} "
        f"ORDER BY region ASC NULLS FIRST, adj DESC NULLS LAST, event_id ASC LIMIT 20"
    )
    oracle.assert_lamina_matches_pg(
        pg_lamina,
        pg_heap,
        dialect="postgres",
        ordered=True,
        int_cols=("event_id",),
        float_cols=("adj",),
    )

    ch_lamina = (
        f"SELECT event_id, region, (amount + 1.0) AS adj FROM {ev['lamina']} "
        f"ORDER BY region ASC NULLS FIRST, adj DESC NULLS LAST, event_id ASC LIMIT 10, 15"
    )
    ch_heap = (
        f"SELECT event_id, region, (amount + 1.0) AS adj FROM {ev['heap']} "
        f"ORDER BY region ASC NULLS FIRST, adj DESC NULLS LAST, event_id ASC LIMIT 15 OFFSET 10"
    )
    oracle.assert_lamina_matches_pg(
        ch_lamina,
        ch_heap,
        dialect="clickhouse",
        ordered=True,
        int_cols=("event_id",),
        float_cols=("adj",),
    )


@tier(1)
@feature("F7")
def test_f7_t1_memory_cap_allows_bounded_topk(ctx: TestContext) -> None:
    """Bounded streaming Top-K succeeds under tight lamina.generic_max_memory_mb on wide data."""
    oracle = PgOracle(ctx)
    wide_rows = _generate_wide_payload_rows(num_rows=30000, payload_len=250)
    tbl = oracle.load_heap_and_lamina(
        table_name="wide_topk",
        columns_sql="id bigint, grp text, score double precision, payload text",
        columns=("id", "grp", "score", "payload"),
        rows=wide_rows,
        sort_keys=("id",),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")

    default_val = ctx.exec_sql("SHOW lamina.generic_max_memory_mb;").stdout.strip().splitlines()[-1].strip()
    assert default_val == "256", f"Expected default generic_max_memory_mb=256, got {default_val!r}"

    lamina_sql = (
        f"SELECT id, score, (payload || '_tag') AS tagged "
        f"FROM {tbl['lamina']} ORDER BY score DESC, id ASC LIMIT 15"
    )
    heap_sql = (
        f"SELECT id, score, (payload || '_tag') AS tagged "
        f"FROM {tbl['heap']} ORDER BY score DESC, id ASC LIMIT 15"
    )
    oracle.assert_lamina_matches_pg(
        lamina_sql,
        heap_sql,
        dialect="postgres",
        gucs={"lamina.generic_max_memory_mb": 4, "lamina.query_workers": 1},
        ordered=True,
        int_cols=("id",),
        float_cols=("score",),
    )


@tier(1)
@feature("F7")
def test_f7_t1_memory_cap_guc_session_set_reset(ctx: TestContext) -> None:
    """lamina.generic_max_memory_mb supports Userset SET / RESET within a session."""
    oracle = PgOracle(ctx)
    tbl = oracle.load_heap_and_lamina(
        table_name="guc_sess",
        columns_sql="id bigint, score double precision",
        columns=("id", "score"),
        rows=[{"id": i, "score": float(i % 97)} for i in range(1, 501)],
        sort_keys=("id",),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")

    with ctx.open_session() as sess:
        res0 = sess.execute("SHOW lamina.generic_max_memory_mb;")
        assert res0.stdout.strip().splitlines()[-1].strip() == "256"

        sess.execute("SET lamina.generic_max_memory_mb = 2;")
        res1 = sess.execute("SHOW lamina.generic_max_memory_mb;")
        assert res1.stdout.strip().splitlines()[-1].strip() == "2"

        lname = tbl["lamina"]
        sess.execute("SET lamina.sql_dialect = 'postgres';")
        qres = sess.execute(
            f"SELECT count(*) FROM lamina.query("
            f"{sql_literal(f'SELECT id, score * 2.0 AS dbl FROM {lname} ORDER BY id LIMIT 10')});"
        )
        assert int(qres.stdout.strip().splitlines()[-1].strip()) == 10

        sess.execute("RESET lamina.generic_max_memory_mb;")
        res2 = sess.execute("SHOW lamina.generic_max_memory_mb;")
        assert res2.stdout.strip().splitlines()[-1].strip() == "256"


# ---------------------------------------------------------------------------
# Tier 2 — Edge Cases & Negative/Error Paths (6 tests)
# ---------------------------------------------------------------------------


@tier(2)
@feature("F7")
def test_f7_t2_memory_cap_exceeded_heavy_sort(ctx: TestContext) -> None:
    """Exceeding lamina.generic_max_memory_mb in sort/window rejects cleanly without crashing."""
    oracle = PgOracle(ctx)
    wide_rows = _generate_wide_payload_rows(num_rows=30000, payload_len=250)
    tbl = oracle.load_heap_and_lamina(
        table_name="wide_sort_oom",
        columns_sql="id bigint, grp text, score double precision, payload text",
        columns=("id", "grp", "score", "payload"),
        rows=wide_rows,
        sort_keys=("id",),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")

    # Window sort buffers all 30,000 wide rows (>7.5 MB) even with LIMIT 50
    heavy_window_sql = (
        f"SELECT id, row_number() OVER (ORDER BY payload DESC, id ASC) AS rn "
        f"FROM {tbl['lamina']} LIMIT 50"
    )
    oracle.assert_sql_error(
        heavy_window_sql,
        expected_substrings=("memory", "budget", "exceed", "limit"),
        via_lamina=True,
        dialect="postgres",
        gucs={"lamina.generic_max_memory_mb": 1},
    )

    # Large Top-K heap (9500 * ~250B > 2.3 MB) also exceeds 1 MB budget cleanly
    heavy_topk_sql = (
        f"SELECT id, (payload || '_x') AS p FROM {tbl['lamina']} "
        f"ORDER BY p DESC LIMIT 9500"
    )
    oracle.assert_sql_error(
        heavy_topk_sql,
        expected_substrings=("memory", "budget", "exceed", "limit"),
        via_lamina=True,
        dialect="postgres",
        gucs={"lamina.generic_max_memory_mb": 1},
    )

    ctx.cluster.wait_for_bgworkers(5.0)
    ok_rows = ctx.query_lamina(
        f"SELECT id FROM {tbl['lamina']} ORDER BY id LIMIT 3",
        dialect="postgres",
    )
    assert [int(r["id"]) for r in ok_rows] == [1, 2, 3]


@tier(2)
@feature("F7", "F3")
def test_f7_t2_memory_cap_exceeded_join_and_groupby(ctx: TestContext) -> None:
    """MemoryBudget rejects oversized hash GROUP BY and hash JOIN cleanly under 1 MB cap."""
    oracle = PgOracle(ctx)
    wide_rows = _generate_wide_payload_rows(num_rows=30000, payload_len=250)
    left = oracle.load_heap_and_lamina(
        table_name="wide_left",
        columns_sql="id bigint, grp text, score double precision, payload text",
        columns=("id", "grp", "score", "payload"),
        rows=wide_rows,
        sort_keys=("id",),
    )
    ctx.track_foreign_table(left["lamina"], schema_name="public")
    right = oracle.load_heap_and_lamina(
        table_name="wide_right",
        columns_sql="id bigint, grp text, score double precision, payload text",
        columns=("id", "grp", "score", "payload"),
        rows=wide_rows,
        sort_keys=("id",),
    )
    ctx.track_foreign_table(right["lamina"], schema_name="public")

    # 30,000 high-cardinality groups with HAVING count(*) > 999999 -> 0 output rows, >7.5 MB hash state
    heavy_groupby_sql = (
        f"SELECT id, payload, count(*) AS cnt FROM {left['lamina']} "
        f"GROUP BY id, payload HAVING count(*) > 999999"
    )
    oracle.assert_sql_error(
        heavy_groupby_sql,
        expected_substrings=("memory", "budget", "exceed", "limit"),
        via_lamina=True,
        dialect="postgres",
        gucs={"lamina.generic_max_memory_mb": 1},
    )

    # Hash join build table holds 30,000 * ~250-byte payloads while returning 1 scalar row
    heavy_join_sql = (
        f"SELECT count(*) AS cnt FROM {left['lamina']} l "
        f"INNER JOIN {right['lamina']} r ON l.id = r.id "
        f"WHERE length(l.payload) > 0 AND length(r.payload) > 0"
    )
    oracle.assert_sql_error(
        heavy_join_sql,
        expected_substrings=("memory", "budget", "exceed", "limit"),
        via_lamina=True,
        dialect="postgres",
        gucs={"lamina.generic_max_memory_mb": 1},
    )

    ctx.cluster.wait_for_bgworkers(5.0)
    check_cnt = ctx.query_lamina(
        f"SELECT count(*) AS cnt FROM {left['lamina']}",
        dialect="postgres",
    )
    assert int(check_cnt[0]["cnt"]) == 30000


@tier(2)
@feature("F7")
def test_f7_t2_max_result_rows_cap_without_limit(ctx: TestContext) -> None:
    """Unbounded generic query exceeding MAX_RESULT_ROWS=10000 rejects cleanly."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=20000, num_users=50, num_products=20, seed=706)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_rowcap",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")

    oracle.assert_sql_error(
        f"SELECT event_id, (amount * 1.1) AS adj FROM {ev['lamina']}",
        expected_substrings=("exceed", "10000", "limit"),
        via_lamina=True,
        dialect="postgres",
    )
    ctx.cluster.wait_for_bgworkers(5.0)


@tier(2)
@feature("F7")
def test_f7_t2_topk_edge_limits_and_special_floats(ctx: TestContext) -> None:
    """LIMIT 0, out-of-range OFFSET, LIMIT > rows, and NaN/Inf/-0.0/NULL Top-K match PgOracle."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=25000, num_users=50, num_products=20, seed=707)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_edge_lim",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")

    assert (
        ctx.query_lamina(
            f"SELECT event_id, amount + 1.0 AS adj FROM {ev['lamina']} ORDER BY event_id LIMIT 0",
            dialect="postgres",
        )
        == []
    )
    assert (
        ctx.query_lamina(
            f"SELECT event_id, amount + 1.0 AS adj FROM {ev['lamina']} "
            f"ORDER BY event_id LIMIT 50 OFFSET 30000",
            dialect="postgres",
        )
        == []
    )

    edge = generate_edge_types_dataset()
    et = oracle.load_heap_and_lamina(
        table_name="edge_topk",
        columns_sql=edge["columns_sql"],
        columns=edge["columns"],
        rows=edge["rows"],
        sort_keys=("id",),
    )
    ctx.track_foreign_table(et["lamina"], schema_name="public")
    oracle.assert_lamina_matches_pg(
        f"SELECT id, f64 FROM {et['lamina']} ORDER BY f64 ASC NULLS LAST, id ASC LIMIT 50",
        f"SELECT id, f64 FROM {et['heap']} ORDER BY f64 ASC NULLS LAST, id ASC LIMIT 50",
        dialect="postgres",
        ordered=True,
        int_cols=("id",),
        float_cols=("f64",),
    )
    oracle.assert_lamina_matches_pg(
        f"SELECT id, f64 FROM {et['lamina']} ORDER BY f64 DESC NULLS FIRST, id ASC LIMIT 6",
        f"SELECT id, f64 FROM {et['heap']} ORDER BY f64 DESC NULLS FIRST, id ASC LIMIT 6",
        dialect="postgres",
        ordered=True,
        int_cols=("id",),
        float_cols=("f64",),
    )


@tier(2)
@feature("F7")
def test_f7_t2_invalid_memory_cap_guc_values(ctx: TestContext) -> None:
    """Invalid lamina.generic_max_memory_mb GUC values are rejected by PostgreSQL."""
    oracle = PgOracle(ctx)
    oracle.assert_sql_error("SET lamina.generic_max_memory_mb = -1;")
    oracle.assert_sql_error("SET lamina.generic_max_memory_mb = 'not_an_int';")
    oracle.assert_sql_error("SET lamina.generic_max_memory_mb = 999999999999;")


@tier(2)
@feature("F7")
def test_f7_t2_session_tx_rollback_after_budget_error(ctx: TestContext) -> None:
    """Session and bgworker recover cleanly after memory-budget failure inside a transaction."""
    oracle = PgOracle(ctx)
    wide_rows = _generate_wide_payload_rows(num_rows=30000, payload_len=250)
    tbl = oracle.load_heap_and_lamina(
        table_name="wide_tx_rec",
        columns_sql="id bigint, grp text, score double precision, payload text",
        columns=("id", "grp", "score", "payload"),
        rows=wide_rows,
        sort_keys=("id",),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")

    lname = tbl["lamina"]
    with ctx.open_session() as sess:
        sess.execute("SET lamina.sql_dialect = 'postgres';")
        sess.execute("BEGIN;")
        sess.execute("SET LOCAL lamina.generic_max_memory_mb = 1;")
        fail_res = sess.execute(
            f"SELECT q::text FROM lamina.query("
            f"{sql_literal(f'SELECT id, row_number() OVER (ORDER BY payload) AS rn FROM {lname} LIMIT 10')}"
            f") AS q;",
            check=False,
        )
        assert fail_res.returncode != 0, "Expected memory budget failure inside transaction"
        sess.execute("ROLLBACK;")

        guc_val = sess.execute("SHOW lamina.generic_max_memory_mb;").stdout.strip().splitlines()[-1].strip()
        assert guc_val == "256", f"Expected SET LOCAL to roll back to 256, got {guc_val!r}"

        ok_res = sess.execute(
            f"SELECT q::text FROM lamina.query("
            f"{sql_literal(f'SELECT count(*) AS cnt FROM {lname}')}"
            f") AS q;"
        )
        assert "30000" in ok_res.stdout

    ctx.cluster.wait_for_bgworkers(5.0)
