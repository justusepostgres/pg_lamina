"""Tier 3 E2E tests: Cross-feature pairwise combinations across F1-F11."""
from __future__ import annotations

import datetime as dt
import json
import re
from decimal import Decimal
from typing import Any

from . import (
    GRANULE_ROWS,
    PgOracle,
    TestContext,
    feature,
    generate_edge_types_dataset,
    generate_partitioned_timeseries_dataset,
    generate_star_schema_dataset,
    sql_ident,
    sql_literal,
    tier,
    write_parquet_file,
)


_EXEC_PATH_RE = re.compile(
    r"(?:execution\s*path|lamina\s*path)\s*:\s*([a-z0-9_]+)",
    re.IGNORECASE,
)
_GRANULES_SCANNED_RE = re.compile(r"granules\s*scanned\s*:\s*(\d+)", re.IGNORECASE)
_GRANULES_PRUNED_RE = re.compile(r"granules\s*pruned\s*:\s*(\d+)", re.IGNORECASE)
_GRANULES_TOTAL_RE = re.compile(r"granules\s*total\s*:\s*(\d+)", re.IGNORECASE)
_PARTS_SCANNED_RE = re.compile(r"parts\s*scanned\s*:\s*(\d+)", re.IGNORECASE)
_PARTS_PRUNED_RE = re.compile(r"parts\s*pruned\s*:\s*(\d+)", re.IGNORECASE)
_PARTS_TOTAL_RE = re.compile(r"parts\s*total\s*:\s*(\d+)", re.IGNORECASE)


def _parse_explain_metrics(lines: list[str]) -> dict[str, Any]:
    """Extract normalized EXPLAIN telemetry from lamina.explain or SQL EXPLAIN output."""
    joined = "\n".join(lines)
    metrics: dict[str, Any] = {"raw": joined, "lines": lines}

    m_path = _EXEC_PATH_RE.search(joined)
    if m_path:
        metrics["execution_path"] = m_path.group(1).lower()

    for key, regex in (
        ("granules_scanned", _GRANULES_SCANNED_RE),
        ("granules_pruned", _GRANULES_PRUNED_RE),
        ("granules_total", _GRANULES_TOTAL_RE),
        ("parts_scanned", _PARTS_SCANNED_RE),
        ("parts_pruned", _PARTS_PRUNED_RE),
        ("parts_total", _PARTS_TOTAL_RE),
    ):
        match = regex.search(joined)
        if match:
            metrics[key] = int(match.group(1))

    if "granules_total" not in metrics and (
        "granules_scanned" in metrics and "granules_pruned" in metrics
    ):
        metrics["granules_total"] = metrics["granules_scanned"] + metrics["granules_pruned"]

    if "parts_total" not in metrics and (
        "parts_scanned" in metrics and "parts_pruned" in metrics
    ):
        metrics["parts_total"] = metrics["parts_scanned"] + metrics["parts_pruned"]

    return metrics


def _extract_profile_stats(prof: dict[str, Any]) -> dict[str, Any]:
    """Normalize telemetry fields from lamina.profile_query JSONB output."""
    sources: list[dict[str, Any]] = [prof]
    for subkey in ("stats", "exec_stats", "telemetry", "explain"):
        sub = prof.get(subkey)
        if isinstance(sub, dict):
            sources.append(sub)

    def _get_any(keys: tuple[str, ...]) -> Any:
        for src in sources:
            for k in keys:
                if k in src and src[k] is not None:
                    return src[k]
        return None

    out: dict[str, Any] = {}
    path_val = _get_any(("execution_path", "execution_mode", "path", "exec_path", "mode"))
    if path_val is not None:
        out["execution_path"] = str(path_val).lower()
    for norm_key in (
        "granules_total",
        "granules_scanned",
        "granules_pruned",
        "parts_total",
        "parts_pruned",
        "parts_scanned",
        "rows_scanned",
    ):
        val = _get_any((norm_key,))
        if val is not None:
            out[norm_key] = int(val)

    if "parts_scanned" not in out and "parts_total" in out and "parts_pruned" in out:
        out["parts_scanned"] = out["parts_total"] - out["parts_pruned"]
    return out


def _assert_granule_invariants(metrics: dict[str, Any], *, min_total: int = 0) -> None:
    for key in ("granules_total", "granules_scanned", "granules_pruned"):
        assert key in metrics, f"Missing {key} in explain/profile output: {metrics!r}"
    total = metrics["granules_total"]
    scanned = metrics["granules_scanned"]
    pruned = metrics["granules_pruned"]
    assert total >= min_total, f"Expected granules_total >= {min_total}, got {total}"
    assert scanned >= 0 and pruned >= 0, f"Negative granule counts: {metrics!r}"
    assert scanned + pruned == total, (
        f"Expected granules_scanned ({scanned}) + granules_pruned ({pruned}) "
        f"== granules_total ({total})"
    )


def _generate_wide_payload_rows(num_rows: int = 30000, payload_len: int = 250) -> list[dict[str, Any]]:
    """Generate deterministic wide rows (~7.5 MB at 30k rows) for memory budget tests."""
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


def _list_partitions(ctx: TestContext, lamina_name: str) -> list[dict[str, Any]]:
    return ctx.query_pg(
        f"SELECT partition_key, part_count, row_count, byte_size "
        f"FROM lamina.list_partitions({sql_literal(lamina_name)}) "
        f"ORDER BY partition_key NULLS LAST"
    )


def _list_projections(ctx: TestContext, lamina_name: str) -> list[dict[str, Any]]:
    return ctx.query_pg(
        f"SELECT name, kind, query_sql, sort_keys, row_count, status "
        f"FROM lamina.list_projections({sql_literal(lamina_name)}) "
        f"ORDER BY name"
    )


def _grant_fdw_select(
    ctx: TestContext,
    role_name: str,
    foreign_tables: list[str],
    *,
    schema_name: str | None = None,
) -> None:
    sch = schema_name or ctx.schema_name
    stmts = [
        f"GRANT USAGE ON SCHEMA {sql_ident(sch)} TO {sql_ident(role_name)};",
    ]
    for ft in foreign_tables:
        stmts.append(
            f"GRANT SELECT ON {sql_ident(sch)}.{sql_ident(ft)} TO {sql_ident(role_name)};"
        )
    ctx.exec_sql("\n".join(stmts))


# ---------------------------------------------------------------------------
# 1. F1 + F3: ClickHouse dialect + Hash INNER / LEFT JOIN
# ---------------------------------------------------------------------------


@tier(3)
@feature("F1", "F3")
def test_t3_f1_f3_clickhouse_prewhere_and_hash_joins(ctx: TestContext) -> None:
    """ClickHouse PREWHERE, /, count(), uniqExact, DESC NULLS LAST, and LIMIT o, n with Hash JOINs."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=20000, num_users=500, num_products=100, seed=3101)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_f1_f3",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_date", "event_id"),
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")
    us = oracle.load_heap_and_lamina(
        table_name="us_f1_f3",
        columns_sql=ds["dim_users"]["columns_sql"],
        columns=ds["dim_users"]["columns"],
        rows=ds["dim_users"]["rows"],
        sort_keys=("user_id",),
    )
    ctx.track_foreign_table(us["lamina"], schema_name="public")

    # INNER JOIN with ClickHouse PREWHERE, count(), uniqExact, float division, DESC NULLS LAST, LIMIT o, n
    lam_inner = (
        f"SELECT u.country AS country, "
        f"count() AS cnt, "
        f"uniqExact(e.user_id) AS uniq_users, "
        f"sum(e.amount) / count() AS avg_per_row "
        f"FROM {ev['lamina']} e "
        f"INNER JOIN {us['lamina']} u ON e.user_id = u.user_id "
        f"PREWHERE e.is_paid = true "
        f"GROUP BY u.country "
        f"ORDER BY avg_per_row DESC, u.country ASC "
        f"LIMIT 1, 4"
    )
    pg_inner = (
        f"SELECT u.country AS country, "
        f"count(*) AS cnt, "
        f"count(DISTINCT e.user_id) AS uniq_users, "
        f"(sum(e.amount)::double precision / count(*)::double precision) AS avg_per_row "
        f"FROM {ev['qualified_heap']} e "
        f"INNER JOIN {us['qualified_heap']} u ON e.user_id = u.user_id "
        f"WHERE e.is_paid = true "
        f"GROUP BY u.country "
        f"ORDER BY avg_per_row DESC NULLS LAST, u.country ASC NULLS LAST "
        f"LIMIT 4 OFFSET 1"
    )
    inner_rows = oracle.assert_lamina_matches_pg(
        lam_inner,
        pg_inner,
        dialect="clickhouse",
        ordered=True,
        int_cols=("cnt", "uniq_users"),
        float_cols=("avg_per_row",),
        context="F1+F3 ClickHouse PREWHERE + INNER JOIN",
    )
    assert len(inner_rows) == 4

    # LEFT JOIN preserving unmatched/NULL user keys under ClickHouse LIMIT o, n & DESC NULLS LAST
    lam_left = (
        f"SELECT e.event_id AS event_id, u.country AS country, "
        f"e.amount AS amount, e.qty / 2 AS half_qty "
        f"FROM {ev['lamina']} e "
        f"LEFT JOIN {us['lamina']} u ON e.user_id = u.user_id "
        f"PREWHERE e.event_id <= 500 "
        f"ORDER BY u.country DESC, e.event_id ASC "
        f"LIMIT 10, 30"
    )
    pg_left = (
        f"SELECT e.event_id AS event_id, u.country AS country, "
        f"e.amount AS amount, (e.qty::double precision / 2.0) AS half_qty "
        f"FROM {ev['qualified_heap']} e "
        f"LEFT JOIN {us['qualified_heap']} u ON e.user_id = u.user_id "
        f"WHERE e.event_id <= 500 "
        f"ORDER BY u.country DESC NULLS LAST, e.event_id ASC NULLS LAST "
        f"LIMIT 30 OFFSET 10"
    )
    left_rows = oracle.assert_lamina_matches_pg(
        lam_left,
        pg_left,
        dialect="clickhouse",
        ordered=True,
        int_cols=("event_id",),
        float_cols=("amount", "half_qty"),
        context="F1+F3 ClickHouse PREWHERE + LEFT JOIN",
    )
    assert len(left_rows) == 30


# ---------------------------------------------------------------------------
# 2. F1 + F5: ClickHouse dialect + WITH TOTALS & WITH ROLLUP
# ---------------------------------------------------------------------------


@tier(3)
@feature("F1", "F5")
def test_t3_f1_f5_clickhouse_prewhere_with_totals_and_rollup(ctx: TestContext) -> None:
    """ClickHouse PREWHERE + toStartOfMinute + count() works with WITH TOTALS and WITH ROLLUP."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=12000, num_users=150, num_products=30, seed=3102)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_f1_f5",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_date", "event_id"),
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")

    # ClickHouse PREWHERE + toStartOfMinute + count() + WITH TOTALS
    tot_rows = oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT toStartOfMinute(event_time) AS min_bucket, region, "
            f"count() AS cnt, sum(amount) AS sum_amt "
            f"FROM {ev['lamina']} "
            f"PREWHERE is_paid = true AND event_id <= 600 "
            f"GROUP BY toStartOfMinute(event_time), region WITH TOTALS"
        ),
        pg_sql=(
            f"SELECT date_trunc('minute', event_time) AS min_bucket, region, "
            f"count(*) AS cnt, COALESCE(sum(amount), 0.0::double precision) AS sum_amt "
            f"FROM {ev['qualified_heap']} "
            f"WHERE is_paid = true AND event_id <= 600 "
            f"GROUP BY GROUPING SETS ((date_trunc('minute', event_time), region), ())"
        ),
        dialect="clickhouse",
        int_cols=("cnt",),
        float_cols=("sum_amt",),
        timestamp_cols=("min_bucket",),
        context="F1+F5 ClickHouse PREWHERE + toStartOfMinute + WITH TOTALS",
    )
    grand = [r for r in tot_rows if r["min_bucket"] is None and r["region"] is None]
    assert len(grand) == 1 and int(grand[0]["cnt"]) > 0

    # ClickHouse PREWHERE + count() + uniqExact + WITH ROLLUP
    rol_rows = oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT region, code, count() AS cnt, uniqExact(user_id) AS uniq_u, sum(qty) AS sum_qty "
            f"FROM {ev['lamina']} "
            f"PREWHERE is_paid = true "
            f"GROUP BY region, code WITH ROLLUP "
            f"ORDER BY region ASC, code ASC, cnt ASC"
        ),
        pg_sql=(
            f"SELECT region, code, count(*) AS cnt, count(DISTINCT user_id) AS uniq_u, "
            f"COALESCE(sum(qty), 0::bigint) AS sum_qty "
            f"FROM {ev['qualified_heap']} "
            f"WHERE is_paid = true "
            f"GROUP BY ROLLUP(region, code) "
            f"ORDER BY region ASC NULLS LAST, code ASC NULLS LAST, cnt ASC"
        ),
        dialect="clickhouse",
        ordered=True,
        int_cols=("cnt", "uniq_u", "sum_qty"),
        bpchar_cols=("code",),
        context="F1+F5 ClickHouse PREWHERE + WITH ROLLUP",
    )
    assert any(r["region"] is None and r["code"] is None for r in rol_rows)

    # Regression: ClickHouse fast_path vs generic sum() parity on empty / 0-match / all-NULL groups
    zero_fp = ctx.query_lamina(
        f"SELECT count() AS cnt, sum(qty) AS sq, sum(amount) AS sa, avg(amount) AS aa "
        f"FROM {ev['lamina']} WHERE event_id < 0",
        dialect="clickhouse",
    )
    zero_gen = ctx.query_lamina(
        f"SELECT count() AS cnt, sum(qty) AS sq, sum(amount) AS sa, avg(amount) AS aa "
        f"FROM {ev['lamina']} PREWHERE event_id < 0",
        dialect="clickhouse",
    )
    assert zero_fp == [{"cnt": 0, "sq": 0, "sa": 0.0, "aa": None}], f"zero_fp={zero_fp!r}"
    assert zero_gen == zero_fp, f"zero_gen={zero_gen!r} vs zero_fp={zero_fp!r}"
    zero_pg = ctx.query_lamina(
        f"SELECT count(*) AS cnt, sum(qty) AS sq, sum(amount) AS sa, avg(amount) AS aa "
        f"FROM {ev['lamina']} WHERE event_id < 0",
        dialect="postgres",
    )
    assert zero_pg == [{"cnt": 0, "sq": None, "sa": None, "aa": None}]

    null_tbl = oracle.load_heap_and_lamina(
        table_name="null_sum_f1_f5",
        columns_sql="id bigint, grp text, i_val bigint, f_val double precision",
        columns=("id", "grp", "i_val", "f_val"),
        rows=[
            {"id": 1, "grp": "all_null", "i_val": None, "f_val": None},
            {"id": 2, "grp": "all_null", "i_val": None, "f_val": None},
            {"id": 3, "grp": "has_val", "i_val": 7, "f_val": 2.5},
        ],
    )
    # metadata_only, ungrouped_agg (filtered), group_by fast_path vs generic (WITH TOTALS)
    meta_fp = ctx.query_lamina(
        f"SELECT count() AS cnt, sum(i_val) AS si, sum(f_val) AS sf, avg(f_val) AS af "
        f"FROM {null_tbl['lamina']}",
        dialect="clickhouse",
    )
    assert meta_fp == [{"cnt": 3, "si": 7, "sf": 2.5, "af": 2.5}]
    ung_fp = ctx.query_lamina(
        f"SELECT count() AS cnt, sum(i_val) AS si, sum(f_val) AS sf, avg(f_val) AS af "
        f"FROM {null_tbl['lamina']} WHERE grp = 'all_null'",
        dialect="clickhouse",
    )
    assert ung_fp == [{"cnt": 2, "si": 0, "sf": 0.0, "af": None}]
    gb_fp = ctx.query_lamina(
        f"SELECT grp, count() AS cnt, sum(i_val) AS si, sum(f_val) AS sf, avg(f_val) AS af "
        f"FROM {null_tbl['lamina']} GROUP BY grp ORDER BY grp",
        dialect="clickhouse",
    )
    gb_gen = ctx.query_lamina(
        f"SELECT grp, count() AS cnt, sum(i_val) AS si, sum(f_val) AS sf, avg(f_val) AS af "
        f"FROM {null_tbl['lamina']} PREWHERE id > 0 GROUP BY grp WITH TOTALS ORDER BY grp",
        dialect="clickhouse",
    )
    gb_gen_no_tot = [r for r in gb_gen if r["grp"] is not None]
    assert gb_fp == gb_gen_no_tot, f"gb_fp={gb_fp!r} vs gb_gen={gb_gen_no_tot!r}"
    assert gb_fp[0] == {"grp": "all_null", "cnt": 2, "si": 0, "sf": 0.0, "af": None}
    gb_pg = ctx.query_lamina(
        f"SELECT grp, count(*) AS cnt, sum(i_val) AS si, sum(f_val) AS sf, avg(f_val) AS af "
        f"FROM {null_tbl['lamina']} GROUP BY grp ORDER BY grp",
        dialect="postgres",
    )
    assert gb_pg[0] == {"grp": "all_null", "cnt": 2, "si": None, "sf": None, "af": None}


# ---------------------------------------------------------------------------
# 3. F2 + F4: Edge types (NaN/Inf/-0.0/bpchar/i64/UTF-8) + Window functions
# ---------------------------------------------------------------------------


@tier(3)
@feature("F2", "F4")
def test_t3_f2_f4_edge_types_and_special_floats_in_windows(ctx: TestContext) -> None:
    """Window functions handle NaN, +/-Inf, -0.0, NULL, bpchar trailing spaces, i64 extremes, and UTF-8."""
    oracle = PgOracle(ctx)
    edge = generate_edge_types_dataset()
    et = oracle.load_heap_and_lamina(
        table_name="edge_f2_f4",
        columns_sql=edge["columns_sql"],
        columns=edge["columns"],
        rows=edge["rows"],
    )
    ctx.track_foreign_table(et["lamina"], schema_name="public")

    # All 6 edge rows ordered by special f64 values + lag/lead across i64::MAX/MIN and UTF-8
    sql_edge_win = (
        "SELECT id, ch, vc, i64, f64, "
        "row_number() OVER (ORDER BY f64 ASC NULLS LAST, id ASC) AS rn, "
        "rank() OVER (ORDER BY f64 ASC NULLS LAST) AS rnk, "
        "dense_rank() OVER (ORDER BY f64 ASC NULLS LAST) AS drnk, "
        "lag(i64) OVER (ORDER BY id ASC) AS prev_i64, "
        "lead(t) OVER (ORDER BY id ASC) AS next_t, "
        "sum(i32) OVER (PARTITION BY ch ORDER BY f64 ASC NULLS LAST, id ASC) AS part_sum "
        "FROM {tbl} ORDER BY id ASC"
    )
    oracle.assert_lamina_matches_pg(
        sql_edge_win.format(tbl=et["lamina"]),
        sql_edge_win.format(tbl=et["qualified_heap"]),
        dialect="postgres",
        ordered=True,
        int_cols=("id", "i64", "rn", "rnk", "drnk", "prev_i64", "part_sum"),
        float_cols=("f64",),
        bpchar_cols=("ch",),
        context="F2+F4 edge_types window ordering & lag/lead",
    )

    # Multi-row partitions with bpchar trailing-space folding ('OK' == 'OK  ') and tied -0.0/0.0/NaN
    tie_tbl = "edge_win_ties"
    oracle.load_heap_table(
        tie_tbl,
        "id integer, ch char(4), f64 double precision, i32 integer",
        rows_sql=(
            "INSERT INTO {heap} VALUES "
            "(1, 'OK', -0.0::double precision, 10), "
            "(2, 'OK  ', 0.0::double precision, 20), "
            "(3, 'OK ', 'NaN'::double precision, 30), "
            "(4, 'OK  ', 'NaN'::double precision, 40), "
            "(5, 'OK', 'Infinity'::double precision, 50), "
            "(6, 'OK', '-Infinity'::double precision, 5), "
            "(7, NULL, NULL, 15), "
            "(8, NULL, 'NaN'::double precision, 25);"
        ),
    )
    tie_lam = oracle.convert_table(tie_tbl, ctx.new_lamina_name("edge_win_ties"))
    ctx.track_foreign_table(tie_lam, schema_name="public")
    tie_heap = f"{sql_ident(ctx.schema_name)}.{sql_ident(tie_tbl)}"

    sql_part_ties = (
        "SELECT id, ch, f64, i32, "
        "row_number() OVER (PARTITION BY ch ORDER BY f64 ASC NULLS LAST, id ASC) AS rn, "
        "rank() OVER (PARTITION BY ch ORDER BY f64 ASC NULLS LAST) AS rnk, "
        "dense_rank() OVER (PARTITION BY ch ORDER BY f64 ASC NULLS LAST) AS drnk, "
        "sum(i32) OVER (PARTITION BY ch ORDER BY f64 ASC NULLS LAST, id ASC) AS run_sum "
        "FROM {tbl} ORDER BY id ASC"
    )
    oracle.assert_lamina_matches_pg(
        sql_part_ties.format(tbl=tie_lam),
        sql_part_ties.format(tbl=tie_heap),
        dialect="postgres",
        ordered=True,
        int_cols=("id", "i32", "rn", "rnk", "drnk", "run_sum"),
        float_cols=("f64",),
        bpchar_cols=("ch",),
        context="F2+F4 bpchar partition folding + special float ties",
    )


# ---------------------------------------------------------------------------
# 4. F3 + F4: Star-schema multi-table JOIN + Window functions
# ---------------------------------------------------------------------------


@tier(3)
@feature("F3", "F4")
def test_t3_f3_f4_star_schema_join_with_window_functions(ctx: TestContext) -> None:
    """Chained 3-table LEFT + INNER JOIN feeds ranking, framed sum, and named WINDOW clauses."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=20000, num_users=300, num_products=60, seed=3104)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_f3_f4",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_date", "event_id"),
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")
    us = oracle.load_heap_and_lamina(
        table_name="us_f3_f4",
        columns_sql=ds["dim_users"]["columns_sql"],
        columns=ds["dim_users"]["columns"],
        rows=ds["dim_users"]["rows"],
        sort_keys=("user_id",),
    )
    ctx.track_foreign_table(us["lamina"], schema_name="public")
    pr = oracle.load_heap_and_lamina(
        table_name="pr_f3_f4",
        columns_sql=ds["dim_products"]["columns_sql"],
        columns=ds["dim_products"]["columns"],
        rows=ds["dim_products"]["rows"],
        sort_keys=("product_id",),
    )
    ctx.track_foreign_table(pr["lamina"], schema_name="public")

    sql_tpl = (
        "SELECT e.event_id AS event_id, u.country AS country, p.category AS category, "
        "e.amount AS amount, "
        "rank() OVER w AS rnk, "
        "dense_rank() OVER w AS drnk, "
        "sum(e.amount) OVER (PARTITION BY u.country ORDER BY e.event_id ASC "
        "ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS moving_amt "
        "FROM {ev} e "
        "LEFT JOIN {us} u ON e.user_id = u.user_id "
        "INNER JOIN {pr} p ON e.product_id = p.product_id "
        "WHERE e.event_id <= 1200 "
        "WINDOW w AS (PARTITION BY u.country, p.category ORDER BY e.amount DESC NULLS LAST, e.event_id ASC) "
        "ORDER BY e.event_id ASC LIMIT 300"
    )
    for dialect in ("postgres", "clickhouse"):
        rows = oracle.assert_lamina_matches_pg(
            sql_tpl.format(ev=ev["lamina"], us=us["lamina"], pr=pr["lamina"]),
            sql_tpl.format(ev=ev["qualified_heap"], us=us["qualified_heap"], pr=pr["qualified_heap"]),
            dialect=dialect,
            ordered=True,
            int_cols=("event_id", "rnk", "drnk"),
            float_cols=("amount", "moving_amt"),
            context=f"F3+F4 star-schema JOIN + window ({dialect})",
        )
        assert len(rows) == 300
        assert any(r["country"] is None for r in rows)


# ---------------------------------------------------------------------------
# 5. F3 + F5: Star-schema JOIN + ROLLUP & WITH TOTALS
# ---------------------------------------------------------------------------


@tier(3)
@feature("F3", "F5")
def test_t3_f3_f5_star_schema_join_rollup_and_with_totals(ctx: TestContext) -> None:
    """Multi-table LEFT + INNER JOIN combines accurately with GROUP BY ROLLUP and WITH TOTALS."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=20000, num_users=300, num_products=60, seed=3105)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_f3_f5",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_date", "event_id"),
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")
    us = oracle.load_heap_and_lamina(
        table_name="us_f3_f5",
        columns_sql=ds["dim_users"]["columns_sql"],
        columns=ds["dim_users"]["columns"],
        rows=ds["dim_users"]["rows"],
        sort_keys=("user_id",),
    )
    ctx.track_foreign_table(us["lamina"], schema_name="public")
    pr = oracle.load_heap_and_lamina(
        table_name="pr_f3_f5",
        columns_sql=ds["dim_products"]["columns_sql"],
        columns=ds["dim_products"]["columns"],
        rows=ds["dim_products"]["rows"],
        sort_keys=("product_id",),
    )
    ctx.track_foreign_table(pr["lamina"], schema_name="public")

    # Postgres ROLLUP over 3-table LEFT + INNER JOIN (includes real NULL u.country from unmatched LEFT rows)
    rollup_tpl = (
        "SELECT u.country AS country, p.category AS category, "
        "count(*) AS cnt, sum(e.qty) AS sum_qty, sum(e.amount) AS sum_amt "
        "FROM {ev} e "
        "LEFT JOIN {us} u ON e.user_id = u.user_id "
        "INNER JOIN {pr} p ON e.product_id = p.product_id "
        "WHERE e.is_paid = true "
        "GROUP BY ROLLUP(u.country, p.category) "
        "ORDER BY u.country ASC NULLS LAST, p.category ASC NULLS LAST, cnt ASC"
    )
    rollup_rows = oracle.assert_lamina_matches_pg(
        rollup_tpl.format(ev=ev["lamina"], us=us["lamina"], pr=pr["lamina"]),
        rollup_tpl.format(ev=ev["qualified_heap"], us=us["qualified_heap"], pr=pr["qualified_heap"]),
        dialect="postgres",
        ordered=True,
        int_cols=("cnt", "sum_qty"),
        float_cols=("sum_amt",),
        context="F3+F5 JOIN + GROUP BY ROLLUP",
    )
    # Real country=NULL rows + super-aggregate grand total (country=None, category=None)
    assert len([r for r in rollup_rows if r["country"] is None and r["category"] is None]) == 2

    # ClickHouse WITH TOTALS over 3-table JOIN
    totals_rows = oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT u.country AS country, p.category AS category, "
            f"count() AS cnt, sum(e.amount) AS sum_amt "
            f"FROM {ev['lamina']} e "
            f"LEFT JOIN {us['lamina']} u ON e.user_id = u.user_id "
            f"INNER JOIN {pr['lamina']} p ON e.product_id = p.product_id "
            f"WHERE e.is_paid = true "
            f"GROUP BY u.country, p.category WITH TOTALS"
        ),
        pg_sql=(
            f"SELECT u.country AS country, p.category AS category, "
            f"count(*) AS cnt, sum(e.amount) AS sum_amt "
            f"FROM {ev['qualified_heap']} e "
            f"LEFT JOIN {us['qualified_heap']} u ON e.user_id = u.user_id "
            f"INNER JOIN {pr['qualified_heap']} p ON e.product_id = p.product_id "
            f"WHERE e.is_paid = true "
            f"GROUP BY GROUPING SETS ((u.country, p.category), ())"
        ),
        dialect="clickhouse",
        int_cols=("cnt",),
        float_cols=("sum_amt",),
        context="F3+F5 JOIN + ClickHouse WITH TOTALS",
    )
    assert any(r["country"] is None and r["category"] is None for r in totals_rows)


# ---------------------------------------------------------------------------
# 6. F3 + F6: Multi-table JOIN + lamina.explain & profile_query telemetry
# ---------------------------------------------------------------------------


@tier(3)
@feature("F3", "F6")
def test_t3_f3_f6_join_explain_and_profile_pruning(ctx: TestContext) -> None:
    """Selective multi-table JOIN reports generic path and consistent granule pruning in explain/profile."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=30000, num_users=250, num_products=50, seed=3106)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_f3_f6",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")
    us = oracle.load_heap_and_lamina(
        table_name="us_f3_f6",
        columns_sql=ds["dim_users"]["columns_sql"],
        columns=ds["dim_users"]["columns"],
        rows=ds["dim_users"]["rows"],
        sort_keys=("user_id",),
    )
    ctx.track_foreign_table(us["lamina"], schema_name="public")
    pr = oracle.load_heap_and_lamina(
        table_name="pr_f3_f6",
        columns_sql=ds["dim_products"]["columns_sql"],
        columns=ds["dim_products"]["columns"],
        rows=ds["dim_products"]["rows"],
        sort_keys=("product_id",),
    )
    ctx.track_foreign_table(pr["lamina"], schema_name="public")

    lam_sql = (
        f"SELECT u.country AS country, p.category AS category, "
        f"count(*) AS cnt, sum(e.amount * 1.05) AS adj_sum "
        f"FROM {ev['lamina']} e "
        f"LEFT JOIN {us['lamina']} u ON e.user_id = u.user_id "
        f"INNER JOIN {pr['lamina']} p ON e.product_id = p.product_id "
        f"WHERE e.event_id >= 25000 AND e.event_id <= 27000 "
        f"GROUP BY u.country, p.category "
        f"ORDER BY u.country ASC NULLS LAST, p.category ASC"
    )
    pg_sql = (
        f"SELECT u.country AS country, p.category AS category, "
        f"count(*) AS cnt, sum(e.amount * 1.05) AS adj_sum "
        f"FROM {ev['qualified_heap']} e "
        f"LEFT JOIN {us['qualified_heap']} u ON e.user_id = u.user_id "
        f"INNER JOIN {pr['qualified_heap']} p ON e.product_id = p.product_id "
        f"WHERE e.event_id >= 25000 AND e.event_id <= 27000 "
        f"GROUP BY u.country, p.category "
        f"ORDER BY u.country ASC NULLS LAST, p.category ASC"
    )

    exp_metrics = _parse_explain_metrics(ctx.explain_lamina(lam_sql, dialect="postgres"))
    prof = ctx.profile_lamina(lam_sql, dialect="postgres")
    prof_stats = _extract_profile_stats(prof)

    assert exp_metrics.get("execution_path") == "generic", f"Got explain={exp_metrics!r}"
    assert prof_stats.get("execution_path") == "generic", f"Got profile={prof_stats!r}"
    _assert_granule_invariants(exp_metrics, min_total=4)
    _assert_granule_invariants(prof_stats, min_total=4)
    assert exp_metrics["granules_pruned"] >= 2, f"Expected >=2 pruned granules: {exp_metrics!r}"
    assert prof_stats["granules_pruned"] == exp_metrics["granules_pruned"]
    assert prof_stats["granules_scanned"] == exp_metrics["granules_scanned"]
    assert prof_stats["granules_total"] == exp_metrics["granules_total"]

    oracle.assert_lamina_matches_pg(
        lam_sql,
        pg_sql,
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("adj_sum",),
        context="F3+F6 selective JOIN explain/profile + parity",
    )


# ---------------------------------------------------------------------------
# 7. F3 + F7: JOIN + Top-K under tight memory cap + oversized JOIN rejection
# ---------------------------------------------------------------------------


@tier(3)
@feature("F3", "F7")
def test_t3_f3_f7_join_topk_memory_cap_and_rejection(ctx: TestContext) -> None:
    """JOIN + Top-K succeeds under 4 MB cap (1 worker), while oversized wide JOIN rejects cleanly."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=25000, num_users=250, num_products=50, seed=3107)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_f3_f7",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")
    us = oracle.load_heap_and_lamina(
        table_name="us_f3_f7",
        columns_sql=ds["dim_users"]["columns_sql"],
        columns=ds["dim_users"]["columns"],
        rows=ds["dim_users"]["rows"],
        sort_keys=("user_id",),
    )
    ctx.track_foreign_table(us["lamina"], schema_name="public")

    topk_lam = (
        f"SELECT e.event_id AS event_id, u.country AS country, (e.amount * 1.1) AS adj_amt "
        f"FROM {ev['lamina']} e "
        f"LEFT JOIN {us['lamina']} u ON e.user_id = u.user_id "
        f"ORDER BY adj_amt DESC NULLS LAST, e.event_id ASC "
        f"LIMIT 20"
    )
    topk_pg = (
        f"SELECT e.event_id AS event_id, u.country AS country, (e.amount * 1.1) AS adj_amt "
        f"FROM {ev['qualified_heap']} e "
        f"LEFT JOIN {us['qualified_heap']} u ON e.user_id = u.user_id "
        f"ORDER BY adj_amt DESC NULLS LAST, e.event_id ASC "
        f"LIMIT 20"
    )
    oracle.assert_lamina_matches_pg(
        topk_lam,
        topk_pg,
        dialect="postgres",
        gucs={"lamina.generic_max_memory_mb": 4, "lamina.query_workers": 1},
        ordered=True,
        int_cols=("event_id",),
        float_cols=("adj_amt",),
        context="F3+F7 JOIN + Top-K under 4 MB cap",
    )

    wide_rows = _generate_wide_payload_rows(num_rows=30000, payload_len=250)
    wl = oracle.load_heap_and_lamina(
        table_name="wl_f3_f7",
        columns_sql="id bigint, grp text, score double precision, payload text",
        columns=("id", "grp", "score", "payload"),
        rows=wide_rows,
        sort_keys=("id",),
    )
    ctx.track_foreign_table(wl["lamina"], schema_name="public")
    wr = oracle.load_heap_and_lamina(
        table_name="wr_f3_f7",
        columns_sql="id bigint, grp text, score double precision, payload text",
        columns=("id", "grp", "score", "payload"),
        rows=wide_rows,
        sort_keys=("id",),
    )
    ctx.track_foreign_table(wr["lamina"], schema_name="public")

    oracle.assert_sql_error(
        f"SELECT count(*) AS cnt FROM {wl['lamina']} l "
        f"INNER JOIN {wr['lamina']} r ON l.id = r.id "
        f"WHERE length(l.payload) > 0 AND length(r.payload) > 0",
        expected_substrings=("memory", "budget", "exceed", "limit"),
        via_lamina=True,
        dialect="postgres",
        gucs={"lamina.generic_max_memory_mb": 1},
        context="F3+F7 wide 30k JOIN rejected at 1 MB",
    )

    ctx.cluster.wait_for_bgworkers(5.0)
    rec = ctx.query_lamina(f"SELECT count(*) AS cnt FROM {wl['lamina']}", dialect="postgres")
    assert int(rec[0]["cnt"]) == 30000


# ---------------------------------------------------------------------------
# 8. F4 + F7: Window function + Top-K under tight cap + wide window rejection
# ---------------------------------------------------------------------------


@tier(3)
@feature("F4", "F7")
def test_t3_f4_f7_window_topk_memory_cap_and_rejection(ctx: TestContext) -> None:
    """Window + Top-K succeeds under 8 MB cap (1 worker), while wide window sort rejects at 1 MB."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=12000, num_users=100, num_products=20, seed=3108)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_f4_f7",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")

    win_lam = (
        f"SELECT event_id, region, amount, "
        f"row_number() OVER (PARTITION BY region ORDER BY amount DESC NULLS LAST, event_id ASC) AS rn "
        f"FROM {ev['lamina']} "
        f"ORDER BY event_id ASC LIMIT 25"
    )
    win_pg = (
        f"SELECT event_id, region, amount, "
        f"row_number() OVER (PARTITION BY region ORDER BY amount DESC NULLS LAST, event_id ASC) AS rn "
        f"FROM {ev['qualified_heap']} "
        f"ORDER BY event_id ASC LIMIT 25"
    )
    oracle.assert_lamina_matches_pg(
        win_lam,
        win_pg,
        dialect="postgres",
        gucs={"lamina.generic_max_memory_mb": 8, "lamina.query_workers": 1},
        ordered=True,
        int_cols=("event_id", "rn"),
        float_cols=("amount",),
        context="F4+F7 Window + Top-K under 8 MB cap",
    )

    wide_rows = _generate_wide_payload_rows(num_rows=30000, payload_len=250)
    wt = oracle.load_heap_and_lamina(
        table_name="wt_f4_f7",
        columns_sql="id bigint, grp text, score double precision, payload text",
        columns=("id", "grp", "score", "payload"),
        rows=wide_rows,
        sort_keys=("id",),
    )
    ctx.track_foreign_table(wt["lamina"], schema_name="public")

    oracle.assert_sql_error(
        f"SELECT id, row_number() OVER (ORDER BY payload DESC, id ASC) AS rn "
        f"FROM {wt['lamina']} LIMIT 50",
        expected_substrings=("memory", "budget", "exceed", "limit"),
        via_lamina=True,
        dialect="postgres",
        gucs={"lamina.generic_max_memory_mb": 1},
        context="F4+F7 wide 30k window sort rejected at 1 MB",
    )

    ctx.cluster.wait_for_bgworkers(5.0)
    rec = ctx.query_lamina(
        f"SELECT id FROM {wt['lamina']} ORDER BY id ASC LIMIT 3",
        dialect="postgres",
    )
    assert [int(r["id"]) for r in rec] == [1, 2, 3]


# ---------------------------------------------------------------------------
# 9. F6 + F10: Partitioned table + EXPLAIN / profile_query / FDW EXPLAIN
# ---------------------------------------------------------------------------


@tier(3)
@feature("F6", "F10")
def test_t3_f6_f10_partition_pruning_explain_before_and_after_lifecycle(ctx: TestContext) -> None:
    """lamina.explain, profile_query, and FDW EXPLAIN reflect partition pruning before & after drop/detach."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(rows_per_month=4500, seed=3109)
    tbl = oracle.load_heap_and_lamina(
        table_name="ts_f6_f10",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"],
        sort_keys=("event_date", "id"),
        create_fdw=True,
    )
    oracle_heap = oracle.load_heap_table(
        "ts_f6_f10_oracle",
        ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"],
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    ctx.exec_sql(f"SELECT lamina.set_partition_by({sql_literal(tbl['lamina'])}, 'month_key');")

    lam_q = (
        f"SELECT service, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['lamina']} WHERE month_key = '2024-03' "
        f"GROUP BY service ORDER BY service"
    )
    heap_q = (
        f"SELECT service, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {oracle_heap} WHERE month_key = '2024-03' "
        f"GROUP BY service ORDER BY service"
    )
    fdw_q = (
        f"SELECT service, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {sql_ident(tbl['fdw'])} WHERE month_key = '2024-03' "
        f"GROUP BY service ORDER BY service"
    )

    exp_before = _parse_explain_metrics(ctx.explain_lamina(lam_q, dialect="postgres"))
    prof_before = _extract_profile_stats(ctx.profile_lamina(lam_q, dialect="postgres"))
    fdw_exp_before = _parse_explain_metrics(ctx.explain_sql(fdw_q, analyze=True))

    _assert_granule_invariants(exp_before, min_total=6)
    _assert_granule_invariants(prof_before, min_total=6)
    assert exp_before.get("parts_pruned", 0) >= 5 or exp_before["granules_pruned"] >= 5, (
        f"Expected strong partition pruning before lifecycle ops: {exp_before!r}"
    )
    assert prof_before["granules_total"] == exp_before["granules_total"]
    assert prof_before["granules_pruned"] == exp_before["granules_pruned"]
    assert fdw_exp_before.get("granules_pruned", 0) >= 5, (
        f"Expected FDW EXPLAIN pruning before lifecycle ops: {fdw_exp_before!r}"
    )

    oracle.assert_lamina_matches_pg(
        lam_q, heap_q, dialect="postgres", ordered=True, int_cols=("cnt",), float_cols=("sum_lat",)
    )

    # Drop 2024-01 and detach 2024-02; remaining active partitions = 4 (2024-03..2024-06)
    ctx.exec_sql(f"SELECT lamina.drop_partition({sql_literal(tbl['lamina'])}, '2024-01');")
    ctx.exec_sql(f"SELECT lamina.detach_partition({sql_literal(tbl['lamina'])}, '2024-02');")
    ctx.exec_sql(
        f"DELETE FROM {oracle_heap} WHERE month_key IN ('2024-01', '2024-02');"
    )

    exp_after = _parse_explain_metrics(ctx.explain_lamina(lam_q, dialect="postgres"))
    prof_after = _extract_profile_stats(ctx.profile_lamina(lam_q, dialect="postgres"))
    fdw_exp_after = _parse_explain_metrics(ctx.explain_sql(fdw_q, analyze=True))

    _assert_granule_invariants(exp_after, min_total=4)
    assert exp_after["granules_total"] < exp_before["granules_total"], (
        f"Expected fewer total granules after drop+detach: before={exp_before!r}, after={exp_after!r}"
    )
    assert prof_after["granules_total"] == exp_after["granules_total"]
    assert fdw_exp_after.get("granules_pruned", 0) >= 3
    oracle.assert_fdw_matches_pg(
        f"SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {sql_ident(tbl['fdw'])} GROUP BY month_key ORDER BY month_key",
        f"SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {oracle_heap} GROUP BY month_key ORDER BY month_key",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat",),
        context="F6+F10 FDW parity after drop & detach",
    )


# ---------------------------------------------------------------------------
# 10. F6 + F11: Projections + EXPLAIN/profile acceleration & fallback
# ---------------------------------------------------------------------------


@tier(3)
@feature("F6", "F11")
def test_t3_f6_f11_projection_explain_acceleration_and_fallback(ctx: TestContext) -> None:
    """EXPLAIN/profile show rollup & sorting projection acceleration; non-matching queries avoid false rewrite."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(rows_per_month=4500, seed=3110)
    tbl = oracle.load_heap_and_lamina(
        table_name="ts_f6_f11",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"],
        sort_keys=("id",),
        create_fdw=True,
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")

    rollup_q_lam = (
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['lamina']} GROUP BY service, month_key ORDER BY service, month_key"
    )
    rollup_q_heap = (
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['qualified_heap']} GROUP BY service, month_key ORDER BY service, month_key"
    )
    base_exp = _parse_explain_metrics(ctx.explain_lamina(rollup_q_lam, dialect="postgres"))
    _assert_granule_invariants(base_exp, min_total=4)

    # Create rollup projection and sorting projection
    lname = tbl["lamina"]
    rollup_proj_sql = (
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {lname} GROUP BY service, month_key"
    )
    sort_proj_sql = f"SELECT id, service, event_date, latency_ms FROM {lname}"
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(lname)}, 'rollup_svc_mo', "
        f"{sql_literal(rollup_proj_sql)});"
    )
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(lname)}, 'by_svc_date', "
        f"{sql_literal(sort_proj_sql)}, ARRAY['service', 'event_date']);"
    )

    roll_exp = _parse_explain_metrics(ctx.explain_lamina(rollup_q_lam, dialect="postgres"))
    roll_prof = ctx.profile_lamina(rollup_q_lam, dialect="postgres")
    roll_prof_stats = _extract_profile_stats(roll_prof)
    fdw_roll_exp = _parse_explain_metrics(
        ctx.explain_sql(
            f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
            f"FROM {sql_ident(tbl['fdw'])} GROUP BY service, month_key",
            analyze=True,
        )
    )
    uses_roll = (
        "rollup_svc_mo" in roll_exp["raw"].lower()
        or "projection" in roll_exp["raw"].lower()
        or roll_exp.get("granules_scanned", 99) <= 1
        or roll_prof_stats.get("granules_scanned", 99) <= 1
        or "rollup_svc_mo" in fdw_roll_exp["raw"].lower()
        or "projection" in fdw_roll_exp["raw"].lower()
    )
    assert uses_roll, f"Expected rollup acceleration in explain/profile: {roll_exp!r}, {roll_prof!r}"
    oracle.assert_lamina_matches_pg(
        rollup_q_lam, rollup_q_heap, dialect="postgres", ordered=True, int_cols=("cnt",), float_cols=("sum_lat",)
    )

    # Sorting projection pruning on service predicate (which spans all 4 base id-sorted granules)
    sort_q_lam = (
        f"SELECT id, latency_ms FROM {tbl['lamina']} WHERE service = 'api' ORDER BY id"
    )
    sort_q_heap = (
        f"SELECT id, latency_ms FROM {tbl['qualified_heap']} WHERE service = 'api' ORDER BY id"
    )
    sort_exp = _parse_explain_metrics(ctx.explain_lamina(sort_q_lam, dialect="postgres"))
    assert sort_exp.get("granules_pruned", 0) > 0 or "by_svc_date" in sort_exp["raw"].lower(), (
        f"Expected sorting projection pruning/hint: {sort_exp!r}"
    )
    oracle.assert_lamina_matches_pg(
        sort_q_lam, sort_q_heap, dialect="postgres", ordered=True, int_cols=("id",), float_cols=("latency_ms",)
    )

    # Non-matching query referencing status_code must NOT falsely rewrite to rollup_svc_mo
    nonmatch_lam = (
        f"SELECT service, status_code, count(*) AS cnt FROM {tbl['lamina']} "
        f"WHERE status_code = 500 GROUP BY service, status_code ORDER BY service"
    )
    nonmatch_heap = (
        f"SELECT service, status_code, count(*) AS cnt FROM {tbl['qualified_heap']} "
        f"WHERE status_code = 500 GROUP BY service, status_code ORDER BY service"
    )
    nonmatch_exp = _parse_explain_metrics(ctx.explain_lamina(nonmatch_lam, dialect="postgres"))
    assert "rollup_svc_mo" not in nonmatch_exp["raw"].lower()
    oracle.assert_lamina_matches_pg(
        nonmatch_lam, nonmatch_heap, dialect="postgres", ordered=True, int_cols=("status_code", "cnt")
    )

    # Drop rollup projection -> cleanly reverts to base table execution
    ctx.exec_sql(f"SELECT lamina.drop_projection({sql_literal(tbl['lamina'])}, 'rollup_svc_mo');")
    reverted_exp = _parse_explain_metrics(ctx.explain_lamina(rollup_q_lam, dialect="postgres"))
    assert "rollup_svc_mo" not in reverted_exp["raw"].lower()
    oracle.assert_lamina_matches_pg(
        rollup_q_lam, rollup_q_heap, dialect="postgres", ordered=True, int_cols=("cnt",), float_cols=("sum_lat",)
    )

    # Regression: ClickHouse rollup projection rewrite onto fast_path preserves sum()=0.0 on all-NULL groups
    null_roll = oracle.load_heap_and_lamina(
        table_name="null_roll_f6_f11",
        columns_sql="id bigint, service text, latency_ms double precision",
        columns=("id", "service", "latency_ms"),
        rows=[
            {"id": 1, "service": "only_null", "latency_ms": None},
            {"id": 2, "service": "only_null", "latency_ms": None},
            {"id": 3, "service": "api", "latency_ms": 12.5},
        ],
    )
    nr_name = null_roll["lamina"]
    nr_proj_sql = f"SELECT service, count(*) AS cnt, sum(latency_ms) AS sum_lat FROM {nr_name} GROUP BY service"
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(nr_name)}, 'rollup_null_svc', {sql_literal(nr_proj_sql)});"
    )
    nr_q = f"SELECT service, count(*) AS cnt, sum(latency_ms) AS sum_lat FROM {nr_name} GROUP BY service ORDER BY service"
    nr_exp = _parse_explain_metrics(ctx.explain_lamina(nr_q, dialect="clickhouse"))
    assert "rollup_null_svc" in nr_exp["raw"].lower(), f"Expected rollup_null_svc in explain: {nr_exp!r}"
    nr_ch = ctx.query_lamina(nr_q, dialect="clickhouse")
    assert nr_ch == [
        {"service": "api", "cnt": 1, "sum_lat": 12.5},
        {"service": "only_null", "cnt": 2, "sum_lat": 0.0},
    ], f"ClickHouse rollup all-NULL sum mismatch: {nr_ch!r}"
    nr_pg = ctx.query_lamina(nr_q, dialect="postgres")
    assert nr_pg == [
        {"service": "api", "cnt": 1, "sum_lat": 12.5},
        {"service": "only_null", "cnt": 2, "sum_lat": None},
    ], f"Postgres rollup all-NULL sum mismatch: {nr_pg!r}"


# ---------------------------------------------------------------------------
# 11. F8 + F9: FDW typed SQL + Non-superuser role isolation & recovery
# ---------------------------------------------------------------------------


@tier(3)
@feature("F8", "F9")
def test_t3_f8_f9_fdw_nonsuperuser_bi_join_prepare_explain_and_isolation(ctx: TestContext) -> None:
    """NOSUPERUSER runs typed FDW JOIN, PREPARE/EXECUTE, and EXPLAIN ANALYZE while denied lamina.*."""
    oracle = PgOracle(ctx)
    bi_role = ctx.create_role("bi_f8_f9", superuser=False)

    ds = generate_star_schema_dataset(num_events=20000, num_users=250, num_products=50, seed=3111)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_f8_f9",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
        create_fdw=True,
    )
    us = oracle.load_heap_and_lamina(
        table_name="us_f8_f9",
        columns_sql=ds["dim_users"]["columns_sql"],
        columns=ds["dim_users"]["columns"],
        rows=ds["dim_users"]["rows"],
        sort_keys=("user_id",),
        create_fdw=True,
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")
    ctx.track_foreign_table(us["lamina"], schema_name="public")
    _grant_fdw_select(ctx, bi_role, [ev["fdw"], us["fdw"]])

    # 1. Real PostgreSQL column types visible to NOSUPERUSER via pg_typeof
    typeof_rows = ctx.query_pg(
        f"SELECT pg_typeof(event_id)::text AS eid_t, "
        f"pg_typeof(event_date)::text AS ed_t, "
        f"pg_typeof(event_time)::text AS et_t, "
        f"pg_typeof(amount)::text AS amt_t, "
        f"pg_typeof(qty)::text AS qty_t, "
        f"pg_typeof(is_paid)::text AS paid_t, "
        f"pg_typeof(code)::text AS code_t "
        f"FROM {sql_ident(ev['fdw'])} WHERE event_id = 1",
        role=bi_role,
    )
    assert typeof_rows == [
        {
            "eid_t": "bigint",
            "ed_t": "date",
            "et_t": "timestamp without time zone",
            "amt_t": "double precision",
            "qty_t": "smallint",
            "paid_t": "boolean",
            "code_t": "character",
        }
    ]

    # 2. Typed LEFT JOIN + GROUP BY as NOSUPERUSER matching PG heap oracle
    oracle.assert_fdw_matches_pg(
        f"SELECT u.country, count(*) AS cnt, sum(e.amount) AS sum_amt "
        f"FROM {sql_ident(ev['fdw'])} e "
        f"LEFT JOIN {sql_ident(us['fdw'])} u ON e.user_id = u.user_id "
        f"WHERE e.event_id >= 10000 "
        f"GROUP BY u.country ORDER BY u.country NULLS LAST",
        f"SELECT u.country, count(*) AS cnt, sum(e.amount) AS sum_amt "
        f"FROM {sql_ident(ev['heap'])} e "
        f"LEFT JOIN {sql_ident(us['heap'])} u ON e.user_id = u.user_id "
        f"WHERE e.event_id >= 10000 "
        f"GROUP BY u.country ORDER BY u.country NULLS LAST",
        role=bi_role,
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_amt",),
        context="F8+F9 NOSUPERUSER FDW LEFT JOIN + GROUP BY",
    )

    # 3. EXPLAIN (ANALYZE, COSTS OFF) as NOSUPERUSER surfaces Foreign Scan & pruning stats
    exp_lines = ctx.explain_sql(
        f"SELECT event_id, amount FROM {sql_ident(ev['fdw'])} WHERE event_id >= 18000",
        role=bi_role,
        analyze=True,
    )
    exp_metrics = _parse_explain_metrics(exp_lines)
    assert "foreign scan" in exp_metrics["raw"].lower()
    assert exp_metrics.get("execution_path") in ("fast_path", "generic", "metadata_only")
    assert exp_metrics.get("granules_pruned", 0) >= 1 and "granules_scanned" in exp_metrics

    # 4. Denied lamina.* catalog/functions BEFORE and AFTER an FDW error in NOSUPERUSER session
    ev_lname = ev["lamina"]
    for denied in (
        "SELECT * FROM lamina.tables;",
        f"SELECT * FROM lamina.query({sql_literal(f'SELECT count(*) FROM {ev_lname}')});",
        f"SELECT * FROM lamina.explain({sql_literal(f'SELECT count(*) FROM {ev_lname}')});",
    ):
        oracle.assert_sql_error(
            denied, expected_substrings=("permission denied", "superuser"), role=bi_role
        )

    with ctx.open_session(role=bi_role) as sess:
        sess.execute(
            f"PREPARE p_bi(text) AS "
            f"SELECT to_jsonb(t)::text FROM ("
            f"SELECT e.event_id, u.country, e.amount FROM {sql_ident(ev['fdw'])} e "
            f"LEFT JOIN {sql_ident(us['fdw'])} u ON e.user_id = u.user_id "
            f"WHERE e.region = $1 ORDER BY e.event_id LIMIT 15"
            f") AS t;"
        )
        p_res = sess.execute("EXECUTE p_bi('us-east');")
        actual_prep = [
            json.loads(line, parse_float=Decimal)
            for line in p_res.stdout.splitlines()
            if line.strip()
        ]
        exp_prep = ctx.query_pg(
            f"SELECT e.event_id, u.country, e.amount FROM {sql_ident(ev['heap'])} e "
            f"LEFT JOIN {sql_ident(us['heap'])} u ON e.user_id = u.user_id "
            f"WHERE e.region = 'us-east' ORDER BY e.event_id LIMIT 15"
        )
        oracle.assert_rows_equal(
            actual_prep, exp_prep, ordered=True, int_cols=("event_id",), float_cols=("amount",)
        )

        # Trigger FDW division-by-zero error inside transaction, rollback, verify SecCtxGuard intact
        sess.execute("BEGIN;")
        err_res = sess.execute(
            f"SELECT 1 / (event_id - event_id) FROM {sql_ident(ev['fdw'])} LIMIT 1;",
            check=False,
        )
        assert err_res.returncode != 0
        sess.execute("ROLLBACK;")

        cat_after = sess.execute("SELECT * FROM lamina.tables;", check=False)
        assert cat_after.returncode != 0, "NOSUPERUSER gained lamina.tables access after FDW error"

    # 5. Regression: NOSUPERUSER CROSS JOIN LATERAL (PARAM_EXEC text + NULL dim row) & EXPLAIN
    lat_dim = oracle.load_heap_table(
        "lat_dim_f8_f9",
        "region text",
        columns=("region",),
        rows=[{"region": "us-east"}, {"region": "no-such-region"}, {"region": None}],
    )
    ctx.exec_sql(f"GRANT SELECT ON {lat_dim} TO {sql_ident(bi_role)};")
    lat_fdw_sql = (
        f"SELECT d.region, lat.cnt FROM {lat_dim} d "
        f"CROSS JOIN LATERAL (SELECT count(*) AS cnt FROM {sql_ident(ev['fdw'])} e WHERE e.region = d.region) lat "
        f"ORDER BY d.region NULLS LAST"
    )
    lat_heap_sql = (
        f"SELECT d.region, lat.cnt FROM {lat_dim} d "
        f"CROSS JOIN LATERAL (SELECT count(*) AS cnt FROM {sql_ident(ev['heap'])} e WHERE e.region = d.region) lat "
        f"ORDER BY d.region NULLS LAST"
    )
    lat_gucs = {"enable_hashjoin": "off", "enable_mergejoin": "off", "enable_material": "off"}
    lat_exp = _parse_explain_metrics(ctx.explain_sql(lat_fdw_sql, role=bi_role, gucs=lat_gucs))
    assert lat_exp.get("execution_path") == "generic", f"Expected generic on PARAM_EXEC EXPLAIN: {lat_exp!r}"
    oracle.assert_fdw_matches_pg(
        lat_fdw_sql,
        lat_heap_sql,
        role=bi_role,
        gucs=lat_gucs,
        ordered=True,
        int_cols=("cnt",),
        context="F8+F9 NOSUPERUSER CROSS JOIN LATERAL PARAM_EXEC",
    )
    oracle.assert_sql_error("SELECT * FROM lamina.tables;", expected_substrings=("permission denied", "superuser"), role=bi_role)


# ---------------------------------------------------------------------------
# 12. F8 + F10: FDW over partitioned table + compact_partition / drop_partition
# ---------------------------------------------------------------------------


@tier(3)
@feature("F8", "F10")
def test_t3_f8_f10_fdw_over_partitioned_table_and_lifecycle(ctx: TestContext) -> None:
    """FDW queries and EXPLAIN pruning immediately reflect compact_partition and drop_partition."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(
        rows_per_month=1200, months=("2024-01", "2024-02", "2024-03", "2024-04"), seed=3112
    )
    by_m: dict[str, list[dict[str, Any]]] = {}
    for r in ds["rows"]:
        by_m.setdefault(r["month_key"], []).append(r)

    init_rows = by_m["2024-01"] + by_m["2024-02"] + by_m["2024-03"]
    tbl = oracle.load_heap_and_lamina(
        table_name="ts_f8_f10",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=init_rows,
        sort_keys=("event_date", "id"),
        create_fdw=True,
    )
    oracle_heap = oracle.load_heap_table(
        "ts_f8_f10_oracle",
        ds["columns_sql"],
        columns=ds["columns"],
        rows=init_rows,
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    ctx.exec_sql(f"SELECT lamina.set_partition_by({sql_literal(tbl['lamina'])}, 'month_key');")

    # Append 2024-04 in 2 batches so compact_partition has multiple parts to merge
    m4 = by_m["2024-04"]
    for idx, chunk in enumerate((m4[:600], m4[600:])):
        st = f"st_f8_f10_{idx}"
        oracle.load_heap_table(st, ds["columns_sql"], columns=ds["columns"], rows=chunk)
        oracle.append_table(st, tbl["lamina"], cleanup="keep")
        ctx.exec_sql(f"INSERT INTO {oracle_heap} SELECT * FROM {sql_ident(st)};")

    fdw_filtered = (
        f"SELECT id, service, latency_ms FROM {sql_ident(tbl['fdw'])} "
        f"WHERE month_key = '2024-03' ORDER BY id"
    )
    heap_filtered = (
        f"SELECT id, service, latency_ms FROM {oracle_heap} "
        f"WHERE month_key = '2024-03' ORDER BY id"
    )
    exp_fdw = _parse_explain_metrics(ctx.explain_sql(fdw_filtered, analyze=True))
    assert exp_fdw.get("parts_pruned", 0) >= 3 or exp_fdw.get("granules_pruned", 0) >= 3, (
        f"Expected partition pruning in FDW EXPLAIN: {exp_fdw!r}"
    )
    oracle.assert_fdw_matches_pg(
        fdw_filtered, heap_filtered, ordered=True, int_cols=("id",), float_cols=("latency_ms",)
    )

    # Compact 2024-04 and drop 2024-01; FDW must immediately reflect both changes
    ctx.exec_sql(f"SELECT lamina.compact_partition({sql_literal(tbl['lamina'])}, '2024-04');")
    ctx.exec_sql(f"SELECT lamina.drop_partition({sql_literal(tbl['lamina'])}, '2024-01');")
    ctx.exec_sql(f"DELETE FROM {oracle_heap} WHERE month_key = '2024-01';")

    parts = {p["partition_key"]: p for p in _list_partitions(ctx, tbl["lamina"])}
    assert "2024-01" not in parts
    assert int(parts["2024-04"]["part_count"]) == 1
    assert int(parts["2024-04"]["row_count"]) == 1200

    oracle.assert_fdw_matches_pg(
        f"SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {sql_ident(tbl['fdw'])} GROUP BY month_key ORDER BY month_key",
        f"SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {oracle_heap} GROUP BY month_key ORDER BY month_key",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat",),
        context="F8+F10 FDW parity after compact & drop partition",
    )

    # Regression: CROSS JOIN LATERAL (PARAM_EXEC text & bigint, EXPLAIN, EXPLAIN ANALYZE, NULL dim)
    sample_id = int(by_m["2024-02"][0]["id"])
    lat_dim = oracle.load_heap_table(
        "lat_dim_f8_f10",
        "mkey text, id_ref bigint",
        columns=("mkey", "id_ref"),
        rows=[
            {"mkey": "2024-02", "id_ref": sample_id},
            {"mkey": "2024-03", "id_ref": -1},
            {"mkey": "9999-99", "id_ref": -999},
            {"mkey": None, "id_ref": None},
        ],
    )
    lat_gucs = {"enable_hashjoin": "off", "enable_mergejoin": "off", "enable_material": "off"}
    txt_lat_fdw = (
        f"SELECT d.mkey, lat.cnt FROM {lat_dim} d "
        f"CROSS JOIN LATERAL (SELECT count(*) AS cnt FROM {sql_ident(tbl['fdw'])} f WHERE f.month_key = d.mkey) lat "
        f"ORDER BY d.mkey NULLS LAST"
    )
    txt_lat_heap = (
        f"SELECT d.mkey, lat.cnt FROM {lat_dim} d "
        f"CROSS JOIN LATERAL (SELECT count(*) AS cnt FROM {oracle_heap} f WHERE f.month_key = d.mkey) lat "
        f"ORDER BY d.mkey NULLS LAST"
    )
    txt_exp = _parse_explain_metrics(ctx.explain_sql(txt_lat_fdw, gucs=lat_gucs))
    assert txt_exp.get("execution_path") == "generic", f"Expected generic on text PARAM_EXEC EXPLAIN: {txt_exp!r}"
    ctx.explain_sql(txt_lat_fdw, analyze=True, gucs=lat_gucs)
    oracle.assert_fdw_matches_pg(
        txt_lat_fdw,
        txt_lat_heap,
        gucs=lat_gucs,
        ordered=True,
        int_cols=("cnt",),
        context="F8+F10 CROSS JOIN LATERAL text PARAM_EXEC",
    )

    id_lat_fdw = (
        f"SELECT d.id_ref, lat.cnt FROM {lat_dim} d "
        f"CROSS JOIN LATERAL (SELECT count(*) AS cnt FROM {sql_ident(tbl['fdw'])} f WHERE f.id = d.id_ref) lat "
        f"ORDER BY d.id_ref NULLS LAST"
    )
    id_lat_heap = (
        f"SELECT d.id_ref, lat.cnt FROM {lat_dim} d "
        f"CROSS JOIN LATERAL (SELECT count(*) AS cnt FROM {oracle_heap} f WHERE f.id = d.id_ref) lat "
        f"ORDER BY d.id_ref NULLS LAST"
    )
    id_exp = _parse_explain_metrics(ctx.explain_sql(id_lat_fdw, gucs=lat_gucs))
    assert id_exp.get("execution_path") == "generic", f"Expected generic on bigint PARAM_EXEC EXPLAIN: {id_exp!r}"
    oracle.assert_fdw_matches_pg(
        id_lat_fdw,
        id_lat_heap,
        gucs=lat_gucs,
        ordered=True,
        int_cols=("id_ref", "cnt"),
        context="F8+F10 CROSS JOIN LATERAL bigint PARAM_EXEC",
    )


# ---------------------------------------------------------------------------
# 13. F10 + F11: Partitioned table + Incremental rollup projection lifecycle
# ---------------------------------------------------------------------------


@tier(3)
@feature("F10", "F11")
def test_t3_f10_f11_partitioned_table_with_incremental_projections(ctx: TestContext) -> None:
    """Partitioned table + rollup projection stay exact through append, compact, truncate, drop, and reconcile."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(
        rows_per_month=800,
        months=("2024-01", "2024-02", "2024-03", "2024-04"),
        seed=3113,
    )
    by_m: dict[str, list[dict[str, Any]]] = {}
    for r in ds["rows"]:
        by_m.setdefault(r["month_key"], []).append(r)

    init_rows = by_m["2024-01"] + by_m["2024-02"] + by_m["2024-03"]
    tbl = oracle.load_heap_and_lamina(
        table_name="ts_f10_f11",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=init_rows,
        sort_keys=("event_date", "id"),
    )
    oracle_heap = oracle.load_heap_table(
        "ts_f10_f11_oracle",
        ds["columns_sql"],
        columns=ds["columns"],
        rows=init_rows,
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    ctx.exec_sql(f"SELECT lamina.set_partition_by({sql_literal(tbl['lamina'])}, 'month_key');")

    proj_sql = (
        f"SELECT service, month_key, count(*) AS cnt, "
        f"sum(latency_ms) AS sum_lat, min(latency_ms) AS min_lat, max(latency_ms) AS max_lat "
        f"FROM {tbl['lamina']} GROUP BY service, month_key"
    )
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(tbl['lamina'])}, 'rollup_part_proj', {sql_literal(proj_sql)});"
    )
    assert int(_list_projections(ctx, tbl["lamina"])[0]["row_count"]) == 12

    q_lam = (
        f"SELECT service, month_key, count(*) AS cnt, "
        f"sum(latency_ms) AS sum_lat, min(latency_ms) AS min_lat, max(latency_ms) AS max_lat "
        f"FROM {tbl['lamina']} GROUP BY service, month_key ORDER BY service, month_key"
    )
    q_heap = (
        f"SELECT service, month_key, count(*) AS cnt, "
        f"sum(latency_ms) AS sum_lat, min(latency_ms) AS min_lat, max(latency_ms) AS max_lat "
        f"FROM {oracle_heap} GROUP BY service, month_key ORDER BY service, month_key"
    )

    # 1. append_table in two batches into both new partition (2024-04) and existing partition (2024-01)
    #    so 2024-01 has 3 parts (1 base !is_appended + 2 is_appended) prior to compaction
    extra_m1 = [
        dict(r, id=r["id"] + 90000, latency_ms=r["latency_ms"] + 3.0)
        for r in by_m["2024-01"][:160]
    ]
    for idx, batch in enumerate((by_m["2024-04"] + extra_m1[:80], extra_m1[80:])):
        st = f"st_f10_f11_ap_{idx}"
        oracle.load_heap_table(st, ds["columns_sql"], columns=ds["columns"], rows=batch)
        oracle.append_table(st, tbl["lamina"], cleanup="keep")
        ctx.exec_sql(f"INSERT INTO {oracle_heap} SELECT * FROM {sql_ident(st)};")
    oracle.assert_lamina_matches_pg(
        q_lam, q_heap, dialect="postgres", ordered=True, int_cols=("cnt",), float_cols=("sum_lat", "min_lat", "max_lat"),
        context="F10+F11 after append_table",
    )

    # 2. compact_partition('2024-01') reduces 3 -> 2 parts (1 base !is_appended + 1 compacted is_appended)
    #    while preserving mixed-provenance isolation and keeping rollup consistent
    ctx.exec_sql(f"SELECT lamina.compact_partition({sql_literal(tbl['lamina'])}, '2024-01');")
    parts_c = {p["partition_key"]: p for p in _list_partitions(ctx, tbl["lamina"])}
    assert int(parts_c["2024-01"]["part_count"]) == 2
    assert int(parts_c["2024-01"]["row_count"]) == 960
    oracle.assert_lamina_matches_pg(
        q_lam, q_heap, dialect="postgres", ordered=True, int_cols=("cnt",), float_cols=("sum_lat", "min_lat", "max_lat"),
        context="F10+F11 after compact_partition",
    )

    # 3. truncate_partition('2024-02') + drop_partition('2024-03')
    ctx.exec_sql(f"SELECT lamina.truncate_partition({sql_literal(tbl['lamina'])}, '2024-02');")
    ctx.exec_sql(f"SELECT lamina.drop_partition({sql_literal(tbl['lamina'])}, '2024-03');")
    ctx.exec_sql(
        f"DELETE FROM {sql_ident(tbl['heap'])} WHERE month_key IN ('2024-02', '2024-03');"
    )
    ctx.exec_sql(
        f"DELETE FROM {oracle_heap} WHERE month_key IN ('2024-02', '2024-03');"
    )
    parts_td = {p["partition_key"]: int(p["row_count"]) for p in _list_partitions(ctx, tbl["lamina"])}
    assert parts_td.get("2024-02", 0) == 0
    assert "2024-03" not in parts_td
    oracle.assert_lamina_matches_pg(
        q_lam, q_heap, dialect="postgres", ordered=True, int_cols=("cnt",), float_cols=("sum_lat", "min_lat", "max_lat"),
        context="F10+F11 after truncate & drop partition",
    )

    # 4. DML UPDATE + reconcile_table rebuilds base partition (2024-01) while preserving appended rows & rollup projection
    ctx.exec_sql(
        f"UPDATE {sql_ident(tbl['heap'])} SET latency_ms = latency_ms * 2.0 "
        f"WHERE month_key = '2024-01' AND service = 'api';"
    )
    ctx.exec_sql(
        f"UPDATE {oracle_heap} SET latency_ms = latency_ms * 2.0 "
        f"WHERE month_key = '2024-01' AND service = 'api' AND id < 90000;"
    )
    ctx.exec_sql(f"SELECT lamina.reconcile_table({sql_literal(tbl['lamina'])});")
    projs_final = _list_projections(ctx, tbl["lamina"])
    assert len(projs_final) == 1 and int(projs_final[0]["row_count"]) == 8
    oracle.assert_lamina_matches_pg(
        q_lam, q_heap, dialect="postgres", ordered=True, int_cols=("cnt",), float_cols=("sum_lat", "min_lat", "max_lat"),
        context="F10+F11 after DML UPDATE + reconcile_table",
    )
