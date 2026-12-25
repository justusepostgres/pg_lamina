"""Tier 4 E2E tests: Real-world multi-step analytical production scenarios."""
from __future__ import annotations

import re
from typing import Any

from . import (
    PgOracle,
    TestContext,
    feature,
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
    assert scanned >= 0 and pruned >= 0
    assert scanned + pruned == total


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


# ---------------------------------------------------------------------------
# Scenario 1: Multi-tenant BI Dashboard (F3, F4, F8, F9)
# ---------------------------------------------------------------------------


@tier(4)
@feature("F3", "F4", "F8", "F9")
def test_t4_s1_multitenant_bi_dashboard_fdw_nonsuperuser_join_window(ctx: TestContext) -> None:
    """NOSUPERUSER BI role runs typed FDW JOIN + RANK() OVER(...) + EXPLAIN matching PgOracle."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=20000, num_users=300, num_products=60, seed=4101)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_s1",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_date", "event_id"),
        create_fdw=True,
    )
    us = oracle.load_heap_and_lamina(
        table_name="us_s1",
        columns_sql=ds["dim_users"]["columns_sql"],
        columns=ds["dim_users"]["columns"],
        rows=ds["dim_users"]["rows"],
        sort_keys=("user_id",),
        create_fdw=True,
    )
    pr = oracle.load_heap_and_lamina(
        table_name="pr_s1",
        columns_sql=ds["dim_products"]["columns_sql"],
        columns=ds["dim_products"]["columns"],
        rows=ds["dim_products"]["rows"],
        sort_keys=("product_id",),
        create_fdw=True,
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")
    ctx.track_foreign_table(us["lamina"], schema_name="public")
    ctx.track_foreign_table(pr["lamina"], schema_name="public")

    bi_dash = ctx.create_role("bi_dash", superuser=False)
    role_rows = ctx.query_pg(
        f"SELECT usesuper FROM pg_user WHERE usename = {sql_literal(bi_dash)}"
    )
    assert role_rows == [{"usesuper": False}]
    _grant_fdw_select(ctx, bi_dash, [ev["fdw"], us["fdw"], pr["fdw"]])

    # Step 1: Verify real PostgreSQL types as BI role
    types = ctx.query_pg(
        f"SELECT pg_typeof(event_id)::text AS eid_t, "
        f"pg_typeof(event_date)::text AS ed_t, "
        f"pg_typeof(amount)::text AS amt_t, "
        f"pg_typeof(code)::text AS code_t "
        f"FROM {sql_ident(ev['fdw'])} WHERE event_id = 1",
        role=bi_dash,
    )
    assert types == [
        {
            "eid_t": "bigint",
            "ed_t": "date",
            "amt_t": "double precision",
            "code_t": "character",
        }
    ]

    # Step 2: BI Dashboard ranked detail query (LEFT JOIN + INNER JOIN + RANK() OVER)
    oracle.assert_fdw_matches_pg(
        f"SELECT e.event_id, u.country, p.category, e.amount, "
        f"rank() OVER (PARTITION BY u.country ORDER BY e.amount DESC NULLS LAST, e.event_id ASC) AS country_rank "
        f"FROM {sql_ident(ev['fdw'])} e "
        f"LEFT JOIN {sql_ident(us['fdw'])} u ON e.user_id = u.user_id "
        f"INNER JOIN {sql_ident(pr['fdw'])} p ON e.product_id = p.product_id "
        f"WHERE e.is_paid AND e.event_id <= 600 "
        f"ORDER BY e.event_id ASC",
        f"SELECT e.event_id, u.country, p.category, e.amount, "
        f"rank() OVER (PARTITION BY u.country ORDER BY e.amount DESC NULLS LAST, e.event_id ASC) AS country_rank "
        f"FROM {sql_ident(ev['heap'])} e "
        f"LEFT JOIN {sql_ident(us['heap'])} u ON e.user_id = u.user_id "
        f"INNER JOIN {sql_ident(pr['heap'])} p ON e.product_id = p.product_id "
        f"WHERE e.is_paid AND e.event_id <= 600 "
        f"ORDER BY e.event_id ASC",
        role=bi_dash,
        ordered=True,
        int_cols=("event_id", "country_rank"),
        float_cols=("amount",),
        context="Scenario 1 BI Dashboard JOIN + RANK()",
    )

    # Step 3: Aggregated revenue breakdown by country and category
    oracle.assert_fdw_matches_pg(
        f"SELECT u.country, p.category, count(*) AS cnt, sum(e.amount) AS total_rev "
        f"FROM {sql_ident(ev['fdw'])} e "
        f"LEFT JOIN {sql_ident(us['fdw'])} u ON e.user_id = u.user_id "
        f"INNER JOIN {sql_ident(pr['fdw'])} p ON e.product_id = p.product_id "
        f"GROUP BY u.country, p.category HAVING count(*) >= 20 "
        f"ORDER BY u.country NULLS LAST, p.category",
        f"SELECT u.country, p.category, count(*) AS cnt, sum(e.amount) AS total_rev "
        f"FROM {sql_ident(ev['heap'])} e "
        f"LEFT JOIN {sql_ident(us['heap'])} u ON e.user_id = u.user_id "
        f"INNER JOIN {sql_ident(pr['heap'])} p ON e.product_id = p.product_id "
        f"GROUP BY u.country, p.category HAVING count(*) >= 20 "
        f"ORDER BY u.country NULLS LAST, p.category",
        role=bi_dash,
        ordered=True,
        int_cols=("cnt",),
        float_cols=("total_rev",),
        context="Scenario 1 BI Dashboard aggregation",
    )

    # Step 4: EXPLAIN (ANALYZE, COSTS OFF) as bi_dash surfaces Foreign Scan & Lamina Path
    exp_lines = ctx.explain_sql(
        f"SELECT e.event_id, e.amount FROM {sql_ident(ev['fdw'])} e "
        f"WHERE e.event_date >= DATE '2024-05-01'",
        role=bi_dash,
        analyze=True,
    )
    exp_metrics = _parse_explain_metrics(exp_lines)
    assert "foreign scan" in exp_metrics["raw"].lower()
    assert exp_metrics.get("execution_path") in ("fast_path", "generic", "metadata_only")
    assert "granules_scanned" in exp_metrics and "granules_pruned" in exp_metrics

    # Step 5: Privileged lamina.* catalog & entrypoints remain denied
    ev_lname = ev["lamina"]
    for denied_sql in (
        "SELECT * FROM lamina.tables;",
        f"SELECT * FROM lamina.query({sql_literal(f'SELECT count(*) FROM {ev_lname}')});",
        f"SELECT * FROM lamina.explain({sql_literal(f'SELECT count(*) FROM {ev_lname}')});",
    ):
        oracle.assert_sql_error(
            denied_sql,
            expected_substrings=("permission denied", "superuser"),
            role=bi_dash,
        )


# ---------------------------------------------------------------------------
# Scenario 2: ClickHouse Telemetry Funnel (F1, F5, F6)
# ---------------------------------------------------------------------------


@tier(4)
@feature("F1", "F5", "F6")
def test_t4_s2_clickhouse_telemetry_funnel_prewhere_totals_explain(ctx: TestContext) -> None:
    """ClickHouse PREWHERE + WITH TOTALS + paginated drilldown + EXPLAIN/profile pruning."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=25000, num_users=250, num_products=50, seed=4102)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_s2",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_date", "event_id"),
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")

    # Step 1: ClickHouse funnel aggregation with PREWHERE + date filter + WITH TOTALS
    funnel_lam = (
        f"SELECT region, "
        f"count() AS cnt, "
        f"uniqExact(user_id) AS uniq_users, "
        f"sum(amount) / count() AS avg_spend "
        f"FROM {ev['lamina']} "
        f"PREWHERE is_paid = true "
        f"WHERE event_date >= DATE '2024-03-01' "
        f"GROUP BY region WITH TOTALS"
    )
    funnel_pg = (
        f"SELECT region, "
        f"count(*) AS cnt, "
        f"count(DISTINCT user_id) AS uniq_users, "
        f"(sum(amount)::double precision / count(*)::double precision) AS avg_spend "
        f"FROM {ev['qualified_heap']} "
        f"WHERE is_paid = true AND event_date >= DATE '2024-03-01' "
        f"GROUP BY GROUPING SETS ((region), ())"
    )
    funnel_rows = oracle.assert_lamina_matches_pg(
        funnel_lam,
        funnel_pg,
        dialect="clickhouse",
        int_cols=("cnt", "uniq_users"),
        float_cols=("avg_spend",),
        context="Scenario 2 ClickHouse funnel WITH TOTALS",
    )
    # 3 named regions + 1 real NULL region + 1 grand totals row = 5 rows (2 rows with region=None)
    assert len([r for r in funnel_rows if r["region"] is None]) == 2

    # Step 2: ClickHouse paginated drilldown (NULLS LAST default + LIMIT offset, count)
    drill_lam = (
        f"SELECT event_id, region, amount "
        f"FROM {ev['lamina']} "
        f"PREWHERE is_paid = true "
        f"ORDER BY amount DESC, event_id ASC "
        f"LIMIT 10, 20"
    )
    drill_pg = (
        f"SELECT event_id, region, amount "
        f"FROM {ev['qualified_heap']} "
        f"WHERE is_paid = true "
        f"ORDER BY amount DESC NULLS LAST, event_id ASC "
        f"LIMIT 20 OFFSET 10"
    )
    drill_rows = oracle.assert_lamina_matches_pg(
        drill_lam,
        drill_pg,
        dialect="clickhouse",
        ordered=True,
        int_cols=("event_id",),
        float_cols=("amount",),
        context="Scenario 2 ClickHouse paginated drilldown",
    )
    assert len(drill_rows) == 20

    # Step 3: lamina.explain and lamina.profile_query confirm generic path + granule pruning
    exp_metrics = _parse_explain_metrics(ctx.explain_lamina(funnel_lam, dialect="clickhouse"))
    prof = ctx.profile_lamina(funnel_lam, dialect="clickhouse")
    prof_stats = _extract_profile_stats(prof)

    assert exp_metrics.get("execution_path") == "generic", f"Got {exp_metrics!r}"
    assert prof_stats.get("execution_path") == "generic", f"Got {prof_stats!r}"
    _assert_granule_invariants(exp_metrics, min_total=4)
    assert exp_metrics["granules_pruned"] > 0, f"Expected date-sorted pruning: {exp_metrics!r}"
    assert prof_stats["granules_scanned"] == exp_metrics["granules_scanned"]
    assert prof_stats["granules_pruned"] == exp_metrics["granules_pruned"]
    assert prof_stats["granules_total"] == exp_metrics["granules_total"]


# ---------------------------------------------------------------------------
# Scenario 3: Memory-Bounded Ad-Hoc Star-Schema Reporting (F3, F6, F7)
# ---------------------------------------------------------------------------


@tier(4)
@feature("F3", "F6", "F7")
def test_t4_s3_memory_bounded_adhoc_star_schema_reporting(ctx: TestContext) -> None:
    """Sorted Top-K succeeds under tight 4 MB cap while oversized JOIN/unbounded queries reject cleanly."""
    oracle = PgOracle(ctx)
    pad = "p" * 230
    fact_rows = [
        {
            "event_id": i,
            "user_id": 1 + (i % 500),
            "amount": float((i * 43) % 9973) + 0.5,
            "payload": f"evt_{i:06d}_{pad}",
        }
        for i in range(1, 30001)
    ]
    user_rows = [
        {"user_id": u, "country": ("US", "DE", "JP", "GB")[u % 4], "tier": ("free", "pro")[u % 2]}
        for u in range(1, 501)
    ]

    ev = oracle.load_heap_and_lamina(
        table_name="ev_s3",
        columns_sql="event_id bigint, user_id bigint, amount double precision, payload text",
        columns=("event_id", "user_id", "amount", "payload"),
        rows=fact_rows,
        sort_keys=("event_id",),
    )
    us = oracle.load_heap_and_lamina(
        table_name="us_s3",
        columns_sql="user_id bigint, country text, tier text",
        columns=("user_id", "country", "tier"),
        rows=user_rows,
        sort_keys=("user_id",),
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")
    ctx.track_foreign_table(us["lamina"], schema_name="public")

    topk_lam = (
        f"SELECT e.event_id, u.country, u.tier, (e.amount * 1.1) AS adj_amt "
        f"FROM {ev['lamina']} e "
        f"INNER JOIN {us['lamina']} u ON e.user_id = u.user_id "
        f"ORDER BY adj_amt DESC NULLS LAST, e.event_id ASC "
        f"LIMIT 15"
    )
    topk_pg = (
        f"SELECT e.event_id, u.country, u.tier, (e.amount * 1.1) AS adj_amt "
        f"FROM {ev['qualified_heap']} e "
        f"INNER JOIN {us['qualified_heap']} u ON e.user_id = u.user_id "
        f"ORDER BY adj_amt DESC NULLS LAST, e.event_id ASC "
        f"LIMIT 15"
    )

    # Step 1: lamina.explain verifies generic path & granule telemetry
    exp_metrics = _parse_explain_metrics(ctx.explain_lamina(topk_lam, dialect="postgres"))
    assert exp_metrics.get("execution_path") == "generic"
    _assert_granule_invariants(exp_metrics, min_total=4)

    # Step 2: Sorted Top-K succeeds under tight 4 MB cap with 1 worker
    oracle.assert_lamina_matches_pg(
        topk_lam,
        topk_pg,
        dialect="postgres",
        gucs={"lamina.generic_max_memory_mb": 4, "lamina.query_workers": 1},
        ordered=True,
        int_cols=("event_id",),
        float_cols=("adj_amt",),
        context="Scenario 3 tight-memory joined Top-K",
    )

    # Step 3: Unbounded wide query (MAX_RESULT_ROWS) & memory-heavy GROUP BY / JOIN reject cleanly
    oracle.assert_sql_error(
        f"SELECT event_id, (amount + 1.0) AS adj FROM {ev['lamina']}",
        expected_substrings=("exceed", "10000", "limit"),
        via_lamina=True,
        dialect="postgres",
    )
    oracle.assert_sql_error(
        f"SELECT event_id, payload, count(*) AS cnt FROM {ev['lamina']} "
        f"GROUP BY event_id, payload HAVING count(*) > 999",
        expected_substrings=("memory", "budget", "exceed", "limit"),
        via_lamina=True,
        dialect="postgres",
        gucs={"lamina.generic_max_memory_mb": 1},
    )
    oracle.assert_sql_error(
        f"SELECT count(*) AS cnt FROM {ev['lamina']} a "
        f"INNER JOIN {ev['lamina']} b ON a.event_id = b.event_id "
        f"WHERE length(a.payload) > 0 AND length(b.payload) > 0",
        expected_substrings=("memory", "budget", "exceed", "limit"),
        via_lamina=True,
        dialect="postgres",
        gucs={"lamina.generic_max_memory_mb": 1},
    )

    # Step 4: Background workers survive & recovery query succeeds under default 256 MB budget
    ctx.cluster.wait_for_bgworkers(5.0)
    oracle.assert_lamina_matches_pg(
        topk_lam,
        topk_pg,
        dialect="postgres",
        ordered=True,
        int_cols=("event_id",),
        float_cols=("adj_amt",),
        context="Scenario 3 post-rejection recovery query",
    )


# ---------------------------------------------------------------------------
# Scenario 4: Partitioned Time-Series Ingestion, Pruning & Lifecycle (F2, F6, F10)
# ---------------------------------------------------------------------------


@tier(4)
@feature("F2", "F6", "F10")
def test_t4_s4_partitioned_timeseries_ingest_pruning_lifecycle(ctx: TestContext) -> None:
    """Multi-month Parquet ingest -> set_partition_by -> append -> EXPLAIN pruning -> compact/truncate/detach/drop."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(rows_per_month=4500, seed=4104)
    by_m: dict[str, list[dict[str, Any]]] = {}
    for r in ds["rows"]:
        by_m.setdefault(r["month_key"], []).append(r)

    # Step 1: Write 2024-01..2024-04 to Parquet, ingest_parquet (18,000 rows), set_partition_by
    pq_dir = ctx.make_tmp_dir("pq_s4")
    init_months = ("2024-01", "2024-02", "2024-03", "2024-04")
    for ym in init_months:
        m_rows = by_m[ym]
        write_parquet_file(
            pq_dir / f"{ym}.parquet",
            [
                ("id", "i64", [r["id"] for r in m_rows]),
                ("event_date", "date", [r["event_date"] for r in m_rows]),
                ("event_time", "timestamp", [r["event_time"] for r in m_rows]),
                ("month_key", "utf8", [r["month_key"] for r in m_rows]),
                ("service", "utf8", [r["service"] for r in m_rows]),
                ("status_code", "i32", [r["status_code"] for r in m_rows]),
                ("latency_ms", "f64", [r["latency_ms"] for r in m_rows]),
            ],
        )

    lname = ctx.new_lamina_name("ts_s4")
    ctx.track_foreign_table(lname, schema_name="public")
    assert oracle.ingest_parquet(pq_dir, lname, sort_keys=("event_date", "id")) == 18000
    ctx.exec_sql(f"SELECT lamina.set_partition_by({sql_literal(lname)}, 'month_key');")
    assert len(_list_partitions(ctx, lname)) == 4

    # Step 2: Append 2024-05 in 3 chunks (to test compact_partition) + 2024-06, plus PG oracle heap
    m5 = by_m["2024-05"]
    for idx, chunk in enumerate((m5[:1500], m5[1500:3000], m5[3000:])):
        st = f"st_s4_m5_{idx}"
        oracle.load_heap_table(st, ds["columns_sql"], columns=ds["columns"], rows=chunk)
        oracle.append_table(st, lname, cleanup="keep")

    oracle.load_heap_table("st_s4_m6", ds["columns_sql"], columns=ds["columns"], rows=by_m["2024-06"])
    oracle.append_table("st_s4_m6", lname, cleanup="keep")

    oracle.load_heap_table("ts_s4_oracle", ds["columns_sql"], columns=ds["columns"], rows=ds["rows"])

    # Step 3: EXPLAIN pruning on single-month filter
    lam_m3 = (
        f"SELECT service, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {lname} WHERE month_key = '2024-03' GROUP BY service ORDER BY service"
    )
    pg_m3 = (
        "SELECT service, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        "FROM ts_s4_oracle WHERE month_key = '2024-03' GROUP BY service ORDER BY service"
    )
    exp = _parse_explain_metrics(ctx.explain_lamina(lam_m3, dialect="postgres"))
    _assert_granule_invariants(exp, min_total=6)
    assert exp.get("parts_pruned", 0) >= 5 or exp["granules_pruned"] >= 5, f"Got {exp!r}"
    assert exp["granules_scanned"] < exp["granules_total"]
    oracle.assert_lamina_matches_pg(
        lam_m3, pg_m3, dialect="postgres", ordered=True, int_cols=("cnt",), float_cols=("sum_lat",)
    )

    # Step 4: compact_partition, truncate_partition, detach_partition, drop_partition
    ctx.exec_sql(f"SELECT lamina.compact_partition({sql_literal(lname)}, '2024-05');")
    ctx.exec_sql(f"SELECT lamina.truncate_partition({sql_literal(lname)}, '2024-01');")
    ctx.exec_sql(f"SELECT lamina.detach_partition({sql_literal(lname)}, '2024-02');")
    ctx.exec_sql(f"SELECT lamina.drop_partition({sql_literal(lname)}, '2024-06');")

    parts = {p["partition_key"]: p for p in _list_partitions(ctx, lname)}
    assert int(parts["2024-05"]["part_count"]) == 1 and int(parts["2024-05"]["row_count"]) == 4500
    assert int(parts.get("2024-01", {"row_count": 0})["row_count"]) == 0
    assert "2024-02" not in parts and "2024-06" not in parts

    ctx.exec_sql("DELETE FROM ts_s4_oracle WHERE month_key IN ('2024-01', '2024-02', '2024-06');")
    oracle.assert_lamina_matches_pg(
        f"SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {lname} GROUP BY month_key ORDER BY month_key",
        "SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        "FROM ts_s4_oracle GROUP BY month_key ORDER BY month_key",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat",),
        context="Scenario 4 post-lifecycle parity",
    )


# ---------------------------------------------------------------------------
# Scenario 5: Incremental Materialized Rollup Acceleration Across Appends (F2, F6, F11)
# ---------------------------------------------------------------------------


@tier(4)
@feature("F2", "F6", "F11")
def test_t4_s5_incremental_rollup_acceleration_streaming_appends(ctx: TestContext) -> None:
    """Rollup projection stays consistent and accelerates queries across append_table, INSERT, UPDATE/DELETE, and refresh."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(rows_per_month=4500, seed=4105)
    by_m: dict[str, list[dict[str, Any]]] = {}
    for r in ds["rows"]:
        by_m.setdefault(r["month_key"], []).append(r)

    init_rows = [r for m in ("2024-01", "2024-02", "2024-03", "2024-04") for r in by_m[m]]
    tbl = oracle.load_heap_and_lamina(
        table_name="ts_s5",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=init_rows,
        sort_keys=("id",),
    )
    oracle_heap = oracle.load_heap_table(
        "ts_s5_oracle",
        ds["columns_sql"],
        columns=ds["columns"],
        rows=init_rows,
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")

    proj_sql = (
        f"SELECT service, month_key, count(*) AS cnt, "
        f"sum(latency_ms) AS sum_lat, min(latency_ms) AS min_lat, max(latency_ms) AS max_lat "
        f"FROM {tbl['lamina']} GROUP BY service, month_key"
    )
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(tbl['lamina'])}, 'rollup_svc_mo', {sql_literal(proj_sql)});"
    )
    assert int(_list_projections(ctx, tbl["lamina"])[0]["row_count"]) == 16

    # Step 2: Stream 2024-05 via append_table, and 2024-06 via INSERT into source heap + reconcile_table
    oracle.load_heap_table("st_s5_m5", ds["columns_sql"], columns=ds["columns"], rows=by_m["2024-05"])
    oracle.append_table("st_s5_m5", tbl["lamina"], cleanup="keep")
    ctx.exec_sql(f"INSERT INTO {oracle_heap} SELECT * FROM st_s5_m5;")

    oracle.load_heap_table("st_s5_m6", ds["columns_sql"], columns=ds["columns"], rows=by_m["2024-06"])
    ctx.exec_sql(f"INSERT INTO {sql_ident(tbl['heap'])} SELECT * FROM st_s5_m6;")
    ctx.exec_sql(f"INSERT INTO {oracle_heap} SELECT * FROM st_s5_m6;")
    ctx.exec_sql(f"SELECT lamina.reconcile_table({sql_literal(tbl['lamina'])});")

    projs = _list_projections(ctx, tbl["lamina"])
    assert len(projs) == 1 and int(projs[0]["row_count"]) == 24

    # Step 3: Verify EXPLAIN/profile acceleration and exact PgOracle parity
    q_lam = (
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat, "
        f"min(latency_ms) AS min_lat, max(latency_ms) AS max_lat "
        f"FROM {tbl['lamina']} GROUP BY service, month_key ORDER BY service, month_key"
    )
    q_heap = (
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat, "
        f"min(latency_ms) AS min_lat, max(latency_ms) AS max_lat "
        f"FROM {oracle_heap} GROUP BY service, month_key ORDER BY service, month_key"
    )
    exp = _parse_explain_metrics(ctx.explain_lamina(q_lam, dialect="postgres"))
    prof = ctx.profile_lamina(q_lam, dialect="postgres")
    prof_stats = _extract_profile_stats(prof)
    uses_proj = (
        "rollup_svc_mo" in exp["raw"].lower()
        or "projection" in exp["raw"].lower()
        or exp.get("granules_scanned", 99) <= 1
        or prof_stats.get("granules_scanned", 99) <= 1
    )
    assert uses_proj, f"Expected projection acceleration: exp={exp!r}, prof={prof!r}"
    oracle.assert_lamina_matches_pg(
        q_lam,
        q_heap,
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat", "min_lat", "max_lat"),
        context="Scenario 5 rollup after streaming append + reconcile",
    )

    # Step 4: UPDATE + DELETE -> reconcile_table (atomic rebuild) + refresh_projection
    ctx.exec_sql(
        f"UPDATE {sql_ident(tbl['heap'])} SET latency_ms = latency_ms + 10.0 "
        f"WHERE month_key = '2024-03' AND service = 'api';"
    )
    ctx.exec_sql(
        f"UPDATE {oracle_heap} SET latency_ms = latency_ms + 10.0 "
        f"WHERE month_key = '2024-03' AND service = 'api';"
    )
    ctx.exec_sql(f"DELETE FROM {sql_ident(tbl['heap'])} WHERE month_key = '2024-02' AND service = 'worker';")
    ctx.exec_sql(f"DELETE FROM {oracle_heap} WHERE month_key = '2024-02' AND service = 'worker';")
    ctx.exec_sql(f"SELECT lamina.reconcile_table({sql_literal(tbl['lamina'])});")
    ctx.exec_sql(f"SELECT lamina.refresh_projection({sql_literal(tbl['lamina'])}, 'rollup_svc_mo');")

    projs_after = _list_projections(ctx, tbl["lamina"])
    assert len(projs_after) == 1 and int(projs_after[0]["row_count"]) == 23
    oracle.assert_lamina_matches_pg(
        q_lam,
        q_heap,
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat", "min_lat", "max_lat"),
        context="Scenario 5 rollup after UPDATE/DELETE + reconcile + refresh",
    )


# ---------------------------------------------------------------------------
# Scenario 6: Mixed-Workload End-to-End Lifecycle (F3, F5, F8, F9, F10, F11)
# ---------------------------------------------------------------------------


@tier(4)
@feature("F3", "F5", "F8", "F9", "F10", "F11")
def test_t4_s6_mixed_workload_e2e_lifecycle_ingest_to_drop(ctx: TestContext) -> None:
    """Full lifecycle: ingest_parquet -> partition -> projection -> NOSUPERUSER FDW JOIN+ROLLUP -> drop -> cascade."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(
        rows_per_month=4500,
        months=("2024-01", "2024-02", "2024-03", "2024-04", "2024-05"),
        seed=4106,
    )
    by_m: dict[str, list[dict[str, Any]]] = {}
    for r in ds["rows"]:
        by_m.setdefault(r["month_key"], []).append(r)

    init_rows = [r for m in ("2024-01", "2024-02", "2024-03", "2024-04") for r in by_m[m]]
    pq_dir = ctx.make_tmp_dir("pq_s6")
    write_parquet_file(
        pq_dir / "facts.parquet",
        [
            ("id", "i64", [r["id"] for r in init_rows]),
            ("event_date", "date", [r["event_date"] for r in init_rows]),
            ("event_time", "timestamp", [r["event_time"] for r in init_rows]),
            ("month_key", "utf8", [r["month_key"] for r in init_rows]),
            ("service", "utf8", [r["service"] for r in init_rows]),
            ("status_code", "i32", [r["status_code"] for r in init_rows]),
            ("latency_ms", "f64", [r["latency_ms"] for r in init_rows]),
        ],
    )

    facts_lam = ctx.new_lamina_name("facts_s6")
    ctx.track_foreign_table(facts_lam, schema_name="public")
    assert oracle.ingest_parquet(pq_dir / "facts.parquet", facts_lam, sort_keys=("event_date", "id")) == 18000

    # Partition + Rollup Projection + Foreign Table
    ctx.exec_sql(f"SELECT lamina.set_partition_by({sql_literal(facts_lam)}, 'month_key');")
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(facts_lam)}, 'rollup_svc_mo', "
        f"{sql_literal(f'SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat FROM {facts_lam} GROUP BY service, month_key')});"
    )
    ft_facts = oracle.create_foreign_table(facts_lam, "ft_facts_s6", schema=ctx.schema_name)

    # Matching heap oracle for facts
    oracle.load_heap_table("facts_s6_heap", ds["columns_sql"], columns=ds["columns"], rows=init_rows)

    # Dimension table for service -> team mapping (note 'worker' omitted intentionally for LEFT JOIN NULLs)
    dim = oracle.load_heap_and_lamina(
        table_name="dim_services_s6",
        columns_sql="service text, team text, sla_tier text",
        columns=("service", "team", "sla_tier"),
        rows=[
            {"service": "api", "team": "core", "sla_tier": "p0"},
            {"service": "ingest", "team": "data", "sla_tier": "p1"},
            {"service": "query", "team": "analytics", "sla_tier": "p0"},
        ],
        sort_keys=("service",),
        create_fdw=True,
    )
    ctx.track_foreign_table(dim["lamina"], schema_name="public")

    # Step 2: Create NOSUPERUSER bi_exec and grant FDW SELECT
    bi_exec = ctx.create_role("bi_exec", superuser=False)
    _grant_fdw_select(ctx, bi_exec, [ft_facts, dim["fdw"]])

    # Step 3: Native lamina.query AND NOSUPERUSER FDW LEFT JOIN + GROUP BY ROLLUP match PG oracle
    oracle.assert_lamina_matches_pg(
        f"SELECT f.month_key AS month_key, d.team AS team, "
        f"count(*) AS cnt, sum(f.latency_ms) AS sum_lat "
        f"FROM {facts_lam} f "
        f"LEFT JOIN {dim['lamina']} d ON f.service = d.service "
        f"GROUP BY ROLLUP(f.month_key, d.team) "
        f"ORDER BY f.month_key ASC NULLS LAST, d.team ASC NULLS LAST, cnt ASC",
        f"SELECT f.month_key AS month_key, d.team AS team, "
        f"count(*) AS cnt, sum(f.latency_ms) AS sum_lat "
        f"FROM facts_s6_heap f "
        f"LEFT JOIN {sql_ident(dim['heap'])} d ON f.service = d.service "
        f"GROUP BY ROLLUP(f.month_key, d.team) "
        f"ORDER BY f.month_key ASC NULLS LAST, d.team ASC NULLS LAST, cnt ASC",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat",),
        context="Scenario 6 lamina.query LEFT JOIN + ROLLUP",
    )

    fdw_rollup = (
        f"SELECT f.month_key, d.team, count(*) AS cnt, sum(f.latency_ms) AS sum_lat "
        f"FROM {sql_ident(ft_facts)} f "
        f"LEFT JOIN {sql_ident(dim['fdw'])} d ON f.service = d.service "
        f"GROUP BY ROLLUP(f.month_key, d.team) "
        f"ORDER BY f.month_key ASC NULLS LAST, d.team ASC NULLS LAST, cnt ASC"
    )
    heap_rollup = (
        f"SELECT f.month_key, d.team, count(*) AS cnt, sum(f.latency_ms) AS sum_lat "
        f"FROM facts_s6_heap f "
        f"LEFT JOIN {sql_ident(dim['heap'])} d ON f.service = d.service "
        f"GROUP BY ROLLUP(f.month_key, d.team) "
        f"ORDER BY f.month_key ASC NULLS LAST, d.team ASC NULLS LAST, cnt ASC"
    )
    oracle.assert_fdw_matches_pg(
        fdw_rollup,
        heap_rollup,
        role=bi_exec,
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat",),
        context="Scenario 6 bi_exec FDW LEFT JOIN + ROLLUP (initial)",
    )

    # Step 4: Append 2024-05 + drop_partition('2024-01') -> verify projection & bi_exec FDW report
    oracle.load_heap_table("st_s6_m5", ds["columns_sql"], columns=ds["columns"], rows=by_m["2024-05"])
    oracle.append_table("st_s6_m5", facts_lam, cleanup="keep")
    ctx.exec_sql("INSERT INTO facts_s6_heap SELECT * FROM st_s6_m5;")

    ctx.exec_sql(f"SELECT lamina.drop_partition({sql_literal(facts_lam)}, '2024-01');")
    ctx.exec_sql("DELETE FROM facts_s6_heap WHERE month_key = '2024-01';")

    parts_after = {p["partition_key"]: int(p["row_count"]) for p in _list_partitions(ctx, facts_lam)}
    assert "2024-01" not in parts_after and parts_after.get("2024-05") == 4500
    projs_pre = _list_projections(ctx, facts_lam)
    assert len(projs_pre) == 1, f"Expected 1 projection after drop_partition: {projs_pre!r}"
    ctx.exec_sql(f"SELECT lamina.refresh_projection({sql_literal(facts_lam)}, 'rollup_svc_mo');")
    projs_post = _list_projections(ctx, facts_lam)
    assert len(projs_post) == 1 and int(projs_post[0]["row_count"]) == 16, (
        f"Expected 16 rollup rows after refresh_projection: {projs_post!r}"
    )
    status_l = str(projs_post[0]["status"]).lower()
    assert status_l in ("active", "ready", "ok") or (
        bool(status_l)
        and "need" not in status_l
        and "rebuild" not in status_l
        and "err" not in status_l
        and "fail" not in status_l
        and "stale" not in status_l
    ), f"Expected healthy projection status after refresh_projection, got: {projs_post[0]!r}"

    oracle.assert_fdw_matches_pg(
        fdw_rollup,
        heap_rollup,
        role=bi_exec,
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat",),
        context="Scenario 6 bi_exec FDW LEFT JOIN + ROLLUP (post append & drop_partition)",
    )

    # Step 5: drop_projection -> FDW report still accurate; delete from lamina.tables -> 0 orphan projections
    ctx.exec_sql(f"SELECT lamina.drop_projection({sql_literal(facts_lam)}, 'rollup_svc_mo');")
    assert _list_projections(ctx, facts_lam) == []
    oracle.assert_fdw_matches_pg(
        fdw_rollup,
        heap_rollup,
        role=bi_exec,
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat",),
        context="Scenario 6 bi_exec FDW LEFT JOIN + ROLLUP (post drop_projection)",
    )

    # Re-create a projection to explicitly verify cascade cleanup when deleting from lamina.tables
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(facts_lam)}, 'rollup_cascade_chk', "
        f"{sql_literal(f'SELECT service, count(*) AS cnt FROM {facts_lam} GROUP BY service')});"
    )
    tid = int(
        ctx.query_pg(f"SELECT id FROM lamina.tables WHERE name = {sql_literal(facts_lam)}")[0]["id"]
    )
    ctx.exec_sql(f"DELETE FROM lamina.tables WHERE id = {tid};")

    proj_cols = {
        r["column_name"]
        for r in ctx.query_pg(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = 'lamina' AND table_name = 'projections'"
        )
    }
    if "table_id" in proj_cols:
        orphans = ctx.query_pg(
            f"SELECT count(*) AS cnt FROM lamina.projections WHERE table_id = {tid}"
        )
    elif "table_name" in proj_cols:
        orphans = ctx.query_pg(
            f"SELECT count(*) AS cnt FROM lamina.projections WHERE table_name = {sql_literal(facts_lam)}"
        )
    else:
        orphans = ctx.query_pg("SELECT count(*) AS cnt FROM lamina.projections")
    assert int(orphans[0]["cnt"]) == 0, f"Orphan rows left in lamina.projections: {orphans!r}"
