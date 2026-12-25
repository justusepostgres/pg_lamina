"""Tier 1 & Tier 2 E2E tests for Feature F11: Incremental Rollups & Projections."""
from __future__ import annotations

import re
from typing import Any

from . import (
    PgOracle,
    TestContext,
    feature,
    generate_partitioned_timeseries_dataset,
    sql_ident,
    sql_literal,
    tier,
    write_parquet_file,
)


_GRANULES_SCANNED_RE = re.compile(r"granules\s*scanned\s*:\s*(\d+)", re.IGNORECASE)
_GRANULES_PRUNED_RE = re.compile(r"granules\s*pruned\s*:\s*(\d+)", re.IGNORECASE)
_GRANULES_TOTAL_RE = re.compile(r"granules\s*total\s*:\s*(\d+)", re.IGNORECASE)


def _list_projections(ctx: TestContext, lamina_name: str) -> list[dict[str, Any]]:
    return ctx.query_pg(
        f"SELECT name, kind, query_sql, sort_keys, row_count, status "
        f"FROM lamina.list_projections({sql_literal(lamina_name)}) "
        f"ORDER BY name"
    )


def _parse_explain_counts(lines: list[str]) -> dict[str, Any]:
    joined = "\n".join(lines)
    out: dict[str, Any] = {"raw": joined}
    for key, regex in (
        ("granules_scanned", _GRANULES_SCANNED_RE),
        ("granules_pruned", _GRANULES_PRUNED_RE),
        ("granules_total", _GRANULES_TOTAL_RE),
    ):
        m = regex.search(joined)
        if m:
            out[key] = int(m.group(1))
    return out


# ---------------------------------------------------------------------------
# Tier 1 — Core Happy Paths (6 tests)
# ---------------------------------------------------------------------------


@tier(1)
@feature("F11", "F6")
def test_f11_t1_create_rollup_projection_and_acceleration(ctx: TestContext) -> None:
    """create_projection builds a materialized rollup and accelerates matching GROUP BY queries."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(rows_per_month=4500, seed=1101)
    tbl = oracle.load_heap_and_lamina(
        table_name="ts_proj_rollup",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"],
        sort_keys=("id",),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")

    proj_sql = (
        f"SELECT service, month_key, count(*) AS cnt, "
        f"sum(latency_ms) AS sum_lat, min(latency_ms) AS min_lat, max(latency_ms) AS max_lat "
        f"FROM {tbl['lamina']} GROUP BY service, month_key"
    )
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(tbl['lamina'])}, "
        f"'rollup_svc_month', {sql_literal(proj_sql)});"
    )

    projs = _list_projections(ctx, tbl["lamina"])
    assert len(projs) == 1, f"Expected 1 projection, got: {projs!r}"
    p = projs[0]
    assert p["name"] == "rollup_svc_month"
    assert int(p["row_count"]) == 24, f"Expected 4 services * 6 months = 24 rollup rows: {p!r}"
    assert "err" not in str(p["status"]).lower() and "fail" not in str(p["status"]).lower()

    lamina_q = (
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat, "
        f"min(latency_ms) AS min_lat, max(latency_ms) AS max_lat "
        f"FROM {tbl['lamina']} GROUP BY service, month_key ORDER BY service, month_key"
    )
    heap_q = (
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat, "
        f"min(latency_ms) AS min_lat, max(latency_ms) AS max_lat "
        f"FROM {tbl['heap']} GROUP BY service, month_key ORDER BY service, month_key"
    )
    oracle.assert_lamina_matches_pg(
        lamina_q,
        heap_q,
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat", "min_lat", "max_lat"),
    )

    exp = _parse_explain_counts(ctx.explain_lamina(lamina_q, dialect="postgres"))
    prof = ctx.profile_lamina(lamina_q, dialect="postgres")
    # Either explain/profile names the projection or scans <= 1 rollup granule (vs 4 base granules)
    uses_proj_hint = "rollup_svc_month" in exp["raw"].lower() or "projection" in exp["raw"].lower()
    reduced_scan = exp.get("granules_scanned", 99) <= 1 or int(prof.get("granules_scanned", 99)) <= 1
    assert uses_proj_hint or reduced_scan, (
        f"Expected projection acceleration in explain/profile, got explain={exp!r}, profile={prof!r}"
    )


@tier(1)
@feature("F11", "F6")
def test_f11_t1_create_sorting_projection_different_order(ctx: TestContext) -> None:
    """Sorting projection with alternate sort_keys enables granule pruning on non-base filters."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(rows_per_month=4500, seed=1102)
    tbl = oracle.load_heap_and_lamina(
        table_name="ts_proj_sort",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"],
        sort_keys=("id",),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")

    proj_sql = f"SELECT id, service, event_date, latency_ms FROM {tbl['lamina']}"
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(tbl['lamina'])}, "
        f"'by_service_date', {sql_literal(proj_sql)}, ARRAY['service', 'event_date']);"
    )

    projs = _list_projections(ctx, tbl["lamina"])
    assert len(projs) == 1
    assert projs[0]["name"] == "by_service_date"
    assert int(projs[0]["row_count"]) == 27000

    lamina_q = (
        f"SELECT id, latency_ms FROM {tbl['lamina']} "
        f"WHERE service = 'api' AND event_date >= DATE '2024-05-01' ORDER BY id"
    )
    heap_q = (
        f"SELECT id, latency_ms FROM {tbl['heap']} "
        f"WHERE service = 'api' AND event_date >= DATE '2024-05-01' ORDER BY id"
    )
    oracle.assert_lamina_matches_pg(
        lamina_q,
        heap_q,
        dialect="postgres",
        ordered=True,
        int_cols=("id",),
        float_cols=("latency_ms",),
    )

    exp = _parse_explain_counts(ctx.explain_lamina(lamina_q, dialect="postgres"))
    assert exp.get("granules_pruned", 0) > 0 or "by_service_date" in exp["raw"].lower(), (
        f"Expected granule pruning or projection usage in explain: {exp!r}"
    )

    # Filter on service alone: spans all 4 granules in the id-sorted base table
    # (granules_pruned == 0 on base), so pruning proves by_service_date is used.
    lamina_svc_q = f"SELECT id, latency_ms FROM {tbl['lamina']} WHERE service = 'api' ORDER BY id"
    heap_svc_q = f"SELECT id, latency_ms FROM {tbl['heap']} WHERE service = 'api' ORDER BY id"
    oracle.assert_lamina_matches_pg(
        lamina_svc_q,
        heap_svc_q,
        dialect="postgres",
        ordered=True,
        int_cols=("id",),
        float_cols=("latency_ms",),
    )
    exp_svc = _parse_explain_counts(ctx.explain_lamina(lamina_svc_q, dialect="postgres"))
    assert exp_svc.get("granules_pruned", 0) > 0 or "by_service_date" in exp_svc["raw"].lower(), (
        f"Expected sorting projection pruning on WHERE service = 'api': {exp_svc!r}"
    )


@tier(1)
@feature("F11")
def test_f11_t1_projection_incremental_append_table(ctx: TestContext) -> None:
    """Rollup projection stays accurate incrementally across append_table (existing & new groups)."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(
        rows_per_month=1000,
        months=("2024-01", "2024-02", "2024-03", "2024-04", "2024-05"),
        seed=1103,
    )
    base_rows = [r for r in ds["rows"] if r["month_key"] in ("2024-01", "2024-02", "2024-03", "2024-04")]
    # Append mix of new group ('2024-05') and additional rows for existing group ('2024-01')
    extra_m1 = [
        dict(r, id=r["id"] + 100000, latency_ms=r["latency_ms"] + 5.0)
        for r in ds["rows"]
        if r["month_key"] == "2024-01"
    ][:200]
    append_rows = [r for r in ds["rows"] if r["month_key"] == "2024-05"] + extra_m1

    tbl = oracle.load_heap_and_lamina(
        table_name="ts_proj_inc",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=base_rows,
        sort_keys=("id",),
    )
    oracle.load_heap_table(
        "ts_proj_inc_oracle",
        ds["columns_sql"],
        columns=ds["columns"],
        rows=base_rows,
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    proj_sql = (
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['lamina']} GROUP BY service, month_key"
    )
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(tbl['lamina'])}, "
        f"'rollup_inc', {sql_literal(proj_sql)});"
    )

    oracle.load_heap_table("stage_inc", ds["columns_sql"], columns=ds["columns"], rows=append_rows)
    oracle.append_table("stage_inc", tbl["lamina"], cleanup="keep")
    ctx.exec_sql("INSERT INTO ts_proj_inc_oracle SELECT * FROM stage_inc;")

    projs = _list_projections(ctx, tbl["lamina"])
    assert int(projs[0]["row_count"]) == 20, f"Expected 4 services * 5 months = 20 groups: {projs!r}"

    oracle.assert_lamina_matches_pg(
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['lamina']} GROUP BY service, month_key ORDER BY service, month_key",
        "SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        "FROM ts_proj_inc_oracle GROUP BY service, month_key ORDER BY service, month_key",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat",),
    )


@tier(1)
@feature("F11")
def test_f11_t1_projection_consistent_across_dml_reconcile(ctx: TestContext) -> None:
    """Rollup projection stays consistent through INSERT+reconcile and UPDATE/DELETE+reconcile."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(
        rows_per_month=500, months=("2024-01", "2024-02", "2024-03"), seed=1104
    )
    tbl = oracle.load_heap_and_lamina(
        table_name="ts_proj_dml",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"],
        sort_keys=("id",),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    proj_sql = (
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat, "
        f"min(latency_ms) AS min_lat, max(latency_ms) AS max_lat "
        f"FROM {tbl['lamina']} GROUP BY service, month_key"
    )
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(tbl['lamina'])}, "
        f"'rollup_dml', {sql_literal(proj_sql)});"
    )

    # 1. Incremental INSERT + reconcile_table
    ctx.exec_sql(
        f"INSERT INTO {sql_ident(tbl['heap'])} "
        f"VALUES (90001, DATE '2024-04-01', TIMESTAMP '2024-04-01 01:00:00', '2024-04', 'api', 200, 42.5), "
        f"       (90002, DATE '2024-01-15', TIMESTAMP '2024-01-15 02:00:00', '2024-01', 'worker', 500, 99.5);"
    )
    ctx.exec_sql(f"SELECT lamina.reconcile_table({sql_literal(tbl['lamina'])});")

    oracle.assert_lamina_matches_pg(
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat, "
        f"min(latency_ms) AS min_lat, max(latency_ms) AS max_lat "
        f"FROM {tbl['lamina']} GROUP BY service, month_key ORDER BY service, month_key",
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat, "
        f"min(latency_ms) AS min_lat, max(latency_ms) AS max_lat "
        f"FROM {tbl['heap']} GROUP BY service, month_key ORDER BY service, month_key",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat", "min_lat", "max_lat"),
    )

    # 2. UPDATE & DELETE (triggers needs_rebuild atomic rebuild on reconcile_table)
    ctx.exec_sql(
        f"UPDATE {sql_ident(tbl['heap'])} SET latency_ms = latency_ms * 1.5 "
        f"WHERE service = 'ingest' AND month_key = '2024-02';"
    )
    ctx.exec_sql(f"DELETE FROM {sql_ident(tbl['heap'])} WHERE service = 'query';")
    ctx.exec_sql(f"SELECT lamina.reconcile_table({sql_literal(tbl['lamina'])});")

    oracle.assert_lamina_matches_pg(
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat, "
        f"min(latency_ms) AS min_lat, max(latency_ms) AS max_lat "
        f"FROM {tbl['lamina']} GROUP BY service, month_key ORDER BY service, month_key",
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat, "
        f"min(latency_ms) AS min_lat, max(latency_ms) AS max_lat "
        f"FROM {tbl['heap']} GROUP BY service, month_key ORDER BY service, month_key",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat", "min_lat", "max_lat"),
    )


@tier(1)
@feature("F11")
def test_f11_t1_refresh_and_drop_projection_lifecycle(ctx: TestContext) -> None:
    """refresh_projection rebuilds cleanly and drop_projection falls back to base table."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(
        rows_per_month=800, months=("2024-01", "2024-02", "2024-03"), seed=1105
    )
    tbl = oracle.load_heap_and_lamina(
        table_name="ts_proj_life",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"],
        sort_keys=("id",),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    proj_sql = (
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['lamina']} GROUP BY service, month_key"
    )
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(tbl['lamina'])}, "
        f"'rollup_life', {sql_literal(proj_sql)});"
    )
    ctx.exec_sql(
        f"SELECT lamina.refresh_projection({sql_literal(tbl['lamina'])}, 'rollup_life');"
    )

    projs = _list_projections(ctx, tbl["lamina"])
    assert len(projs) == 1 and int(projs[0]["row_count"]) == 12

    lamina_q = (
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['lamina']} GROUP BY service, month_key ORDER BY service, month_key"
    )
    heap_q = (
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['heap']} GROUP BY service, month_key ORDER BY service, month_key"
    )
    oracle.assert_lamina_matches_pg(
        lamina_q, heap_q, dialect="postgres", ordered=True, int_cols=("cnt",), float_cols=("sum_lat",)
    )

    ctx.exec_sql(f"SELECT lamina.drop_projection({sql_literal(tbl['lamina'])}, 'rollup_life');")
    assert _list_projections(ctx, tbl["lamina"]) == []

    # Same query still works by falling back to the base table
    oracle.assert_lamina_matches_pg(
        lamina_q, heap_q, dialect="postgres", ordered=True, int_cols=("cnt",), float_cols=("sum_lat",)
    )


@tier(1)
@feature("F11")
def test_f11_t1_projection_on_parquet_ingest_with_append(ctx: TestContext) -> None:
    """Projections work on Parquet-ingested tables and stay consistent across append & compact."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(
        rows_per_month=800, months=("2024-01", "2024-02", "2024-03", "2024-04"), seed=1106
    )
    pq_rows = [r for r in ds["rows"] if r["month_key"] in ("2024-01", "2024-02", "2024-03")]
    ap_rows = [r for r in ds["rows"] if r["month_key"] == "2024-04"]

    pq_dir = ctx.make_tmp_dir("pq_proj")
    write_parquet_file(
        pq_dir / "base.parquet",
        [
            ("id", "i64", [r["id"] for r in pq_rows]),
            ("event_date", "date", [r["event_date"] for r in pq_rows]),
            ("event_time", "timestamp", [r["event_time"] for r in pq_rows]),
            ("month_key", "utf8", [r["month_key"] for r in pq_rows]),
            ("service", "utf8", [r["service"] for r in pq_rows]),
            ("status_code", "i32", [r["status_code"] for r in pq_rows]),
            ("latency_ms", "f64", [r["latency_ms"] for r in pq_rows]),
        ],
    )
    lname = ctx.new_lamina_name("pq_proj")
    ctx.track_foreign_table(lname, schema_name="public")
    assert oracle.ingest_parquet(pq_dir / "base.parquet", lname, sort_keys=("id",)) == len(pq_rows)

    proj_sql = (
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {lname} GROUP BY service, month_key"
    )
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(lname)}, 'pq_rollup', {sql_literal(proj_sql)});"
    )

    oracle.load_heap_table("pq_stage_ap", ds["columns_sql"], columns=ds["columns"], rows=ap_rows)
    oracle.append_table("pq_stage_ap", lname, cleanup="keep")
    ctx.exec_sql(f"SELECT lamina.compact_table({sql_literal(lname)});")

    oracle.load_heap_table("pq_proj_oracle", ds["columns_sql"], columns=ds["columns"], rows=ds["rows"])
    oracle.assert_lamina_matches_pg(
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {lname} GROUP BY service, month_key ORDER BY service, month_key",
        "SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        "FROM pq_proj_oracle GROUP BY service, month_key ORDER BY service, month_key",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat",),
    )


# ---------------------------------------------------------------------------
# Tier 2 — Edge Cases & Negative/Error Paths (6 tests)
# ---------------------------------------------------------------------------


@tier(2)
@feature("F11")
def test_f11_t2_projection_duplicate_and_missing_errors(ctx: TestContext) -> None:
    """Duplicate projection names and missing tables/projections fail cleanly."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(rows_per_month=200, months=("2024-01",), seed=1107)
    tbl = oracle.load_heap_and_lamina(
        table_name="ts_proj_dup",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"],
        sort_keys=("id",),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    proj_sql = f"SELECT service, count(*) AS cnt FROM {tbl['lamina']} GROUP BY service"
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(tbl['lamina'])}, 'p1', {sql_literal(proj_sql)});"
    )

    oracle.assert_sql_error(
        f"SELECT lamina.create_projection({sql_literal(tbl['lamina'])}, 'p1', {sql_literal(proj_sql)});"
    )
    oracle.assert_sql_error(
        f"SELECT lamina.create_projection({sql_literal(f'no_tbl_{ctx.run_uid}')}, 'p2', 'SELECT 1');"
    )
    oracle.assert_sql_error(
        f"SELECT lamina.refresh_projection({sql_literal(tbl['lamina'])}, 'no_such_proj');"
    )
    oracle.assert_sql_error(
        f"SELECT lamina.drop_projection({sql_literal(tbl['lamina'])}, 'no_such_proj');"
    )

    assert len(_list_projections(ctx, tbl["lamina"])) == 1
    oracle.assert_lamina_matches_pg(
        f"SELECT service, count(*) AS cnt FROM {tbl['lamina']} GROUP BY service ORDER BY service",
        f"SELECT service, count(*) AS cnt FROM {tbl['heap']} GROUP BY service ORDER BY service",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
    )


@tier(2)
@feature("F11")
def test_f11_t2_projection_invalid_sql_rejected(ctx: TestContext) -> None:
    """Invalid SQL, nonexistent columns, wrong table refs, and unsupported clauses are rejected."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(rows_per_month=100, months=("2024-01",), seed=1108)
    tbl = oracle.load_heap_and_lamina(
        table_name="ts_proj_badsql",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"],
        sort_keys=("id",),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    other = oracle.load_heap_and_lamina(
        table_name="ts_proj_other",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"][:10],
    )
    ctx.track_foreign_table(other["lamina"], schema_name="public")

    for idx, bad_sql in enumerate(
        (
            "SELEC service FROM broken",
            f"SELECT no_such_col, count(*) AS cnt FROM {tbl['lamina']} GROUP BY no_such_col",
            f"SELECT service, count(*) AS cnt FROM {other['lamina']} GROUP BY service",
            f"SELECT a.service, count(*) AS cnt FROM {tbl['lamina']} a JOIN {other['lamina']} b ON a.id = b.id GROUP BY a.service",
        )
    ):
        oracle.assert_sql_error(
            f"SELECT lamina.create_projection({sql_literal(tbl['lamina'])}, "
            f"{sql_literal(f'bad_p_{idx}')}, {sql_literal(bad_sql)});"
        )

    assert _list_projections(ctx, tbl["lamina"]) == []


@tier(2)
@feature("F11")
def test_f11_t2_projection_empty_table_and_null_aggregates(ctx: TestContext) -> None:
    """Rollup projection on 0-row table handles subsequent NULL keys and all-NULL measures."""
    oracle = PgOracle(ctx)
    cols_sql = "id bigint, service text, latency_ms double precision"
    cols = ("id", "service", "latency_ms")
    tbl = oracle.load_heap_and_lamina(
        table_name="ts_proj_null",
        columns_sql=cols_sql,
        columns=cols,
        rows=[],
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")

    proj_sql = (
        f"SELECT service, count(*) AS cnt, count(latency_ms) AS non_null_cnt, "
        f"sum(latency_ms) AS sum_lat, min(latency_ms) AS min_lat, max(latency_ms) AS max_lat "
        f"FROM {tbl['lamina']} GROUP BY service"
    )
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(tbl['lamina'])}, "
        f"'rollup_nulls', {sql_literal(proj_sql)});"
    )
    assert int(_list_projections(ctx, tbl["lamina"])[0]["row_count"]) == 0

    null_rows = [
        {"id": 1, "service": None, "latency_ms": 12.5},
        {"id": 2, "service": None, "latency_ms": None},
        {"id": 3, "service": "all_null", "latency_ms": None},
        {"id": 4, "service": "all_null", "latency_ms": None},
        {"id": 5, "service": "api", "latency_ms": 5.0},
    ]
    oracle.load_heap_table("stage_nulls", cols_sql, columns=cols, rows=null_rows)
    oracle.append_table("stage_nulls", tbl["lamina"], cleanup="keep")

    oracle.assert_lamina_matches_pg(
        f"SELECT service, count(*) AS cnt, count(latency_ms) AS non_null_cnt, "
        f"sum(latency_ms) AS sum_lat, min(latency_ms) AS min_lat, max(latency_ms) AS max_lat "
        f"FROM {tbl['lamina']} GROUP BY service ORDER BY service NULLS LAST",
        "SELECT service, count(*) AS cnt, count(latency_ms) AS non_null_cnt, "
        "sum(latency_ms) AS sum_lat, min(latency_ms) AS min_lat, max(latency_ms) AS max_lat "
        "FROM stage_nulls GROUP BY service ORDER BY service NULLS LAST",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt", "non_null_cnt"),
        float_cols=("sum_lat", "min_lat", "max_lat"),
    )


@tier(2)
@feature("F11")
def test_f11_t2_projection_non_matching_query_no_false_rewrite(ctx: TestContext) -> None:
    """Queries needing columns absent from a rollup projection do not get falsely rewritten."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(
        rows_per_month=800, months=("2024-01", "2024-02", "2024-03"), seed=1110
    )
    tbl = oracle.load_heap_and_lamina(
        table_name="ts_proj_norewrite",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"],
        sort_keys=("id",),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")

    # Projection omits status_code and event_date
    proj_sql = (
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['lamina']} GROUP BY service, month_key"
    )
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(tbl['lamina'])}, "
        f"'rollup_partial', {sql_literal(proj_sql)});"
    )

    queries = [
        (
            f"SELECT service, count(*) AS cnt, sum(latency_ms) AS sum_lat "
            f"FROM {tbl['lamina']} WHERE status_code = 500 GROUP BY service ORDER BY service",
            f"SELECT service, count(*) AS cnt, sum(latency_ms) AS sum_lat "
            f"FROM {tbl['heap']} WHERE status_code = 500 GROUP BY service ORDER BY service",
        ),
        (
            f"SELECT service, status_code, count(*) AS cnt "
            f"FROM {tbl['lamina']} GROUP BY service, status_code ORDER BY service, status_code",
            f"SELECT service, status_code, count(*) AS cnt "
            f"FROM {tbl['heap']} GROUP BY service, status_code ORDER BY service, status_code",
        ),
        (
            f"SELECT service, count(*) AS cnt, sum(latency_ms) AS sum_lat "
            f"FROM {tbl['lamina']} WHERE event_date >= DATE '2024-02-15' "
            f"GROUP BY service ORDER BY service",
            f"SELECT service, count(*) AS cnt, sum(latency_ms) AS sum_lat "
            f"FROM {tbl['heap']} WHERE event_date >= DATE '2024-02-15' "
            f"GROUP BY service ORDER BY service",
        ),
    ]
    for lq, hq in queries:
        oracle.assert_lamina_matches_pg(
            lq, hq, dialect="postgres", ordered=True, int_cols=("cnt", "status_code"), float_cols=("sum_lat",)
        )


@tier(2)
@feature("F11")
def test_f11_t2_projection_savepoint_rollback_safety(ctx: TestContext) -> None:
    """Rolling back create_projection and drop_projection to SAVEPOINT preserves clean state."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(rows_per_month=400, months=("2024-01", "2024-02"), seed=1111)
    tbl = oracle.load_heap_and_lamina(
        table_name="ts_proj_sp",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"],
        sort_keys=("id",),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    proj_sql = (
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['lamina']} GROUP BY service, month_key"
    )

    with ctx.open_session() as sess:
        sess.execute("BEGIN;")
        sess.execute("SAVEPOINT s1;")
        sess.execute(
            f"SELECT lamina.create_projection({sql_literal(tbl['lamina'])}, 'sp_p', {sql_literal(proj_sql)});"
        )
        sess.execute("ROLLBACK TO SAVEPOINT s1;")
        sess.execute("COMMIT;")

    assert _list_projections(ctx, tbl["lamina"]) == []

    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(tbl['lamina'])}, 'sp_p', {sql_literal(proj_sql)});"
    )
    with ctx.open_session() as sess:
        sess.execute("BEGIN;")
        sess.execute("SAVEPOINT s2;")
        sess.execute(f"SELECT lamina.drop_projection({sql_literal(tbl['lamina'])}, 'sp_p');")
        sess.execute("ROLLBACK TO SAVEPOINT s2;")
        sess.execute("COMMIT;")

    projs = _list_projections(ctx, tbl["lamina"])
    assert len(projs) == 1 and projs[0]["name"] == "sp_p"
    oracle.assert_lamina_matches_pg(
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['lamina']} GROUP BY service, month_key ORDER BY service, month_key",
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['heap']} GROUP BY service, month_key ORDER BY service, month_key",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat",),
    )


@tier(2)
@feature("F11")
def test_f11_t2_multiple_projections_compaction_and_cascade_cleanup(ctx: TestContext) -> None:
    """Multiple projections stay consistent through append+compact and cascade on table delete."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(
        rows_per_month=600, months=("2024-01", "2024-02", "2024-03"), seed=1112
    )
    base_rows = [r for r in ds["rows"] if r["month_key"] in ("2024-01", "2024-02")]
    ap_rows = [r for r in ds["rows"] if r["month_key"] == "2024-03"]

    tbl = oracle.load_heap_and_lamina(
        table_name="ts_proj_multi",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=base_rows,
        sort_keys=("id",),
    )
    oracle.load_heap_table(
        "ts_proj_multi_oracle",
        ds["columns_sql"],
        columns=ds["columns"],
        rows=base_rows,
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    lname = tbl["lamina"]
    rollup_sql = (
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {lname} GROUP BY service, month_key"
    )
    sort_sql = f"SELECT id, service, event_date, latency_ms FROM {lname}"
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(lname)}, 'p_rollup', {sql_literal(rollup_sql)});"
    )
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(lname)}, 'p_sorted', "
        f"{sql_literal(sort_sql)}, ARRAY['service', 'event_date']);"
    )

    oracle.load_heap_table("stage_multi", ds["columns_sql"], columns=ds["columns"], rows=ap_rows)
    oracle.append_table("stage_multi", tbl["lamina"], cleanup="keep")
    ctx.exec_sql("INSERT INTO ts_proj_multi_oracle SELECT * FROM stage_multi;")
    ctx.exec_sql(f"SELECT lamina.compact_table({sql_literal(tbl['lamina'])});")

    projs = _list_projections(ctx, tbl["lamina"])
    assert {p["name"] for p in projs} == {"p_rollup", "p_sorted"}

    oracle.assert_lamina_matches_pg(
        f"SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['lamina']} GROUP BY service, month_key ORDER BY service, month_key",
        "SELECT service, month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        "FROM ts_proj_multi_oracle GROUP BY service, month_key ORDER BY service, month_key",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat",),
    )
    oracle.assert_lamina_matches_pg(
        f"SELECT id, latency_ms FROM {tbl['lamina']} WHERE service = 'worker' ORDER BY id",
        "SELECT id, latency_ms FROM ts_proj_multi_oracle WHERE service = 'worker' ORDER BY id",
        dialect="postgres",
        ordered=True,
        int_cols=("id",),
        float_cols=("latency_ms",),
    )

    # Deleting from lamina.tables must cascade cleanly with zero orphan rows in lamina.projections
    lname = tbl["lamina"]
    tid_rows = ctx.query_pg(
        f"SELECT id FROM lamina.tables WHERE name = {sql_literal(lname)}"
    )
    tid = int(tid_rows[0]["id"])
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
            f"SELECT count(*) AS cnt FROM lamina.projections WHERE table_name = {sql_literal(lname)}"
        )
    else:
        orphans = ctx.query_pg("SELECT count(*) AS cnt FROM lamina.projections")
    assert int(orphans[0]["cnt"]) == 0, f"Orphan rows left in lamina.projections: {orphans!r}"


@tier(2)
@feature("F11")
def test_f11_t2_rollup_avg_precedence_and_aliased_sorted_where_prewhere(ctx: TestContext) -> None:
    """Rollup avg() preserves precedence (100.0 / avg(x)); sorted projections support aliased WHERE & PREWHERE."""
    oracle = PgOracle(ctx)
    rows = [
        {"id": 1, "svc": "auth", "code": 200, "latency_ms": 10.0},
        {"id": 2, "svc": "auth", "code": 200, "latency_ms": 30.0},
        {"id": 3, "svc": "pay", "code": 200, "latency_ms": 20.0},
        {"id": 4, "svc": "pay", "code": 500, "latency_ms": 40.0},
        {"id": 5, "svc": "pay", "code": 200, "latency_ms": 60.0},
    ]
    tbl = oracle.load_heap_and_lamina(
        table_name="proj_prec_alias",
        columns_sql="id bigint, svc text, code integer, latency_ms double precision",
        columns=("id", "svc", "code", "latency_ms"),
        rows=rows,
        sort_keys=("id",),
    )
    oracle.load_heap_table(
        "proj_prec_alias_oracle",
        "id bigint, svc text, code integer, latency_ms double precision",
        columns=("id", "svc", "code", "latency_ms"),
        rows=rows,
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    lname = tbl["lamina"]

    # 1. Rollup avg() inside division expression: 100.0 / avg(latency_ms)
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(lname)}, 'p_rollup_avg', "
        f"{sql_literal(f'SELECT svc, count() AS c, sum(latency_ms) AS s, avg(latency_ms) AS a FROM {lname} GROUP BY svc')}, "
        f"ARRAY['svc']);"
    )
    for dialect in ("clickhouse", "postgres"):
        q = (
            f"SELECT svc, 100.0 / avg(latency_ms) AS inv, "
            f"100.0 / (avg(latency_ms) + 0) AS inv_paren "
            f"FROM {lname} GROUP BY svc ORDER BY svc"
        )
        exp_txt = "\n".join(ctx.explain_lamina(q, dialect=dialect))
        assert "Projection Used: p_rollup_avg" in exp_txt, f"Expected rollup projection:\n{exp_txt}"
        oracle.assert_lamina_matches_pg(
            q,
            "SELECT svc, 100.0 / avg(latency_ms) AS inv, "
            "100.0 / (avg(latency_ms) + 0) AS inv_paren "
            "FROM proj_prec_alias_oracle GROUP BY svc ORDER BY svc",
            dialect=dialect,
            ordered=True,
            float_cols=("inv", "inv_paren"),
            context=f"100.0 / avg(latency_ms) with rollup ({dialect})",
        )

    # 2. Sorted projections with aliased WHERE and aliased PREWHERE + incremental append
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(lname)}, 'p_sorted_alias_where', "
        f"{sql_literal(f'SELECT e.id, e.svc FROM {lname} e WHERE e.code = 200')}, "
        f"ARRAY['svc', 'id']);"
    )
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(lname)}, 'p_sorted_alias_prewhere', "
        f"{sql_literal(f'SELECT e.id, e.svc FROM {lname} e PREWHERE e.code = 200')}, "
        f"ARRAY['svc', 'id']);"
    )

    ap_rows = [
        {"id": 6, "svc": "auth", "code": 200, "latency_ms": 50.0},
        {"id": 7, "svc": "edge", "code": 500, "latency_ms": 70.0},
    ]
    oracle.load_heap_table(
        "stage_prec_alias",
        "id bigint, svc text, code integer, latency_ms double precision",
        columns=("id", "svc", "code", "latency_ms"),
        rows=ap_rows,
    )
    oracle.append_table("stage_prec_alias", lname, cleanup="keep")
    ctx.exec_sql("INSERT INTO proj_prec_alias_oracle SELECT * FROM stage_prec_alias;")

    oracle.assert_lamina_matches_pg(
        f"SELECT e.id, e.svc FROM {lname} e WHERE e.code = 200 ORDER BY e.id",
        "SELECT id, svc FROM proj_prec_alias_oracle WHERE code = 200 ORDER BY id",
        dialect="postgres",
        ordered=True,
        int_cols=("id",),
        context="aliased sorted projection after incremental append",
    )


@tier(2)
@feature("F11")
def test_f11_t2_rollup_sum_overflow_and_clickhouse_predicate_precedence(ctx: TestContext) -> None:
    """Rollup materialization rejects SUM overflowed i64, and ClickHouse rollup rewrites preserve LIKE/ILIKE/DISTINCT/BETWEEN precedence."""
    oracle = PgOracle(ctx)

    # 1. Materializing a rollup with overflowing SUM(bigint) must fail cleanly instead of storing wrapped values.
    ov_tbl = oracle.load_heap_and_lamina(
        table_name="proj_sum_ov",
        columns_sql="id bigint, svc text, val bigint",
        rows=[
            {"id": 1, "svc": "gamma", "val": 9_223_372_036_854_775_800},
            {"id": 2, "svc": "gamma", "val": 100},
            {"id": 3, "svc": "ok", "val": 42},
        ],
    )
    ov_l = ov_tbl["lamina"]
    oracle.assert_sql_error(
        f"SELECT lamina.create_projection({sql_literal(ov_l)}, 'p_ov', "
        f"{sql_literal(f'SELECT svc, sum(val) AS sv, count(*) AS c FROM {ov_l} GROUP BY svc')});",
        expected_substrings=("SUM overflowed i64",),
        context="rollup create_projection rejects SUM overflowed i64",
    )
    assert _list_projections(ctx, ov_l) == []

    # 2. ClickHouse rollup rewrites with aliased LIKE, ILIKE, IS [NOT] DISTINCT FROM, BETWEEN, ::int, PREWHERE, HAVING.
    wp_rows = [
        {"id": 1, "svc": "alpha", "val": 10},
        {"id": 2, "svc": "alpha", "val": 20},
        {"id": 3, "svc": "beta", "val": 30},
        {"id": 4, "svc": "gamma", "val": 40},
        {"id": 5, "svc": None, "val": 50},
    ]
    wp_tbl = oracle.load_heap_and_lamina(
        table_name="proj_ch_wp",
        columns_sql="id bigint, svc text, val bigint",
        columns=("id", "svc", "val"),
        rows=wp_rows,
        sort_keys=("id",),
    )
    oracle.load_heap_table(
        "proj_ch_wp_oracle",
        "id bigint, svc text, val bigint",
        columns=("id", "svc", "val"),
        rows=wp_rows,
    )
    ctx.track_foreign_table(wp_tbl["lamina"], schema_name="public")
    wl = wp_tbl["lamina"]

    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(wl)}, 'p_wp', "
        f"{sql_literal(f'SELECT svc, sum(val) AS sv, count(*) AS c FROM {wl} GROUP BY svc')});"
    )

    ch_cases = [
        (
            f"SELECT svc, svc LIKE 'a%' AS lk, count() AS c FROM {wl} PREWHERE lk = true GROUP BY svc ORDER BY svc NULLS LAST",
            "SELECT svc, svc LIKE 'a%' AS lk, count(*) AS c FROM proj_ch_wp_oracle WHERE (svc LIKE 'a%') = true GROUP BY svc ORDER BY svc NULLS LAST",
        ),
        (
            f"SELECT svc, svc LIKE 'a%' AS lk, count() AS c FROM {wl} WHERE lk = false GROUP BY svc ORDER BY svc NULLS LAST",
            "SELECT svc, svc LIKE 'a%' AS lk, count(*) AS c FROM proj_ch_wp_oracle WHERE (svc LIKE 'a%') = false GROUP BY svc ORDER BY svc NULLS LAST",
        ),
        (
            f"SELECT svc, svc ILIKE 'A%' AS ilk, count() AS c FROM {wl} WHERE ilk = true GROUP BY svc ORDER BY svc NULLS LAST",
            "SELECT svc, svc ILIKE 'A%' AS ilk, count(*) AS c FROM proj_ch_wp_oracle WHERE (svc ILIKE 'A%') = true GROUP BY svc ORDER BY svc NULLS LAST",
        ),
        (
            f"SELECT svc, svc IS DISTINCT FROM 'alpha' AS df, count() AS c FROM {wl} WHERE df = true GROUP BY svc ORDER BY svc NULLS LAST",
            "SELECT svc, svc IS DISTINCT FROM 'alpha' AS df, count(*) AS c FROM proj_ch_wp_oracle WHERE (svc IS DISTINCT FROM 'alpha') = true GROUP BY svc ORDER BY svc NULLS LAST",
        ),
        (
            f"SELECT svc, svc IS NOT DISTINCT FROM 'alpha' AS ndf, count() AS c FROM {wl} WHERE ndf = true GROUP BY svc ORDER BY svc NULLS LAST",
            "SELECT svc, svc IS NOT DISTINCT FROM 'alpha' AS ndf, count(*) AS c FROM proj_ch_wp_oracle WHERE (svc IS NOT DISTINCT FROM 'alpha') = true GROUP BY svc ORDER BY svc NULLS LAST",
        ),
        (
            f"SELECT svc, svc BETWEEN 'a' AND 'b' AS in_r, count() AS c FROM {wl} WHERE in_r::int = 1 GROUP BY svc ORDER BY svc NULLS LAST",
            "SELECT svc, svc BETWEEN 'a' AND 'b' AS in_r, count(*) AS c FROM proj_ch_wp_oracle WHERE (svc BETWEEN 'a' AND 'b')::int = 1 GROUP BY svc ORDER BY svc NULLS LAST",
        ),
        (
            f"SELECT svc, svc LIKE 'a%' AS lk, count() AS c FROM {wl} WHERE lk::int = 1 GROUP BY svc ORDER BY svc NULLS LAST",
            "SELECT svc, svc LIKE 'a%' AS lk, count(*) AS c FROM proj_ch_wp_oracle WHERE (svc LIKE 'a%')::int = 1 GROUP BY svc ORDER BY svc NULLS LAST",
        ),
        (
            f"SELECT svc, svc IS DISTINCT FROM 'alpha' AS df, count() AS c FROM {wl} WHERE df::int = 1 GROUP BY svc ORDER BY svc NULLS LAST",
            "SELECT svc, svc IS DISTINCT FROM 'alpha' AS df, count(*) AS c FROM proj_ch_wp_oracle WHERE (svc IS DISTINCT FROM 'alpha')::int = 1 GROUP BY svc ORDER BY svc NULLS LAST",
        ),
        (
            f"SELECT svc, svc LIKE 'a%' AS lk, count() AS c FROM {wl} GROUP BY svc HAVING lk = true ORDER BY svc NULLS LAST",
            "SELECT svc, svc LIKE 'a%' AS lk, count(*) AS c FROM proj_ch_wp_oracle GROUP BY svc HAVING (svc LIKE 'a%') = true ORDER BY svc NULLS LAST",
        ),
    ]
    for lam_sql, pg_sql in ch_cases:
        exp_txt = "\n".join(ctx.explain_lamina(lam_sql, dialect="clickhouse"))
        assert "Projection Used: p_wp" in exp_txt, f"Expected p_wp for {lam_sql}, got:\n{exp_txt}"
        oracle.assert_lamina_matches_pg(
            lam_sql,
            pg_sql,
            dialect="clickhouse",
            ordered=True,
            int_cols=("c",),
            context=f"ClickHouse rollup predicate precedence: {lam_sql[:80]}",
        )


@tier(2)
@feature("F11")
def test_f11_t2_clickhouse_projection_dialect_tracking_and_isolation(ctx: TestContext) -> None:
    """ClickHouse projections with `/` materialize with float division, stay accurate incrementally, and do not corrupt Postgres queries."""
    oracle = PgOracle(ctx)
    rows = [
        {"id": 1, "svc": "café", "v": 5},
        {"id": 2, "svc": "café", "v": 2},
        {"id": 3, "svc": "beta", "v": 3},
        {"id": 4, "svc": None, "v": 4},
    ]
    proj_tbl = oracle.load_heap_and_lamina(
        table_name="proj_div_tbl",
        columns_sql="id integer, svc text, v integer",
        columns=("id", "svc", "v"),
        rows=rows,
        sort_keys=("id",),
    )
    base_tbl = oracle.load_heap_and_lamina(
        table_name="proj_div_unproj",
        columns_sql="id integer, svc text, v integer",
        columns=("id", "svc", "v"),
        rows=rows,
        sort_keys=("id",),
    )
    ctx.track_foreign_table(proj_tbl["lamina"], schema_name="public")
    ctx.track_foreign_table(base_tbl["lamina"], schema_name="public")

    pl = proj_tbl["lamina"]
    ul = base_tbl["lamina"]

    # Create both a sorted projection (WHERE v / 2 > 2) and a rollup projection (sum(v / 2)) under clickhouse dialect
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(pl)}, 'p_wdiv_s', "
        f"{sql_literal(f'SELECT id, svc, v FROM {pl} WHERE v / 2 > 2 ORDER BY id')});",
        gucs={"lamina.sql_dialect": "clickhouse"},
    )
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(pl)}, 'p_div_r', "
        f"{sql_literal(f'SELECT svc, sum(v / 2) AS sd, count() AS c FROM {pl} GROUP BY svc')});",
        gucs={"lamina.sql_dialect": "clickhouse"},
    )

    # Verify ClickHouse queries use projections and match unprojected ClickHouse baseline
    ch_sorted_q = f"SELECT id, svc, v FROM {pl} WHERE v / 2 > 2 ORDER BY id"
    exp_s = "\n".join(ctx.explain_lamina(ch_sorted_q, dialect="clickhouse"))
    assert "Projection Used: p_wdiv_s" in exp_s, f"Expected p_wdiv_s:\n{exp_s}"
    assert ctx.query_lamina(ch_sorted_q, dialect="clickhouse") == ctx.query_lamina(
        f"SELECT id, svc, v FROM {ul} WHERE v / 2 > 2 ORDER BY id",
        dialect="clickhouse",
    )

    ch_rollup_q = f"SELECT svc, sum(v / 2) AS sd, count() AS c FROM {pl} GROUP BY svc ORDER BY svc NULLS LAST"
    exp_r = "\n".join(ctx.explain_lamina(ch_rollup_q, dialect="clickhouse"))
    assert "Projection Used: p_div_r" in exp_r, f"Expected p_div_r:\n{exp_r}"
    assert ctx.query_lamina(ch_rollup_q, dialect="clickhouse") == ctx.query_lamina(
        f"SELECT svc, sum(v / 2) AS sd, count() AS c FROM {ul} GROUP BY svc ORDER BY svc NULLS LAST",
        dialect="clickhouse",
    )

    # Postgres queries MUST NOT silently use ClickHouse `/` projections; must match PgOracle!
    oracle.assert_lamina_matches_pg(
        f"SELECT id, svc, v FROM {pl} WHERE v / 2 > 2 ORDER BY id",
        f"SELECT id, svc, v FROM {proj_tbl['heap']} WHERE v / 2 > 2 ORDER BY id",
        dialect="postgres",
        ordered=True,
        int_cols=("id", "v"),
        context="Postgres sorted query bypasses ClickHouse '/' projection",
    )
    oracle.assert_lamina_matches_pg(
        f"SELECT svc, sum(v / 2) AS sd, count(*) AS c FROM {pl} GROUP BY svc ORDER BY svc NULLS LAST",
        f"SELECT svc, sum(v / 2) AS sd, count(*) AS c FROM {proj_tbl['heap']} GROUP BY svc ORDER BY svc NULLS LAST",
        dialect="postgres",
        ordered=True,
        int_cols=("sd", "c"),
        context="Postgres rollup query bypasses ClickHouse '/' projection",
    )

    # Incremental append_table + refresh_projection even when invoked from a 'postgres' session
    # must preserve ClickHouse definition dialect semantics!
    ap_rows = [
        {"id": 5, "svc": "café", "v": 7},
        {"id": 6, "svc": "beta", "v": 5},
    ]
    oracle.load_heap_table("stage_div_ap", "id integer, svc text, v integer", columns=("id", "svc", "v"), rows=ap_rows)
    ctx.exec_sql(
        f"SELECT lamina.append_table('{ctx.schema_name}.stage_div_ap'::regclass, {sql_literal(pl)}, 'keep');",
        gucs={"lamina.sql_dialect": "postgres"},
    )
    ctx.exec_sql(
        f"SELECT lamina.append_table('{ctx.schema_name}.stage_div_ap'::regclass, {sql_literal(ul)}, 'keep');",
        gucs={"lamina.sql_dialect": "postgres"},
    )
    assert ctx.query_lamina(ch_sorted_q, dialect="clickhouse") == ctx.query_lamina(
        f"SELECT id, svc, v FROM {ul} WHERE v / 2 > 2 ORDER BY id",
        dialect="clickhouse",
    )
    assert ctx.query_lamina(ch_rollup_q, dialect="clickhouse") == ctx.query_lamina(
        f"SELECT svc, sum(v / 2) AS sd, count() AS c FROM {ul} GROUP BY svc ORDER BY svc NULLS LAST",
        dialect="clickhouse",
    )

    ctx.exec_sql(
        f"SELECT lamina.refresh_projection({sql_literal(pl)}, 'p_div_r');",
        gucs={"lamina.sql_dialect": "postgres"},
    )
    assert ctx.query_lamina(ch_rollup_q, dialect="clickhouse") == ctx.query_lamina(
        f"SELECT svc, sum(v / 2) AS sd, count() AS c FROM {ul} GROUP BY svc ORDER BY svc NULLS LAST",
        dialect="clickhouse",
    )


@tier(2)
@feature("F11")
def test_f11_t2_clickhouse_backslash_like_projection_isolation(ctx: TestContext) -> None:
    """ClickHouse LIKE/ILIKE projections with backslashes do not bypass Postgres unescaped-LIKE rejection."""
    oracle = PgOracle(ctx)
    rows = [
        {"id": 1, "svc": r"a\b", "v": 10},
        {"id": 2, "svc": "ab", "v": 20},
        {"id": 3, "svc": "a_b", "v": 30},
    ]
    proj_tbl = oracle.load_heap_and_lamina(
        table_name="proj_like_bs",
        columns_sql="id integer, svc text, v integer",
        columns=("id", "svc", "v"),
        rows=rows,
        sort_keys=("id",),
    )
    base_tbl = oracle.load_heap_and_lamina(
        table_name="proj_like_bs_unproj",
        columns_sql="id integer, svc text, v integer",
        columns=("id", "svc", "v"),
        rows=rows,
        sort_keys=("id",),
    )
    ctx.track_foreign_table(proj_tbl["lamina"], schema_name="public")
    ctx.track_foreign_table(base_tbl["lamina"], schema_name="public")

    pl = proj_tbl["lamina"]
    ul = base_tbl["lamina"]

    # Create ClickHouse rollup projection with backslash LIKE pattern (ClickHouse \\ -> literal \)
    ch_proj_sql = (
        f"SELECT svc, sum(v) AS sv, count() AS c FROM {pl} "
        f"WHERE svc LIKE 'a\\\\b' GROUP BY svc"
    )
    ctx.exec_sql(
        f"SELECT lamina.create_projection({sql_literal(pl)}, 'pr_like_bs', {sql_literal(ch_proj_sql)});",
        gucs={"lamina.sql_dialect": "clickhouse"},
    )

    # In ClickHouse dialect, the projection can accelerate matching ClickHouse queries
    ch_q = f"SELECT svc, sum(v) AS sv, count() AS c FROM {pl} WHERE svc LIKE 'a\\\\b' GROUP BY svc ORDER BY svc"
    exp_ch = "\n".join(ctx.explain_lamina(ch_q, dialect="clickhouse"))
    assert "Projection Used: pr_like_bs" in exp_ch, f"Expected pr_like_bs in CH:\n{exp_ch}"
    assert ctx.query_lamina(ch_q, dialect="clickhouse") == ctx.query_lamina(
        f"SELECT svc, sum(v) AS sv, count() AS c FROM {ul} WHERE svc LIKE 'a\\\\b' GROUP BY svc ORDER BY svc",
        dialect="clickhouse",
    )

    # In Postgres dialect, unescaped backslash LIKE without ESCAPE must error identically to unprojected table!
    pg_bad_like_proj = f"SELECT svc, sum(v) AS sv, count(*) AS c FROM {pl} WHERE svc LIKE 'a\\b' GROUP BY svc"
    pg_bad_like_unproj = f"SELECT svc, sum(v) AS sv, count(*) AS c FROM {ul} WHERE svc LIKE 'a\\b' GROUP BY svc"
    for label, q in (("projected", pg_bad_like_proj), ("unprojected", pg_bad_like_unproj)):
        oracle.assert_sql_error(
            q,
            via_lamina=True,
            dialect="postgres",
            expected_substrings=("escaped LIKE patterns without ESCAPE clause are unsupported",),
            context=f"Postgres unescaped backslash LIKE ({label})",
        )
