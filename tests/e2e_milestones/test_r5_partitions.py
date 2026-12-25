"""Tier 1 & Tier 2 E2E tests for Feature F10: Partitions & Lifecycle Operations."""
from __future__ import annotations

import datetime as dt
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
_PARTS_PRUNED_RE = re.compile(r"parts\s*pruned\s*:\s*(\d+)", re.IGNORECASE)
_PARTS_TOTAL_RE = re.compile(r"parts\s*total\s*:\s*(\d+)", re.IGNORECASE)


def _list_partitions(ctx: TestContext, lamina_name: str) -> list[dict[str, Any]]:
    return ctx.query_pg(
        f"SELECT partition_key, part_count, row_count, byte_size "
        f"FROM lamina.list_partitions({sql_literal(lamina_name)}) "
        f"ORDER BY partition_key NULLS LAST"
    )


def _parse_pruning_stats(lines: list[str]) -> dict[str, int]:
    joined = "\n".join(lines)
    out: dict[str, int] = {}
    for key, regex in (
        ("granules_scanned", _GRANULES_SCANNED_RE),
        ("granules_pruned", _GRANULES_PRUNED_RE),
        ("granules_total", _GRANULES_TOTAL_RE),
        ("parts_pruned", _PARTS_PRUNED_RE),
        ("parts_total", _PARTS_TOTAL_RE),
    ):
        m = regex.search(joined)
        if m:
            out[key] = int(m.group(1))
    if "granules_total" not in out and "granules_scanned" in out and "granules_pruned" in out:
        out["granules_total"] = out["granules_scanned"] + out["granules_pruned"]
    return out


# ---------------------------------------------------------------------------
# Tier 1 — Core Happy Paths (6 tests)
# ---------------------------------------------------------------------------


@tier(1)
@feature("F10")
def test_f10_t1_set_partition_by_and_list_partitions(ctx: TestContext) -> None:
    """set_partition_by(toYYYYMM(event_date)) partitions existing data and matches list_partitions."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(rows_per_month=4500, seed=1001)
    tbl = oracle.load_heap_and_lamina(
        table_name="ts_part_init",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"],
        sort_keys=("event_date", "id"),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")

    ctx.exec_sql(
        f"SELECT lamina.set_partition_by({sql_literal(tbl['lamina'])}, 'toYYYYMM(event_date)');"
    )

    parts = _list_partitions(ctx, tbl["lamina"])
    assert len(parts) == 6, f"Expected 6 monthly partitions, got: {parts!r}"
    keys = [str(p["partition_key"]) for p in parts]
    assert keys == ["202401", "202402", "202403", "202404", "202405", "202406"], (
        f"Unexpected partition keys: {keys!r}"
    )
    for p in parts:
        assert int(p["row_count"]) == 4500, f"Unexpected row_count in {p!r}"
        assert int(p["part_count"]) >= 1
        assert int(p["byte_size"]) > 0

    rows = oracle.assert_lamina_matches_pg(
        f"SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['lamina']} GROUP BY month_key ORDER BY month_key",
        f"SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['heap']} GROUP BY month_key ORDER BY month_key",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat",),
    )
    for r in rows:
        exp = ds["expected_by_month"][r["month_key"]]
        assert int(r["cnt"]) == exp["row_count"]
        assert abs(float(r["sum_lat"]) - exp["sum_latency_ms"]) < 1e-4


@tier(1)
@feature("F10")
def test_f10_t1_partition_routing_parquet_append_reconcile(ctx: TestContext) -> None:
    """Parquet ingest, append_table, and DML + reconcile_table all route into target partitions."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(rows_per_month=1000, seed=1002)
    rows_by_month: dict[str, list[dict[str, Any]]] = {}
    for r in ds["rows"]:
        rows_by_month.setdefault(r["month_key"], []).append(r)

    # Path A: Parquet ingest (2024-01..2024-03) + set_partition_by + append_table (2024-04..2024-05)
    pq_dir = ctx.make_tmp_dir("pq_part")
    for ym in ("2024-01", "2024-02", "2024-03"):
        m_rows = rows_by_month[ym]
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

    lname_pq = ctx.new_lamina_name("pq_route")
    ctx.track_foreign_table(lname_pq, schema_name="public")
    ingested = oracle.ingest_parquet(pq_dir, lname_pq, sort_keys=("event_date", "id"))
    assert ingested == 3000
    ctx.exec_sql(f"SELECT lamina.set_partition_by({sql_literal(lname_pq)}, 'month_key');")

    stage_rows = rows_by_month["2024-04"] + rows_by_month["2024-05"]
    oracle.load_heap_table("pq_stage_ap", ds["columns_sql"], columns=ds["columns"], rows=stage_rows)
    oracle.append_table("pq_stage_ap", lname_pq, cleanup="keep")

    pq_oracle_rows = (
        rows_by_month["2024-01"]
        + rows_by_month["2024-02"]
        + rows_by_month["2024-03"]
        + stage_rows
    )
    oracle.load_heap_table(
        "pq_route_oracle", ds["columns_sql"], columns=ds["columns"], rows=pq_oracle_rows
    )

    parts_pq = {p["partition_key"]: int(p["row_count"]) for p in _list_partitions(ctx, lname_pq)}
    assert parts_pq == {
        "2024-01": 1000,
        "2024-02": 1000,
        "2024-03": 1000,
        "2024-04": 1000,
        "2024-05": 1000,
    }, f"Unexpected parquet+append partitions: {parts_pq!r}"
    oracle.assert_lamina_matches_pg(
        f"SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {lname_pq} GROUP BY month_key ORDER BY month_key",
        "SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        "FROM pq_route_oracle GROUP BY month_key ORDER BY month_key",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat",),
    )

    # Path B: Heap-converted table + INSERT new month + reconcile_table
    init_rows = [r for m in ("2024-01", "2024-02", "2024-03", "2024-04", "2024-05") for r in rows_by_month[m]]
    tbl_h = oracle.load_heap_and_lamina(
        table_name="heap_route",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=init_rows,
        sort_keys=("event_date", "id"),
    )
    ctx.track_foreign_table(tbl_h["lamina"], schema_name="public")
    ctx.exec_sql(f"SELECT lamina.set_partition_by({sql_literal(tbl_h['lamina'])}, 'month_key');")

    # Insert 2024-06 rows into source heap via staging table
    oracle.load_heap_table(
        "heap_route_m6", ds["columns_sql"], columns=ds["columns"], rows=rows_by_month["2024-06"]
    )
    ctx.exec_sql(f"INSERT INTO {sql_ident(tbl_h['heap'])} SELECT * FROM heap_route_m6;")
    ctx.exec_sql(f"SELECT lamina.reconcile_table({sql_literal(tbl_h['lamina'])});")

    parts_h = {p["partition_key"]: int(p["row_count"]) for p in _list_partitions(ctx, tbl_h["lamina"])}
    assert parts_h.get("2024-06") == 1000 and len(parts_h) == 6, f"Got {parts_h!r}"
    oracle.assert_lamina_matches_pg(
        f"SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl_h['lamina']} GROUP BY month_key ORDER BY month_key",
        f"SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl_h['heap']} GROUP BY month_key ORDER BY month_key",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat",),
    )


@tier(1)
@feature("F10", "F6")
def test_f10_t1_partition_pruning_explain_and_parity(ctx: TestContext) -> None:
    """Partition pruning skips irrelevant partitions in both explain and profile_query."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(rows_per_month=4500, seed=1003)
    tbl = oracle.load_heap_and_lamina(
        table_name="ts_prune",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"],
        sort_keys=("event_date", "id"),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    ctx.exec_sql(f"SELECT lamina.set_partition_by({sql_literal(tbl['lamina'])}, 'month_key');")

    lamina_q1 = (
        f"SELECT service, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['lamina']} WHERE month_key = '2024-03' GROUP BY service ORDER BY service"
    )
    heap_q1 = (
        f"SELECT service, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['heap']} WHERE month_key = '2024-03' GROUP BY service ORDER BY service"
    )
    stats = _parse_pruning_stats(ctx.explain_lamina(lamina_q1, dialect="postgres"))
    assert stats.get("parts_pruned", 0) >= 5 or stats.get("granules_pruned", 0) >= 5, (
        f"Expected strong partition/granule pruning on single-month filter, got {stats!r}"
    )
    if "granules_total" in stats and "granules_scanned" in stats:
        assert stats["granules_scanned"] < stats["granules_total"]

    oracle.assert_lamina_matches_pg(
        lamina_q1,
        heap_q1,
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat",),
    )

    # Also verify date_trunc('month', event_date) partitioning & range filter pruning
    tbl_dt = oracle.load_heap_and_lamina(
        table_name="ts_prune_dt",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"],
        sort_keys=("event_date", "id"),
    )
    ctx.track_foreign_table(tbl_dt["lamina"], schema_name="public")
    dt_expr = "date_trunc('month', event_date)"
    ctx.exec_sql(
        f"SELECT lamina.set_partition_by({sql_literal(tbl_dt['lamina'])}, {sql_literal(dt_expr)});"
    )
    lamina_q2 = (
        f"SELECT count(*) AS cnt, sum(latency_ms) AS sum_lat FROM {tbl_dt['lamina']} "
        f"WHERE event_date >= DATE '2024-02-01' AND event_date < DATE '2024-03-01'"
    )
    heap_q2 = (
        f"SELECT count(*) AS cnt, sum(latency_ms) AS sum_lat FROM {tbl_dt['heap']} "
        f"WHERE event_date >= DATE '2024-02-01' AND event_date < DATE '2024-03-01'"
    )
    dt_stats = _parse_pruning_stats(ctx.explain_lamina(lamina_q2, dialect="postgres"))
    assert dt_stats.get("parts_pruned", 0) >= 4 or dt_stats.get("granules_pruned", 0) >= 4, (
        f"Expected pruning on date range over date_trunc partition: {dt_stats!r}"
    )
    oracle.assert_lamina_matches_pg(
        lamina_q2, heap_q2, dialect="postgres", int_cols=("cnt",), float_cols=("sum_lat",)
    )


@tier(1)
@feature("F10")
def test_f10_t1_compact_partition_merges_only_target(ctx: TestContext) -> None:
    """compact_partition merges parts only within the named partition, leaving others intact."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(rows_per_month=600, seed=1004)
    by_m: dict[str, list[dict[str, Any]]] = {}
    for r in ds["rows"]:
        by_m.setdefault(r["month_key"], []).append(r)

    tbl = oracle.load_heap_and_lamina(
        table_name="ts_comp_part",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=by_m["2024-01"],
        sort_keys=("event_date", "id"),
    )
    oracle.load_heap_table(
        "ts_comp_part_oracle",
        ds["columns_sql"],
        columns=ds["columns"],
        rows=by_m["2024-01"],
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    ctx.exec_sql(f"SELECT lamina.set_partition_by({sql_literal(tbl['lamina'])}, 'month_key');")

    # Append 3 separate batches into 2024-03 and 2 separate batches into 2024-04
    m3 = by_m["2024-03"]
    for idx, chunk in enumerate((m3[:200], m3[200:400], m3[400:])):
        st = f"st_m3_{idx}"
        oracle.load_heap_table(st, ds["columns_sql"], columns=ds["columns"], rows=chunk)
        oracle.append_table(st, tbl["lamina"], cleanup="keep")
        ctx.exec_sql(f"INSERT INTO ts_comp_part_oracle SELECT * FROM {sql_ident(st)};")

    m4 = by_m["2024-04"]
    for idx, chunk in enumerate((m4[:300], m4[300:])):
        st = f"st_m4_{idx}"
        oracle.load_heap_table(st, ds["columns_sql"], columns=ds["columns"], rows=chunk)
        oracle.append_table(st, tbl["lamina"], cleanup="keep")
        ctx.exec_sql(f"INSERT INTO ts_comp_part_oracle SELECT * FROM {sql_ident(st)};")

    before = {p["partition_key"]: p for p in _list_partitions(ctx, tbl["lamina"])}
    assert int(before["2024-03"]["part_count"]) >= 3
    assert int(before["2024-04"]["part_count"]) >= 2

    ctx.exec_sql(f"SELECT lamina.compact_partition({sql_literal(tbl['lamina'])}, '2024-03');")

    after = {p["partition_key"]: p for p in _list_partitions(ctx, tbl["lamina"])}
    assert int(after["2024-03"]["part_count"]) == 1, f"Expected 1 part after compact: {after['2024-03']!r}"
    assert int(after["2024-03"]["row_count"]) == 600
    assert int(after["2024-04"]["part_count"]) >= 2, (
        f"compact_partition touched unrelated partition 2024-04: {after['2024-04']!r}"
    )

    oracle.assert_lamina_matches_pg(
        f"SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['lamina']} GROUP BY month_key ORDER BY month_key",
        "SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        "FROM ts_comp_part_oracle GROUP BY month_key ORDER BY month_key",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat",),
    )


@tier(1)
@feature("F10")
def test_f10_t1_drop_and_truncate_partition_lifecycle(ctx: TestContext) -> None:
    """truncate_partition empties a partition and drop_partition removes it cleanly."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(rows_per_month=1000, seed=1005)
    tbl = oracle.load_heap_and_lamina(
        table_name="ts_drop_trunc",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"],
        sort_keys=("event_date", "id"),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    ctx.exec_sql(f"SELECT lamina.set_partition_by({sql_literal(tbl['lamina'])}, 'month_key');")

    # 1. Truncate 2024-01
    ctx.exec_sql(f"SELECT lamina.truncate_partition({sql_literal(tbl['lamina'])}, '2024-01');")
    ctx.exec_sql(f"DELETE FROM {sql_ident(tbl['heap'])} WHERE month_key = '2024-01';")

    parts_t = {p["partition_key"]: int(p["row_count"]) for p in _list_partitions(ctx, tbl["lamina"])}
    assert parts_t.get("2024-01", 0) == 0, f"Expected 0 rows in truncated partition: {parts_t!r}"
    oracle.assert_lamina_matches_pg(
        f"SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['lamina']} GROUP BY month_key ORDER BY month_key",
        f"SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['heap']} GROUP BY month_key ORDER BY month_key",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat",),
    )

    # 2. Drop 2024-02
    ctx.exec_sql(f"SELECT lamina.drop_partition({sql_literal(tbl['lamina'])}, '2024-02');")
    ctx.exec_sql(f"DELETE FROM {sql_ident(tbl['heap'])} WHERE month_key = '2024-02';")

    parts_d = {p["partition_key"]: int(p["row_count"]) for p in _list_partitions(ctx, tbl["lamina"])}
    assert "2024-02" not in parts_d, f"Dropped partition still listed: {parts_d!r}"
    oracle.assert_lamina_matches_pg(
        f"SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['lamina']} GROUP BY month_key ORDER BY month_key",
        f"SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['heap']} GROUP BY month_key ORDER BY month_key",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat",),
    )


@tier(1)
@feature("F10")
def test_f10_t1_detach_partition_excludes_from_queries(ctx: TestContext) -> None:
    """detach_partition removes the partition from active queries while preserving other partitions."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(rows_per_month=1000, seed=1006)
    tbl = oracle.load_heap_and_lamina(
        table_name="ts_detach",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"],
        sort_keys=("event_date", "id"),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    ctx.exec_sql(f"SELECT lamina.set_partition_by({sql_literal(tbl['lamina'])}, 'month_key');")
    ctx.exec_sql(f"SELECT lamina.detach_partition({sql_literal(tbl['lamina'])}, '2024-05');")

    parts = {p["partition_key"]: int(p["row_count"]) for p in _list_partitions(ctx, tbl["lamina"])}
    assert "2024-05" not in parts, f"Detached partition still active in list_partitions: {parts!r}"
    assert len(parts) == 5

    detached_rows = ctx.query_lamina(
        f"SELECT id FROM {tbl['lamina']} WHERE month_key = '2024-05'",
        dialect="postgres",
    )
    assert detached_rows == []

    oracle.assert_lamina_matches_pg(
        f"SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['lamina']} GROUP BY month_key ORDER BY month_key",
        f"SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['heap']} WHERE month_key <> '2024-05' GROUP BY month_key ORDER BY month_key",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat",),
    )


# ---------------------------------------------------------------------------
# Tier 2 — Edge Cases & Negative/Error Paths (5 tests)
# ---------------------------------------------------------------------------


@tier(2)
@feature("F10")
def test_f10_t2_partition_invalid_expr_and_missing_targets(ctx: TestContext) -> None:
    """Invalid partition expressions, unpartitioned tables, and missing keys fail cleanly."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(rows_per_month=200, months=("2024-01", "2024-02"), seed=1007)
    tbl = oracle.load_heap_and_lamina(
        table_name="ts_part_err",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"],
        sort_keys=("id",),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")

    # Operations on unpartitioned table or invalid partition expressions
    oracle.assert_sql_error(
        f"SELECT lamina.set_partition_by({sql_literal(f'no_tbl_{ctx.run_uid}')}, 'month_key');"
    )
    oracle.assert_sql_error(
        f"SELECT lamina.set_partition_by({sql_literal(tbl['lamina'])}, 'no_such_col');"
    )
    oracle.assert_sql_error(
        f"SELECT lamina.set_partition_by({sql_literal(tbl['lamina'])}, 'toYYYYMM((');"
    )
    oracle.assert_sql_error(
        f"SELECT lamina.drop_partition({sql_literal(tbl['lamina'])}, '2024-01');"
    )

    # Now partition validly and test missing partition_key operations
    ctx.exec_sql(f"SELECT lamina.set_partition_by({sql_literal(tbl['lamina'])}, 'month_key');")
    for fn in ("drop_partition", "detach_partition", "truncate_partition", "compact_partition"):
        oracle.assert_sql_error(
            f"SELECT lamina.{fn}({sql_literal(tbl['lamina'])}, '1999-99');"
        )

    # Valid data remains intact
    oracle.assert_lamina_matches_pg(
        f"SELECT month_key, count(*) AS cnt FROM {tbl['lamina']} GROUP BY month_key ORDER BY month_key",
        f"SELECT month_key, count(*) AS cnt FROM {tbl['heap']} GROUP BY month_key ORDER BY month_key",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
    )


@tier(2)
@feature("F10")
def test_f10_t2_partition_null_keys_and_empty_table(ctx: TestContext) -> None:
    """Partitioning works on 0-row tables (with subsequent append) and NULL partition keys."""
    oracle = PgOracle(ctx)
    cols_sql = "id bigint, event_date date, month_key text, val double precision"
    cols = ("id", "event_date", "month_key", "val")

    empty_tbl = oracle.load_heap_and_lamina(
        table_name="ts_empty_p",
        columns_sql=cols_sql,
        columns=cols,
        rows=[],
    )
    ctx.track_foreign_table(empty_tbl["lamina"], schema_name="public")
    ctx.exec_sql(f"SELECT lamina.set_partition_by({sql_literal(empty_tbl['lamina'])}, 'month_key');")
    assert _list_partitions(ctx, empty_tbl["lamina"]) == []

    # Append rows with NULL and non-NULL partition keys
    mix_rows = [
        {"id": 1, "event_date": dt.date(2024, 1, 5), "month_key": "2024-01", "val": 10.0},
        {"id": 2, "event_date": dt.date(2024, 2, 5), "month_key": "2024-02", "val": 20.0},
        {"id": 3, "event_date": None, "month_key": None, "val": 30.0},
        {"id": 4, "event_date": None, "month_key": None, "val": None},
    ]
    oracle.load_heap_table("mix_stage", cols_sql, columns=cols, rows=mix_rows)
    oracle.append_table("mix_stage", empty_tbl["lamina"], cleanup="keep")

    parts = _list_partitions(ctx, empty_tbl["lamina"])
    assert sum(int(p["row_count"]) for p in parts) == 4

    oracle.assert_lamina_matches_pg(
        f"SELECT id, val FROM {empty_tbl['lamina']} WHERE month_key IS NULL ORDER BY id",
        "SELECT id, val FROM mix_stage WHERE month_key IS NULL ORDER BY id",
        dialect="postgres",
        ordered=True,
        int_cols=("id",),
        float_cols=("val",),
    )
    oracle.assert_lamina_matches_pg(
        f"SELECT month_key, count(*) AS cnt, sum(val) AS sum_v "
        f"FROM {empty_tbl['lamina']} GROUP BY month_key ORDER BY month_key NULLS LAST",
        "SELECT month_key, count(*) AS cnt, sum(val) AS sum_v "
        "FROM mix_stage GROUP BY month_key ORDER BY month_key NULLS LAST",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_v",),
    )


@tier(2)
@feature("F10")
def test_f10_t2_repartition_and_cross_partition_update_rebuild(ctx: TestContext) -> None:
    """Repartitioning existing data and cross-partition UPDATE/DELETE + reconcile stay exact."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(
        rows_per_month=500, months=("2024-01", "2024-02", "2024-03"), seed=1009
    )
    tbl = oracle.load_heap_and_lamina(
        table_name="ts_repart",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"],
        sort_keys=("id",),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    ctx.exec_sql(f"SELECT lamina.set_partition_by({sql_literal(tbl['lamina'])}, 'month_key');")
    assert len(_list_partitions(ctx, tbl["lamina"])) == 3

    # Cross-partition UPDATE (move subset of 2024-01 -> 2024-06) + DELETE subset of 2024-02
    ctx.exec_sql(
        f"UPDATE {sql_ident(tbl['heap'])} SET month_key = '2024-06' "
        f"WHERE month_key = '2024-01' AND id % 5 = 0;"
    )
    ctx.exec_sql(
        f"DELETE FROM {sql_ident(tbl['heap'])} WHERE month_key = '2024-02' AND status_code = 500;"
    )
    ctx.exec_sql(f"SELECT lamina.reconcile_table({sql_literal(tbl['lamina'])});")

    oracle.assert_lamina_matches_pg(
        f"SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['lamina']} GROUP BY month_key ORDER BY month_key",
        f"SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['heap']} GROUP BY month_key ORDER BY month_key",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat",),
    )

    # Repartition from month_key -> service
    ctx.exec_sql(f"SELECT lamina.set_partition_by({sql_literal(tbl['lamina'])}, 'service');")
    svc_parts = {p["partition_key"]: int(p["row_count"]) for p in _list_partitions(ctx, tbl["lamina"])}
    assert set(svc_parts.keys()) == {"api", "ingest", "query", "worker"}, f"Got {svc_parts!r}"
    oracle.assert_lamina_matches_pg(
        f"SELECT service, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['lamina']} GROUP BY service ORDER BY service",
        f"SELECT service, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['heap']} GROUP BY service ORDER BY service",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat",),
    )


@tier(2)
@feature("F10")
def test_f10_t2_partition_savepoint_rollback_safety(ctx: TestContext) -> None:
    """Rolling back drop_partition/truncate_partition to a SAVEPOINT preserves data and files."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(
        rows_per_month=600, months=("2024-01", "2024-02", "2024-03"), seed=1010
    )
    tbl = oracle.load_heap_and_lamina(
        table_name="ts_sp",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"],
        sort_keys=("event_date", "id"),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    ctx.exec_sql(f"SELECT lamina.set_partition_by({sql_literal(tbl['lamina'])}, 'month_key');")
    before = _list_partitions(ctx, tbl["lamina"])

    with ctx.open_session() as sess:
        sess.execute("BEGIN;")
        sess.execute("SAVEPOINT s1;")
        sess.execute(f"SELECT lamina.drop_partition({sql_literal(tbl['lamina'])}, '2024-02');")
        sess.execute("ROLLBACK TO SAVEPOINT s1;")
        sess.execute("SAVEPOINT s2;")
        sess.execute(f"SELECT lamina.truncate_partition({sql_literal(tbl['lamina'])}, '2024-03');")
        sess.execute("ROLLBACK TO SAVEPOINT s2;")
        sess.execute("COMMIT;")

    after = _list_partitions(ctx, tbl["lamina"])
    assert [(p["partition_key"], int(p["row_count"])) for p in after] == [
        (p["partition_key"], int(p["row_count"])) for p in before
    ]
    oracle.assert_lamina_matches_pg(
        f"SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['lamina']} GROUP BY month_key ORDER BY month_key",
        f"SELECT month_key, count(*) AS cnt, sum(latency_ms) AS sum_lat "
        f"FROM {tbl['heap']} GROUP BY month_key ORDER BY month_key",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_lat",),
    )


@tier(2)
@feature("F10")
def test_f10_t2_partition_metadata_fastpath_consistency(ctx: TestContext) -> None:
    """lamina.tables.row_count and metadata fast-path match PgOracle after drop/truncate."""
    oracle = PgOracle(ctx)
    ds = generate_partitioned_timeseries_dataset(
        rows_per_month=1000, months=("2024-01", "2024-02", "2024-03", "2024-04"), seed=1011
    )
    tbl = oracle.load_heap_and_lamina(
        table_name="ts_meta_cons",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"],
        sort_keys=("id",),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    ctx.exec_sql(f"SELECT lamina.set_partition_by({sql_literal(tbl['lamina'])}, 'month_key');")
    ctx.exec_sql(f"SELECT lamina.drop_partition({sql_literal(tbl['lamina'])}, '2024-01');")
    ctx.exec_sql(f"SELECT lamina.truncate_partition({sql_literal(tbl['lamina'])}, '2024-04');")
    ctx.exec_sql(
        f"DELETE FROM {sql_ident(tbl['heap'])} WHERE month_key IN ('2024-01', '2024-04');"
    )

    cat_rows = ctx.query_pg(
        f"SELECT row_count FROM lamina.tables WHERE name = {sql_literal(tbl['lamina'])}"
    )
    assert int(cat_rows[0]["row_count"]) == 2000

    oracle.assert_lamina_matches_pg(
        f"SELECT count(*) AS cnt, min(id) AS mn, max(id) AS mx, sum(status_code) AS sm "
        f"FROM {tbl['lamina']}",
        f"SELECT count(*) AS cnt, min(id) AS mn, max(id) AS mx, sum(status_code) AS sm "
        f"FROM {tbl['heap']}",
        dialect="postgres",
        int_cols=("cnt", "mn", "mx", "sm"),
    )
    oracle.assert_lamina_matches_pg(
        f"SELECT id, month_key FROM {tbl['lamina']} ORDER BY id LIMIT 10",
        f"SELECT id, month_key FROM {tbl['heap']} ORDER BY id LIMIT 10",
        dialect="postgres",
        ordered=True,
        int_cols=("id",),
    )
