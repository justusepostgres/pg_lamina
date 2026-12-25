"""Tier 1 & Tier 2 E2E tests for Feature F6: EXPLAIN Observability."""
from __future__ import annotations

from decimal import Decimal
import re
from typing import Any

from . import (
    GRANULE_ROWS,
    PgOracle,
    TestContext,
    feature,
    generate_edge_types_dataset,
    generate_star_schema_dataset,
    sql_ident,
    sql_literal,
    tier,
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
    """Extract normalized EXPLAIN telemetry from lamina.explain or EXPLAIN output."""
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
    for norm_key, candidates in (
        ("granules_total", ("granules_total",)),
        ("granules_scanned", ("granules_scanned",)),
        ("granules_pruned", ("granules_pruned",)),
        ("parts_total", ("parts_total",)),
        ("parts_pruned", ("parts_pruned",)),
        ("parts_scanned", ("parts_scanned",)),
        ("rows_scanned", ("rows_scanned",)),
    ):
        val = _get_any(candidates)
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


# ---------------------------------------------------------------------------
# Tier 1 — Core Happy Paths (6 tests)
# ---------------------------------------------------------------------------


@tier(1)
@feature("F6")
def test_f6_t1_explain_fast_path_vs_generic(ctx: TestContext) -> None:
    """lamina.explain distinguishes fast_path from generic and reports valid granule counts."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=25000, num_users=200, num_products=50, seed=601)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_fp_gen",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")
    us = oracle.load_heap_and_lamina(
        table_name="us_fp_gen",
        columns_sql=ds["dim_users"]["columns_sql"],
        columns=ds["dim_users"]["columns"],
        rows=ds["dim_users"]["rows"],
        sort_keys=("user_id",),
    )
    ctx.track_foreign_table(us["lamina"], schema_name="public")

    fast_lamina_sql = (
        f"SELECT region, count(*) AS cnt, sum(amount) AS total_amt "
        f"FROM {ev['lamina']} GROUP BY region"
    )
    fast_heap_sql = (
        f"SELECT region, count(*) AS cnt, sum(amount) AS total_amt "
        f"FROM {ev['heap']} GROUP BY region"
    )
    fast_metrics = _parse_explain_metrics(ctx.explain_lamina(fast_lamina_sql, dialect="postgres"))
    assert fast_metrics.get("execution_path") == "fast_path", (
        f"Expected fast_path in lamina.explain, got: {fast_metrics!r}"
    )
    _assert_granule_invariants(fast_metrics, min_total=4)
    oracle.assert_lamina_matches_pg(
        fast_lamina_sql,
        fast_heap_sql,
        dialect="postgres",
        int_cols=("cnt",),
        float_cols=("total_amt",),
    )

    generic_lamina_sql = (
        f"SELECT u.country, count(*) AS cnt, sum(e.amount * 1.1) AS adj_amt "
        f"FROM {ev['lamina']} e INNER JOIN {us['lamina']} u ON e.user_id = u.user_id "
        f"GROUP BY u.country"
    )
    generic_heap_sql = (
        f"SELECT u.country, count(*) AS cnt, sum(e.amount * 1.1) AS adj_amt "
        f"FROM {ev['heap']} e INNER JOIN {us['heap']} u ON e.user_id = u.user_id "
        f"GROUP BY u.country"
    )
    generic_metrics = _parse_explain_metrics(
        ctx.explain_lamina(generic_lamina_sql, dialect="postgres")
    )
    assert generic_metrics.get("execution_path") == "generic", (
        f"Expected generic in lamina.explain, got: {generic_metrics!r}"
    )
    _assert_granule_invariants(generic_metrics, min_total=4)
    oracle.assert_lamina_matches_pg(
        generic_lamina_sql,
        generic_heap_sql,
        dialect="postgres",
        int_cols=("cnt",),
        float_cols=("adj_amt",),
    )


@tier(1)
@feature("F6")
def test_f6_t1_explain_metadata_only_path(ctx: TestContext) -> None:
    """Unfiltered fixed-width aggregates report metadata_only with 0 granules scanned."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=25000, num_users=100, num_products=25, seed=602)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_meta",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")

    lamina_sql = (
        f"SELECT count(*) AS cnt, min(event_id) AS min_id, max(event_id) AS max_id, "
        f"sum(qty) AS sum_qty, avg(amount) AS avg_amt FROM {ev['lamina']}"
    )
    heap_sql = (
        f"SELECT count(*) AS cnt, min(event_id) AS min_id, max(event_id) AS max_id, "
        f"sum(qty) AS sum_qty, avg(amount) AS avg_amt FROM {ev['heap']}"
    )
    metrics = _parse_explain_metrics(ctx.explain_lamina(lamina_sql, dialect="postgres"))
    assert metrics.get("execution_path") == "metadata_only", (
        f"Expected metadata_only, got: {metrics!r}"
    )
    _assert_granule_invariants(metrics, min_total=4)
    assert metrics["granules_scanned"] == 0, (
        f"Expected 0 granules scanned for metadata_only, got {metrics!r}"
    )
    oracle.assert_lamina_matches_pg(
        lamina_sql,
        heap_sql,
        dialect="postgres",
        int_cols=("cnt", "min_id", "max_id", "sum_qty"),
        float_cols=("avg_amt",),
    )


@tier(1)
@feature("F6")
def test_f6_t1_explain_granule_pruning_sorted(ctx: TestContext) -> None:
    """Selective range predicates prune sorted granules in both fast_path and generic."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=35000, num_users=100, num_products=25, seed=603)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_prune",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")

    # 35,000 rows / 8,192 = 5 granules; [30000, 31000] lives in granule index 3 (4th granule).
    fp_lamina = (
        f"SELECT count(*) AS cnt, sum(qty) AS sum_qty "
        f"FROM {ev['lamina']} WHERE event_id >= 30000 AND event_id <= 31000"
    )
    fp_heap = (
        f"SELECT count(*) AS cnt, sum(qty) AS sum_qty "
        f"FROM {ev['heap']} WHERE event_id >= 30000 AND event_id <= 31000"
    )
    fp_metrics = _parse_explain_metrics(ctx.explain_lamina(fp_lamina, dialect="postgres"))
    assert fp_metrics.get("execution_path") == "fast_path", f"Got {fp_metrics!r}"
    _assert_granule_invariants(fp_metrics, min_total=5)
    assert fp_metrics["granules_pruned"] >= 3, f"Expected >=3 pruned granules: {fp_metrics!r}"
    assert 1 <= fp_metrics["granules_scanned"] <= 2, f"Expected 1..2 scanned: {fp_metrics!r}"
    oracle.assert_lamina_matches_pg(
        fp_lamina, fp_heap, dialect="postgres", int_cols=("cnt", "sum_qty")
    )

    gen_lamina = (
        f"SELECT event_id, amount * 2.0 AS dbl_amt "
        f"FROM {ev['lamina']} WHERE event_id BETWEEN 30000 AND 30500 ORDER BY event_id"
    )
    gen_heap = (
        f"SELECT event_id, amount * 2.0 AS dbl_amt "
        f"FROM {ev['heap']} WHERE event_id BETWEEN 30000 AND 30500 ORDER BY event_id"
    )
    gen_metrics = _parse_explain_metrics(ctx.explain_lamina(gen_lamina, dialect="postgres"))
    assert gen_metrics.get("execution_path") == "generic", f"Got {gen_metrics!r}"
    _assert_granule_invariants(gen_metrics, min_total=5)
    assert gen_metrics["granules_pruned"] >= 3, f"Expected >=3 pruned granules: {gen_metrics!r}"
    assert 1 <= gen_metrics["granules_scanned"] <= 2, f"Expected 1..2 scanned: {gen_metrics!r}"
    oracle.assert_lamina_matches_pg(
        gen_lamina,
        gen_heap,
        dialect="postgres",
        ordered=True,
        int_cols=("event_id",),
        float_cols=("dbl_amt",),
    )


@tier(1)
@feature("F6")
def test_f6_t1_profile_query_telemetry_json(ctx: TestContext) -> None:
    """lamina.profile_query emits JSONB ExecStats consistent with lamina.explain."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=35000, num_users=100, num_products=25, seed=604)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_prof",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")

    queries = [
        ("metadata_only", f"SELECT count(*) AS cnt, min(event_id) AS mn FROM {ev['lamina']}"),
        (
            "fast_path",
            f"SELECT region, count(*) AS cnt FROM {ev['lamina']} WHERE event_id >= 32000 GROUP BY region",
        ),
        (
            "generic",
            f"SELECT event_id, amount + 5.0 AS adj FROM {ev['lamina']} WHERE event_id BETWEEN 32000 AND 32100 ORDER BY event_id",
        ),
    ]
    for expected_path, sql in queries:
        prof = ctx.profile_lamina(sql, dialect="postgres")
        assert prof.get("engine") == "native_v2", f"Unexpected profile engine: {prof!r}"
        assert isinstance(prof.get("row_count"), (int, Decimal)), f"Missing row_count: {prof!r}"
        assert isinstance(prof.get("rows"), list), f"Missing rows list: {prof!r}"
        assert len(prof["rows"]) == int(prof["row_count"])

        p_stats = _extract_profile_stats(prof)
        e_stats = _parse_explain_metrics(ctx.explain_lamina(sql, dialect="postgres"))
        assert p_stats.get("execution_path") == expected_path, (
            f"Expected {expected_path} in profile_query, got {p_stats!r} (full={prof!r})"
        )
        assert e_stats.get("execution_path") == expected_path
        _assert_granule_invariants(p_stats, min_total=5)
        assert p_stats["granules_total"] == e_stats["granules_total"]
        assert p_stats["granules_scanned"] == e_stats["granules_scanned"]
        assert p_stats["granules_pruned"] == e_stats["granules_pruned"]
        assert "parts_total" in p_stats and "parts_pruned" in p_stats
        assert p_stats["parts_total"] >= 1 and p_stats["parts_pruned"] >= 0


@tier(1)
@feature("F6", "F8")
def test_f6_t1_fdw_explain_foreign_scan(ctx: TestContext) -> None:
    """PostgreSQL EXPLAIN and EXPLAIN ANALYZE surface Lamina Path and granule pruning on FDW."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=35000, num_users=100, num_products=25, seed=605)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_fdw_exp",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
        create_fdw=True,
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")

    fdw_sql = (
        f"SELECT event_id, amount FROM {sql_ident(ev['fdw'])} "
        f"WHERE event_id >= 32000 ORDER BY event_id"
    )
    heap_sql = (
        f"SELECT event_id, amount FROM {sql_ident(ev['heap'])} "
        f"WHERE event_id >= 32000 ORDER BY event_id"
    )
    for analyze in (False, True):
        lines = ctx.explain_sql(fdw_sql, analyze=analyze)
        joined = "\n".join(lines)
        assert "foreign scan" in joined.lower(), f"Expected Foreign Scan in EXPLAIN: {joined}"
        metrics = _parse_explain_metrics(lines)
        assert metrics.get("execution_path") in ("fast_path", "generic", "metadata_only"), (
            f"Missing Lamina Path in FDW EXPLAIN (analyze={analyze}): {joined}"
        )
        assert "granules_scanned" in metrics and "granules_pruned" in metrics, (
            f"Missing Granules Scanned/Pruned in FDW EXPLAIN (analyze={analyze}): {joined}"
        )
        assert metrics["granules_pruned"] >= 3, (
            f"Expected >= 3 granules pruned on FDW selective filter: {metrics!r}"
        )
        assert metrics["granules_scanned"] >= 1

    oracle.assert_fdw_matches_pg(
        fdw_sql,
        heap_sql,
        ordered=True,
        int_cols=("event_id",),
        float_cols=("amount",),
    )


@tier(1)
@feature("F6")
def test_f6_t1_explain_multi_part_pruning(ctx: TestContext) -> None:
    """Multi-part tables report Parts Total / Parts Pruned and prune out-of-range parts."""
    oracle = PgOracle(ctx)
    part1_rows = [
        {"id": i, "grp": f"g{i % 4}", "val": float(i * 1.5)}
        for i in range(1, 2 * GRANULE_ROWS + 1)
    ]
    part2_rows = [
        {"id": i, "grp": f"g{i % 4}", "val": float(i * 1.5)}
        for i in range(2 * GRANULE_ROWS + 1, 4 * GRANULE_ROWS + 1)
    ]
    cols_sql = "id bigint, grp text, val double precision"
    cols = ("id", "grp", "val")

    tbl = oracle.load_heap_and_lamina(
        table_name="mp_base",
        columns_sql=cols_sql,
        columns=cols,
        rows=part1_rows,
        sort_keys=("id",),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    oracle.load_heap_table("mp_stage", cols_sql, columns=cols, rows=part2_rows)
    oracle.append_table("mp_stage", tbl["lamina"], cleanup="keep")

    # Oracle heap combining both batches
    oracle.load_heap_table("mp_full_oracle", cols_sql, columns=cols, rows=part1_rows + part2_rows)

    lamina_sql = f"SELECT id, grp, val FROM {tbl['lamina']} WHERE id >= 25000 ORDER BY id"
    heap_sql = f"SELECT id, grp, val FROM mp_full_oracle WHERE id >= 25000 ORDER BY id"

    metrics = _parse_explain_metrics(ctx.explain_lamina(lamina_sql, dialect="postgres"))
    _assert_granule_invariants(metrics, min_total=4)
    assert metrics["granules_pruned"] >= 2, f"Expected >=2 granules pruned: {metrics!r}"
    assert "parts_total" in metrics and "parts_pruned" in metrics, (
        f"Expected Parts Total / Parts Pruned in explain output: {metrics!r}"
    )
    assert metrics["parts_total"] >= 2, f"Expected >=2 parts: {metrics!r}"
    assert metrics["parts_pruned"] >= 1, f"Expected >=1 pruned part: {metrics!r}"
    if "parts_scanned" in metrics:
        assert metrics["parts_scanned"] + metrics["parts_pruned"] == metrics["parts_total"]

    oracle.assert_lamina_matches_pg(
        lamina_sql,
        heap_sql,
        dialect="postgres",
        ordered=True,
        int_cols=("id",),
        float_cols=("val",),
    )


# ---------------------------------------------------------------------------
# Tier 2 — Edge Cases & Negative/Error Paths (5 tests)
# ---------------------------------------------------------------------------


@tier(2)
@feature("F6")
def test_f6_t2_explain_contradictory_predicate(ctx: TestContext) -> None:
    """Contradictory range predicates prune all granules and scan 0 granules."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=35000, num_users=50, num_products=20, seed=607)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_contra",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")

    lamina_sql = (
        f"SELECT event_id, amount FROM {ev['lamina']} "
        f"WHERE event_id > 100 AND event_id < 50"
    )
    metrics = _parse_explain_metrics(ctx.explain_lamina(lamina_sql, dialect="postgres"))
    _assert_granule_invariants(metrics, min_total=5)
    assert metrics["granules_scanned"] == 0, (
        f"Expected 0 granules scanned for contradictory filter, got {metrics!r}"
    )
    assert metrics["granules_pruned"] == metrics["granules_total"]
    rows = ctx.query_lamina(lamina_sql, dialect="postgres")
    assert rows == [], f"Expected empty result for contradictory predicate, got {rows!r}"


@tier(2)
@feature("F6")
def test_f6_t2_explain_empty_table(ctx: TestContext) -> None:
    """lamina.explain and lamina.profile_query handle 0-row tables cleanly."""
    oracle = PgOracle(ctx)
    tbl = oracle.load_heap_and_lamina(
        table_name="ev_empty",
        columns_sql="id bigint, grp text, amount double precision",
        columns=("id", "grp", "amount"),
        rows=[],
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")

    for sql in (
        f"SELECT count(*) AS cnt FROM {tbl['lamina']}",
        f"SELECT id, amount * 2.0 AS dbl FROM {tbl['lamina']} WHERE id > 0",
    ):
        metrics = _parse_explain_metrics(ctx.explain_lamina(sql, dialect="postgres"))
        _assert_granule_invariants(metrics, min_total=0)
        assert metrics["granules_total"] == 0
        assert metrics["granules_scanned"] == 0
        assert metrics["granules_pruned"] == 0

        prof = ctx.profile_lamina(sql, dialect="postgres")
        p_stats = _extract_profile_stats(prof)
        assert int(prof["row_count"]) == (1 if "count(*)" in sql else 0)
        assert "granules_total" in p_stats and p_stats["granules_total"] == 0, (
            f"Expected granules_total == 0 in profile_query, got {p_stats!r}"
        )
        assert "parts_total" in p_stats and p_stats["parts_total"] == 0, (
            f"Expected parts_total == 0 in profile_query, got {p_stats!r}"
        )


@tier(2)
@feature("F6")
def test_f6_t2_explain_nan_negzero_null_pruning(ctx: TestContext) -> None:
    """Zone-map pruning remains sound for NaN, -0.0, Infinity, and NULL across granules."""
    oracle = PgOracle(ctx)
    edge = generate_edge_types_dataset()
    base_rows = edge["rows"]

    # Build 3 sorted granules:
    # Granule 0 (id 1..9000): finite positive/negative floats (no -0.0, no NaN, no NULL)
    # Granule 1 (id 9001..18000): includes -0.0 and NaN
    # Granule 2 (id 18001..27000): includes NULL, Infinity, -Infinity
    rows: list[dict[str, Any]] = []
    for i in range(1, 27001):
        if i <= 9000:
            fval: float | None = float((i % 100) + 1)
        elif i <= 18000:
            if i == 12000:
                fval = -0.0
            elif i == 12001:
                fval = float("nan")
            else:
                fval = float((i % 50) + 10.5)
        else:
            if i == 21000:
                fval = None
            elif i == 21001:
                fval = float("inf")
            elif i == 21002:
                fval = float("-inf")
            else:
                fval = float((i % 50) + 20.5)
        template = dict(base_rows[i % len(base_rows)])
        template["id"] = i
        template["f64"] = fval
        rows.append(template)

    tbl = oracle.load_heap_and_lamina(
        table_name="edge_3g",
        columns_sql=edge["columns_sql"],
        columns=edge["columns"],
        rows=rows,
        sort_keys=("id",),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")

    # 1. f64 = 0.0 must NOT prune the granule containing -0.0!
    sql_negzero = f"SELECT id, f64 FROM {tbl['lamina']} WHERE f64 = 0.0 ORDER BY id"
    heap_negzero = f"SELECT id, f64 FROM {tbl['heap']} WHERE f64 = 0.0 ORDER BY id"
    m_nz = _parse_explain_metrics(ctx.explain_lamina(sql_negzero, dialect="postgres"))
    _assert_granule_invariants(m_nz, min_total=4)
    assert m_nz["granules_scanned"] >= 1
    oracle.assert_lamina_matches_pg(
        sql_negzero, heap_negzero, dialect="postgres", ordered=True, int_cols=("id",), float_cols=("f64",)
    )

    # 2. f64 IS NULL
    sql_null = f"SELECT id, f64 FROM {tbl['lamina']} WHERE f64 IS NULL ORDER BY id"
    heap_null = f"SELECT id, f64 FROM {tbl['heap']} WHERE f64 IS NULL ORDER BY id"
    m_null = _parse_explain_metrics(ctx.explain_lamina(sql_null, dialect="postgres"))
    _assert_granule_invariants(m_null, min_total=4)
    assert m_null["granules_scanned"] >= 1
    oracle.assert_lamina_matches_pg(
        sql_null, heap_null, dialect="postgres", ordered=True, int_cols=("id",), float_cols=("f64",)
    )

    # 3. ClickHouse isNaN(f64)
    sql_nan_ch = f"SELECT id FROM {tbl['lamina']} WHERE isNaN(f64) ORDER BY id"
    heap_nan_pg = f"SELECT id FROM {tbl['heap']} WHERE f64 = 'NaN'::double precision ORDER BY id"
    m_nan = _parse_explain_metrics(ctx.explain_lamina(sql_nan_ch, dialect="clickhouse"))
    _assert_granule_invariants(m_nan, min_total=4)
    assert m_nan["granules_scanned"] >= 1
    oracle.assert_lamina_matches_pg(
        sql_nan_ch, heap_nan_pg, dialect="clickhouse", ordered=True, int_cols=("id",)
    )


@tier(2)
@feature("F6", "F1", "F3", "F4", "F5")
def test_f6_t2_explain_dialects_join_window_totals(ctx: TestContext) -> None:
    """lamina.explain works on ClickHouse PREWHERE + WITH TOTALS and Postgres JOIN + WINDOW."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=25000, num_users=150, num_products=30, seed=609)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_dial",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")
    us = oracle.load_heap_and_lamina(
        table_name="us_dial",
        columns_sql=ds["dim_users"]["columns_sql"],
        columns=ds["dim_users"]["columns"],
        rows=ds["dim_users"]["rows"],
        sort_keys=("user_id",),
    )
    ctx.track_foreign_table(us["lamina"], schema_name="public")

    ch_sql = (
        f"SELECT region, count() AS cnt, sum(amount) AS total_amt "
        f"FROM {ev['lamina']} PREWHERE is_paid = true "
        f"GROUP BY region WITH TOTALS"
    )
    ch_metrics = _parse_explain_metrics(ctx.explain_lamina(ch_sql, dialect="clickhouse"))
    assert ch_metrics.get("execution_path") == "generic", f"Got {ch_metrics!r}"
    _assert_granule_invariants(ch_metrics, min_total=4)

    pg_sql = (
        f"SELECT e.event_id, u.country, "
        f"row_number() OVER (PARTITION BY u.country ORDER BY e.event_id) AS rn "
        f"FROM {ev['lamina']} e LEFT JOIN {us['lamina']} u ON e.user_id = u.user_id "
        f"WHERE e.event_id <= 200"
    )
    pg_metrics = _parse_explain_metrics(ctx.explain_lamina(pg_sql, dialect="postgres"))
    assert pg_metrics.get("execution_path") == "generic", f"Got {pg_metrics!r}"
    _assert_granule_invariants(pg_metrics, min_total=4)


@tier(2)
@feature("F6")
def test_f6_t2_explain_invalid_sql_and_missing_table(ctx: TestContext) -> None:
    """lamina.explain and lamina.profile_query fail cleanly on invalid SQL without poisoning session."""
    oracle = PgOracle(ctx)
    tbl = oracle.load_heap_and_lamina(
        table_name="ev_err",
        columns_sql="id bigint, val double precision",
        columns=("id", "val"),
        rows=[{"id": i, "val": float(i)} for i in range(1, 50)],
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    missing_tbl = f"no_such_tbl_{ctx.run_uid}"

    lname = tbl["lamina"]
    oracle.assert_sql_error(
        f"SELECT line FROM lamina.explain({sql_literal(f'SELECT * FROM {missing_tbl}')}) AS line;",
        expected_substrings=("not found", "does not exist", "unknown", "table"),
    )
    oracle.assert_sql_error(
        "SELECT line FROM lamina.explain('SELEC * FROM broken') AS line;",
    )
    oracle.assert_sql_error(
        f"SELECT line FROM lamina.explain({sql_literal(f'DELETE FROM {lname}')}) AS line;",
    )
    oracle.assert_sql_error(
        f"SELECT lamina.profile_query({sql_literal(f'SELECT * FROM {missing_tbl}')});",
        expected_substrings=("not found", "does not exist", "unknown", "table"),
    )

    # Confirm cluster/bgworker & session remain healthy after explain/profile errors
    ok = _parse_explain_metrics(
        ctx.explain_lamina(f"SELECT count(*) AS cnt FROM {tbl['lamina']}", dialect="postgres")
    )
    assert ok.get("execution_path") in ("metadata_only", "fast_path", "generic")
