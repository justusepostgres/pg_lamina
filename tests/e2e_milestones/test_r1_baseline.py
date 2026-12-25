"""Tier 1 & Tier 2 E2E tests for F2: Regression baseline (generic, types, ingest, reconcile)."""
from __future__ import annotations

import datetime as dt
from pathlib import Path

from . import (
    GRANULE_ROWS,
    PgOracle,
    TestContext,
    feature,
    generate_edge_types_dataset,
    generate_star_schema_dataset,
    sql_literal,
    tier,
    write_parquet_file,
)


# ---------------------------------------------------------------------------
# Tier 1: Core Happy Paths (>= 5 tests for F2)
# ---------------------------------------------------------------------------


@tier(1)
@feature("F2")
def test_f2_generic_arithmetic_boolean_case_expressions(ctx: TestContext) -> None:
    """Generic evaluator arithmetic, boolean logic, and CASE expressions match PgOracle."""
    oracle = PgOracle(ctx)
    rows = [
        {"id": 1, "a": 15, "b": 4, "flag": True, "tag": "x"},
        {"id": 2, "a": 7, "b": -3, "flag": True, "tag": "y"},
        {"id": 3, "a": 20, "b": 5, "flag": False, "tag": "x"},
        {"id": 4, "a": 12, "b": -1, "flag": True, "tag": None},
        {"id": 5, "a": None, "b": 2, "flag": True, "tag": "z"},
    ]
    loaded = oracle.load_heap_and_lamina(
        table_name="expr_tbl",
        columns_sql="id integer, a integer, b integer, flag boolean, tag text",
        rows=rows,
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    sql_tpl = (
        "SELECT id, "
        "(a * 3 - b) + (a % 5) AS arith_val, "
        "(flag AND (a > 10 OR b < 0) AND NOT (tag IS NULL)) AS bool_val, "
        "CASE WHEN a IS NULL THEN 'missing' WHEN a >= 15 THEN 'high' ELSE 'low' END AS searched_case, "
        "CASE tag WHEN 'x' THEN 100 WHEN 'y' THEN 200 ELSE 0 END AS simple_case "
        "FROM {tbl} ORDER BY id ASC"
    )
    for dialect in ("postgres", "clickhouse"):
        oracle.assert_lamina_matches_pg(
            lamina_sql=sql_tpl.format(tbl=lam),
            pg_sql=sql_tpl.format(tbl=heap),
            dialect=dialect,
            ordered=True,
            int_cols=("id", "arith_val", "simple_case"),
            context=f"generic arithmetic/boolean/CASE ({dialect})",
        )


@tier(1)
@feature("F2")
def test_f2_special_floats_nan_inf_neg_zero_roundtrip_and_ordering(ctx: TestContext) -> None:
    """NaN, Infinity, -Infinity, and -0.0 round-trip, order, and group identically to PostgreSQL."""
    oracle = PgOracle(ctx)
    ds = generate_edge_types_dataset()
    loaded = oracle.load_heap_and_lamina(
        table_name="edge_types",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"],
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    # Round-trip all 10 supported PG column types + special floats
    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT id, b, s16, i32, i64, f64, d, ts, t, vc, ch "
            f"FROM {lam} ORDER BY id ASC"
        ),
        pg_sql=(
            f"SELECT id, b, s16, i32, i64, f64, d, ts, t, vc, ch "
            f"FROM {heap} ORDER BY id ASC"
        ),
        dialect="postgres",
        ordered=True,
        int_cols=("id", "s16", "i32", "i64"),
        float_cols=("f64",),
        bpchar_cols=("ch",),
        timestamp_cols=("ts",),
        context="edge_types round-trip",
    )

    # Ordering across -Infinity < -0.0/0.0 < +Infinity < NaN < NULL
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, f64 FROM {lam} ORDER BY f64 ASC NULLS LAST, id ASC",
        pg_sql=f"SELECT id, f64 FROM {heap} ORDER BY f64 ASC NULLS LAST, id ASC",
        dialect="clickhouse",
        ordered=True,
        int_cols=("id",),
        float_cols=("f64",),
        context="special float ASC NULLS LAST ordering",
    )
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, f64 FROM {lam} ORDER BY f64 DESC, id ASC",
        pg_sql=f"SELECT id, f64 FROM {heap} ORDER BY f64 DESC, id ASC",
        dialect="postgres",
        ordered=True,
        int_cols=("id",),
        float_cols=("f64",),
        context="special float DESC NULLS FIRST ordering",
    )

    # Equality (-0.0 = 0.0) and GROUP BY f64 (NaN groups together, NULL separate, -0.0 == 0.0)
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, f64 FROM {lam} WHERE f64 = 0.0 ORDER BY id ASC",
        pg_sql=f"SELECT id, f64 FROM {heap} WHERE f64 = 0.0 ORDER BY id ASC",
        dialect="postgres",
        ordered=True,
        int_cols=("id",),
        float_cols=("f64",),
        context="-0.0 equals 0.0 predicate",
    )

    # Explicit duplicate NaNs + -0.0 via SQL INSERT
    dup_tbl = "dup_special_floats"
    oracle.load_heap_table(
        dup_tbl,
        "id integer, f double precision",
        rows_sql=(
            "INSERT INTO {heap} VALUES "
            "(1, 'NaN'::double precision), "
            "(2, 'NaN'::double precision), "
            "(3, 'Infinity'::double precision), "
            "(4, '-Infinity'::double precision), "
            "(5, -0.0::double precision), "
            "(6, 0.0::double precision), "
            "(7, NULL);"
        ),
    )
    dup_lam = oracle.convert_table(dup_tbl, ctx.new_lamina_name("dup_flt"))
    dup_heap = f'"{ctx.schema_name}"."{dup_tbl}"'
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT f, count(*) AS cnt FROM {dup_lam} GROUP BY f",
        pg_sql=f"SELECT f, count(*) AS cnt FROM {dup_heap} GROUP BY f",
        dialect="postgres",
        int_cols=("cnt",),
        float_cols=("f",),
        context="GROUP BY special floats (NaN/Inf/-0.0/NULL)",
    )


@tier(1)
@feature("F2")
def test_f2_bpchar_and_varchar_trailing_space_and_truncation(ctx: TestContext) -> None:
    """bpchar ignores trailing spaces while varchar/text preserve them; trailing spaces truncate cleanly on ingest."""
    oracle = PgOracle(ctx)
    rows = [
        {"id": 1, "ch": "OK", "vc": "pad", "t": "pad"},
        {"id": 2, "ch": "OK  ", "vc": "pad ", "t": "pad "},
        {"id": 3, "ch": "    ", "vc": "", "t": ""},
        {"id": 4, "ch": "XYZW", "vc": "xyzw", "t": "xyzw"},
    ]
    loaded = oracle.load_heap_and_lamina(
        table_name="char_types_tbl",
        columns_sql="id integer, ch char(4), vc varchar(16), t text",
        rows=rows,
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    # bpchar equality ignores trailing spaces
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, ch FROM {lam} WHERE ch = 'OK   ' ORDER BY id ASC",
        pg_sql=f"SELECT id, ch FROM {heap} WHERE ch = 'OK   ' ORDER BY id ASC",
        dialect="postgres",
        ordered=True,
        int_cols=("id",),
        bpchar_cols=("ch",),
        context="bpchar trailing-space-insensitive filter",
    )

    # bpchar GROUP BY merges 'OK' and 'OK  '
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT ch, count(*) AS cnt FROM {lam} GROUP BY ch",
        pg_sql=f"SELECT ch, count(*) AS cnt FROM {heap} GROUP BY ch",
        dialect="postgres",
        int_cols=("cnt",),
        bpchar_cols=("ch",),
        context="bpchar GROUP BY trailing-space folding",
    )

    # varchar equality is trailing-space-sensitive
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, vc FROM {lam} WHERE vc = 'pad' ORDER BY id ASC",
        pg_sql=f"SELECT id, vc FROM {heap} WHERE vc = 'pad' ORDER BY id ASC",
        dialect="postgres",
        ordered=True,
        int_cols=("id",),
        context="varchar trailing-space-sensitive filter",
    )

    # Parquet ingest with schema_table truncates trailing spaces past width=4 cleanly
    tmp_dir: Path = ctx.make_tmp_dir("pq_trunc")
    pq_path = tmp_dir / "trunc.parquet"
    write_parquet_file(
        pq_path,
        [
            ("id", "i32", [1, 2]),
            ("ch", "utf8", ["AB    ", "XYZW  "]),
            ("vc", "utf8", ["PQ    ", "1234  "]),
        ],
    )
    schema_tbl = oracle.load_heap_table(
        "trunc_schema",
        "id integer, ch char(4), vc varchar(4)",
        rows=[
            {"id": 1, "ch": "AB    ", "vc": "PQ    "},
            {"id": 2, "ch": "XYZW  ", "vc": "1234  "},
        ],
    )
    lam_pq = ctx.new_lamina_name("pq_trunc_lam")
    ingested = oracle.ingest_parquet(pq_path, lam_pq, schema_table=f"{ctx.schema_name}.trunc_schema")
    assert ingested == 2
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, ch, vc FROM {lam_pq} ORDER BY id ASC",
        pg_sql=f"SELECT id, ch, vc FROM {schema_tbl} ORDER BY id ASC",
        dialect="postgres",
        ordered=True,
        int_cols=("id",),
        bpchar_cols=("ch",),
        context="Parquet ingest char(4)/varchar(4) trailing-space truncation",
    )


@tier(1)
@feature("F2")
def test_f2_convert_append_reconcile_end_to_end(ctx: TestContext) -> None:
    """convert_table, convert_table_sorted, append_table, and reconcile_table/compact_table preserve exact rows."""
    oracle = PgOracle(ctx)
    init_rows = [
        {"id": i, "grp": ("a", "b", "c")[i % 3], "val": i * 10}
        for i in range(1, 51)
    ]
    delta_rows = [
        {"id": i, "grp": ("a", "b", "c")[i % 3], "val": i * 10}
        for i in range(51, 81)
    ]

    # 2-arg convert_table
    loaded_unsorted = oracle.load_heap_and_lamina(
        table_name="base_unsorted",
        columns_sql="id integer, grp text, val integer",
        rows=init_rows,
    )
    # 3-arg convert_table_sorted
    loaded_sorted = oracle.load_heap_and_lamina(
        table_name="base_sorted",
        columns_sql="id integer, grp text, val integer",
        rows=init_rows + delta_rows,
        sort_keys=("grp", "id"),
    )

    # Append delta rows to unsorted table & also to PG reference table
    oracle.load_heap_table(
        "delta_stage",
        "id integer, grp text, val integer",
        rows=delta_rows,
    )
    appended = oracle.append_table("delta_stage", loaded_unsorted["lamina"], cleanup="drop")
    assert appended == len(delta_rows)

    # Reconcile and compact
    ctx.exec_sql(f"SELECT lamina.reconcile_table({sql_literal(loaded_unsorted['lamina'])});")
    ctx.exec_sql(f"SELECT lamina.compact_table({sql_literal(loaded_unsorted['lamina'])});")

    # Combined expected oracle is base_sorted's heap table (80 rows)
    expected_heap = loaded_sorted["qualified_heap"]
    for label, lam_name in (
        ("reconciled unsorted", loaded_unsorted["lamina"]),
        ("convert_table_sorted", loaded_sorted["lamina"]),
    ):
        oracle.assert_lamina_matches_pg(
            lamina_sql=f"SELECT grp, count(*) AS cnt, sum(val) AS sum_val FROM {lam_name} GROUP BY grp ORDER BY grp ASC",
            pg_sql=f"SELECT grp, count(*) AS cnt, sum(val) AS sum_val FROM {expected_heap} GROUP BY grp ORDER BY grp ASC",
            dialect="postgres",
            ordered=True,
            int_cols=("cnt", "sum_val"),
            context=label,
        )
        oracle.assert_lamina_matches_pg(
            lamina_sql=f"SELECT id, grp, val FROM {lam_name} ORDER BY id ASC",
            pg_sql=f"SELECT id, grp, val FROM {expected_heap} ORDER BY id ASC",
            dialect="postgres",
            ordered=True,
            int_cols=("id", "val"),
            context=f"{label} full scan",
        )


@tier(1)
@feature("F2")
def test_f2_ingest_parquet_with_sort_keys_and_schema_table(ctx: TestContext) -> None:
    """ingest_parquet loads stdlib Parquet v1 with sort_keys and schema_table matching PgOracle."""
    oracle = PgOracle(ctx)
    rows = [
        {
            "id": 1,
            "grp": "b",
            "flag": True,
            "s32": 100,
            "big": 9007199254740995,
            "flt": 1.25,
            "d": dt.date(2024, 1, 15),
            "ts": dt.datetime(2024, 1, 15, 9, 30, 0),
            "txt": "hello",
            "ch": "A   ",
            "vc": "café",
        },
        {
            "id": 2,
            "grp": "a",
            "flag": False,
            "s32": -42,
            "big": -9007199254740997,
            "flt": -3.5,
            "d": dt.date(2024, 2, 29),
            "ts": dt.datetime(2024, 2, 29, 23, 59, 59),
            "txt": "🚀日本語",
            "ch": "BC  ",
            "vc": "pro",
        },
        {
            "id": 3,
            "grp": "a",
            "flag": None,
            "s32": None,
            "big": None,
            "flt": None,
            "d": None,
            "ts": None,
            "txt": None,
            "ch": None,
            "vc": None,
        },
    ]

    tmp_dir: Path = ctx.make_tmp_dir("pq_ingest")
    pq_path = tmp_dir / "typed.parquet"
    write_parquet_file(
        pq_path,
        [
            ("id", "i32", [r["id"] for r in rows]),
            ("grp", "utf8", [r["grp"] for r in rows]),
            ("flag", "bool", [r["flag"] for r in rows]),
            ("s32", "i32", [r["s32"] for r in rows]),
            ("big", "i64", [r["big"] for r in rows]),
            ("flt", "f64", [r["flt"] for r in rows]),
            ("d", "date", [r["d"] for r in rows]),
            ("ts", "timestamp", [r["ts"] for r in rows]),
            ("txt", "utf8", [r["txt"] for r in rows]),
            ("ch", "utf8", [r["ch"] for r in rows]),
            ("vc", "utf8", [r["vc"] for r in rows]),
        ],
    )

    heap_qual = oracle.load_heap_table(
        "pq_ref",
        (
            "id integer, grp text, flag boolean, s32 integer, big bigint, "
            "flt double precision, d date, ts timestamp, txt text, ch char(4), vc varchar(16)"
        ),
        rows=rows,
    )
    lam_name = ctx.new_lamina_name("pq_typed")
    count = oracle.ingest_parquet(
        pq_path,
        lam_name,
        sort_keys=("grp", "id"),
        schema_table=f"{ctx.schema_name}.pq_ref",
    )
    assert count == 3

    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT id, grp, flag, s32, big, flt, d, ts, txt, ch, vc "
            f"FROM {lam_name} ORDER BY id ASC"
        ),
        pg_sql=(
            f"SELECT id, grp, flag, s32, big, flt, d, ts, txt, ch, vc "
            f"FROM {heap_qual} ORDER BY id ASC"
        ),
        dialect="postgres",
        ordered=True,
        int_cols=("id", "s32", "big"),
        float_cols=("flt",),
        bpchar_cols=("ch",),
        timestamp_cols=("ts",),
        context="ingest_parquet full typed scan",
    )
    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT grp, count(*) AS cnt, sum(s32) AS sum_s32 "
            f"FROM {lam_name} WHERE grp = 'a' GROUP BY grp"
        ),
        pg_sql=(
            f"SELECT grp, count(*) AS cnt, sum(s32) AS sum_s32 "
            f"FROM {heap_qual} WHERE grp = 'a' GROUP BY grp"
        ),
        dialect="postgres",
        int_cols=("cnt", "sum_s32"),
        context="ingest_parquet filtered aggregate",
    )


# ---------------------------------------------------------------------------
# Tier 2: Edge Cases & Negative/Error Paths (>= 5 tests for F2)
# ---------------------------------------------------------------------------


@tier(2)
@feature("F2")
def test_f2_empty_table_queries_and_aggregations(ctx: TestContext) -> None:
    """0-row tables match PgOracle in postgres dialect and return ClickHouse sum(empty)=0."""
    oracle = PgOracle(ctx)
    loaded = oracle.load_heap_and_lamina(
        table_name="empty_tbl",
        columns_sql="id integer, grp text, val bigint, fval double precision",
        rows=[],
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, grp, val FROM {lam}",
        pg_sql=f"SELECT id, grp, val FROM {heap}",
        dialect="postgres",
        context="empty table SELECT *",
    )

    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT count(*) AS cnt_all, count(val) AS cnt_val, "
            f"sum(val) AS sum_val, sum(fval) AS sum_fval, "
            f"min(val) AS min_val, max(val) AS max_val, avg(fval) AS avg_fval "
            f"FROM {lam}"
        ),
        pg_sql=(
            f"SELECT count(*) AS cnt_all, count(val) AS cnt_val, "
            f"sum(val) AS sum_val, sum(fval) AS sum_fval, "
            f"min(val) AS min_val, max(val) AS max_val, avg(fval) AS avg_fval "
            f"FROM {heap}"
        ),
        dialect="postgres",
        int_cols=("cnt_all", "cnt_val"),
        float_cols=("sum_fval", "avg_fval"),
        context="empty table global aggs (postgres)",
    )

    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT grp, count(*) AS cnt FROM {lam} GROUP BY grp",
        pg_sql=f"SELECT grp, count(*) AS cnt FROM {heap} GROUP BY grp",
        dialect="postgres",
        int_cols=("cnt",),
        context="empty table GROUP BY",
    )

    # ClickHouse empty table: count()=0, min/max=NULL, generic sum()=0
    ch_empty = ctx.query_lamina(
        f"SELECT count() AS cnt_all, sum(val) AS sum_val, min(val) AS min_val, max(val) AS max_val FROM {lam}",
        dialect="clickhouse",
    )
    assert len(ch_empty) == 1
    assert ch_empty[0]["cnt_all"] == 0
    assert ch_empty[0]["min_val"] is None
    assert ch_empty[0]["max_val"] is None
    assert ch_empty[0]["sum_val"] == 0

    ch_gen_sum = ctx.query_lamina(
        f"SELECT sum(val * 2) AS sum_gen FROM {lam}",
        dialect="clickhouse",
    )
    assert ch_gen_sum == [{"sum_gen": 0}]
    pg_gen_sum = ctx.query_lamina(
        f"SELECT sum(val * 2) AS sum_gen FROM {lam}",
        dialect="postgres",
    )
    assert pg_gen_sum == [{"sum_gen": None}]


@tier(2)
@feature("F2")
def test_f2_all_null_column_aggregations(ctx: TestContext) -> None:
    """All-NULL columns produce exact count(*), count(col)=0, and NULL sum/min/max/avg."""
    oracle = PgOracle(ctx)
    rows = [
        {"id": i, "grp": ("g1", "g2", None)[i % 3], "val": None, "fval": None, "txt": None}
        for i in range(1, 51)
    ]
    loaded = oracle.load_heap_and_lamina(
        table_name="all_null_tbl",
        columns_sql="id integer, grp text, val bigint, fval double precision, txt text",
        rows=rows,
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT count(*) AS cnt_all, count(val) AS cnt_val, count(txt) AS cnt_txt, "
            f"sum(val) AS sum_val, min(val) AS min_val, max(val) AS max_val, "
            f"avg(fval) AS avg_fval FROM {lam}"
        ),
        pg_sql=(
            f"SELECT count(*) AS cnt_all, count(val) AS cnt_val, count(txt) AS cnt_txt, "
            f"sum(val) AS sum_val, min(val) AS min_val, max(val) AS max_val, "
            f"avg(fval) AS avg_fval FROM {heap}"
        ),
        dialect="postgres",
        int_cols=("cnt_all", "cnt_val", "cnt_txt"),
        context="all-NULL global aggregates",
    )

    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT grp, count(*) AS cnt_all, count(val) AS cnt_val, "
            f"sum(val) AS sum_val, min(txt) AS min_txt, max(fval) AS max_fval "
            f"FROM {lam} GROUP BY grp ORDER BY grp ASC NULLS LAST"
        ),
        pg_sql=(
            f"SELECT grp, count(*) AS cnt_all, count(val) AS cnt_val, "
            f"sum(val) AS sum_val, min(txt) AS min_txt, max(fval) AS max_fval "
            f"FROM {heap} GROUP BY grp ORDER BY grp ASC NULLS LAST"
        ),
        dialect="postgres",
        ordered=True,
        int_cols=("cnt_all", "cnt_val"),
        context="all-NULL grouped aggregates",
    )


@tier(2)
@feature("F2")
def test_f2_i64_max_min_and_beyond_2_pow_53_precision(ctx: TestContext) -> None:
    """i64::MAX, i64::MIN, and >2^53 integers preserve exact 64-bit precision without float rounding."""
    oracle = PgOracle(ctx)
    big_pos_1 = (1 << 53) + 1
    big_pos_2 = (1 << 53) + 2
    big_neg_1 = -(1 << 53) - 1
    big_neg_2 = -(1 << 53) - 2
    rows = [
        {"id": 1, "big": 9223372036854775807},
        {"id": 2, "big": -9223372036854775808},
        {"id": 3, "big": big_pos_1},
        {"id": 4, "big": big_pos_2},
        {"id": 5, "big": big_neg_1},
        {"id": 6, "big": big_neg_2},
        {"id": 7, "big": (1 << 53) + 7},
        {"id": 8, "big": -(1 << 53) - 9},
    ]
    loaded = oracle.load_heap_and_lamina(
        table_name="big_i64_tbl",
        columns_sql="id integer, big bigint",
        rows=rows,
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, big FROM {lam} ORDER BY big ASC",
        pg_sql=f"SELECT id, big FROM {heap} ORDER BY big ASC",
        dialect="postgres",
        ordered=True,
        int_cols=("id", "big"),
        context="i64::MIN/MAX and >2^53 round-trip & sort",
    )

    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT count(DISTINCT big) AS uniq_cnt, min(big) AS min_b, max(big) AS max_b FROM {lam}",
        pg_sql=f"SELECT count(DISTINCT big) AS uniq_cnt, min(big) AS min_b, max(big) AS max_b FROM {heap}",
        dialect="postgres",
        int_cols=("uniq_cnt", "min_b", "max_b"),
        context=">2^53 DISTINCT and min/max",
    )

    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, big FROM {lam} WHERE big = {big_pos_1} OR big = {big_neg_2} ORDER BY id ASC",
        pg_sql=f"SELECT id, big FROM {heap} WHERE big = {big_pos_1} OR big = {big_neg_2} ORDER BY id ASC",
        dialect="postgres",
        ordered=True,
        int_cols=("id", "big"),
        context=">2^53 exact equality filter",
    )


@tier(2)
@feature("F2")
def test_f2_multi_granule_predicate_and_aggregation_parity(ctx: TestContext) -> None:
    """20,000-row dataset (>2 * 8192 granules) matches PgOracle across predicates and aggregations."""
    oracle = PgOracle(ctx)
    num_events = 20_000
    assert num_events > 2 * GRANULE_ROWS
    ds = generate_star_schema_dataset(num_events=num_events, seed=42)["events"]
    loaded = oracle.load_heap_and_lamina(
        table_name="events_mg",
        columns_sql=ds["columns_sql"],
        columns=ds["columns"],
        rows=ds["rows"],
        sort_keys=("region", "event_id"),
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT region, is_paid, count(*) AS cnt, "
            f"sum(qty) AS sum_qty, sum(amount) AS sum_amt, "
            f"min(qty) AS min_qty, max(qty) AS max_qty, avg(amount) AS avg_amt "
            f"FROM {lam} "
            f"WHERE event_date >= DATE '2024-03-01' AND amount > 250.0 "
            f"GROUP BY region, is_paid "
            f"ORDER BY region ASC NULLS LAST, is_paid ASC"
        ),
        pg_sql=(
            f"SELECT region, is_paid, count(*) AS cnt, "
            f"sum(qty) AS sum_qty, sum(amount) AS sum_amt, "
            f"min(qty) AS min_qty, max(qty) AS max_qty, avg(amount) AS avg_amt "
            f"FROM {heap} "
            f"WHERE event_date >= DATE '2024-03-01' AND amount > 250.0 "
            f"GROUP BY region, is_paid "
            f"ORDER BY region ASC NULLS LAST, is_paid ASC"
        ),
        dialect="postgres",
        ordered=True,
        int_cols=("cnt", "sum_qty", "min_qty", "max_qty"),
        float_cols=("sum_amt", "avg_amt"),
        context="multi-granule predicate + GROUP BY",
    )

    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT event_id, region, amount, code "
            f"FROM {lam} WHERE is_paid = true AND qty >= 10 "
            f"ORDER BY event_id DESC LIMIT 50"
        ),
        pg_sql=(
            f"SELECT event_id, region, amount, code "
            f"FROM {heap} WHERE is_paid = true AND qty >= 10 "
            f"ORDER BY event_id DESC LIMIT 50"
        ),
        dialect="postgres",
        ordered=True,
        int_cols=("event_id",),
        float_cols=("amount",),
        bpchar_cols=("code",),
        context="multi-granule top-50 scan",
    )


@tier(2)
@feature("F2")
def test_f2_empty_string_vs_null_and_error_handling(ctx: TestContext) -> None:
    """Empty string '' is distinct from NULL; invalid tables, unsupported types, and width overflows error cleanly."""
    oracle = PgOracle(ctx)
    loaded = oracle.load_heap_and_lamina(
        table_name="empty_str_tbl",
        columns_sql="id integer, t text",
        rows=[
            {"id": 1, "t": ""},
            {"id": 2, "t": None},
            {"id": 3, "t": ""},
            {"id": 4, "t": "abc"},
        ],
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT t, count(*) AS cnt FROM {lam} GROUP BY t ORDER BY t ASC NULLS LAST",
        pg_sql=f"SELECT t, count(*) AS cnt FROM {heap} GROUP BY t ORDER BY t ASC NULLS LAST",
        dialect="postgres",
        ordered=True,
        int_cols=("cnt",),
        context="'' vs NULL grouping",
    )
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT count(*) AS cnt_all, count(t) AS cnt_nonnull FROM {lam}",
        pg_sql=f"SELECT count(*) AS cnt_all, count(t) AS cnt_nonnull FROM {heap}",
        dialect="postgres",
        int_cols=("cnt_all", "cnt_nonnull"),
        context="'' counted by count(t) while NULL skipped",
    )
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id FROM {lam} WHERE t = '' ORDER BY id ASC",
        pg_sql=f"SELECT id FROM {heap} WHERE t = '' ORDER BY id ASC",
        dialect="postgres",
        ordered=True,
        int_cols=("id",),
        context="t = '' excludes NULL",
    )

    # Error 1: nonexistent table query
    oracle.assert_sql_error(
        "SELECT * FROM no_such_lamina_table_xyz",
        via_lamina=True,
        dialect="clickhouse",
        expected_substrings=("not found", "exist", "unknown", "table"),
        context="nonexistent lamina table query",
    )

    # Error 2: unsupported column type (numeric) in convert_table
    oracle.load_heap_table(
        "bad_type_src",
        "id integer, dec_col numeric(10, 2)",
        rows=[{"id": 1, "dec_col": "12.34"}],
    )
    bad_lam = ctx.new_lamina_name("bad_type")
    oracle.assert_sql_error(
        f"SELECT lamina.convert_table('{ctx.schema_name}.bad_type_src'::regclass, {sql_literal(bad_lam)});",
        via_lamina=False,
        expected_substrings=("unsupported", "type", "numeric"),
        context="unsupported numeric column type",
    )

    # Error 3: bpchar/varchar width overflow on Parquet ingest with schema_table
    tmp_dir: Path = ctx.make_tmp_dir("pq_overflow")
    pq_path = tmp_dir / "overflow.parquet"
    write_parquet_file(
        pq_path,
        [
            ("id", "i32", [1]),
            ("ch", "utf8", ["ABCDE"]),
        ],
    )
    oracle.load_heap_table("overflow_schema", "id integer, ch char(4)", rows=[])
    ov_lam = ctx.new_lamina_name("ov_lam")
    oracle.assert_sql_error(
        (
            f"SELECT lamina.ingest_parquet({sql_literal(str(pq_path))}, {sql_literal(ov_lam)}, "
            f"NULL::text[], '{ctx.schema_name}.overflow_schema'::regclass);"
        ),
        via_lamina=False,
        expected_substrings=("too long", "character"),
        context="bpchar(4) width overflow",
    )


@tier(2)
@feature("F2")
def test_f2_postgres_strict_casts_and_null_preservation(ctx: TestContext) -> None:
    """Postgres dialect rejects invalid/out-of-range casts while preserving NULL; ClickHouse keeps lenient casts."""
    oracle = PgOracle(ctx)
    loaded = oracle.load_heap_and_lamina(
        table_name="cast_probe_tbl",
        columns_sql="id integer, f double precision, big bigint, s text",
        rows_sql=(
            "INSERT INTO {heap} VALUES "
            "(1, 'NaN'::double precision, 10, '42'), "
            "(2, 'Infinity'::double precision, 100000, 'abc'), "
            "(3, '-Infinity'::double precision, 100, 'true'), "
            "(4, 1e25::double precision, 200, 'not_a_bool'), "
            "(5, 1e12::double precision, 300, '99999999999999999999999'), "
            "(6, NULL, NULL, NULL);"
        ),
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    # Postgres dialect rejects every invalid / out-of-range cast
    bad_pg_casts = [
        (f"SELECT f::bigint AS b FROM {lam} WHERE id = 1", ("out of range", "bigint")),
        (f"SELECT f::bigint AS b FROM {lam} WHERE id = 2", ("out of range", "bigint")),
        (f"SELECT f::bigint AS b FROM {lam} WHERE id = 3", ("out of range", "bigint")),
        (f"SELECT f::bigint AS b FROM {lam} WHERE id = 4", ("out of range", "bigint")),
        (f"SELECT f::integer AS i FROM {lam} WHERE id = 5", ("out of range", "integer")),
        (f"SELECT big::smallint AS s FROM {lam} WHERE id = 2", ("out of range", "smallint")),
        (f"SELECT s::bigint AS b FROM {lam} WHERE id = 2", ("invalid input syntax",)),
        (f"SELECT s::boolean AS b FROM {lam} WHERE id = 4", ("invalid input syntax",)),
        (f"SELECT s::double precision AS d FROM {lam} WHERE id = 2", ("invalid input syntax",)),
        (f"SELECT s::bigint AS b FROM {lam} WHERE id = 5", ("invalid input syntax",)),
    ]
    for sql, expected in bad_pg_casts:
        oracle.assert_sql_error(
            sql,
            via_lamina=True,
            dialect="postgres",
            expected_substrings=expected,
            context=f"strict PG cast error: {sql}",
        )

    # NULL -> NULL and valid casts in Postgres dialect match PgOracle
    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT id, f::bigint AS fb, big::smallint AS bs, s::bigint AS sb "
            f"FROM {lam} WHERE id IN (1, 6) AND id = 6 ORDER BY id ASC"
        ),
        pg_sql=(
            f"SELECT id, f::bigint AS fb, big::smallint AS bs, s::bigint AS sb "
            f"FROM {heap} WHERE id IN (1, 6) AND id = 6 ORDER BY id ASC"
        ),
        dialect="postgres",
        ordered=True,
        int_cols=("id", "fb", "bs", "sb"),
        context="NULL cast preservation (postgres)",
    )
    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT id, big::smallint AS bs, s::bigint AS sb "
            f"FROM {lam} WHERE id = 1"
        ),
        pg_sql=(
            f"SELECT id, big::smallint AS bs, s::bigint AS sb "
            f"FROM {heap} WHERE id = 1"
        ),
        dialect="postgres",
        ordered=True,
        int_cols=("id", "bs", "sb"),
        context="valid int/str casts (postgres)",
    )

    # ClickHouse dialect preserves lenient NULL fallback for invalid/out-of-range casts
    ch_res = ctx.query_lamina(
        f"SELECT id, f::bigint AS fb, s::bigint AS sb FROM {lam} WHERE id IN (1, 2, 4) ORDER BY id ASC",
        dialect="clickhouse",
    )
    assert ch_res == [
        {"id": 1, "fb": None, "sb": 42},
        {"id": 2, "fb": None, "sb": None},
        {"id": 4, "fb": None, "sb": None},
    ], f"Expected lenient ClickHouse casts, got {ch_res!r}"

    # GAP-1 regression: Float->Int rounding, Float64->Float32 overflow, String->Float overflow
    gap1_tbl = oracle.load_heap_and_lamina(
        table_name="cast_gap1_tbl",
        columns_sql="id integer, f double precision, s text",
        rows_sql=(
            "INSERT INTO {heap} VALUES "
            "(1, 2.6, 'Infinity'), "
            "(2, -2.6, '-Infinity'), "
            "(3, 2.5, 'NaN'), "
            "(4, 3.5, '1e400'), "
            "(5, 32767.4, '1e50'), "
            "(6, -32768.5, '-1e400'), "
            "(7, 32767.6, '-1e50'), "
            "(8, -32768.6, NULL), "
            "(9, 2147483647.4, '42.5'), "
            "(10, -2147483648.5, '0.0'), "
            "(11, 2147483647.6, NULL), "
            "(12, -2147483648.6, NULL), "
            "(13, 1e100, NULL), "
            "(14, -1e100, NULL), "
            "(15, 1e-100, NULL), "
            "(16, 'Infinity'::double precision, NULL), "
            "(17, '-Infinity'::double precision, NULL), "
            "(18, 'NaN'::double precision, NULL);"
        ),
    )
    g1_lam = gap1_tbl["lamina"]
    g1_heap = gap1_tbl["qualified_heap"]

    # Rounding and exact boundaries match PgOracle
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, f::integer AS ri FROM {g1_lam} WHERE id IN (1, 2, 3, 4, 9, 10) ORDER BY id ASC",
        pg_sql=f"SELECT id, f::integer AS ri FROM {g1_heap} WHERE id IN (1, 2, 3, 4, 9, 10) ORDER BY id ASC",
        dialect="postgres",
        ordered=True,
        int_cols=("id", "ri"),
        context="Postgres float->integer rint rounding",
    )
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, f::smallint AS rs FROM {g1_lam} WHERE id IN (5, 6) ORDER BY id ASC",
        pg_sql=f"SELECT id, f::smallint AS rs FROM {g1_heap} WHERE id IN (5, 6) ORDER BY id ASC",
        dialect="postgres",
        ordered=True,
        int_cols=("id", "rs"),
        context="Postgres float->smallint exact boundaries",
    )
    # Special floats -> real and string special floats -> real/double precision match PgOracle
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, f::real AS fr FROM {g1_lam} WHERE id IN (16, 17, 18) ORDER BY id ASC",
        pg_sql=f"SELECT id, f::real AS fr FROM {g1_heap} WHERE id IN (16, 17, 18) ORDER BY id ASC",
        dialect="postgres",
        ordered=True,
        int_cols=("id",),
        float_cols=("fr",),
        context="Postgres Inf/-Inf/NaN double->real",
    )
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT id, s::real AS sr, s::double precision AS sd FROM {g1_lam} WHERE id IN (1, 2, 3, 8, 9) ORDER BY id ASC",
        pg_sql=f"SELECT id, s::real AS sr, s::double precision AS sd FROM {g1_heap} WHERE id IN (1, 2, 3, 8, 9) ORDER BY id ASC",
        dialect="postgres",
        ordered=True,
        int_cols=("id",),
        float_cols=("sr", "sd"),
        context="Postgres explicit Inf/NaN string->float",
    )
    # Underflow 1e-100::real preserves 0.0
    uf_res = ctx.query_lamina(f"SELECT f::real AS r FROM {g1_lam} WHERE id = 15", dialect="postgres")
    assert uf_res == [{"r": 0}], f"Expected 0.0 on 1e-100::real, got {uf_res!r}"

    # Out-of-range rounding & float overflows reject cleanly in postgres dialect
    for sql, expected, ctx_msg in [
        (f"SELECT f::smallint AS rs FROM {g1_lam} WHERE id = 7", ("smallint out of range",), "32767.6::smallint"),
        (f"SELECT f::smallint AS rs FROM {g1_lam} WHERE id = 8", ("smallint out of range",), "-32768.6::smallint"),
        (f"SELECT f::integer AS ri FROM {g1_lam} WHERE id = 11", ("integer out of range",), "2147483647.6::integer"),
        (f"SELECT f::integer AS ri FROM {g1_lam} WHERE id = 12", ("integer out of range",), "-2147483648.6::integer"),
        (f"SELECT f::real AS r FROM {g1_lam} WHERE id = 13", ("overflow",), "1e100::real"),
        (f"SELECT f::real AS r FROM {g1_lam} WHERE id = 14", ("overflow",), "-1e100::real"),
        (f"SELECT s::double precision AS d FROM {g1_lam} WHERE id = 4", ("out of range", "double precision"), "'1e400'::double precision"),
        (f"SELECT s::double precision AS d FROM {g1_lam} WHERE id = 6", ("out of range", "double precision"), "'-1e400'::double precision"),
        (f"SELECT s::real AS r FROM {g1_lam} WHERE id = 5", ("out of range", "real"), "'1e50'::real"),
        (f"SELECT s::real AS r FROM {g1_lam} WHERE id = 7", ("out of range", "real"), "'-1e50'::real"),
    ]:
        oracle.assert_sql_error(
            sql,
            via_lamina=True,
            dialect="postgres",
            expected_substrings=expected,
            context=f"GAP-1 strict PG cast error: {ctx_msg}",
        )

    # ClickHouse dialect keeps truncation and lenient Infinity
    ch_g1 = ctx.query_lamina(
        f"SELECT id, f::integer AS ri FROM {g1_lam} WHERE id IN (1, 13) ORDER BY id ASC",
        dialect="clickhouse",
    )
    assert ch_g1[0] == {"id": 1, "ri": 2}
    ch_inf = ctx.query_lamina(
        f"SELECT f::real AS r FROM {g1_lam} WHERE id = 13",
        dialect="clickhouse",
    )
    assert ch_inf == [{"r": "Infinity"}]


@tier(2)
@feature("F2")
def test_f2_to_char_temporal_formatting_and_errors(ctx: TestContext) -> None:
    """to_char(date/timestamp, fmt) formats PG temporal patterns matching PgOracle and errors on unsupported usages."""
    oracle = PgOracle(ctx)
    rows = [
        {
            "id": 1,
            "dt": dt.date(2024, 2, 5),
            "ts": dt.datetime(2024, 2, 5, 14, 5, 9, 42000),
            "v": 10,
        },
        {
            "id": 2,
            "dt": dt.date(2024, 2, 18),
            "ts": dt.datetime(2024, 2, 18, 0, 5, 0, 0),
            "v": 20,
        },
        {
            "id": 3,
            "dt": dt.date(2023, 1, 1),
            "ts": dt.datetime(2023, 1, 1, 12, 0, 0, 5000),
            "v": 30,
        },
        {
            "id": 4,
            "dt": None,
            "ts": None,
            "v": 40,
        },
    ]
    loaded = oracle.load_heap_and_lamina(
        table_name="to_char_tbl",
        columns_sql="id integer, dt date, ts timestamp, v integer",
        rows=rows,
    )
    lam = loaded["lamina"]
    heap = loaded["qualified_heap"]

    # GAP-2 reproducer: GROUP BY to_char(dt, 'YYYYMM')
    oracle.assert_lamina_matches_pg(
        lamina_sql=f"SELECT to_char(dt, 'YYYYMM') AS ym, count(*) AS c, sum(v) AS sv FROM {lam} GROUP BY 1 ORDER BY 1 NULLS LAST",
        pg_sql=f"SELECT to_char(dt, 'YYYYMM') AS ym, count(*) AS c, sum(v) AS sv FROM {heap} GROUP BY 1 ORDER BY 1 NULLS LAST",
        dialect="postgres",
        ordered=True,
        int_cols=("c", "sv"),
        context="to_char(dt, 'YYYYMM') GROUP BY",
    )

    # Full token parity against PgOracle
    oracle.assert_lamina_matches_pg(
        lamina_sql=(
            f"SELECT id, "
            f"to_char(ts, 'YYYY-MM-DD HH24:MI:SS.MS') AS iso_ms, "
            f"to_char(ts, 'HH12:MI am / HH:MI PM') AS ampm, "
            f"to_char(ts, 'Month|FMMonth|MON|Day|FMDay|Dy|Q|D|DDD|IW|IYYY|WW|YY') AS cal, "
            f"to_char(ts, 'YYYY\"T\"MM\"-\"DD FMDD') AS quoted "
            f"FROM {lam} ORDER BY id ASC"
        ),
        pg_sql=(
            f"SELECT id, "
            f"to_char(ts, 'YYYY-MM-DD HH24:MI:SS.MS') AS iso_ms, "
            f"to_char(ts, 'HH12:MI am / HH:MI PM') AS ampm, "
            f"to_char(ts, 'Month|FMMonth|MON|Day|FMDay|Dy|Q|D|DDD|IW|IYYY|WW|YY') AS cal, "
            f"to_char(ts, 'YYYY\"T\"MM\"-\"DD FMDD') AS quoted "
            f"FROM {heap} ORDER BY id ASC"
        ),
        dialect="postgres",
        ordered=True,
        int_cols=("id",),
        context="to_char token parity with PgOracle",
    )

    # Error paths: 1-arg call, non-temporal input, unsupported format token
    for bad_sql in [
        f"SELECT to_char(dt) AS x FROM {lam}",
        f"SELECT to_char(v, '999') AS x FROM {lam}",
        f"SELECT to_char(ts, 'YYYY-MM-DD TZ') AS x FROM {lam}",
    ]:
        oracle.assert_sql_error(
            bad_sql,
            via_lamina=True,
            dialect="postgres",
            expected_substrings=("to_char",),
            context=f"to_char invalid usage: {bad_sql}",
        )
