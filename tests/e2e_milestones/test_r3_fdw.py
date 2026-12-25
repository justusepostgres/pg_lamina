"""Tier 1 & Tier 2 E2E tests for Feature F8: Typed SQL & BI Compatibility (lamina_fdw)."""
from __future__ import annotations

import datetime as dt
from decimal import Decimal
import json
from typing import Any

from . import (
    PgOracle,
    PsqlError,
    TestContext,
    feature,
    generate_edge_types_dataset,
    generate_star_schema_dataset,
    sql_ident,
    sql_literal,
    tier,
    write_parquet_file,
)


# ---------------------------------------------------------------------------
# Tier 1 — Core Happy Paths (6 tests)
# ---------------------------------------------------------------------------


@tier(1)
@feature("F8")
def test_f8_t1_fdw_catalog_and_real_pg_types(ctx: TestContext) -> None:
    """lamina_fdw & lamina_server exist and create_foreign_table preserves all 10 PG types."""
    oracle = PgOracle(ctx)

    fdw_rows = ctx.query_pg(
        "SELECT fdwname FROM pg_foreign_data_wrapper WHERE fdwname = 'lamina_fdw'"
    )
    assert len(fdw_rows) == 1, f"Expected lamina_fdw in pg_foreign_data_wrapper: {fdw_rows!r}"

    srv_rows = ctx.query_pg(
        "SELECT srvname FROM pg_foreign_server WHERE srvname = 'lamina_server'"
    )
    assert len(srv_rows) == 1, f"Expected lamina_server in pg_foreign_server: {srv_rows!r}"

    edge = generate_edge_types_dataset()
    tbl = oracle.load_heap_and_lamina(
        table_name="edge_types_src",
        columns_sql=edge["columns_sql"],
        columns=edge["columns"],
        rows=edge["rows"],
        sort_keys=("id",),
        create_fdw=True,
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")

    heap_types = ctx.query_pg(
        f"SELECT a.attname AS col, format_type(a.atttypid, a.atttypmod) AS pg_type "
        f"FROM pg_attribute a "
        f"JOIN pg_class c ON c.oid = a.attrelid "
        f"JOIN pg_namespace n ON n.oid = c.relnamespace "
        f"WHERE n.nspname = {sql_literal(ctx.schema_name)} "
        f"  AND c.relname = {sql_literal(tbl['heap'])} "
        f"  AND a.attnum > 0 AND NOT a.attisdropped "
        f"ORDER BY a.attnum"
    )
    fdw_types = ctx.query_pg(
        f"SELECT a.attname AS col, format_type(a.atttypid, a.atttypmod) AS pg_type "
        f"FROM pg_attribute a "
        f"JOIN pg_class c ON c.oid = a.attrelid "
        f"JOIN pg_namespace n ON n.oid = c.relnamespace "
        f"WHERE n.nspname = {sql_literal(ctx.schema_name)} "
        f"  AND c.relname = {sql_literal(tbl['fdw'])} "
        f"  AND a.attnum > 0 AND NOT a.attisdropped "
        f"ORDER BY a.attnum"
    )
    oracle.assert_rows_equal(fdw_types, heap_types, ordered=True)

    type_map = {r["col"]: r["pg_type"] for r in fdw_types}
    assert type_map["b"] == "boolean"
    assert type_map["s16"] == "smallint"
    assert type_map["i32"] == "integer"
    assert type_map["i64"] == "bigint"
    assert type_map["f64"] == "double precision"
    assert type_map["d"] == "date"
    assert type_map["ts"] == "timestamp without time zone"
    assert type_map["t"] == "text"
    assert type_map["vc"] == "character varying(16)"
    assert type_map["ch"] == "character(4)"

    # Also verify runtime pg_typeof() expression typing
    typeof_rows = ctx.query_pg(
        f"SELECT pg_typeof(b)::text AS b_t, pg_typeof(s16)::text AS s16_t, "
        f"pg_typeof(i64)::text AS i64_t, pg_typeof(f64)::text AS f64_t, "
        f"pg_typeof(d)::text AS d_t, pg_typeof(ts)::text AS ts_t, "
        f"pg_typeof(vc)::text AS vc_t, pg_typeof(ch)::text AS ch_t "
        f"FROM {sql_ident(tbl['fdw'])} WHERE id = 1"
    )
    assert typeof_rows == [
        {
            "b_t": "boolean",
            "s16_t": "smallint",
            "i64_t": "bigint",
            "f64_t": "double precision",
            "d_t": "date",
            "ts_t": "timestamp without time zone",
            "vc_t": "character varying",
            "ch_t": "character",
        }
    ]


@tier(1)
@feature("F8")
def test_f8_t1_fdw_direct_select_over_10k_rows(ctx: TestContext) -> None:
    """Direct FDW SELECT streams >10,000 rows, column subsets, and selective WHERE filters."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=20000, num_users=200, num_products=50, seed=802)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_fdw_20k",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
        create_fdw=True,
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")

    full_rows = oracle.assert_fdw_matches_pg(
        f"SELECT * FROM {sql_ident(ev['fdw'])}",
        f"SELECT * FROM {sql_ident(ev['heap'])}",
        int_cols=("event_id", "user_id", "product_id", "qty"),
        float_cols=("amount",),
        bpchar_cols=("code",),
        timestamp_cols=("event_time",),
    )
    assert len(full_rows) == 20000

    oracle.assert_fdw_matches_pg(
        f"SELECT event_id, region, amount FROM {sql_ident(ev['fdw'])} "
        f"WHERE region = 'us-east' AND is_paid AND amount > 250.0 ORDER BY event_id",
        f"SELECT event_id, region, amount FROM {sql_ident(ev['heap'])} "
        f"WHERE region = 'us-east' AND is_paid AND amount > 250.0 ORDER BY event_id",
        ordered=True,
        int_cols=("event_id",),
        float_cols=("amount",),
    )


@tier(1)
@feature("F8")
def test_f8_t1_fdw_aggregates_groupby_having_orderby(ctx: TestContext) -> None:
    """Standard PostgreSQL GROUP BY, HAVING, COUNT(DISTINCT), CASE, and DATE_TRUNC work on FDW."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=20000, num_users=200, num_products=50, seed=803)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_fdw_agg",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
        create_fdw=True,
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")

    oracle.assert_fdw_matches_pg(
        f"SELECT region, count(*) AS cnt, count(amount) AS non_null_amt, "
        f"sum(amount) AS sum_amt, avg(amount) AS avg_amt, "
        f"min(amount) AS min_amt, max(amount) AS max_amt "
        f"FROM {sql_ident(ev['fdw'])} GROUP BY region HAVING count(*) > 100 "
        f"ORDER BY region NULLS LAST",
        f"SELECT region, count(*) AS cnt, count(amount) AS non_null_amt, "
        f"sum(amount) AS sum_amt, avg(amount) AS avg_amt, "
        f"min(amount) AS min_amt, max(amount) AS max_amt "
        f"FROM {sql_ident(ev['heap'])} GROUP BY region HAVING count(*) > 100 "
        f"ORDER BY region NULLS LAST",
        ordered=True,
        int_cols=("cnt", "non_null_amt"),
        float_cols=("sum_amt", "avg_amt", "min_amt", "max_amt"),
    )

    oracle.assert_fdw_matches_pg(
        f"SELECT date_trunc('month', event_date)::date AS mo, "
        f"count(DISTINCT user_id) AS uniq_users, "
        f"sum(CASE WHEN is_paid THEN coalesce(amount, 0.0) ELSE 0.0 END) AS paid_sum "
        f"FROM {sql_ident(ev['fdw'])} GROUP BY 1 ORDER BY 1",
        f"SELECT date_trunc('month', event_date)::date AS mo, "
        f"count(DISTINCT user_id) AS uniq_users, "
        f"sum(CASE WHEN is_paid THEN coalesce(amount, 0.0) ELSE 0.0 END) AS paid_sum "
        f"FROM {sql_ident(ev['heap'])} GROUP BY 1 ORDER BY 1",
        ordered=True,
        int_cols=("uniq_users",),
        float_cols=("paid_sum",),
    )


@tier(1)
@feature("F8", "F3")
def test_f8_t1_fdw_joins_and_rescan_nested_loop(ctx: TestContext) -> None:
    """FDW supports FDW-FDW JOIN, FDW-heap JOIN, and ReScanForeignScan under nested-loop."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=20000, num_users=150, num_products=40, seed=804)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_fdw_j",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
        create_fdw=True,
    )
    us = oracle.load_heap_and_lamina(
        table_name="us_fdw_j",
        columns_sql=ds["dim_users"]["columns_sql"],
        columns=ds["dim_users"]["columns"],
        rows=ds["dim_users"]["rows"],
        sort_keys=("user_id",),
        create_fdw=True,
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")
    ctx.track_foreign_table(us["lamina"], schema_name="public")

    oracle.load_heap_table(
        "region_dim_heap",
        "region text, zone text",
        columns=("region", "zone"),
        rows=[
            {"region": "us-east", "zone": "Americas"},
            {"region": "eu-west", "zone": "EMEA"},
            {"region": "ap-south", "zone": "APAC"},
        ],
    )

    # FDW-FDW LEFT JOIN + FDW-heap INNER JOIN
    oracle.assert_fdw_matches_pg(
        f"SELECT r.zone, u.country, count(*) AS cnt, sum(e.amount) AS sum_amt "
        f"FROM {sql_ident(ev['fdw'])} e "
        f"LEFT JOIN {sql_ident(us['fdw'])} u ON e.user_id = u.user_id "
        f"INNER JOIN region_dim_heap r ON e.region = r.region "
        f"GROUP BY r.zone, u.country ORDER BY r.zone, u.country NULLS LAST",
        f"SELECT r.zone, u.country, count(*) AS cnt, sum(e.amount) AS sum_amt "
        f"FROM {sql_ident(ev['heap'])} e "
        f"LEFT JOIN {sql_ident(us['heap'])} u ON e.user_id = u.user_id "
        f"INNER JOIN region_dim_heap r ON e.region = r.region "
        f"GROUP BY r.zone, u.country ORDER BY r.zone, u.country NULLS LAST",
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_amt",),
    )

    # Force ReScanForeignScan via nested-loop join (hash/merge join disabled)
    oracle.assert_fdw_matches_pg(
        f"SELECT e.event_id, u.tier, e.amount "
        f"FROM {sql_ident(ev['fdw'])} e "
        f"INNER JOIN {sql_ident(us['fdw'])} u ON e.user_id = u.user_id "
        f"WHERE e.event_id <= 120 ORDER BY e.event_id",
        f"SELECT e.event_id, u.tier, e.amount "
        f"FROM {sql_ident(ev['heap'])} e "
        f"INNER JOIN {sql_ident(us['heap'])} u ON e.user_id = u.user_id "
        f"WHERE e.event_id <= 120 ORDER BY e.event_id",
        gucs={"enable_hashjoin": "off", "enable_mergejoin": "off"},
        ordered=True,
        int_cols=("event_id",),
        float_cols=("amount",),
    )


@tier(1)
@feature("F8")
def test_f8_t1_fdw_manual_ddl_and_parquet_ingest(ctx: TestContext) -> None:
    """Manual CREATE FOREIGN TABLE and create_foreign_table both work over Parquet-ingested data."""
    oracle = PgOracle(ctx)
    pq_dir = ctx.make_tmp_dir("pq_fdw")
    pq_path = pq_dir / "events.parquet"

    n = 5000
    base_d = dt.date(2024, 1, 1)
    ids = list(range(1, n + 1))
    flags = [i % 2 == 0 for i in ids]
    scores = [None if i % 17 == 0 else round(float(i) * 0.25, 2) for i in ids]
    dates = [base_d + dt.timedelta(days=i % 90) for i in ids]
    tss = [dt.datetime(2024, 1, 1 + (i % 28), i % 24, i % 60, 0) for i in ids]
    tags = [None if i % 23 == 0 else f"tag_{i % 13}" for i in ids]

    write_parquet_file(
        pq_path,
        [
            ("id", "i64", ids),
            ("b", "bool", flags),
            ("score", "f64", scores),
            ("d", "date", dates),
            ("ts", "timestamp", tss),
            ("tag", "utf8", tags),
        ],
    )
    lname = ctx.new_lamina_name("pq_fdw")
    ctx.track_foreign_table(lname, schema_name="public")
    ingested = oracle.ingest_parquet(pq_path, lname, sort_keys=("id",))
    assert ingested == n

    oracle_rows = [
        {"id": ids[i], "b": flags[i], "score": scores[i], "d": dates[i], "ts": tss[i], "tag": tags[i]}
        for i in range(n)
    ]
    oracle.load_heap_table(
        "pq_oracle_heap",
        "id bigint, b boolean, score double precision, d date, ts timestamp, tag text",
        columns=("id", "b", "score", "d", "ts", "tag"),
        rows=oracle_rows,
    )

    ft_auto = oracle.create_foreign_table(lname, "ft_pq_auto", schema=ctx.schema_name)
    ft_manual = "ft_pq_manual"
    ctx.exec_sql(
        f"CREATE FOREIGN TABLE {sql_ident(ctx.schema_name)}.{sql_ident(ft_manual)} ("
        f"  id bigint, b boolean, score double precision, d date, ts timestamp, tag text"
        f") SERVER lamina_server OPTIONS (table_name {sql_literal(lname)});"
    )
    ctx.track_foreign_table(ft_manual, schema_name=ctx.schema_name)

    for ft_name in (ft_auto, ft_manual):
        oracle.assert_fdw_matches_pg(
            f"SELECT tag, count(*) AS cnt, sum(score) AS sum_s "
            f"FROM {sql_ident(ft_name)} WHERE id <= 2500 GROUP BY tag ORDER BY tag NULLS LAST",
            "SELECT tag, count(*) AS cnt, sum(score) AS sum_s "
            "FROM pq_oracle_heap WHERE id <= 2500 GROUP BY tag ORDER BY tag NULLS LAST",
            ordered=True,
            int_cols=("cnt",),
            float_cols=("sum_s",),
        )


@tier(1)
@feature("F8", "F2")
def test_f8_t1_fdw_edge_types_and_special_values(ctx: TestContext) -> None:
    """FDW accurately returns NaN, +-Infinity, -0.0, i64 extremes, UTF-8, char(4), and NULLs."""
    oracle = PgOracle(ctx)
    edge = generate_edge_types_dataset()
    tbl = oracle.load_heap_and_lamina(
        table_name="edge_fdw_vals",
        columns_sql=edge["columns_sql"],
        columns=edge["columns"],
        rows=edge["rows"],
        sort_keys=("id",),
        create_fdw=True,
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")

    oracle.assert_fdw_matches_pg(
        f"SELECT * FROM {sql_ident(tbl['fdw'])} ORDER BY id",
        f"SELECT * FROM {sql_ident(tbl['heap'])} ORDER BY id",
        ordered=True,
        int_cols=("id", "s16", "i32", "i64"),
        float_cols=("f64",),
        bpchar_cols=("ch",),
        timestamp_cols=("ts",),
    )

    oracle.assert_fdw_matches_pg(
        f"SELECT id, f64 FROM {sql_ident(tbl['fdw'])} WHERE f64 IS NULL OR b IS NOT TRUE ORDER BY id",
        f"SELECT id, f64 FROM {sql_ident(tbl['heap'])} WHERE f64 IS NULL OR b IS NOT TRUE ORDER BY id",
        ordered=True,
        int_cols=("id",),
        float_cols=("f64",),
    )


# ---------------------------------------------------------------------------
# Tier 2 — Edge Cases & Negative/Error Paths (6 tests)
# ---------------------------------------------------------------------------


@tier(2)
@feature("F8")
def test_f8_t2_fdw_empty_table_and_all_null_column(ctx: TestContext) -> None:
    """FDW handles 0-row tables and all-NULL columns cleanly."""
    oracle = PgOracle(ctx)
    empty = oracle.load_heap_and_lamina(
        table_name="fdw_empty",
        columns_sql="id bigint, label text, val double precision",
        columns=("id", "label", "val"),
        rows=[],
        create_fdw=True,
    )
    ctx.track_foreign_table(empty["lamina"], schema_name="public")

    oracle.assert_fdw_matches_pg(
        f"SELECT * FROM {sql_ident(empty['fdw'])}",
        f"SELECT * FROM {sql_ident(empty['heap'])}",
    )
    oracle.assert_fdw_matches_pg(
        f"SELECT count(*) AS cnt, min(id) AS mn, max(val) AS mx FROM {sql_ident(empty['fdw'])}",
        f"SELECT count(*) AS cnt, min(id) AS mn, max(val) AS mx FROM {sql_ident(empty['heap'])}",
        int_cols=("cnt", "mn"),
        float_cols=("mx",),
    )

    null_rows = [{"id": i, "all_null_txt": None, "all_null_num": None} for i in range(1, 101)]
    all_null = oracle.load_heap_and_lamina(
        table_name="fdw_allnull",
        columns_sql="id bigint, all_null_txt text, all_null_num double precision",
        columns=("id", "all_null_txt", "all_null_num"),
        rows=null_rows,
        create_fdw=True,
    )
    ctx.track_foreign_table(all_null["lamina"], schema_name="public")

    oracle.assert_fdw_matches_pg(
        f"SELECT count(*) AS cnt, count(all_null_txt) AS c_txt, min(all_null_num) AS mn "
        f"FROM {sql_ident(all_null['fdw'])}",
        f"SELECT count(*) AS cnt, count(all_null_txt) AS c_txt, min(all_null_num) AS mn "
        f"FROM {sql_ident(all_null['heap'])}",
        int_cols=("cnt", "c_txt"),
        float_cols=("mn",),
    )


@tier(2)
@feature("F8")
def test_f8_t2_fdw_readonly_rejects_dml(ctx: TestContext) -> None:
    """lamina_fdw is read-only and cleanly rejects INSERT, UPDATE, and DELETE."""
    oracle = PgOracle(ctx)
    tbl = oracle.load_heap_and_lamina(
        table_name="fdw_ro",
        columns_sql="id bigint, label text",
        columns=("id", "label"),
        rows=[{"id": 1, "label": "a"}, {"id": 2, "label": "b"}],
        create_fdw=True,
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")

    oracle.assert_sql_error(f"INSERT INTO {sql_ident(tbl['fdw'])} VALUES (3, 'c');")
    oracle.assert_sql_error(f"UPDATE {sql_ident(tbl['fdw'])} SET label = 'z' WHERE id = 1;")
    oracle.assert_sql_error(f"DELETE FROM {sql_ident(tbl['fdw'])} WHERE id = 1;")

    oracle.assert_fdw_matches_pg(
        f"SELECT id, label FROM {sql_ident(tbl['fdw'])} ORDER BY id",
        f"SELECT id, label FROM {sql_ident(tbl['heap'])} ORDER BY id",
        ordered=True,
        int_cols=("id",),
    )


@tier(2)
@feature("F8")
def test_f8_t2_fdw_invalid_options_and_missing_target(ctx: TestContext) -> None:
    """Missing table_name option, unknown FDW options, and missing target table fail cleanly."""
    oracle = PgOracle(ctx)

    # 1. Missing table_name option (either validator rejects DDL or scan rejects query)
    ft_no_opt = f"ft_no_opt_{ctx.run_uid}"
    ctx.track_foreign_table(ft_no_opt)
    ddl_no_opt = (
        f"CREATE FOREIGN TABLE {sql_ident(ctx.schema_name)}.{sql_ident(ft_no_opt)} "
        f"(id bigint) SERVER lamina_server;"
    )
    try:
        ctx.exec_sql(ddl_no_opt)
    except PsqlError:
        pass
    else:
        oracle.assert_sql_error(f"SELECT * FROM {sql_ident(ctx.schema_name)}.{sql_ident(ft_no_opt)};")

    # 2. Unknown FDW option rejected cleanly (either validator rejects DDL or scan rejects query)
    ft_bad_opt = f"ft_bad_opt_{ctx.run_uid}"
    ctx.track_foreign_table(ft_bad_opt)
    ddl_bad_opt = (
        f"CREATE FOREIGN TABLE {sql_ident(ctx.schema_name)}.{sql_ident(ft_bad_opt)} "
        f"(id bigint) SERVER lamina_server OPTIONS (table_name 'x', bogus_opt '1');"
    )
    try:
        ctx.exec_sql(ddl_bad_opt)
    except PsqlError:
        pass
    else:
        oracle.assert_sql_error(f"SELECT * FROM {sql_ident(ctx.schema_name)}.{sql_ident(ft_bad_opt)};")

    # 3. Non-existent target lamina table (fails on DDL or on SELECT)
    ft_missing = f"ft_missing_{ctx.run_uid}"
    ctx.track_foreign_table(ft_missing)
    missing_lname = f"no_such_lamina_{ctx.run_uid}"
    ddl_sql = (
        f"CREATE FOREIGN TABLE {sql_ident(ctx.schema_name)}.{sql_ident(ft_missing)} "
        f"(id bigint) SERVER lamina_server OPTIONS (table_name {sql_literal(missing_lname)});"
    )
    try:
        ctx.exec_sql(ddl_sql)
    except PsqlError:
        pass
    else:
        oracle.assert_sql_error(f"SELECT * FROM {sql_ident(ctx.schema_name)}.{sql_ident(ft_missing)};")

    oracle.assert_sql_error(
        f"SELECT lamina.create_foreign_table({sql_literal(missing_lname)}, 'ft_bad', {sql_literal(ctx.schema_name)});"
    )


@tier(2)
@feature("F8")
def test_f8_t2_fdw_column_subset_and_type_mismatch(ctx: TestContext) -> None:
    """Manual FDW column subset succeeds while nonexistent column or mismatched type fails."""
    oracle = PgOracle(ctx)
    tbl = oracle.load_heap_and_lamina(
        table_name="fdw_colcheck",
        columns_sql="id bigint, tag text, amount double precision",
        columns=("id", "tag", "amount"),
        rows=[
            {"id": 1, "tag": "alpha", "amount": 10.5},
            {"id": 2, "tag": "beta", "amount": 20.5},
        ],
        sort_keys=("id",),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")

    # Subset in reversed column order must succeed and match heap
    ft_sub = "ft_subset_ok"
    ctx.exec_sql(
        f"CREATE FOREIGN TABLE {sql_ident(ctx.schema_name)}.{sql_ident(ft_sub)} "
        f"(amount double precision, id bigint) "
        f"SERVER lamina_server OPTIONS (table_name {sql_literal(tbl['lamina'])});"
    )
    ctx.track_foreign_table(ft_sub)
    oracle.assert_fdw_matches_pg(
        f"SELECT id, amount FROM {sql_ident(ft_sub)} ORDER BY id",
        f"SELECT id, amount FROM {sql_ident(tbl['heap'])} ORDER BY id",
        ordered=True,
        int_cols=("id",),
        float_cols=("amount",),
    )

    # Nonexistent column fails cleanly
    ft_badcol = "ft_bad_col"
    ctx.exec_sql(
        f"CREATE FOREIGN TABLE {sql_ident(ctx.schema_name)}.{sql_ident(ft_badcol)} "
        f"(id bigint, no_such_col text) "
        f"SERVER lamina_server OPTIONS (table_name {sql_literal(tbl['lamina'])});"
    )
    ctx.track_foreign_table(ft_badcol)
    oracle.assert_sql_error(f"SELECT id, no_such_col FROM {sql_ident(ft_badcol)};")

    # Mismatched column type (integer declared for text column) fails cleanly
    ft_badtype = "ft_bad_type"
    ctx.exec_sql(
        f"CREATE FOREIGN TABLE {sql_ident(ctx.schema_name)}.{sql_ident(ft_badtype)} "
        f"(id bigint, tag integer) "
        f"SERVER lamina_server OPTIONS (table_name {sql_literal(tbl['lamina'])});"
    )
    ctx.track_foreign_table(ft_badtype)
    oracle.assert_sql_error(f"SELECT id, tag FROM {sql_ident(ft_badtype)};")


@tier(2)
@feature("F8")
def test_f8_t2_fdw_name_collision_and_public_autocreate(ctx: TestContext) -> None:
    """create_foreign_table rejects collisions; public auto-creation skips existing public relations."""
    oracle = PgOracle(ctx)
    tbl = oracle.load_heap_and_lamina(
        table_name="fdw_coll_src",
        columns_sql="id bigint, val text",
        columns=("id", "val"),
        rows=[{"id": 1, "val": "x"}, {"id": 2, "val": "y"}],
        sort_keys=("id",),
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")

    # Colliding with existing heap table in ctx.schema_name fails cleanly
    oracle.assert_sql_error(
        f"SELECT lamina.create_foreign_table({sql_literal(tbl['lamina'])}, "
        f"{sql_literal(tbl['heap'])}, {sql_literal(ctx.schema_name)});"
    )

    # Auto-created foreign table in public (when no collision) is queryable
    pub_rows = ctx.query_pg(f"SELECT id, val FROM public.{sql_ident(tbl['lamina'])} ORDER BY id")
    oracle.assert_rows_equal(
        pub_rows,
        [{"id": 1, "val": "x"}, {"id": 2, "val": "y"}],
        ordered=True,
        int_cols=("id",),
    )

    # Pre-existing relation in public must be preserved without error when convert_table runs
    coll_name = f"pub_coll_{ctx.run_uid}"
    ctx.exec_sql(f"CREATE TABLE public.{sql_ident(coll_name)} (sentinel integer);")
    try:
        ctx.exec_sql(f"INSERT INTO public.{sql_ident(coll_name)} VALUES (999);")
        oracle.load_heap_table(
            "src_for_coll",
            "id bigint, val text",
            columns=("id", "val"),
            rows=[{"id": 10, "val": "ok"}],
        )
        oracle.convert_table("src_for_coll", coll_name)
        kept = ctx.query_pg(f"SELECT sentinel FROM public.{sql_ident(coll_name)}")
        assert kept == [{"sentinel": 999}], f"Existing public relation was overwritten: {kept!r}"
    finally:
        ctx.exec_sql(f"DROP TABLE IF EXISTS public.{sql_ident(coll_name)} CASCADE;", check=False)


@tier(2)
@feature("F8")
def test_f8_t2_fdw_prepared_statements_and_cursors(ctx: TestContext) -> None:
    """FDW works with PostgreSQL PREPARE/EXECUTE parameters and DECLARE CURSOR/FETCH."""
    oracle = PgOracle(ctx)
    ds = generate_star_schema_dataset(num_events=5000, num_users=50, num_products=20, seed=809)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_fdw_cur",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
        create_fdw=True,
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")

    with ctx.open_session() as sess:
        sess.execute(
            f"PREPARE q_ev(text, double precision) AS "
            f"SELECT to_jsonb(t)::text FROM ("
            f"SELECT event_id, region, amount FROM {sql_ident(ev['fdw'])} "
            f"WHERE region = $1 AND amount > $2 ORDER BY event_id LIMIT 20"
            f") AS t;"
        )
        for reg, thresh in (("us-east", 200.0), ("eu-west", 350.0)):
            ft_res = sess.execute(f"EXECUTE q_ev({sql_literal(reg)}, {thresh});")
            expected = ctx.query_pg(
                f"SELECT event_id, region, amount FROM {sql_ident(ev['heap'])} "
                f"WHERE region = {sql_literal(reg)} AND amount > {thresh} "
                f"ORDER BY event_id LIMIT 20"
            )
            actual = [
                json.loads(line, parse_float=Decimal)
                for line in ft_res.stdout.splitlines()
                if line.strip()
            ]
            oracle.assert_rows_equal(
                actual, expected, ordered=True, int_cols=("event_id",), float_cols=("amount",)
            )

        sess.execute("BEGIN;")
        sess.execute(
            f"DECLARE c_ev CURSOR FOR "
            f"SELECT event_id, amount FROM {sql_ident(ev['fdw'])} "
            f"WHERE event_id <= 30 ORDER BY event_id;"
        )
        b1 = sess.execute("FETCH 10 FROM c_ev;")
        b2 = sess.execute("FETCH 10 FROM c_ev;")
        sess.execute("CLOSE c_ev;")
        sess.execute("COMMIT;")

        lines1 = [ln for ln in b1.stdout.splitlines() if ln.strip()]
        lines2 = [ln for ln in b2.stdout.splitlines() if ln.strip()]
        assert len(lines1) == 10 and len(lines2) == 10
        assert lines1[0].split("|")[0].strip() == "1"
        assert lines2[0].split("|")[0].strip() == "11"
