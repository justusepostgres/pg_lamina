"""Tier 4: Real-World Application Scenarios — 10 end-to-end workloads (T4-01 .. T4-10)."""
from __future__ import annotations

from .concurrent import WorkerTask, run_concurrent, wait_until
from .oracle import (
    assert_lamina_matches_oracle,
    assert_oracle_error,
    assert_overflow_safe,
    check_ingest_csv_tsv,
    compare_results,
    query_lamina,
    query_pg_oracle,
)
from .pg_client import PostgresSession, run_sql, sql_ident, sql_literal
from .registry import TestContext, register_test


@register_test(
    test_id="T4-01",
    tier=4,
    bug_ids=("B01", "B02", "B03", "B04", "B15"),
    name="T4_01_ecommerce_order_analytics_oltp_sync",
    description="E-Commerce Order Analytics: sorted convert, concurrent OLTP DML + savepoints, bgworker auto-reconcile, 3VL & DISTINCT queries",
    requires_bgworker=True,
    requires_long_pgdata=True,
)
def test_t4_01(ctx: TestContext) -> None:
    lcl = ctx.get_long_cluster()
    db_cfg = ctx.new_db("t4_01", cluster=lcl)
    _, sch, h, l = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id bigint, region text, order_date date, customer_id double precision, status text, revenue double precision",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, 'us', '2026-01-01', 101.0, 'paid', 50.0),
            (2, 'us', '2026-01-01', 102.0, 'cancelled', 25.0),
            (3, 'eu', '2026-01-02', 101.0, NULL, 75.0);
        """,
        lamina_name="orders",
        sort_keys=("region", "order_date", "id"),
    )

    def _oltp_worker() -> None:
        with PostgresSession(db_cfg, application_name="t4_01_oltp") as s:
            s.execute(f"SET search_path TO {sql_ident(sch)}, public;")
            s.execute("BEGIN;")
            s.execute(f"INSERT INTO {sql_ident(h)} VALUES (4, 'eu', '2026-01-03', 103.0, 'paid', 120.0);")
            s.execute("SAVEPOINT failed_payment;")
            s.execute(f"INSERT INTO {sql_ident(h)} VALUES (5, 'apac', '2026-01-03', 104.0, 'failed', 999.0);")
            s.execute("ROLLBACK TO SAVEPOINT failed_payment;")
            s.execute("COMMIT;")

    def _update_worker() -> None:
        with PostgresSession(db_cfg, application_name="t4_01_upd") as s:
            s.execute(f"SET search_path TO {sql_ident(sch)}, public;")
            s.execute(f"UPDATE {sql_ident(h)} SET revenue = 60.0 WHERE id = 1;")

    outcomes = run_concurrent(
        [WorkerTask("oltp", _oltp_worker), WorkerTask("upd", _update_worker)],
        use_barrier=True,
        timeout=25.0,
    )
    for o in outcomes:
        assert o.ok, f"Worker {o.name} failed: {o.error}"

    ora_sql = (
        f"SELECT count(*) AS c, count(DISTINCT customer_id) AS dc, sum(revenue) AS rev "
        f"FROM {sql_ident(sch)}.{sql_ident(h)} WHERE NOT (status = 'cancelled')"
    )
    expected = query_pg_oracle(db_cfg, ora_sql)
    lam_sql = (
        f"SELECT count(*) AS c, count(DISTINCT customer_id) AS dc, sum(revenue) AS rev "
        f"FROM {l} WHERE NOT (status = 'cancelled')"
    )

    def _matches() -> bool:
        try:
            actual = query_lamina(db_cfg, lam_sql)
            compare_results(actual, expected, int_cols=("c", "dc"), float_cols=("rev",), context="T4-01")
            return True
        except AssertionError:
            return False

    wait_until(
        _matches,
        timeout=10.0,
        poll_interval=0.2,
        desc="T4-01 e-commerce auto-reconcile",
    )


@register_test(
    test_id="T4-02",
    tier=4,
    bug_ids=("B04", "B06", "B07", "B12", "B14"),
    name="T4_02_clickstream_adtech_attribution",
    description="Clickstream & AdTech Attribution: Parquet + heap append, REGEXP_REPLACE host extraction, AVG(octet_length), LIKE '%', amount NaN/-0.0, query_workers 1 vs 8",
    requires_extension=False,
)
def test_t4_02(ctx: TestContext) -> None:
    pq = ctx.fixtures_dir / "events.parquet"
    sch = ctx.new_schema("t4_02")
    if not ctx.oracle_only:
        ctx.ensure_extension()
    run_sql(
        ctx.cfg,
        f"""
        CREATE TABLE {sql_ident(sch)}.clicks (
            id bigint, counter_id integer, region_id integer, event_date date,
            event_time timestamp, phrase text, url text, amount double precision
        );
        CREATE TABLE {sql_ident(sch)}.clicks_ora (LIKE {sql_ident(sch)}.clicks);
        INSERT INTO {sql_ident(sch)}.clicks_ora VALUES
            (1, 10, 100, '2026-01-01', '2026-01-01 10:01:00', '', 'https://example.com/a', 10.5),
            (2, 10, 100, '2026-01-01', '2026-01-01 10:01:30', 'rust', 'https://google.com/search?q=rust', 20.5),
            (3, 10, 200, '2026-01-02', '2026-01-02 11:05:00', 'rust', 'https://example.com/b', 30.0),
            (4, 20, 100, '2026-01-02', '2026-01-02 12:15:00', 'postgres', 'https://pg.org/docs', 40.0);
        """,
    )
    lname = ctx.track_lamina_table(f"clicks_{sch}")
    if not ctx.oracle_only:
        run_sql(
            ctx.cfg,
            f"SELECT lamina.ingest_parquet({sql_literal(str(pq))}, {sql_literal(lname)}, NULL, {sql_literal(sch + '.clicks')}::regclass);",
        )

    run_sql(
        ctx.cfg,
        f"""
        CREATE TABLE {sql_ident(sch)}.clicks_batch (LIKE {sql_ident(sch)}.clicks);
        INSERT INTO {sql_ident(sch)}.clicks_batch VALUES
            (10, 10, 1, '2026-01-02', '2026-01-02 10:00:00', 'promo', 'http://www./foo', 5.0),
            (11, 10, 1, '2026-01-02', '2026-01-02 10:01:00', 'promo', 'http://www./bar', 5.0),
            (12, 20, 2, '2026-01-02', '2026-01-02 10:02:00', 'nl', 'https://example.com/p' || chr(10) || 'q', 'NaN'::double precision),
            (13, 20, 2, '2026-01-02', '2026-01-02 10:03:00', 'dollar', '$1_promo', -0.0),
            (14, 30, 3, '2026-01-02', '2026-01-02 10:04:00', NULL, NULL, 0.0);
        """,
    )
    if not ctx.oracle_only:
        run_sql(ctx.cfg, f"SELECT lamina.append_table({sql_literal(sch + '.clicks_batch')}::regclass, {sql_literal(lname)}, 'keep');")

    src_ora = f"(SELECT * FROM {sql_ident(sch)}.clicks_ora UNION ALL SELECT * FROM {sql_ident(sch)}.clicks_batch) c"
    expr = r"REGEXP_REPLACE(url, '^https?://(?:www\.)?([^/]+)/.*$', '\1')"

    def _run_queries(conn, src_lam: str, *, oracle_only: bool, tag: str) -> None:
        r_host = assert_lamina_matches_oracle(
            conn,
            f"SELECT {expr} AS host, avg(octet_length(url)) AS avgl, count(*) AS cnt "
            f"FROM {src_lam} WHERE url LIKE '%' GROUP BY host HAVING count(*) > 0 ORDER BY host",
            f"SELECT {expr} AS host, avg(octet_length(url)) AS avgl, count(*) AS cnt "
            f"FROM {src_ora} WHERE url LIKE '%' GROUP BY host HAVING count(*) > 0 ORDER BY host",
            oracle_only=oracle_only,
            ordered=True,
            int_cols=("cnt",),
            float_cols=("avgl",),
            context=f"T4-02 host {tag}",
        )
        assert any(r["host"] == "www." and r["cnt"] == 2 for r in r_host), f"Expected www. host group: {r_host}"
        assert_lamina_matches_oracle(
            conn,
            f"SELECT count(*) AS c FROM {src_lam} WHERE url NOT LIKE '%'",
            f"SELECT count(*) AS c FROM {src_ora} WHERE url NOT LIKE '%'",
            oracle_only=oracle_only,
            int_cols=("c",),
            context=f"T4-02 not like {tag}",
        )
        assert_lamina_matches_oracle(
            conn,
            f"SELECT count(DISTINCT amount) AS da, min(amount) AS mn, max(amount) AS mx, sum(amount) AS sm FROM {src_lam}",
            f"SELECT count(DISTINCT amount) AS da, min(amount) AS mn, max(amount) AS mx, sum(amount) AS sm FROM {src_ora}",
            oracle_only=oracle_only,
            int_cols=("da",),
            float_cols=("mn", "mx", "sm"),
            context=f"T4-02 amount aggs {tag}",
        )
        assert_lamina_matches_oracle(
            conn,
            f"SELECT amount, count(*) AS c FROM {src_lam} GROUP BY amount ORDER BY amount ASC NULLS LAST",
            f"SELECT amount, count(*) AS c FROM {src_ora} GROUP BY amount ORDER BY amount ASC NULLS LAST",
            oracle_only=oracle_only,
            ordered=True,
            int_cols=("c",),
            float_cols=("amount",),
            context=f"T4-02 amount groupby {tag}",
        )

    if ctx.oracle_only:
        _run_queries(ctx.cfg, src_ora, oracle_only=True, tag="oracle_only")
        return

    with PostgresSession(ctx.cfg) as sess:
        for workers in (1, 8):
            sess.execute(f"BEGIN; SET LOCAL lamina.query_workers = {workers};")
            _run_queries(sess, lname, oracle_only=False, tag=f"workers={workers}")
            sess.execute("COMMIT;")


@register_test(
    test_id="T4-03",
    tier=4,
    bug_ids=("B06", "B07", "B08", "B09", "B11"),
    name="T4_03_financial_ledger_risk_extremes",
    description="Financial Ledger & Risk Extremes: i64::MIN/MAX, i16::MIN/MAX, -0.0/0.0/NaN/Infinity/-Infinity, overflow safety",
    requires_extension=False,
)
def test_t4_03(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id int, acct int, tier_code smallint, amount_cents bigint, rate double precision",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, 1, -32768, -9223372036854775808, -0.0),
            (2, 1, 32767, 9223372036854775807, 0.0),
            (3, 2, 10, 5000000000000000000, 'Infinity'::double precision),
            (4, 2, 10, 5000000000000000000, '-Infinity'::double precision),
            (5, 3, 5, 100, 'NaN'::double precision);
        """,
        prefix="t4_03",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(DISTINCT rate) AS dr, min(rate) AS mn, max(rate) AS mx FROM {l}",
        f"SELECT count(DISTINCT rate) AS dr, min(rate) AS mn, max(rate) AS mx FROM {sql_ident(sch)}.{sql_ident(h)}",
        oracle_only=ctx.oracle_only,
        int_cols=("dr",),
        float_cols=("mn", "mx"),
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT id, rate FROM {l} ORDER BY rate ASC NULLS LAST, id ASC",
        f"SELECT id, rate FROM {sql_ident(sch)}.{sql_ident(h)} ORDER BY rate ASC NULLS LAST, id ASC",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("id",),
        float_cols=("rate",),
    )
    assert_overflow_safe(
        cfg,
        f"SELECT acct, sum(amount_cents) AS total FROM {l} GROUP BY acct ORDER BY acct",
        f"SELECT acct, sum(amount_cents::numeric) AS total FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY acct ORDER BY acct",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("acct",),
        numeric_cols=("total",),
    )
    assert_overflow_safe(
        cfg,
        f"SELECT tier_code + 1 AS next_tier, count(*) AS c FROM {l} WHERE tier_code = 32767 GROUP BY tier_code + 1",
        f"SELECT tier_code::bigint + 1 AS next_tier, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE tier_code = 32767 GROUP BY tier_code::bigint + 1",
        oracle_only=ctx.oracle_only,
        int_cols=("next_tier", "c"),
    )


@register_test(
    test_id="T4-04",
    tier=4,
    bug_ids=("B04", "B05", "B06"),
    name="T4_04_iot_telemetry_multi_granule_nan",
    description="IoT Telemetry Fleet Monitoring: 20,000+ rows across mixed zstd/lz4 parts with all-NaN granule, DATE_TRUNC, EXTRACT(MINUTE), COUNT(NULL)",
    requires_extension=False,
)
def test_t4_04(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id int, ts timestamp, reading double precision",
        rows_sql="""
        INSERT INTO {heap}
        SELECT g,
               '2026-06-01 12:00:00'::timestamp + ((g % 10) * interval '1 minute'),
               CASE WHEN g <= 8192 THEN 'NaN'::double precision ELSE (g % 50)::double precision END
        FROM generate_series(1, 10000) AS g;
        """,
        prefix="t4_04",
    )
    if not ctx.oracle_only:
        with PostgresSession(cfg) as sess:
            sess.execute(
                f"SET lamina.storage_compression = 'lz4'; "
                f"INSERT INTO {sql_ident(sch)}.{sql_ident(h)} "
                f"SELECT g, '2026-06-01 12:05:00'::timestamp, CASE WHEN g % 2 = 0 THEN 1.0 ELSE 'NaN'::double precision END "
                f"FROM generate_series(10001, 20500) AS g; "
                f"SELECT lamina.reconcile_table({sql_literal(l)});"
            )
    else:
        run_sql(
            cfg,
            f"INSERT INTO {sql_ident(sch)}.{sql_ident(h)} "
            f"SELECT g, '2026-06-01 12:05:00'::timestamp, CASE WHEN g % 2 = 0 THEN 1.0 ELSE 'NaN'::double precision END "
            f"FROM generate_series(10001, 20500) AS g;",
        )

    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(*) AS c, count(NULL) AS cn, min(reading) AS mn, max(reading) AS mx, sum(reading) AS sm FROM {l}",
        f"SELECT count(*) AS c, count(NULL) AS cn, min(reading) AS mn, max(reading) AS mx, sum(reading) AS sm FROM {sql_ident(sch)}.{sql_ident(h)}",
        oracle_only=ctx.oracle_only,
        int_cols=("c", "cn"),
        float_cols=("mn", "mx", "sm"),
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT date_trunc('minute', ts) AS m, count(DISTINCT reading) AS d, count(NULL) AS cn FROM {l} GROUP BY m ORDER BY m",
        f"SELECT date_trunc('minute', ts) AS m, count(DISTINCT reading) AS d, count(NULL) AS cn FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY m ORDER BY m",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("d", "cn"),
        timestamp_cols=("m",),
    )


@register_test(
    test_id="T4-05",
    tier=4,
    bug_ids=("B15", "B16"),
    name="T4_05_schema_migration_live_pipeline",
    description="Schema Migration & Live Ingestion Pipeline: DROP COLUMN legacy_tag + 17 incremental flushes + UPDATE + query",
    requires_extension=False,
)
def test_t4_05(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id int, legacy_tag text, metric double precision",
        rows_sql="INSERT INTO {heap} VALUES (1, 'old1', 10.0), (2, 'old2', 20.0);",
        prefix="t4_05",
    )
    run_sql(cfg, f"ALTER TABLE {sql_ident(sch)}.{sql_ident(h)} DROP COLUMN legacy_tag;")
    for batch in range(1, 18):
        run_sql(cfg, f"INSERT INTO {sql_ident(sch)}.{sql_ident(h)} (id, metric) VALUES ({10 + batch}, {batch * 1.5});")
        if not ctx.oracle_only:
            run_sql(cfg, f"SELECT lamina.reconcile_table({sql_literal(l)});")
    run_sql(cfg, f"UPDATE {sql_ident(sch)}.{sql_ident(h)} SET metric = 99.5 WHERE id = 1;")
    if not ctx.oracle_only:
        run_sql(cfg, f"SELECT lamina.reconcile_table({sql_literal(l)});")
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(*) AS c, sum(metric) AS s FROM {l}",
        f"SELECT count(*) AS c, sum(metric) AS s FROM {sql_ident(sch)}.{sql_ident(h)}",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
        float_cols=("s",),
    )


@register_test(
    test_id="T4-06",
    tier=4,
    bug_ids=("B03", "B14"),
    name="T4_06_saas_multitenant_log_analytics_retention",
    description="SaaS Multi-Tenant Log Analytics: DictU16 tenant_id + Plain msg, TRUNCATE + re-ingest, 3VL NOT(OR), LIMIT/OFFSET",
    requires_extension=False,
)
def test_t4_06(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id int, tenant text, level text, msg text",
        rows_sql="INSERT INTO {heap} VALUES (1, 't1', 'DEBUG', 'health check');",
        prefix="t4_06",
    )
    run_sql(
        cfg,
        f"""
        TRUNCATE {sql_ident(sch)}.{sql_ident(h)};
        INSERT INTO {sql_ident(sch)}.{sql_ident(h)}
        SELECT g,
               'tenant_' || (g % 4)::text,
               CASE WHEN g % 5 = 0 THEN 'DEBUG' WHEN g % 3 = 0 THEN NULL ELSE 'INFO' END,
               CASE WHEN g % 7 = 0 THEN 'health probe' WHEN g % 4 = 0 THEN NULL ELSE 'request_' || repeat('z', 40) || '_' || g::text END
        FROM generate_series(1, 120) AS g;
        """,
    )
    if not ctx.oracle_only:
        run_sql(cfg, f"SELECT lamina.reconcile_table({sql_literal(l)});")
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT id, tenant, msg FROM {l} WHERE NOT (level = 'DEBUG' OR msg LIKE '%health%') ORDER BY id DESC LIMIT 20 OFFSET 5",
        f"SELECT id, tenant, msg FROM {sql_ident(sch)}.{sql_ident(h)} WHERE NOT (level = 'DEBUG' OR msg LIKE '%health%') ORDER BY id DESC LIMIT 20 OFFSET 5",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("id",),
    )


@register_test(
    test_id="T4-07",
    tier=4,
    bug_ids=("B13", "B17"),
    name="T4_07_healthcare_billing_calendar_and_groupby_audit",
    description="Healthcare/Billing Calendar Validation & Audit: valid leap billing dates pass; impossible dates & invalid GROUP BY error",
    requires_extension=False,
)
def test_t4_07(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="claim_id int, dept text, bill_date date, amount double precision",
        rows_sql="INSERT INTO {heap} VALUES (1, 'cardio', '2024-02-29', 250.0), (2, 'cardio', '2000-02-29', 150.0), (3, 'neuro', '2024-03-01', 300.0);",
        prefix="t4_07",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT dept, sum(amount) AS total FROM {l} WHERE bill_date IN ('2024-02-29', '2000-02-29') GROUP BY dept",
        f"SELECT dept, sum(amount) AS total FROM {sql_ident(sch)}.{sql_ident(h)} WHERE bill_date IN ('2024-02-29', '2000-02-29') GROUP BY dept",
        oracle_only=ctx.oracle_only,
        float_cols=("total",),
    )
    for bad_date in ("2024-02-31", "2023-02-29", "1900-02-29"):
        assert_oracle_error(
            cfg,
            f"SELECT count(*) FROM {l} WHERE bill_date = '{bad_date}'",
            f"SELECT count(*) FROM {sql_ident(sch)}.{sql_ident(h)} WHERE bill_date = '{bad_date}'",
            oracle_only=ctx.oracle_only,
        )
    assert_oracle_error(
        cfg,
        f"SELECT dept, bill_date, count(*) FROM {l} GROUP BY dept",
        f"SELECT dept, bill_date, count(*) FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY dept",
        oracle_only=ctx.oracle_only,
    )


@register_test(
    test_id="T4-08",
    tier=4,
    bug_ids=("B02", "B15"),
    name="T4_08_high_concurrency_bulk_load_and_bi",
    description="2 concurrent writer sessions + reconcile_table + 4 concurrent BI sessions via bgworker across zstd/lz4",
    requires_bgworker=True,
    requires_long_pgdata=True,
)
def test_t4_08(ctx: TestContext) -> None:
    lcl = ctx.get_long_cluster()
    db_cfg = ctx.new_db("t4_08", cluster=lcl)
    _, sch, h, l = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, k int, v double precision",
        rows_sql="INSERT INTO {heap} SELECT g, g % 4, g::double precision FROM generate_series(1, 40) AS g;",
        lamina_name="bi_fact",
    )

    def _writer(offset: int) -> None:
        with PostgresSession(db_cfg, application_name=f"t4_08_w{offset}") as s:
            s.execute(f"SET search_path TO {sql_ident(sch)}, public;")
            for b in range(4):
                s.execute(f"INSERT INTO {sql_ident(h)} SELECT g, g % 4, g::double precision FROM generate_series({offset + b * 10}, {offset + b * 10 + 9}) AS g;")
            if offset == 1000:
                s.execute("SET LOCAL lamina.storage_compression = 'lz4';")
            s.execute(f"SELECT lamina.reconcile_table({sql_literal(l)});")

    def _reader(idx: int) -> int:
        with PostgresSession(db_cfg, application_name=f"t4_08_r{idx}") as s:
            for _ in range(4):
                rows = query_lamina(s, f"SELECT count(*) AS c FROM {l}")
                assert rows[0]["c"] >= 40
        return idx

    outcomes = run_concurrent(
        [
            WorkerTask("w1", lambda: _writer(1000)),
            WorkerTask("w2", lambda: _writer(2000)),
            *[WorkerTask(f"r{i}", lambda i=i: _reader(i)) for i in range(4)],
        ],
        use_barrier=True,
        timeout=35.0,
    )
    for o in outcomes:
        assert o.ok, f"Worker {o.name} failed: {o.error}"

    run_sql(db_cfg, f"SELECT lamina.reconcile_table({sql_literal(l)});")
    assert_lamina_matches_oracle(
        db_cfg,
        f"SELECT k, count(*) AS c, sum(v) AS s FROM {l} GROUP BY k ORDER BY k",
        f"SELECT k, count(*) AS c, sum(v) AS s FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY k ORDER BY k",
        ordered=True,
        int_cols=("k", "c"),
        float_cols=("s",),
    )


@register_test(
    test_id="T4-09",
    tier=4,
    bug_ids=("B01", "B10", "B15"),
    name="T4_09_extension_lifecycle_reset_and_recovery",
    description="Install -> multi-table convert -> savepoint rollbacks -> TRUNCATE lamina.tables -> re-convert -> DROP EXTENSION -> CREATE EXTENSION -> bgworker query",
    requires_bgworker=True,
    requires_long_pgdata=True,
)
def test_t4_09(ctx: TestContext) -> None:
    lcl = ctx.get_long_cluster()
    db_cfg = ctx.new_db("t4_09", cluster=lcl)
    sch = ctx.new_schema("dr", cfg=db_cfg)
    run_sql(
        db_cfg,
        f"CREATE TABLE {sql_ident(sch)}.h1 (id int); INSERT INTO {sql_ident(sch)}.h1 VALUES (1), (2); "
        f"CREATE TABLE {sql_ident(sch)}.h2 (id int); INSERT INTO {sql_ident(sch)}.h2 VALUES (3), (4); "
        f"SELECT lamina.convert_table({sql_literal(sch + '.h1')}::regclass, 'dr_1'); "
        f"SELECT lamina.convert_table({sql_literal(sch + '.h2')}::regclass, 'dr_2');",
    )
    with PostgresSession(db_cfg) as sess:
        sess.execute("BEGIN; SAVEPOINT s1; DELETE FROM lamina.tables WHERE name = 'dr_1'; ROLLBACK TO SAVEPOINT s1; COMMIT;")
    assert query_lamina(db_cfg, "SELECT count(*) AS c FROM dr_1") == [{"c": 2}]

    run_sql(db_cfg, "TRUNCATE lamina.tables RESTART IDENTITY CASCADE;")
    run_sql(db_cfg, f"SELECT lamina.convert_table({sql_literal(sch + '.h1')}::regclass, 'dr_1');")
    assert query_lamina(db_cfg, "SELECT count(*) AS c FROM dr_1") == [{"c": 2}]

    run_sql(db_cfg, "DROP EXTENSION pg_lamina CASCADE;")
    db_dir = ctx.db_storage_dir(db_cfg, cluster=lcl)
    assert not db_dir.exists() or not any(db_dir.iterdir()), f"Orphaned dirs in {db_dir}"

    run_sql(db_cfg, "CREATE EXTENSION pg_lamina;")
    run_sql(db_cfg, f"SELECT lamina.convert_table({sql_literal(sch + '.h1')}::regclass, 'dr_1_recovered');")
    assert_lamina_matches_oracle(
        db_cfg,
        "SELECT id FROM dr_1_recovered ORDER BY id",
        f"SELECT id FROM {sql_ident(sch)}.h1 ORDER BY id",
        ordered=True,
        int_cols=("id",),
    )


@register_test(
    test_id="T4-10",
    tier=4,
    bug_ids=("B18",),
    name="T4_10_direct_file_ingest_api_conformance",
    description="Verify ingest_parquet bulk load + sorted range queries and audit ingest_csv/ingest_tsv Bug #18 conformance",
    requires_extension=False,
)
def test_t4_10(ctx: TestContext) -> None:
    sch = ctx.new_schema("t4_10")
    fdir = ctx.cluster.paths.root / "fixtures"
    fdir.mkdir(parents=True, exist_ok=True)
    csv_path = fdir / "t4_10.csv"
    csv_path.write_text("id,tag\n1,alpha\n2,beta\n", encoding="utf-8")
    run_sql(ctx.cfg, f"CREATE TABLE {sql_ident(sch)}.csv_ora (id int, tag text);")
    lname_csv = ctx.track_lamina_table(f"csv10_{sch}")
    check_ingest_csv_tsv(
        ctx.cfg,
        fn_name="ingest_csv",
        fixture_path=csv_path,
        dest_name=lname_csv,
        oracle_table=f"{sql_ident(sch)}.csv_ora",
        query_sql_lamina=f"SELECT id, tag FROM {lname_csv} ORDER BY id",
        query_sql_oracle=f"SELECT id, tag FROM {sql_ident(sch)}.csv_ora ORDER BY id",
        schema=sch,
        has_header=True,
        delimiter=",",
        oracle_only=ctx.oracle_only,
        context="T4-10 ingest_csv",
    )

    if ctx.oracle_only:
        return

    ctx.ensure_extension()
    pq = ctx.fixtures_dir / "events.parquet"
    lname_pq = ctx.track_lamina_table(f"pq10_{sch}")
    run_sql(
        ctx.cfg,
        f"""
        CREATE TABLE {sql_ident(sch)}.src_events (
            id bigint, counter_id integer, region_id integer, event_date date,
            event_time timestamp, phrase text, url text, amount double precision
        );
        SELECT lamina.ingest_parquet(
            {sql_literal(str(pq))},
            {sql_literal(lname_pq)},
            ARRAY['counter_id', 'event_date', 'id'],
            {sql_literal(sch + '.src_events')}::regclass
        );
        """,
    )
    rows = query_lamina(ctx.cfg, f"SELECT count(*) AS c FROM {lname_pq} WHERE counter_id = 10")
    assert rows == [{"c": 3}], f"Unexpected sorted events count: {rows}"
