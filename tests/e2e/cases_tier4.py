"""Tier 4 E2E Tests (7 tests): Real-World Application Scenarios."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import threading

from .helpers import (
    SEGMENT_ROWS,
    assert_explain_no_sort,
    assert_sql_fails_atomically,
    create_scratch_ext_db,
    get_segments_snapshot,
    get_table_meta,
    require_extension_versions,
    scalar,
    scalar_int,
)
from .isolation import TestContext, sql_literal
from .oracle import (
    assert_lamina_matches_oracle,
    compare_results,
    profile_lamina,
    query_lamina,
    query_pg_oracle,
)
from .pg_client import copy_csv_stdin, createdb, pg_dump, pg_restore, run_psql
from .registry import test_case


@test_case(
    id="T4_01_clickbench_style_event_pipeline",
    tier=4,
    feature="F05",
    related_features=("F01", "F02", "F03", "F08", "F09"),
    description="ClickBench-style analytics: derived columns + summaries + 150k sorted convert + 3 hourly appends + compact",
)
def t4_01_clickbench_style_event_pipeline(ctx: TestContext) -> None:
    dest = ctx.lamina_name("cb_hits")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute(
            f"""
            BEGIN;
            CREATE TABLE hits_base AS
            SELECT (i % 50)::integer AS region_id,
                   (i % 1200)::bigint AS user_id,
                   CASE WHEN i % 15 = 0 THEN NULL ELSE 'https://site' || (i % 8) || '.example.com/p/' || (i % 5) END AS referer,
                   timestamp '2025-01-01 00:00:00' + i * interval '1 second' AS event_time
            FROM generate_series(1, 150000) i;
            CREATE TABLE hits_oracle AS TABLE hits_base;
            SET LOCAL lamina.regexp_replace_columns = '{{"ref_host":["referer","^https?://([^/]+)/.*$","\\\\1"]}}';
            SET LOCAL lamina.byte_length_columns = '{{"ref_host":"ref_bytes"}}';
            SET LOCAL lamina.frequency_column = 'ref_host';
            SET LOCAL lamina.distinct_column = 'ref_host';
            SET LOCAL lamina.integer_frequency_column = 'region_id';
            SELECT lamina.convert_table_sorted('hits_base', {sql_literal(dest)}, ARRAY['region_id', 'event_time']);
            COMMIT;
            """
        )
        # 3 hourly append batches (+50,000 rows total)
        sess.execute("CREATE TABLE hits_stage (region_id integer, user_id bigint, referer text, event_time timestamp);")
        for b, (cnt, host_mod) in enumerate(((20000, 8), (15000, 10), (15000, 12))):
            offset = 150000 + b * 20000
            sess.execute(
                f"""
                INSERT INTO hits_stage
                SELECT (i % 50)::integer,
                       (i % 1500)::bigint,
                       CASE WHEN i % 12 = 0 THEN NULL ELSE 'https://site' || (i % {host_mod}) || '.example.com/q' END,
                       timestamp '2025-01-03 00:00:00' + i * interval '1 second'
                FROM generate_series({offset + 1}, {offset + cnt}) i;
                INSERT INTO hits_oracle SELECT * FROM hits_stage;
                SELECT lamina.append_table('hits_stage', {sql_literal(dest)}, 'truncate');
                """
            )

        sess.execute("SET lamina.frequency_summary = on; SET lamina.sealed_distinct = on;")
        q_topk = f"SELECT ref_host, count(*) AS n FROM {dest} WHERE ref_host <> '' GROUP BY ref_host ORDER BY n DESC, ref_host LIMIT 5"
        q_topk_pg = 'SELECT ref_host, count(*) AS n FROM (SELECT regexp_replace(referer, \'^https?://([^/]+)/.*$\', \'\\1\') AS ref_host FROM hits_oracle WHERE referer IS NOT NULL AND referer <> \'\') sub WHERE ref_host <> \'\' GROUP BY ref_host ORDER BY n DESC, ref_host COLLATE "C" LIMIT 5'
        assert_lamina_matches_oracle(sess, q_topk, q_topk_pg, ordered=True, int_cols=("n",))
        assert_lamina_matches_oracle(
            sess,
            f"SELECT count(DISTINCT ref_host) AS nd, count(*) AS total, sum(ref_bytes) AS sb FROM {dest}",
            "SELECT count(DISTINCT regexp_replace(referer, '^https?://([^/]+)/.*$', '\\1')) AS nd, count(*) AS total, sum(octet_length(regexp_replace(referer, '^https?://([^/]+)/.*$', '\\1'))) AS sb FROM hits_oracle",
            int_cols=("nd", "total", "sb"),
        )

        # Compact restores fast paths and 131,072 segmentation
        assert scalar_int(sess, f"SELECT lamina.compact_table({sql_literal(dest)});") == 200000
        assert [s["ordinal"] for s in get_segments_snapshot(sess, dest)] == [0, 1]
        p = profile_lamina(sess, q_topk)
        assert p.get("exact_top_count", {}).get("strategy") == "frequency_summary", p
        p_sd = profile_lamina(sess, f"SELECT count(DISTINCT ref_host) AS nd FROM {dest}")
        assert p_sd.get("cache_usage", {}).get("sealed_distinct") is True, p_sd


@test_case(
    id="T4_02_cdc_hybrid_streaming_to_compaction",
    tier=4,
    feature="F07",
    related_features=("F02", "F05", "F06"),
    description="OLTP heap (PK/index/view) -> sorted convert -> attached CDC stream (INSERT/ROLLBACK/COPY) -> flush -> compact",
)
def t4_02_cdc_hybrid_streaming_to_compaction(ctx: TestContext) -> None:
    dest = ctx.lamina_name("cdc_orders")
    ctx.exec_sql(
        f"""
        LOAD 'pg_lamina';
        CREATE TABLE orders (
            id bigint PRIMARY KEY,
            tenant_id integer NOT NULL,
            amount integer NOT NULL,
            status text NOT NULL
        );
        CREATE INDEX idx_orders_tenant ON orders (tenant_id);
        CREATE VIEW v_orders_summary AS SELECT tenant_id, count(*) AS cnt, sum(amount) AS total FROM orders GROUP BY tenant_id;

        INSERT INTO orders SELECT i, (i % 20), (i % 100) + 1, 'init' FROM generate_series(1, 3000) i;
        SELECT lamina.convert_table_sorted('orders', {sql_literal(dest)}, ARRAY['tenant_id', 'id']);
        SELECT lamina.attach_staging_table('orders', {sql_literal(dest)});
        """
    )
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute("SET lamina.ingest_batch_rows = 5000;")
        # Committed batch 1
        sess.execute("INSERT INTO orders SELECT i, (i % 20), (i % 100) + 1, 'live' FROM generate_series(3001, 7000) i;")
        # Rolled-back batch (must not pollute lamina)
        sess.execute("BEGIN; INSERT INTO orders SELECT i, 99, 999, 'aborted' FROM generate_series(90001, 91000) i; ROLLBACK;")

    # COPY batch (+16,000 rows; runs in fresh subprocess with default ingest_batch_rows, flushed by flush_table below)
    copy_csv_stdin(
        ctx.cfg,
        "orders",
        (f"{i},{i % 20},{(i % 100) + 1},copy" for i in range(7001, 23001)),
        schema=ctx.schema_name,
    )

    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT tenant_id, count(*) AS cnt, sum(amount) AS total FROM {dest} GROUP BY tenant_id ORDER BY tenant_id",
        "SELECT tenant_id, cnt, total FROM v_orders_summary ORDER BY tenant_id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("tenant_id", "cnt", "total"),
    )
    scalar_int(ctx.cfg, f"SELECT lamina.flush_table({sql_literal(dest)});")
    assert scalar_int(ctx.cfg, f"SELECT lamina.compact_table({sql_literal(dest)});") == 23000
    assert_explain_no_sort(ctx.cfg, f"SELECT tenant_id, id FROM {dest} ORDER BY tenant_id ASC NULLS LAST LIMIT 20")
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT tenant_id, count(*) AS cnt, sum(amount) AS total FROM {dest} GROUP BY tenant_id ORDER BY tenant_id",
        "SELECT tenant_id, cnt, total FROM v_orders_summary ORDER BY tenant_id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("tenant_id", "cnt", "total"),
    )


@test_case(
    id="T4_03_multi_tenant_concurrent_ingestion_service",
    tier=4,
    feature="F03",
    related_features=("F05", "F07", "F08"),
    description="4 concurrent ingestion workers (append + attached INSERT) + 2 dashboard readers across 262k+ rows -> compact",
)
def t4_03_multi_tenant_concurrent_ingestion_service(ctx: TestContext) -> None:
    dest = ctx.lamina_name("mt_ingest")
    ctx.exec_sql(
        f"""
        CREATE TABLE base AS
        SELECT 0 AS tenant, i::bigint AS seq, 1 AS val FROM generate_series(1, 22000) i;
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        SELECT lamina.attach_staging_table('base', {sql_literal(dest)});
        """
    )
    for w in (1, 2, 3):
        ctx.exec_sql(
            f"""
            CREATE TABLE stg_{w} AS
            SELECT {w} AS tenant, i::bigint AS seq, 1 AS val FROM generate_series(1, 80000) i;
            """
        )

    barrier = threading.Barrier(6)
    reader_errors: list[str] = []

    def append_worker(w: int) -> int:
        barrier.wait(timeout=30)
        return scalar_int(
            ctx.cfg,
            f"SELECT lamina.append_table('stg_{w}', {sql_literal(dest)}, 'drop');",
            schema=ctx.schema_name,
            timeout=180.0,
        )

    def hybrid_worker() -> None:
        barrier.wait(timeout=30)
        ctx.exec_sql(
            f"""
            LOAD 'pg_lamina';
            SET lamina.ingest_batch_rows = 2500;
            INSERT INTO base SELECT 4, i::bigint, 1 FROM generate_series(1, 5000) i;
            SELECT lamina.flush_table({sql_literal(dest)});
            """
        )

    def reader_worker() -> None:
        barrier.wait(timeout=30)
        prev_n = 0
        for _ in range(4):
            try:
                rows = query_lamina(ctx.cfg, f"SELECT count(*) AS n FROM {dest}")
                cur_n = int(rows[0]["n"])
                if cur_n < prev_n:
                    reader_errors.append(f"Non-monotonic read: {cur_n} < {prev_n}")
                prev_n = cur_n
            except Exception as exc:
                reader_errors.append(str(exc))

    with ThreadPoolExecutor(max_workers=6) as pool:
        f_a1 = pool.submit(append_worker, 1)
        f_a2 = pool.submit(append_worker, 2)
        f_a3 = pool.submit(append_worker, 3)
        f_hyb = pool.submit(hybrid_worker)
        f_r1 = pool.submit(reader_worker)
        f_r2 = pool.submit(reader_worker)
        assert f_a1.result(timeout=180) == 80000
        assert f_a2.result(timeout=180) == 80000
        assert f_a3.result(timeout=180) == 80000
        f_hyb.result(timeout=180)
        f_r1.result(timeout=180)
        f_r2.result(timeout=180)

    assert not reader_errors, f"Reader errors: {reader_errors}"
    expected_total = 22000 + 3 * 80000 + 5000  # 267,000 > 262,144
    total = scalar_int(ctx.cfg, f"SELECT lamina.compact_table({sql_literal(dest)});", timeout=180.0)
    assert total == expected_total
    assert len(get_segments_snapshot(ctx.cfg, dest)) == 3
    assert query_lamina(ctx.cfg, f"SELECT tenant, count(*) AS n FROM {dest} GROUP BY tenant ORDER BY tenant") == [
        {"tenant": 0, "n": 22000},
        {"tenant": 1, "n": 80000},
        {"tenant": 2, "n": 80000},
        {"tenant": 3, "n": 80000},
        {"tenant": 4, "n": 5000},
    ]


@test_case(
    id="T4_04_production_upgrade_020_to_030_and_dr_backup",
    tier=4,
    feature="F10",
    related_features=("F01", "F02", "F03", "F05", "F07"),
    description="0.2.0 cluster -> upgrade 0.3.0 -> attach staging + append -> pg_dump/pg_restore -> compact + audit",
)
def t4_04_production_upgrade_020_to_030_and_dr_backup(ctx: TestContext) -> None:
    require_extension_versions(ctx.cfg, "0.2.0", "0.3.0")
    prod_db = create_scratch_ext_db(ctx, "prod_020", version="0.2.0")
    dr_db = ctx.register_scratch_db("dr_standby")
    tmp_dir = ctx.make_tmp_dir("prod_dr")
    dump_path = tmp_dir / "prod_backup.dump"

    run_psql(
        ctx.cfg,
        f"""
        CREATE TABLE t_empty (id bigint);
        SELECT lamina.convert_table('t_empty', 'prod_empty');

        CREATE TABLE t_sorted (k integer, id bigint);
        INSERT INTO t_sorted SELECT (i % 100), i FROM generate_series(1, 5000) i;
        SELECT lamina.convert_table_sorted('t_sorted', 'prod_sorted', ARRAY['k']);

        CREATE TABLE t_big AS SELECT i::bigint AS id FROM generate_series(1, {SEGMENT_ROWS + 5}) i;
        SELECT lamina.convert_table('t_big', 'prod_big');

        ALTER EXTENSION pg_lamina UPDATE TO '0.3.0';

        CREATE TABLE stg_sorted (k integer, id bigint);
        INSERT INTO stg_sorted SELECT (i % 100), 10000 + i FROM generate_series(1, 1000) i;
        SELECT lamina.append_table('stg_sorted', 'prod_sorted');

        CREATE TABLE live_sorted (k integer, id bigint);
        SELECT lamina.attach_staging_table('live_sorted', 'prod_sorted');
        INSERT INTO live_sorted VALUES (0, 99999), (1, 99998);
        """,
        database=prod_db,
    )
    pg_dump(ctx.cfg, prod_db, dump_path, custom_format=True)
    createdb(ctx.cfg, dr_db)
    pg_restore(ctx.cfg, dr_db, dump_path)

    run_psql(ctx.cfg, "SELECT lamina.compact_table('prod_sorted');", database=dr_db)
    assert scalar_int(
        ctx.cfg,
        "SELECT (q->>'n')::bigint FROM lamina.query('SELECT count(*) AS n FROM prod_empty') q;",
        database=dr_db,
    ) == 0
    assert scalar_int(
        ctx.cfg,
        "SELECT (q->>'n')::bigint FROM lamina.query('SELECT count(*) AS n FROM prod_sorted') q;",
        database=dr_db,
    ) == 6002
    assert scalar_int(
        ctx.cfg,
        "SELECT (q->>'n')::bigint FROM lamina.query('SELECT count(*) AS n FROM prod_big') q;",
        database=dr_db,
    ) == SEGMENT_ROWS + 5


@test_case(
    id="T4_05_large_scale_300k_compaction_and_spill",
    tier=4,
    feature="F05",
    related_features=("F02", "F03", "F08", "F11"),
    description="300,000+ rows across 5 overlapping segments with NaN/NULL/char(N)/UTF-8 under memory_limit_mb=32 -> compact",
)
def t4_05_large_scale_300k_compaction_and_spill(ctx: TestContext) -> None:
    dest = ctx.lamina_name("scale_300k")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute("SET lamina.memory_limit_mb = 32; SET lamina.fair_spill_pool = on;")
        sess.execute(
            f"""
            BEGIN;
            SET LOCAL lamina.distinct_column = 'tag';
            SET LOCAL lamina.integer_frequency_column = 'k';
            CREATE TABLE base AS
            SELECT (i * 5)::integer AS k,
                   i::bigint AS id,
                   CASE WHEN i % 19 = 0 THEN NULL WHEN i % 23 = 0 THEN 'NaN'::double precision ELSE (i % 9)::double precision END AS kf,
                   CASE WHEN i % 7 = 0 THEN '東京'::char(6) ELSE 'abc'::char(6) END AS ch,
                   'tag_' || (i % 12) AS tag
            FROM generate_series(1, 100000) i;
            CREATE TABLE oracle AS TABLE base;
            SELECT lamina.convert_table_sorted('base', {sql_literal(dest)}, ARRAY['k', 'id']);
            COMMIT;
            """
        )
        for batch_idx in range(1, 5):
            sess.execute(
                f"""
                CREATE TABLE stg AS
                SELECT (i * 5 + {batch_idx})::integer AS k,
                       ({batch_idx * 100000} + i)::bigint AS id,
                       CASE WHEN i % 29 = 0 THEN 'Infinity'::double precision ELSE (i % 9)::double precision END AS kf,
                       'λ'::char(6) AS ch,
                       'tag_' || (i % 15) AS tag
                FROM generate_series(1, 50000) i;
                INSERT INTO oracle SELECT * FROM stg;
                SELECT lamina.append_table('stg', {sql_literal(dest)});
                """
            )
        total = scalar_int(sess, f"SELECT lamina.compact_table({sql_literal(dest)});", timeout=180.0)
        assert total == 300000
        segs = get_segments_snapshot(sess, dest)
        assert [s["ordinal"] for s in segs] == [0, 1, 2], f"Expected 3 segments [131072,131072,37856], got {segs}"

        assert_explain_no_sort(sess, f"SELECT k, id FROM {dest} ORDER BY k ASC NULLS LAST LIMIT 20", expect_merge=True)
        assert_lamina_matches_oracle(
            sess,
            f"SELECT count(*) AS n, count(kf) AS nkf, count(DISTINCT tag) AS nd, min(ch) AS mn_ch FROM {dest}",
            "SELECT count(*) AS n, count(kf) AS nkf, count(DISTINCT tag) AS nd, min(ch) AS mn_ch FROM oracle",
            int_cols=("n", "nkf", "nd"),
            bpchar_cols=("mn_ch",),
        )
        assert_lamina_matches_oracle(
            sess,
            f"SELECT id FROM {dest} ORDER BY kf DESC NULLS LAST, k ASC, id ASC LIMIT 50 OFFSET 131060",
            "SELECT id FROM oracle ORDER BY kf DESC NULLS LAST, k ASC, id ASC LIMIT 50 OFFSET 131060",
            ordered=True,
            int_cols=("id",),
        )


@test_case(
    id="T4_06_schema_evolution_guard_and_recovery",
    tier=4,
    feature="F04",
    related_features=("F03", "F05", "F07"),
    description="Interleave valid hybrid ingestion + malformed appends + savepoint rollbacks with zero corruption",
)
def t4_06_schema_evolution_guard_and_recovery(ctx: TestContext) -> None:
    dest = ctx.lamina_name("guard_rec")
    ctx.exec_sql(
        f"""
        LOAD 'pg_lamina';
        CREATE TABLE live_src (id bigint, grp text, val integer);
        INSERT INTO live_src VALUES (1, 'a', 10), (2, 'b', 20);
        CREATE TABLE oracle AS TABLE live_src;
        SELECT lamina.convert_table('live_src', {sql_literal(dest)});
        SELECT lamina.attach_staging_table('live_src', {sql_literal(dest)});

        CREATE TABLE bad_dropped (id bigint, dead text, grp text, val integer);
        ALTER TABLE bad_dropped DROP COLUMN dead;
        ALTER TABLE bad_dropped DROP COLUMN val;
        INSERT INTO bad_dropped VALUES (99, 'x');

        CREATE TABLE bad_widen (id bigint, grp text, val bigint);
        INSERT INTO bad_widen VALUES (98, 'y', 99);

        CREATE TABLE bad_num (id bigint, grp text, val numeric);
        INSERT INTO bad_num VALUES (97, 'z', 1.23);

        CREATE TABLE good_stg (id bigint, grp text, val integer);
        INSERT INTO good_stg VALUES (3, 'a', 30);
        """
    )
    for bad_sql in (
        f"SELECT lamina.append_table('bad_dropped', {sql_literal(dest)});",
        f"SELECT lamina.append_table('bad_widen', {sql_literal(dest)});",
        f"SELECT lamina.append_table('bad_num', {sql_literal(dest)});",
        f"SELECT lamina.append_table('good_stg', {sql_literal(dest)}, 'bad_mode');",
    ):
        assert_sql_fails_atomically(ctx, bad_sql, lamina_name=dest)

    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina'; BEGIN; SET LOCAL lamina.ingest_batch_rows = -1;")
        sess.execute("INSERT INTO live_src VALUES (4, 'c', 40);")
        sess.execute("SAVEPOINT sp_bad;")
        sess.execute("INSERT INTO live_src VALUES (999, 'bad', -999);")
        sess.execute("ROLLBACK TO SAVEPOINT sp_bad;")
        sess.execute("COMMIT;")
        sess.execute("INSERT INTO oracle VALUES (4, 'c', 40);")
        sess.execute(f"SELECT lamina.append_table('good_stg', {sql_literal(dest)});")
        sess.execute("INSERT INTO oracle VALUES (3, 'a', 30);")
        sess.execute(f"SELECT lamina.compact_table({sql_literal(dest)});")

    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, grp, val FROM {dest} ORDER BY id",
        "SELECT id, grp, val FROM oracle ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "val"),
    )


@test_case(
    id="T4_07_detach_reattach_lifecycle",
    tier=4,
    feature="F07",
    related_features=("F05", "F06"),
    description="Convert -> attach -> INSERT batch1 -> detach -> archival heap-only INSERTs -> attach new staging -> INSERT batch2 -> compact",
)
def t4_07_detach_reattach_lifecycle(ctx: TestContext) -> None:
    dest = ctx.lamina_name("detach_life")
    ctx.exec_sql(
        f"""
        CREATE TABLE stg1 (id bigint, phase text, v integer);
        INSERT INTO stg1 VALUES (1, 'init', 10);
        CREATE TABLE oracle AS TABLE stg1;

        SELECT lamina.convert_table('stg1', {sql_literal(dest)});
        SELECT lamina.attach_staging_table('stg1', {sql_literal(dest)});
        INSERT INTO stg1 VALUES (2, 'batch1', 20);
        INSERT INTO oracle VALUES (2, 'batch1', 20);

        SELECT lamina.detach_staging_table('stg1', {sql_literal(dest)});
        -- Archival heap-only writes on stg1 must NOT enter lamina
        INSERT INTO stg1 VALUES (900, 'archive_only', 9000);

        CREATE TABLE stg2 (id bigint, phase text, v integer);
        SELECT lamina.attach_staging_table('stg2', {sql_literal(dest)});
        INSERT INTO stg2 VALUES (3, 'batch2', 30), (4, 'batch2', 40);
        INSERT INTO oracle VALUES (3, 'batch2', 30), (4, 'batch2', 40);

        SELECT lamina.compact_table({sql_literal(dest)});
        """
    )
    assert scalar_int(ctx.cfg, "SELECT count(*) FROM stg1;", schema=ctx.schema_name) == 3
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, phase, v FROM {dest} ORDER BY id",
        "SELECT id, phase, v FROM oracle ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "v"),
    )
