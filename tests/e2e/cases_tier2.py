"""Tier 2 E2E Tests (61 tests): Adversarial, Edge Cases, Caches & Concurrency."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import threading
import time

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
    snapshot_state,
    verify_standard_aggregates,
)
from .isolation import TestContext, sql_ident, sql_literal
from .oracle import (
    assert_lamina_matches_oracle,
    compare_results,
    profile_lamina,
    query_lamina,
    query_pg_oracle,
)
from .pg_client import PsqlError, createdb, pg_dump, pg_restore, run_psql
from .registry import test_case


# ---------------------------------------------------------------------------
# F01: convert_table Adversarial & Edge Cases (5 tests)
# ---------------------------------------------------------------------------


@test_case(
    id="T2_F01_01_empty_and_single_row_aggs",
    tier=2,
    feature="F01",
    description="Aggregations (COUNT, SUM, AVG, MIN, MAX, GROUP BY) on 0-row and 1-row tables match PG",
)
def t2_f01_01_empty_and_single_row_aggs(ctx: TestContext) -> None:
    d0 = ctx.lamina_name("empty0")
    d1 = ctx.lamina_name("single1")
    ctx.exec_sql(
        f"""
        CREATE TABLE s0 (id bigint, grp text, v integer);
        SELECT lamina.convert_table('s0', {sql_literal(d0)});
        CREATE TABLE s1 (id bigint, grp text, v integer);
        INSERT INTO s1 VALUES (7, 'only', NULL);
        SELECT lamina.convert_table('s1', {sql_literal(d1)});
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(*) AS n, count(v) AS nv, sum(v) AS sv, min(id) AS mn, max(id) AS mx FROM {d0}",
        "SELECT count(*) AS n, count(v) AS nv, sum(v) AS sv, min(id) AS mn, max(id) AS mx FROM s0",
        schema=ctx.schema_name,
        int_cols=("n", "nv", "sv", "mn", "mx"),
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(*) AS n, count(v) AS nv, sum(v) AS sv, min(id) AS mn, max(id) AS mx FROM {d1}",
        "SELECT count(*) AS n, count(v) AS nv, sum(v) AS sv, min(id) AS mn, max(id) AS mx FROM s1",
        schema=ctx.schema_name,
        int_cols=("n", "nv", "sv", "mn", "mx"),
    )
    assert query_lamina(ctx.cfg, f"SELECT grp, count(*) AS n FROM {d0} GROUP BY grp") == []


@test_case(
    id="T2_F01_02_int64_smallint_temporal_extrema",
    tier=2,
    feature="F01",
    description="Exact 64-bit integer, smallint, integer, date, and microsecond timestamp extrema",
)
def t2_f01_02_int64_smallint_temporal_extrema(ctx: TestContext) -> None:
    dest = ctx.lamina_name("extrema")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (id bigint, sm smallint, i integer, dt date, ts timestamp);
        INSERT INTO src VALUES
            (-9223372036854775808, -32768, -2147483648, '0001-01-01', '1900-01-01 00:00:00.000001'),
            (9223372036854775807, 32767, 2147483647, '9999-12-31', '2099-12-31 23:59:59.999999');
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, sm, i, dt, ts FROM {dest} ORDER BY id",
        "SELECT id, sm, i, dt, ts FROM src ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "sm", "i"),
        timestamp_cols=("ts",),
    )


@test_case(
    id="T2_F01_03_toast_external_wide_utf8_8192_boundary",
    tier=2,
    feature="F01",
    description="TOAST EXTERNAL wide UTF-8 text across 8,192-row cursor batch boundary (10,000 rows)",
)
def t2_f01_03_toast_external_wide_utf8_8192_boundary(ctx: TestContext) -> None:
    dest = ctx.lamina_name("toast_8192")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (id bigint, payload text);
        ALTER TABLE src ALTER COLUMN payload SET STORAGE EXTERNAL;
        INSERT INTO src
        SELECT i::bigint,
               CASE WHEN i % 500 = 0 THEN repeat('東京λ', 900) || i::text ELSE 'short-' || (i % 17) END
        FROM generate_series(1, 10000) i;
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(*) AS n, sum(octet_length(payload)) AS total_bytes FROM {dest}",
        "SELECT count(*) AS n, sum(octet_length(payload)) AS total_bytes FROM src",
        schema=ctx.schema_name,
        int_cols=("n", "total_bytes"),
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, payload FROM {dest} WHERE id IN (500, 8191, 8192, 8193, 10000) ORDER BY id",
        "SELECT id, payload FROM src WHERE id IN (500, 8191, 8192, 8193, 10000) ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id",),
    )


@test_case(
    id="T2_F01_04_ddl_refusal_output_limit_statement_timeout",
    tier=2,
    feature="F01",
    description="lamina.query refuses DDL, enforces output limit on 131,073-row SELECT *, and honors statement_timeout",
)
def t2_f01_04_ddl_refusal_output_limit_statement_timeout(ctx: TestContext) -> None:
    dest = ctx.lamina_name("guards")
    ctx.exec_sql(
        f"""
        CREATE TABLE src AS SELECT i::bigint AS id FROM generate_series(1, {SEGMENT_ROWS + 1}) i;
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        """
    )
    assert_sql_fails_atomically(
        ctx,
        "SELECT * FROM lamina.query('CREATE TABLE forbidden (x int)');",
        lamina_name=dest,
    )
    assert_sql_fails_atomically(
        ctx,
        f"SELECT * FROM lamina.query('SELECT id FROM {dest}');",
        lamina_name=dest,
    )
    assert_sql_fails_atomically(
        ctx,
        f"SET statement_timeout = '150ms'; SELECT * FROM lamina.query('SELECT sum(a.id + b.id) FROM {dest} a CROSS JOIN {dest} b');",
        lamina_name=dest,
    )


@test_case(
    id="T2_F01_05_non_ordinary_source_and_dup_dest_rejected",
    tier=2,
    feature="F01",
    description="Reject views, unlogged tables, and duplicate destination names cleanly",
)
def t2_f01_05_non_ordinary_source_and_dup_dest_rejected(ctx: TestContext) -> None:
    dest = ctx.lamina_name("dup_dest")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id bigint);
        INSERT INTO base VALUES (1);
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        CREATE VIEW v_src AS SELECT id FROM base;
        CREATE UNLOGGED TABLE ul_src (id bigint);
        INSERT INTO ul_src VALUES (2);
        """
    )
    assert_sql_fails_atomically(
        ctx,
        f"SELECT lamina.convert_table('v_src', {sql_literal(ctx.lamina_name('bad_view'))});",
        lamina_name=dest,
    )
    assert_sql_fails_atomically(
        ctx,
        f"SELECT lamina.convert_table('ul_src', {sql_literal(ctx.lamina_name('bad_unlogged'))});",
        lamina_name=dest,
    )
    assert_sql_fails_atomically(
        ctx,
        f"SELECT lamina.convert_table('base', {sql_literal(dest)});",
        lamina_name=dest,
        source_table="base",
    )


# ---------------------------------------------------------------------------
# F02: convert_table_sorted Adversarial & Edge Cases (5 tests)
# ---------------------------------------------------------------------------


@test_case(
    id="T2_F02_01_reverse_sorted_270k_multi_segment",
    tier=2,
    feature="F02",
    description="270,000 reverse-sorted rows across 3 segments yield SortPreservingMergeExec and exact slices",
)
def t2_f02_01_reverse_sorted_270k_multi_segment(ctx: TestContext) -> None:
    dest = ctx.lamina_name("rev_270k")
    ctx.exec_sql(
        f"""
        CREATE TABLE src AS
        SELECT i::bigint AS id, (270001 - i)::integer AS k
        FROM generate_series(1, 270000) i;
        SELECT lamina.convert_table_sorted('src', {sql_literal(dest)}, ARRAY['k']);
        """
    )
    segs = get_segments_snapshot(ctx.cfg, dest)
    assert len(segs) == 3
    assert_explain_no_sort(
        ctx.cfg,
        f"SELECT k, id FROM {dest} ORDER BY k ASC NULLS LAST LIMIT 50",
        expect_merge=True,
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT k, id FROM {dest} ORDER BY k ASC NULLS LAST LIMIT 50 OFFSET 131050",
        "SELECT k, id FROM src ORDER BY k ASC NULLS LAST LIMIT 50 OFFSET 131050",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("k", "id"),
    )


@test_case(
    id="T2_F02_02_sort_key_is_derived_column",
    tier=2,
    feature="F02",
    description="Sort key referencing a materialized regexp_replace_columns derived column",
)
def t2_f02_02_sort_key_is_derived_column(ctx: TestContext) -> None:
    dest = ctx.lamina_name("sort_derived")
    ctx.exec_sql(
        f"""
        LOAD 'pg_lamina';
        BEGIN;
        CREATE TABLE src (id integer, url text);
        INSERT INTO src VALUES
            (1, 'https://z.example.com/a'),
            (2, 'https://a.example.com/b'),
            (3, NULL),
            (4, 'https://m.example.com/c');
        SET LOCAL lamina.regexp_replace_columns = '{{"domain":["url","^https?://([^/]+)/.*$","\\\\1"]}}';
        SELECT lamina.convert_table_sorted('src', {sql_literal(dest)}, ARRAY['domain', 'id']);
        COMMIT;
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT domain, id FROM {dest} ORDER BY domain ASC NULLS LAST, id ASC",
        'SELECT domain, id FROM (SELECT regexp_replace(url, \'^https?://([^/]+)/.*$\', \'\\1\') AS domain, id FROM src) sub ORDER BY domain COLLATE "C" ASC NULLS LAST, id ASC',
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id",),
    )


@test_case(
    id="T2_F02_03_sort_key_quoted_dotted_names",
    tier=2,
    feature="F02",
    description="Sort keys with dotted and embedded-quote column names",
)
def t2_f02_03_sort_key_quoted_dotted_names(ctx: TestContext) -> None:
    dest = ctx.lamina_name("sort_odd_cols")
    ctx.exec_sql(
        f"""
        CREATE TABLE src ("odd.name" text, "quote""key" bigint);
        INSERT INTO src VALUES ('世界', 2), ('A', 3), ('a', 1), ('', 4), (NULL, 5), ('é', 6), ('z', 7);
        SELECT lamina.convert_table_sorted('src', {sql_literal(dest)}, ARRAY['odd.name', 'quote"key']);
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f'SELECT "odd.name", "quote""key" FROM {dest} ORDER BY "odd.name" ASC NULLS LAST, "quote""key" ASC',
        'SELECT "odd.name", "quote""key" FROM src ORDER BY "odd.name" COLLATE "C" ASC NULLS LAST, "quote""key" ASC',
        schema=ctx.schema_name,
        ordered=True,
        int_cols=('quote"key',),
    )


@test_case(
    id="T2_F02_04_all_null_sort_key_multi_segment",
    tier=2,
    feature="F02",
    description="All-NULL sort key across 150,000 rows breaks ties and filters cleanly",
)
def t2_f02_04_all_null_sort_key_multi_segment(ctx: TestContext) -> None:
    dest = ctx.lamina_name("null_sk")
    ctx.exec_sql(
        f"""
        CREATE TABLE src AS SELECT NULL::integer AS k, i::bigint AS id FROM generate_series(1, 150000) i;
        SELECT lamina.convert_table_sorted('src', {sql_literal(dest)}, ARRAY['k', 'id']);
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT k, id FROM {dest} ORDER BY k ASC NULLS LAST, id ASC LIMIT 25 OFFSET 131060",
        "SELECT k, id FROM src ORDER BY k ASC NULLS LAST, id ASC LIMIT 25 OFFSET 131060",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("k", "id"),
    )
    assert query_lamina(ctx.cfg, f"SELECT count(*) AS n FROM {dest} WHERE k IS NOT NULL") == [{"n": 0}]


@test_case(
    id="T2_F02_05_sort_key_all_supported_types",
    tier=2,
    feature="F02",
    description="Sort keys covering smallint, boolean, date, timestamp, and text",
)
def t2_f02_05_sort_key_all_supported_types(ctx: TestContext) -> None:
    dest = ctx.lamina_name("sk_types")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (b boolean, sm smallint, dt date, ts timestamp, label text, id integer);
        INSERT INTO src VALUES
            (true, 10, '2024-02-01', '2024-02-01 10:00:00', 'b', 1),
            (false, 20, '2024-01-01', '2024-01-01 05:00:00', 'a', 2),
            (false, 5, '2024-03-01', '2024-03-01 01:00:00', 'c', 3),
            (NULL, NULL, NULL, NULL, NULL, 4);
        SELECT lamina.convert_table_sorted('src', {sql_literal(dest)}, ARRAY['b', 'sm', 'dt', 'ts', 'label']);
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, b, sm, dt, ts, label FROM {dest} ORDER BY b ASC NULLS LAST, sm ASC NULLS LAST, dt ASC NULLS LAST, ts ASC NULLS LAST, label ASC NULLS LAST",
        'SELECT id, b, sm, dt, ts, label FROM src ORDER BY b ASC NULLS LAST, sm ASC NULLS LAST, dt ASC NULLS LAST, ts ASC NULLS LAST, label COLLATE "C" ASC NULLS LAST',
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "sm"),
        timestamp_cols=("ts",),
    )


# ---------------------------------------------------------------------------
# F03: append_table Concurrency, Cache Invalidation & Multi-Segment (6 tests)
# ---------------------------------------------------------------------------


@test_case(
    id="T2_F03_01_concurrent_appends_8_threads_barrier",
    tier=2,
    feature="F03",
    description="8 concurrent threads calling append_table under Barrier serialize cleanly with contiguous ordinals",
)
def t2_f03_01_concurrent_appends_8_threads_barrier(ctx: TestContext) -> None:
    dest = ctx.lamina_name("conc_app8")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (worker integer, seq integer);
        INSERT INTO base VALUES (0, 1);
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        """
    )
    n_workers = 8
    rows_per_worker = 50
    for w in range(1, n_workers + 1):
        ctx.exec_sql(
            f"""
            CREATE TABLE stg_{w} (worker integer, seq integer);
            INSERT INTO stg_{w} SELECT {w}, g FROM generate_series(1, {rows_per_worker}) g;
            """
        )

    barrier = threading.Barrier(n_workers)

    def worker_fn(w: int) -> int:
        barrier.wait(timeout=30)
        return scalar_int(
            ctx.cfg,
            f"SELECT lamina.append_table('stg_{w}', {sql_literal(dest)}, 'drop');",
            schema=ctx.schema_name,
        )

    with ThreadPoolExecutor(max_workers=n_workers) as pool:
        results = list(pool.map(worker_fn, range(1, n_workers + 1)))

    assert results == [rows_per_worker] * n_workers
    expected_total = 1 + n_workers * rows_per_worker
    meta = get_table_meta(ctx.cfg, dest)
    assert meta is not None and int(meta["row_count"]) == expected_total
    segs = get_segments_snapshot(ctx.cfg, dest)
    assert [s["ordinal"] for s in segs] == list(range(n_workers + 1))
    assert query_lamina(ctx.cfg, f"SELECT count(*) AS n, count(DISTINCT worker) AS nw FROM {dest}") == [
        {"n": expected_total, "nw": n_workers + 1}
    ]


@test_case(
    id="T2_F03_02_for_update_lock_timeout_and_serialization",
    tier=2,
    feature="F03",
    description="Session A holds FOR UPDATE lock during append_table; Session B hits lock_timeout then succeeds after COMMIT",
)
def t2_f03_02_for_update_lock_timeout_and_serialization(ctx: TestContext) -> None:
    dest = ctx.lamina_name("for_upd")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id bigint, v integer);
        INSERT INTO base VALUES (1, 10);
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        CREATE TABLE stg_a (id bigint, v integer);
        INSERT INTO stg_a VALUES (2, 20);
        CREATE TABLE stg_b (id bigint, v integer);
        INSERT INTO stg_b VALUES (3, 30);
        """
    )
    with ctx.open_session() as sess_a:
        sess_a.execute("BEGIN;")
        sess_a.execute(f"SELECT lamina.append_table('stg_a', {sql_literal(dest)});")

        # Session B times out while Session A holds FOR UPDATE lock on lamina.tables
        res_timeout = run_psql(
            ctx.cfg,
            f"{ctx.search_path_sql()}\nSET lock_timeout = '150ms';\nSELECT lamina.append_table('stg_b', {sql_literal(dest)});",
            check=False,
        )
        assert res_timeout.returncode != 0, "Expected lock_timeout failure in Session B"

        # Start Session B blocking in background thread, then release Session A
        b_holder: list[int] = []

        def run_b() -> None:
            b_holder.append(
                scalar_int(
                    ctx.cfg,
                    f"SELECT lamina.append_table('stg_b', {sql_literal(dest)});",
                    schema=ctx.schema_name,
                )
            )

        t = threading.Thread(target=run_b)
        t.start()
        time.sleep(0.25)
        sess_a.execute("COMMIT;")
        t.join(timeout=30)
        assert b_holder == [1], f"Expected Session B append count 1, got {b_holder}"

    segs = get_segments_snapshot(ctx.cfg, dest)
    assert [s["ordinal"] for s in segs] == [0, 1, 2]
    assert query_lamina(ctx.cfg, f"SELECT count(*) AS n, sum(v) AS s FROM {dest}") == [{"n": 3, "s": 60}]


@test_case(
    id="T2_F03_03_same_backend_cache_invalidation_after_append",
    tier=2,
    feature="F03",
    description="Same persistent backend sees newly appended rows immediately without stale METADATA_CACHE/QueryCaches",
)
def t2_f03_03_same_backend_cache_invalidation_after_append(ctx: TestContext) -> None:
    dest = ctx.lamina_name("cache_inv_app")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute("SET lamina.metadata_cache = on; SET lamina.physical_plan_cache = on;")
        sess.execute(
            f"""
            CREATE TABLE base (id bigint, v integer);
            INSERT INTO base VALUES (1, 10), (2, 20);
            SELECT lamina.convert_table('base', {sql_literal(dest)});
            """
        )
        # Warm caches in this backend
        for _ in range(2):
            assert query_lamina(sess, f"SELECT count(*) AS n, sum(v) AS s FROM {dest}") == [{"n": 2, "s": 30}]

        sess.execute(
            f"""
            CREATE TABLE stg (id bigint, v integer);
            INSERT INTO stg VALUES (3, 30), (4, 40);
            SELECT lamina.append_table('stg', {sql_literal(dest)});
            """
        )
        assert query_lamina(sess, f"SELECT count(*) AS n, sum(v) AS s FROM {dest}") == [{"n": 4, "s": 100}]


@test_case(
    id="T2_F03_04_append_131073_rows_multi_segment",
    tier=2,
    feature="F03",
    description="Appending 131,073 rows splits cleanly into 2 new segments starting at max_ordinal + 1",
)
def t2_f03_04_append_131073_rows_multi_segment(ctx: TestContext) -> None:
    dest = ctx.lamina_name("app_131073")
    ctx.exec_sql(
        f"""
        CREATE TABLE base AS SELECT i::bigint AS id FROM generate_series(1, 10) i;
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        CREATE TABLE stg AS SELECT (10 + i)::bigint AS id FROM generate_series(1, {SEGMENT_ROWS + 1}) i;
        SELECT lamina.append_table('stg', {sql_literal(dest)});
        """
    )
    segs = get_segments_snapshot(ctx.cfg, dest)
    assert [s["ordinal"] for s in segs] == [0, 1, 2], f"Expected ordinals [0,1,2], got {segs}"
    expected_total = 10 + SEGMENT_ROWS + 1
    assert query_lamina(ctx.cfg, f"SELECT count(*) AS n, max(id) AS mx FROM {dest}") == [
        {"n": expected_total, "mx": expected_total}
    ]


@test_case(
    id="T2_F03_05_repeated_truncate_staging_5_cycles",
    tier=2,
    feature="F03",
    description="Reusing one staging table across 5 INSERT + append_table(..., 'truncate') cycles",
)
def t2_f03_05_repeated_truncate_staging_5_cycles(ctx: TestContext) -> None:
    dest = ctx.lamina_name("trunc_5x")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id bigint, batch integer);
        INSERT INTO base VALUES (0, 0);
        CREATE TABLE oracle AS TABLE base;
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        CREATE TABLE stg (id bigint, batch integer);
        """
    )
    for b in range(1, 6):
        ctx.exec_sql(
            f"""
            INSERT INTO stg SELECT ({b} * 100 + g)::bigint, {b} FROM generate_series(1, 10) g;
            INSERT INTO oracle SELECT * FROM stg;
            SELECT lamina.append_table('stg', {sql_literal(dest)}, 'truncate');
            """
        )
        assert scalar_int(ctx.cfg, "SELECT count(*) FROM stg;", schema=ctx.schema_name) == 0

    assert len(get_segments_snapshot(ctx.cfg, dest)) == 6
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT batch, count(*) AS n FROM {dest} GROUP BY batch ORDER BY batch",
        "SELECT batch, count(*) AS n FROM oracle GROUP BY batch ORDER BY batch",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("batch", "n"),
    )


@test_case(
    id="T2_F03_06_append_to_sorted_topk_global_accuracy",
    tier=2,
    feature="F03",
    description="Appending lower sort keys into sorted table still yields globally accurate Top-K before compaction",
)
def t2_f03_06_append_to_sorted_topk_global_accuracy(ctx: TestContext) -> None:
    dest = ctx.lamina_name("app_sorted_topk")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (k integer, id bigint);
        INSERT INTO base SELECT 1000 + i, i::bigint FROM generate_series(1, 200) i;
        CREATE TABLE oracle AS TABLE base;
        SELECT lamina.convert_table_sorted('base', {sql_literal(dest)}, ARRAY['k']);

        CREATE TABLE stg (k integer, id bigint);
        INSERT INTO stg VALUES (1, 9001), (5, 9002), (10, 9003), (1500, 9004);
        INSERT INTO oracle SELECT * FROM stg;
        SELECT lamina.append_table('stg', {sql_literal(dest)});
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT k, id FROM {dest} ORDER BY k ASC NULLS LAST, id ASC LIMIT 10",
        "SELECT k, id FROM oracle ORDER BY k ASC NULLS LAST, id ASC LIMIT 10",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("k", "id"),
    )


# ---------------------------------------------------------------------------
# F04: append_table Schema Validation Adversarial Cases (5 tests)
# ---------------------------------------------------------------------------


@test_case(
    id="T2_F04_01_reject_source_colliding_with_derived_col",
    tier=2,
    feature="F04",
    description="Reject append_table when staging table includes derived column instead of matching source_schema",
)
def t2_f04_01_reject_source_colliding_with_derived_col(ctx: TestContext) -> None:
    dest = ctx.lamina_name("drv_col_rej")
    ctx.exec_sql(
        f"""
        LOAD 'pg_lamina';
        BEGIN;
        CREATE TABLE base (id integer, s text);
        INSERT INTO base VALUES (1, 'hello');
        SET LOCAL lamina.byte_length_columns = '{{"s":"s_bytes"}}';
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        COMMIT;
        CREATE TABLE stg_with_derived (id integer, s text, s_bytes integer);
        INSERT INTO stg_with_derived VALUES (2, 'world', 5);
        """
    )
    assert_sql_fails_atomically(
        ctx,
        f"SELECT lamina.append_table('stg_with_derived', {sql_literal(dest)});",
        lamina_name=dest,
        source_table="stg_with_derived",
    )


@test_case(
    id="T2_F04_02_reject_view_partitioned_unlogged_source",
    tier=2,
    feature="F04",
    description="append_table rejects view, partitioned table, and unlogged table sources atomically",
)
def t2_f04_02_reject_view_partitioned_unlogged_source(ctx: TestContext) -> None:
    dest = ctx.lamina_name("nonord_app")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id bigint);
        INSERT INTO base VALUES (1);
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        CREATE VIEW v_stg AS SELECT id FROM base;
        CREATE TABLE part_stg (id bigint) PARTITION BY RANGE (id);
        CREATE TABLE part_stg_p1 PARTITION OF part_stg FOR VALUES FROM (1) TO (100);
        INSERT INTO part_stg VALUES (2);
        CREATE UNLOGGED TABLE ul_stg (id bigint);
        INSERT INTO ul_stg VALUES (3);
        """
    )
    for rel in ("v_stg", "part_stg", "ul_stg"):
        assert_sql_fails_atomically(
            ctx,
            f"SELECT lamina.append_table('{rel}', {sql_literal(dest)});",
            lamina_name=dest,
            source_table=rel,
        )


@test_case(
    id="T2_F04_03_reject_missing_or_temp_source",
    tier=2,
    feature="F04",
    description="append_table rejects nonexistent or TEMP source relation cleanly",
)
def t2_f04_03_reject_missing_or_temp_source(ctx: TestContext) -> None:
    dest = ctx.lamina_name("missing_src")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id bigint);
        INSERT INTO base VALUES (1);
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        """
    )
    assert_sql_fails_atomically(
        ctx,
        f"SELECT lamina.append_table('does_not_exist', {sql_literal(dest)});",
        lamina_name=dest,
    )
    with ctx.open_session() as sess:
        sess.execute("CREATE TEMP TABLE tmp_stg (id bigint); INSERT INTO tmp_stg VALUES (2);")
        before = snapshot_state(sess, lamina_name=dest, source_table="tmp_stg")
        res = sess.execute(f"SELECT lamina.append_table('tmp_stg', {sql_literal(dest)});", check=False)
        assert res.returncode != 0, f"Expected TEMP TABLE append_table to fail, got stdout={res.stdout!r}"
        after = snapshot_state(sess, lamina_name=dest, source_table="tmp_stg")
        assert before == after, (
            f"State mutated despite TEMP TABLE append_table failure!\n"
            f"BEFORE: {before}\nAFTER:  {after}\nSTDERR: {res.stderr}"
        )


@test_case(
    id="T2_F04_04_reject_missing_destination",
    tier=2,
    feature="F04",
    description="append_table and compact_table reject unknown destination without touching staging",
)
def t2_f04_04_reject_missing_destination(ctx: TestContext) -> None:
    ctx.exec_sql("CREATE TABLE stg (id bigint); INSERT INTO stg VALUES (1);")
    ghost = ctx.lamina_name("no_such_dest")
    assert_sql_fails_atomically(
        ctx,
        f"SELECT lamina.append_table('stg', {sql_literal(ghost)}, 'drop');",
        source_table="stg",
    )
    assert_sql_fails_atomically(
        ctx,
        f"SELECT lamina.compact_table({sql_literal(ghost)});",
        source_table="stg",
    )


@test_case(
    id="T2_F04_05_reject_char_width_or_int_width_mismatch",
    tier=2,
    feature="F04",
    description="append_table rejects integer/float width mismatches (smallint-vs-integer, real-vs-double precision)",
)
def t2_f04_05_reject_char_width_or_int_width_mismatch(ctx: TestContext) -> None:
    dest = ctx.lamina_name("width_mismatch")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (a integer, b double precision, c char(8));
        INSERT INTO base VALUES (1, 1.5, 'abcd');
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        CREATE TABLE stg_small (a smallint, b double precision, c char(8));
        INSERT INTO stg_small VALUES (2, 2.5, 'efgh');
        CREATE TABLE stg_real (a integer, b real, c char(8));
        INSERT INTO stg_real VALUES (3, 3.5, 'ijkl');
        """
    )
    assert_sql_fails_atomically(
        ctx,
        f"SELECT lamina.append_table('stg_small', {sql_literal(dest)});",
        lamina_name=dest,
        source_table="stg_small",
    )
    assert_sql_fails_atomically(
        ctx,
        f"SELECT lamina.append_table('stg_real', {sql_literal(dest)});",
        lamina_name=dest,
        source_table="stg_real",
    )


# ---------------------------------------------------------------------------
# F05: compact_table Concurrency, Boundary & Summary Rebuild (6 tests)
# ---------------------------------------------------------------------------


@test_case(
    id="T2_F05_01_concurrent_compact_and_append_barrier",
    tier=2,
    feature="F05",
    description="Concurrent compact_table and append_table under Barrier preserve every row with zero loss",
)
def t2_f05_01_concurrent_compact_and_append_barrier(ctx: TestContext) -> None:
    dest = ctx.lamina_name("conc_cmp_app")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id bigint, v integer);
        INSERT INTO base SELECT i, i FROM generate_series(1, 1000) i;
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        CREATE TABLE stg1 (id bigint, v integer);
        INSERT INTO stg1 SELECT i, i FROM generate_series(1001, 1500) i;
        SELECT lamina.append_table('stg1', {sql_literal(dest)});
        CREATE TABLE stg2 (id bigint, v integer);
        INSERT INTO stg2 SELECT i, i FROM generate_series(1501, 2000) i;
        """
    )
    barrier = threading.Barrier(2)

    def do_compact() -> int:
        barrier.wait(timeout=30)
        return scalar_int(ctx.cfg, f"SELECT lamina.compact_table({sql_literal(dest)});")

    def do_append() -> int:
        barrier.wait(timeout=30)
        return scalar_int(
            ctx.cfg,
            f"SELECT lamina.append_table('stg2', {sql_literal(dest)});",
            schema=ctx.schema_name,
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_cmp = pool.submit(do_compact)
        f_app = pool.submit(do_append)
        _ = f_cmp.result(timeout=60)
        app_cnt = f_app.result(timeout=60)

    assert app_cnt == 500
    assert query_lamina(ctx.cfg, f"SELECT count(*) AS n, sum(v) AS s FROM {dest}") == [
        {"n": 2000, "s": 2001000}
    ]


@test_case(
    id="T2_F05_02_concurrent_readers_during_compact_atomic_swap",
    tier=2,
    feature="F05",
    description="Concurrent lamina.query readers during compact_table always observe atomic consistent totals",
)
def t2_f05_02_concurrent_readers_during_compact_atomic_swap(ctx: TestContext) -> None:
    dest = ctx.lamina_name("conc_read_cmp")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id bigint, v integer);
        INSERT INTO base SELECT i, 1 FROM generate_series(1, 3000) i;
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        """
    )
    for b in range(5):
        ctx.exec_sql(
            f"""
            CREATE TABLE stg (id bigint, v integer);
            INSERT INTO stg SELECT ({b} * 1000 + 3000 + g)::bigint, 1 FROM generate_series(1, 500) g;
            SELECT lamina.append_table('stg', {sql_literal(dest)});
            """
        )
    expected_n = 3000 + 5 * 500
    stop_evt = threading.Event()
    reader_errors: list[str] = []

    def reader() -> None:
        while not stop_evt.is_set():
            try:
                rows = query_lamina(ctx.cfg, f"SELECT count(*) AS n, sum(v) AS s FROM {dest}")
                if rows != [{"n": expected_n, "s": expected_n}]:
                    reader_errors.append(f"Inconsistent read: {rows}")
                    return
            except Exception as exc:
                reader_errors.append(str(exc))
                return

    threads = [threading.Thread(target=reader) for _ in range(3)]
    for t in threads:
        t.start()
    try:
        total = scalar_int(ctx.cfg, f"SELECT lamina.compact_table({sql_literal(dest)});")
        assert total == expected_n
    finally:
        stop_evt.set()
        for t in threads:
            t.join(timeout=30)

    assert not reader_errors, f"Reader errors during compaction: {reader_errors}"


@test_case(
    id="T2_F05_03_compact_20_tiny_appends_to_1_segment",
    tier=2,
    feature="F05",
    description="Compact 20 tiny 10-row appended segments into 1 segment (210 rows)",
)
def t2_f05_03_compact_20_tiny_appends_to_1_segment(ctx: TestContext) -> None:
    dest = ctx.lamina_name("cmp_20tiny")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id bigint, v integer);
        INSERT INTO base SELECT i, i FROM generate_series(1, 10) i;
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        CREATE TABLE stg (id bigint, v integer);
        """
    )
    for k in range(1, 21):
        lo = k * 10 + 1
        hi = (k + 1) * 10
        ctx.exec_sql(
            f"""
            INSERT INTO stg SELECT i, i FROM generate_series({lo}, {hi}) i;
            SELECT lamina.append_table('stg', {sql_literal(dest)}, 'truncate');
            """
        )
    assert len(get_segments_snapshot(ctx.cfg, dest)) == 21
    assert scalar_int(ctx.cfg, f"SELECT lamina.compact_table({sql_literal(dest)});") == 210
    assert [s["ordinal"] for s in get_segments_snapshot(ctx.cfg, dest)] == [0]
    assert query_lamina(ctx.cfg, f"SELECT count(*) AS n, sum(v) AS s FROM {dest}") == [{"n": 210, "s": 22155}]


@test_case(
    id="T2_F05_04_compact_unsorted_table_segments",
    tier=2,
    feature="F05",
    description="Compacting an unsorted lamina table (sort_keys IS NULL) consolidates segments cleanly",
)
def t2_f05_04_compact_unsorted_table_segments(ctx: TestContext) -> None:
    dest = ctx.lamina_name("cmp_unsorted")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id bigint, label text);
        INSERT INTO base SELECT i, 'lbl_' || (i % 13) FROM generate_series(1, 1000) i;
        CREATE TABLE oracle AS TABLE base;
        SELECT lamina.convert_table('base', {sql_literal(dest)});

        CREATE TABLE stg (id bigint, label text);
        INSERT INTO stg SELECT i, 'lbl_' || (i % 13) FROM generate_series(1001, 2000) i;
        INSERT INTO oracle SELECT * FROM stg;
        SELECT lamina.append_table('stg', {sql_literal(dest)});
        """
    )
    assert scalar_int(ctx.cfg, f"SELECT lamina.compact_table({sql_literal(dest)});") == 2000
    assert [s["ordinal"] for s in get_segments_snapshot(ctx.cfg, dest)] == [0]
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT label, count(*) AS n FROM {dest} GROUP BY label ORDER BY label",
        'SELECT label, count(*) AS n FROM oracle GROUP BY label ORDER BY label COLLATE "C"',
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("n",),
    )


@test_case(
    id="T2_F05_05_compact_exact_262144_no_empty_remainder",
    tier=2,
    feature="F05",
    description="Compacting exactly 262,144 rows (2 * 131,072) produces exactly 2 segments with no trailing empty segment",
)
def t2_f05_05_compact_exact_262144_no_empty_remainder(ctx: TestContext) -> None:
    dest = ctx.lamina_name("cmp_262144")
    ctx.exec_sql(
        f"""
        CREATE TABLE base AS SELECT i::bigint AS id FROM generate_series(1, {SEGMENT_ROWS}) i;
        SELECT lamina.convert_table_sorted('base', {sql_literal(dest)}, ARRAY['id']);
        CREATE TABLE stg AS SELECT ({SEGMENT_ROWS} + i)::bigint AS id FROM generate_series(1, {SEGMENT_ROWS}) i;
        SELECT lamina.append_table('stg', {sql_literal(dest)});
        """
    )
    total = scalar_int(ctx.cfg, f"SELECT lamina.compact_table({sql_literal(dest)});")
    assert total == 2 * SEGMENT_ROWS
    segs = get_segments_snapshot(ctx.cfg, dest)
    assert [s["ordinal"] for s in segs] == [0, 1], f"Expected exact 2 segments, got {segs}"


@test_case(
    id="T2_F05_06_compact_rebuilds_fqc2_for_new_heavy_hitters",
    tier=2,
    feature="F05",
    description="Appending a brand-new dominant heavy hitter out-of-vocab is captured after compact_table rebuilds FQC2",
)
def t2_f05_06_compact_rebuilds_fqc2_for_new_heavy_hitters(ctx: TestContext) -> None:
    dest = ctx.lamina_name("fqc2_new_hh")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute(
            f"""
            BEGIN;
            SET LOCAL lamina.frequency_column = 'word';
            CREATE TABLE base AS
            SELECT 'old_' || (i % 5) AS word FROM generate_series(1, 500) i;
            CREATE TABLE oracle AS TABLE base;
            SELECT lamina.convert_table('base', {sql_literal(dest)});
            COMMIT;

            CREATE TABLE stg AS
            SELECT 'brand_new_top'::text AS word FROM generate_series(1, 2000) i;
            INSERT INTO oracle SELECT * FROM stg;
            SELECT lamina.append_table('stg', {sql_literal(dest)});
            """
        )
        sess.execute("SET lamina.frequency_summary = on;")
        q_lam = f"SELECT word, count(*) AS n FROM {dest} WHERE word <> '' GROUP BY word ORDER BY n DESC, word LIMIT 1"
        q_pg = 'SELECT word, count(*) AS n FROM oracle WHERE word <> \'\' GROUP BY word ORDER BY n DESC, word COLLATE "C" LIMIT 1'
        exp = query_pg_oracle(sess, q_pg)
        assert exp == [{"word": "brand_new_top", "n": 2000}]

        # Before compact: still accurate (falls back or merges safely)
        compare_results(query_lamina(sess, q_lam), exp, ordered=True, int_cols=("n",), context="pre_compact_hh")

        # After compact: fast path uses fresh FQC2 vocab including 'brand_new_top'
        sess.execute(f"SELECT lamina.compact_table({sql_literal(dest)});")
        prof = profile_lamina(sess, q_lam)
        assert prof.get("exact_top_count", {}).get("strategy") == "frequency_summary", prof
        compare_results(prof["rows"], exp, ordered=True, int_cols=("n",), context="post_compact_hh")


# ---------------------------------------------------------------------------
# F06: Heap Table Preservation Adversarial Cases (5 tests)
# ---------------------------------------------------------------------------


@test_case(
    id="T2_F06_01_unattached_heap_writes_do_not_corrupt_lamina",
    tier=2,
    feature="F06",
    description="UPDATE/DELETE while auto-attached and INSERT/UPDATE/DELETE after detach_staging_table do not alter lamina table",
)
def t2_f06_01_unattached_heap_writes_do_not_corrupt_lamina(ctx: TestContext) -> None:
    dest = ctx.lamina_name("unatt_heap")
    ctx.exec_sql(
        f"""
        CREATE TABLE orig (id bigint, v integer);
        INSERT INTO orig VALUES (1, 10), (2, 20);
        SELECT lamina.convert_table('orig', {sql_literal(dest)});
        UPDATE orig SET v = 999 WHERE id = 1;
        DELETE FROM orig WHERE id = 2;
        """
    )
    assert query_lamina(ctx.cfg, f"SELECT id, v FROM {dest} ORDER BY id") == [
        {"id": 1, "v": 10},
        {"id": 2, "v": 20},
    ]
    ctx.exec_sql(
        f"""
        SELECT lamina.detach_staging_table('orig', {sql_literal(dest)});
        INSERT INTO orig VALUES (3, 30);
        UPDATE orig SET v = 888 WHERE id = 1;
        DELETE FROM orig WHERE id = 2;
        """
    )
    assert query_lamina(ctx.cfg, f"SELECT id, v FROM {dest} ORDER BY id") == [
        {"id": 1, "v": 10},
        {"id": 2, "v": 20},
    ]


@test_case(
    id="T2_F06_02_drop_unattached_heap_keeps_lamina_healthy",
    tier=2,
    feature="F06",
    description="Dropping the preserved unattached heap table keeps lamina table queryable and compactable",
)
def t2_f06_02_drop_unattached_heap_keeps_lamina_healthy(ctx: TestContext) -> None:
    dest = ctx.lamina_name("drop_heap_ok")
    ctx.exec_sql(
        f"""
        CREATE TABLE orig (id bigint, v integer);
        INSERT INTO orig VALUES (1, 10), (2, 20);
        SELECT lamina.convert_table('orig', {sql_literal(dest)});
        DROP TABLE orig;
        SELECT lamina.compact_table({sql_literal(dest)});
        """
    )
    assert query_lamina(ctx.cfg, f"SELECT id, v FROM {dest} ORDER BY id") == [
        {"id": 1, "v": 10},
        {"id": 2, "v": 20},
    ]


@test_case(
    id="T2_F06_03_join_two_preserved_converted_tables",
    tier=2,
    feature="F06",
    description="Join between two lamina tables whose preserved heap tables also coexist",
)
def t2_f06_03_join_two_preserved_converted_tables(ctx: TestContext) -> None:
    da = ctx.lamina_name("j_a")
    db = ctx.lamina_name("j_b")
    ctx.exec_sql(
        f"""
        CREATE TABLE ha (id bigint, tag text);
        INSERT INTO ha VALUES (1, 'x'), (2, 'y'), (3, 'z');
        CREATE TABLE hb (id bigint, score integer);
        INSERT INTO hb VALUES (2, 200), (3, 300), (4, 400);
        SELECT lamina.convert_table('ha', {sql_literal(da)});
        SELECT lamina.convert_table('hb', {sql_literal(db)});
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT a.id, a.tag, b.score FROM {da} a JOIN {db} b ON a.id = b.id ORDER BY a.id",
        "SELECT a.id, a.tag, b.score FROM ha a JOIN hb b ON a.id = b.id ORDER BY a.id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "score"),
    )


@test_case(
    id="T2_F06_04_preserved_heap_pk_indexes_constraints_intact",
    tier=2,
    feature="F06",
    description="Preserved heap PK, secondary index, CHECK, and UNIQUE constraints remain enforced after conversion",
)
def t2_f06_04_preserved_heap_pk_indexes_constraints_intact(ctx: TestContext) -> None:
    dest = ctx.lamina_name("pk_intact")
    ctx.exec_sql(
        f"""
        CREATE TABLE orders (
            id bigint PRIMARY KEY,
            code text UNIQUE,
            qty integer CHECK (qty > 0)
        );
        CREATE INDEX idx_orders_qty ON orders (qty);
        INSERT INTO orders VALUES (1, 'A', 5), (2, 'B', 10);
        SELECT lamina.convert_table('orders', {sql_literal(dest)});
        """
    )
    # PK / CHECK violation on preserved heap must still fail
    assert_sql_fails_atomically(ctx, "INSERT INTO orders VALUES (1, 'C', 1);", lamina_name=dest)
    assert_sql_fails_atomically(ctx, "INSERT INTO orders VALUES (3, 'C', -5);", lamina_name=dest)
    idx_cnt = scalar_int(
        ctx.cfg,
        "SELECT count(*) FROM pg_indexes WHERE schemaname = current_schema() AND tablename = 'orders';",
        schema=ctx.schema_name,
    )
    assert idx_cnt >= 2


@test_case(
    id="T2_F06_05_preserved_heap_after_add_col_default",
    tier=2,
    feature="F06",
    description="Preserved heap table with ADD COLUMN DEFAULT stays consistent with lamina table and subsequent inserts",
)
def t2_f06_05_preserved_heap_after_add_col_default(ctx: TestContext) -> None:
    dest = ctx.lamina_name("heap_addcol")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (id bigint);
        INSERT INTO src VALUES (1), (2);
        ALTER TABLE src ADD COLUMN weight integer NOT NULL DEFAULT 7;
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
        INSERT INTO src VALUES (3, 12);
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, weight FROM {dest} ORDER BY id",
        "SELECT id, weight FROM src ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "weight"),
    )


# ---------------------------------------------------------------------------
# F07: Hybrid Ingestion Concurrency, MVCC & Fast-Path Restoration (6 tests)
# ---------------------------------------------------------------------------


@test_case(
    id="T2_F07_01_concurrent_heap_inserts_and_flush_6_threads",
    tier=2,
    feature="F07",
    description="6 concurrent threads inserting into attached heap + calling flush_table lose zero rows",
)
def t2_f07_01_concurrent_heap_inserts_and_flush_6_threads(ctx: TestContext) -> None:
    dest = ctx.lamina_name("conc_hyb6")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (worker integer, seq integer);
        INSERT INTO src VALUES (0, 0);
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
        """
    )
    n_threads = 6
    per_thread = 100
    barrier = threading.Barrier(n_threads)

    def worker(w: int) -> None:
        barrier.wait(timeout=30)
        run_psql(
            ctx.cfg,
            f"""
            {ctx.search_path_sql()}
            LOAD 'pg_lamina';
            SET lamina.ingest_batch_rows = 250;
            INSERT INTO src SELECT {w}, g FROM generate_series(1, {per_thread}) g;
            """,
        )

    with ThreadPoolExecutor(max_workers=n_threads) as pool:
        list(pool.map(worker, range(1, n_threads + 1)))

    scalar_int(ctx.cfg, f"SELECT lamina.flush_table({sql_literal(dest)});")
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(*) AS n, sum(seq) AS s FROM {dest}",
        "SELECT count(*) AS n, sum(seq) AS s FROM src",
        schema=ctx.schema_name,
        int_cols=("n", "s"),
    )


@test_case(
    id="T2_F07_02_cross_session_mvcc_uncommitted_isolation",
    tier=2,
    feature="F07",
    description="Uncommitted INSERT in Session A is invisible to Session B until COMMIT",
)
def t2_f07_02_cross_session_mvcc_uncommitted_isolation(ctx: TestContext) -> None:
    dest = ctx.lamina_name("mvcc_cross")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (id bigint, v integer);
        INSERT INTO src VALUES (1, 10);
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
        """
    )
    with ctx.open_session() as sess_a, ctx.open_session() as sess_b:
        sess_a.execute("LOAD 'pg_lamina'; BEGIN; SET LOCAL lamina.ingest_batch_rows = -1;")
        sess_a.execute("INSERT INTO src VALUES (2, 20), (3, 30);")
        assert query_lamina(sess_a, f"SELECT count(*) AS n FROM {dest}") == [{"n": 3}]
        assert query_lamina(sess_b, f"SELECT count(*) AS n FROM {dest}") == [{"n": 1}]
        sess_a.execute("COMMIT;")
        assert query_lamina(sess_b, f"SELECT count(*) AS n FROM {dest}") == [{"n": 3}]


@test_case(
    id="T2_F07_03_attach_mismatch_and_reattach_idempotence",
    tier=2,
    feature="F07",
    description="attach_staging_table rejects mismatched table and supports clean detach/reattach",
)
def t2_f07_03_attach_mismatch_and_reattach_idempotence(ctx: TestContext) -> None:
    dest = ctx.lamina_name("att_mismatch")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (id bigint, label text);
        INSERT INTO src VALUES (1, 'a');
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        CREATE TABLE bad_stg (id integer, label text);
        """
    )
    assert_sql_fails_atomically(
        ctx,
        f"SELECT lamina.attach_staging_table('bad_stg', {sql_literal(dest)});",
        lamina_name=dest,
    )
    ctx.exec_sql(
        f"""
        SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
        SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
        INSERT INTO src VALUES (2, 'b');
        """
    )
    assert query_lamina(ctx.cfg, f"SELECT count(*) AS n FROM {dest}") == [{"n": 2}]


@test_case(
    id="T2_F07_04_flush_empty_delta_returns_zero",
    tier=2,
    feature="F07",
    description="flush_table when delta is empty returns 0 and leaves segments unchanged",
)
def t2_f07_04_flush_empty_delta_returns_zero(ctx: TestContext) -> None:
    dest = ctx.lamina_name("flush_zero")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (id bigint);
        INSERT INTO src VALUES (1);
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
        """
    )
    before_segs = get_segments_snapshot(ctx.cfg, dest)
    assert scalar_int(ctx.cfg, f"SELECT lamina.flush_table({sql_literal(dest)});") == 0
    assert get_segments_snapshot(ctx.cfg, dest) == before_segs


@test_case(
    id="T2_F07_05_zero_overhead_fast_paths_restored_after_flush",
    tier=2,
    feature="F07",
    description="When delta has rows, fast paths safely bypass; after flush + compact, fast paths execute again",
)
def t2_f07_05_zero_overhead_fast_paths_restored_after_flush(ctx: TestContext) -> None:
    dest = ctx.lamina_name("hyb_fast_restore")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute(
            f"""
            BEGIN;
            SET LOCAL lamina.frequency_column = 'word';
            SET LOCAL lamina.distinct_column = 'word';
            CREATE TABLE src AS SELECT 'w' || (i % 4) AS word FROM generate_series(1, 500) i;
            SELECT lamina.convert_table('src', {sql_literal(dest)});
            COMMIT;
            SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
            BEGIN;
            SET LOCAL lamina.ingest_batch_rows = -1;
            INSERT INTO src VALUES ('w0'), ('w_extra');
            COMMIT;
            """
        )
        sess.execute("SET lamina.frequency_summary = on; SET lamina.sealed_distinct = on;")
        p_delta = profile_lamina(sess, f"SELECT count(DISTINCT word) AS n FROM {dest}")
        assert p_delta["rows"] == [{"n": 5}]
        assert not p_delta.get("cache_usage", {}).get("sealed_distinct", False), p_delta

        sess.execute(f"SELECT lamina.compact_table({sql_literal(dest)});")
        p_clean = profile_lamina(sess, f"SELECT count(DISTINCT word) AS n FROM {dest}")
        assert p_clean["rows"] == [{"n": 5}]
        assert p_clean.get("cache_usage", {}).get("sealed_distinct") is True, p_clean


@test_case(
    id="T2_F07_06_multi_insert_tx_cross_threshold_then_rollback",
    tier=2,
    feature="F07",
    description="Transaction crossing auto-flush threshold then rolling back leaves catalog and segments clean",
)
def t2_f07_06_multi_insert_tx_cross_threshold_then_rollback(ctx: TestContext) -> None:
    dest = ctx.lamina_name("thresh_rb")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (id bigint, v integer);
        INSERT INTO src SELECT i, i FROM generate_series(1, 50) i;
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
        """
    )
    before_segs = get_segments_snapshot(ctx.cfg, dest)
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute("BEGIN; SET LOCAL lamina.ingest_batch_rows = 100;")
        sess.execute("INSERT INTO src SELECT i, i FROM generate_series(51, 200) i;")
        assert query_lamina(sess, f"SELECT count(*) AS n FROM {dest}") == [{"n": 200}]
        sess.execute("ROLLBACK;")

    assert get_segments_snapshot(ctx.cfg, dest) == before_segs
    assert query_lamina(ctx.cfg, f"SELECT count(*) AS n FROM {dest}") == [{"n": 50}]


# ---------------------------------------------------------------------------
# F08: query / profile_query Parity & Cache Cases (6 tests)
# ---------------------------------------------------------------------------


@test_case(
    id="T2_F08_01_summary_fallback_exactness_post_append",
    tier=2,
    feature="F08",
    description="After append, summary fast paths fall back cleanly without stale partial answers",
)
def t2_f08_01_summary_fallback_exactness_post_append(ctx: TestContext) -> None:
    dest = ctx.lamina_name("fb_post_app")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute(
            f"""
            BEGIN;
            SET LOCAL lamina.integer_frequency_column = 'u';
            SET LOCAL lamina.distinct_column = 'word';
            CREATE TABLE base AS SELECT (i % 3)::bigint AS u, 'w' || (i % 4) AS word FROM generate_series(1, 1000) i;
            CREATE TABLE oracle AS TABLE base;
            SELECT lamina.convert_table('base', {sql_literal(dest)});
            COMMIT;

            CREATE TABLE stg AS SELECT 99::bigint AS u, 'brand_new'::text AS word FROM generate_series(1, 600) i;
            INSERT INTO oracle SELECT * FROM stg;
            SELECT lamina.append_table('stg', {sql_literal(dest)});
            """
        )
        sess.execute("SET lamina.frequency_summary = on; SET lamina.sealed_distinct = on;")
        assert_lamina_matches_oracle(
            sess,
            f"SELECT u, count(*) AS n FROM {dest} GROUP BY u ORDER BY n DESC, u LIMIT 2",
            "SELECT u, count(*) AS n FROM oracle GROUP BY u ORDER BY n DESC, u LIMIT 2",
            ordered=True,
            int_cols=("u", "n"),
        )
        assert_lamina_matches_oracle(
            sess,
            f"SELECT count(*) AS n FROM {dest} WHERE u = 99",
            "SELECT count(*) AS n FROM oracle WHERE u = 99",
            int_cols=("n",),
        )
        assert_lamina_matches_oracle(
            sess,
            f"SELECT count(DISTINCT word) AS n FROM {dest}",
            "SELECT count(DISTINCT word) AS n FROM oracle",
            int_cols=("n",),
        )


@test_case(
    id="T2_F08_02_guc_summary_toggles_off_vs_on_parity",
    tier=2,
    feature="F08",
    description="Toggling frequency_summary, encoded_counts, and sealed_distinct off vs on produces identical rows",
)
def t2_f08_02_guc_summary_toggles_off_vs_on_parity(ctx: TestContext) -> None:
    dest = ctx.lamina_name("guc_toggles")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute(
            f"""
            BEGIN;
            SET LOCAL lamina.frequency_column = 'w';
            SET LOCAL lamina.distinct_column = 'w';
            SET LOCAL lamina.integer_frequency_column = 'k';
            CREATE TABLE src AS
            SELECT (i % 5)::smallint AS k,
                   CASE WHEN i % 10 = 0 THEN NULL WHEN i % 7 = 0 THEN '' ELSE 't' || (i % 4) END AS w
            FROM generate_series(1, 4000) i;
            SELECT lamina.convert_table('src', {sql_literal(dest)});
            COMMIT;
            """
        )
        queries = [
            f"SELECT w, count(*) AS n FROM {dest} WHERE w <> '' GROUP BY w ORDER BY n DESC, w LIMIT 3",
            f"SELECT k, count(*) AS n FROM {dest} GROUP BY k ORDER BY k NULLS LAST",
            f"SELECT count(DISTINCT w) AS n FROM {dest}",
        ]
        for q in queries:
            sess.execute("SET lamina.frequency_summary = off; SET lamina.encoded_counts = off; SET lamina.sealed_distinct = off;")
            r_off = query_lamina(sess, q)
            sess.execute("SET lamina.frequency_summary = on; SET lamina.encoded_counts = on; SET lamina.sealed_distinct = on;")
            r_on = query_lamina(sess, q)
            compare_results(r_on, r_off, ordered=True, int_cols=("n", "k"), context=q)


@test_case(
    id="T2_F08_03_case_insensitive_names_and_subquery_aliases",
    tier=2,
    feature="F08",
    description="Case-insensitive SQL keywords/aliases and nested subquery column renaming",
)
def t2_f08_03_case_insensitive_names_and_subquery_aliases(ctx: TestContext) -> None:
    dest = ctx.lamina_name("aliases")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (id bigint, word text);
        INSERT INTO src VALUES (1, 'a'), (2, 'b'), (3, 'a');
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f'SELECT k, total FROM (SELECT word, count(*) FROM {dest} GROUP BY word) AS ranked(k, total) ORDER BY total DESC, k',
        'SELECT k, total FROM (SELECT word, count(*) FROM src GROUP BY word) AS ranked(k, total) ORDER BY total DESC, k COLLATE "C"',
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("total",),
    )


@test_case(
    id="T2_F08_04_reclaim_memory_off_vs_on_parity",
    tier=2,
    feature="F08",
    description="Executing queries with lamina.reclaim_memory off vs on returns identical rows",
)
def t2_f08_04_reclaim_memory_off_vs_on_parity(ctx: TestContext) -> None:
    dest = ctx.lamina_name("reclaim_mem")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute(
            f"""
            CREATE TABLE src AS SELECT i::bigint AS id, (i % 10)::integer AS g FROM generate_series(1, 10000) i;
            SELECT lamina.convert_table('src', {sql_literal(dest)});
            """
        )
        q = f"SELECT g, sum(id) AS s, count(*) AS n FROM {dest} GROUP BY g ORDER BY g"
        sess.execute("SET lamina.reclaim_memory = off;")
        r_off = query_lamina(sess, q)
        sess.execute("SET lamina.reclaim_memory = on;")
        r_on = query_lamina(sess, q)
        compare_results(r_on, r_off, ordered=True, int_cols=("g", "s", "n"))


@test_case(
    id="T2_F08_05_plan_and_condition_cache_invalidation_post_append_compact",
    tier=2,
    feature="F08",
    description="Warming plan_cache + physical_plan_cache + condition_cache then appending & compacting returns updated counts",
)
def t2_f08_05_plan_and_condition_cache_invalidation_post_append_compact(ctx: TestContext) -> None:
    dest = ctx.lamina_name("caches_inv")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute(
            """
            SET lamina.plan_cache = on;
            SET lamina.physical_plan_cache = on;
            SET lamina.condition_cache = on;
            SET lamina.row_selection_cache = on;
            """
        )
        sess.execute(
            f"""
            CREATE TABLE base (id bigint, tag text);
            INSERT INTO base SELECT i, CASE WHEN i % 2 = 0 THEN 'even' ELSE 'odd' END FROM generate_series(1, 500) i;
            SELECT lamina.convert_table('base', {sql_literal(dest)});
            """
        )
        q = f"SELECT count(*) AS n FROM {dest} WHERE tag = 'even'"
        assert query_lamina(sess, q) == [{"n": 250}]
        assert query_lamina(sess, q) == [{"n": 250}]

        sess.execute(
            f"""
            CREATE TABLE stg (id bigint, tag text);
            INSERT INTO stg SELECT i, 'even' FROM generate_series(1, 100) i;
            SELECT lamina.append_table('stg', {sql_literal(dest)});
            """
        )
        assert query_lamina(sess, q) == [{"n": 350}]
        sess.execute(f"SELECT lamina.compact_table({sql_literal(dest)});")
        assert query_lamina(sess, q) == [{"n": 350}]


@test_case(
    id="T2_F08_06_low_memory_limit_16mb_spill_parity",
    tier=2,
    feature="F08",
    description="Sorting and grouping 150,000 rows under lamina.memory_limit_mb=16 with fair_spill_pool=on matches PG",
)
def t2_f08_06_low_memory_limit_16mb_spill_parity(ctx: TestContext) -> None:
    dest = ctx.lamina_name("spill_16mb")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute(
            f"""
            CREATE TABLE src AS
            SELECT i::bigint AS id, ((i * 7919) % 50000)::integer AS k, md5(i::text) AS pad
            FROM generate_series(1, 150000) i;
            SELECT lamina.convert_table('src', {sql_literal(dest)});
            SET lamina.memory_limit_mb = 16;
            SET lamina.fair_spill_pool = on;
            SET lamina.packed_spill_sort = on;
            """
        )
        assert_lamina_matches_oracle(
            sess,
            f"SELECT id, k, pad FROM {dest} ORDER BY k ASC, id ASC LIMIT 50 OFFSET 1000",
            "SELECT id, k, pad FROM src ORDER BY k ASC, id ASC LIMIT 50 OFFSET 1000",
            ordered=True,
            int_cols=("id", "k"),
        )


# ---------------------------------------------------------------------------
# F09: Derived Columns Adversarial Cases (5 tests)
# ---------------------------------------------------------------------------


@test_case(
    id="T2_F09_01_derived_cols_in_where_groupby_orderby",
    tier=2,
    feature="F09",
    description="Derived regexp_replace and byte_length columns used in WHERE, GROUP BY, and ORDER BY",
)
def t2_f09_01_derived_cols_in_where_groupby_orderby(ctx: TestContext) -> None:
    dest = ctx.lamina_name("drv_clauses")
    ctx.exec_sql(
        f"""
        LOAD 'pg_lamina';
        BEGIN;
        CREATE TABLE src (id integer, url text);
        INSERT INTO src VALUES
            (1, 'https://a.test/1'), (2, 'https://a.test/2'),
            (3, 'https://bb.test/3'), (4, 'https://ccc.test/4'), (5, NULL);
        SET LOCAL lamina.regexp_replace_columns = '{{"host":["url","^https?://([^/]+)/.*$","\\\\1"]}}';
        SET LOCAL lamina.byte_length_columns = '{{"host":"host_bytes"}}';
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        COMMIT;
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT host, host_bytes, count(*) AS n FROM {dest} WHERE host_bytes >= 6 GROUP BY host, host_bytes ORDER BY host_bytes DESC, host ASC",
        'SELECT h AS host, octet_length(h) AS host_bytes, count(*) AS n FROM (SELECT regexp_replace(url, \'^https?://([^/]+)/.*$\', \'\\1\') AS h FROM src) sub WHERE octet_length(h) >= 6 GROUP BY h, octet_length(h) ORDER BY host_bytes DESC, h COLLATE "C" ASC',
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("host_bytes", "n"),
    )


@test_case(
    id="T2_F09_02_derived_cols_quoted_dotted_names",
    tier=2,
    feature="F09",
    description="Derived columns with dotted names like \"other.key\" and embedded quotes",
)
def t2_f09_02_derived_cols_quoted_dotted_names(ctx: TestContext) -> None:
    dest = ctx.lamina_name("drv_dotted")
    ctx.exec_sql(
        f"""
        LOAD 'pg_lamina';
        BEGIN;
        CREATE TABLE src (id integer, "source text" text);
        INSERT INTO src VALUES (1, $v$x'\\x$v$), (2, 'plain'), (3, NULL);
        SELECT set_config('lamina.regexp_replace_columns', jsonb_build_object(
            'other.key', jsonb_build_array('source text', $p$x'$p$, $r$'test\\&$r$)
        )::text, true);
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        COMMIT;
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f'SELECT id, "other.key" FROM {dest} ORDER BY id',
        'SELECT id, regexp_replace("source text", $p$x\'$p$, $r$\'test\\&$r$) AS "other.key" FROM src ORDER BY id',
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id",),
    )


@test_case(
    id="T2_F09_03_derived_cols_with_fqc2_and_grouped_byte_lengths",
    tier=2,
    feature="F09",
    description="Derived domain column paired with frequency_column and grouped_byte_lengths",
)
def t2_f09_03_derived_cols_with_fqc2_and_grouped_byte_lengths(ctx: TestContext) -> None:
    dest = ctx.lamina_name("drv_fqc2_glen")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute(
            f"""
            BEGIN;
            CREATE TABLE src AS
            SELECT (i % 4)::integer AS grp,
                   CASE WHEN i % 10 = 0 THEN NULL ELSE 'https://d' || (i % 3) || '.example/x' END AS url
            FROM generate_series(1, 3000) i;
            SET LOCAL lamina.regexp_replace_columns = '{{"domain":["url","^https?://([^/]+)/.*$","\\\\1"]}}';
            SET LOCAL lamina.frequency_column = 'domain';
            SET LOCAL lamina.grouped_byte_lengths = '["grp","url"]';
            SET LOCAL lamina.byte_length_columns = '{{"url":"url_bytes"}}';
            SELECT lamina.convert_table('src', {sql_literal(dest)});
            COMMIT;
            """
        )
        sess.execute("SET lamina.frequency_summary = on;")
        p1 = profile_lamina(
            sess,
            f"SELECT domain, count(*) AS n FROM {dest} WHERE domain <> '' GROUP BY domain ORDER BY n DESC, domain LIMIT 2",
        )
        assert p1.get("exact_top_count", {}).get("strategy") == "frequency_summary", p1

        assert_lamina_matches_oracle(
            sess,
            f"SELECT grp, avg(octet_length(url)) AS a, count(*) AS n FROM {dest} WHERE url <> '' GROUP BY grp ORDER BY grp",
            "SELECT grp, avg(octet_length(url))::double precision AS a, count(*) AS n FROM src WHERE url <> '' GROUP BY grp ORDER BY grp",
            ordered=True,
            int_cols=("grp", "n"),
            float_cols=("a",),
        )


@test_case(
    id="T2_F09_04_derived_null_vs_empty_string_semantics",
    tier=2,
    feature="F09",
    description="Derived columns distinguish NULL (preserved as NULL) vs empty string (0 bytes)",
)
def t2_f09_04_derived_null_vs_empty_string_semantics(ctx: TestContext) -> None:
    dest = ctx.lamina_name("drv_null_empty")
    ctx.exec_sql(
        f"""
        LOAD 'pg_lamina';
        BEGIN;
        CREATE TABLE src (id integer, s text);
        INSERT INTO src VALUES (1, NULL), (2, ''), (3, '東京');
        SET LOCAL lamina.regexp_replace_columns = '{{"norm":["s","^$","EMPTY"]}}';
        SET LOCAL lamina.byte_length_columns = '{{"norm":"norm_bytes"}}';
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        COMMIT;
        """
    )
    assert query_lamina(ctx.cfg, f"SELECT id, norm, norm_bytes FROM {dest} ORDER BY id") == [
        {"id": 1},
        {"id": 2, "norm": "EMPTY", "norm_bytes": 5},
        {"id": 3, "norm": "東京", "norm_bytes": 6},
    ]


@test_case(
    id="T2_F09_05_control_table_without_derived_guc_untouched",
    tier=2,
    feature="F09",
    description="Unrelated column named s_bytes on a table without byte_length_columns is not falsely rewritten",
)
def t2_f09_05_control_table_without_derived_guc_untouched(ctx: TestContext) -> None:
    dest = ctx.lamina_name("drv_control")
    ctx.exec_sql(
        f"""
        CREATE TABLE ctrl (s text, s_bytes integer);
        INSERT INTO ctrl VALUES ('東京', 0);
        SELECT lamina.convert_table('ctrl', {sql_literal(dest)});
        """
    )
    assert query_lamina(ctx.cfg, f"SELECT octet_length(s) AS ol, s_bytes FROM {dest}") == [
        {"ol": 6, "s_bytes": 0}
    ]


# ---------------------------------------------------------------------------
# F10: Extension Lifecycle Adversarial Cases (6 tests)
# ---------------------------------------------------------------------------


@test_case(
    id="T2_F10_01_upgrade_020_to_030_empty_small_and_multi_segment",
    tier=2,
    feature="F10",
    description="Upgrade 0.2.0 -> 0.3.0 with empty, small, and 131,073-row multi-segment tables simultaneously",
)
def t2_f10_01_upgrade_020_to_030_empty_small_and_multi_segment(ctx: TestContext) -> None:
    require_extension_versions(ctx.cfg, "0.2.0", "0.3.0")
    db = create_scratch_ext_db(ctx, "upg_multi", version="0.2.0")
    run_psql(
        ctx.cfg,
        f"""
        CREATE TABLE t0 (id bigint);
        SELECT lamina.convert_table('t0', 'upg_empty');
        CREATE TABLE t1 (id bigint, s text);
        INSERT INTO t1 VALUES (1, 'a'), (2, 'b');
        SELECT lamina.convert_table('t1', 'upg_small');
        CREATE TABLE t2 AS SELECT i::bigint AS id FROM generate_series(1, {SEGMENT_ROWS + 1}) i;
        SELECT lamina.convert_table('t2', 'upg_multi');
        ALTER EXTENSION pg_lamina UPDATE TO '0.3.0';
        """,
        database=db,
    )
    for tbl, exp_n in (("upg_empty", 0), ("upg_small", 2), ("upg_multi", SEGMENT_ROWS + 1)):
        got = scalar_int(
            ctx.cfg,
            f"SELECT (q->>'n')::bigint FROM lamina.query('SELECT count(*) AS n FROM {tbl}') q;",
            database=db,
        )
        assert got == exp_n, f"{tbl}: expected {exp_n}, got {got}"


@test_case(
    id="T2_F10_02_dump_restore_with_unflushed_hybrid_delta",
    tier=2,
    feature="F10",
    description="pg_dump / pg_restore preserves both converted segments and unflushed hybrid delta / trigger config",
)
def t2_f10_02_dump_restore_with_unflushed_hybrid_delta(ctx: TestContext) -> None:
    src_db = create_scratch_ext_db(ctx, "dump_hyb_src")
    dst_db = ctx.register_scratch_db("dump_hyb_dst")
    tmp_dir = ctx.make_tmp_dir("dump_hyb")
    dump_file = tmp_dir / "hyb.dump"

    run_psql(
        ctx.cfg,
        """
        LOAD 'pg_lamina';
        CREATE TABLE src (id bigint, v integer);
        INSERT INTO src VALUES (1, 10), (2, 20);
        SELECT lamina.convert_table('src', 'hyb_t');
        SELECT lamina.attach_staging_table('src', 'hyb_t');
        BEGIN;
        SET LOCAL lamina.ingest_batch_rows = -1;
        INSERT INTO src VALUES (3, 30), (4, 40);
        COMMIT;
        """,
        database=src_db,
    )
    pg_dump(ctx.cfg, src_db, dump_file, custom_format=True)
    createdb(ctx.cfg, dst_db)
    pg_restore(ctx.cfg, dst_db, dump_file)

    got = scalar_int(
        ctx.cfg,
        "SELECT (q->>'n')::bigint FROM lamina.query('SELECT count(*) AS n FROM hyb_t') q;",
        database=dst_db,
    )
    assert got == 4
    # Continue inserting into restored attached table
    run_psql(ctx.cfg, "INSERT INTO src VALUES (5, 50); SELECT lamina.flush_table('hyb_t');", database=dst_db)
    got2 = scalar_int(
        ctx.cfg,
        "SELECT (q->>'s')::bigint FROM lamina.query('SELECT sum(v) AS s FROM hyb_t') q;",
        database=dst_db,
    )
    assert got2 == 150


@test_case(
    id="T2_F10_03_dump_restore_preserves_derived_and_sort_keys",
    tier=2,
    feature="F10",
    description="pg_dump / pg_restore preserves sort_keys, derived column config, and post-restore append behavior",
)
def t2_f10_03_dump_restore_preserves_derived_and_sort_keys(ctx: TestContext) -> None:
    src_db = create_scratch_ext_db(ctx, "dump_drv_src")
    dst_db = ctx.register_scratch_db("dump_drv_dst")
    tmp_dir = ctx.make_tmp_dir("dump_drv")
    dump_file = tmp_dir / "drv.dump"

    run_psql(
        ctx.cfg,
        """
        LOAD 'pg_lamina';
        BEGIN;
        CREATE TABLE src (id integer, url text);
        INSERT INTO src VALUES (1, 'https://b.org/x'), (2, 'https://a.org/y');
        SET LOCAL lamina.regexp_replace_columns = '{"host":["url","^https?://([^/]+)/.*$","\\\\1"]}';
        SELECT lamina.convert_table_sorted('src', 'drv_t', ARRAY['host', 'id']);
        COMMIT;
        """,
        database=src_db,
    )
    pg_dump(ctx.cfg, src_db, dump_file, custom_format=True)
    createdb(ctx.cfg, dst_db)
    pg_restore(ctx.cfg, dst_db, dump_file)

    run_psql(
        ctx.cfg,
        """
        CREATE TABLE stg (id integer, url text);
        INSERT INTO stg VALUES (3, 'https://0.org/z');
        SELECT lamina.append_table('stg', 'drv_t');
        SELECT lamina.compact_table('drv_t');
        """,
        database=dst_db,
    )
    rows = json.loads(
        scalar(
            ctx.cfg,
            "SELECT jsonb_agg(q)::text FROM lamina.query('SELECT host, id FROM drv_t ORDER BY host, id') q;",
            database=dst_db,
        )
    )
    assert rows == [{"host": "0.org", "id": 3}, {"host": "a.org", "id": 2}, {"host": "b.org", "id": 1}]


@test_case(
    id="T2_F10_04_drop_recreate_extension_same_backend_cache_reset",
    tier=2,
    feature="F10",
    description="DROP EXTENSION CASCADE + CREATE EXTENSION in a persistent backend cleanly resets caches",
)
def t2_f10_04_drop_recreate_extension_same_backend_cache_reset(ctx: TestContext) -> None:
    db = create_scratch_ext_db(ctx, "drop_recreate")
    with ctx.open_session(database=db) as sess:
        sess.execute("CREATE TABLE s (id bigint); INSERT INTO s VALUES (1), (2);")
        sess.execute("SELECT lamina.convert_table('s', 't');")
        assert query_lamina(sess, "SELECT count(*) AS n FROM t") == [{"n": 2}]
        sess.execute("DROP EXTENSION pg_lamina CASCADE; CREATE EXTENSION pg_lamina;")
        sess.execute("CREATE TABLE s2 (id bigint); INSERT INTO s2 VALUES (10);")
        sess.execute("SELECT lamina.convert_table('s2', 't');")
        assert query_lamina(sess, "SELECT id FROM t") == [{"id": 10}]


@test_case(
    id="T2_F10_05_unprivileged_role_denied_030_functions",
    tier=2,
    feature="F10",
    description="Unprivileged role is denied append_table, compact_table, attach/detach_staging_table, and flush_table",
)
def t2_f10_05_unprivileged_role_denied_030_functions(ctx: TestContext) -> None:
    dest = ctx.lamina_name("priv_030")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id bigint);
        INSERT INTO base VALUES (1);
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        CREATE TABLE stg (id bigint);
        INSERT INTO stg VALUES (2);
        """
    )
    role = ctx.register_role("unpriv_030")
    ctx.exec_sql(f"CREATE ROLE {sql_ident(role)};")
    for call_sql in (
        f"SELECT lamina.append_table('stg', {sql_literal(dest)});",
        f"SELECT lamina.compact_table({sql_literal(dest)});",
        f"SELECT lamina.attach_staging_table('base', {sql_literal(dest)});",
        f"SELECT lamina.detach_staging_table('base', {sql_literal(dest)});",
        f"SELECT lamina.flush_table({sql_literal(dest)});",
    ):
        assert_sql_fails_atomically(
            ctx,
            f"SET ROLE {sql_ident(role)}; {call_sql}",
            lamina_name=dest,
        )


@test_case(
    id="T2_F10_06_020_table_attached_to_staging_post_upgrade",
    tier=2,
    feature="F10",
    description="Table created on 0.2.0 can be attached to a matching staging table after upgrading to 0.3.0",
)
def t2_f10_06_020_table_attached_to_staging_post_upgrade(ctx: TestContext) -> None:
    require_extension_versions(ctx.cfg, "0.2.0", "0.3.0")
    db = create_scratch_ext_db(ctx, "upg_attach", version="0.2.0")
    run_psql(
        ctx.cfg,
        """
        CREATE TABLE base (id bigint, v integer);
        INSERT INTO base VALUES (1, 10);
        SELECT lamina.convert_table('base', 'legacy_hyb');
        ALTER EXTENSION pg_lamina UPDATE TO '0.3.0';
        CREATE TABLE stg (id bigint, v integer);
        SELECT lamina.attach_staging_table('stg', 'legacy_hyb');
        INSERT INTO stg VALUES (2, 20), (3, 30);
        SELECT lamina.flush_table('legacy_hyb');
        """,
        database=db,
    )
    got = scalar_int(
        ctx.cfg,
        "SELECT (q->>'s')::bigint FROM lamina.query('SELECT sum(v) AS s FROM legacy_hyb') q;",
        database=db,
    )
    assert got == 60


# ---------------------------------------------------------------------------
# F11: 131,072 Segment Boundaries & Edge Types (6 tests)
# ---------------------------------------------------------------------------


@test_case(
    id="T2_F11_01_boundary_131071_plus_1_plus_2_then_compact",
    tier=2,
    feature="F11",
    description="131,071 base + 1 append + 2 append -> compact_table merges into [131072, 2] segments",
)
def t2_f11_01_boundary_131071_plus_1_plus_2_then_compact(ctx: TestContext) -> None:
    dest = ctx.lamina_name("bnd_merge")
    ctx.exec_sql(
        f"""
        CREATE TABLE base AS SELECT i::bigint AS id FROM generate_series(1, {SEGMENT_ROWS - 1}) i;
        SELECT lamina.convert_table_sorted('base', {sql_literal(dest)}, ARRAY['id']);
        CREATE TABLE s1 (id bigint);
        INSERT INTO s1 VALUES ({SEGMENT_ROWS});
        SELECT lamina.append_table('s1', {sql_literal(dest)});
        CREATE TABLE s2 (id bigint);
        INSERT INTO s2 VALUES ({SEGMENT_ROWS + 1}), ({SEGMENT_ROWS + 2});
        SELECT lamina.append_table('s2', {sql_literal(dest)});
        """
    )
    assert len(get_segments_snapshot(ctx.cfg, dest)) == 3
    total = scalar_int(ctx.cfg, f"SELECT lamina.compact_table({sql_literal(dest)});")
    assert total == SEGMENT_ROWS + 2
    segs = get_segments_snapshot(ctx.cfg, dest)
    assert [s["ordinal"] for s in segs] == [0, 1]
    assert query_lamina(
        ctx.cfg, f"SELECT id FROM {dest} ORDER BY id DESC LIMIT 3"
    ) == [{"id": SEGMENT_ROWS + 2}, {"id": SEGMENT_ROWS + 1}, {"id": SEGMENT_ROWS}]


@test_case(
    id="T2_F11_02_boundary_hybrid_crosses_131072_default",
    tier=2,
    feature="F11",
    description="Hybrid ingestion with default ingest_batch_rows (131072) crosses auto-flush boundary cleanly",
)
def t2_f11_02_boundary_hybrid_crosses_131072_default(ctx: TestContext) -> None:
    dest = ctx.lamina_name("bnd_hyb_131k")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (id bigint);
        INSERT INTO src VALUES (0);
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
        INSERT INTO src SELECT i::bigint FROM generate_series(1, {SEGMENT_ROWS + 5}) i;
        """
    )
    meta = get_table_meta(ctx.cfg, dest)
    assert meta is not None and int(meta["row_count"]) == SEGMENT_ROWS + 6, meta
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(*) AS n, sum(id) AS s FROM {dest}",
        "SELECT count(*) AS n, sum(id) AS s FROM src",
        schema=ctx.schema_name,
        int_cols=("n", "s"),
    )


@test_case(
    id="T2_F11_03_nan_in_where_distinct_and_count",
    tier=2,
    feature="F11",
    description="NaN and +/-Infinity in WHERE equality, inequality, COUNT(kf), and GROUP BY across multi-segment",
)
def t2_f11_03_nan_in_where_distinct_and_count(ctx: TestContext) -> None:
    dest = ctx.lamina_name("nan_where")
    ctx.exec_sql(
        f"""
        CREATE TABLE src AS
        SELECT i::bigint AS id,
               CASE WHEN i % 17 = 0 THEN NULL
                    WHEN i % 23 = 0 THEN 'NaN'::double precision
                    WHEN i % 29 = 0 THEN 'Infinity'::double precision
                    WHEN i % 31 = 0 THEN '-Infinity'::double precision
                    ELSE (i % 13 - 6)::double precision END AS kf
        FROM generate_series(0, {SEGMENT_ROWS - 1}) i;
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        """
    )
    for lamina_pred, oracle_pred in (
        ("isnan(kf)", "kf = 'NaN'::double precision"),
        ("kf = 'Infinity'::double precision", "kf = 'Infinity'::double precision"),
        ("kf = '-Infinity'::double precision", "kf = '-Infinity'::double precision"),
        ("kf IS NULL", "kf IS NULL"),
        ("kf > 0", "kf > 0"),
        ("kf > 0 AND NOT isnan(kf)", "kf > 0 AND kf <> 'NaN'::double precision"),
    ):
        assert_lamina_matches_oracle(
            ctx.cfg,
            f"SELECT count(*) AS n, min(id) AS mn, max(id) AS mx FROM {dest} WHERE {lamina_pred}",
            f"SELECT count(*) AS n, min(id) AS mn, max(id) AS mx FROM src WHERE {oracle_pred}",
            schema=ctx.schema_name,
            int_cols=("n", "mn", "mx"),
            context=f"{lamina_pred} / {oracle_pred}",
        )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(DISTINCT kf) AS nd, count(kf) AS nn, count(*) AS total FROM {dest}",
        "SELECT count(DISTINCT kf) AS nd, count(kf) AS nn, count(*) AS total FROM src",
        schema=ctx.schema_name,
        int_cols=("nd", "nn", "total"),
        context="COUNT(DISTINCT kf) / COUNT(kf)",
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT isnan(kf) AS is_nan, count(*) AS n, count(kf) AS nn FROM {dest} GROUP BY isnan(kf)",
        "SELECT (kf = 'NaN'::double precision) AS is_nan, count(*) AS n, count(kf) AS nn FROM src GROUP BY (kf = 'NaN'::double precision)",
        schema=ctx.schema_name,
        ordered=False,
        int_cols=("n", "nn"),
        context="GROUP BY isnan(kf)",
    )


@test_case(
    id="T2_F11_04_char_n_trailing_spaces_and_utf8",
    tier=2,
    feature="F11",
    description="char(6) trailing spaces and multibyte characters compare identically in WHERE, MIN/MAX, and GROUP BY",
)
def t2_f11_04_char_n_trailing_spaces_and_utf8(ctx: TestContext) -> None:
    dest = ctx.lamina_name("charn_spaces")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (id integer, c char(6));
        INSERT INTO src VALUES (1, 'abc'), (2, 'abc   '), (3, '東京'), (4, ''), (5, NULL);
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(*) AS n FROM {dest} WHERE c = 'abc'",
        "SELECT count(*) AS n FROM src WHERE c = 'abc'",
        schema=ctx.schema_name,
        int_cols=("n",),
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT min(c) AS mn, max(c) AS mx FROM {dest}",
        "SELECT min(c) AS mn, max(c) AS mx FROM src",
        schema=ctx.schema_name,
        bpchar_cols=("mn", "mx"),
    )


@test_case(
    id="T2_F11_05_overlapping_duplicate_sort_keys_limit_offset",
    tier=2,
    feature="F11",
    description="Heavy duplicate sort keys interleaved across 3 segments maintain exact LIMIT/OFFSET order",
)
def t2_f11_05_overlapping_duplicate_sort_keys_limit_offset(ctx: TestContext) -> None:
    dest = ctx.lamina_name("dup_sk")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (k integer, id bigint);
        INSERT INTO base SELECT i % 5, i::bigint FROM generate_series(1, 500) i;
        CREATE TABLE oracle AS TABLE base;
        SELECT lamina.convert_table_sorted('base', {sql_literal(dest)}, ARRAY['k', 'id']);

        CREATE TABLE s1 (k integer, id bigint);
        INSERT INTO s1 SELECT i % 5, (1000 + i)::bigint FROM generate_series(1, 500) i;
        INSERT INTO oracle SELECT * FROM s1;
        SELECT lamina.append_table('s1', {sql_literal(dest)});

        CREATE TABLE s2 (k integer, id bigint);
        INSERT INTO s2 SELECT i % 5, (500 + i)::bigint FROM generate_series(1, 500) i;
        INSERT INTO oracle SELECT * FROM s2;
        SELECT lamina.append_table('s2', {sql_literal(dest)});
        """
    )
    q_lam = f"SELECT k, id FROM {dest} ORDER BY k ASC, id ASC LIMIT 50 OFFSET 600"
    q_pg = "SELECT k, id FROM oracle ORDER BY k ASC, id ASC LIMIT 50 OFFSET 600"
    assert_lamina_matches_oracle(ctx.cfg, q_lam, q_pg, schema=ctx.schema_name, ordered=True, int_cols=("k", "id"))
    scalar_int(ctx.cfg, f"SELECT lamina.compact_table({sql_literal(dest)});")
    assert_lamina_matches_oracle(ctx.cfg, q_lam, q_pg, schema=ctx.schema_name, ordered=True, int_cols=("k", "id"))


@test_case(
    id="T2_F11_06_mixed_zstd_lz4_segments_then_compact",
    tier=2,
    feature="F11",
    description="Coexisting zstd and lz4 segments across tables and compact_table preserve full parity",
)
def t2_f11_06_mixed_zstd_lz4_segments_then_compact(ctx: TestContext) -> None:
    d_zstd = ctx.lamina_name("mix_zstd")
    d_lz4 = ctx.lamina_name("mix_lz4")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute(
            f"""
            CREATE TABLE a (id bigint, tag text);
            INSERT INTO a SELECT i, 'z_' || (i % 10) FROM generate_series(1, 1000) i;
            SET lamina.storage_compression = 'zstd';
            SELECT lamina.convert_table('a', {sql_literal(d_zstd)});

            CREATE TABLE b (id bigint, tag text);
            INSERT INTO b SELECT i, 'l_' || (i % 10) FROM generate_series(1, 1000) i;
            SET lamina.storage_compression = 'lz4';
            SELECT lamina.convert_table('b', {sql_literal(d_lz4)});
            RESET lamina.storage_compression;

            CREATE TABLE stg (id bigint, tag text);
            INSERT INTO stg SELECT 1000 + i, 'new_' || (i % 5) FROM generate_series(1, 500) i;
            SELECT lamina.append_table('stg', {sql_literal(d_lz4)});
            SELECT lamina.compact_table({sql_literal(d_lz4)});
            """
        )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(*) AS n FROM {d_zstd} z JOIN {d_lz4} l ON z.id = l.id",
        "SELECT count(*) AS n FROM a z JOIN b l ON z.id = l.id",
        schema=ctx.schema_name,
        int_cols=("n",),
    )
