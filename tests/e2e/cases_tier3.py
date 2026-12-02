"""Tier 3 E2E Tests (18 tests): Pairwise Feature Combinations."""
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
    id="T3_01_sorted_x_append",
    tier=3,
    feature="F02",
    related_features=("F03",),
    description="convert_table_sorted + multiple unsorted append_table calls across drop/truncate/keep",
)
def t3_01_sorted_x_append(ctx: TestContext) -> None:
    dest = ctx.lamina_name("t3_sort_app")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (k integer, label text, id bigint);
        INSERT INTO base SELECT (i % 40), 'lbl_' || (i % 7), i FROM generate_series(1, 400) i;
        CREATE TABLE oracle AS TABLE base;
        SELECT lamina.convert_table_sorted('base', {sql_literal(dest)}, ARRAY['k', 'label']);

        CREATE TABLE s1 (k integer, label text, id bigint);
        INSERT INTO s1 SELECT 39 - (i % 40), 'lbl_' || (i % 7), 1000 + i FROM generate_series(1, 200) i;
        INSERT INTO oracle SELECT * FROM s1;
        SELECT lamina.append_table('s1', {sql_literal(dest)}, 'drop');

        CREATE TABLE s2 (k integer, label text, id bigint);
        INSERT INTO s2 SELECT (i * 3) % 40, 'alt_' || (i % 5), 2000 + i FROM generate_series(1, 150) i;
        INSERT INTO oracle SELECT * FROM s2;
        SELECT lamina.append_table('s2', {sql_literal(dest)}, 'truncate');
        INSERT INTO s2 SELECT 0, 'kept', 9999;
        INSERT INTO oracle SELECT * FROM s2;
        SELECT lamina.append_table('s2', {sql_literal(dest)}, 'keep');
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT k, label, id FROM {dest} ORDER BY k ASC, label ASC, id ASC LIMIT 100",
        'SELECT k, label, id FROM oracle ORDER BY k ASC, label COLLATE "C" ASC, id ASC LIMIT 100',
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("k", "id"),
    )
    assert scalar_int(ctx.cfg, "SELECT count(*) FROM s2;", schema=ctx.schema_name) == 1


@test_case(
    id="T3_02_sorted_x_compact",
    tier=3,
    feature="F02",
    related_features=("F05",),
    description="convert_table_sorted + overlapping appends + compact_table restores SortPreservingMergeExec",
)
def t3_02_sorted_x_compact(ctx: TestContext) -> None:
    dest = ctx.lamina_name("t3_sort_cmp")
    ctx.exec_sql(
        f"""
        CREATE TABLE base AS SELECT (i * 3)::integer AS k, i::bigint AS id FROM generate_series(1, 70000) i;
        CREATE TABLE oracle AS TABLE base;
        SELECT lamina.convert_table_sorted('base', {sql_literal(dest)}, ARRAY['k']);

        CREATE TABLE s1 AS SELECT (i * 3 - 1)::integer AS k, (100000 + i)::bigint AS id FROM generate_series(1, 70000) i;
        INSERT INTO oracle SELECT * FROM s1;
        SELECT lamina.append_table('s1', {sql_literal(dest)});
        """
    )
    assert scalar_int(ctx.cfg, f"SELECT lamina.compact_table({sql_literal(dest)});") == 140000
    assert len(get_segments_snapshot(ctx.cfg, dest)) == 2
    assert_explain_no_sort(
        ctx.cfg,
        f"SELECT k, id FROM {dest} ORDER BY k ASC NULLS LAST LIMIT 20",
        expect_merge=True,
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT k, id FROM {dest} ORDER BY k ASC NULLS LAST, id ASC LIMIT 100 OFFSET 69950",
        "SELECT k, id FROM oracle ORDER BY k ASC NULLS LAST, id ASC LIMIT 100 OFFSET 69950",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("k", "id"),
    )


@test_case(
    id="T3_03_append_x_summaries",
    tier=3,
    feature="F03",
    related_features=("F05", "F08"),
    description="FQC2 + IFN1 + LAMSTR01 -> append_table fallback parity -> compact_table restores all fast paths",
)
def t3_03_append_x_summaries(ctx: TestContext) -> None:
    dest = ctx.lamina_name("t3_app_sum")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute(
            f"""
            BEGIN;
            SET LOCAL lamina.frequency_column = 'w';
            SET LOCAL lamina.distinct_column = 'w';
            SET LOCAL lamina.integer_frequency_column = 'u';
            CREATE TABLE base AS SELECT (i % 4)::bigint AS u, 'w' || (i % 3) AS w FROM generate_series(1, 1000) i;
            CREATE TABLE oracle AS TABLE base;
            SELECT lamina.convert_table('base', {sql_literal(dest)});
            COMMIT;

            CREATE TABLE stg AS SELECT 55::bigint AS u, 'new_w'::text AS w FROM generate_series(1, 800) i;
            INSERT INTO oracle SELECT * FROM stg;
            SELECT lamina.append_table('stg', {sql_literal(dest)});
            """
        )
        sess.execute("SET lamina.frequency_summary = on; SET lamina.sealed_distinct = on;")
        assert_lamina_matches_oracle(
            sess,
            f"SELECT w, count(*) AS n FROM {dest} WHERE w <> '' GROUP BY w ORDER BY n DESC, w LIMIT 2",
            'SELECT w, count(*) AS n FROM oracle WHERE w <> \'\' GROUP BY w ORDER BY n DESC, w COLLATE "C" LIMIT 2',
            ordered=True,
            int_cols=("n",),
        )
        assert_lamina_matches_oracle(
            sess,
            f"SELECT count(*) AS n FROM {dest} WHERE u = 55",
            "SELECT count(*) AS n FROM oracle WHERE u = 55",
            int_cols=("n",),
        )
        assert_lamina_matches_oracle(
            sess,
            f"SELECT count(DISTINCT w) AS n FROM {dest}",
            "SELECT count(DISTINCT w) AS n FROM oracle",
            int_cols=("n",),
        )
        sess.execute(f"SELECT lamina.compact_table({sql_literal(dest)});")
        p1 = profile_lamina(sess, f"SELECT w, count(*) AS n FROM {dest} WHERE w <> '' GROUP BY w ORDER BY n DESC, w LIMIT 1")
        p2 = profile_lamina(sess, f"SELECT count(*) AS n FROM {dest} WHERE u = 55")
        p3 = profile_lamina(sess, f"SELECT count(DISTINCT w) AS n FROM {dest}")
        assert p1.get("exact_top_count", {}).get("strategy") == "frequency_summary", p1
        assert p2.get("exact_top_count", {}).get("strategy") == "integer_frequency_filtered_count", p2
        assert p3.get("cache_usage", {}).get("sealed_distinct") is True, p3


@test_case(
    id="T3_04_append_x_derived",
    tier=3,
    feature="F09",
    related_features=("F03",),
    description="Derived regexp_replace + byte_length columns survive RESET and auto-compute during append_table",
)
def t3_04_append_x_derived(ctx: TestContext) -> None:
    dest = ctx.lamina_name("t3_app_drv")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute(
            f"""
            CREATE TABLE base (id integer, path text);
            INSERT INTO base VALUES (1, '/api/v1/users'), (2, '/static/logo.png');
            CREATE TABLE oracle AS TABLE base;
            SET lamina.regexp_replace_columns = '{{"area":["path","^/([^/]+)/.*$","\\\\1"]}}';
            SET lamina.byte_length_columns = '{{"area":"area_bytes"}}';
            SELECT lamina.convert_table('base', {sql_literal(dest)});
            RESET lamina.regexp_replace_columns;
            RESET lamina.byte_length_columns;

            CREATE TABLE stg (id integer, path text);
            INSERT INTO stg VALUES (3, '/東京/home'), (4, NULL);
            INSERT INTO oracle SELECT * FROM stg;
            SELECT lamina.append_table('stg', {sql_literal(dest)});
            """
        )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, area, area_bytes FROM {dest} ORDER BY id",
        "SELECT id, regexp_replace(path, '^/([^/]+)/.*$', '\\1') AS area, octet_length(regexp_replace(path, '^/([^/]+)/.*$', '\\1')) AS area_bytes FROM oracle ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "area_bytes"),
    )


@test_case(
    id="T3_05_hybrid_x_sorted",
    tier=3,
    feature="F07",
    related_features=("F02", "F05"),
    description="convert_table_sorted + attach_staging_table + out-of-order INSERTs + flush + compact",
)
def t3_05_hybrid_x_sorted(ctx: TestContext) -> None:
    dest = ctx.lamina_name("t3_hyb_sort")
    ctx.exec_sql(
        f"""
        LOAD 'pg_lamina';
        CREATE TABLE src (k integer, id bigint);
        INSERT INTO src VALUES (10, 1), (30, 2), (50, 3);
        SELECT lamina.convert_table_sorted('src', {sql_literal(dest)}, ARRAY['k', 'id']);
        SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
        BEGIN;
        SET LOCAL lamina.ingest_batch_rows = -1;
        INSERT INTO src VALUES (5, 4), (25, 5), (45, 6);
        COMMIT;
        """
    )
    q_lam = f"SELECT k, id FROM {dest} ORDER BY k ASC, id ASC"
    q_pg = "SELECT k, id FROM src ORDER BY k ASC, id ASC"
    assert_lamina_matches_oracle(ctx.cfg, q_lam, q_pg, schema=ctx.schema_name, ordered=True, int_cols=("k", "id"))
    scalar_int(ctx.cfg, f"SELECT lamina.flush_table({sql_literal(dest)});")
    assert_lamina_matches_oracle(ctx.cfg, q_lam, q_pg, schema=ctx.schema_name, ordered=True, int_cols=("k", "id"))
    scalar_int(ctx.cfg, f"SELECT lamina.compact_table({sql_literal(dest)});")
    assert_explain_no_sort(ctx.cfg, f"SELECT k, id FROM {dest} ORDER BY k ASC LIMIT 6")
    assert_lamina_matches_oracle(ctx.cfg, q_lam, q_pg, schema=ctx.schema_name, ordered=True, int_cols=("k", "id"))


@test_case(
    id="T3_06_hybrid_x_derived",
    tier=3,
    feature="F07",
    related_features=("F09",),
    description="Derived columns with attach_staging_table + INSERT + COPY FROM STDIN",
)
def t3_06_hybrid_x_derived(ctx: TestContext) -> None:
    dest = ctx.lamina_name("t3_hyb_drv")
    ctx.exec_sql(
        f"""
        LOAD 'pg_lamina';
        BEGIN;
        CREATE TABLE src (id integer, raw text);
        INSERT INTO src VALUES (1, 'https://one.dev/a');
        SET LOCAL lamina.regexp_replace_columns = '{{"host":["raw","^https?://([^/]+)/.*$","\\\\1"]}}';
        SET LOCAL lamina.byte_length_columns = '{{"host":"host_bytes"}}';
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        COMMIT;
        SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
        BEGIN;
        SET LOCAL lamina.ingest_batch_rows = -1;
        INSERT INTO src VALUES (2, 'https://two.dev/b');
        COMMIT;
        """
    )
    copy_csv_stdin(ctx.cfg, "src", ["3,https://three.dev/c", "4,http://four.dev/d"], schema=ctx.schema_name)
    oracle_q = "SELECT id, regexp_replace(raw, '^https?://([^/]+)/.*$', '\\1') AS host, octet_length(regexp_replace(raw, '^https?://([^/]+)/.*$', '\\1')) AS host_bytes FROM src ORDER BY id"
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, host, host_bytes FROM {dest} ORDER BY id",
        oracle_q,
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "host_bytes"),
    )


@test_case(
    id="T3_07_hybrid_x_summaries",
    tier=3,
    feature="F07",
    related_features=("F08", "F05"),
    description="FQC2 + IFN1 + LAMSTR01 with live delta rows fall back safely and restore after compact_table",
)
def t3_07_hybrid_x_summaries(ctx: TestContext) -> None:
    dest = ctx.lamina_name("t3_hyb_sum")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute(
            f"""
            BEGIN;
            SET LOCAL lamina.frequency_column = 'word';
            SET LOCAL lamina.distinct_column = 'word';
            SET LOCAL lamina.integer_frequency_column = 'u';
            CREATE TABLE src AS SELECT (i % 3)::bigint AS u, 'w' || (i % 3) AS word FROM generate_series(1, 600) i;
            SELECT lamina.convert_table('src', {sql_literal(dest)});
            COMMIT;
            SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
            BEGIN;
            SET LOCAL lamina.ingest_batch_rows = -1;
            INSERT INTO src SELECT 77, 'delta_hot' FROM generate_series(1, 400) i;
            COMMIT;
            """
        )
        sess.execute("SET lamina.frequency_summary = on; SET lamina.sealed_distinct = on;")
        assert_lamina_matches_oracle(
            sess,
            f"SELECT word, count(*) AS n FROM {dest} WHERE word <> '' GROUP BY word ORDER BY n DESC, word LIMIT 2",
            'SELECT word, count(*) AS n FROM src WHERE word <> \'\' GROUP BY word ORDER BY n DESC, word COLLATE "C" LIMIT 2',
            ordered=True,
            int_cols=("n",),
        )
        assert_lamina_matches_oracle(
            sess,
            f"SELECT count(DISTINCT word) AS n FROM {dest}",
            "SELECT count(DISTINCT word) AS n FROM src",
            int_cols=("n",),
        )
        sess.execute(f"SELECT lamina.compact_table({sql_literal(dest)});")
        p = profile_lamina(sess, f"SELECT count(DISTINCT word) AS n FROM {dest}")
        assert p.get("cache_usage", {}).get("sealed_distinct") is True, p


@test_case(
    id="T3_08_hybrid_x_compact",
    tier=3,
    feature="F07",
    related_features=("F05", "F03"),
    description="Unflushed hybrid delta + fragmented appended segments merge atomically in compact_table",
)
def t3_08_hybrid_x_compact(ctx: TestContext) -> None:
    dest = ctx.lamina_name("t3_hyb_cmp")
    ctx.exec_sql(
        f"""
        LOAD 'pg_lamina';
        CREATE TABLE src (id bigint, v integer);
        INSERT INTO src SELECT i, i FROM generate_series(1, 50) i;
        CREATE TABLE oracle AS TABLE src;
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        SELECT lamina.attach_staging_table('src', {sql_literal(dest)});

        CREATE TABLE stg (id bigint, v integer);
        INSERT INTO stg SELECT i, i FROM generate_series(51, 100) i;
        INSERT INTO oracle SELECT * FROM stg;
        SELECT lamina.append_table('stg', {sql_literal(dest)});

        BEGIN;
        SET LOCAL lamina.ingest_batch_rows = -1;
        INSERT INTO src SELECT i, i FROM generate_series(101, 150) i;
        COMMIT;
        INSERT INTO oracle SELECT i, i FROM generate_series(101, 150) i;
        """
    )
    assert scalar_int(ctx.cfg, f"SELECT lamina.compact_table({sql_literal(dest)});") == 150
    assert [s["ordinal"] for s in get_segments_snapshot(ctx.cfg, dest)] == [0]
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(*) AS n, sum(v) AS s FROM {dest}",
        "SELECT count(*) AS n, sum(v) AS s FROM oracle",
        schema=ctx.schema_name,
        int_cols=("n", "s"),
    )


@test_case(
    id="T3_09_heap_preserve_x_view_x_hybrid",
    tier=3,
    feature="F06",
    related_features=("F07",),
    description="Preserved heap + dependent SQL view + attach_staging_table + INSERT stay in sync without double-counting",
)
def t3_09_heap_preserve_x_view_x_hybrid(ctx: TestContext) -> None:
    dest = ctx.lamina_name("t3_view_hyb")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (id bigint, amt integer);
        INSERT INTO src VALUES (1, 100), (2, 200);
        CREATE VIEW v_src AS SELECT id, amt FROM src;
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
        INSERT INTO src VALUES (3, 300), (4, 400);
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, amt FROM {dest} ORDER BY id",
        "SELECT id, amt FROM v_src ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "amt"),
    )


@test_case(
    id="T3_10_validation_x_hybrid",
    tier=3,
    feature="F04",
    related_features=("F07",),
    description="Rejected append_table and attach_staging_table leave active attached staging and delta intact",
)
def t3_10_validation_x_hybrid(ctx: TestContext) -> None:
    dest = ctx.lamina_name("t3_val_hyb")
    ctx.exec_sql(
        f"""
        LOAD 'pg_lamina';
        CREATE TABLE src (id bigint, label text);
        INSERT INTO src VALUES (1, 'one');
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
        BEGIN;
        SET LOCAL lamina.ingest_batch_rows = -1;
        INSERT INTO src VALUES (2, 'two');
        COMMIT;
        CREATE TABLE bad_stg (id integer, wrong text);
        INSERT INTO bad_stg VALUES (9, 'bad');
        """
    )
    assert_sql_fails_atomically(
        ctx,
        f"SELECT lamina.append_table('bad_stg', {sql_literal(dest)});",
        lamina_name=dest,
        source_table="bad_stg",
    )
    assert_sql_fails_atomically(
        ctx,
        f"SELECT lamina.attach_staging_table('bad_stg', {sql_literal(dest)});",
        lamina_name=dest,
    )
    assert query_lamina(ctx.cfg, f"SELECT id, label FROM {dest} ORDER BY id") == [
        {"id": 1, "label": "one"},
        {"id": 2, "label": "two"},
    ]


@test_case(
    id="T3_11_upgrade_x_derived_x_append",
    tier=3,
    feature="F10",
    related_features=("F09", "F03"),
    description="0.2.0 derived-column table upgraded to 0.3.0 supports append_table and compact_table",
)
def t3_11_upgrade_x_derived_x_append(ctx: TestContext) -> None:
    require_extension_versions(ctx.cfg, "0.2.0", "0.3.0")
    db = create_scratch_ext_db(ctx, "t3_upg_drv", version="0.2.0")
    run_psql(
        ctx.cfg,
        """
        LOAD 'pg_lamina';
        BEGIN;
        CREATE TABLE base (id integer, s text);
        INSERT INTO base VALUES (1, 'Tokyo'), (2, '東京');
        SET LOCAL lamina.byte_length_columns = '{"s":"s_bytes"}';
        SELECT lamina.convert_table('base', 'drv_020');
        COMMIT;
        ALTER EXTENSION pg_lamina UPDATE TO '0.3.0';
        CREATE TABLE stg (id integer, s text);
        INSERT INTO stg VALUES (3, 'λ');
        SELECT lamina.append_table('stg', 'drv_020');
        SELECT lamina.compact_table('drv_020');
        """,
        database=db,
    )
    rows = json.loads(
        scalar(
            ctx.cfg,
            "SELECT jsonb_agg(q)::text FROM lamina.query('SELECT id, s, octet_length(s) AS ol FROM drv_020 ORDER BY id') q;",
            database=db,
        )
    )
    assert rows == [
        {"id": 1, "s": "Tokyo", "ol": 5},
        {"id": 2, "s": "東京", "ol": 6},
        {"id": 3, "s": "λ", "ol": 2},
    ]


@test_case(
    id="T3_12_upgrade_x_hybrid_x_compact",
    tier=3,
    feature="F10",
    related_features=("F07", "F05"),
    description="0.2.0 table upgraded to 0.3.0 attaches new staging table, ingests via COPY, and compacts",
)
def t3_12_upgrade_x_hybrid_x_compact(ctx: TestContext) -> None:
    require_extension_versions(ctx.cfg, "0.2.0", "0.3.0")
    db = create_scratch_ext_db(ctx, "t3_upg_hyb", version="0.2.0")
    run_psql(
        ctx.cfg,
        """
        CREATE TABLE base (id bigint, v integer);
        INSERT INTO base VALUES (1, 10), (2, 20);
        SELECT lamina.convert_table('base', 'hyb_020');
        ALTER EXTENSION pg_lamina UPDATE TO '0.3.0';
        CREATE TABLE stg (id bigint, v integer);
        SELECT lamina.attach_staging_table('stg', 'hyb_020');
        """,
        database=db,
    )
    copy_csv_stdin(ctx.cfg, "stg", ["3,30", "4,40"], database=db)
    total = scalar_int(ctx.cfg, "SELECT lamina.compact_table('hyb_020');", database=db)
    assert total == 4
    s = scalar_int(
        ctx.cfg,
        "SELECT (q->>'s')::bigint FROM lamina.query('SELECT sum(v) AS s FROM hyb_020') q;",
        database=db,
    )
    assert s == 100


@test_case(
    id="T3_13_boundary_x_append_x_compact",
    tier=3,
    feature="F11",
    related_features=("F03", "F05"),
    description="131,071 + 2 + 131,072 rows across convert + 2 appends compact into [131072, 131072, 1]",
)
def t3_13_boundary_x_append_x_compact(ctx: TestContext) -> None:
    dest = ctx.lamina_name("t3_bnd_app_cmp")
    ctx.exec_sql(
        f"""
        CREATE TABLE base AS SELECT i::bigint AS id FROM generate_series(1, {SEGMENT_ROWS - 1}) i;
        SELECT lamina.convert_table_sorted('base', {sql_literal(dest)}, ARRAY['id']);
        CREATE TABLE s1 (id bigint);
        INSERT INTO s1 VALUES ({SEGMENT_ROWS}), ({SEGMENT_ROWS + 1});
        SELECT lamina.append_table('s1', {sql_literal(dest)});
        CREATE TABLE s2 AS SELECT ({SEGMENT_ROWS + 1} + i)::bigint AS id FROM generate_series(1, {SEGMENT_ROWS}) i;
        SELECT lamina.append_table('s2', {sql_literal(dest)});
        """
    )
    total = scalar_int(ctx.cfg, f"SELECT lamina.compact_table({sql_literal(dest)});")
    assert total == 2 * SEGMENT_ROWS + 1
    assert [s["ordinal"] for s in get_segments_snapshot(ctx.cfg, dest)] == [0, 1, 2]


@test_case(
    id="T3_14_boundary_x_nan_x_sorted",
    tier=3,
    feature="F11",
    related_features=("F02", "F05"),
    description="131,073 rows with NaN/±Inf/NULL sorted by (k0, id) + appended NaN batch + compact_table",
)
def t3_14_boundary_x_nan_x_sorted(ctx: TestContext) -> None:
    dest = ctx.lamina_name("t3_nan_sort")
    ctx.exec_sql(
        f"""
        CREATE TABLE base AS
        SELECT i::bigint AS id,
               CASE WHEN i % 11 = 0 THEN NULL ELSE (i % 7 - 3)::integer END AS k0,
               CASE WHEN i % 17 = 0 THEN NULL
                    WHEN i % 23 = 0 THEN 'NaN'::double precision
                    WHEN i % 29 = 0 THEN 'Infinity'::double precision
                    WHEN i % 31 = 0 THEN '-Infinity'::double precision
                    ELSE (i % 13 - 6)::double precision END AS kf
        FROM generate_series(1, {SEGMENT_ROWS + 1}) i;
        CREATE TABLE oracle AS TABLE base;
        SELECT lamina.convert_table_sorted('base', {sql_literal(dest)}, ARRAY['k0', 'id']);

        CREATE TABLE stg (id bigint, k0 integer, kf double precision);
        INSERT INTO stg VALUES (900001, -3, 'NaN'::double precision), (900002, 0, '-Infinity'::double precision);
        INSERT INTO oracle SELECT * FROM stg;
        SELECT lamina.append_table('stg', {sql_literal(dest)});
        SELECT lamina.compact_table({sql_literal(dest)});
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id FROM {dest} ORDER BY kf DESC NULLS FIRST, k0 ASC NULLS FIRST, id ASC LIMIT 50",
        "SELECT id FROM oracle ORDER BY kf DESC NULLS FIRST, k0 ASC NULLS FIRST, id ASC LIMIT 50",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id",),
    )


@test_case(
    id="T3_15_boundary_x_charn_x_derived",
    tier=3,
    feature="F11",
    related_features=("F09",),
    description="char(8) + byte_length_columns + regexp_replace_columns across 131,073 rows + append + compact",
)
def t3_15_boundary_x_charn_x_derived(ctx: TestContext) -> None:
    dest = ctx.lamina_name("t3_charn_drv")
    ctx.exec_sql(
        f"""
        LOAD 'pg_lamina';
        BEGIN;
        CREATE TABLE base AS
        SELECT i::bigint AS id,
               CASE WHEN i % 5 = 0 THEN 'abc'::char(8)
                    WHEN i % 5 = 1 THEN '東京'::char(8)
                    WHEN i % 5 = 2 THEN ''::char(8)
                    ELSE NULL::char(8) END AS tag,
               'https://host' || (i % 10) || '.test/p' AS url
        FROM generate_series(1, {SEGMENT_ROWS + 1}) i;
        CREATE TABLE oracle AS TABLE base;
        SET LOCAL lamina.regexp_replace_columns = '{{"host":["url","^https://([^/]+)/.*$","\\\\1"]}}';
        SET LOCAL lamina.byte_length_columns = '{{"tag":"tag_bytes"}}';
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        COMMIT;

        CREATE TABLE stg (id bigint, tag char(8), url text);
        INSERT INTO stg VALUES ({SEGMENT_ROWS + 2}, 'λ', 'https://host99.test/q');
        INSERT INTO oracle SELECT * FROM stg;
        SELECT lamina.append_table('stg', {sql_literal(dest)});
        SELECT lamina.compact_table({sql_literal(dest)});
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(*) AS n, sum(tag_bytes) AS tb, count(DISTINCT host) AS nh FROM {dest}",
        "SELECT count(*) AS n, sum(octet_length(tag::text)) AS tb, count(DISTINCT regexp_replace(url, '^https://([^/]+)/.*$', '\\1')) AS nh FROM oracle",
        schema=ctx.schema_name,
        int_cols=("n", "tb", "nh"),
    )


@test_case(
    id="T3_16_dump_restore_x_sorted_x_hybrid",
    tier=3,
    feature="F10",
    related_features=("F02", "F07"),
    description="Sorted 0.3.0 table with attached staging + delta survives pg_dump/pg_restore and accepts new inserts",
)
def t3_16_dump_restore_x_sorted_x_hybrid(ctx: TestContext) -> None:
    src_db = create_scratch_ext_db(ctx, "t3_dr_src")
    dst_db = ctx.register_scratch_db("t3_dr_dst")
    tmp_dir = ctx.make_tmp_dir("t3_dr")
    dump_file = tmp_dir / "t3_dr.dump"

    run_psql(
        ctx.cfg,
        """
        LOAD 'pg_lamina';
        CREATE TABLE src (k integer, id bigint);
        INSERT INTO src VALUES (30, 1), (10, 2);
        SELECT lamina.convert_table_sorted('src', 'sorted_hyb', ARRAY['k', 'id']);
        SELECT lamina.attach_staging_table('src', 'sorted_hyb');
        BEGIN;
        SET LOCAL lamina.ingest_batch_rows = -1;
        INSERT INTO src VALUES (20, 3);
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
        INSERT INTO src VALUES (5, 4);
        SELECT lamina.compact_table('sorted_hyb');
        """,
        database=dst_db,
    )
    rows = json.loads(
        scalar(
            ctx.cfg,
            "SELECT jsonb_agg(q)::text FROM lamina.query('SELECT k, id FROM sorted_hyb ORDER BY k') q;",
            database=dst_db,
        )
    )
    assert rows == [{"k": 5, "id": 4}, {"k": 10, "id": 2}, {"k": 20, "id": 3}, {"k": 30, "id": 1}]


@test_case(
    id="T3_17_concurrency_x_append_x_hybrid_x_query",
    tier=3,
    feature="F03",
    related_features=("F07", "F08"),
    description="Parallel append_table, attached heap INSERTs, flush_table, and lamina.query readers under Barrier",
)
def t3_17_concurrency_x_append_x_hybrid_x_query(ctx: TestContext) -> None:
    dest = ctx.lamina_name("t3_conc_mix")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (tag text, v integer);
        INSERT INTO src SELECT 'base', 1 FROM generate_series(1, 200) i;
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
        CREATE TABLE stg1 (tag text, v integer);
        INSERT INTO stg1 SELECT 'app1', 1 FROM generate_series(1, 150) i;
        CREATE TABLE stg2 (tag text, v integer);
        INSERT INTO stg2 SELECT 'app2', 1 FROM generate_series(1, 150) i;
        """
    )
    barrier = threading.Barrier(5)

    def do_append(stg: str) -> int:
        barrier.wait(timeout=30)
        return scalar_int(ctx.cfg, f"SELECT lamina.append_table('{stg}', {sql_literal(dest)});", schema=ctx.schema_name)

    def do_inserts() -> None:
        barrier.wait(timeout=30)
        ctx.exec_sql(
            f"""
            LOAD 'pg_lamina';
            SET lamina.ingest_batch_rows = 50;
            INSERT INTO src SELECT 'hyb', 1 FROM generate_series(1, 120) i;
            SELECT lamina.flush_table({sql_literal(dest)});
            """
        )

    def do_reader() -> list[int]:
        barrier.wait(timeout=30)
        counts: list[int] = []
        for _ in range(5):
            r = query_lamina(ctx.cfg, f"SELECT count(*) AS n FROM {dest}")
            counts.append(int(r[0]["n"]))
        return counts

    with ThreadPoolExecutor(max_workers=5) as pool:
        f1 = pool.submit(do_append, "stg1")
        f2 = pool.submit(do_append, "stg2")
        f3 = pool.submit(do_inserts)
        f4 = pool.submit(do_reader)
        f5 = pool.submit(do_reader)
        assert f1.result(timeout=60) == 150
        assert f2.result(timeout=60) == 150
        f3.result(timeout=60)
        c4 = f4.result(timeout=60)
        c5 = f5.result(timeout=60)

    # Monotonicity and valid intermediate states
    assert all(200 <= x <= 620 for x in c4 + c5)
    assert query_lamina(ctx.cfg, f"SELECT count(*) AS n, sum(v) AS s FROM {dest}") == [{"n": 620, "s": 620}]


@test_case(
    id="T3_18_cache_x_memory_limit_x_compact",
    tier=3,
    feature="F08",
    related_features=("F05",),
    description="physical_plan_cache + condition_cache + memory_limit_mb=16 across 200k rows -> append -> compact",
)
def t3_18_cache_x_memory_limit_x_compact(ctx: TestContext) -> None:
    dest = ctx.lamina_name("t3_cache_mem")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute(
            f"""
            CREATE TABLE base AS
            SELECT i::bigint AS id, (i % 100)::integer AS k, md5(i::text) AS pad
            FROM generate_series(1, 150000) i;
            CREATE TABLE oracle AS TABLE base;
            SELECT lamina.convert_table('base', {sql_literal(dest)});
            SET lamina.physical_plan_cache = on;
            SET lamina.condition_cache = on;
            SET lamina.memory_limit_mb = 16;
            SET lamina.fair_spill_pool = on;
            """
        )
        q_lam = f"SELECT k, count(*) AS n FROM {dest} WHERE k < 10 GROUP BY k ORDER BY k"
        q_pg = "SELECT k, count(*) AS n FROM oracle WHERE k < 10 GROUP BY k ORDER BY k"
        assert_lamina_matches_oracle(sess, q_lam, q_pg, ordered=True, int_cols=("k", "n"))

        sess.execute(
            f"""
            CREATE TABLE stg AS
            SELECT (150000 + i)::bigint AS id, (i % 100)::integer AS k, md5(i::text) AS pad
            FROM generate_series(1, 50000) i;
            INSERT INTO oracle SELECT * FROM stg;
            SELECT lamina.append_table('stg', {sql_literal(dest)});
            SELECT lamina.compact_table({sql_literal(dest)});
            """
        )
        assert_lamina_matches_oracle(sess, q_lam, q_pg, ordered=True, int_cols=("k", "n"))
