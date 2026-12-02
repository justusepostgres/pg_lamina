"""Tier 1 E2E Tests (60 tests): Functional & Contract Baseline across F01-F11."""
from __future__ import annotations

import json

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
from .pg_client import pg_dump, pg_restore, run_psql
from .registry import test_case


# ---------------------------------------------------------------------------
# F01: convert_table Core Conversion & Supported Types (6 tests)
# ---------------------------------------------------------------------------


@test_case(
    id="T1_F01_01_basic_convert_types",
    tier=1,
    feature="F01",
    description="Convert table with all supported scalar types and verify catalog, segments, and full oracle parity",
)
def t1_f01_01_basic_convert_types(ctx: TestContext) -> None:
    dest = ctx.lamina_name("types")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (
            id bigint,
            s smallint,
            i integer,
            d double precision,
            b boolean,
            t text,
            v varchar(32),
            c char(4),
            dt date,
            ts timestamp
        );
        INSERT INTO src VALUES
            (1, -32768, -2147483648, -1.25, true, 'alpha', 'v_one', 'ab', '1969-12-31', '1969-12-31 23:59:59.123456'),
            (2, 32767, 2147483647, 1604.08959, false, 'beta', 'v_two', 'xyzw', '2000-02-29', '2024-06-01 12:30:00'),
            (3, 0, 42, 0.0, true, 'gamma', '', '', '2024-01-15', '2024-01-15 00:00:00.5');
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        """
    )
    meta = get_table_meta(ctx.cfg, dest)
    assert meta is not None and int(meta["row_count"]) == 3, f"Unexpected meta: {meta}"
    segs = get_segments_snapshot(ctx.cfg, dest)
    assert len(segs) == 1 and segs[0]["ordinal"] == 0

    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, s, i, d, b, t, v, c, dt, ts FROM {dest} ORDER BY id",
        "SELECT id, s, i, d, b, t, v, c, dt, ts FROM src ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "s", "i"),
        float_cols=("d",),
        bpchar_cols=("c",),
        timestamp_cols=("ts",),
    )


@test_case(
    id="T1_F01_02_nulls_utf8_quotes",
    tier=1,
    feature="F01",
    description="Convert rows with NULLs, empty strings, multibyte UTF-8, quotes, and newlines",
)
def t1_f01_02_nulls_utf8_quotes(ctx: TestContext) -> None:
    dest = ctx.lamina_name("utf8")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (id bigint, label text, val double precision, flag boolean);
        INSERT INTO src VALUES
            (1, NULL, NULL, NULL),
            (2, '', 0.0, false),
            (3, '世界-東京-λ', 3.5, true),
            (4, E'quoted '' text\\nline2', -9.75, false);
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, label, val, flag FROM {dest} ORDER BY id",
        "SELECT id, label, val, flag FROM src ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id",),
        float_cols=("val",),
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(*) AS n FROM {dest} WHERE label IS NULL",
        "SELECT count(*) AS n FROM src WHERE label IS NULL",
        schema=ctx.schema_name,
        int_cols=("n",),
    )


@test_case(
    id="T1_F01_03_quoted_identifiers",
    tier=1,
    feature="F01",
    description="Convert table and columns with spaces, dots, single quotes, and embedded double quotes",
)
def t1_f01_03_quoted_identifiers(ctx: TestContext) -> None:
    dest = ctx.lamina_name("quoted_dest")
    ctx.exec_sql(
        f"""
        CREATE TABLE "odd table" ("a'b" text, "x""y" bigint, "dot.col" integer);
        INSERT INTO "odd table" VALUES ('safe', 9, 1), ('other', NULL, 2);
        SELECT lamina.convert_table('"odd table"', {sql_literal(dest)});
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f'SELECT "a\'b", "x""y", "dot.col" FROM {dest} ORDER BY "dot.col"',
        'SELECT "a\'b", "x""y", "dot.col" FROM "odd table" ORDER BY "dot.col"',
        schema=ctx.schema_name,
        ordered=True,
        int_cols=('x"y', "dot.col"),
    )


@test_case(
    id="T1_F01_04_add_column_default_deform",
    tier=1,
    feature="F01",
    description="Convert heap table after ALTER TABLE ADD COLUMN ... DEFAULT (missing tuple attributes)",
)
def t1_f01_04_add_column_default_deform(ctx: TestContext) -> None:
    dest = ctx.lamina_name("deform")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (id bigint, label text);
        INSERT INTO src VALUES (1, 'old_a'), (2, NULL);
        ALTER TABLE src ADD COLUMN score integer NOT NULL DEFAULT 91;
        ALTER TABLE src ADD COLUMN tag text DEFAULT 'legacy';
        INSERT INTO src VALUES (3, 'new_c', 7, 'fresh');
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, label, score, tag FROM {dest} ORDER BY id",
        "SELECT id, label, score, tag FROM src ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "score"),
    )


@test_case(
    id="T1_F01_05_unsupported_types_rejected",
    tier=1,
    feature="F01",
    description="Reject numeric and +/-infinity date/timestamp cleanly without leaving catalog artifacts",
)
def t1_f01_05_unsupported_types_rejected(ctx: TestContext) -> None:
    ctx.exec_sql(
        """
        CREATE TABLE bad_num (id integer, amt numeric);
        INSERT INTO bad_num VALUES (1, 123.45);
        CREATE TABLE bad_inf_dt (id integer, dt date);
        INSERT INTO bad_inf_dt VALUES (1, 'infinity'::date);
        CREATE TABLE bad_inf_ts (id integer, ts timestamp);
        INSERT INTO bad_inf_ts VALUES (1, '-infinity'::timestamp);
        """
    )
    for tbl, short in (
        ("bad_num", "rej_num"),
        ("bad_inf_dt", "rej_dt"),
        ("bad_inf_ts", "rej_ts"),
    ):
        dest = ctx.lamina_name(short)
        assert_sql_fails_atomically(
            ctx,
            f"SELECT lamina.convert_table('{tbl}', {sql_literal(dest)});",
            lamina_name=dest,
            source_table=tbl,
        )


@test_case(
    id="T1_F01_06_convert_tx_rollback",
    tier=1,
    feature="F01",
    description="ROLLBACK after convert_table leaves lamina.tables, lamina.segments, and source unchanged",
)
def t1_f01_06_convert_tx_rollback(ctx: TestContext) -> None:
    dest = ctx.lamina_name("rb_convert")
    ctx.exec_sql("CREATE TABLE src (id bigint, label text); INSERT INTO src VALUES (42, 'keep');")
    with ctx.open_session() as sess:
        sess.execute("BEGIN;")
        sess.execute(f"SELECT lamina.convert_table('src', {sql_literal(dest)});")
        assert scalar_int(sess, f"SELECT count(*) FROM lamina.tables WHERE name = {sql_literal(dest)};") == 1
        sess.execute("ROLLBACK;")
    assert get_table_meta(ctx.cfg, dest) is None
    assert scalar_int(ctx.cfg, "SELECT count(*) FROM src;", schema=ctx.schema_name) == 1


# ---------------------------------------------------------------------------
# F02: convert_table_sorted & Stored Ordering (use_file_ordering) (5 tests)
# ---------------------------------------------------------------------------


@test_case(
    id="T1_F02_01_single_sort_key",
    tier=1,
    feature="F02",
    description="convert_table_sorted orders scrambled input and eliminates SortExec in EXPLAIN",
)
def t1_f02_01_single_sort_key(ctx: TestContext) -> None:
    dest = ctx.lamina_name("sorted1")
    ctx.exec_sql(
        f"""
        CREATE TABLE src AS
        SELECT i::bigint AS id, ((i * 7919) % 500)::integer AS k, md5(i::text) AS label
        FROM generate_series(1, 2000) i;
        SELECT lamina.convert_table_sorted('src', {sql_literal(dest)}, ARRAY['k']);
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, k, label FROM {dest} ORDER BY k ASC NULLS LAST, id ASC LIMIT 100",
        "SELECT id, k, label FROM src ORDER BY k ASC NULLS LAST, id ASC LIMIT 100",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "k"),
    )
    assert_explain_no_sort(
        ctx.cfg,
        f"SELECT k, label FROM {dest} ORDER BY k ASC NULLS LAST LIMIT 25",
    )


@test_case(
    id="T1_F02_02_multi_sort_keys_collate_c",
    tier=1,
    feature="F02",
    description="Multi-key sort enforces NULLS LAST and binary COLLATE C ordering for text",
)
def t1_f02_02_multi_sort_keys_collate_c(ctx: TestContext) -> None:
    dest = ctx.lamina_name("sorted_collate")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (k integer, label text, id bigint);
        INSERT INTO src VALUES
            (1, '世界', 1), (1, 'A', 2), (1, 'a', 3), (1, '', 4),
            (1, NULL, 5), (1, 'é', 6), (1, 'z', 7), (NULL, 'top', 8), (0, 'zero', 9);
        SELECT lamina.convert_table_sorted('src', {sql_literal(dest)}, ARRAY['k', 'label']);
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT k, label, id FROM {dest} ORDER BY k ASC NULLS LAST, label ASC NULLS LAST, id ASC",
        'SELECT k, label, id FROM src ORDER BY k ASC NULLS LAST, label COLLATE "C" ASC NULLS LAST, id ASC',
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("k", "id"),
    )


@test_case(
    id="T1_F02_03_sort_keys_persisted_in_catalog",
    tier=1,
    feature="F02",
    description="lamina.tables.sort_keys persists the exact sort_keys array passed to convert_table_sorted",
)
def t1_f02_03_sort_keys_persisted_in_catalog(ctx: TestContext) -> None:
    dest = ctx.lamina_name("persisted_sk")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (id bigint, k integer, label text);
        INSERT INTO src VALUES (1, 10, 'b'), (2, 5, 'a');
        SELECT lamina.convert_table_sorted('src', {sql_literal(dest)}, ARRAY['k', 'label']);
        """
    )
    meta = get_table_meta(ctx.cfg, dest)
    assert meta is not None
    assert meta["sort_keys"] == ["k", "label"], f"Expected sort_keys ['k', 'label'], got {meta}"


@test_case(
    id="T1_F02_04_use_file_ordering_toggle",
    tier=1,
    feature="F02",
    description="Toggling lamina.use_file_ordering on/off/on returns identical results",
)
def t1_f02_04_use_file_ordering_toggle(ctx: TestContext) -> None:
    dest = ctx.lamina_name("ufo_toggle")
    ctx.exec_sql(
        f"""
        CREATE TABLE src AS
        SELECT i::bigint AS id, ((i * 37) % 100)::integer AS k
        FROM generate_series(1, 5000) i;
        SELECT lamina.convert_table_sorted('src', {sql_literal(dest)}, ARRAY['k']);
        """
    )
    q_lam = f"SELECT k, id FROM {dest} WHERE k >= 50 ORDER BY k DESC NULLS LAST, id ASC LIMIT 50"
    q_pg = "SELECT k, id FROM src WHERE k >= 50 ORDER BY k DESC NULLS LAST, id ASC LIMIT 50"
    expected = query_pg_oracle(ctx.cfg, q_pg, schema=ctx.schema_name)

    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        for val in ("on", "off", "on"):
            sess.execute(f"SET lamina.use_file_ordering = {val};")
            actual = query_lamina(sess, q_lam)
            compare_results(actual, expected, ordered=True, int_cols=("k", "id"), context=f"ufo={val}")


@test_case(
    id="T1_F02_05_invalid_sort_keys_rejected",
    tier=1,
    feature="F02",
    description="Reject missing, duplicate, NULL, empty, and float sort_keys atomically",
)
def t1_f02_05_invalid_sort_keys_rejected(ctx: TestContext) -> None:
    ctx.exec_sql("CREATE TABLE src (id bigint, f double precision); INSERT INTO src VALUES (1, 1.5);")
    bad_cases = [
        "ARRAY['missing']",
        "ARRAY['id', 'id']",
        "ARRAY['id', NULL]",
        "ARRAY['f', 'id']",
        "ARRAY[]::text[]",
    ]
    for idx, arr_expr in enumerate(bad_cases):
        dest = ctx.lamina_name(f"bad_sk_{idx}")
        assert_sql_fails_atomically(
            ctx,
            f"SELECT lamina.convert_table_sorted('src', {sql_literal(dest)}, {arr_expr});",
            lamina_name=dest,
            source_table="src",
        )


# ---------------------------------------------------------------------------
# F03: append_table Core, Cleanup (drop/truncate/keep) & FOR UPDATE (6 tests)
# ---------------------------------------------------------------------------


@test_case(
    id="T1_F03_01_append_cleanup_drop",
    tier=1,
    feature="F03",
    description="append_table default cleanup drops staging table, increments row_count, writes max_ordinal + 1",
)
def t1_f03_01_append_cleanup_drop(ctx: TestContext) -> None:
    dest = ctx.lamina_name("app_drop")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id bigint, grp text, v integer);
        INSERT INTO base SELECT i, 'g' || (i % 3), i * 2 FROM generate_series(1, 50) i;
        CREATE TABLE oracle AS TABLE base;
        SELECT lamina.convert_table('base', {sql_literal(dest)});

        CREATE TABLE stage (id bigint, grp text, v integer);
        INSERT INTO stage SELECT i, 'g' || (i % 3), i * 2 FROM generate_series(51, 80) i;
        INSERT INTO oracle SELECT * FROM stage;
        """
    )
    appended = scalar_int(
        ctx.cfg,
        f"SELECT lamina.append_table('stage', {sql_literal(dest)});",
        schema=ctx.schema_name,
    )
    assert appended == 30
    assert scalar(ctx.cfg, "SELECT (to_regclass('stage') IS NULL)::text;", schema=ctx.schema_name) == "true"
    meta = get_table_meta(ctx.cfg, dest)
    assert meta is not None and int(meta["row_count"]) == 80
    segs = get_segments_snapshot(ctx.cfg, dest)
    assert [s["ordinal"] for s in segs] == [0, 1]
    verify_standard_aggregates(ctx.cfg, dest, "oracle", schema=ctx.schema_name)


@test_case(
    id="T1_F03_02_append_cleanup_truncate",
    tier=1,
    feature="F03",
    description="append_table with cleanup='TRUNCATE' empties staging table while keeping relation",
)
def t1_f03_02_append_cleanup_truncate(ctx: TestContext) -> None:
    dest = ctx.lamina_name("app_trunc")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id bigint, grp text, v integer);
        INSERT INTO base VALUES (1, 'a', 10), (2, 'b', 20);
        CREATE TABLE oracle AS TABLE base;
        SELECT lamina.convert_table('base', {sql_literal(dest)});

        CREATE TABLE stage (id bigint, grp text, v integer);
        INSERT INTO stage VALUES (3, 'a', 30), (4, 'c', 40);
        INSERT INTO oracle SELECT * FROM stage;
        """
    )
    appended = scalar_int(
        ctx.cfg,
        f"SELECT lamina.append_table('stage', {sql_literal(dest)}, 'TRUNCATE');",
        schema=ctx.schema_name,
    )
    assert appended == 2
    assert scalar(ctx.cfg, "SELECT (to_regclass('stage') IS NOT NULL)::text;", schema=ctx.schema_name) == "true"
    assert scalar_int(ctx.cfg, "SELECT count(*) FROM stage;", schema=ctx.schema_name) == 0
    verify_standard_aggregates(ctx.cfg, dest, "oracle", schema=ctx.schema_name)


@test_case(
    id="T1_F03_03_append_cleanup_keep",
    tier=1,
    feature="F03",
    description="append_table with cleanup='Keep' preserves staging table and its rows",
)
def t1_f03_03_append_cleanup_keep(ctx: TestContext) -> None:
    dest = ctx.lamina_name("app_keep")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id bigint, grp text, v integer);
        INSERT INTO base VALUES (1, 'a', 5);
        CREATE TABLE oracle AS TABLE base;
        SELECT lamina.convert_table('base', {sql_literal(dest)});

        CREATE TABLE stage (id bigint, grp text, v integer);
        INSERT INTO stage VALUES (2, 'b', 15), (3, 'a', 25);
        INSERT INTO oracle SELECT * FROM stage;
        """
    )
    appended = scalar_int(
        ctx.cfg,
        f"SELECT lamina.append_table('stage', {sql_literal(dest)}, 'Keep');",
        schema=ctx.schema_name,
    )
    assert appended == 2
    assert scalar_int(ctx.cfg, "SELECT count(*) FROM stage;", schema=ctx.schema_name) == 2
    verify_standard_aggregates(ctx.cfg, dest, "oracle", schema=ctx.schema_name)


@test_case(
    id="T1_F03_04_append_inherits_sort_keys",
    tier=1,
    feature="F03",
    description="append_table automatically sorts newly appended rows using stored sort_keys",
)
def t1_f03_04_append_inherits_sort_keys(ctx: TestContext) -> None:
    dest = ctx.lamina_name("app_sort")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id bigint, k integer, label text);
        INSERT INTO base VALUES (1, 30, 'c'), (2, 10, 'a');
        CREATE TABLE oracle AS TABLE base;
        SELECT lamina.convert_table_sorted('base', {sql_literal(dest)}, ARRAY['k', 'label']);

        CREATE TABLE stage (id bigint, k integer, label text);
        INSERT INTO stage VALUES (3, 25, 'z'), (4, 5, 'b'), (5, 25, 'a');
        INSERT INTO oracle SELECT * FROM stage;
        SELECT lamina.append_table('stage', {sql_literal(dest)}, 'drop');
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, k, label FROM {dest} ORDER BY k ASC NULLS LAST, label ASC NULLS LAST, id ASC",
        'SELECT id, k, label FROM oracle ORDER BY k ASC NULLS LAST, label COLLATE "C" ASC NULLS LAST, id ASC',
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "k"),
    )


@test_case(
    id="T1_F03_05_append_inherits_writer_config",
    tier=1,
    feature="F03",
    description="append_table inherits stored writer config (lz4 compression) after session RESET",
)
def t1_f03_05_append_inherits_writer_config(ctx: TestContext) -> None:
    dest = ctx.lamina_name("app_cfg")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute("SET lamina.storage_compression = 'lz4';")
        sess.execute(
            f"""
            CREATE TABLE base (id bigint, label text);
            INSERT INTO base VALUES (1, 'one'), (2, 'two');
            CREATE TABLE oracle AS TABLE base;
            SELECT lamina.convert_table('base', {sql_literal(dest)});
            """
        )
        sess.execute("RESET lamina.storage_compression;")
        sess.execute(
            f"""
            CREATE TABLE stage (id bigint, label text);
            INSERT INTO stage VALUES (3, 'three'), (4, NULL);
            INSERT INTO oracle SELECT * FROM stage;
            SELECT lamina.append_table('stage', {sql_literal(dest)});
            """
        )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, label FROM {dest} ORDER BY id",
        "SELECT id, label FROM oracle ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id",),
    )


@test_case(
    id="T1_F03_06_append_zero_row_edge",
    tier=1,
    feature="F03",
    description="append_table handles 0-row staging into non-empty dest and non-empty staging into 0-row dest",
)
def t1_f03_06_append_zero_row_edge(ctx: TestContext) -> None:
    d_nonempty = ctx.lamina_name("zero_stage")
    d_empty = ctx.lamina_name("zero_base")
    ctx.exec_sql(
        f"""
        CREATE TABLE b1 (id bigint, v integer);
        INSERT INTO b1 VALUES (1, 10), (2, 20);
        SELECT lamina.convert_table('b1', {sql_literal(d_nonempty)});
        CREATE TABLE s_empty (id bigint, v integer);

        CREATE TABLE b_empty (id bigint, v integer);
        SELECT lamina.convert_table('b_empty', {sql_literal(d_empty)});
        CREATE TABLE s_nonempty (id bigint, v integer);
        INSERT INTO s_nonempty VALUES (10, 100), (11, 200);
        """
    )
    c1 = scalar_int(ctx.cfg, f"SELECT lamina.append_table('s_empty', {sql_literal(d_nonempty)});", schema=ctx.schema_name)
    c2 = scalar_int(ctx.cfg, f"SELECT lamina.append_table('s_nonempty', {sql_literal(d_empty)});", schema=ctx.schema_name)
    assert c1 == 0
    assert c2 == 2
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, v FROM {d_nonempty} ORDER BY id",
        "SELECT id, v FROM b1 ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "v"),
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, v FROM {d_empty} ORDER BY id",
        "SELECT id, v FROM (VALUES (10::bigint, 100::integer), (11::bigint, 200::integer)) AS t(id, v) ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "v"),
    )


# ---------------------------------------------------------------------------
# F04: append_table Schema Validation & Error Atomicity (5 tests)
# ---------------------------------------------------------------------------


@test_case(
    id="T1_F04_01_reject_col_count_mismatch",
    tier=1,
    feature="F04",
    description="append_table rejects staging tables with extra or missing columns",
)
def t1_f04_01_reject_col_count_mismatch(ctx: TestContext) -> None:
    dest = ctx.lamina_name("mismatch_cnt")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id bigint, label text);
        INSERT INTO base VALUES (1, 'a');
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        CREATE TABLE extra_col (id bigint, label text, extra integer);
        INSERT INTO extra_col VALUES (2, 'b', 9);
        CREATE TABLE fewer_col (id bigint);
        INSERT INTO fewer_col VALUES (3);
        """
    )
    assert_sql_fails_atomically(
        ctx,
        f"SELECT lamina.append_table('extra_col', {sql_literal(dest)});",
        lamina_name=dest,
        source_table="extra_col",
    )
    assert_sql_fails_atomically(
        ctx,
        f"SELECT lamina.append_table('fewer_col', {sql_literal(dest)});",
        lamina_name=dest,
        source_table="fewer_col",
    )


@test_case(
    id="T1_F04_02_reject_col_name_and_order",
    tier=1,
    feature="F04",
    description="append_table rejects renamed columns and swapped column positions",
)
def t1_f04_02_reject_col_name_and_order(ctx: TestContext) -> None:
    dest = ctx.lamina_name("mismatch_name")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id bigint, label text);
        INSERT INTO base VALUES (1, 'a');
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        CREATE TABLE renamed_col (id bigint, title text);
        INSERT INTO renamed_col VALUES (2, 'b');
        CREATE TABLE swapped_col (label text, id bigint);
        INSERT INTO swapped_col VALUES ('c', 3);
        """
    )
    assert_sql_fails_atomically(
        ctx,
        f"SELECT lamina.append_table('renamed_col', {sql_literal(dest)});",
        lamina_name=dest,
        source_table="renamed_col",
    )
    assert_sql_fails_atomically(
        ctx,
        f"SELECT lamina.append_table('swapped_col', {sql_literal(dest)});",
        lamina_name=dest,
        source_table="swapped_col",
    )


@test_case(
    id="T1_F04_03_reject_col_type_mismatch",
    tier=1,
    feature="F04",
    description="append_table rejects integer vs bigint and text vs integer type mismatches",
)
def t1_f04_03_reject_col_type_mismatch(ctx: TestContext) -> None:
    dest = ctx.lamina_name("mismatch_type")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id bigint, label text);
        INSERT INTO base VALUES (1, 'a');
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        CREATE TABLE int_instead_of_bigint (id integer, label text);
        INSERT INTO int_instead_of_bigint VALUES (2, 'b');
        CREATE TABLE int_instead_of_text (id bigint, label integer);
        INSERT INTO int_instead_of_text VALUES (3, 99);
        """
    )
    assert_sql_fails_atomically(
        ctx,
        f"SELECT lamina.append_table('int_instead_of_bigint', {sql_literal(dest)});",
        lamina_name=dest,
        source_table="int_instead_of_bigint",
    )
    assert_sql_fails_atomically(
        ctx,
        f"SELECT lamina.append_table('int_instead_of_text', {sql_literal(dest)});",
        lamina_name=dest,
        source_table="int_instead_of_text",
    )


@test_case(
    id="T1_F04_04_reject_dropped_col_and_bad_args",
    tier=1,
    feature="F04",
    description="append_table rejects table with dropped column, unknown destination, and invalid cleanup",
)
def t1_f04_04_reject_dropped_col_and_bad_args(ctx: TestContext) -> None:
    dest = ctx.lamina_name("mismatch_drop")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id bigint, label text);
        INSERT INTO base VALUES (1, 'a');
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        CREATE TABLE good_src (id bigint, label text);
        INSERT INTO good_src VALUES (3, 'c');
        CREATE TABLE dropped_mismatch (id bigint, label text, extra text);
        ALTER TABLE dropped_mismatch DROP COLUMN label;
        INSERT INTO dropped_mismatch VALUES (2, 'x');
        """
    )
    assert_sql_fails_atomically(
        ctx,
        f"SELECT lamina.append_table('dropped_mismatch', {sql_literal(dest)});",
        lamina_name=dest,
        source_table="dropped_mismatch",
    )
    assert_sql_fails_atomically(
        ctx,
        f"SELECT lamina.append_table('good_src', {sql_literal(ctx.lamina_name('missing_dest'))});",
        lamina_name=dest,
        source_table="good_src",
    )
    assert_sql_fails_atomically(
        ctx,
        f"SELECT lamina.append_table('good_src', {sql_literal(dest)}, 'destroy');",
        lamina_name=dest,
        source_table="good_src",
    )


@test_case(
    id="T1_F04_05_tx_atomicity_on_failure",
    tier=1,
    feature="F04",
    description="Rejected append_table leaves row_count, lamina.segments, and staging table intact",
)
def t1_f04_05_tx_atomicity_on_failure(ctx: TestContext) -> None:
    dest = ctx.lamina_name("atomicity")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id bigint, v integer);
        INSERT INTO base VALUES (1, 10), (2, 20);
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        CREATE TABLE bad_stage (id bigint, v text);
        INSERT INTO bad_stage VALUES (3, 'oops');
        """
    )
    assert_sql_fails_atomically(
        ctx,
        f"SELECT lamina.append_table('bad_stage', {sql_literal(dest)}, 'drop');",
        lamina_name=dest,
        source_table="bad_stage",
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, v FROM {dest} ORDER BY id",
        "SELECT id, v FROM base ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "v"),
    )


# ---------------------------------------------------------------------------
# F05: compact_table Global Sort, 131,072 Merge & Summary Rebuild (6 tests)
# ---------------------------------------------------------------------------


@test_case(
    id="T1_F05_01_compact_merges_small_segments",
    tier=1,
    feature="F05",
    description="compact_table merges 6 small segments (600 rows) into 1 segment with ordinal=0",
)
def t1_f05_01_compact_merges_small_segments(ctx: TestContext) -> None:
    dest = ctx.lamina_name("cmp_small")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id bigint, grp text, v integer);
        INSERT INTO base SELECT i, 'g' || (i % 5), i FROM generate_series(1, 100) i;
        CREATE TABLE oracle AS TABLE base;
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        """
    )
    for batch in range(1, 6):
        lo = batch * 100 + 1
        hi = (batch + 1) * 100
        ctx.exec_sql(
            f"""
            CREATE TABLE stg (id bigint, grp text, v integer);
            INSERT INTO stg SELECT i, 'g' || (i % 5), i FROM generate_series({lo}, {hi}) i;
            INSERT INTO oracle SELECT * FROM stg;
            SELECT lamina.append_table('stg', {sql_literal(dest)});
            """
        )
    assert len(get_segments_snapshot(ctx.cfg, dest)) == 6
    total = scalar_int(ctx.cfg, f"SELECT lamina.compact_table({sql_literal(dest)});")
    assert total == 600
    segs = get_segments_snapshot(ctx.cfg, dest)
    assert [s["ordinal"] for s in segs] == [0], f"Expected 1 compacted segment, got {segs}"
    verify_standard_aggregates(ctx.cfg, dest, "oracle", schema=ctx.schema_name)


@test_case(
    id="T1_F05_02_compact_global_sort_overlapping",
    tier=1,
    feature="F05",
    description="compact_table merges overlapping sort ranges across 131,072-row boundary into global sort order",
)
def t1_f05_02_compact_global_sort_overlapping(ctx: TestContext) -> None:
    dest = ctx.lamina_name("cmp_overlap")
    ctx.exec_sql(
        f"""
        CREATE TABLE base AS
        SELECT i::bigint AS id, (i * 2)::integer AS k, md5(i::text) AS label
        FROM generate_series(1, 80000) i;
        CREATE TABLE oracle AS TABLE base;
        SELECT lamina.convert_table_sorted('base', {sql_literal(dest)}, ARRAY['k']);

        CREATE TABLE stg AS
        SELECT (100000 + i)::bigint AS id, (i * 2 - 1)::integer AS k, md5((100000 + i)::text) AS label
        FROM generate_series(1, 70000) i;
        INSERT INTO oracle SELECT * FROM stg;
        SELECT lamina.append_table('stg', {sql_literal(dest)});
        """
    )
    total = scalar_int(ctx.cfg, f"SELECT lamina.compact_table({sql_literal(dest)});")
    assert total == 150000
    segs = get_segments_snapshot(ctx.cfg, dest)
    assert [s["ordinal"] for s in segs] == [0, 1]
    assert_explain_no_sort(
        ctx.cfg,
        f"SELECT k, id FROM {dest} ORDER BY k ASC NULLS LAST LIMIT 50",
        expect_merge=True,
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT k, id, label FROM {dest} ORDER BY k ASC NULLS LAST, id ASC LIMIT 200 OFFSET 79900",
        "SELECT k, id, label FROM oracle ORDER BY k ASC NULLS LAST, id ASC LIMIT 200 OFFSET 79900",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("k", "id"),
    )


@test_case(
    id="T1_F05_03_compact_rebuilds_fqc2_ifn1_lamstr01",
    tier=1,
    feature="F05",
    description="compact_table rebuilds FQC2, IFN1, and LAMSTR01 summaries after append degradation",
)
def t1_f05_03_compact_rebuilds_fqc2_ifn1_lamstr01(ctx: TestContext) -> None:
    dest = ctx.lamina_name("cmp_summaries")
    ctx.exec_sql(
        f"""
        LOAD 'pg_lamina';
        BEGIN;
        SET LOCAL lamina.frequency_column = 'word';
        SET LOCAL lamina.distinct_column = 'word';
        SET LOCAL lamina.integer_frequency_column = 'u';
        CREATE TABLE base AS
        SELECT (i % 5)::bigint AS u,
               CASE WHEN i % 7 = 0 THEN '' ELSE 'w' || (i % 4) END AS word
        FROM generate_series(1, 2000) i;
        CREATE TABLE oracle AS TABLE base;
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        COMMIT;

        CREATE TABLE stg AS
        SELECT (i % 6)::bigint AS u,
               CASE WHEN i % 3 = 0 THEN 'hot_new' ELSE 'w' || (i % 4) END AS word
        FROM generate_series(1, 1500) i;
        INSERT INTO oracle SELECT * FROM stg;
        SELECT lamina.append_table('stg', {sql_literal(dest)});
        """
    )
    # Compact rebuilds fresh global summaries
    assert scalar_int(ctx.cfg, f"SELECT lamina.compact_table({sql_literal(dest)});") == 3500

    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute("SET lamina.frequency_summary = on;")
        sess.execute("SET lamina.sealed_distinct = on;")

        p_fqc = profile_lamina(
            sess,
            f"SELECT word, count(*) AS n FROM {dest} WHERE word <> '' GROUP BY word ORDER BY n DESC, word LIMIT 2",
        )
        assert p_fqc.get("exact_top_count", {}).get("strategy") == "frequency_summary", p_fqc
        exp_fqc = query_pg_oracle(
            sess,
            'SELECT word, count(*) AS n FROM oracle WHERE word <> \'\' GROUP BY word ORDER BY n DESC, word COLLATE "C" LIMIT 2',
        )
        compare_results(p_fqc["rows"], exp_fqc, ordered=True, int_cols=("n",), context="rebuilt_fqc2")

        p_ifn = profile_lamina(sess, f"SELECT count(*) AS n FROM {dest} WHERE u = 1")
        assert p_ifn.get("exact_top_count", {}).get("strategy") == "integer_frequency_filtered_count", p_ifn
        exp_ifn = query_pg_oracle(sess, "SELECT count(*) AS n FROM oracle WHERE u = 1")
        compare_results(p_ifn["rows"], exp_ifn, ordered=True, int_cols=("n",), context="rebuilt_ifn1")

        p_sd = profile_lamina(sess, f"SELECT count(DISTINCT word) AS n FROM {dest}")
        assert p_sd.get("cache_usage", {}).get("sealed_distinct") is True, p_sd
        exp_sd = query_pg_oracle(sess, "SELECT count(DISTINCT word) AS n FROM oracle")
        compare_results(p_sd["rows"], exp_sd, ordered=True, int_cols=("n",), context="rebuilt_lamstr01")


@test_case(
    id="T1_F05_04_compact_empty_table",
    tier=1,
    feature="F05",
    description="compact_table on a 0-row table returns 0 and maintains valid empty segment",
)
def t1_f05_04_compact_empty_table(ctx: TestContext) -> None:
    dest = ctx.lamina_name("cmp_empty")
    ctx.exec_sql(
        f"""
        CREATE TABLE empty_src (id bigint, label text);
        SELECT lamina.convert_table('empty_src', {sql_literal(dest)});
        """
    )
    assert scalar_int(ctx.cfg, f"SELECT lamina.compact_table({sql_literal(dest)});") == 0
    segs = get_segments_snapshot(ctx.cfg, dest)
    assert len(segs) == 1 and segs[0]["ordinal"] == 0
    assert query_lamina(ctx.cfg, f"SELECT count(*) AS n FROM {dest}") == [{"n": 0}]


@test_case(
    id="T1_F05_05_compact_flushes_pending_delta",
    tier=1,
    feature="F05",
    description="compact_table flushes pending hybrid delta rows and merges without duplicates",
)
def t1_f05_05_compact_flushes_pending_delta(ctx: TestContext) -> None:
    dest = ctx.lamina_name("cmp_delta")
    ctx.exec_sql(
        f"""
        LOAD 'pg_lamina';
        CREATE TABLE src (id bigint, grp text, v integer);
        INSERT INTO src VALUES (1, 'a', 10), (2, 'b', 20);
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
        BEGIN;
        SET LOCAL lamina.ingest_batch_rows = -1;
        INSERT INTO src VALUES (3, 'a', 30), (4, 'c', 40), (5, 'b', 50);
        COMMIT;
        """
    )
    total = scalar_int(ctx.cfg, f"SELECT lamina.compact_table({sql_literal(dest)});")
    assert total == 5
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, grp, v FROM {dest} ORDER BY id",
        "SELECT id, grp, v FROM src ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "v"),
    )


@test_case(
    id="T1_F05_06_compact_tx_rollback",
    tier=1,
    feature="F05",
    description="ROLLBACK after compact_table restores prior segments and query results",
)
def t1_f05_06_compact_tx_rollback(ctx: TestContext) -> None:
    dest = ctx.lamina_name("cmp_rb")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id bigint, v integer);
        INSERT INTO base VALUES (1, 10);
        SELECT lamina.convert_table('base', {sql_literal(dest)});
        CREATE TABLE stg (id bigint, v integer);
        INSERT INTO stg VALUES (2, 20);
        SELECT lamina.append_table('stg', {sql_literal(dest)});
        """
    )
    before_segs = get_segments_snapshot(ctx.cfg, dest)
    assert len(before_segs) == 2

    with ctx.open_session() as sess:
        sess.execute("BEGIN;")
        sess.execute(f"SELECT lamina.compact_table({sql_literal(dest)});")
        assert len(get_segments_snapshot(sess, dest)) == 1
        sess.execute("ROLLBACK;")

    after_segs = get_segments_snapshot(ctx.cfg, dest)
    assert after_segs == before_segs
    assert query_lamina(ctx.cfg, f"SELECT count(*) AS n, sum(v) AS s FROM {dest}") == [{"n": 2, "s": 30}]


# ---------------------------------------------------------------------------
# F06: Heap Table Preservation on Conversion (5 tests)
# ---------------------------------------------------------------------------


@test_case(
    id="T1_F06_01_convert_preserves_heap",
    tier=1,
    feature="F06",
    description="convert_table preserves the original heap table and all its rows",
)
def t1_f06_01_convert_preserves_heap(ctx: TestContext) -> None:
    dest = ctx.lamina_name("keep_heap")
    ctx.exec_sql(
        f"""
        CREATE TABLE orig_heap (id bigint, label text);
        INSERT INTO orig_heap VALUES (1, 'one'), (2, 'two'), (3, NULL);
        SELECT lamina.convert_table('orig_heap', {sql_literal(dest)});
        """
    )
    assert scalar(ctx.cfg, "SELECT (to_regclass('orig_heap') IS NOT NULL)::text;", schema=ctx.schema_name) == "true"
    assert scalar_int(ctx.cfg, "SELECT count(*) FROM orig_heap;", schema=ctx.schema_name) == 3
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, label FROM {dest} ORDER BY id",
        "SELECT id, label FROM orig_heap ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id",),
    )


@test_case(
    id="T1_F06_02_convert_sorted_preserves_heap",
    tier=1,
    feature="F06",
    description="convert_table_sorted preserves the original heap table and all its rows",
)
def t1_f06_02_convert_sorted_preserves_heap(ctx: TestContext) -> None:
    dest = ctx.lamina_name("keep_sorted_heap")
    ctx.exec_sql(
        f"""
        CREATE TABLE orig_sorted (id bigint, k integer);
        INSERT INTO orig_sorted VALUES (1, 90), (2, 10), (3, 50);
        SELECT lamina.convert_table_sorted('orig_sorted', {sql_literal(dest)}, ARRAY['k']);
        """
    )
    assert scalar(ctx.cfg, "SELECT (to_regclass('orig_sorted') IS NOT NULL)::text;", schema=ctx.schema_name) == "true"
    assert scalar_int(ctx.cfg, "SELECT count(*) FROM orig_sorted;", schema=ctx.schema_name) == 3


@test_case(
    id="T1_F06_03_no_double_count_preconversion",
    tier=1,
    feature="F06",
    description="Attaching staging table after conversion never double-counts pre-conversion heap rows",
)
def t1_f06_03_no_double_count_preconversion(ctx: TestContext) -> None:
    dest = ctx.lamina_name("no_double")
    ctx.exec_sql(
        f"""
        CREATE TABLE orig (id bigint, v integer);
        INSERT INTO orig SELECT i, i * 10 FROM generate_series(1, 25) i;
        SELECT lamina.convert_table('orig', {sql_literal(dest)});
        SELECT lamina.attach_staging_table('orig', {sql_literal(dest)});
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(*) AS n, sum(v) AS s FROM {dest}",
        "SELECT count(*) AS n, sum(v) AS s FROM orig",
        schema=ctx.schema_name,
        int_cols=("n", "s"),
    )


@test_case(
    id="T1_F06_04_dependent_view_survives",
    tier=1,
    feature="F06",
    description="Dependent SQL VIEW on source heap does not block conversion and stays queryable",
)
def t1_f06_04_dependent_view_survives(ctx: TestContext) -> None:
    dest = ctx.lamina_name("dep_view_ok")
    ctx.exec_sql(
        f"""
        CREATE TABLE depended_on (id integer, tag text);
        INSERT INTO depended_on VALUES (1, 'x'), (2, 'y');
        CREATE VIEW dependent_view AS SELECT id, tag FROM depended_on WHERE id > 0;
        SELECT lamina.convert_table('depended_on', {sql_literal(dest)});
        """
    )
    assert scalar_int(ctx.cfg, "SELECT count(*) FROM dependent_view;", schema=ctx.schema_name) == 2
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, tag FROM {dest} ORDER BY id",
        "SELECT id, tag FROM dependent_view ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id",),
    )


@test_case(
    id="T1_F06_05_source_relid_recorded",
    tier=1,
    feature="F06",
    description="lamina.tables.source_relid records the preserved heap table OID",
)
def t1_f06_05_source_relid_recorded(ctx: TestContext) -> None:
    dest = ctx.lamina_name("relid_check")
    ctx.exec_sql(
        f"""
        CREATE TABLE orig_rel (id bigint);
        INSERT INTO orig_rel VALUES (1), (2);
        SELECT lamina.convert_table('orig_rel', {sql_literal(dest)});
        """
    )
    expected_oid = scalar_int(ctx.cfg, "SELECT 'orig_rel'::regclass::oid::bigint;", schema=ctx.schema_name)
    meta = get_table_meta(ctx.cfg, dest)
    assert meta is not None and int(meta["source_relid"]) == expected_oid, f"meta={meta}, oid={expected_oid}"


# ---------------------------------------------------------------------------
# F07: Hybrid / Automatic Ingestion (6 tests)
# ---------------------------------------------------------------------------


@test_case(
    id="T1_F07_01_attach_and_immediate_insert",
    tier=1,
    feature="F07",
    description="attach_staging_table with ingest_batch_rows=0 immediately ingests INSERT into segments",
)
def t1_f07_01_attach_and_immediate_insert(ctx: TestContext) -> None:
    dest = ctx.lamina_name("hyb_imm")
    ctx.exec_sql(
        f"""
        LOAD 'pg_lamina';
        CREATE TABLE src (id bigint, grp text, v integer);
        INSERT INTO src VALUES (1, 'a', 10), (2, 'b', 20);
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
        BEGIN;
        SET LOCAL lamina.ingest_batch_rows = 0;
        INSERT INTO src VALUES (3, 'a', 30), (4, 'c', 40);
        COMMIT;
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, grp, v FROM {dest} ORDER BY id",
        "SELECT id, grp, v FROM src ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "v"),
    )
    meta = get_table_meta(ctx.cfg, dest)
    assert meta is not None and int(meta["row_count"]) == 4


@test_case(
    id="T1_F07_02_buffered_delta_and_flush_table",
    tier=1,
    feature="F07",
    description="ingest_batch_rows=-1 buffers delta rows visibly in hybrid query until flush_table persists them",
)
def t1_f07_02_buffered_delta_and_flush_table(ctx: TestContext) -> None:
    dest = ctx.lamina_name("hyb_buf")
    ctx.exec_sql(
        f"""
        LOAD 'pg_lamina';
        CREATE TABLE src (id bigint, v integer);
        INSERT INTO src VALUES (1, 100), (2, 200);
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
        BEGIN;
        SET LOCAL lamina.ingest_batch_rows = -1;
        INSERT INTO src VALUES (3, 300), (4, 400), (5, 500);
        COMMIT;
        """
    )
    # Visible before flush via hybrid union
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, v FROM {dest} ORDER BY id",
        "SELECT id, v FROM src ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "v"),
    )
    flushed = scalar_int(ctx.cfg, f"SELECT lamina.flush_table({sql_literal(dest)});")
    assert flushed == 3
    meta = get_table_meta(ctx.cfg, dest)
    assert meta is not None and int(meta["row_count"]) == 5
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, v FROM {dest} ORDER BY id",
        "SELECT id, v FROM src ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "v"),
    )


@test_case(
    id="T1_F07_03_threshold_auto_flush",
    tier=1,
    feature="F07",
    description="ingest_batch_rows=500 buffers small inserts then auto-flushes once threshold is crossed",
)
def t1_f07_03_threshold_auto_flush(ctx: TestContext) -> None:
    dest = ctx.lamina_name("hyb_thresh")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute(
            f"""
            CREATE TABLE src (id bigint, v integer);
            INSERT INTO src SELECT i, i FROM generate_series(1, 100) i;
            SELECT lamina.convert_table('src', {sql_literal(dest)});
            SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
            SET lamina.ingest_batch_rows = 500;
            INSERT INTO src SELECT i, i FROM generate_series(101, 350) i;
            """
        )
        # Below threshold: hybrid query still sees all 350 rows
        assert query_lamina(sess, f"SELECT count(*) AS n FROM {dest}") == [{"n": 350}]
        # Cross threshold of 500 delta rows (250 + 300 = 550)
        sess.execute("INSERT INTO src SELECT i, i FROM generate_series(351, 650) i;")
        meta = get_table_meta(sess, dest)
        assert meta is not None and int(meta["row_count"]) == 650, f"Expected auto-flush row_count=650, got {meta}"
        assert scalar_int(sess, f"SELECT lamina.flush_table({sql_literal(dest)});") == 0
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(*) AS n, sum(v) AS s FROM {dest}",
        "SELECT count(*) AS n, sum(v) AS s FROM src",
        schema=ctx.schema_name,
        int_cols=("n", "s"),
    )


@test_case(
    id="T1_F07_04_copy_stdin_ingestion",
    tier=1,
    feature="F07",
    description="COPY FROM STDIN into attached heap table triggers statement ingestion accurately",
)
def t1_f07_04_copy_stdin_ingestion(ctx: TestContext) -> None:
    from .pg_client import copy_csv_stdin

    dest = ctx.lamina_name("hyb_copy")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (id bigint, label text, v integer);
        INSERT INTO src VALUES (1, 'init', 10);
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
        """
    )
    csv_lines = [f"{i},csv_{i},{i * 3}" for i in range(2, 202)]
    copy_csv_stdin(ctx.cfg, "src", csv_lines, schema=ctx.schema_name)

    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(*) AS n, sum(v) AS s, min(id) AS mn, max(id) AS mx FROM {dest}",
        "SELECT count(*) AS n, sum(v) AS s, min(id) AS mn, max(id) AS mx FROM src",
        schema=ctx.schema_name,
        int_cols=("n", "s", "mn", "mx"),
    )


@test_case(
    id="T1_F07_05_mvcc_rollback_and_read_your_own_writes",
    tier=1,
    feature="F07",
    description="Same-tx INSERT is visible immediately, and ROLLBACK / SAVEPOINT rollback erase delta rows",
)
def t1_f07_05_mvcc_rollback_and_read_your_own_writes(ctx: TestContext) -> None:
    dest = ctx.lamina_name("hyb_mvcc")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (id bigint, v integer);
        INSERT INTO src VALUES (1, 10);
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
        """
    )
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute("BEGIN;")
        sess.execute("SET LOCAL lamina.ingest_batch_rows = -1;")
        sess.execute("INSERT INTO src VALUES (2, 20);")
        assert query_lamina(sess, f"SELECT count(*) AS n, sum(v) AS s FROM {dest}") == [{"n": 2, "s": 30}]
        sess.execute("SAVEPOINT sp1;")
        sess.execute("INSERT INTO src VALUES (3, 30);")
        assert query_lamina(sess, f"SELECT count(*) AS n, sum(v) AS s FROM {dest}") == [{"n": 3, "s": 60}]
        sess.execute("ROLLBACK TO SAVEPOINT sp1;")
        assert query_lamina(sess, f"SELECT count(*) AS n, sum(v) AS s FROM {dest}") == [{"n": 2, "s": 30}]
        sess.execute("ROLLBACK;")

    assert query_lamina(ctx.cfg, f"SELECT count(*) AS n, sum(v) AS s FROM {dest}") == [{"n": 1, "s": 10}]


@test_case(
    id="T1_F07_06_detach_staging_table",
    tier=1,
    feature="F07",
    description="detach_staging_table stops further heap INSERTs from ingesting while preserving prior rows",
)
def t1_f07_06_detach_staging_table(ctx: TestContext) -> None:
    dest = ctx.lamina_name("hyb_detach")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (id bigint, v integer);
        INSERT INTO src VALUES (1, 10);
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
        INSERT INTO src VALUES (2, 20);
        SELECT lamina.detach_staging_table('src', {sql_literal(dest)});
        INSERT INTO src VALUES (3, 30), (4, 40);
        """
    )
    assert query_lamina(ctx.cfg, f"SELECT id, v FROM {dest} ORDER BY id") == [
        {"id": 1, "v": 10},
        {"id": 2, "v": 20},
    ]


# ---------------------------------------------------------------------------
# F08: query / profile_query Parity & Summary Fast Paths (6 tests)
# ---------------------------------------------------------------------------


@test_case(
    id="T1_F08_01_sql_feature_parity",
    tier=1,
    feature="F08",
    description="Verify COUNT, SUM, AVG, MIN, MAX, GROUP BY, HAVING, self-join, CTE, and EXPLAIN ANALYZE",
)
def t1_f08_01_sql_feature_parity(ctx: TestContext) -> None:
    dest = ctx.lamina_name("sql_parity")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (id bigint, grp text, v integer);
        INSERT INTO src SELECT i, 'g' || (i % 4), (i % 17) - 5 FROM generate_series(1, 200) i;
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT grp, count(*) AS n, sum(v) AS s, avg(v) AS a, min(v) AS mn, max(v) AS mx "
        f"FROM {dest} GROUP BY grp HAVING count(*) > 10 ORDER BY grp",
        "SELECT grp, count(*) AS n, sum(v) AS s, avg(v)::double precision AS a, min(v) AS mn, max(v) AS mx "
        'FROM src GROUP BY grp HAVING count(*) > 10 ORDER BY grp COLLATE "C"',
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("n", "s", "mn", "mx"),
        float_cols=("a",),
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"WITH hi AS (SELECT id, grp FROM {dest} WHERE v > 5) "
        f"SELECT a.grp, count(*) AS pairs FROM hi a JOIN hi b ON a.id = b.id GROUP BY a.grp ORDER BY a.grp",
        "WITH hi AS (SELECT id, grp FROM src WHERE v > 5) "
        'SELECT a.grp, count(*) AS pairs FROM hi a JOIN hi b ON a.id = b.id GROUP BY a.grp ORDER BY a.grp COLLATE "C"',
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("pairs",),
    )
    exp_rows = query_lamina(ctx.cfg, f"EXPLAIN ANALYZE SELECT sum(v) FROM {dest}")
    assert len(exp_rows) > 0


@test_case(
    id="T1_F08_02_fqc2_and_ordered_prefix",
    tier=1,
    feature="F08",
    description="FQC2 frequency_column + ordered_prefix_columns hit fast paths and match oracle",
)
def t1_f08_02_fqc2_and_ordered_prefix(ctx: TestContext) -> None:
    dest = ctx.lamina_name("fqc2_fast")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute(
            f"""
            BEGIN;
            SET LOCAL lamina.frequency_column = 'word';
            SET LOCAL lamina.ordered_prefix_columns = '["t", "word"]';
            CREATE TABLE src AS
            SELECT timestamp '2024-01-01' + i * interval '1 second' AS t,
                   CASE WHEN i % 11 = 0 THEN NULL WHEN i % 9 = 0 THEN '' ELSE 'w' || (i % 3) END AS word
            FROM generate_series(1, 5000) i;
            SELECT lamina.convert_table('src', {sql_literal(dest)});
            COMMIT;
            """
        )
        sess.execute("SET lamina.frequency_summary = on;")
        p1 = profile_lamina(
            sess,
            f"SELECT word, count(*) AS n FROM {dest} WHERE word <> '' GROUP BY word ORDER BY n DESC, word LIMIT 2",
        )
        assert p1.get("exact_top_count", {}).get("strategy") == "frequency_summary", p1
        exp1 = query_pg_oracle(
            sess,
            'SELECT word, count(*) AS n FROM src WHERE word <> \'\' GROUP BY word ORDER BY n DESC, word COLLATE "C" LIMIT 2',
        )
        compare_results(p1["rows"], exp1, ordered=True, int_cols=("n",), context="fqc2")

        p2 = profile_lamina(
            sess,
            f"SELECT word FROM {dest} WHERE word <> '' ORDER BY word LIMIT 5",
        )
        assert p2.get("exact_top_count", {}).get("strategy") == "ordered_text_summary", p2
        exp2 = query_pg_oracle(
            sess,
            'SELECT word FROM src WHERE word <> \'\' ORDER BY word COLLATE "C" LIMIT 5',
        )
        compare_results(p2["rows"], exp2, ordered=True, context="ordered_text_summary")

        dest_opx = ctx.lamina_name("opx_fast")
        sess.execute(
            f"""
            BEGIN;
            SET LOCAL lamina.ordered_prefix_columns = '["t", "word"]';
            CREATE TABLE src_opx AS
            SELECT timestamp '2024-01-01' + i * interval '1 second' AS t,
                   'w' || lpad((i % 20)::text, 2, '0') AS word
            FROM generate_series(1, 5000) i;
            SELECT lamina.convert_table('src_opx', {sql_literal(dest_opx)});
            COMMIT;
            """
        )
        sess.execute("SET lamina.ordered_prefix = on;")
        p3 = profile_lamina(
            sess,
            f"SELECT word FROM {dest_opx} WHERE word <> 'w99' ORDER BY t, word LIMIT 5",
        )
        assert p3.get("cache_usage", {}).get("ordered_prefix") is True, p3
        exp3 = query_pg_oracle(
            sess,
            'SELECT word FROM src_opx WHERE word <> \'w99\' ORDER BY t, word COLLATE "C" LIMIT 5',
        )
        compare_results(p3["rows"], exp3, ordered=True, context="ordered_prefix")


@test_case(
    id="T1_F08_03_ifn1_and_complete_encoded_counts",
    tier=1,
    feature="F08",
    description="IFN1 integer_frequency_columns hits summary, filtered, row count, non-null count, and encoded_counts",
)
def t1_f08_03_ifn1_and_complete_encoded_counts(ctx: TestContext) -> None:
    dest = ctx.lamina_name("ifn1_fast")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute(
            f"""
            BEGIN;
            SET LOCAL lamina.integer_frequency_columns = '["u", "k"]';
            CREATE TABLE src AS
            SELECT CASE WHEN i % 11 = 0 THEN NULL WHEN i % 5 = 0 THEN 0 ELSE (i % 4)::bigint END AS u,
                   CASE WHEN i % 13 = 0 THEN NULL ELSE (i % 5)::smallint END AS k
            FROM generate_series(1, 10000) i;
            SELECT lamina.convert_table('src', {sql_literal(dest)});
            COMMIT;
            """
        )
        sess.execute("SET lamina.frequency_summary = on;")
        sess.execute("SET lamina.encoded_counts = on;")

        checks = [
            (
                f"SELECT u, count(*) AS n FROM {dest} GROUP BY u ORDER BY n DESC LIMIT 1",
                "SELECT u, count(*) AS n FROM src GROUP BY u ORDER BY n DESC LIMIT 1",
                "exact_top_count",
                "integer_frequency_summary",
            ),
            (
                f"SELECT count(*) AS n FROM {dest} WHERE u <> 0",
                "SELECT count(*) AS n FROM src WHERE u <> 0",
                "exact_top_count",
                "integer_frequency_filtered_count",
            ),
            (
                f"SELECT COUNT(*) AS n FROM {dest}",
                "SELECT COUNT(*) AS n FROM src",
                "exact_top_count",
                "integer_frequency_row_count",
            ),
            (
                f"SELECT COUNT(u) AS n FROM {dest}",
                "SELECT COUNT(u) AS n FROM src",
                "exact_top_count",
                "integer_frequency_non_null_count",
            ),
            (
                f"SELECT k, count(*) AS n FROM {dest} GROUP BY k ORDER BY k NULLS LAST",
                "SELECT k, count(*) AS n FROM src GROUP BY k ORDER BY k NULLS LAST",
                "encoded_counts",
                "complete_integer_frequencies",
            ),
        ]
        for q_lam, q_pg, section, expected_strategy in checks:
            prof = profile_lamina(sess, q_lam)
            assert prof.get(section, {}).get("strategy") == expected_strategy, (
                f"Expected {section}.strategy={expected_strategy}, got {prof}"
            )
            exp = query_pg_oracle(sess, q_pg)
            compare_results(prof["rows"], exp, ordered=True, int_cols=("u", "k", "n"), context=expected_strategy)


@test_case(
    id="T1_F08_04_lamstr01_sealed_distinct",
    tier=1,
    feature="F08",
    description="LAMSTR01 distinct_column hits sealed_distinct fast path and matches count(DISTINCT ...)",
)
def t1_f08_04_lamstr01_sealed_distinct(ctx: TestContext) -> None:
    dest = ctx.lamina_name("sd_fast")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute(
            f"""
            BEGIN;
            SET LOCAL lamina.distinct_column = 'phrase';
            CREATE TABLE src AS
            SELECT i, CASE i % 4 WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN 'é' ELSE 'pear' END AS phrase
            FROM generate_series(1, 5000) i;
            SELECT lamina.convert_table('src', {sql_literal(dest)});
            COMMIT;
            """
        )
        sess.execute("SET lamina.sealed_distinct = on;")
        prof = profile_lamina(sess, f"SELECT count(DISTINCT phrase) AS n FROM {dest}")
        assert prof.get("cache_usage", {}).get("sealed_distinct") is True, prof
        exp = query_pg_oracle(sess, "SELECT count(DISTINCT phrase) AS n FROM src")
        compare_results(prof["rows"], exp, ordered=True, int_cols=("n",))


@test_case(
    id="T1_F08_05_text_frequency_distinct",
    tier=1,
    feature="F08",
    description="frequency_column + bigint column hits text_frequency_distinct fast path for count(DISTINCT visitor)",
)
def t1_f08_05_text_frequency_distinct(ctx: TestContext) -> None:
    dest = ctx.lamina_name("tfd_fast")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute(
            f"""
            BEGIN;
            SET LOCAL lamina.frequency_column = 'word';
            CREATE TABLE src AS
            SELECT CASE WHEN i % 17 = 0 THEN NULL WHEN i % 11 = 0 THEN ''
                        WHEN i < 9000 THEN 'hot' || (i % 3) ELSE 'tail' || (i % 150) END AS word,
                   CASE WHEN i % 7 = 0 THEN NULL ELSE (i % 1200)::bigint END AS visitor
            FROM generate_series(1, 12000) i;
            SELECT lamina.convert_table('src', {sql_literal(dest)});
            COMMIT;
            """
        )
        sess.execute("SET lamina.frequency_summary = on;")
        prof = profile_lamina(
            sess,
            f"SELECT word, count(DISTINCT visitor) AS n FROM {dest} WHERE word <> '' GROUP BY word ORDER BY n DESC, word LIMIT 3",
        )
        assert prof.get("exact_top_count", {}).get("strategy") == "text_frequency_distinct", prof
        exp = query_pg_oracle(
            sess,
            'SELECT word, count(DISTINCT visitor) AS n FROM src WHERE word <> \'\' GROUP BY word ORDER BY n DESC, word COLLATE "C" LIMIT 3',
        )
        compare_results(prof["rows"], exp, ordered=True, int_cols=("n",))


@test_case(
    id="T1_F08_06_profile_metrics_and_projection_io",
    tier=1,
    feature="F08",
    description="profile_query reports read_bytes=0 on SELECT 1 and reduced projection read_bytes on wide table",
)
def t1_f08_06_profile_metrics_and_projection_io(ctx: TestContext) -> None:
    dest = ctx.lamina_name("proj_io")
    ctx.exec_sql(
        f"""
        CREATE TABLE wide AS
        SELECT i::bigint AS id,
               md5(i::text) || md5((i * 7)::text) AS c1,
               md5((i * 13)::text) || md5((i * 19)::text) AS c2,
               md5((i * 29)::text) || md5((i * 31)::text) AS c3,
               md5((i * 37)::text) || md5((i * 41)::text) AS c4
        FROM generate_series(1, 24000) i;
        SELECT lamina.convert_table('wide', {sql_literal(dest)});
        """
    )
    seg_bytes = sum(s["bytes"] for s in get_segments_snapshot(ctx.cfg, dest))
    p_const = profile_lamina(ctx.cfg, "SELECT 1 AS one")
    assert p_const["read_bytes"] == 0, p_const
    assert p_const["rows"] == [{"one": 1}]

    p_narrow = profile_lamina(ctx.cfg, f"SELECT sum(id) AS total FROM {dest}")
    assert p_narrow["read_bytes"] < seg_bytes / 2, (
        f"Expected column pruning to read < half of {seg_bytes}, got {p_narrow['read_bytes']}"
    )
    assert p_narrow["read_service_ms"] <= p_narrow["elapsed_ms"] + 5.0


# ---------------------------------------------------------------------------
# F09: Derived Columns (regexp_replace_columns, byte_length_columns) (5 tests)
# ---------------------------------------------------------------------------


@test_case(
    id="T1_F09_01_regexp_replace_on_convert",
    tier=1,
    feature="F09",
    description="regexp_replace_columns matches PG regexp_replace on NULL, empty, UTF-8, dotall, backrefs",
)
def t1_f09_01_regexp_replace_on_convert(ctx: TestContext) -> None:
    dest = ctx.lamina_name("regex_conv")
    ctx.exec_sql(
        f"""
        LOAD 'pg_lamina';
        BEGIN;
        CREATE TABLE src (id integer, "source text" text);
        INSERT INTO src VALUES
            (1, NULL), (2, ''), (3, 'no-match'),
            (4, E'http://www.example.com/path\\nnext'),
            (5, 'https://δοκιμή/π');
        SELECT set_config('lamina.regexp_replace_columns', jsonb_build_object(
            'domain', jsonb_build_array('source text', '(?s)^https?://(?:www[.])?([^/]+)/.*$', E'\\\\1')
        )::text, true);
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        COMMIT;
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, domain FROM {dest} ORDER BY id",
        "SELECT id, regexp_replace(\"source text\", '(?s)^https?://(?:www[.])?([^/]+)/.*$', E'\\\\1') AS domain FROM src ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id",),
    )


@test_case(
    id="T1_F09_02_byte_length_on_convert",
    tier=1,
    feature="F09",
    description="byte_length_columns matches octet_length on text and char(N) with UTF-8",
)
def t1_f09_02_byte_length_on_convert(ctx: TestContext) -> None:
    dest = ctx.lamina_name("blen_conv")
    ctx.exec_sql(
        f"""
        LOAD 'pg_lamina';
        BEGIN;
        CREATE TABLE src (id integer, s text, padded char(5));
        INSERT INTO src VALUES (1, NULL, NULL), (2, '', ''), (3, '東京', 'abc'), (4, ' ', 'é');
        SET LOCAL lamina.byte_length_columns = '{{"s":"s_bytes","padded":"padded_bytes"}}';
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        COMMIT;
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, s_bytes, padded_bytes, octet_length(s) AS ol_s, octet_length(padded) AS ol_p FROM {dest} ORDER BY id",
        "SELECT id, octet_length(s) AS s_bytes, octet_length(padded::text) AS padded_bytes, octet_length(s) AS ol_s, octet_length(padded::text) AS ol_p FROM src ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "s_bytes", "padded_bytes", "ol_s", "ol_p"),
    )


@test_case(
    id="T1_F09_03_derived_persisted_for_append",
    tier=1,
    feature="F09",
    description="append_table auto-computes persisted regexp_replace and byte_length columns after RESET",
)
def t1_f09_03_derived_persisted_for_append(ctx: TestContext) -> None:
    dest = ctx.lamina_name("derived_app")
    with ctx.open_session() as sess:
        sess.execute("LOAD 'pg_lamina';")
        sess.execute(
            f"""
            CREATE TABLE base (id integer, url text);
            INSERT INTO base VALUES (1, 'https://www.alpha.org/x'), (2, NULL);
            CREATE TABLE oracle AS TABLE base;
            SET lamina.regexp_replace_columns = '{{"host":["url","^https?://(?:www[.])?([^/]+)/.*$","\\\\1"]}}';
            SET lamina.byte_length_columns = '{{"host":"host_bytes"}}';
            SELECT lamina.convert_table('base', {sql_literal(dest)});
            RESET lamina.regexp_replace_columns;
            RESET lamina.byte_length_columns;

            CREATE TABLE stg (id integer, url text);
            INSERT INTO stg VALUES (3, 'http://東京.jp/p'), (4, '');
            INSERT INTO oracle SELECT * FROM stg;
            SELECT lamina.append_table('stg', {sql_literal(dest)});
            """
        )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, host, host_bytes FROM {dest} ORDER BY id",
        """
        SELECT id,
               regexp_replace(url, '^https?://(?:www[.])?([^/]+)/.*$', '\\1') AS host,
               octet_length(regexp_replace(url, '^https?://(?:www[.])?([^/]+)/.*$', '\\1')) AS host_bytes
        FROM oracle ORDER BY id
        """,
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "host_bytes"),
    )


@test_case(
    id="T1_F09_04_derived_on_hybrid_and_compact",
    tier=1,
    feature="F09",
    description="Hybrid delta queries, flush_table, and compact_table preserve derived columns accurately",
)
def t1_f09_04_derived_on_hybrid_and_compact(ctx: TestContext) -> None:
    dest = ctx.lamina_name("derived_hyb")
    ctx.exec_sql(
        f"""
        LOAD 'pg_lamina';
        BEGIN;
        CREATE TABLE src (id integer, url text);
        INSERT INTO src VALUES (1, 'https://one.test/a');
        SET LOCAL lamina.regexp_replace_columns = '{{"host":["url","^https?://([^/]+)/.*$","\\\\1"]}}';
        SET LOCAL lamina.byte_length_columns = '{{"host":"host_bytes"}}';
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        COMMIT;
        SELECT lamina.attach_staging_table('src', {sql_literal(dest)});
        BEGIN;
        SET LOCAL lamina.ingest_batch_rows = -1;
        INSERT INTO src VALUES (2, 'https://two.λ/b'), (3, NULL);
        COMMIT;
        """
    )
    oracle_q = """
        SELECT id,
               regexp_replace(url, '^https?://([^/]+)/.*$', '\\1') AS host,
               octet_length(regexp_replace(url, '^https?://([^/]+)/.*$', '\\1')) AS host_bytes
        FROM src ORDER BY id
    """
    # Live delta
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, host, host_bytes FROM {dest} ORDER BY id",
        oracle_q,
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "host_bytes"),
    )
    # Flush and compact
    assert scalar_int(ctx.cfg, f"SELECT lamina.flush_table({sql_literal(dest)});") == 2
    assert scalar_int(ctx.cfg, f"SELECT lamina.compact_table({sql_literal(dest)});") == 3
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, host, host_bytes FROM {dest} ORDER BY id",
        oracle_q,
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "host_bytes"),
    )


@test_case(
    id="T1_F09_05_invalid_derived_config_rejected",
    tier=1,
    feature="F09",
    description="Invalid regex, arity, non-text source, missing column, and name collision fail atomically",
)
def t1_f09_05_invalid_derived_config_rejected(ctx: TestContext) -> None:
    ctx.exec_sql("CREATE TABLE src (i integer, t text); INSERT INTO src VALUES (1, 'a');")
    bad_regex_configs = [
        '{"o":["t","[","x"]}',
        '{"o":["t","x"]}',
        '{"t":["t","a","b"]}',
        '{"o":["i","a","b"]}',
        '{"o":["missing","a","b"]}',
    ]
    for idx, cfg_json in enumerate(bad_regex_configs):
        dest = ctx.lamina_name(f"bad_rx_{idx}")
        assert_sql_fails_atomically(
            ctx,
            f"""
            LOAD 'pg_lamina';
            BEGIN;
            SELECT set_config('lamina.regexp_replace_columns', {sql_literal(cfg_json)}, true);
            SELECT lamina.convert_table('src', {sql_literal(dest)});
            COMMIT;
            """,
            lamina_name=dest,
            source_table="src",
        )


# ---------------------------------------------------------------------------
# F10: Extension Lifecycle (0.3.0 install, 0.2.0->0.3.0, pg_dump/restore) (5 tests)
# ---------------------------------------------------------------------------


@test_case(
    id="T1_F10_01_fresh_030_install_and_permissions",
    tier=1,
    feature="F10",
    description="Fresh CREATE EXTENSION installs 0.3.0 with new columns and denies unprivileged role access",
)
def t1_f10_01_fresh_030_install_and_permissions(ctx: TestContext) -> None:
    ext_ver = scalar(ctx.cfg, "SELECT extversion FROM pg_extension WHERE extname = 'pg_lamina';")
    assert ext_ver == "0.3.0", f"Expected pg_lamina 0.3.0, got {ext_ver!r}"
    cols = run_psql(
        ctx.cfg,
        "SELECT column_name FROM information_schema.columns WHERE table_schema='lamina' AND table_name='tables' ORDER BY ordinal_position;",
    ).stdout.splitlines()
    for required in ("sort_keys", "source_schema", "config", "source_relid", "delta_table"):
        assert required in cols, f"Missing 0.3.0 column {required!r} in {cols}"

    role = ctx.register_role("unpriv")
    ctx.exec_sql(f"CREATE ROLE {sql_ident(role)};")
    res = run_psql(
        ctx.cfg,
        f"SET ROLE {sql_ident(role)}; SELECT lamina.query('SELECT 1');",
        check=False,
    )
    assert res.returncode != 0, "Expected unprivileged role to be denied lamina.query"


@test_case(
    id="T1_F10_02_upgrade_020_to_030",
    tier=1,
    feature="F10",
    description="Upgrade 0.2.0 -> 0.3.0 in scratch DB preserves existing tables and enables 0.3.0 schema",
)
def t1_f10_02_upgrade_020_to_030(ctx: TestContext) -> None:
    require_extension_versions(ctx.cfg, "0.2.0", "0.3.0")
    db = create_scratch_ext_db(ctx, "upg_020_030", version="0.2.0")
    run_psql(
        ctx.cfg,
        """
        CREATE TABLE t_plain (id bigint, label text);
        INSERT INTO t_plain VALUES (1, 'a'), (2, NULL), (3, '世界');
        SELECT lamina.convert_table('t_plain', 'legacy_plain');

        CREATE TABLE t_sorted (id bigint, k integer);
        INSERT INTO t_sorted VALUES (1, 50), (2, 10), (3, 30);
        SELECT lamina.convert_table_sorted('t_sorted', 'legacy_sorted', ARRAY['k']);
        """,
        database=db,
    )
    run_psql(ctx.cfg, "ALTER EXTENSION pg_lamina UPDATE TO '0.3.0';", database=db)
    assert scalar(ctx.cfg, "SELECT extversion FROM pg_extension WHERE extname = 'pg_lamina';", database=db) == "0.3.0"
    # Query inside scratch db
    rows_plain = json.loads(
        scalar(
            ctx.cfg,
            "SELECT jsonb_agg(q)::text FROM lamina.query('SELECT id, label FROM legacy_plain ORDER BY id') q;",
            database=db,
        )
    )
    assert rows_plain == [{"id": 1, "label": "a"}, {"id": 2}, {"id": 3, "label": "世界"}]
    rows_sorted = json.loads(
        scalar(
            ctx.cfg,
            "SELECT jsonb_agg(q)::text FROM lamina.query('SELECT k, id FROM legacy_sorted ORDER BY k') q;",
            database=db,
        )
    )
    assert rows_sorted == [{"k": 10, "id": 2}, {"k": 30, "id": 3}, {"k": 50, "id": 1}]


@test_case(
    id="T1_F10_03_upgrade_010_020_030_and_rollback",
    tier=1,
    feature="F10",
    description="Full 0.1.0 -> 0.2.0 -> 0.3.0 upgrade chain plus transactional ROLLBACK safety",
)
def t1_f10_03_upgrade_010_020_030_and_rollback(ctx: TestContext) -> None:
    require_extension_versions(ctx.cfg, "0.1.0", "0.2.0", "0.3.0")
    db = create_scratch_ext_db(ctx, "upg_chain", version="0.1.0")
    run_psql(
        ctx.cfg,
        """
        CREATE TABLE t1 (id bigint, v integer);
        INSERT INTO t1 VALUES (1, 10), (2, 20);
        SELECT lamina.convert_table('t1', 'tbl_010');
        ALTER EXTENSION pg_lamina UPDATE TO '0.2.0';
        BEGIN;
        ALTER EXTENSION pg_lamina UPDATE TO '0.3.0';
        ROLLBACK;
        """,
        database=db,
    )
    assert scalar(ctx.cfg, "SELECT extversion FROM pg_extension WHERE extname = 'pg_lamina';", database=db) == "0.2.0"
    run_psql(ctx.cfg, "ALTER EXTENSION pg_lamina UPDATE TO '0.3.0';", database=db)
    assert scalar(ctx.cfg, "SELECT extversion FROM pg_extension WHERE extname = 'pg_lamina';", database=db) == "0.3.0"
    assert scalar_int(
        ctx.cfg,
        "SELECT (q->>'s')::bigint FROM lamina.query('SELECT sum(v) AS s FROM tbl_010') q;",
        database=db,
    ) == 30


@test_case(
    id="T1_F10_04_pg_dump_restore_030",
    tier=1,
    feature="F10",
    description="pg_dump -Fc and pg_restore preserve 0.3.0 lamina.tables, segments, and query parity",
)
def t1_f10_04_pg_dump_restore_030(ctx: TestContext) -> None:
    src_db = create_scratch_ext_db(ctx, "dump_src")
    dst_db = ctx.register_scratch_db("dump_dst")
    tmp_dir = ctx.make_tmp_dir("dump")
    dump_file = tmp_dir / "lamina_030.dump"

    run_psql(
        ctx.cfg,
        """
        CREATE TABLE s1 (id bigint, k integer, label text);
        INSERT INTO s1 VALUES (1, 20, 'b'), (2, 10, 'a');
        SELECT lamina.convert_table_sorted('s1', 'events_dump', ARRAY['k']);
        CREATE TABLE s2 (id bigint, k integer, label text);
        INSERT INTO s2 VALUES (3, 15, 'm');
        SELECT lamina.append_table('s2', 'events_dump');
        """,
        database=src_db,
    )
    pg_dump(ctx.cfg, src_db, dump_file, custom_format=True)
    from .pg_client import createdb

    createdb(ctx.cfg, dst_db)
    pg_restore(ctx.cfg, dst_db, dump_file)

    rows = json.loads(
        scalar(
            ctx.cfg,
            "SELECT jsonb_agg(q)::text FROM lamina.query('SELECT id, k, label FROM events_dump ORDER BY k') q;",
            database=dst_db,
        )
    )
    assert rows == [{"id": 2, "k": 10, "label": "a"}, {"id": 3, "k": 15, "label": "m"}, {"id": 1, "k": 20, "label": "b"}]
    meta = get_table_meta(ctx.cfg, "events_dump", database=dst_db)
    assert meta is not None and meta["sort_keys"] == ["k"]


@test_case(
    id="T1_F10_05_post_upgrade_append_and_compact",
    tier=1,
    feature="F10",
    description="Table created on 0.2.0 supports append_table and compact_table after upgrading to 0.3.0",
)
def t1_f10_05_post_upgrade_append_and_compact(ctx: TestContext) -> None:
    require_extension_versions(ctx.cfg, "0.2.0", "0.3.0")
    db = create_scratch_ext_db(ctx, "upg_app", version="0.2.0")
    run_psql(
        ctx.cfg,
        """
        CREATE TABLE base (id bigint, label text);
        INSERT INTO base VALUES (1, 'legacy1'), (2, 'legacy2');
        SELECT lamina.convert_table('base', 'legacy_t');
        ALTER EXTENSION pg_lamina UPDATE TO '0.3.0';
        CREATE TABLE stg (id bigint, label text);
        INSERT INTO stg VALUES (3, 'new3'), (4, 'new4');
        SELECT lamina.append_table('stg', 'legacy_t');
        SELECT lamina.compact_table('legacy_t');
        """,
        database=db,
    )
    cnt = scalar_int(
        ctx.cfg,
        "SELECT (q->>'n')::bigint FROM lamina.query('SELECT count(*) AS n FROM legacy_t') q;",
        database=db,
    )
    assert cnt == 4


# ---------------------------------------------------------------------------
# F11: 131,072 Segment Boundaries & Edge Types (5 tests)
# ---------------------------------------------------------------------------


@test_case(
    id="T1_F11_01_segment_boundary_counts",
    tier=1,
    feature="F11",
    description="Verify exact segment counts (1, 1, 1, 1, 2) and oracle parity across 0, 1, 131071, 131072, 131073 rows",
)
def t1_f11_01_segment_boundary_counts(ctx: TestContext) -> None:
    cases = [
        (0, 1),
        (1, 1),
        (SEGMENT_ROWS - 1, 1),
        (SEGMENT_ROWS, 1),
        (SEGMENT_ROWS + 1, 2),
    ]
    for nrows, expected_segs in cases:
        dest = ctx.lamina_name(f"bnd_{nrows}")
        src_tbl = f"src_{nrows}"
        if nrows == 0:
            ctx.exec_sql(f"CREATE TABLE {src_tbl} (id bigint); SELECT lamina.convert_table('{src_tbl}', {sql_literal(dest)});")
        else:
            ctx.exec_sql(
                f"""
                CREATE TABLE {src_tbl} AS SELECT i::bigint AS id FROM generate_series(1, {nrows}) i;
                SELECT lamina.convert_table('{src_tbl}', {sql_literal(dest)});
                """
            )
        segs = get_segments_snapshot(ctx.cfg, dest)
        assert len(segs) == expected_segs, f"nrows={nrows}: expected {expected_segs} segs, got {len(segs)}"
        assert_lamina_matches_oracle(
            ctx.cfg,
            f"SELECT count(*) AS n, coalesce(sum(id), 0) AS s FROM {dest}",
            f"SELECT count(*) AS n, coalesce(sum(id), 0) AS s FROM {src_tbl}",
            schema=ctx.schema_name,
            int_cols=("n", "s"),
        )


@test_case(
    id="T1_F11_02_nan_and_infinities",
    tier=1,
    feature="F11",
    description="NaN, +Infinity, -Infinity, and NULL in double precision match PG ORDER BY and COUNT",
)
def t1_f11_02_nan_and_infinities(ctx: TestContext) -> None:
    dest = ctx.lamina_name("nan_inf")
    ctx.exec_sql(
        f"""
        CREATE TABLE src (id bigint, kf double precision);
        INSERT INTO src VALUES
            (1, 'NaN'::double precision),
            (2, 'Infinity'::double precision),
            (3, '-Infinity'::double precision),
            (4, NULL),
            (5, -3.5),
            (6, 0.0),
            (7, 42.25);
        SELECT lamina.convert_table('src', {sql_literal(dest)});
        """
    )
    for direction in ("ASC", "DESC"):
        for nulls in ("FIRST", "LAST"):
            q_lam = f"SELECT id FROM {dest} ORDER BY kf {direction} NULLS {nulls}, id ASC"
            q_pg = f"SELECT id FROM src ORDER BY kf {direction} NULLS {nulls}, id ASC"
            assert_lamina_matches_oracle(
                ctx.cfg,
                q_lam,
                q_pg,
                schema=ctx.schema_name,
                ordered=True,
                int_cols=("id",),
                context=f"kf {direction} NULLS {nulls}",
            )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(kf) AS cnt_kf, count(*) AS cnt_all FROM {dest}",
        "SELECT count(kf) AS cnt_kf, count(*) AS cnt_all FROM src",
        schema=ctx.schema_name,
        int_cols=("cnt_kf", "cnt_all"),
    )


@test_case(
    id="T1_F11_03_all_null_columns",
    tier=1,
    feature="F11",
    description="All-NULL columns survive convert, append, and compact cleanly",
)
def t1_f11_03_all_null_columns(ctx: TestContext) -> None:
    dest = ctx.lamina_name("all_null")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id bigint, t text, i integer, d double precision, b boolean);
        INSERT INTO base SELECT g, NULL, NULL, NULL, NULL FROM generate_series(1, 20) g;
        CREATE TABLE oracle AS TABLE base;
        SELECT lamina.convert_table('base', {sql_literal(dest)});

        CREATE TABLE stg (id bigint, t text, i integer, d double precision, b boolean);
        INSERT INTO stg SELECT g, NULL, NULL, NULL, NULL FROM generate_series(21, 35) g;
        INSERT INTO oracle SELECT * FROM stg;
        SELECT lamina.append_table('stg', {sql_literal(dest)});
        SELECT lamina.compact_table({sql_literal(dest)});
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, t, i, d, b FROM {dest} ORDER BY id",
        "SELECT id, t, i, d, b FROM oracle ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "i"),
        float_cols=("d",),
    )


@test_case(
    id="T1_F11_04_char_n_padding_and_queries",
    tier=1,
    feature="F11",
    description="char(5) columns handle NULL, empty, short, and multibyte values across convert/append/hybrid/compact",
)
def t1_f11_04_char_n_padding_and_queries(ctx: TestContext) -> None:
    dest = ctx.lamina_name("char_n")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (id integer, c char(5));
        INSERT INTO base VALUES (1, NULL), (2, ''), (3, 'abc');
        CREATE TABLE oracle AS TABLE base;
        SELECT lamina.convert_table('base', {sql_literal(dest)});

        CREATE TABLE stg (id integer, c char(5));
        INSERT INTO stg VALUES (4, 'é'), (5, '12345');
        INSERT INTO oracle SELECT * FROM stg;
        SELECT lamina.append_table('stg', {sql_literal(dest)});
        SELECT lamina.attach_staging_table('base', {sql_literal(dest)});
        INSERT INTO base VALUES (6, 'xy');
        INSERT INTO oracle VALUES (6, 'xy');
        """
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, c, octet_length(c) AS len FROM {dest} ORDER BY id",
        "SELECT id, c, octet_length(c::text) AS len FROM oracle ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "len"),
        bpchar_cols=("c",),
    )
    scalar_int(ctx.cfg, f"SELECT lamina.compact_table({sql_literal(dest)});")
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, c, octet_length(c) AS len FROM {dest} ORDER BY id",
        "SELECT id, c, octet_length(c::text) AS len FROM oracle ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "len"),
        bpchar_cols=("c",),
    )


@test_case(
    id="T1_F11_05_overlapping_sort_keys",
    tier=1,
    feature="F11",
    description="Interleaved sort keys across convert and 2 appends match oracle before and after compact_table",
)
def t1_f11_05_overlapping_sort_keys(ctx: TestContext) -> None:
    dest = ctx.lamina_name("ovl_sk")
    ctx.exec_sql(
        f"""
        CREATE TABLE base (k integer, id bigint);
        INSERT INTO base VALUES (10, 1), (30, 2), (50, 3);
        CREATE TABLE oracle AS TABLE base;
        SELECT lamina.convert_table_sorted('base', {sql_literal(dest)}, ARRAY['k', 'id']);

        CREATE TABLE s1 (k integer, id bigint);
        INSERT INTO s1 VALUES (20, 4), (40, 5), (10, 6);
        INSERT INTO oracle SELECT * FROM s1;
        SELECT lamina.append_table('s1', {sql_literal(dest)});

        CREATE TABLE s2 (k integer, id bigint);
        INSERT INTO s2 VALUES (5, 7), (35, 8), (50, 9);
        INSERT INTO oracle SELECT * FROM s2;
        SELECT lamina.append_table('s2', {sql_literal(dest)});
        """
    )
    q_lam = f"SELECT k, id FROM {dest} ORDER BY k ASC, id ASC"
    q_pg = "SELECT k, id FROM oracle ORDER BY k ASC, id ASC"
    assert_lamina_matches_oracle(ctx.cfg, q_lam, q_pg, schema=ctx.schema_name, ordered=True, int_cols=("k", "id"))
    scalar_int(ctx.cfg, f"SELECT lamina.compact_table({sql_literal(dest)});")
    assert_lamina_matches_oracle(ctx.cfg, q_lam, q_pg, schema=ctx.schema_name, ordered=True, int_cols=("k", "id"))
