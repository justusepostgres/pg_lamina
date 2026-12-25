"""Tier 1: Feature Coverage — 108 isolated tests (6 per bug B01..B18)."""
from __future__ import annotations

from pathlib import Path

from .concurrent import (
    WorkerTask,
    run_concurrent,
    run_concurrent_insert_during_rebuild,
    wait_until,
)
from .oracle import (
    assert_error,
    assert_lamina_matches_oracle,
    assert_oracle_error,
    assert_overflow_safe,
    check_ingest_csv_tsv,
    compare_results,
    query_lamina,
    query_pg_oracle,
)
from .pg_client import PostgresSession, query_scalar, run_sql, sql_ident, sql_literal
from .registry import TestContext, register_test


# ---------------------------------------------------------------------------
# Helpers local to Tier 1
# ---------------------------------------------------------------------------


def _table_disk_info(ctx: TestContext, cfg, lamina_name: str) -> tuple[int, Path, list[Path]]:
    """Return (table_id, table_dir, [part_dirs]) for a lamina table."""
    tid_str = query_scalar(
        cfg,
        f"SELECT id FROM lamina.tables WHERE name = {sql_literal(lamina_name)};",
    )
    tid = int(tid_str)
    db_dir = ctx.db_storage_dir(cfg)
    table_dir = db_dir / str(tid)
    res = run_sql(
        cfg,
        f"SELECT rel_path FROM lamina.parts WHERE table_id = {tid} ORDER BY part_id;",
    )
    part_dirs = [table_dir / Path(line.strip()).name for line in res.stdout.splitlines() if line.strip()]
    return tid, table_dir, part_dirs


def _all_subdirs(path: Path) -> list[str]:
    if not path.exists():
        return []
    return sorted(p.name for p in path.iterdir() if p.is_dir())


def _table_subdirs(db_dir: Path) -> list[str]:
    if not db_dir.exists():
        return []
    return sorted(p.name for p in db_dir.iterdir() if p.is_dir() and p.name != "_tmp")


# ===========================================================================
# Bug #1: Savepoint Rollback Safety (T1-01-01 .. T1-01-06)
# ===========================================================================


@register_test(
    test_id="T1-01-01",
    tier=1,
    bug_ids=("B01",),
    name="B01_savepoint_delete_tables_rollback",
    description="SAVEPOINT + DELETE FROM lamina.tables + ROLLBACK TO SAVEPOINT + COMMIT preserves live files",
)
def test_t1_01_01(ctx: TestContext) -> None:
    ctx.require_extension("savepoint cleanup uses pg_lamina xact/subxact hooks")
    db_cfg = ctx.new_db("t1_01_01")
    _, sch, _, lname = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, v text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'a'), (2, 'b');",
        lamina_name="l_sp1",
    )
    _, tdir, pdirs = _table_disk_info(ctx, db_cfg, lname)
    assert pdirs and pdirs[0].exists(), f"Expected initial part dir {pdirs}"

    with PostgresSession(db_cfg) as sess:
        sess.execute(f"SET search_path TO {sql_ident(sch)}, public;")
        sess.execute("BEGIN;")
        sess.execute("SAVEPOINT s1;")
        sess.execute(f"DELETE FROM lamina.tables WHERE name = {sql_literal(lname)};")
        sess.execute("ROLLBACK TO SAVEPOINT s1;")
        sess.execute("COMMIT;")

    assert (pdirs[0] / "part.meta").exists(), f"Live part.meta deleted after ROLLBACK TO SAVEPOINT: {pdirs[0]}"
    assert_lamina_matches_oracle(
        db_cfg,
        f"SELECT count(*) AS c FROM {lname}",
        f"SELECT count(*) AS c FROM {sql_ident(sch)}.h",
        int_cols=("c",),
    )


@register_test(
    test_id="T1-01-02",
    tier=1,
    bug_ids=("B01",),
    name="B01_savepoint_rebuild_reconcile_rollback",
    description="SAVEPOINT + rebuild reconcile_table + ROLLBACK TO SAVEPOINT + COMMIT preserves old parts and removes rolled-back dirs",
)
def test_t1_01_02(ctx: TestContext) -> None:
    ctx.require_extension("savepoint cleanup uses pg_lamina xact/subxact hooks")
    db_cfg = ctx.new_db("t1_01_02")
    _, sch, _, lname = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, v text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'a'), (2, 'b');",
        lamina_name="l_sp2",
    )
    run_sql(db_cfg, f"UPDATE {sql_ident(sch)}.h SET v = 'a2' WHERE id = 1;")
    _, tdir, old_pdirs = _table_disk_info(ctx, db_cfg, lname)

    with PostgresSession(db_cfg) as sess:
        sess.execute("BEGIN;")
        sess.execute("SAVEPOINT s1;")
        sess.execute(f"SELECT lamina.reconcile_table({sql_literal(lname)});")
        sess.execute("ROLLBACK TO SAVEPOINT s1;")
        sess.execute("COMMIT;")

    assert (old_pdirs[0] / "part.meta").exists(), "Original part dir was deleted after savepoint rollback"
    subdirs = _all_subdirs(tdir)
    assert subdirs == [old_pdirs[0].name], f"Leaked rolled-back part dir on disk: {subdirs}"

    # Subsequent reconcile must succeed without os error 66 (Directory not empty)
    run_sql(db_cfg, f"SELECT lamina.reconcile_table({sql_literal(lname)});")
    assert_lamina_matches_oracle(
        db_cfg,
        f"SELECT id, v FROM {lname} ORDER BY id",
        f"SELECT id, v FROM {sql_ident(sch)}.h ORDER BY id",
        ordered=True,
        int_cols=("id",),
    )


@register_test(
    test_id="T1-01-03",
    tier=1,
    bug_ids=("B01",),
    name="B01_savepoint_incremental_reconcile_rollback",
    description="SAVEPOINT + incremental reconcile_table + ROLLBACK TO SAVEPOINT restores pending_inserts and cleans new part",
)
def test_t1_01_03(ctx: TestContext) -> None:
    ctx.require_extension("savepoint cleanup uses pg_lamina xact/subxact hooks")
    db_cfg = ctx.new_db("t1_01_03")
    _, sch, _, lname = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, v text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'a');",
        lamina_name="l_sp3",
    )
    run_sql(db_cfg, f"INSERT INTO {sql_ident(sch)}.h VALUES (2, 'b'), (3, 'c');")
    tid, tdir, old_pdirs = _table_disk_info(ctx, db_cfg, lname)

    with PostgresSession(db_cfg) as sess:
        sess.execute("BEGIN;")
        sess.execute("SAVEPOINT s1;")
        sess.execute(f"SELECT lamina.reconcile_table({sql_literal(lname)});")
        sess.execute("ROLLBACK TO SAVEPOINT s1;")
        sess.execute("COMMIT;")

    assert _all_subdirs(tdir) == [old_pdirs[0].name], f"Unexpected part dirs: {_all_subdirs(tdir)}"
    pending = int(query_scalar(db_cfg, f"SELECT pending_inserts FROM lamina.sync_state WHERE table_id = {tid};"))
    assert pending == 2, f"Expected pending_inserts=2 after rollback, got {pending}"

    run_sql(db_cfg, f"SELECT lamina.reconcile_table({sql_literal(lname)});")
    assert_lamina_matches_oracle(
        db_cfg,
        f"SELECT id, v FROM {lname} ORDER BY id",
        f"SELECT id, v FROM {sql_ident(sch)}.h ORDER BY id",
        ordered=True,
        int_cols=("id",),
    )


@register_test(
    test_id="T1-01-04",
    tier=1,
    bug_ids=("B01",),
    name="B01_savepoint_convert_table_rollback",
    description="SAVEPOINT + convert_table + ROLLBACK TO SAVEPOINT + COMMIT leaves no triggers or disk dir",
)
def test_t1_01_04(ctx: TestContext) -> None:
    ctx.require_extension("savepoint cleanup uses pg_lamina xact/subxact hooks")
    db_cfg = ctx.new_db("t1_01_04")
    sch = ctx.new_schema("sp4", cfg=db_cfg)
    run_sql(db_cfg, f"CREATE TABLE {sql_ident(sch)}.h (id int, v text); INSERT INTO {sql_ident(sch)}.h VALUES (1, 'x');")

    with PostgresSession(db_cfg) as sess:
        sess.execute("BEGIN;")
        sess.execute("SAVEPOINT s1;")
        sess.execute(f"SELECT lamina.convert_table({sql_literal(sch + '.h')}::regclass, 'l_sp4');")
        sess.execute("ROLLBACK TO SAVEPOINT s1;")
        sess.execute("COMMIT;")

    cnt = int(query_scalar(db_cfg, "SELECT count(*) FROM lamina.tables WHERE name = 'l_sp4';"))
    assert cnt == 0, f"Expected 0 lamina.tables rows, got {cnt}"
    trg_cnt = int(
        query_scalar(
            db_cfg,
            f"SELECT count(*) FROM pg_trigger WHERE tgrelid = {sql_literal(sch + '.h')}::regclass AND tgname LIKE '_lamina_%';",
        )
    )
    assert trg_cnt == 0, f"Expected 0 lamina triggers after savepoint rollback, got {trg_cnt}"
    db_dir = ctx.db_storage_dir(db_cfg)
    assert _table_subdirs(db_dir) == [], f"Expected clean db dir, found {_table_subdirs(db_dir)}"
    assert _all_subdirs(db_dir / "_tmp") == [], f"Leaked staging dirs in _tmp: {_all_subdirs(db_dir / '_tmp')}"

    run_sql(db_cfg, f"SELECT lamina.convert_table({sql_literal(sch + '.h')}::regclass, 'l_sp4');")
    assert_lamina_matches_oracle(
        db_cfg,
        "SELECT count(*) AS c FROM l_sp4",
        f"SELECT count(*) AS c FROM {sql_ident(sch)}.h",
        int_cols=("c",),
    )


@register_test(
    test_id="T1-01-05",
    tier=1,
    bug_ids=("B01",),
    name="B01_savepoint_compact_table_rollback",
    description="SAVEPOINT + compact_table + ROLLBACK TO SAVEPOINT + COMMIT preserves original parts",
)
def test_t1_01_05(ctx: TestContext) -> None:
    ctx.require_extension("savepoint cleanup uses pg_lamina xact/subxact hooks")
    db_cfg = ctx.new_db("t1_01_05")
    _, sch, _, lname = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, v text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'a'), (2, 'b');",
        lamina_name="l_sp5",
    )
    run_sql(db_cfg, f"INSERT INTO {sql_ident(sch)}.h VALUES (3, 'c');")
    run_sql(db_cfg, f"SELECT lamina.reconcile_table({sql_literal(lname)});")
    _, tdir, old_pdirs = _table_disk_info(ctx, db_cfg, lname)
    assert len(old_pdirs) == 2, f"Expected 2 part dirs, got {old_pdirs}"

    with PostgresSession(db_cfg) as sess:
        sess.execute("BEGIN;")
        sess.execute("SAVEPOINT s1;")
        sess.execute(f"SELECT lamina.compact_table({sql_literal(lname)});")
        sess.execute("ROLLBACK TO SAVEPOINT s1;")
        sess.execute("COMMIT;")

    for pdir in old_pdirs:
        assert (pdir / "part.meta").exists(), f"Part dir {pdir} missing after compact rollback"
    assert _all_subdirs(tdir) == sorted(p.name for p in old_pdirs)
    assert_lamina_matches_oracle(
        db_cfg,
        f"SELECT id, v FROM {lname} ORDER BY id",
        f"SELECT id, v FROM {sql_ident(sch)}.h ORDER BY id",
        ordered=True,
        int_cols=("id",),
    )


@register_test(
    test_id="T1-01-06",
    tier=1,
    bug_ids=("B01",),
    name="B01_savepoint_delete_tables_release_commit",
    description="SAVEPOINT + DELETE FROM lamina.tables + RELEASE SAVEPOINT + COMMIT removes catalog and disk dirs",
)
def test_t1_01_06(ctx: TestContext) -> None:
    ctx.require_extension("savepoint cleanup uses pg_lamina xact/subxact hooks")
    db_cfg = ctx.new_db("t1_01_06")
    _, sch, _, lname = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, v text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'a');",
        lamina_name="l_sp6",
    )
    _, tdir, _ = _table_disk_info(ctx, db_cfg, lname)

    with PostgresSession(db_cfg) as sess:
        sess.execute("BEGIN;")
        sess.execute("SAVEPOINT s1;")
        sess.execute(f"DELETE FROM lamina.tables WHERE name = {sql_literal(lname)};")
        sess.execute("RELEASE SAVEPOINT s1;")
        sess.execute("COMMIT;")

    assert not tdir.exists(), f"Expected table dir {tdir} to be removed after RELEASE + COMMIT"
    delta_cnt = int(
        query_scalar(
            db_cfg,
            "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = 'lamina' AND c.relname LIKE '_delta_%';",
        )
    )
    assert delta_cnt == 0, f"Expected 0 delta tables after committed DELETE, got {delta_cnt}"


# ===========================================================================
# Bug #2: Concurrent INSERT + Rebuild Race (T1-02-01 .. T1-02-06)
# ===========================================================================


@register_test(
    test_id="T1-02-01",
    tier=1,
    bug_ids=("B02",),
    name="B02_concurrent_insert_during_rebuild",
    description="Concurrent INSERT while rebuild reconcile_table holds transaction must not lose rows",
)
def test_t1_02_01(ctx: TestContext) -> None:
    ctx.require_extension("tests concurrent handle_ingest_trigger + reconcile_table")
    db_cfg = ctx.new_db("t1_02_01")
    _, sch, _, lname = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, v text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'init');",
        lamina_name="l_race1",
    )
    run_sql(db_cfg, f"UPDATE {sql_ident(sch)}.h SET v = 'updated' WHERE id = 1;")

    o1, o2 = run_concurrent_insert_during_rebuild(
        db_cfg,
        schema=sch,
        table_name="h",
        lamina_name=lname,
        sleep_seconds=1.2,
        insert_sql="INSERT INTO h VALUES (999, 'concurrent');",
    )
    assert o1.ok, f"Session 1 failed: {o1.error}"
    assert o2.ok, f"Session 2 failed: {o2.error}"

    run_sql(db_cfg, f"SELECT lamina.reconcile_table({sql_literal(lname)});")
    assert_lamina_matches_oracle(
        db_cfg,
        f"SELECT id, v FROM {lname} ORDER BY id",
        f"SELECT id, v FROM {sql_ident(sch)}.h ORDER BY id",
        ordered=True,
        int_cols=("id",),
    )


@register_test(
    test_id="T1-02-02",
    tier=1,
    bug_ids=("B02",),
    name="B02_concurrent_bulk_insert_during_rebuild",
    description="Concurrent 50-row INSERT during rebuild reconcile_table preserves all 50 rows",
)
def test_t1_02_02(ctx: TestContext) -> None:
    ctx.require_extension("tests concurrent bulk INSERT during rebuild")
    db_cfg = ctx.new_db("t1_02_02")
    _, sch, _, lname = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, v text",
        rows_sql="INSERT INTO {heap} VALUES (0, 'seed');",
        lamina_name="l_race2",
    )
    run_sql(db_cfg, f"UPDATE {sql_ident(sch)}.h SET v = 'dirty' WHERE id = 0;")

    o1, o2 = run_concurrent_insert_during_rebuild(
        db_cfg,
        schema=sch,
        table_name="h",
        lamina_name=lname,
        sleep_seconds=1.2,
        insert_sql="INSERT INTO h SELECT g, 'row_' || g FROM generate_series(1, 50) AS g;",
    )
    assert o1.ok, f"Session 1 failed: {o1.error}"
    assert o2.ok, f"Session 2 failed: {o2.error}"

    run_sql(db_cfg, f"SELECT lamina.reconcile_table({sql_literal(lname)});")
    assert_lamina_matches_oracle(
        db_cfg,
        f"SELECT count(*) AS c, sum(id) AS s FROM {lname}",
        f"SELECT count(*) AS c, sum(id) AS s FROM {sql_ident(sch)}.h",
        int_cols=("c", "s"),
    )


@register_test(
    test_id="T1-02-03",
    tier=1,
    bug_ids=("B02",),
    name="B02_concurrent_insert_during_incremental_reconcile",
    description="Concurrent INSERT during incremental reconcile_table preserves all rows",
)
def test_t1_02_03(ctx: TestContext) -> None:
    ctx.require_extension("tests concurrent INSERT during incremental reconcile")
    db_cfg = ctx.new_db("t1_02_03")
    _, sch, _, lname = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, v text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'seed');",
        lamina_name="l_race3",
    )
    run_sql(db_cfg, f"INSERT INTO {sql_ident(sch)}.h VALUES (2, 'pending');")

    o1, o2 = run_concurrent_insert_during_rebuild(
        db_cfg,
        schema=sch,
        table_name="h",
        lamina_name=lname,
        sleep_seconds=1.0,
        insert_sql="INSERT INTO h VALUES (3, 'concurrent_inc'), (4, 'concurrent_inc2');",
    )
    assert o1.ok, f"Session 1 failed: {o1.error}"
    assert o2.ok, f"Session 2 failed: {o2.error}"

    run_sql(db_cfg, f"SELECT lamina.reconcile_table({sql_literal(lname)});")
    assert_lamina_matches_oracle(
        db_cfg,
        f"SELECT id, v FROM {lname} ORDER BY id",
        f"SELECT id, v FROM {sql_ident(sch)}.h ORDER BY id",
        ordered=True,
        int_cols=("id",),
    )


@register_test(
    test_id="T1-02-04",
    tier=1,
    bug_ids=("B02",),
    name="B02_concurrent_update_during_rebuild",
    description="Concurrent UPDATE during rebuild reconcile_table leaves needs_rebuild=true for next reconcile",
)
def test_t1_02_04(ctx: TestContext) -> None:
    ctx.require_extension("tests concurrent UPDATE during rebuild")
    db_cfg = ctx.new_db("t1_02_04")
    _, sch, _, lname = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, v text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'v0'), (2, 'v0');",
        lamina_name="l_race4",
    )
    run_sql(db_cfg, f"UPDATE {sql_ident(sch)}.h SET v = 'v1' WHERE id = 1;")

    o1, o2 = run_concurrent_insert_during_rebuild(
        db_cfg,
        schema=sch,
        table_name="h",
        lamina_name=lname,
        sleep_seconds=1.0,
        insert_sql="UPDATE h SET v = 'v2_concurrent' WHERE id = 2;",
    )
    assert o1.ok, f"Session 1 failed: {o1.error}"
    assert o2.ok, f"Session 2 failed: {o2.error}"

    run_sql(db_cfg, f"SELECT lamina.reconcile_table({sql_literal(lname)});")
    assert_lamina_matches_oracle(
        db_cfg,
        f"SELECT id, v FROM {lname} ORDER BY id",
        f"SELECT id, v FROM {sql_ident(sch)}.h ORDER BY id",
        ordered=True,
        int_cols=("id",),
    )


@register_test(
    test_id="T1-02-05",
    tier=1,
    bug_ids=("B02",),
    name="B02_concurrent_delete_during_rebuild",
    description="Concurrent DELETE during rebuild reconcile_table leaves needs_rebuild=true and converges after reconcile",
)
def test_t1_02_05(ctx: TestContext) -> None:
    ctx.require_extension("tests concurrent DELETE during rebuild")
    db_cfg = ctx.new_db("t1_02_05")
    _, sch, _, lname = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, v text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'a'), (2, 'b'), (3, 'c');",
        lamina_name="l_race5",
    )
    run_sql(db_cfg, f"UPDATE {sql_ident(sch)}.h SET v = 'a2' WHERE id = 1;")

    o1, o2 = run_concurrent_insert_during_rebuild(
        db_cfg,
        schema=sch,
        table_name="h",
        lamina_name=lname,
        sleep_seconds=1.0,
        insert_sql="DELETE FROM h WHERE id = 3;",
    )
    assert o1.ok, f"Session 1 failed: {o1.error}"
    assert o2.ok, f"Session 2 failed: {o2.error}"

    run_sql(db_cfg, f"SELECT lamina.reconcile_table({sql_literal(lname)});")
    assert_lamina_matches_oracle(
        db_cfg,
        f"SELECT id, v FROM {lname} ORDER BY id",
        f"SELECT id, v FROM {sql_ident(sch)}.h ORDER BY id",
        ordered=True,
        int_cols=("id",),
    )


@register_test(
    test_id="T1-02-06",
    tier=1,
    bug_ids=("B02",),
    name="B02_concurrent_reconciles_and_inserts",
    description="Two concurrent reconcile_table sessions racing with a concurrent batch INSERT session",
)
def test_t1_02_06(ctx: TestContext) -> None:
    ctx.require_extension("tests multi-reconciler + concurrent INSERT")
    db_cfg = ctx.new_db("t1_02_06")
    _, sch, _, lname = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, v text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'seed');",
        lamina_name="l_race6",
    )

    def _reconciler(tag: str) -> None:
        with PostgresSession(db_cfg, application_name=tag) as s:
            for _ in range(4):
                s.execute(f"SELECT lamina.reconcile_table({sql_literal(lname)});")

    def _writer() -> None:
        with PostgresSession(db_cfg, application_name="race_writer") as s:
            s.execute(f"SET search_path TO {sql_ident(sch)}, public;")
            for batch in range(1, 6):
                s.execute(f"INSERT INTO h VALUES ({batch * 10}, 'b{batch}'), ({batch * 10 + 1}, 'b{batch}');")

    outcomes = run_concurrent(
        [
            WorkerTask("rec1", lambda: _reconciler("rec1")),
            WorkerTask("rec2", lambda: _reconciler("rec2")),
            WorkerTask("writer", _writer),
        ],
        use_barrier=True,
        timeout=30.0,
    )
    for out in outcomes:
        assert out.ok, f"Worker {out.name} failed: {out.error}"

    run_sql(db_cfg, f"SELECT lamina.reconcile_table({sql_literal(lname)});")
    assert_lamina_matches_oracle(
        db_cfg,
        f"SELECT count(*) AS c, sum(id) AS s FROM {lname}",
        f"SELECT count(*) AS c, sum(id) AS s FROM {sql_ident(sch)}.h",
        int_cols=("c", "s"),
    )


# ===========================================================================
# Bug #3: SQL 3VL WHERE NOT (<pred>) (T1-03-01 .. T1-03-06)
# ===========================================================================


def _setup_b03_table(ctx: TestContext):
    return ctx.setup_converted_table(
        columns_sql="id int, a int, b int, txt text",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, 0, 1, 'foo'),
            (2, 1, 2, 'barfoo'),
            (3, 2, 3, 'baz'),
            (4, 6, 2, 'hello'),
            (5, NULL, 2, NULL),
            (6, 1, NULL, 'foo_end'),
            (7, NULL, NULL, NULL),
            (8, 0, NULL, '');
        """,
        prefix="b03",
    )


@register_test(
    test_id="T1-03-01",
    tier=1,
    bug_ids=("B03",),
    name="B03_not_eq_with_nulls",
    description="WHERE NOT (a = 0) excludes NULL rows per SQL 3VL",
    requires_extension=False,
)
def test_t1_03_01(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b03_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(*) AS c FROM {lname} WHERE NOT (a = 0)",
        f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE NOT (a = 0)",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
    )


@register_test(
    test_id="T1-03-02",
    tier=1,
    bug_ids=("B03",),
    name="B03_not_gt_and_le_with_nulls",
    description="WHERE NOT (a > 1) and NOT (a <= 1) exclude NULL rows",
    requires_extension=False,
)
def test_t1_03_02(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b03_table(ctx)
    for pred in ("NOT (a > 1)", "NOT (a <= 1)"):
        assert_lamina_matches_oracle(
            cfg,
            f"SELECT id FROM {lname} WHERE {pred} ORDER BY id",
            f"SELECT id FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE {pred} ORDER BY id",
            oracle_only=ctx.oracle_only,
            ordered=True,
            int_cols=("id",),
        )


@register_test(
    test_id="T1-03-03",
    tier=1,
    bug_ids=("B03",),
    name="B03_not_in_with_nulls",
    description="WHERE NOT (a IN (1, 2, 3)) excludes NULL rows",
    requires_extension=False,
)
def test_t1_03_03(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b03_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT id FROM {lname} WHERE NOT (a IN (1, 2, 3)) ORDER BY id",
        f"SELECT id FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE NOT (a IN (1, 2, 3)) ORDER BY id",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("id",),
    )


@register_test(
    test_id="T1-03-04",
    tier=1,
    bug_ids=("B03",),
    name="B03_not_between_with_nulls",
    description="WHERE NOT (a BETWEEN 1 AND 5) excludes NULL rows",
    requires_extension=False,
)
def test_t1_03_04(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b03_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(*) AS c FROM {lname} WHERE NOT (a BETWEEN 1 AND 5)",
        f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE NOT (a BETWEEN 1 AND 5)",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
    )


@register_test(
    test_id="T1-03-05",
    tier=1,
    bug_ids=("B03",),
    name="B03_not_like_with_nulls",
    description="WHERE NOT (txt LIKE '%foo%') excludes NULL rows",
    requires_extension=False,
)
def test_t1_03_05(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b03_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT id FROM {lname} WHERE NOT (txt LIKE '%foo%') ORDER BY id",
        f"SELECT id FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE NOT (txt LIKE '%foo%') ORDER BY id",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("id",),
    )


@register_test(
    test_id="T1-03-06",
    tier=1,
    bug_ids=("B03",),
    name="B03_not_compound_and_or_3vl",
    description="Compound WHERE NOT (a = 1 AND b = 2) and WHERE NOT (a = 1 OR b = 2) match 3VL truth table",
    requires_extension=False,
)
def test_t1_03_06(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b03_table(ctx)
    for pred in ("NOT (a = 1 AND b = 2)", "NOT (a = 1 OR b = 2)"):
        assert_lamina_matches_oracle(
            cfg,
            f"SELECT id FROM {lname} WHERE {pred} ORDER BY id",
            f"SELECT id FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE {pred} ORDER BY id",
            oracle_only=ctx.oracle_only,
            ordered=True,
            int_cols=("id",),
        )


# ===========================================================================
# Bug #4: COUNT(DISTINCT <double precision>) (T1-04-01 .. T1-04-06)
# ===========================================================================


def _setup_b04_table(ctx: TestContext, *, with_nulls: bool = True):
    rows = """
        INSERT INTO {heap} VALUES
            (1, 1, 'a', 1.5),
            (2, 1, 'a', 2.5),
            (3, 1, 'a', 1.5),
            (4, 2, 'b', 3.25),
            (5, 2, 'b', 4.75),
            (6, 3, 'a', 1.5);
    """
    if with_nulls:
        rows += """
        INSERT INTO {heap} VALUES
            (7, 1, 'a', NULL),
            (8, 2, 'b', NULL),
            (9, 4, 'c', NULL);
        """
    return ctx.setup_converted_table(
        columns_sql="id int, k int, tag text, f double precision",
        rows_sql=rows,
        prefix="b04",
    )


@register_test(
    test_id="T1-04-01",
    tier=1,
    bug_ids=("B04",),
    name="B04_count_distinct_f64_ungrouped",
    description="Ungrouped COUNT(DISTINCT f64) returns true distinct count (non-zero)",
    requires_extension=False,
)
def test_t1_04_01(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b04_table(ctx, with_nulls=False)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(DISTINCT f) AS d FROM {lname}",
        f"SELECT count(DISTINCT f) AS d FROM {sql_ident(sch)}.{sql_ident(hname)}",
        oracle_only=ctx.oracle_only,
        int_cols=("d",),
    )


@register_test(
    test_id="T1-04-02",
    tier=1,
    bug_ids=("B04",),
    name="B04_count_distinct_f64_with_nulls",
    description="Ungrouped COUNT(DISTINCT f64) excludes NULLs",
    requires_extension=False,
)
def test_t1_04_02(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b04_table(ctx, with_nulls=True)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(DISTINCT f) AS d FROM {lname}",
        f"SELECT count(DISTINCT f) AS d FROM {sql_ident(sch)}.{sql_ident(hname)}",
        oracle_only=ctx.oracle_only,
        int_cols=("d",),
    )


@register_test(
    test_id="T1-04-03",
    tier=1,
    bug_ids=("B04",),
    name="B04_count_distinct_f64_groupby_int",
    description="GROUP BY int key with COUNT(DISTINCT f64)",
    requires_extension=False,
)
def test_t1_04_03(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b04_table(ctx, with_nulls=True)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT k, count(DISTINCT f) AS d FROM {lname} GROUP BY k ORDER BY k",
        f"SELECT k, count(DISTINCT f) AS d FROM {sql_ident(sch)}.{sql_ident(hname)} GROUP BY k ORDER BY k",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("k", "d"),
    )


@register_test(
    test_id="T1-04-04",
    tier=1,
    bug_ids=("B04",),
    name="B04_count_distinct_f64_groupby_text",
    description="GROUP BY text key with COUNT(DISTINCT f64)",
    requires_extension=False,
)
def test_t1_04_04(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b04_table(ctx, with_nulls=True)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT tag, count(DISTINCT f) AS d FROM {lname} GROUP BY tag ORDER BY tag",
        f"SELECT tag, count(DISTINCT f) AS d FROM {sql_ident(sch)}.{sql_ident(hname)} GROUP BY tag ORDER BY tag",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("d",),
    )


@register_test(
    test_id="T1-04-05",
    tier=1,
    bug_ids=("B04",),
    name="B04_count_distinct_f64_filtered",
    description="Filtered COUNT(DISTINCT f64) WHERE k > 1",
    requires_extension=False,
)
def test_t1_04_05(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b04_table(ctx, with_nulls=True)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(DISTINCT f) AS d FROM {lname} WHERE k > 1",
        f"SELECT count(DISTINCT f) AS d FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE k > 1",
        oracle_only=ctx.oracle_only,
        int_cols=("d",),
    )


@register_test(
    test_id="T1-04-06",
    tier=1,
    bug_ids=("B04",),
    name="B04_count_distinct_f64_combined_aggs",
    description="Combined COUNT(DISTINCT f), SUM(f), MIN(f), MAX(f)",
    requires_extension=False,
)
def test_t1_04_06(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b04_table(ctx, with_nulls=True)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(DISTINCT f) AS d, sum(f) AS s, min(f) AS lo, max(f) AS hi FROM {lname}",
        f"SELECT count(DISTINCT f) AS d, sum(f) AS s, min(f) AS lo, max(f) AS hi FROM {sql_ident(sch)}.{sql_ident(hname)}",
        oracle_only=ctx.oracle_only,
        int_cols=("d",),
        float_cols=("s", "lo", "hi"),
    )


# ===========================================================================
# Bug #5: COUNT(NULL) & COUNT(DISTINCT NULL) (T1-05-01 .. T1-05-06)
# ===========================================================================


def _setup_b05_table(ctx: TestContext, *, empty: bool = False):
    rows = "" if empty else "INSERT INTO {heap} VALUES (1, 10), (2, 10), (3, 20), (4, -5);"
    return ctx.setup_converted_table(
        columns_sql="id int, k int",
        rows_sql=rows,
        prefix="b05",
    )


@register_test(
    test_id="T1-05-01",
    tier=1,
    bug_ids=("B05",),
    name="B05_count_null_ungrouped",
    description="Ungrouped COUNT(NULL) on non-empty table returns 0",
    requires_extension=False,
)
def test_t1_05_01(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b05_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(NULL) AS c FROM {lname}",
        f"SELECT count(NULL) AS c FROM {sql_ident(sch)}.{sql_ident(hname)}",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
    )


@register_test(
    test_id="T1-05-02",
    tier=1,
    bug_ids=("B05",),
    name="B05_count_null_alongside_star_and_1",
    description="COUNT(NULL) alongside COUNT(*) and COUNT(1) returns 0, N, N",
    requires_extension=False,
)
def test_t1_05_02(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b05_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(NULL) AS cn, count(*) AS cs, count(1) AS c1 FROM {lname}",
        f"SELECT count(NULL) AS cn, count(*) AS cs, count(1) AS c1 FROM {sql_ident(sch)}.{sql_ident(hname)}",
        oracle_only=ctx.oracle_only,
        int_cols=("cn", "cs", "c1"),
    )


@register_test(
    test_id="T1-05-03",
    tier=1,
    bug_ids=("B05",),
    name="B05_count_null_filtered",
    description="Filtered COUNT(NULL) WHERE id > 0 returns 0",
    requires_extension=False,
)
def test_t1_05_03(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b05_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(NULL) AS c FROM {lname} WHERE id > 0",
        f"SELECT count(NULL) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE id > 0",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
    )


@register_test(
    test_id="T1-05-04",
    tier=1,
    bug_ids=("B05",),
    name="B05_count_null_grouped",
    description="GROUP BY k with COUNT(NULL) returns 0 per group",
    requires_extension=False,
)
def test_t1_05_04(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b05_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT k, count(NULL) AS c FROM {lname} GROUP BY k ORDER BY k",
        f"SELECT k, count(NULL) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} GROUP BY k ORDER BY k",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("k", "c"),
    )


@register_test(
    test_id="T1-05-05",
    tier=1,
    bug_ids=("B05",),
    name="B05_count_distinct_null",
    description="COUNT(DISTINCT NULL) ungrouped and grouped returns 0",
    requires_extension=False,
)
def test_t1_05_05(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b05_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(DISTINCT NULL) AS cd FROM {lname}",
        f"SELECT count(DISTINCT NULL::int) AS cd FROM {sql_ident(sch)}.{sql_ident(hname)}",
        oracle_only=ctx.oracle_only,
        int_cols=("cd",),
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT k, count(DISTINCT NULL) AS cd FROM {lname} GROUP BY k ORDER BY k",
        f"SELECT k, count(DISTINCT NULL::int) AS cd FROM {sql_ident(sch)}.{sql_ident(hname)} GROUP BY k ORDER BY k",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("k", "cd"),
    )


@register_test(
    test_id="T1-05-06",
    tier=1,
    bug_ids=("B05",),
    name="B05_count_null_empty_table",
    description="COUNT(NULL) on empty 0-row table returns 0",
    requires_extension=False,
)
def test_t1_05_06(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b05_table(ctx, empty=True)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(NULL) AS c FROM {lname}",
        f"SELECT count(NULL) AS c FROM {sql_ident(sch)}.{sql_ident(hname)}",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
    )


# ===========================================================================
# Bug #6: NaN in double precision (T1-06-01 .. T1-06-06)
# ===========================================================================


@register_test(
    test_id="T1-06-01",
    tier=1,
    bug_ids=("B06",),
    name="B06_nan_unfiltered_fastpath_aggs",
    description="Unfiltered MIN/MAX/SUM/AVG on [1.0, NaN] propagates NaN correctly",
    requires_extension=False,
)
def test_t1_06_01(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="id int, f double precision",
        rows_sql="INSERT INTO {heap} VALUES (1, 1.0), (2, 'NaN'::double precision);",
        prefix="b06_1",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT min(f) AS mn, max(f) AS mx, sum(f) AS sm, avg(f) AS av FROM {lname}",
        f"SELECT min(f) AS mn, max(f) AS mx, sum(f) AS sm, avg(f) AS av FROM {sql_ident(sch)}.{sql_ident(hname)}",
        oracle_only=ctx.oracle_only,
        float_cols=("mn", "mx", "sm", "av"),
    )


@register_test(
    test_id="T1-06-02",
    tier=1,
    bug_ids=("B06",),
    name="B06_nan_zonemap_pruning",
    description="WHERE f > 2.0 and WHERE f <> 1.0 do not falsely prune granule containing NaN",
    requires_extension=False,
)
def test_t1_06_02(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="id int, f double precision",
        rows_sql="INSERT INTO {heap} VALUES (1, 1.0), (2, 'NaN'::double precision);",
        prefix="b06_2",
    )
    for cond in ("f > 2.0", "f <> 1.0"):
        assert_lamina_matches_oracle(
            cfg,
            f"SELECT count(*) AS c FROM {lname} WHERE {cond}",
            f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE {cond}",
            oracle_only=ctx.oracle_only,
            int_cols=("c",),
        )


@register_test(
    test_id="T1-06-03",
    tier=1,
    bug_ids=("B06",),
    name="B06_nan_gt_large_finite",
    description="WHERE f > 1e308 matches NaN row and excludes finite 1.0",
    requires_extension=False,
)
def test_t1_06_03(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="id int, f double precision",
        rows_sql="INSERT INTO {heap} VALUES (1, 1.0), (2, 1e308), (3, 'NaN'::double precision);",
        prefix="b06_3",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(*) AS c FROM {lname} WHERE f > 1e308",
        f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE f > 1e308",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
    )


@register_test(
    test_id="T1-06-04",
    tier=1,
    bug_ids=("B06",),
    name="B06_nan_groupby_aggs",
    description="GROUP BY k with MIN/MAX/SUM/AVG propagates NaN per group",
    requires_extension=False,
)
def test_t1_06_04(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="id int, k int, f double precision",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, 1, 2.0),
            (2, 1, 'NaN'::double precision),
            (3, 2, 'NaN'::double precision),
            (4, 3, 4.0),
            (5, 3, 6.0);
        """,
        prefix="b06_4",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT k, min(f) AS mn, max(f) AS mx, sum(f) AS sm, avg(f) AS av FROM {lname} GROUP BY k ORDER BY k",
        f"SELECT k, min(f) AS mn, max(f) AS mx, sum(f) AS sm, avg(f) AS av FROM {sql_ident(sch)}.{sql_ident(hname)} GROUP BY k ORDER BY k",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("k",),
        float_cols=("mn", "mx", "sm", "av"),
    )


@register_test(
    test_id="T1-06-05",
    tier=1,
    bug_ids=("B06",),
    name="B06_nan_groupby_float_key",
    description="GROUP BY f merges all NaNs into a single group ordered last in ASC",
    requires_extension=False,
)
def test_t1_06_05(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="id int, f double precision",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, 'NaN'::double precision),
            (2, 5.0),
            (3, 'NaN'::double precision),
            (4, 5.0),
            (5, NULL);
        """,
        prefix="b06_5",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT f, count(*) AS c FROM {lname} GROUP BY f ORDER BY f ASC NULLS LAST",
        f"SELECT f, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} GROUP BY f ORDER BY f ASC NULLS LAST",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("c",),
        float_cols=("f",),
    )


@register_test(
    test_id="T1-06-06",
    tier=1,
    bug_ids=("B06",),
    name="B06_nan_inf_order_by",
    description="ORDER BY f ASC/DESC NULLS FIRST/LAST with NaN, Infinity, -Infinity, NULL",
    requires_extension=False,
)
def test_t1_06_06(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="id int, f double precision",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, 'NaN'::double precision),
            (2, 'Infinity'::double precision),
            (3, '-Infinity'::double precision),
            (4, 0.0),
            (5, NULL),
            (6, -1.5);
        """,
        prefix="b06_6",
    )
    for ob in ("f ASC, id ASC", "f DESC NULLS FIRST, id ASC", "f ASC NULLS FIRST, id ASC"):
        assert_lamina_matches_oracle(
            cfg,
            f"SELECT id, f FROM {lname} ORDER BY {ob} LIMIT 20",
            f"SELECT id, f FROM {sql_ident(sch)}.{sql_ident(hname)} ORDER BY {ob} LIMIT 20",
            oracle_only=ctx.oracle_only,
            ordered=True,
            int_cols=("id",),
            float_cols=("f",),
        )


# ===========================================================================
# Bug #7: -0.0 vs 0.0 Equality, Ordering & Grouping (T1-07-01 .. T1-07-06)
# ===========================================================================


def _setup_b07_table(ctx: TestContext):
    return ctx.setup_converted_table(
        columns_sql="id int, f double precision",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, -0.0::double precision),
            (2, 0.0::double precision),
            (3, -1.0::double precision),
            (4, 1.0::double precision),
            (5, NULL);
        """,
        prefix="b07",
    )


@register_test(
    test_id="T1-07-01",
    tier=1,
    bug_ids=("B07",),
    name="B07_neg_zero_eq",
    description="WHERE f = 0.0 and WHERE f = -0.0 match both -0.0 and 0.0",
    requires_extension=False,
)
def test_t1_07_01(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b07_table(ctx)
    for cond in ("f = 0.0", "f = -0.0"):
        assert_lamina_matches_oracle(
            cfg,
            f"SELECT count(*) AS c FROM {lname} WHERE {cond}",
            f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE {cond}",
            oracle_only=ctx.oracle_only,
            int_cols=("c",),
        )


@register_test(
    test_id="T1-07-02",
    tier=1,
    bug_ids=("B07",),
    name="B07_neg_zero_lt_gt",
    description="WHERE f < 0.0 excludes -0.0 and WHERE f > 0.0 excludes -0.0",
    requires_extension=False,
)
def test_t1_07_02(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b07_table(ctx)
    for cond in ("f < 0.0", "f > 0.0"):
        assert_lamina_matches_oracle(
            cfg,
            f"SELECT count(*) AS c FROM {lname} WHERE {cond}",
            f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE {cond}",
            oracle_only=ctx.oracle_only,
            int_cols=("c",),
        )


@register_test(
    test_id="T1-07-03",
    tier=1,
    bug_ids=("B07",),
    name="B07_neg_zero_groupby",
    description="GROUP BY f merges -0.0 and 0.0 into a single group",
    requires_extension=False,
)
def test_t1_07_03(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b07_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT f, count(*) AS c FROM {lname} WHERE f = 0.0 GROUP BY f",
        f"SELECT f, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE f = 0.0 GROUP BY f",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
        float_cols=("f",),
    )


@register_test(
    test_id="T1-07-04",
    tier=1,
    bug_ids=("B07",),
    name="B07_neg_zero_count_distinct",
    description="COUNT(DISTINCT f) counts -0.0 and 0.0 as 1 distinct value",
    requires_extension=False,
)
def test_t1_07_04(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b07_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(DISTINCT f) AS d FROM {lname} WHERE f = 0.0",
        f"SELECT count(DISTINCT f) AS d FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE f = 0.0",
        oracle_only=ctx.oracle_only,
        int_cols=("d",),
    )


@register_test(
    test_id="T1-07-05",
    tier=1,
    bug_ids=("B07",),
    name="B07_neg_zero_between_and_in",
    description="BETWEEN -0.0 AND 0.0 and IN (0.0) match both -0.0 and 0.0",
    requires_extension=False,
)
def test_t1_07_05(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b07_table(ctx)
    for cond in ("f BETWEEN -0.0 AND 0.0", "f IN (0.0)"):
        assert_lamina_matches_oracle(
            cfg,
            f"SELECT count(*) AS c FROM {lname} WHERE {cond}",
            f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE {cond}",
            oracle_only=ctx.oracle_only,
            int_cols=("c",),
        )


@register_test(
    test_id="T1-07-06",
    tier=1,
    bug_ids=("B07",),
    name="B07_neg_zero_order_by_tie_break",
    description="ORDER BY f ASC, id ASC treats -0.0 == 0.0 so id breaks ties",
    requires_extension=False,
)
def test_t1_07_06(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="id int, f double precision",
        rows_sql="INSERT INTO {heap} VALUES (2, 0.0), (1, -0.0), (3, 0.0), (0, -0.0);",
        prefix="b07_6",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT id FROM {lname} ORDER BY f ASC, id ASC",
        f"SELECT id FROM {sql_ident(sch)}.{sql_ident(hname)} ORDER BY f ASC, id ASC",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("id",),
    )


# ===========================================================================
# Bug #8: GROUP BY SUM(bigint) & SUM(bigint + k) Overflow (T1-08-01 .. T1-08-06)
# ===========================================================================


@register_test(
    test_id="T1-08-01",
    tier=1,
    bug_ids=("B08",),
    name="B08_groupby_sum_bigint_2x5e18",
    description="GROUP BY k SUM(bi) exceeding i64::MAX (2 * 5e18) errors or widens cleanly",
    requires_extension=False,
)
def test_t1_08_01(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="k int, bi bigint",
        rows_sql="INSERT INTO {heap} VALUES (1, 5000000000000000000), (1, 5000000000000000000);",
        prefix="b08_1",
    )
    assert_overflow_safe(
        cfg,
        f"SELECT k, sum(bi) AS s FROM {lname} GROUP BY k",
        f"SELECT k, sum(bi::numeric) AS s FROM {sql_ident(sch)}.{sql_ident(hname)} GROUP BY k",
        oracle_only=ctx.oracle_only,
        int_cols=("k",),
        numeric_cols=("s",),
    )


@register_test(
    test_id="T1-08-02",
    tier=1,
    bug_ids=("B08",),
    name="B08_groupby_sum_bigint_6_rows",
    description="GROUP BY k SUM(bi) across 6 rows of 9.22e18 never wraps to negative",
    requires_extension=False,
)
def test_t1_08_02(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="k int, bi bigint",
        rows_sql="""
        INSERT INTO {heap}
        SELECT 1, 9223372036854775807::bigint FROM generate_series(1, 6);
        """,
        prefix="b08_2",
    )
    assert_overflow_safe(
        cfg,
        f"SELECT k, sum(bi) AS s FROM {lname} GROUP BY k",
        f"SELECT k, sum(bi::numeric) AS s FROM {sql_ident(sch)}.{sql_ident(hname)} GROUP BY k",
        oracle_only=ctx.oracle_only,
        int_cols=("k",),
        numeric_cols=("s",),
    )


@register_test(
    test_id="T1-08-03",
    tier=1,
    bug_ids=("B08",),
    name="B08_groupby_sum_bigint_plus_const",
    description="GROUP BY k SUM(bi + 1) at i64::MAX never wraps in v + add_const",
    requires_extension=False,
)
def test_t1_08_03(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="k int, bi bigint",
        rows_sql="INSERT INTO {heap} VALUES (1, 9223372036854775807);",
        prefix="b08_3",
    )
    assert_overflow_safe(
        cfg,
        f"SELECT k, sum(bi + 1) AS s FROM {lname} GROUP BY k",
        f"SELECT k, sum(bi::numeric + 1) AS s FROM {sql_ident(sch)}.{sql_ident(hname)} GROUP BY k",
        oracle_only=ctx.oracle_only,
        int_cols=("k",),
        numeric_cols=("s",),
    )


@register_test(
    test_id="T1-08-04",
    tier=1,
    bug_ids=("B08",),
    name="B08_groupby_two_keys_inlinenumacc_overflow",
    description="GROUP BY (k1, k2) InlineNumAcc path SUM(bi) overflow",
    requires_extension=False,
)
def test_t1_08_04(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="k1 int, k2 int, bi bigint",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, 10, 6000000000000000000),
            (1, 10, 6000000000000000000),
            (2, 20, 42);
        """,
        prefix="b08_4",
    )
    assert_overflow_safe(
        cfg,
        f"SELECT k1, k2, sum(bi) AS s, count(*) AS c FROM {lname} GROUP BY k1, k2 ORDER BY k1, k2",
        f"SELECT k1, k2, sum(bi::numeric) AS s, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} GROUP BY k1, k2 ORDER BY k1, k2",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("k1", "k2", "c"),
        numeric_cols=("s",),
    )


@register_test(
    test_id="T1-08-05",
    tier=1,
    bug_ids=("B08",),
    name="B08_ungrouped_sum_bigint_overflow",
    description="Ungrouped SUM(bi) and SUM(bi + 1) exceeding i64::MAX",
    requires_extension=False,
)
def test_t1_08_05(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="bi bigint",
        rows_sql="INSERT INTO {heap} VALUES (9223372036854775807), (9223372036854775807);",
        prefix="b08_5",
    )
    assert_overflow_safe(
        cfg,
        f"SELECT sum(bi) AS s FROM {lname}",
        f"SELECT sum(bi::numeric) AS s FROM {sql_ident(sch)}.{sql_ident(hname)}",
        oracle_only=ctx.oracle_only,
        numeric_cols=("s",),
    )
    assert_overflow_safe(
        cfg,
        f"SELECT sum(bi + 1) AS s FROM {lname}",
        f"SELECT sum(bi::numeric + 1) AS s FROM {sql_ident(sch)}.{sql_ident(hname)}",
        oracle_only=ctx.oracle_only,
        numeric_cols=("s",),
    )


@register_test(
    test_id="T1-08-06",
    tier=1,
    bug_ids=("B08",),
    name="B08_groupby_sum_bigint_negative_overflow",
    description="Negative overflow in GROUP BY SUM(bi) below i64::MIN",
    requires_extension=False,
)
def test_t1_08_06(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="k int, bi bigint",
        rows_sql="INSERT INTO {heap} VALUES (1, -5000000000000000000), (1, -5000000000000000000);",
        prefix="b08_6",
    )
    assert_overflow_safe(
        cfg,
        f"SELECT k, sum(bi) AS s FROM {lname} GROUP BY k",
        f"SELECT k, sum(bi::numeric) AS s FROM {sql_ident(sch)}.{sql_ident(hname)} GROUP BY k",
        oracle_only=ctx.oracle_only,
        int_cols=("k",),
        numeric_cols=("s",),
    )


# ===========================================================================
# Bug #9: GROUP BY col + const Overflow (T1-09-01 .. T1-09-06)
# ===========================================================================


@register_test(
    test_id="T1-09-01",
    tier=1,
    bug_ids=("B09",),
    name="B09_groupby_i16_max_plus_1",
    description="GROUP BY s + 1 on smallint 32767 errors or widens to 32768 (never -32768)",
    requires_extension=False,
)
def test_t1_09_01(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="s smallint",
        rows_sql="INSERT INTO {heap} VALUES (32767), (32767);",
        prefix="b09_1",
    )
    assert_overflow_safe(
        cfg,
        f"SELECT s + 1 AS sp1, count(*) AS c FROM {lname} WHERE s = 32767 GROUP BY s + 1",
        f"SELECT s::bigint + 1 AS sp1, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE s = 32767 GROUP BY s::bigint + 1",
        oracle_only=ctx.oracle_only,
        int_cols=("sp1", "c"),
    )


@register_test(
    test_id="T1-09-02",
    tier=1,
    bug_ids=("B09",),
    name="B09_groupby_i16_min_minus_1",
    description="GROUP BY s - 1 on smallint -32768 errors or widens to -32769 (never 32767)",
    requires_extension=False,
)
def test_t1_09_02(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="s smallint",
        rows_sql="INSERT INTO {heap} VALUES (-32768);",
        prefix="b09_2",
    )
    assert_overflow_safe(
        cfg,
        f"SELECT s - 1 AS sm1, count(*) AS c FROM {lname} WHERE s = -32768 GROUP BY s - 1",
        f"SELECT s::bigint - 1 AS sm1, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE s = -32768 GROUP BY s::bigint - 1",
        oracle_only=ctx.oracle_only,
        int_cols=("sm1", "c"),
    )


@register_test(
    test_id="T1-09-03",
    tier=1,
    bug_ids=("B09",),
    name="B09_groupby_i32_max_plus_1",
    description="GROUP BY i + 1 on integer 2147483647 errors or widens to 2147483648",
    requires_extension=False,
)
def test_t1_09_03(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="i integer",
        rows_sql="INSERT INTO {heap} VALUES (2147483647);",
        prefix="b09_3",
    )
    assert_overflow_safe(
        cfg,
        f"SELECT i + 1 AS ip1, count(*) AS c FROM {lname} WHERE i = 2147483647 GROUP BY i + 1",
        f"SELECT i::bigint + 1 AS ip1, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE i = 2147483647 GROUP BY i::bigint + 1",
        oracle_only=ctx.oracle_only,
        int_cols=("ip1", "c"),
    )


@register_test(
    test_id="T1-09-04",
    tier=1,
    bug_ids=("B09",),
    name="B09_groupby_i32_min_minus_1",
    description="GROUP BY i - 1 on integer -2147483648 errors or widens to -2147483649",
    requires_extension=False,
)
def test_t1_09_04(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="i integer",
        rows_sql="INSERT INTO {heap} VALUES (-2147483648);",
        prefix="b09_4",
    )
    assert_overflow_safe(
        cfg,
        f"SELECT i - 1 AS im1, count(*) AS c FROM {lname} WHERE i = -2147483648 GROUP BY i - 1",
        f"SELECT i::bigint - 1 AS im1, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE i = -2147483648 GROUP BY i::bigint - 1",
        oracle_only=ctx.oracle_only,
        int_cols=("im1", "c"),
    )


@register_test(
    test_id="T1-09-05",
    tier=1,
    bug_ids=("B09",),
    name="B09_groupby_i64_max_plus_1",
    description="GROUP BY bi + 1 on bigint 9223372036854775807 errors or widens cleanly",
    requires_extension=False,
)
def test_t1_09_05(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="bi bigint",
        rows_sql="INSERT INTO {heap} VALUES (9223372036854775807);",
        prefix="b09_5",
    )
    assert_overflow_safe(
        cfg,
        f"SELECT bi + 1 AS bp1, count(*) AS c FROM {lname} WHERE bi = 9223372036854775807 GROUP BY bi + 1",
        f"SELECT bi::numeric + 1 AS bp1, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE bi = 9223372036854775807 GROUP BY bi::numeric + 1",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
        numeric_cols=("bp1",),
    )


@register_test(
    test_id="T1-09-06",
    tier=1,
    bug_ids=("B09",),
    name="B09_groupby_i16_non_overflow_and_overflow",
    description="GROUP BY s + 100 merges non-overflowing 32600+100 and handles overflowing 32700+100 safely",
    requires_extension=False,
)
def test_t1_09_06(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="s smallint",
        rows_sql="INSERT INTO {heap} VALUES (32600), (32600), (32700);",
        prefix="b09_6",
    )
    # Non-overflowing subset must always succeed and match PG17
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT s + 100 AS k, count(*) AS c FROM {lname} WHERE s = 32600 GROUP BY s + 100 ORDER BY k",
        f"SELECT s::bigint + 100 AS k, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE s = 32600 GROUP BY s::bigint + 100 ORDER BY k",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("k", "c"),
    )
    # Full set including 32700 + 100 must follow Flexible Oracle (never wrap to -32736)
    assert_overflow_safe(
        cfg,
        f"SELECT s + 100 AS k, count(*) AS c FROM {lname} GROUP BY s + 100 ORDER BY k",
        f"SELECT s::bigint + 100 AS k, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} GROUP BY s::bigint + 100 ORDER BY k",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("k", "c"),
    )


# ===========================================================================
# Bug #10: DROP EXTENSION / TRUNCATE Cleanup (T1-10-01 .. T1-10-06)
# ===========================================================================


@register_test(
    test_id="T1-10-01",
    tier=1,
    bug_ids=("B10",),
    name="B10_drop_extension_cascade_recreate",
    description="DROP EXTENSION pg_lamina CASCADE removes disk files so CREATE EXTENSION + convert_table succeeds",
)
def test_t1_10_01(ctx: TestContext) -> None:
    ctx.require_extension("extension drop cleanup requires pg_lamina")
    db_cfg = ctx.new_db("t1_10_01")
    _, sch, _, lname = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, v text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'a'), (2, 'b');",
        lamina_name="t1",
    )
    db_dir = ctx.db_storage_dir(db_cfg)
    assert _table_subdirs(db_dir), f"Expected table storage subdirs under {db_dir}"

    run_sql(db_cfg, "DROP EXTENSION pg_lamina CASCADE;")
    assert _all_subdirs(db_dir) == [], f"Orphaned dirs left after DROP EXTENSION CASCADE: {_all_subdirs(db_dir)}"
    trg_cnt = int(
        query_scalar(
            db_cfg,
            f"SELECT count(*) FROM pg_trigger WHERE tgrelid = {sql_literal(sch + '.h')}::regclass AND tgname LIKE '_lamina_%';",
        )
    )
    assert trg_cnt == 0, f"Orphaned triggers left after DROP EXTENSION: {trg_cnt}"

    run_sql(db_cfg, "CREATE EXTENSION pg_lamina;")
    run_sql(db_cfg, f"SELECT lamina.convert_table({sql_literal(sch + '.h')}::regclass, 't1');")
    assert_lamina_matches_oracle(
        db_cfg,
        "SELECT id, v FROM t1 ORDER BY id",
        f"SELECT id, v FROM {sql_ident(sch)}.h ORDER BY id",
        ordered=True,
        int_cols=("id",),
    )


@register_test(
    test_id="T1-10-02",
    tier=1,
    bug_ids=("B10",),
    name="B10_truncate_lamina_tables_cascade",
    description="TRUNCATE lamina.tables CASCADE cleans disk files, deltas, and triggers",
)
def test_t1_10_02(ctx: TestContext) -> None:
    ctx.require_extension("TRUNCATE lamina.tables cleanup requires pg_lamina")
    db_cfg = ctx.new_db("t1_10_02")
    _, sch, _, lname = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, v text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'a');",
        lamina_name="t1",
    )
    db_dir = ctx.db_storage_dir(db_cfg)
    run_sql(db_cfg, "TRUNCATE lamina.tables CASCADE;")
    assert _table_subdirs(db_dir) == [], f"Orphaned table dirs left after TRUNCATE: {_table_subdirs(db_dir)}"
    assert _all_subdirs(db_dir / "_tmp") == [], f"Leaked staging dirs in _tmp after TRUNCATE: {_all_subdirs(db_dir / '_tmp')}"
    trg_cnt = int(
        query_scalar(
            db_cfg,
            f"SELECT count(*) FROM pg_trigger WHERE tgrelid = {sql_literal(sch + '.h')}::regclass AND tgname LIKE '_lamina_%';",
        )
    )
    assert trg_cnt == 0, f"Orphaned triggers left after TRUNCATE: {trg_cnt}"

    run_sql(db_cfg, f"SELECT lamina.convert_table({sql_literal(sch + '.h')}::regclass, 't2');")
    assert_lamina_matches_oracle(
        db_cfg,
        "SELECT id, v FROM t2 ORDER BY id",
        f"SELECT id, v FROM {sql_ident(sch)}.h ORDER BY id",
        ordered=True,
        int_cols=("id",),
    )


@register_test(
    test_id="T1-10-03",
    tier=1,
    bug_ids=("B10",),
    name="B10_drop_extension_rollback_vs_commit",
    description="Rolled back DROP EXTENSION preserves files; committed DROP EXTENSION cleans files",
)
def test_t1_10_03(ctx: TestContext) -> None:
    ctx.require_extension("extension drop transaction semantics require pg_lamina")
    db_cfg = ctx.new_db("t1_10_03")
    _, sch, _, lname = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, v text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'keep');",
        lamina_name="t1",
    )
    db_dir = ctx.db_storage_dir(db_cfg)

    with PostgresSession(db_cfg) as sess:
        sess.execute("BEGIN;")
        sess.execute("DROP EXTENSION pg_lamina CASCADE;")
        sess.execute("ROLLBACK;")

    assert _table_subdirs(db_dir), "Table files were deleted despite ROLLBACK of DROP EXTENSION!"
    assert_lamina_matches_oracle(
        db_cfg,
        "SELECT id, v FROM t1 ORDER BY id",
        f"SELECT id, v FROM {sql_ident(sch)}.h ORDER BY id",
        ordered=True,
        int_cols=("id",),
    )

    run_sql(db_cfg, "DROP EXTENSION pg_lamina CASCADE;")
    assert _all_subdirs(db_dir) == [], "Files remained after committed DROP EXTENSION!"


@register_test(
    test_id="T1-10-04",
    tier=1,
    bug_ids=("B10",),
    name="B10_drop_extension_multi_table_multi_part",
    description="Multi-table and multi-part DROP EXTENSION CASCADE cleans all storage and delta tables",
)
def test_t1_10_04(ctx: TestContext) -> None:
    ctx.require_extension("extension drop cleanup requires pg_lamina")
    db_cfg = ctx.new_db("t1_10_04")
    sch = ctx.new_schema("multi", cfg=db_cfg)
    for idx in (1, 2, 3):
        run_sql(
            db_cfg,
            f"CREATE TABLE {sql_ident(sch)}.h{idx} (id int); "
            f"INSERT INTO {sql_ident(sch)}.h{idx} VALUES (1); "
            f"SELECT lamina.convert_table({sql_literal(f'{sch}.h{idx}')}::regclass, 't{idx}'); "
            f"INSERT INTO {sql_ident(sch)}.h{idx} VALUES (2); "
            f"SELECT lamina.reconcile_table('t{idx}');",
        )
    db_dir = ctx.db_storage_dir(db_cfg)
    assert len(_table_subdirs(db_dir)) == 3, f"Expected 3 table dirs, got {_table_subdirs(db_dir)}"

    run_sql(db_cfg, "DROP EXTENSION pg_lamina CASCADE;")
    assert _all_subdirs(db_dir) == [], f"Orphaned dirs after multi-table DROP EXTENSION: {_all_subdirs(db_dir)}"
    run_sql(db_cfg, "CREATE EXTENSION pg_lamina;")
    run_sql(db_cfg, f"SELECT lamina.convert_table({sql_literal(sch + '.h1')}::regclass, 't1_new');")


@register_test(
    test_id="T1-10-05",
    tier=1,
    bug_ids=("B10",),
    name="B10_truncate_restart_identity_reuse_id1",
    description="TRUNCATE lamina.tables RESTART IDENTITY CASCADE allows immediate reuse of table_id=1",
)
def test_t1_10_05(ctx: TestContext) -> None:
    ctx.require_extension("TRUNCATE RESTART IDENTITY requires pg_lamina")
    db_cfg = ctx.new_db("t1_10_05")
    _, sch, _, _ = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, v text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'a');",
        lamina_name="t1",
    )
    run_sql(db_cfg, "TRUNCATE lamina.tables RESTART IDENTITY CASCADE;")
    run_sql(db_cfg, f"SELECT lamina.convert_table({sql_literal(sch + '.h')}::regclass, 't1');")
    tid = int(query_scalar(db_cfg, "SELECT id FROM lamina.tables WHERE name = 't1';"))
    assert tid == 1, f"Expected reused table_id=1, got {tid}"
    assert_lamina_matches_oracle(
        db_cfg,
        "SELECT id, v FROM t1 ORDER BY id",
        f"SELECT id, v FROM {sql_ident(sch)}.h ORDER BY id",
        ordered=True,
        int_cols=("id",),
    )


@register_test(
    test_id="T1-10-06",
    tier=1,
    bug_ids=("B10",),
    name="B10_drop_extension_dirty_state",
    description="DROP EXTENSION CASCADE after dirty INSERT/UPDATE state cleans everything for reinstall",
)
def test_t1_10_06(ctx: TestContext) -> None:
    ctx.require_extension("extension drop dirty state requires pg_lamina")
    db_cfg = ctx.new_db("t1_10_06")
    _, sch, _, _ = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, v text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'a');",
        lamina_name="t_dirty",
    )
    run_sql(
        db_cfg,
        f"INSERT INTO {sql_ident(sch)}.h VALUES (2, 'b'); "
        f"UPDATE {sql_ident(sch)}.h SET v = 'a2' WHERE id = 1;",
    )
    db_dir = ctx.db_storage_dir(db_cfg)
    run_sql(db_cfg, "DROP EXTENSION pg_lamina CASCADE;")
    assert _all_subdirs(db_dir) == []

    # Heap DML on previously converted table must work cleanly after DROP EXTENSION
    run_sql(db_cfg, f"INSERT INTO {sql_ident(sch)}.h VALUES (3, 'c');")
    run_sql(db_cfg, "CREATE EXTENSION pg_lamina;")
    run_sql(db_cfg, f"SELECT lamina.convert_table({sql_literal(sch + '.h')}::regclass, 't_clean');")
    assert_lamina_matches_oracle(
        db_cfg,
        "SELECT id, v FROM t_clean ORDER BY id",
        f"SELECT id, v FROM {sql_ident(sch)}.h ORDER BY id",
        ordered=True,
        int_cols=("id",),
    )


# ===========================================================================
# Bug #11: Minimum Signed Integer Literals (T1-11-01 .. T1-11-06)
# ===========================================================================


def _setup_b11_table(ctx: TestContext):
    return ctx.setup_converted_table(
        columns_sql="id int, s smallint, i integer, bi bigint",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, -32768, -2147483648, -9223372036854775808),
            (2, 0, 0, 0),
            (3, 32767, 2147483647, 9223372036854775807),
            (4, NULL, NULL, NULL);
        """,
        prefix="b11",
    )


@register_test(
    test_id="T1-11-01",
    tier=1,
    bug_ids=("B11",),
    name="B11_i16_min_literal",
    description="WHERE s = -32768 succeeds and matches PG17",
    requires_extension=False,
)
def test_t1_11_01(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b11_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(*) AS c FROM {lname} WHERE s = -32768",
        f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE s = -32768",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
    )


@register_test(
    test_id="T1-11-02",
    tier=1,
    bug_ids=("B11",),
    name="B11_i32_min_literal",
    description="WHERE i = -2147483648 succeeds and matches PG17",
    requires_extension=False,
)
def test_t1_11_02(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b11_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(*) AS c FROM {lname} WHERE i = -2147483648",
        f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE i = -2147483648",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
    )


@register_test(
    test_id="T1-11-03",
    tier=1,
    bug_ids=("B11",),
    name="B11_i64_min_literal",
    description="WHERE bi = -9223372036854775808 succeeds and matches PG17",
    requires_extension=False,
)
def test_t1_11_03(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b11_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(*) AS c FROM {lname} WHERE bi = -9223372036854775808",
        f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE bi = -9223372036854775808",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
    )


@register_test(
    test_id="T1-11-04",
    tier=1,
    bug_ids=("B11",),
    name="B11_min_int_between_and_in",
    description="BETWEEN -32768 AND 0 and IN (-2147483648, 2147483647)",
    requires_extension=False,
)
def test_t1_11_04(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b11_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(*) AS c FROM {lname} WHERE s BETWEEN -32768 AND 0",
        f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE s BETWEEN -32768 AND 0",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(*) AS c FROM {lname} WHERE i IN (-2147483648, 2147483647)",
        f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE i IN (-2147483648, 2147483647)",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
    )


@register_test(
    test_id="T1-11-05",
    tier=1,
    bug_ids=("B11",),
    name="B11_min_int_groupby_and_const",
    description="GROUP BY with bi >= -9223372036854775808 and constant -9223372036854775808",
    requires_extension=False,
)
def test_t1_11_05(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b11_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT bi, count(*) AS c FROM {lname} WHERE bi >= -9223372036854775808 GROUP BY bi ORDER BY bi",
        f"SELECT bi, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE bi >= -9223372036854775808 GROUP BY bi ORDER BY bi",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("bi", "c"),
    )


@register_test(
    test_id="T1-11-06",
    tier=1,
    bug_ids=("B11",),
    name="B11_min_int_flipped_literal",
    description="Flipped literal -32768 = s and -9223372036854775808 < bi",
    requires_extension=False,
)
def test_t1_11_06(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b11_table(ctx)
    for cond in ("-32768 = s", "-9223372036854775808 < bi"):
        assert_lamina_matches_oracle(
            cfg,
            f"SELECT count(*) AS c FROM {lname} WHERE {cond}",
            f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE {cond}",
            oracle_only=ctx.oracle_only,
            int_cols=("c",),
        )


# ===========================================================================
# Bug #12: REGEXP_REPLACE (T1-12-01 .. T1-12-06)
# ===========================================================================


def _setup_b12_table(ctx: TestContext):
    return ctx.setup_converted_table(
        columns_sql="id int, url text",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, 'http://www./foo'),
            (2, 'https://www./bar'),
            (3, 'https://example.com/foo' || chr(10) || 'bar'),
            (4, 'https://example.com/a/b'),
            (5, 'abc'),
            (6, 'foo_mid_bar'),
            (7, NULL);
        """,
        prefix="b12",
    )


@register_test(
    test_id="T1-12-01",
    tier=1,
    bug_ids=("B12",),
    name="B12_regexp_urlhost_www_dot",
    description="UrlHost pattern on http://www./foo returns www. matching PG17",
    requires_extension=False,
)
def test_t1_12_01(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b12_table(ctx)
    expr = r"REGEXP_REPLACE(url, '^https?://(?:www\.)?([^/]+)/.*$', '\1')"
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT {expr} AS h, count(*) AS c FROM {lname} WHERE id IN (1, 2, 4) GROUP BY h ORDER BY h",
        f"SELECT {expr} AS h, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE id IN (1, 2, 4) GROUP BY h ORDER BY h",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("c",),
    )


@register_test(
    test_id="T1-12-02",
    tier=1,
    bug_ids=("B12",),
    name="B12_regexp_urlhost_newline",
    description="UrlHost pattern with newline without (?s) vs with (?s) matches PG17",
    requires_extension=False,
)
def test_t1_12_02(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b12_table(ctx)
    for pat in (r"^https?://(?:www\.)?([^/]+)/.*$", r"(?s)^https?://(?:www\.)?([^/]+)/.*$"):
        expr = f"REGEXP_REPLACE(url, '{pat}', '\\1')"
        assert_lamina_matches_oracle(
            cfg,
            f"SELECT {expr} AS h, count(*) AS c FROM {lname} WHERE id = 3 GROUP BY h",
            f"SELECT {expr} AS h, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE id = 3 GROUP BY h",
            oracle_only=ctx.oracle_only,
            int_cols=("c",),
        )


@register_test(
    test_id="T1-12-03",
    tier=1,
    bug_ids=("B12",),
    name="B12_regexp_literal_dollar1",
    description="Literal $1 in replacement string stays literal '$1'",
    requires_extension=False,
)
def test_t1_12_03(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b12_table(ctx)
    expr = "REGEXP_REPLACE(url, 'a', '$1')"
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT {expr} AS r, count(*) AS c FROM {lname} WHERE id = 5 GROUP BY r",
        f"SELECT {expr} AS r, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE id = 5 GROUP BY r",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
    )


@register_test(
    test_id="T1-12-04",
    tier=1,
    bug_ids=("B12",),
    name="B12_regexp_urlhost_literal_dollar1",
    description="UrlHost pattern with '$1' replacement does not trigger \\1 capture expansion",
    requires_extension=False,
)
def test_t1_12_04(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b12_table(ctx)
    expr = r"REGEXP_REPLACE(url, '^https?://(?:www\.)?([^/]+)/.*$', '$1')"
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT {expr} AS h, count(*) AS c FROM {lname} WHERE id IN (1, 4) GROUP BY h ORDER BY h",
        f"SELECT {expr} AS h, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE id IN (1, 4) GROUP BY h ORDER BY h",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("c",),
    )


@register_test(
    test_id="T1-12-05",
    tier=1,
    bug_ids=("B12",),
    name="B12_regexp_mixed_backref_and_literal_dollar",
    description="Backreferences \\1 and \\2 combined with literal $2 in replacement",
    requires_extension=False,
)
def test_t1_12_05(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b12_table(ctx)
    expr = r"REGEXP_REPLACE(url, '^(https?)://([^/]+)/.*$', '\1:$2:\2')"
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT {expr} AS r, count(*) AS c FROM {lname} WHERE id IN (1, 4) GROUP BY r ORDER BY r",
        f"SELECT {expr} AS r, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE id IN (1, 4) GROUP BY r ORDER BY r",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("c",),
    )


@register_test(
    test_id="T1-12-06",
    tier=1,
    bug_ids=("B12",),
    name="B12_regexp_backslash_and_ampersand",
    description="REGEXP_REPLACE with \\\\ and \\& in replacement matches PG17",
    requires_extension=False,
)
def test_t1_12_06(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b12_table(ctx)
    expr = r"REGEXP_REPLACE(url, 'foo', '\\&')"
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT {expr} AS r, count(*) AS c FROM {lname} WHERE id = 6 GROUP BY r",
        f"SELECT {expr} AS r, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE id = 6 GROUP BY r",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
    )


# ===========================================================================
# Bug #13: GROUP BY Validation & Alias Precedence (T1-13-01 .. T1-13-06)
# ===========================================================================


def _setup_b13_table(ctx: TestContext):
    return ctx.setup_converted_table(
        columns_sql="b boolean, s smallint, i integer, bi bigint, k integer",
        rows_sql="INSERT INTO {heap} VALUES (true, 1, 10, 100, 5), (false, 2, 20, 200, 5), (true, 1, 30, 300, 6);",
        prefix="b13",
    )


@register_test(
    test_id="T1-13-01",
    tier=1,
    bug_ids=("B13",),
    name="B13_ungrouped_select_col_errors",
    description="SELECT b, s, count(*) FROM t GROUP BY b raises ERROR",
    requires_extension=False,
)
def test_t1_13_01(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b13_table(ctx)
    assert_oracle_error(
        cfg,
        f"SELECT b, s, count(*) FROM {lname} GROUP BY b",
        f"SELECT b, s, count(*) FROM {sql_ident(sch)}.{sql_ident(hname)} GROUP BY b",
        oracle_only=ctx.oracle_only,
    )


@register_test(
    test_id="T1-13-02",
    tier=1,
    bug_ids=("B13",),
    name="B13_multiple_ungrouped_cols_error",
    description="SELECT s, i, sum(bi) FROM t GROUP BY s raises ERROR",
    requires_extension=False,
)
def test_t1_13_02(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b13_table(ctx)
    assert_oracle_error(
        cfg,
        f"SELECT s, i, sum(bi) FROM {lname} GROUP BY s",
        f"SELECT s, i, sum(bi) FROM {sql_ident(sch)}.{sql_ident(hname)} GROUP BY s",
        oracle_only=ctx.oracle_only,
    )


@register_test(
    test_id="T1-13-03",
    tier=1,
    bug_ids=("B13",),
    name="B13_groupby_table_col_beats_alias",
    description="SELECT k AS s, count(*) FROM t GROUP BY s resolves s to table column and rejects ungrouped k",
    requires_extension=False,
)
def test_t1_13_03(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b13_table(ctx)
    assert_oracle_error(
        cfg,
        f"SELECT k AS s, count(*) FROM {lname} GROUP BY s",
        f"SELECT k AS s, count(*) FROM {sql_ident(sch)}.{sql_ident(hname)} GROUP BY s",
        oracle_only=ctx.oracle_only,
    )


@register_test(
    test_id="T1-13-04",
    tier=1,
    bug_ids=("B13",),
    name="B13_groupby_expr_alias_shadowing_col",
    description="SELECT k + 1 AS s, count(*) FROM t GROUP BY s rejects ungrouped k because table col s takes precedence",
    requires_extension=False,
)
def test_t1_13_04(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b13_table(ctx)
    assert_oracle_error(
        cfg,
        f"SELECT k + 1 AS s, count(*) FROM {lname} GROUP BY s",
        f"SELECT k + 1 AS s, count(*) FROM {sql_ident(sch)}.{sql_ident(hname)} GROUP BY s",
        oracle_only=ctx.oracle_only,
    )


@register_test(
    test_id="T1-13-05",
    tier=1,
    bug_ids=("B13",),
    name="B13_groupby_valid_non_shadowing_alias",
    description="GROUP BY non-shadowing alias k_plus succeeds and matches PG17",
    requires_extension=False,
)
def test_t1_13_05(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b13_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT k + 1 AS k_plus, count(*) AS c FROM {lname} GROUP BY k_plus ORDER BY k_plus",
        f"SELECT k + 1 AS k_plus, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} GROUP BY k_plus ORDER BY k_plus",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("k_plus", "c"),
    )


@register_test(
    test_id="T1-13-06",
    tier=1,
    bug_ids=("B13",),
    name="B13_groupby_positional_ordinal",
    description="Valid GROUP BY 1 positional ordinal succeeds and matches PG17",
    requires_extension=False,
)
def test_t1_13_06(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b13_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT s, count(*) AS c FROM {lname} GROUP BY 1 ORDER BY s",
        f"SELECT s, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} GROUP BY 1 ORDER BY s",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("s", "c"),
    )


# ===========================================================================
# Bug #14: LIKE '%' and NOT LIKE '%' (T1-14-01 .. T1-14-06)
# ===========================================================================


def _setup_b14_table(ctx: TestContext):
    return ctx.setup_converted_table(
        columns_sql="id int, i int, txt text",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, 1, 'hello'),
            (2, 2, ''),
            (3, -1, 'foo_bar'),
            (4, 3, NULL);
        """,
        prefix="b14",
    )


@register_test(
    test_id="T1-14-01",
    tier=1,
    bug_ids=("B14",),
    name="B14_like_percent",
    description="WHERE txt LIKE '%' returns non-NULL rows",
    requires_extension=False,
)
def test_t1_14_01(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b14_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(*) AS c FROM {lname} WHERE txt LIKE '%'",
        f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE txt LIKE '%'",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
    )


@register_test(
    test_id="T1-14-02",
    tier=1,
    bug_ids=("B14",),
    name="B14_not_like_percent",
    description="WHERE txt NOT LIKE '%' returns 0",
    requires_extension=False,
)
def test_t1_14_02(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b14_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(*) AS c FROM {lname} WHERE txt NOT LIKE '%'",
        f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE txt NOT LIKE '%'",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
    )


@register_test(
    test_id="T1-14-03",
    tier=1,
    bug_ids=("B14",),
    name="B14_like_double_percent",
    description="WHERE txt LIKE '%%' and NOT LIKE '%%' succeed and match PG17",
    requires_extension=False,
)
def test_t1_14_03(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b14_table(ctx)
    for pred in ("txt LIKE '%%'", "txt NOT LIKE '%%'"):
        assert_lamina_matches_oracle(
            cfg,
            f"SELECT count(*) AS c FROM {lname} WHERE {pred}",
            f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE {pred}",
            oracle_only=ctx.oracle_only,
            int_cols=("c",),
        )


@register_test(
    test_id="T1-14-04",
    tier=1,
    bug_ids=("B14",),
    name="B14_not_wrapped_like_percent_3vl",
    description="WHERE NOT (txt LIKE '%') excludes NULL rows and returns 0",
    requires_extension=False,
)
def test_t1_14_04(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b14_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(*) AS c FROM {lname} WHERE NOT (txt LIKE '%')",
        f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE NOT (txt LIKE '%')",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
    )


@register_test(
    test_id="T1-14-05",
    tier=1,
    bug_ids=("B14",),
    name="B14_like_percent_matches_empty_string",
    description="Empty string '' matches LIKE '%'",
    requires_extension=False,
)
def test_t1_14_05(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b14_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT id FROM {lname} WHERE txt LIKE '%' ORDER BY id",
        f"SELECT id FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE txt LIKE '%' ORDER BY id",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("id",),
    )


@register_test(
    test_id="T1-14-06",
    tier=1,
    bug_ids=("B14",),
    name="B14_like_percent_combined_and_or",
    description="LIKE '%' combined with AND/OR predicates matches PG17",
    requires_extension=False,
)
def test_t1_14_06(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b14_table(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT count(*) AS c FROM {lname} WHERE txt LIKE '%' AND i > 0",
        f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE txt LIKE '%' AND i > 0",
        oracle_only=ctx.oracle_only,
        int_cols=("c",),
    )


# ===========================================================================
# Bug #15: Background Worker Long $PGDATA (SUN_LEN) & Cache Invalidation (T1-15-01 .. T1-15-06)
# ===========================================================================


@register_test(
    test_id="T1-15-01",
    tier=1,
    bug_ids=("B15",),
    name="B15_long_pgdata_bgworker_startup",
    description="Long $PGDATA (>105 bytes) starts bgworkers without SUN_LEN crash loop and serves lamina.query",
    requires_bgworker=True,
    requires_long_pgdata=True,
)
def test_t1_15_01(ctx: TestContext) -> None:
    lcl = ctx.get_long_cluster()
    lcl.wait_for_bgworkers(timeout=6.0)
    db_cfg = ctx.new_db("t1_15_01", cluster=lcl)
    _, sch, _, lname = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, v text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'ok'), (2, 'long_pgdata');",
        lamina_name="l_bg1",
    )
    assert_lamina_matches_oracle(
        db_cfg,
        f"SELECT id, v FROM {lname} ORDER BY id",
        f"SELECT id, v FROM {sql_ident(sch)}.h ORDER BY id",
        ordered=True,
        int_cols=("id",),
    )


@register_test(
    test_id="T1-15-02",
    tier=1,
    bug_ids=("B15",),
    name="B15_bgworker_part_cache_invalidation_on_recreate",
    description="Bgworker part_cache invalidates when table_id/part path is reused after TRUNCATE RESTART IDENTITY",
    requires_bgworker=True,
    requires_long_pgdata=True,
)
def test_t1_15_02(ctx: TestContext) -> None:
    lcl = ctx.get_long_cluster()
    db_cfg = ctx.new_db("t1_15_02", cluster=lcl)
    sch = ctx.new_schema("bg2", cfg=db_cfg)
    run_sql(
        db_cfg,
        f"CREATE TABLE {sql_ident(sch)}.h1 (id int, v text); "
        f"INSERT INTO {sql_ident(sch)}.h1 VALUES (1, 'old_v1'); "
        f"SELECT lamina.convert_table({sql_literal(sch + '.h1')}::regclass, 't_cache');",
    )
    rows1 = query_lamina(db_cfg, "SELECT id, v FROM t_cache ORDER BY id")
    assert rows1 == [{"id": 1, "v": "old_v1"}], f"Unexpected initial rows: {rows1}"

    run_sql(db_cfg, "TRUNCATE lamina.tables RESTART IDENTITY CASCADE;")
    run_sql(
        db_cfg,
        f"CREATE TABLE {sql_ident(sch)}.h2 (id int, v text); "
        f"INSERT INTO {sql_ident(sch)}.h2 VALUES (99, 'fresh_v2'), (100, 'fresh_v2b'); "
        f"SELECT lamina.convert_table({sql_literal(sch + '.h2')}::regclass, 't_cache');",
    )
    rows2 = query_lamina(db_cfg, "SELECT id, v FROM t_cache ORDER BY id")
    assert rows2 == [{"id": 99, "v": "fresh_v2"}, {"id": 100, "v": "fresh_v2b"}], (
        f"Stale bgworker part_cache returned old data: {rows2}"
    )


@register_test(
    test_id="T1-15-03",
    tier=1,
    bug_ids=("B15",),
    name="B15_bgworker_update_delete_reconcile",
    description="Heap UPDATE/DELETE + reconcile_table serves updated data immediately via bgworker",
    requires_bgworker=True,
    requires_long_pgdata=True,
)
def test_t1_15_03(ctx: TestContext) -> None:
    lcl = ctx.get_long_cluster()
    db_cfg = ctx.new_db("t1_15_03", cluster=lcl)
    _, sch, _, lname = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, v text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'a'), (2, 'b'), (3, 'c');",
        lamina_name="l_bg3",
    )
    # Warm bgworker cache
    query_lamina(db_cfg, f"SELECT count(*) AS c FROM {lname}")

    run_sql(
        db_cfg,
        f"UPDATE {sql_ident(sch)}.h SET v = 'b_new' WHERE id = 2; "
        f"DELETE FROM {sql_ident(sch)}.h WHERE id = 1; "
        f"SELECT lamina.reconcile_table({sql_literal(lname)});",
    )
    assert_lamina_matches_oracle(
        db_cfg,
        f"SELECT id, v FROM {lname} ORDER BY id",
        f"SELECT id, v FROM {sql_ident(sch)}.h ORDER BY id",
        ordered=True,
        int_cols=("id",),
    )


@register_test(
    test_id="T1-15-04",
    tier=1,
    bug_ids=("B15",),
    name="B15_bgworker_auto_reconcile_inserts",
    description="pg_lamina reconciler auto-reconciles heap INSERTs under long $PGDATA",
    requires_bgworker=True,
    requires_long_pgdata=True,
)
def test_t1_15_04(ctx: TestContext) -> None:
    lcl = ctx.get_long_cluster()
    db_cfg = ctx.new_db("t1_15_04", cluster=lcl)
    _, sch, _, lname = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, v text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'seed');",
        lamina_name="l_bg4",
    )
    run_sql(db_cfg, f"INSERT INTO {sql_ident(sch)}.h VALUES (2, 'auto2'), (3, 'auto3');")

    def _polled() -> list[dict] | None:
        rows = query_lamina(db_cfg, f"SELECT count(*) AS c FROM {lname}")
        return rows if rows and rows[0]["c"] == 3 else None

    wait_until(_polled, timeout=8.0, poll_interval=0.15, desc="auto-reconcile INSERTs")
    assert_lamina_matches_oracle(
        db_cfg,
        f"SELECT id, v FROM {lname} ORDER BY id",
        f"SELECT id, v FROM {sql_ident(sch)}.h ORDER BY id",
        ordered=True,
        int_cols=("id",),
    )


@register_test(
    test_id="T1-15-05",
    tier=1,
    bug_ids=("B15",),
    name="B15_bgworker_auto_reconcile_update_delete_truncate",
    description="pg_lamina reconciler auto-reconciles UPDATE, DELETE, and TRUNCATE under long $PGDATA",
    requires_bgworker=True,
    requires_long_pgdata=True,
)
def test_t1_15_05(ctx: TestContext) -> None:
    lcl = ctx.get_long_cluster()
    db_cfg = ctx.new_db("t1_15_05", cluster=lcl)
    _, sch, _, lname = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, v text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'a'), (2, 'b'), (3, 'c');",
        lamina_name="l_bg5",
    )
    run_sql(db_cfg, f"UPDATE {sql_ident(sch)}.h SET v = 'b2' WHERE id = 2; DELETE FROM {sql_ident(sch)}.h WHERE id = 1;")
    wait_until(
        lambda: query_lamina(db_cfg, f"SELECT count(*) AS c FROM {lname}")[0]["c"] == 2,
        timeout=8.0,
        poll_interval=0.15,
        desc="auto-reconcile UPDATE+DELETE",
    )
    run_sql(db_cfg, f"TRUNCATE {sql_ident(sch)}.h;")
    wait_until(
        lambda: query_lamina(db_cfg, f"SELECT count(*) AS c FROM {lname}")[0]["c"] == 0,
        timeout=8.0,
        poll_interval=0.15,
        desc="auto-reconcile TRUNCATE",
    )


@register_test(
    test_id="T1-15-06",
    tier=1,
    bug_ids=("B15",),
    name="B15_bgworker_8_concurrent_queries",
    description="8 concurrent fresh psql queries via long-$PGDATA bgworker return identical oracle results",
    requires_bgworker=True,
    requires_long_pgdata=True,
)
def test_t1_15_06(ctx: TestContext) -> None:
    lcl = ctx.get_long_cluster()
    db_cfg = ctx.new_db("t1_15_06", cluster=lcl)
    _, sch, _, lname = ctx.setup_converted_table(
        cfg=db_cfg,
        columns_sql="id int, k int",
        rows_sql="INSERT INTO {heap} SELECT g, g % 5 FROM generate_series(1, 200) AS g;",
        lamina_name="l_bg6",
    )
    expected = query_pg_oracle(
        db_cfg,
        f"SELECT k, count(*) AS c, sum(id) AS s FROM {sql_ident(sch)}.h GROUP BY k ORDER BY k",
    )

    def _run_one() -> list[dict]:
        return query_lamina(db_cfg, f"SELECT k, count(*) AS c, sum(id) AS s FROM {lname} GROUP BY k ORDER BY k")

    outcomes = run_concurrent(
        [WorkerTask(f"q{i}", _run_one) for i in range(8)],
        use_barrier=True,
        timeout=25.0,
    )
    for out in outcomes:
        assert out.ok, f"Concurrent query {out.name} failed: {out.error}"
        compare_results(out.result, expected, ordered=True, int_cols=("k", "c", "s"), context=out.name)


# ===========================================================================
# Bug #16: ALTER TABLE ... DROP COLUMN (T1-16-01 .. T1-16-06)
# ===========================================================================


@register_test(
    test_id="T1-16-01",
    tier=1,
    bug_ids=("B16",),
    name="B16_drop_column_then_insert",
    description="ALTER TABLE h DROP COLUMN b on converted table allows subsequent INSERT",
    requires_extension=False,
)
def test_t1_16_01(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="a int, b text, c double precision",
        rows_sql="INSERT INTO {heap} VALUES (1, 'dropme', 10.5);",
        prefix="b16_1",
    )
    run_sql(
        cfg,
        f"ALTER TABLE {sql_ident(sch)}.{sql_ident(hname)} DROP COLUMN b; "
        f"INSERT INTO {sql_ident(sch)}.{sql_ident(hname)} (a, c) VALUES (2, 20.5);",
    )
    if not ctx.oracle_only:
        run_sql(cfg, f"SELECT lamina.reconcile_table({sql_literal(lname)});")
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT a, c FROM {lname} ORDER BY a",
        f"SELECT a, c FROM {sql_ident(sch)}.{sql_ident(hname)} ORDER BY a",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("a",),
        float_cols=("c",),
    )


@register_test(
    test_id="T1-16-02",
    tier=1,
    bug_ids=("B16",),
    name="B16_drop_column_insert_reconcile_query",
    description="DROP COLUMN + INSERT + reconcile_table updates schema and returns all rows",
    requires_extension=False,
)
def test_t1_16_02(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="a int, b text, c text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'old_b1', 'keep1'), (2, 'old_b2', 'keep2');",
        prefix="b16_2",
    )
    run_sql(
        cfg,
        f"ALTER TABLE {sql_ident(sch)}.{sql_ident(hname)} DROP COLUMN b; "
        f"INSERT INTO {sql_ident(sch)}.{sql_ident(hname)} (a, c) VALUES (3, 'keep3');",
    )
    if not ctx.oracle_only:
        run_sql(cfg, f"SELECT lamina.reconcile_table({sql_literal(lname)});")
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT a, c FROM {lname} ORDER BY a",
        f"SELECT a, c FROM {sql_ident(sch)}.{sql_ident(hname)} ORDER BY a",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("a",),
    )


@register_test(
    test_id="T1-16-03",
    tier=1,
    bug_ids=("B16",),
    name="B16_drop_column_that_was_sort_key",
    description="DROP COLUMN on a column used in sort_keys updates sort_keys safely",
    requires_extension=False,
)
def test_t1_16_03(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="a int, b text, c int",
        rows_sql="INSERT INTO {heap} VALUES (2, 'z', 20), (1, 'a', 10);",
        sort_keys=("b", "a"),
        prefix="b16_3",
    )
    run_sql(
        cfg,
        f"ALTER TABLE {sql_ident(sch)}.{sql_ident(hname)} DROP COLUMN b; "
        f"INSERT INTO {sql_ident(sch)}.{sql_ident(hname)} (a, c) VALUES (3, 30);",
    )
    if not ctx.oracle_only:
        run_sql(cfg, f"SELECT lamina.reconcile_table({sql_literal(lname)});")
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT a, c FROM {lname} ORDER BY a",
        f"SELECT a, c FROM {sql_ident(sch)}.{sql_ident(hname)} ORDER BY a",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("a", "c"),
    )


@register_test(
    test_id="T1-16-04",
    tier=1,
    bug_ids=("B16",),
    name="B16_query_dropped_column_errors",
    description="Querying a dropped column after DROP COLUMN + reconcile raises ERROR",
    requires_extension=False,
)
def test_t1_16_04(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="a int, b text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'x');",
        prefix="b16_4",
    )
    run_sql(cfg, f"ALTER TABLE {sql_ident(sch)}.{sql_ident(hname)} DROP COLUMN b;")
    if not ctx.oracle_only:
        run_sql(cfg, f"SELECT lamina.reconcile_table({sql_literal(lname)});")
    assert_oracle_error(
        cfg,
        f"SELECT b FROM {lname}",
        f"SELECT b FROM {sql_ident(sch)}.{sql_ident(hname)}",
        oracle_only=ctx.oracle_only,
    )


@register_test(
    test_id="T1-16-05",
    tier=1,
    bug_ids=("B16",),
    name="B16_drop_column_update_delete_reconcile",
    description="DROP COLUMN followed by UPDATE and DELETE + reconcile_table matches PG17",
    requires_extension=False,
)
def test_t1_16_05(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="a int, b text, c int",
        rows_sql="INSERT INTO {heap} VALUES (1, 'b1', 10), (2, 'b2', 20), (3, 'b3', 30);",
        prefix="b16_5",
    )
    run_sql(
        cfg,
        f"ALTER TABLE {sql_ident(sch)}.{sql_ident(hname)} DROP COLUMN b; "
        f"UPDATE {sql_ident(sch)}.{sql_ident(hname)} SET c = 25 WHERE a = 2; "
        f"DELETE FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE a = 1;",
    )
    if not ctx.oracle_only:
        run_sql(cfg, f"SELECT lamina.reconcile_table({sql_literal(lname)});")
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT a, c FROM {lname} ORDER BY a",
        f"SELECT a, c FROM {sql_ident(sch)}.{sql_ident(hname)} ORDER BY a",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("a", "c"),
    )


@register_test(
    test_id="T1-16-06",
    tier=1,
    bug_ids=("B16",),
    name="B16_sequential_drop_two_columns",
    description="Sequential DROP COLUMN c1 + INSERT, then DROP COLUMN c2 + INSERT + reconcile",
    requires_extension=False,
)
def test_t1_16_06(ctx: TestContext) -> None:
    cfg, sch, hname, lname = ctx.setup_converted_table(
        columns_sql="id int, c1 text, c2 int, c3 text",
        rows_sql="INSERT INTO {heap} VALUES (1, 'x', 10, 'keep1');",
        prefix="b16_6",
    )
    run_sql(
        cfg,
        f"ALTER TABLE {sql_ident(sch)}.{sql_ident(hname)} DROP COLUMN c1; "
        f"INSERT INTO {sql_ident(sch)}.{sql_ident(hname)} (id, c2, c3) VALUES (2, 20, 'keep2'); "
        f"ALTER TABLE {sql_ident(sch)}.{sql_ident(hname)} DROP COLUMN c2; "
        f"INSERT INTO {sql_ident(sch)}.{sql_ident(hname)} (id, c3) VALUES (3, 'keep3');",
    )
    if not ctx.oracle_only:
        run_sql(cfg, f"SELECT lamina.reconcile_table({sql_literal(lname)});")
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT id, c3 FROM {lname} ORDER BY id",
        f"SELECT id, c3 FROM {sql_ident(sch)}.{sql_ident(hname)} ORDER BY id",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("id",),
    )


# ===========================================================================
# Bug #17: Impossible Calendar Dates & Times (T1-17-01 .. T1-17-06)
# ===========================================================================


def _setup_b17_table(ctx: TestContext):
    return ctx.setup_converted_table(
        columns_sql="id int, d date, ts timestamp",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, '2024-02-29', '2024-02-29 12:00:00'),
            (2, '2000-02-29', '2000-02-29 00:00:00'),
            (3, '2024-03-02', '2024-03-02 10:30:00');
        """,
        prefix="b17",
    )


@register_test(
    test_id="T1-17-01",
    tier=1,
    bug_ids=("B17",),
    name="B17_invalid_date_feb_31",
    description="WHERE d = '2024-02-31' raises ERROR",
    requires_extension=False,
)
def test_t1_17_01(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b17_table(ctx)
    assert_oracle_error(
        cfg,
        f"SELECT count(*) FROM {lname} WHERE d = '2024-02-31'",
        f"SELECT count(*) FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE d = '2024-02-31'",
        oracle_only=ctx.oracle_only,
    )


@register_test(
    test_id="T1-17-02",
    tier=1,
    bug_ids=("B17",),
    name="B17_invalid_date_2023_feb_29",
    description="WHERE d = DATE '2023-02-29' raises ERROR",
    requires_extension=False,
)
def test_t1_17_02(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b17_table(ctx)
    assert_oracle_error(
        cfg,
        f"SELECT count(*) FROM {lname} WHERE d = DATE '2023-02-29'",
        f"SELECT count(*) FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE d = DATE '2023-02-29'",
        oracle_only=ctx.oracle_only,
    )


@register_test(
    test_id="T1-17-03",
    tier=1,
    bug_ids=("B17",),
    name="B17_invalid_date_apr_31",
    description="WHERE d = '2024-04-31' raises ERROR",
    requires_extension=False,
)
def test_t1_17_03(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b17_table(ctx)
    assert_oracle_error(
        cfg,
        f"SELECT count(*) FROM {lname} WHERE d = '2024-04-31'",
        f"SELECT count(*) FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE d = '2024-04-31'",
        oracle_only=ctx.oracle_only,
    )


@register_test(
    test_id="T1-17-04",
    tier=1,
    bug_ids=("B17",),
    name="B17_invalid_date_1900_feb_29",
    description="WHERE d = '1900-02-29' (century non-leap year) raises ERROR",
    requires_extension=False,
)
def test_t1_17_04(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b17_table(ctx)
    assert_oracle_error(
        cfg,
        f"SELECT count(*) FROM {lname} WHERE d = '1900-02-29'",
        f"SELECT count(*) FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE d = '1900-02-29'",
        oracle_only=ctx.oracle_only,
    )


@register_test(
    test_id="T1-17-05",
    tier=1,
    bug_ids=("B17",),
    name="B17_valid_leap_days",
    description="Valid leap days 2024-02-29 and 2000-02-29 succeed and match PG17",
    requires_extension=False,
)
def test_t1_17_05(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b17_table(ctx)
    for dt in ("2024-02-29", "2000-02-29"):
        assert_lamina_matches_oracle(
            cfg,
            f"SELECT count(*) AS c FROM {lname} WHERE d = '{dt}'",
            f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE d = '{dt}'",
            oracle_only=ctx.oracle_only,
            int_cols=("c",),
        )


@register_test(
    test_id="T1-17-06",
    tier=1,
    bug_ids=("B17",),
    name="B17_invalid_timestamp_calendar_and_hour",
    description="Invalid timestamps 2024-02-30 12:00:00 and 2024-01-01 25:00:00 raise ERROR",
    requires_extension=False,
)
def test_t1_17_06(ctx: TestContext) -> None:
    cfg, sch, hname, lname = _setup_b17_table(ctx)
    for bad_ts in ("2024-02-30 12:00:00", "2024-01-01 25:00:00"):
        assert_oracle_error(
            cfg,
            f"SELECT count(*) FROM {lname} WHERE ts = '{bad_ts}'",
            f"SELECT count(*) FROM {sql_ident(sch)}.{sql_ident(hname)} WHERE ts = '{bad_ts}'",
            oracle_only=ctx.oracle_only,
        )


# ===========================================================================
# Bug #18: ingest_csv / ingest_tsv & ingest_parquet Conformance (T1-18-01 .. T1-18-06)
# ===========================================================================


def _write_temp_fixture(ctx: TestContext, filename: str, content: str) -> Path:
    fdir = ctx.cluster.paths.root / "fixtures"
    fdir.mkdir(parents=True, exist_ok=True)
    fpath = fdir / filename
    fpath.write_text(content, encoding="utf-8")
    return fpath


@register_test(
    test_id="T1-18-01",
    tier=1,
    bug_ids=("B18",),
    name="B18_pg_proc_check_ingest_csv",
    description="lamina.ingest_csv is either cleanly removed from pg_proc or ingests typed CSV with NULLs matching PG17 COPY",
    requires_extension=False,
)
def test_t1_18_01(ctx: TestContext) -> None:
    sch = ctx.new_schema("b18_1")
    if not ctx.oracle_only:
        ctx.ensure_extension()
    run_sql(
        ctx.cfg,
        f"CREATE TABLE {sql_ident(sch)}.tmpl "
        "(id bigint, dt date, ok boolean, amount double precision, note text);",
    )
    fixture = _write_temp_fixture(
        ctx,
        "t1_18_01.csv",
        "id,dt,ok,amount,note\n10,2026-01-01,true,12.5,hello\n20,2026-02-28,false,,\n",
    )
    lname = ctx.track_lamina_table(f"csv_t1_{sch}")
    check_ingest_csv_tsv(
        ctx.cfg,
        fn_name="ingest_csv",
        fixture_path=fixture,
        dest_name=lname,
        oracle_table=f"{sql_ident(sch)}.tmpl",
        query_sql_lamina=f"SELECT id, dt, ok, amount, note FROM {lname} ORDER BY id",
        query_sql_oracle=f"SELECT id, dt, ok, amount, note FROM {sql_ident(sch)}.tmpl ORDER BY id",
        schema=sch,
        has_header=True,
        delimiter=",",
        int_cols=("id",),
        float_cols=("amount",),
        oracle_only=ctx.oracle_only,
        context="T1-18-01",
    )
    if not ctx.oracle_only:
        cnt = int(
            query_scalar(
                ctx.cfg,
                "SELECT count(*) FROM pg_catalog.pg_proc p "
                "JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace "
                "WHERE n.nspname = 'lamina' AND p.proname = 'ingest_csv';",
            )
        )
        if cnt == 0:
            assert_error(
                ctx.cfg,
                f"SELECT lamina.ingest_csv({sql_literal(str(fixture))}, {sql_literal(lname)}, "
                f"NULL::text[], {sql_literal(sch + '.tmpl')}::regclass, true, ',');",
                expected_substrings=("does not exist",),
                schema=sch,
                context="T1-18-01 removed ingest_csv",
            )
        else:
            assert cnt == 1, f"Expected single ingest_csv entrypoint if exposed, got {cnt}"


@register_test(
    test_id="T1-18-02",
    tier=1,
    bug_ids=("B18",),
    name="B18_pg_proc_check_ingest_tsv",
    description="lamina.ingest_tsv is either cleanly removed from pg_proc or ingests typed TSV with header & NULLs matching PG17 COPY",
    requires_extension=False,
)
def test_t1_18_02(ctx: TestContext) -> None:
    sch = ctx.new_schema("b18_2")
    if not ctx.oracle_only:
        ctx.ensure_extension()
    run_sql(
        ctx.cfg,
        f"CREATE TABLE {sql_ident(sch)}.tmpl "
        "(id int, dt date, score double precision, note text);",
    )
    fixture = _write_temp_fixture(
        ctx,
        "t1_18_02.tsv",
        "id\tdt\tscore\tnote\n1\t2026-01-01\t3.5\talpha\n2\t2026-02-02\t\t\n",
    )
    lname = ctx.track_lamina_table(f"tsv_t1_{sch}")
    check_ingest_csv_tsv(
        ctx.cfg,
        fn_name="ingest_tsv",
        fixture_path=fixture,
        dest_name=lname,
        oracle_table=f"{sql_ident(sch)}.tmpl",
        query_sql_lamina=f"SELECT id, dt, score, note FROM {lname} ORDER BY id",
        query_sql_oracle=f"SELECT id, dt, score, note FROM {sql_ident(sch)}.tmpl ORDER BY id",
        schema=sch,
        has_header=True,
        delimiter="\t",
        int_cols=("id",),
        float_cols=("score",),
        oracle_only=ctx.oracle_only,
        context="T1-18-02",
    )
    if not ctx.oracle_only:
        cnt = int(
            query_scalar(
                ctx.cfg,
                "SELECT count(*) FROM pg_catalog.pg_proc p "
                "JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace "
                "WHERE n.nspname = 'lamina' AND p.proname = 'ingest_tsv';",
            )
        )
        if cnt == 0:
            assert_error(
                ctx.cfg,
                f"SELECT lamina.ingest_tsv({sql_literal(str(fixture))}, {sql_literal(lname)}, "
                f"NULL::text[], {sql_literal(sch + '.tmpl')}::regclass, true);",
                expected_substrings=("does not exist",),
                schema=sch,
                context="T1-18-02 removed ingest_tsv",
            )
        else:
            assert cnt == 1, f"Expected single ingest_tsv entrypoint if exposed, got {cnt}"


@register_test(
    test_id="T1-18-03",
    tier=1,
    bug_ids=("B18",),
    name="B18_ingest_csv_header_flexible_oracle",
    description="If lamina.ingest_csv exists in pg_proc, it ingests CSV with header matching PG17 COPY",
    requires_extension=False,
)
def test_t1_18_03(ctx: TestContext) -> None:
    sch = ctx.new_schema("b18_3")
    if not ctx.oracle_only:
        ctx.ensure_extension()
    run_sql(ctx.cfg, f"CREATE TABLE {sql_ident(sch)}.tmpl (id int, name text, score double precision);")
    fixture = _write_temp_fixture(ctx, "t1_18_03.csv", "id,name,score\n1,alice,9.5\n2,bob,8.25\n")
    lname = ctx.track_lamina_table(f"csv_{sch}")
    check_ingest_csv_tsv(
        ctx.cfg,
        fn_name="ingest_csv",
        fixture_path=fixture,
        dest_name=lname,
        oracle_table=f"{sql_ident(sch)}.tmpl",
        query_sql_lamina=f"SELECT id, name, score FROM {lname} ORDER BY id",
        query_sql_oracle=f"SELECT id, name, score FROM {sql_ident(sch)}.tmpl ORDER BY id",
        schema=sch,
        has_header=True,
        delimiter=",",
        oracle_only=ctx.oracle_only,
        context="T1-18-03",
    )


@register_test(
    test_id="T1-18-04",
    tier=1,
    bug_ids=("B18",),
    name="B18_ingest_csv_pipe_noheader_flexible_oracle",
    description="If lamina.ingest_csv exists in pg_proc, it ingests pipe-delimited no-header CSV matching PG17 COPY",
    requires_extension=False,
)
def test_t1_18_04(ctx: TestContext) -> None:
    sch = ctx.new_schema("b18_4")
    if not ctx.oracle_only:
        ctx.ensure_extension()
    run_sql(ctx.cfg, f"CREATE TABLE {sql_ident(sch)}.tmpl (id int, name text);")
    fixture = _write_temp_fixture(ctx, "t1_18_04.psv", "2|bob\n1|alice\n")
    lname = ctx.track_lamina_table(f"psv_{sch}")
    check_ingest_csv_tsv(
        ctx.cfg,
        fn_name="ingest_csv",
        fixture_path=fixture,
        dest_name=lname,
        oracle_table=f"{sql_ident(sch)}.tmpl",
        query_sql_lamina=f"SELECT id, name FROM {lname} ORDER BY id",
        query_sql_oracle=f"SELECT id, name FROM {sql_ident(sch)}.tmpl ORDER BY id",
        schema=sch,
        sort_keys=("id",),
        has_header=False,
        delimiter="|",
        oracle_only=ctx.oracle_only,
        context="T1-18-04",
    )


@register_test(
    test_id="T1-18-05",
    tier=1,
    bug_ids=("B18",),
    name="B18_ingest_tsv_flexible_oracle",
    description="If lamina.ingest_tsv exists in pg_proc, it ingests TSV matching PG17 COPY",
    requires_extension=False,
)
def test_t1_18_05(ctx: TestContext) -> None:
    sch = ctx.new_schema("b18_5")
    if not ctx.oracle_only:
        ctx.ensure_extension()
    run_sql(ctx.cfg, f"CREATE TABLE {sql_ident(sch)}.tmpl (id int, tag text);")
    fixture = _write_temp_fixture(ctx, "t1_18_05.tsv", "1\talpha\n2\tbeta\n")
    lname = ctx.track_lamina_table(f"tsv_{sch}")
    check_ingest_csv_tsv(
        ctx.cfg,
        fn_name="ingest_tsv",
        fixture_path=fixture,
        dest_name=lname,
        oracle_table=f"{sql_ident(sch)}.tmpl",
        query_sql_lamina=f"SELECT id, tag FROM {lname} ORDER BY id",
        query_sql_oracle=f"SELECT id, tag FROM {sql_ident(sch)}.tmpl ORDER BY id",
        schema=sch,
        has_header=False,
        delimiter="\t",
        oracle_only=ctx.oracle_only,
        context="T1-18-05",
    )


@register_test(
    test_id="T1-18-06",
    tier=1,
    bug_ids=("B18",),
    name="B18_ingest_parquet_events_always_works",
    description="lamina.ingest_parquet on tests/fixtures/events.parquet remains present and functional",
)
def test_t1_18_06(ctx: TestContext) -> None:
    ctx.require_extension("ingest_parquet requires pg_lamina")
    ctx.ensure_extension()
    parquet_path = ctx.fixtures_dir / "events.parquet"
    assert parquet_path.exists(), f"Missing fixture: {parquet_path}"
    sch = ctx.new_schema("b18_6")
    lname = ctx.track_lamina_table(f"ev_{sch}")
    run_sql(
        ctx.cfg,
        f"""
        CREATE TABLE {sql_ident(sch)}.src_events (
            id bigint, counter_id integer, region_id integer, event_date date,
            event_time timestamp, phrase text, url text, amount double precision
        );
        SELECT lamina.ingest_parquet(
            {sql_literal(str(parquet_path))},
            {sql_literal(lname)},
            NULL,
            {sql_literal(sch + '.src_events')}::regclass
        );
        """,
    )
    rows = query_lamina(ctx.cfg, f"SELECT count(*) AS c, sum(id) AS s FROM {lname}")
    assert rows == [{"c": 4, "s": 10}], f"Unexpected events.parquet aggregate: {rows}"
