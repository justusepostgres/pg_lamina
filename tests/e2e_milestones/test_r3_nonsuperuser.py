"""Tier 1 & Tier 2 E2E tests for Feature F9: Non-Superuser Role Support."""
from __future__ import annotations

from . import (
    PgOracle,
    TestContext,
    feature,
    generate_star_schema_dataset,
    sql_ident,
    sql_literal,
    tier,
    write_parquet_file,
)


def _grant_fdw_select(
    ctx: TestContext,
    role_name: str,
    foreign_tables: list[str],
    *,
    schema_name: str | None = None,
) -> None:
    sch = schema_name or ctx.schema_name
    stmts = [
        f"GRANT USAGE ON SCHEMA {sql_ident(sch)} TO {sql_ident(role_name)};",
    ]
    for ft in foreign_tables:
        stmts.append(
            f"GRANT SELECT ON {sql_ident(sch)}.{sql_ident(ft)} TO {sql_ident(role_name)};"
        )
    ctx.exec_sql("\n".join(stmts))


# ---------------------------------------------------------------------------
# Tier 1 — Core Happy Paths (5 tests)
# ---------------------------------------------------------------------------


@tier(1)
@feature("F9", "F8")
def test_f9_t1_nonsuperuser_fdw_select_and_filter(ctx: TestContext) -> None:
    """NOSUPERUSER role with GRANT USAGE/SELECT queries typed FDW tables (>10k rows) cleanly."""
    oracle = PgOracle(ctx)
    bi_role = ctx.create_role("bi", superuser=False)

    role_info = ctx.query_pg(
        f"SELECT usesuper FROM pg_user WHERE usename = {sql_literal(bi_role)}"
    )
    assert role_info == [{"usesuper": False}], f"Expected NOSUPERUSER role: {role_info!r}"

    ds = generate_star_schema_dataset(num_events=20000, num_users=150, num_products=40, seed=901)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_ns_sel",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
        create_fdw=True,
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")
    _grant_fdw_select(ctx, bi_role, [ev["fdw"]])

    all_rows = oracle.assert_fdw_matches_pg(
        f"SELECT event_id, region, amount, is_paid FROM {sql_ident(ev['fdw'])}",
        f"SELECT event_id, region, amount, is_paid FROM {sql_ident(ev['heap'])}",
        role=bi_role,
        int_cols=("event_id",),
        float_cols=("amount",),
    )
    assert len(all_rows) == 20000

    oracle.assert_fdw_matches_pg(
        f"SELECT event_id, code, amount FROM {sql_ident(ev['fdw'])} "
        f"WHERE region = 'eu-west' AND amount >= 200.0 ORDER BY event_id",
        f"SELECT event_id, code, amount FROM {sql_ident(ev['heap'])} "
        f"WHERE region = 'eu-west' AND amount >= 200.0 ORDER BY event_id",
        role=bi_role,
        ordered=True,
        int_cols=("event_id",),
        float_cols=("amount",),
        bpchar_cols=("code",),
    )


@tier(1)
@feature("F9", "F3", "F4", "F8")
def test_f9_t1_nonsuperuser_fdw_joins_aggs_windows(ctx: TestContext) -> None:
    """NOSUPERUSER role executes multi-table FDW JOINs, GROUP BY, and window functions."""
    oracle = PgOracle(ctx)
    bi_role = ctx.create_role("analyst", superuser=False)

    ds = generate_star_schema_dataset(num_events=18000, num_users=200, num_products=50, seed=902)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_ns_jw",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
        create_fdw=True,
    )
    us = oracle.load_heap_and_lamina(
        table_name="us_ns_jw",
        columns_sql=ds["dim_users"]["columns_sql"],
        columns=ds["dim_users"]["columns"],
        rows=ds["dim_users"]["rows"],
        sort_keys=("user_id",),
        create_fdw=True,
    )
    pr = oracle.load_heap_and_lamina(
        table_name="pr_ns_jw",
        columns_sql=ds["dim_products"]["columns_sql"],
        columns=ds["dim_products"]["columns"],
        rows=ds["dim_products"]["rows"],
        sort_keys=("product_id",),
        create_fdw=True,
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")
    ctx.track_foreign_table(us["lamina"], schema_name="public")
    ctx.track_foreign_table(pr["lamina"], schema_name="public")
    _grant_fdw_select(ctx, bi_role, [ev["fdw"], us["fdw"], pr["fdw"]])

    oracle.assert_fdw_matches_pg(
        f"SELECT u.country, p.category, count(*) AS cnt, sum(e.amount) AS sum_amt "
        f"FROM {sql_ident(ev['fdw'])} e "
        f"LEFT JOIN {sql_ident(us['fdw'])} u ON e.user_id = u.user_id "
        f"INNER JOIN {sql_ident(pr['fdw'])} p ON e.product_id = p.product_id "
        f"GROUP BY u.country, p.category HAVING count(*) >= 50 "
        f"ORDER BY u.country NULLS LAST, p.category",
        f"SELECT u.country, p.category, count(*) AS cnt, sum(e.amount) AS sum_amt "
        f"FROM {sql_ident(ev['heap'])} e "
        f"LEFT JOIN {sql_ident(us['heap'])} u ON e.user_id = u.user_id "
        f"INNER JOIN {sql_ident(pr['heap'])} p ON e.product_id = p.product_id "
        f"GROUP BY u.country, p.category HAVING count(*) >= 50 "
        f"ORDER BY u.country NULLS LAST, p.category",
        role=bi_role,
        ordered=True,
        int_cols=("cnt",),
        float_cols=("sum_amt",),
    )

    oracle.assert_fdw_matches_pg(
        f"SELECT e.event_id, u.country, e.amount, "
        f"rank() OVER (PARTITION BY u.country ORDER BY e.amount DESC NULLS LAST, e.event_id ASC) AS rnk "
        f"FROM {sql_ident(ev['fdw'])} e "
        f"INNER JOIN {sql_ident(us['fdw'])} u ON e.user_id = u.user_id "
        f"WHERE e.event_id <= 300 ORDER BY e.event_id",
        f"SELECT e.event_id, u.country, e.amount, "
        f"rank() OVER (PARTITION BY u.country ORDER BY e.amount DESC NULLS LAST, e.event_id ASC) AS rnk "
        f"FROM {sql_ident(ev['heap'])} e "
        f"INNER JOIN {sql_ident(us['heap'])} u ON e.user_id = u.user_id "
        f"WHERE e.event_id <= 300 ORDER BY e.event_id",
        role=bi_role,
        ordered=True,
        int_cols=("event_id", "rnk"),
        float_cols=("amount",),
    )


@tier(1)
@feature("F9", "F6", "F8")
def test_f9_t1_nonsuperuser_fdw_explain_and_analyze(ctx: TestContext) -> None:
    """NOSUPERUSER role can run EXPLAIN and EXPLAIN ANALYZE on FDW queries with pruning stats."""
    oracle = PgOracle(ctx)
    bi_role = ctx.create_role("exp_user", superuser=False)
    ds = generate_star_schema_dataset(num_events=25000, num_users=50, num_products=20, seed=903)
    ev = oracle.load_heap_and_lamina(
        table_name="ev_ns_exp",
        columns_sql=ds["events"]["columns_sql"],
        columns=ds["events"]["columns"],
        rows=ds["events"]["rows"],
        sort_keys=("event_id",),
        create_fdw=True,
    )
    ctx.track_foreign_table(ev["lamina"], schema_name="public")
    _grant_fdw_select(ctx, bi_role, [ev["fdw"]])

    sql = f"SELECT event_id, amount FROM {sql_ident(ev['fdw'])} WHERE event_id >= 20000"
    for analyze in (False, True):
        plan_text = "\n".join(ctx.explain_sql(sql, role=bi_role, analyze=analyze)).lower()
        assert "foreign scan" in plan_text, f"Missing Foreign Scan: {plan_text}"
        assert "lamina path" in plan_text, f"Missing Lamina Path: {plan_text}"
        assert "granules scanned" in plan_text, f"Missing Granules Scanned: {plan_text}"
        assert "granules pruned" in plan_text, f"Missing Granules Pruned: {plan_text}"


@tier(1)
@feature("F9", "F7")
def test_f9_t1_nonsuperuser_session_gucs_and_prepare(ctx: TestContext) -> None:
    """NOSUPERUSER role can set Userset GUCs, run PREPARE/EXECUTE, and commit transactions."""
    oracle = PgOracle(ctx)
    bi_role = ctx.create_role("sess_user", superuser=False)
    tbl = oracle.load_heap_and_lamina(
        table_name="ev_ns_sess",
        columns_sql="id bigint, grp text, val double precision",
        columns=("id", "grp", "val"),
        rows=[{"id": i, "grp": f"g{i % 4}", "val": float(i)} for i in range(1, 501)],
        sort_keys=("id",),
        create_fdw=True,
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    _grant_fdw_select(ctx, bi_role, [tbl["fdw"]])

    with ctx.open_session(role=bi_role) as sess:
        sess.execute("SET lamina.generic_max_memory_mb = 64;")
        sess.execute("SET lamina.query_workers = 2;")
        guc = sess.execute("SHOW lamina.generic_max_memory_mb;").stdout.strip().splitlines()[-1].strip()
        assert guc == "64"

        sess.execute("BEGIN;")
        sess.execute(
            f"PREPARE p_q(text) AS SELECT count(*) AS cnt, sum(val) AS sm "
            f"FROM {sql_ident(tbl['fdw'])} WHERE grp = $1;"
        )
        res = sess.execute("EXECUTE p_q('g1');")
        sess.execute("COMMIT;")
        assert "125" in res.stdout


@tier(1)
@feature("F9")
def test_f9_t1_nonsuperuser_role_inheritance_revoke(ctx: TestContext) -> None:
    """Privilege inheritance via group role and dynamic GRANT/REVOKE SELECT work on FDW."""
    oracle = PgOracle(ctx)
    group_role = ctx.create_role("bi_grp", superuser=False)
    ctx.exec_sql(f"ALTER ROLE {sql_ident(group_role)} NOLOGIN;")
    member_role = ctx.create_role("bi_mbr", superuser=False)
    ctx.exec_sql(f"GRANT {sql_ident(group_role)} TO {sql_ident(member_role)};")

    tbl = oracle.load_heap_and_lamina(
        table_name="ev_ns_inh",
        columns_sql="id bigint, val double precision",
        columns=("id", "val"),
        rows=[{"id": i, "val": float(i * 2)} for i in range(1, 101)],
        sort_keys=("id",),
        create_fdw=True,
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    _grant_fdw_select(ctx, group_role, [tbl["fdw"]])

    oracle.assert_fdw_matches_pg(
        f"SELECT count(*) AS cnt, sum(val) AS sm FROM {sql_ident(tbl['fdw'])}",
        f"SELECT count(*) AS cnt, sum(val) AS sm FROM {sql_ident(tbl['heap'])}",
        role=member_role,
        int_cols=("cnt",),
        float_cols=("sm",),
    )

    ctx.exec_sql(
        f"REVOKE SELECT ON {sql_ident(ctx.schema_name)}.{sql_ident(tbl['fdw'])} "
        f"FROM {sql_ident(group_role)};"
    )
    oracle.assert_sql_error(
        f"SELECT * FROM {sql_ident(tbl['fdw'])} LIMIT 1;",
        expected_substrings=("permission denied",),
        role=member_role,
    )

    ctx.exec_sql(
        f"GRANT SELECT ON {sql_ident(ctx.schema_name)}.{sql_ident(tbl['fdw'])} "
        f"TO {sql_ident(group_role)};"
    )
    oracle.assert_fdw_matches_pg(
        f"SELECT count(*) AS cnt FROM {sql_ident(tbl['fdw'])}",
        f"SELECT count(*) AS cnt FROM {sql_ident(tbl['heap'])}",
        role=member_role,
        int_cols=("cnt",),
    )


# ---------------------------------------------------------------------------
# Tier 2 — Edge Cases & Negative/Error Paths (6 tests)
# ---------------------------------------------------------------------------


@tier(2)
@feature("F9")
def test_f9_t2_nonsuperuser_denied_without_grant_select(ctx: TestContext) -> None:
    """NOSUPERUSER with schema & server USAGE but no SELECT grant is denied."""
    oracle = PgOracle(ctx)
    role = ctx.create_role("no_sel", superuser=False)
    tbl = oracle.load_heap_and_lamina(
        table_name="ev_ns_nosel",
        columns_sql="id bigint, val text",
        columns=("id", "val"),
        rows=[{"id": 1, "val": "secret"}],
        create_fdw=True,
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    _grant_fdw_select(ctx, role, [])
    ctx.exec_sql(f"GRANT USAGE ON FOREIGN SERVER lamina_server TO {sql_ident(role)};")

    oracle.assert_sql_error(
        f"SELECT * FROM {sql_ident(tbl['fdw'])} LIMIT 1;",
        expected_substrings=("permission denied",),
        role=role,
    )


@tier(2)
@feature("F9")
def test_f9_t2_nonsuperuser_denied_ddl_and_schema_usage(ctx: TestContext) -> None:
    """Missing server USAGE blocks CREATE FOREIGN TABLE; missing schema USAGE blocks SELECT."""
    oracle = PgOracle(ctx)
    no_srv = ctx.create_role("no_srv", superuser=False)
    no_sch = ctx.create_role("no_sch", superuser=False)

    tbl = oracle.load_heap_and_lamina(
        table_name="ev_ns_privs",
        columns_sql="id bigint, val text",
        columns=("id", "val"),
        rows=[{"id": 1, "val": "ok"}],
        create_fdw=True,
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")

    # Role with schema CREATE/USAGE but without USAGE ON FOREIGN SERVER lamina_server
    priv_sch = ctx.new_schema("upriv")
    ctx.exec_sql(f"GRANT USAGE, CREATE ON SCHEMA {sql_ident(priv_sch)} TO {sql_ident(no_srv)};")
    oracle.assert_sql_error(
        f"CREATE FOREIGN TABLE {sql_ident(priv_sch)}.ft_denied (id bigint) "
        f"SERVER lamina_server OPTIONS (table_name {sql_literal(tbl['lamina'])});",
        expected_substrings=("permission denied",),
        role=no_srv,
    )

    # Role with SELECT ON foreign table + server USAGE, but WITHOUT schema USAGE
    ctx.exec_sql(
        f"GRANT USAGE ON FOREIGN SERVER lamina_server TO {sql_ident(no_sch)};"
        f"GRANT SELECT ON {sql_ident(ctx.schema_name)}.{sql_ident(tbl['fdw'])} TO {sql_ident(no_sch)};"
    )
    oracle.assert_sql_error(
        f"SELECT * FROM {sql_ident(ctx.schema_name)}.{sql_ident(tbl['fdw'])};",
        expected_substrings=("permission denied",),
        role=no_sch,
    )


@tier(2)
@feature("F9")
def test_f9_t2_nonsuperuser_denied_lamina_catalog_funcs(ctx: TestContext) -> None:
    """Even with FDW SELECT granted, NOSUPERUSER cannot read lamina.* catalog or call lamina.* funcs."""
    oracle = PgOracle(ctx)
    bi_role = ctx.create_role("cat_deny", superuser=False)
    tbl = oracle.load_heap_and_lamina(
        table_name="ev_ns_cat",
        columns_sql="id bigint, val text",
        columns=("id", "val"),
        rows=[{"id": 1, "val": "ok"}],
        create_fdw=True,
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    _grant_fdw_select(ctx, bi_role, [tbl["fdw"]])

    lname = tbl["lamina"]
    for sql in (
        "SELECT * FROM lamina.tables;",
        "SELECT * FROM lamina.parts;",
        "SELECT * FROM lamina.sync_state;",
        f"SELECT * FROM lamina.query({sql_literal(f'SELECT count(*) FROM {lname}')});",
        f"SELECT * FROM lamina.explain({sql_literal(f'SELECT count(*) FROM {lname}')});",
        f"SELECT lamina.profile_query({sql_literal(f'SELECT count(*) FROM {lname}')});",
        f"SELECT lamina.create_foreign_table({sql_literal(lname)}, 'ft_x', {sql_literal(ctx.schema_name)});",
        f"SELECT lamina.ingest_parquet('/nonexistent.parquet', 'x_{ctx.run_uid}');",
    ):
        oracle.assert_sql_error(
            sql,
            expected_substrings=("permission denied", "superuser"),
            role=bi_role,
        )


@tier(2)
@feature("F9")
def test_f9_t2_nonsuperuser_no_priv_escalation_on_error(ctx: TestContext) -> None:
    """SecCtxGuard restores non-superuser security context even after FDW scan errors."""
    oracle = PgOracle(ctx)
    bi_role = ctx.create_role("sec_err", superuser=False)
    tbl = oracle.load_heap_and_lamina(
        table_name="ev_ns_sec",
        columns_sql="id bigint, payload text",
        columns=("id", "payload"),
        rows=[{"id": i, "payload": f"p_{i}_" + ("a" * 200)} for i in range(1, 10001)],
        sort_keys=("id",),
        create_fdw=True,
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    _grant_fdw_select(ctx, bi_role, [tbl["fdw"]])

    with ctx.open_session(role=bi_role) as sess:
        sess.execute("BEGIN;")
        res1 = sess.execute(
            f"SELECT 1 / (id - id) FROM {sql_ident(tbl['fdw'])} LIMIT 1;",
            check=False,
        )
        assert res1.returncode != 0
        sess.execute("ROLLBACK;")

        sess.execute("BEGIN;")
        sess.execute("SET LOCAL lamina.generic_max_memory_mb = 1;")
        sess.execute(
            f"SELECT id, payload FROM {sql_ident(tbl['fdw'])} "
            f"WHERE length(payload) > 0 ORDER BY payload LIMIT 10;",
            check=False,
        )
        sess.execute("ROLLBACK;")

        who = sess.execute(
            "SELECT current_user || ':' || usesuper::text FROM pg_user WHERE usename = current_user;"
        )
        line = who.stdout.strip().splitlines()[-1].strip()
        assert line == f"{bi_role}:false", f"Security context leaked after error: {line!r}"

        cat_res = sess.execute("SELECT * FROM lamina.tables;", check=False)
        assert cat_res.returncode != 0, "NOSUPERUSER gained access to lamina.tables after error!"


@tier(2)
@feature("F9")
def test_f9_t2_nonsuperuser_cannot_dml_even_with_grant_all(ctx: TestContext) -> None:
    """Even with GRANT ALL ON FOREIGN TABLE, NOSUPERUSER cannot INSERT/UPDATE/DELETE."""
    oracle = PgOracle(ctx)
    bi_role = ctx.create_role("dml_deny", superuser=False)
    tbl = oracle.load_heap_and_lamina(
        table_name="ev_ns_dml",
        columns_sql="id bigint, val text",
        columns=("id", "val"),
        rows=[{"id": 1, "val": "one"}],
        create_fdw=True,
    )
    ctx.track_foreign_table(tbl["lamina"], schema_name="public")
    ctx.exec_sql(
        f"GRANT USAGE ON SCHEMA {sql_ident(ctx.schema_name)} TO {sql_ident(bi_role)};"
        f"GRANT ALL PRIVILEGES ON {sql_ident(ctx.schema_name)}.{sql_ident(tbl['fdw'])} TO {sql_ident(bi_role)};"
    )

    oracle.assert_sql_error(f"INSERT INTO {sql_ident(tbl['fdw'])} VALUES (2, 'two');", role=bi_role)
    oracle.assert_sql_error(f"UPDATE {sql_ident(tbl['fdw'])} SET val = 'x';", role=bi_role)
    oracle.assert_sql_error(f"DELETE FROM {sql_ident(tbl['fdw'])};", role=bi_role)

    oracle.assert_fdw_matches_pg(
        f"SELECT id, val FROM {sql_ident(tbl['fdw'])} ORDER BY id",
        f"SELECT id, val FROM {sql_ident(tbl['heap'])} ORDER BY id",
        role=bi_role,
        ordered=True,
        int_cols=("id",),
    )


@tier(2)
@feature("F9")
def test_f9_t2_nonsuperuser_cannot_set_admin_gucs(ctx: TestContext) -> None:
    """NOSUPERUSER cannot modify Sighup/Postmaster admin GUCs."""
    oracle = PgOracle(ctx)
    bi_role = ctx.create_role("guc_deny", superuser=False)

    oracle.assert_sql_error(
        "SET lamina.reconcile_interval_ms = 500;",
        expected_substrings=("permission denied", "parameter"),
        role=bi_role,
    )
    oracle.assert_sql_error(
        "SET lamina.block_cache_mb = 64;",
        expected_substrings=("permission denied", "parameter"),
        role=bi_role,
    )


@tier(2)
@feature("F9", "F8")
def test_f9_t2_nonsuperuser_fdw_server_usage_cannot_bypass_table_acl(ctx: TestContext) -> None:
    """USAGE ON FOREIGN SERVER lamina_server does not allow reading ungranted heap or Parquet tables."""
    oracle = PgOracle(ctx)
    alice = ctx.create_role("alice_acl", superuser=False)

    # 1. Heap-backed lamina table with NO SELECT grant to alice
    secret = oracle.load_heap_and_lamina(
        table_name="secret_acl_tbl",
        columns_sql="id bigint, secret text",
        columns=("id", "secret"),
        rows=[{"id": 1, "secret": "top_secret_pw"}],
        create_fdw=True,
    )
    ctx.track_foreign_table(secret["lamina"], schema_name="public")

    # 2. Parquet-ingested lamina table (source_relid IS NULL) with NO SELECT grant to alice
    pq_dir = ctx.make_tmp_dir("pq_acl")
    pq_path = pq_dir / "pq_secret.parquet"
    write_parquet_file(pq_path, [("id", "i64", [1]), ("secret", "utf8", ["pq_secret_pw"])])
    pq_lname = ctx.new_lamina_name("pq_secret_acl")
    ctx.track_foreign_table(pq_lname, schema_name="public")
    oracle.ingest_parquet(pq_path, pq_lname, sort_keys=("id",))

    # Give alice schema CREATE + USAGE ON FOREIGN SERVER lamina_server, but NO SELECT on tables
    alice_sch = ctx.new_schema("alice_priv_sch")
    ctx.exec_sql(
        f"GRANT USAGE, CREATE ON SCHEMA {sql_ident(alice_sch)} TO {sql_ident(alice)};"
        f"GRANT USAGE ON FOREIGN SERVER lamina_server TO {sql_ident(alice)};"
    )

    for target_lname in (secret["lamina"], pq_lname, "nonexistent_secret_xyz"):
        oracle.assert_sql_error(
            f"CREATE FOREIGN TABLE {sql_ident(alice_sch)}.sneak_{target_lname[:12]} "
            f"(id bigint, secret text) SERVER lamina_server OPTIONS (table_name {sql_literal(target_lname)});",
            expected_substrings=("permission denied",),
            role=alice,
        )

    # Column-subset superuser FT grant must not allow alice to expose ungranted 'secret' column
    sub_ft = f"pub_sub_{ctx.run_uid}"
    ctx.exec_sql(
        f"CREATE FOREIGN TABLE {sql_ident(ctx.schema_name)}.{sql_ident(sub_ft)} (id bigint) "
        f"SERVER lamina_server OPTIONS (table_name {sql_literal(secret['lamina'])});"
    )
    ctx.track_foreign_table(sub_ft)
    ctx.exec_sql(
        f"GRANT USAGE ON SCHEMA {sql_ident(ctx.schema_name)} TO {sql_ident(alice)};"
        f"GRANT SELECT ON {sql_ident(ctx.schema_name)}.{sql_ident(sub_ft)} TO {sql_ident(alice)};"
    )
    # Alice can create FT over just (id), or even if created, cannot read 'secret'
    oracle.assert_sql_error(
        f"CREATE FOREIGN TABLE {sql_ident(alice_sch)}.sneak_sub "
        f"(id bigint, secret text) SERVER lamina_server OPTIONS (table_name {sql_literal(secret['lamina'])});"
        f"SELECT * FROM {sql_ident(alice_sch)}.sneak_sub;",
        expected_substrings=("permission denied",),
        role=alice,
    )

    # Positive + REVOKE lifecycle: granting SELECT on source heap table authorizes alice,
    # and revoking SELECT immediately blocks subsequent scans on alice's foreign table.
    ctx.exec_sql(
        f"GRANT USAGE ON SCHEMA {sql_ident(ctx.schema_name)} TO {sql_ident(alice)};"
        f"GRANT SELECT ON {secret['qualified_heap']} TO {sql_ident(alice)};"
    )
    ctx.exec_sql(
        f"CREATE FOREIGN TABLE {sql_ident(alice_sch)}.alice_ok (id bigint, secret text) "
        f"SERVER lamina_server OPTIONS (table_name {sql_literal(secret['lamina'])});",
        role=alice,
    )
    res_ok = ctx.query_pg(
        f"SELECT id, secret FROM {sql_ident(alice_sch)}.alice_ok",
        role=alice,
    )
    assert res_ok == [{"id": 1, "secret": "top_secret_pw"}], f"Expected authorized read: {res_ok!r}"

    ctx.exec_sql(f"REVOKE SELECT ON {secret['qualified_heap']} FROM {sql_ident(alice)};")
    oracle.assert_sql_error(
        f"SELECT id, secret FROM {sql_ident(alice_sch)}.alice_ok;",
        expected_substrings=("permission denied",),
        role=alice,
    )
