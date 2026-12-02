"""Shared SQL execution and invariant-checking helpers for E2E test cases."""
from __future__ import annotations

import json
from typing import Any, Iterable, Sequence

from .isolation import TestContext, sql_ident, sql_literal
from .oracle import (
    assert_lamina_matches_oracle,
    compare_results,
    profile_lamina,
    query_lamina,
    query_pg_oracle,
)
from .pg_client import PgConfig, PostgresSession, PsqlError, createdb, run_psql
from .registry import SkipTest


SEGMENT_ROWS = 131072


def exec_conn(
    conn: PgConfig | PostgresSession,
    sql: str,
    *,
    schema: str | None = None,
    database: str | None = None,
    check: bool = True,
    timeout: float = 120.0,
):
    full_sql = f"SET search_path TO {sql_ident(schema)}, public;\n{sql}" if schema else sql
    if isinstance(conn, PostgresSession):
        return conn.execute(full_sql, check=check, timeout=timeout)
    return run_psql(conn, full_sql, database=database, check=check, timeout=timeout)


def scalar(
    conn: PgConfig | PostgresSession,
    sql: str,
    *,
    schema: str | None = None,
    database: str | None = None,
    timeout: float = 120.0,
) -> str:
    res = exec_conn(
        conn,
        sql,
        schema=schema,
        database=database,
        check=True,
        timeout=timeout,
    )
    lines = [ln for ln in res.stdout.splitlines() if ln != ""]
    if not lines:
        return ""
    return lines[-1].strip()


def scalar_int(
    conn: PgConfig | PostgresSession,
    sql: str,
    *,
    schema: str | None = None,
    database: str | None = None,
    timeout: float = 120.0,
) -> int:
    val = scalar(
        conn,
        sql,
        schema=schema,
        database=database,
        timeout=timeout,
    )
    return int(val)


def get_table_meta(
    conn: PgConfig | PostgresSession,
    lamina_name: str,
    *,
    schema: str | None = None,
    database: str | None = None,
) -> dict[str, Any] | None:
    raw = scalar(
        conn,
        f"SELECT row_to_json(t)::text FROM lamina.tables t WHERE t.name = {sql_literal(lamina_name)};",
        schema=schema,
        database=database,
    )
    return json.loads(raw) if raw else None


def get_segments_snapshot(
    conn: PgConfig | PostgresSession,
    lamina_name: str,
    *,
    schema: str | None = None,
    database: str | None = None,
) -> list[dict[str, Any]]:
    res = exec_conn(
        conn,
        f"""
        SELECT json_build_object(
            'ordinal', s.ordinal,
            'bytes', octet_length(s.data),
            'sha256', encode(sha256(s.data), 'hex')
        )::text
        FROM lamina.segments s
        JOIN lamina.tables t ON t.id = s.table_id
        WHERE t.name = {sql_literal(lamina_name)}
        ORDER BY s.ordinal;
        """,
        schema=schema,
        database=database,
    )
    return [json.loads(line) for line in res.stdout.splitlines() if line.strip()]


def snapshot_state(
    conn: PgConfig | PostgresSession,
    *,
    lamina_name: str | None = None,
    source_table: str | None = None,
    schema: str | None = None,
    database: str | None = None,
) -> dict[str, Any]:
    snap: dict[str, Any] = {}
    if lamina_name is not None:
        snap["meta"] = get_table_meta(conn, lamina_name, schema=schema, database=database)
        snap["segments"] = get_segments_snapshot(conn, lamina_name, schema=schema, database=database)
        snap["table_count"] = scalar_int(
            conn,
            f"SELECT count(*) FROM lamina.tables WHERE name = {sql_literal(lamina_name)};",
            schema=schema,
            database=database,
        )
    if source_table is not None:
        exists = scalar(
            conn,
            f"SELECT (to_regclass({sql_literal(source_table)}) IS NOT NULL)::text;",
            schema=schema,
            database=database,
        )
        snap["source_exists"] = exists == "true"
        if snap["source_exists"]:
            snap["source_count"] = scalar_int(
                conn,
                f"SELECT count(*) FROM {source_table};",
                schema=schema,
                database=database,
            )
    return snap


def assert_sql_fails_atomically(
    ctx: TestContext,
    sql: str,
    *,
    lamina_name: str | None = None,
    source_table: str | None = None,
    database: str | None = None,
    expected_err_substrings: Sequence[str] = (),
) -> str:
    """Assert SQL fails and leaves lamina catalog, segments, and source untouched."""
    before = snapshot_state(
        ctx.cfg,
        lamina_name=lamina_name,
        source_table=source_table,
        schema=ctx.schema_name if database is None else None,
        database=database,
    )
    prefix = f"{ctx.search_path_sql()}\n" if database is None else ""
    res = run_psql(ctx.cfg, prefix + sql, database=database, check=False)
    assert res.returncode != 0, (
        f"Expected SQL failure, but succeeded.\nSQL:\n{sql}\nSTDOUT:\n{res.stdout}"
    )
    if expected_err_substrings:
        lower_err = res.stderr.lower()
        assert any(sub.lower() in lower_err for sub in expected_err_substrings), (
            f"Error stderr did not match any of {expected_err_substrings!r}:\n{res.stderr}"
        )
    after = snapshot_state(
        ctx.cfg,
        lamina_name=lamina_name,
        source_table=source_table,
        schema=ctx.schema_name if database is None else None,
        database=database,
    )
    # Ignore created_at or ephemeral fields only if meta changed; they must be identical
    assert before == after, (
        f"State mutated despite SQL failure!\nBEFORE: {before}\nAFTER:  {after}\nSTDERR: {res.stderr}"
    )
    return res.stderr


def assert_explain_no_sort(
    conn: PgConfig | PostgresSession,
    select_sql: str,
    *,
    schema: str | None = None,
    expect_merge: bool = False,
) -> str:
    rows = query_lamina(conn, f"EXPLAIN {select_sql}", schema=schema)
    plan = "\n".join(str(r.get("plan", "")) for r in rows)
    assert "SortExec:" not in plan, f"Unexpected SortExec in plan:\n{plan}"
    if expect_merge:
        assert "SortPreservingMergeExec:" in plan, (
            f"Expected SortPreservingMergeExec in multi-segment sorted plan:\n{plan}"
        )
    return plan


def available_extension_versions(cfg: PgConfig, database: str | None = None) -> set[str]:
    res = run_psql(
        cfg,
        "SELECT version FROM pg_available_extension_versions WHERE name = 'pg_lamina';",
        database=database,
    )
    return {line.strip() for line in res.stdout.splitlines() if line.strip()}


def require_extension_versions(cfg: PgConfig, *versions: str) -> set[str]:
    avail = available_extension_versions(cfg)
    missing = [v for v in versions if v not in avail]
    if missing:
        raise SkipTest(
            f"Required pg_lamina version(s) {missing} not in pg_available_extension_versions ({sorted(avail)})"
        )
    return avail


def create_scratch_ext_db(
    ctx: TestContext,
    short_name: str,
    version: str | None = None,
) -> str:
    db_name = ctx.register_scratch_db(short_name)
    createdb(ctx.cfg, db_name)
    if version is not None:
        run_psql(
            ctx.cfg,
            f"CREATE EXTENSION pg_lamina VERSION {sql_literal(version)};",
            database=db_name,
        )
    else:
        run_psql(ctx.cfg, "CREATE EXTENSION pg_lamina;", database=db_name)
    return db_name


def verify_standard_aggregates(
    conn: PgConfig | PostgresSession,
    lamina_name: str,
    oracle_ref: str,
    *,
    schema: str | None = None,
    id_col: str = "id",
    sum_col: str = "v",
    group_col: str = "grp",
) -> None:
    """Verify count/sum/min/max/grouped aggregates against PG oracle."""
    checks = [
        (
            f"SELECT count(*) AS n, count({id_col}) AS n_id, coalesce(sum({sum_col}), 0) AS s, "
            f"min({id_col}) AS mn, max({id_col}) AS mx FROM {{tbl}}",
            True,
            ("n", "n_id", "s", "mn", "mx"),
        ),
        (
            f"SELECT {group_col}, count(*) AS n, coalesce(sum({sum_col}), 0) AS s "
            f"FROM {{tbl}} GROUP BY {group_col}",
            False,
            ("n", "s"),
        ),
    ]
    for tmpl, ordered, ints in checks:
        assert_lamina_matches_oracle(
            conn,
            tmpl.format(tbl=lamina_name),
            tmpl.format(tbl=oracle_ref),
            schema=schema,
            ordered=ordered,
            int_cols=ints,
        )
