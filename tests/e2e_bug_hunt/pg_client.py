"""Stdlib-only PostgreSQL subprocess client for pg_lamina E2E bug-hunt tests."""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import json
import os
from pathlib import Path
import queue
import re
import shutil
import subprocess
import threading
import time
from typing import Any, Iterable, Mapping, Sequence
import uuid


REPO_ROOT = Path(__file__).resolve().parents[2]


def sql_ident(ident: str) -> str:
    """Quote a PostgreSQL identifier safely."""
    return '"' + ident.replace('"', '""') + '"'


def sql_literal(value: str) -> str:
    """Quote a PostgreSQL single-quoted string literal safely."""
    return "'" + value.replace("'", "''") + "'"


class PsqlError(RuntimeError):
    """Raised when a psql or PostgreSQL utility command fails."""

    def __init__(
        self,
        message: str,
        *,
        returncode: int = 1,
        stdout: str = "",
        stderr: str = "",
        sql: str = "",
    ) -> None:
        super().__init__(message)
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr
        self.sql = sql


@dataclass(frozen=True)
class PsqlResult:
    returncode: int
    stdout: str
    stderr: str

    @property
    def ok(self) -> bool:
        return self.returncode == 0


def resolve_pg_bin(
    explicit: str | Path | None = None,
    env: Mapping[str, str] | None = None,
    pg_major: str | None = None,
) -> Path:
    """Resolve PG_BIN directory using scripts/test.sh precedence."""
    environ = env if env is not None else os.environ
    major = pg_major or environ.get("PG_MAJOR", "17")

    if explicit:
        return Path(explicit)

    env_bin = environ.get("PG_BIN", "").strip()
    if env_bin:
        return Path(env_bin)

    debian_bin = Path(f"/usr/lib/postgresql/{major}/bin")
    if os.access(debian_bin / "psql", os.X_OK):
        return debian_bin

    brew_bin = Path(f"/opt/homebrew/opt/postgresql@{major}/bin")
    if os.access(brew_bin / "psql", os.X_OK):
        return brew_bin

    which_psql = shutil.which("psql", path=environ.get("PATH"))
    if which_psql:
        return Path(which_psql).resolve().parent

    return brew_bin


@dataclass(frozen=True)
class PgConfig:
    pg_bin: Path
    host: str
    port: int
    user: str = "postgres"
    database: str = "postgres"

    def with_database(self, database: str) -> "PgConfig":
        return PgConfig(
            pg_bin=self.pg_bin,
            host=self.host,
            port=self.port,
            user=self.user,
            database=database,
        )

    def binary(self, name: str) -> str:
        return str(self.pg_bin / name)

    def child_env(self, *, application_name: str | None = None) -> dict[str, str]:
        env = dict(os.environ)
        # Clear ambient PG* variables so we never accidentally connect to .local/pgdata or 55437.
        for key in (
            "PGHOST",
            "PGHOSTADDR",
            "PGPORT",
            "PGUSER",
            "PGDATABASE",
            "PGDATA",
            "PGPASSFILE",
            "PGSERVICE",
        ):
            env.pop(key, None)
        env["PGHOST"] = self.host
        env["PGPORT"] = str(self.port)
        env["PGUSER"] = self.user
        env["PGDATABASE"] = self.database
        if application_name:
            env["PGAPPNAME"] = application_name
        return env

    def psql_args(
        self,
        *,
        database: str | None = None,
        on_error_stop: bool = True,
        extra_args: Sequence[str] = (),
    ) -> list[str]:
        cmd = [
            self.binary("psql"),
            "-XAtq",
            "-v",
            f"ON_ERROR_STOP={'1' if on_error_stop else '0'}",
            "-d",
            database or self.database,
        ]
        if extra_args:
            cmd.extend(extra_args)
        return cmd


def run_sql(
    cfg: PgConfig,
    sql: str,
    *,
    database: str | None = None,
    schema: str | None = None,
    timeout: float = 120.0,
    check: bool = True,
    on_error_stop: bool = True,
    application_name: str | None = None,
) -> PsqlResult:
    """Execute SQL via a one-shot psql subprocess and capture stdout/stderr."""
    prefix = f"SET search_path TO {sql_ident(schema)}, public;\n" if schema else ""
    payload = prefix + sql
    if not payload.endswith("\n"):
        payload += "\n"
    cmd = cfg.psql_args(database=database, on_error_stop=on_error_stop)
    proc = subprocess.run(
        cmd,
        input=payload,
        capture_output=True,
        text=True,
        env=cfg.child_env(application_name=application_name),
        timeout=timeout,
    )
    res = PsqlResult(
        returncode=proc.returncode,
        stdout=proc.stdout,
        stderr=proc.stderr,
    )
    if check and res.returncode != 0:
        raise PsqlError(
            f"psql failed (rc={res.returncode}): {res.stderr.strip() or res.stdout.strip()}",
            returncode=res.returncode,
            stdout=res.stdout,
            stderr=res.stderr,
            sql=sql,
        )
    return res


def query_scalar(
    conn: PgConfig | "PostgresSession",
    sql: str,
    *,
    schema: str | None = None,
    database: str | None = None,
    timeout: float = 120.0,
) -> str:
    """Execute a query returning a single scalar string value."""
    if isinstance(conn, PostgresSession):
        full = f"SET search_path TO {sql_ident(schema)}, public;\n{sql}" if schema else sql
        res = conn.execute(full, check=True, timeout=timeout)
    else:
        res = run_sql(conn, sql, database=database, schema=schema, check=True, timeout=timeout)
    lines = [ln for ln in res.stdout.splitlines() if ln != ""]
    return lines[-1] if lines else ""


def query_jsonb(
    conn: PgConfig | "PostgresSession",
    sql: str,
    *,
    schema: str | None = None,
    database: str | None = None,
    timeout: float = 120.0,
) -> list[dict[str, Any]]:
    """Execute SQL returning jsonb rows (one JSON object per line) using Decimal floats."""
    if isinstance(conn, PostgresSession):
        full = f"SET search_path TO {sql_ident(schema)}, public;\n{sql}" if schema else sql
        res = conn.execute(full, check=True, timeout=timeout)
    else:
        res = run_sql(conn, sql, database=database, schema=schema, check=True, timeout=timeout)
    rows: list[dict[str, Any]] = []
    for raw in res.stdout.splitlines():
        line = raw.strip()
        if not line:
            continue
        parsed = json.loads(line, parse_float=Decimal)
        if not isinstance(parsed, dict):
            raise ValueError(f"Expected JSON object row, got {type(parsed).__name__}: {parsed!r}")
        rows.append(parsed)
    return rows


def copy_csv_stdin(
    cfg: PgConfig,
    qualified_table: str,
    csv_lines: Iterable[str],
    *,
    columns: Sequence[str] | None = None,
    schema: str | None = None,
    database: str | None = None,
    delimiter: str = ",",
    header: bool = False,
    timeout: float = 120.0,
    check: bool = True,
) -> PsqlResult:
    """Stream CSV/TSV rows into PostgreSQL via psql COPY FROM STDIN."""
    col_clause = f"({', '.join(sql_ident(c) for c in columns)})" if columns else ""
    opts = [f"FORMAT csv", f"DELIMITER {sql_literal(delimiter)}"]
    if header:
        opts.append("HEADER true")
    copy_stmt = f"COPY {qualified_table} {col_clause} FROM STDIN WITH ({', '.join(opts)});\n"
    body_parts = [copy_stmt]
    for line in csv_lines:
        body_parts.append(line if line.endswith("\n") else line + "\n")
    body_parts.append("\\.\n")
    payload = "".join(body_parts)
    return run_sql(
        cfg,
        payload,
        database=database,
        schema=schema,
        timeout=timeout,
        check=check,
        on_error_stop=True,
    )


def createdb(
    cfg: PgConfig,
    db_name: str,
    *,
    template: str | None = None,
    timeout: float = 60.0,
) -> None:
    cmd = [cfg.binary("createdb")]
    if template:
        cmd.extend(["-T", template])
    cmd.append(db_name)
    proc = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        env=cfg.child_env(),
        timeout=timeout,
    )
    if proc.returncode != 0:
        raise PsqlError(
            f"createdb {db_name} failed: {proc.stderr.strip()}",
            returncode=proc.returncode,
            stdout=proc.stdout,
            stderr=proc.stderr,
        )


def dropdb(
    cfg: PgConfig,
    db_name: str,
    *,
    if_exists: bool = True,
    force: bool = True,
    timeout: float = 60.0,
) -> None:
    cmd = [cfg.binary("dropdb")]
    if if_exists:
        cmd.append("--if-exists")
    if force:
        cmd.append("--force")
    cmd.append(db_name)
    proc = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        env=cfg.child_env(),
        timeout=timeout,
    )
    if proc.returncode != 0 and force:
        cmd_no_force = [cfg.binary("dropdb")]
        if if_exists:
            cmd_no_force.append("--if-exists")
        cmd_no_force.append(db_name)
        proc = subprocess.run(
            cmd_no_force,
            capture_output=True,
            text=True,
            env=cfg.child_env(),
            timeout=timeout,
        )
    if proc.returncode != 0:
        raise PsqlError(
            f"dropdb {db_name} failed: {proc.stderr.strip()}",
            returncode=proc.returncode,
            stdout=proc.stdout,
            stderr=proc.stderr,
        )


class PostgresSession:
    """Persistent psql pipe supporting multi-statement transactions, savepoints, and locks."""

    def __init__(
        self,
        cfg: PgConfig,
        *,
        database: str | None = None,
        on_error_stop: bool = False,
        application_name: str | None = None,
    ) -> None:
        self.cfg = cfg
        self.on_error_stop = on_error_stop
        self._closed = False
        self._out_queue: queue.Queue[str | None] = queue.Queue()
        self._err_queue: queue.Queue[str | None] = queue.Queue()
        self.process = subprocess.Popen(
            cfg.psql_args(database=database, on_error_stop=on_error_stop),
            env=cfg.child_env(application_name=application_name),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        self._stdout_thread = threading.Thread(
            target=self._drain_stdout, daemon=True
        )
        self._stderr_thread = threading.Thread(
            target=self._drain_stderr, daemon=True
        )
        self._stdout_thread.start()
        self._stderr_thread.start()

    def _drain_stdout(self) -> None:
        assert self.process.stdout is not None
        try:
            for line in self.process.stdout:
                self._out_queue.put(line)
        finally:
            self._out_queue.put(None)

    def _drain_stderr(self) -> None:
        assert self.process.stderr is not None
        try:
            for line in self.process.stderr:
                self._err_queue.put(line)
        finally:
            self._err_queue.put(None)

    def _abort_process(self) -> None:
        self._closed = True
        try:
            if self.process.stdin:
                self.process.stdin.close()
        except Exception:
            pass
        try:
            self.process.terminate()
            self.process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            self.process.kill()
            try:
                self.process.wait(timeout=2)
            except Exception:
                pass
        except Exception:
            try:
                self.process.kill()
            except Exception:
                pass
        self._stdout_thread.join(timeout=1)
        self._stderr_thread.join(timeout=1)
        for stream in (self.process.stdout, self.process.stderr):
            try:
                if stream:
                    stream.close()
            except Exception:
                pass

    def execute(
        self,
        sql: str,
        *,
        check: bool = True,
        timeout: float = 120.0,
    ) -> PsqlResult:
        if self._closed:
            raise RuntimeError("PostgresSession is closed")
        assert self.process.stdin is not None
        assert self.process.stdout is not None

        token = uuid.uuid4().hex[:12]
        out_marker = f"__E2E_OUT_{token}__"
        err_marker = f"__E2E_ERR_{token}__"

        body = sql.rstrip()
        if body and not body.endswith(";"):
            body += "\n;"
        script = f"{body}\n\\echo {out_marker}\n\\warn {err_marker}\n"
        try:
            self.process.stdin.write(script)
            self.process.stdin.flush()
        except BrokenPipeError as exc:
            self._closed = True
            rc = self.process.wait(timeout=5)
            err = self._drain_available_stderr()
            raise PsqlError(
                f"psql session closed unexpectedly (rc={rc}): {err}",
                returncode=rc,
                stderr=err,
                sql=sql,
            ) from exc

        deadline = time.monotonic() + timeout
        out_lines: list[str] = []
        saw_out_marker = False
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                self._abort_process()
                raise TimeoutError(f"Timed out waiting for psql stdout marker on SQL: {sql[:120]}")
            try:
                line = self._out_queue.get(timeout=remaining)
            except queue.Empty as exc:
                self._abort_process()
                raise TimeoutError(f"Timed out waiting for psql stdout marker on SQL: {sql[:120]}") from exc
            if line is None:
                break
            if line.rstrip("\r\n") == out_marker:
                saw_out_marker = True
                break
            out_lines.append(line)

        err_lines: list[str] = []
        saw_err_marker = False
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                self._abort_process()
                raise TimeoutError(f"Timed out waiting for psql stderr marker on SQL: {sql[:120]}")
            try:
                eline = self._err_queue.get(timeout=remaining)
            except queue.Empty as exc:
                self._abort_process()
                raise TimeoutError(f"Timed out waiting for psql stderr marker on SQL: {sql[:120]}") from exc
            if eline is None:
                break
            if eline.rstrip("\r\n") == err_marker:
                saw_err_marker = True
                break
            err_lines.append(eline)

        stdout = "".join(out_lines)
        stderr = "".join(err_lines)

        if not saw_out_marker or not saw_err_marker:
            rc = self.process.wait(timeout=5)
            self._closed = True
            res = PsqlResult(returncode=rc or 1, stdout=stdout, stderr=stderr)
            if check:
                raise PsqlError(
                    f"psql session exited (rc={res.returncode}): {stderr.strip() or stdout.strip()}",
                    returncode=res.returncode,
                    stdout=stdout,
                    stderr=stderr,
                    sql=sql,
                )
            return res

        has_error = bool(re.search(r"(?m)^(?:psql:.*?: )?(?:ERROR|FATAL):", stderr))
        rc = 1 if has_error else 0
        res = PsqlResult(returncode=rc, stdout=stdout, stderr=stderr)
        if check and has_error:
            raise PsqlError(
                f"SQL error in PostgresSession: {stderr.strip()}",
                returncode=1,
                stdout=stdout,
                stderr=stderr,
                sql=sql,
            )
        return res

    def _drain_available_stderr(self) -> str:
        lines: list[str] = []
        while True:
            try:
                item = self._err_queue.get_nowait()
            except queue.Empty:
                break
            if item is None:
                break
            lines.append(item)
        return "".join(lines)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            if self.process.stdin:
                self.process.stdin.close()
        except Exception:
            pass
        try:
            self.process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=5)
        self._stdout_thread.join(timeout=2)
        self._stderr_thread.join(timeout=2)
        for stream in (self.process.stdout, self.process.stderr):
            try:
                if stream:
                    stream.close()
            except Exception:
                pass

    def __enter__(self) -> "PostgresSession":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()
