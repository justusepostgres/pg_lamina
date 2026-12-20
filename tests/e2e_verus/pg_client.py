"""Stdlib-only PostgreSQL subprocess client for pg_lamina Verus E2E tests."""
from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
import queue
import re
import shutil
import subprocess
import sys
import threading
import time
from typing import Iterable, Mapping, Sequence
import uuid


REPO_ROOT = Path(__file__).resolve().parents[2]


def sql_ident(ident: str) -> str:
    """Quote an identifier safely for PostgreSQL SQL."""
    return '"' + ident.replace('"', '""') + '"'


class PsqlError(RuntimeError):
    """Raised when a psql / PostgreSQL CLI command fails."""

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
    """Resolve PG_BIN using the exact precedence of scripts/test.sh."""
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
    port: str
    user: str
    database: str

    @classmethod
    def from_env(
        cls,
        *,
        pg_bin: str | Path | None = None,
        host: str | None = None,
        port: str | int | None = None,
        user: str | None = None,
        database: str | None = None,
        env: Mapping[str, str] | None = None,
    ) -> "PgConfig":
        environ = env if env is not None else os.environ
        resolved_bin = resolve_pg_bin(explicit=pg_bin, env=environ)
        resolved_host = (
            host
            if host is not None
            else (environ.get("PGHOST") or str(REPO_ROOT / ".local" / "socket"))
        )
        resolved_port = (
            str(port) if port is not None else (environ.get("PGPORT") or "55437")
        )
        resolved_user = (
            user if user is not None else (environ.get("PGUSER") or "postgres")
        )
        resolved_db = (
            database
            if database is not None
            else (environ.get("PGDATABASE") or "pg_lamina_e2e_verus")
        )
        return cls(
            pg_bin=resolved_bin,
            host=resolved_host,
            port=resolved_port,
            user=resolved_user,
            database=resolved_db,
        )

    def binary(self, name: str) -> str:
        return str(self.pg_bin / name)

    def child_env(self, *, application_name: str | None = None) -> dict[str, str]:
        env = dict(os.environ)
        if self.host:
            env["PGHOST"] = self.host
        if self.port:
            env["PGPORT"] = self.port
        if self.user:
            env["PGUSER"] = self.user
        if self.database:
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


def run_psql(
    cfg: PgConfig,
    sql: str,
    *,
    database: str | None = None,
    timeout: float = 120.0,
    check: bool = True,
    on_error_stop: bool = True,
    application_name: str | None = None,
) -> PsqlResult:
    """Execute SQL via a one-shot psql subprocess and capture stdout/stderr."""
    cmd = cfg.psql_args(database=database, on_error_stop=on_error_stop)
    payload = sql if sql.endswith("\n") else sql + "\n"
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


def copy_csv_stdin(
    cfg: PgConfig,
    qualified_table: str,
    csv_lines: Iterable[str],
    *,
    columns: Sequence[str] | None = None,
    schema: str | None = None,
    database: str | None = None,
    timeout: float = 120.0,
    check: bool = True,
) -> PsqlResult:
    """Stream CSV rows into PostgreSQL via psql COPY FROM STDIN."""
    col_clause = f"({', '.join(columns)})" if columns else ""
    prefix = f"SET search_path TO {sql_ident(schema)}, public;\n" if schema else ""
    header = f"{prefix}COPY {qualified_table} {col_clause} FROM STDIN WITH (FORMAT csv);\n"
    body_parts = [header]
    for line in csv_lines:
        body_parts.append(line if line.endswith("\n") else line + "\n")
    body_parts.append("\\.\n")
    payload = "".join(body_parts)
    return run_psql(
        cfg,
        payload,
        database=database,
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


def pg_dump(
    cfg: PgConfig,
    db_name: str,
    output_path: str | Path,
    *,
    custom_format: bool = True,
    timeout: float = 120.0,
) -> None:
    cmd = [cfg.binary("pg_dump")]
    if custom_format:
        cmd.append("-Fc")
    cmd.extend(["-f", str(output_path), db_name])
    proc = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        env=cfg.child_env(),
        timeout=timeout,
    )
    if proc.returncode != 0:
        raise PsqlError(
            f"pg_dump {db_name} failed: {proc.stderr.strip()}",
            returncode=proc.returncode,
            stdout=proc.stdout,
            stderr=proc.stderr,
        )


def pg_restore(
    cfg: PgConfig,
    db_name: str,
    dump_path: str | Path,
    *,
    timeout: float = 120.0,
) -> None:
    cmd = [
        cfg.binary("pg_restore"),
        "--exit-on-error",
        "-d",
        db_name,
        str(dump_path),
    ]
    proc = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        env=cfg.child_env(),
        timeout=timeout,
    )
    if proc.returncode != 0:
        raise PsqlError(
            f"pg_restore {db_name} failed: {proc.stderr.strip()}",
            returncode=proc.returncode,
            stdout=proc.stdout,
            stderr=proc.stderr,
        )


def pg_isready(cfg: PgConfig, *, timeout: float = 5.0) -> bool:
    """Return True if PostgreSQL accepts connections at cfg.host:cfg.port."""
    cmd = [
        cfg.binary("pg_isready"),
        "-h",
        cfg.host,
        "-p",
        cfg.port,
        "-q",
    ]
    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            env=cfg.child_env(),
            timeout=timeout,
        )
        return proc.returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def pg_ctl(
    cfg: PgConfig,
    action: str,
    *,
    data_dir: str | Path | None = None,
    mode: str | None = None,
    log_file: str | Path | None = None,
    wait: bool = True,
    timeout: float = 60.0,
    check: bool = True,
) -> PsqlResult:
    """Invoke pg_ctl against data_dir (default .local/pgdata) with macOS taskpolicy support."""
    allowed_actions = {"start", "stop", "restart", "status", "reload"}
    if action not in allowed_actions:
        raise ValueError(f"Unsupported pg_ctl action {action!r}; expected one of {sorted(allowed_actions)}")

    resolved_data_dir = Path(data_dir) if data_dir is not None else (REPO_ROOT / ".local" / "pgdata")
    cmd = [cfg.binary("pg_ctl"), "-D", str(resolved_data_dir)]

    if action in {"start", "restart"}:
        resolved_log = Path(log_file) if log_file is not None else (REPO_ROOT / ".local" / "postgres.log")
        resolved_log.parent.mkdir(parents=True, exist_ok=True)
        cmd.extend(["-l", str(resolved_log)])

    if mode:
        cmd.extend(["-m", mode])

    if wait and action in {"start", "stop", "restart"}:
        cmd.append("-w")

    cmd.append(action)

    proc = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        env=cfg.child_env(),
        timeout=timeout,
    )
    res = PsqlResult(
        returncode=proc.returncode,
        stdout=proc.stdout,
        stderr=proc.stderr,
    )
    if res.returncode == 0 and action in {"start", "restart"} and sys.platform == "darwin":
        pid_file = resolved_data_dir / "postmaster.pid"
        if pid_file.is_file():
            try:
                first_line = pid_file.read_text(encoding="utf-8").splitlines()[0].strip()
                if first_line.isdigit():
                    subprocess.run(
                        ["taskpolicy", "-B", "-p", first_line],
                        capture_output=True,
                        text=True,
                        check=False,
                        timeout=5.0,
                    )
            except (OSError, IndexError, subprocess.TimeoutExpired):
                pass

    if check and res.returncode != 0:
        raise PsqlError(
            f"pg_ctl {action} failed (rc={res.returncode}): {res.stderr.strip() or res.stdout.strip()}",
            returncode=res.returncode,
            stdout=res.stdout,
            stderr=res.stderr,
        )
    return res


class PostgresSession:
    """Persistent psql pipe supporting same-backend caches, transactions, and lock tests."""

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
