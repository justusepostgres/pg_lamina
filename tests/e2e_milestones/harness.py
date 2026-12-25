"""Stdlib-only ephemeral PostgreSQL cluster, query helpers, PgOracle, and dataset generators."""
from __future__ import annotations

import atexit
from collections import deque
import csv
from dataclasses import dataclass, field
import datetime as dt
from decimal import Decimal
import hashlib
import io
import json
import math
import os
from pathlib import Path
import queue
import random
import re
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Callable, Iterable, Mapping, Sequence
import uuid


REPO_ROOT = Path(__file__).resolve().parents[2]
DEV_PORT = 55437
MACOS_SUN_LEN = 104
GRANULE_ROWS = 8192

_VALID_DIALECTS = ("clickhouse", "postgres")
_GUC_NAME_RE = re.compile(r"^[a-z_][a-z0-9_]*(?:\.[a-z_][a-z0-9_]*)*$")
_DOLLAR_TAG_RE = re.compile(r"\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$")
_TS_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-]\d{2}(?::?\d{2})?)?$"
)
_SPECIAL_FLOATS = {"NaN", "Infinity", "-Infinity"}
_EPOCH_DATE = dt.date(1970, 1, 1)
_EPOCH_DT = dt.datetime(1970, 1, 1, 0, 0, 0)

_ACTIVE_CLUSTERS: list["EphemeralCluster"] = []
_ACTIVE_LOCK = threading.Lock()
_CLEANUP_REGISTERED = False


# ---------------------------------------------------------------------------
# SQL Quoting, Identifiers, and Error Types
# ---------------------------------------------------------------------------

def sql_ident(ident: str) -> str:
    """Quote a PostgreSQL identifier safely."""
    return '"' + ident.replace('"', '""') + '"'


def sql_literal(value: str) -> str:
    """Quote a PostgreSQL single-quoted string literal safely."""
    return "'" + value.replace("'", "''") + "'"


def escape_like(value: str) -> str:
    """Escape LIKE meta-characters (\\, %, _) using backslash escape."""
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def make_pg_identifier(prefix: str, raw_name: str, *, fallback: str = "id") -> str:
    """Build a valid PostgreSQL identifier <= 63 UTF-8 bytes matching ^[a-z_][a-z0-9_]*$."""
    clean_fallback = re.sub(r"[^a-z0-9_]+", "_", fallback.lower()).strip("_") or "id"
    if clean_fallback[0].isdigit():
        clean_fallback = f"_{clean_fallback}"

    clean_prefix = re.sub(r"[^a-z0-9_]+", "_", prefix.lower())
    clean_prefix = re.sub(r"_+", "_", clean_prefix)
    if clean_prefix and clean_prefix[0].isdigit():
        clean_prefix = f"_{clean_prefix}"

    sanitized = re.sub(r"[^a-z0-9_]+", "_", raw_name.lower()).strip("_")
    clean = sanitized or clean_fallback
    if not clean_prefix and clean[0].isdigit():
        clean = f"_{clean}"

    altered = clean_prefix != prefix or clean != raw_name
    candidate = f"{clean_prefix}{clean}"
    if not altered and len(candidate.encode("utf-8")) <= 63:
        return candidate

    digest = hashlib.sha1(f"{prefix}\x00{raw_name}".encode("utf-8")).hexdigest()[:6]
    if altered:
        hashed_candidate = f"{candidate}_{digest}"
        if len(hashed_candidate.encode("utf-8")) <= 63:
            return hashed_candidate

    prefix_bytes = clean_prefix.encode("utf-8")
    max_clean = 63 - len(prefix_bytes) - 1 - len(digest)
    if max_clean >= 1:
        trimmed = clean[:max_clean].rstrip("_") or clean_fallback[:max_clean]
        if trimmed:
            if not clean_prefix and trimmed[0].isdigit():
                trimmed = f"_{trimmed[:max(0, max_clean - 1)]}"
            res = f"{clean_prefix}{trimmed}_{digest}"
            if len(res.encode("utf-8")) <= 63:
                return res
    if max_clean == 0:
        p_head = clean_prefix.rstrip("_")
        res = f"{p_head}_{digest}" if p_head else f"_{digest}"
        if len(res.encode("utf-8")) <= 63:
            return res

    prefix_budget = 63 - 1 - len(digest)
    p_trimmed = clean_prefix[:prefix_budget].rstrip("_")
    if p_trimmed:
        return f"{p_trimmed}_{digest}"
    return f"{clean_fallback[:prefix_budget] or 'id'}_{digest}"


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


class OracleMismatch(AssertionError):
    """Raised when lamina / FDW output diverges from the PostgreSQL oracle."""


# ---------------------------------------------------------------------------
# PostgreSQL Binary Resolution & PgConfig
# ---------------------------------------------------------------------------

def _has_server_pg_binaries(pg_bin: Path) -> bool:
    return all(
        (pg_bin / tool).is_file() and os.access(pg_bin / tool, os.X_OK)
        for tool in ("initdb", "pg_ctl", "psql")
    )


def resolve_pg_bin(
    explicit: str | Path | None = None,
    pg_major: int | str | None = 17,
    env: Mapping[str, str] | None = None,
) -> Path:
    """Resolve PostgreSQL server bin directory containing initdb, pg_ctl, and psql.

    Precedence:
    1. explicit path (must contain initdb, pg_ctl, psql)
    2. /usr/lib/postgresql/{major}/bin
    3. /opt/homebrew/opt/postgresql@{major}/bin
    4. $PG_BIN (if set and valid)
    5. directories on $PATH containing an executable psql ONLY if initdb & pg_ctl
       also exist there (avoids client-only libpq/bin on macOS).
    """
    environ = env if env is not None else os.environ
    major = str(pg_major) if pg_major is not None else environ.get("PG_MAJOR", "17")

    if explicit is not None:
        cand = Path(explicit)
        if not _has_server_pg_binaries(cand):
            missing = [
                t for t in ("initdb", "pg_ctl", "psql")
                if not ((cand / t).is_file() and os.access(cand / t, os.X_OK))
            ]
            raise FileNotFoundError(
                f"Explicit pg_bin {cand} is missing required PostgreSQL binaries: {missing}"
            )
        return cand

    candidates: list[Path] = [
        Path(f"/usr/lib/postgresql/{major}/bin"),
        Path(f"/opt/homebrew/opt/postgresql@{major}/bin"),
    ]
    env_bin = environ.get("PG_BIN", "").strip()
    if env_bin:
        candidates.append(Path(env_bin))

    for path_entry in environ.get("PATH", "").split(os.pathsep):
        if not path_entry:
            continue
        entry_dir = Path(path_entry)
        psql_path = entry_dir / "psql"
        if psql_path.is_file() and os.access(psql_path, os.X_OK):
            if entry_dir not in candidates:
                candidates.append(entry_dir)
            resolved_dir = psql_path.resolve().parent
            if resolved_dir not in candidates:
                candidates.append(resolved_dir)

    for cand in candidates:
        if _has_server_pg_binaries(cand):
            return cand

    raise FileNotFoundError(
        f"Could not find PostgreSQL {major} server binaries (initdb, pg_ctl, psql). "
        f"Checked: {[str(c) for c in candidates]}"
    )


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

    def with_user(self, user: str) -> "PgConfig":
        return PgConfig(
            pg_bin=self.pg_bin,
            host=self.host,
            port=self.port,
            user=user,
            database=self.database,
        )

    def binary(self, name: str) -> str:
        return str(self.pg_bin / name)

    def child_env(self, *, application_name: str | None = None) -> dict[str, str]:
        env = dict(os.environ)
        for key in (
            "PGHOST",
            "PGHOSTADDR",
            "PGPORT",
            "PGUSER",
            "PGDATABASE",
            "PGDATA",
            "PGPASSFILE",
            "PGSERVICE",
            "PGOPTIONS",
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


# ---------------------------------------------------------------------------
# Low-Level SQL Execution & Persistent PostgresSession
# ---------------------------------------------------------------------------

def _format_guc_value(value: Any) -> str:
    if isinstance(value, bool):
        return "'on'" if value else "'off'"
    if isinstance(value, (int, float, Decimal)):
        return str(value)
    if isinstance(value, str):
        return sql_literal(value)
    raise TypeError(f"Unsupported GUC value type: {type(value).__name__}")


def _build_sql_prefix(
    *,
    schema: str | None = None,
    gucs: Mapping[str, Any] | None = None,
) -> str:
    stmts: list[str] = []
    if schema:
        stmts.append(f"SET search_path TO {sql_ident(schema)}, public;")
    if gucs:
        for k, v in gucs.items():
            if not _GUC_NAME_RE.fullmatch(k):
                raise ValueError(f"Invalid GUC name: {k!r}")
            stmts.append(f"SET {k} = {_format_guc_value(v)};")
    return ("\n".join(stmts) + "\n") if stmts else ""


def run_sql(
    cfg: PgConfig,
    sql: str,
    *,
    database: str | None = None,
    schema: str | None = None,
    role: str | None = None,
    gucs: Mapping[str, Any] | None = None,
    timeout: float = 120.0,
    check: bool = True,
    on_error_stop: bool = True,
    application_name: str | None = None,
) -> PsqlResult:
    """Execute SQL via a one-shot psql subprocess and capture stdout/stderr."""
    target_cfg = cfg.with_user(role) if role else cfg
    payload = _build_sql_prefix(schema=schema, gucs=gucs) + sql
    if not payload.endswith("\n"):
        payload += "\n"
    cmd = target_cfg.psql_args(database=database, on_error_stop=on_error_stop)
    proc = subprocess.run(
        cmd,
        input=payload,
        capture_output=True,
        text=True,
        env=target_cfg.child_env(application_name=application_name),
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
    delimiter: str = ",",
    header: bool = False,
    timeout: float = 120.0,
    check: bool = True,
) -> PsqlResult:
    """Stream CSV/TSV rows into PostgreSQL via psql COPY FROM STDIN."""
    col_clause = f"({', '.join(sql_ident(c) for c in columns)})" if columns else ""
    opts = ["FORMAT csv", f"DELIMITER {sql_literal(delimiter)}"]
    if header:
        opts.append("HEADER true")
    copy_stmt = f"COPY {qualified_table} {col_clause} FROM STDIN WITH ({', '.join(opts)});\n"
    body_parts = [copy_stmt]
    for line in csv_lines:
        body_parts.append(line if line.endswith("\n") else line + "\n")
    body_parts.append("\\.\n")
    return run_sql(
        cfg,
        "".join(body_parts),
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
    """Persistent psql pipe supporting multi-statement transactions, savepoints, and SET ROLE."""

    def __init__(
        self,
        cfg: PgConfig,
        *,
        database: str | None = None,
        role: str | None = None,
        on_error_stop: bool = False,
        application_name: str | None = None,
    ) -> None:
        effective_cfg = cfg.with_user(role) if role else cfg
        self.cfg = effective_cfg
        self.on_error_stop = on_error_stop
        self._closed = False
        self._out_queue: queue.Queue[str | None] = queue.Queue()
        self._err_queue: queue.Queue[str | None] = queue.Queue()
        self.process = subprocess.Popen(
            effective_cfg.psql_args(database=database, on_error_stop=on_error_stop),
            env=effective_cfg.child_env(application_name=application_name),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        self._stdout_thread = threading.Thread(target=self._drain_stdout, daemon=True)
        self._stderr_thread = threading.Thread(target=self._drain_stderr, daemon=True)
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
        out_marker = f"__E2E_M_OUT_{token}__"
        err_marker = f"__E2E_M_ERR_{token}__"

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

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


# ---------------------------------------------------------------------------
# EphemeralCluster Management
# ---------------------------------------------------------------------------

def allocate_free_port(
    explicit_port: int | None = None,
    *,
    allow_dev_port: bool = False,
) -> int:
    """Allocate a free ephemeral TCP port on 127.0.0.1, rejecting dev port 55437."""
    if explicit_port is not None:
        if explicit_port <= 0 or explicit_port > 65535:
            raise ValueError(f"Invalid port: {explicit_port}")
        if explicit_port == DEV_PORT and not allow_dev_port:
            raise ValueError(
                f"Refusing to use dev-cluster port {DEV_PORT} without allow_dev_port=True"
            )
        return explicit_port

    for _ in range(32):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            port = int(sock.getsockname()[1])
        if port != DEV_PORT or allow_dev_port:
            return port
    raise RuntimeError("Failed to allocate an ephemeral port != 55437")


@dataclass(frozen=True)
class ClusterPaths:
    root: Path
    pgdata: Path
    sock_dir: Path
    log_file: Path
    profile: str


def build_cluster_paths(
    profile: str = "standard",
    *,
    base_dir: Path | None = None,
) -> ClusterPaths:
    """Create isolated /tmp/pgl_m_<rand> paths safe under macOS SUN_LEN=104."""
    if profile not in ("standard", "oracle_only"):
        raise ValueError(f"Unknown cluster profile: {profile!r}")

    tmp_base = base_dir if base_dir is not None else Path("/tmp")
    tmp_base.mkdir(parents=True, exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix="pgl_m_", dir=str(tmp_base)))
    sock_dir = root / "s"
    pgdata = root / "pgdata"
    log_file = root / "postgresql.log"
    return ClusterPaths(
        root=root,
        pgdata=pgdata,
        sock_dir=sock_dir,
        log_file=log_file,
        profile=profile,
    )


def _cleanup_all_clusters() -> None:
    with _ACTIVE_LOCK:
        clusters = list(_ACTIVE_CLUSTERS)
    for cl in reversed(clusters):
        try:
            cl.cleanup()
        except Exception:
            pass


def _install_cleanup_hooks() -> None:
    global _CLEANUP_REGISTERED
    if _CLEANUP_REGISTERED:
        return
    _CLEANUP_REGISTERED = True
    atexit.register(_cleanup_all_clusters)
    if threading.current_thread() is threading.main_thread():
        for sig in (signal.SIGINT, signal.SIGTERM):
            prev = signal.getsignal(sig)

            def _handler(signum: int, frame: Any, _prev: Any = prev) -> None:
                _cleanup_all_clusters()
                if callable(_prev):
                    _prev(signum, frame)
                elif _prev == signal.SIG_DFL:
                    signal.signal(signum, signal.SIG_DFL)
                    os.kill(os.getpid(), signum)

            try:
                signal.signal(sig, _handler)
            except ValueError:
                pass


class EphemeralCluster:
    """Isolated ephemeral PostgreSQL cluster under /tmp/pgl_m_<rand>."""

    def __init__(
        self,
        *,
        pg_major: int | str = 17,
        pg_bin: str | Path | None = None,
        port: int | None = None,
        allow_dev_port: bool = False,
        profile: str = "standard",
        sql_dialect: str = "clickhouse",
        reconcile_interval_ms: int = 0,
        extra_conf: Sequence[str] = (),
        keep_tmp: bool = False,
        work_db: str = "e2e_milestones",
        base_dir: Path | None = None,
    ) -> None:
        if sql_dialect not in _VALID_DIALECTS:
            raise ValueError(f"Invalid sql_dialect {sql_dialect!r}; expected {_VALID_DIALECTS}")
        self.pg_major = int(pg_major)
        self.pg_bin = resolve_pg_bin(explicit=pg_bin, pg_major=self.pg_major)
        self.port = allocate_free_port(port, allow_dev_port=allow_dev_port)
        self.profile = profile
        self.sql_dialect = sql_dialect
        self.reconcile_interval_ms = reconcile_interval_ms
        self.extra_conf = tuple(extra_conf)
        self.keep_tmp = keep_tmp
        self.work_db = work_db
        self.paths = build_cluster_paths(profile=profile, base_dir=base_dir)
        self._started = False
        self._cleaned = False

        _install_cleanup_hooks()
        with _ACTIVE_LOCK:
            _ACTIVE_CLUSTERS.append(self)

    @property
    def root(self) -> Path:
        return self.paths.root

    @property
    def pgdata(self) -> Path:
        return self.paths.pgdata

    @property
    def sock_dir(self) -> Path:
        return self.paths.sock_dir

    @property
    def log_file(self) -> Path:
        return self.paths.log_file

    def base_config(self, database: str | None = None, *, user: str = "postgres") -> PgConfig:
        return PgConfig(
            pg_bin=self.pg_bin,
            host=str(self.paths.sock_dir),
            port=self.port,
            user=user,
            database=database or self.work_db,
        )

    def _run_pg_bin(
        self,
        tool: str,
        args: Sequence[str],
        *,
        timeout: float = 60.0,
    ) -> subprocess.CompletedProcess[str]:
        cmd = [str(self.pg_bin / tool), *args]
        env = dict(os.environ)
        for key in (
            "PGHOST",
            "PGHOSTADDR",
            "PGPORT",
            "PGUSER",
            "PGDATABASE",
            "PGDATA",
            "PGPASSFILE",
            "PGSERVICE",
            "PGOPTIONS",
        ):
            env.pop(key, None)
        return subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            env=env,
            timeout=timeout,
        )

    def _apply_macos_taskpolicy(self) -> None:
        if sys.platform != "darwin":
            return
        pid_file = self.paths.pgdata / "postmaster.pid"
        if not pid_file.is_file():
            return
        try:
            pid_line = pid_file.read_text(encoding="utf-8").splitlines()[0].strip()
            if pid_line.isdigit():
                subprocess.run(
                    ["taskpolicy", "-B", "-p", pid_line],
                    capture_output=True,
                    text=True,
                    check=False,
                    timeout=5.0,
                )
        except (OSError, IndexError, subprocess.TimeoutExpired):
            pass

    def start(self, *, verify_bgworkers: bool | None = None) -> "EphemeralCluster":
        if self._started:
            return self
        if len(str(self.paths.sock_dir).encode("utf-8")) >= MACOS_SUN_LEN:
            raise RuntimeError(
                f"Socket dir path exceeds macOS SUN_LEN ({MACOS_SUN_LEN}): {self.paths.sock_dir}"
            )

        self.paths.sock_dir.mkdir(parents=True, exist_ok=True)
        os.chmod(self.paths.sock_dir, 0o700)
        self.paths.pgdata.parent.mkdir(parents=True, exist_ok=True)

        init_res = self._run_pg_bin(
            "initdb",
            [
                "-D",
                str(self.paths.pgdata),
                "-U",
                "postgres",
                "--auth-local=trust",
                "--auth-host=reject",
                "--encoding=UTF8",
                "--locale=C",
                "--data-checksums",
            ],
            timeout=90.0,
        )
        if init_res.returncode != 0:
            raise RuntimeError(
                f"initdb failed ({init_res.returncode}): {init_res.stderr or init_res.stdout}"
            )

        conf_lines = [
            "",
            "# --- pg_lamina e2e_milestones ephemeral config ---",
            "listen_addresses = ''",
            f"unix_socket_directories = '{self.paths.sock_dir}'",
            f"port = {self.port}",
            "shared_buffers = '64MB'",
            "max_parallel_workers_per_gather = 4",
            "wal_level = replica",
            "max_worker_processes = 12",
            "logging_collector = off",
        ]
        if self.profile != "oracle_only":
            conf_lines.extend(
                [
                    "shared_preload_libraries = 'pg_lamina'",
                    f"lamina.reconcile_interval_ms = {self.reconcile_interval_ms}",
                    f"lamina.sql_dialect = '{self.sql_dialect}'",
                ]
            )
        conf_lines.extend(self.extra_conf)

        conf_path = self.paths.pgdata / "postgresql.conf"
        with conf_path.open("a", encoding="utf-8") as fh:
            fh.write("\n".join(conf_lines) + "\n")

        start_res = self._run_pg_bin(
            "pg_ctl",
            [
                "-D",
                str(self.paths.pgdata),
                "-l",
                str(self.paths.log_file),
                "-w",
                "-t",
                "30",
                "start",
            ],
            timeout=45.0,
        )
        if start_res.returncode != 0:
            raise RuntimeError(
                f"pg_ctl start failed ({start_res.returncode}): {start_res.stderr or start_res.stdout}\n"
                f"postgresql.log:\n{self.read_log_tail()}"
            )
        self._started = True
        self._apply_macos_taskpolicy()

        admin_cfg = self.base_config("postgres")
        res = run_sql(admin_cfg, "SELECT 1;", timeout=15.0)
        if "1" not in res.stdout:
            raise RuntimeError(f"Unexpected SELECT 1 response: {res.stdout!r}")

        if self.work_db != "postgres":
            createdb(admin_cfg, self.work_db)

        if self.profile != "oracle_only":
            run_sql(self.base_config(self.work_db), "CREATE EXTENSION IF NOT EXISTS pg_lamina;", timeout=30.0)
            should_verify_bgw = verify_bgworkers if verify_bgworkers is not None else True
            if should_verify_bgw:
                self.wait_for_bgworkers(timeout=8.0)

        return self

    def wait_for_bgworkers(self, timeout: float = 8.0) -> dict[str, int]:
        """Verify pg_lamina background workers stay active without SUN_LEN errors."""
        cfg = self.base_config("postgres")
        deadline = time.monotonic() + timeout
        last_types: list[str] = []
        while time.monotonic() < deadline:
            res = run_sql(
                cfg,
                "SELECT backend_type FROM pg_stat_activity WHERE backend_type LIKE 'pg_lamina%';",
                timeout=10.0,
            )
            last_types = [ln.strip() for ln in res.stdout.splitlines() if ln.strip()]
            has_engine = any("native engine" in t for t in last_types)
            has_reconciler = any("reconciler" in t for t in last_types)
            if has_engine and has_reconciler:
                log_text = self.read_log_tail(max_bytes=16384)
                if "SUN_LEN" in log_text or "path must be shorter than SUN_LEN" in log_text:
                    raise AssertionError(f"SUN_LEN error in postgresql.log:\n{log_text}")
                return {
                    "engine": sum(1 for t in last_types if "native engine" in t),
                    "reconciler": sum(1 for t in last_types if "reconciler" in t),
                }
            time.sleep(0.15)
        raise AssertionError(
            f"pg_lamina background workers did not stay active within {timeout}s; "
            f"seen={last_types!r}\npostgresql.log:\n{self.read_log_tail(max_bytes=16384)}"
        )

    def read_log_tail(self, max_bytes: int = 8192) -> str:
        if not self.paths.log_file.exists():
            return ""
        data = self.paths.log_file.read_bytes()
        if len(data) > max_bytes:
            data = data[-max_bytes:]
        return data.decode("utf-8", errors="replace")

    def exec_sql(
        self,
        sql: str,
        *,
        role: str | None = None,
        schema: str | None = None,
        database: str | None = None,
        gucs: Mapping[str, Any] | None = None,
        check: bool = True,
        timeout: float = 120.0,
    ) -> PsqlResult:
        return run_sql(
            self.base_config(database=database),
            sql,
            database=database,
            schema=schema,
            role=role,
            gucs=gucs,
            check=check,
            timeout=timeout,
        )

    def open_session(
        self,
        *,
        role: str | None = None,
        schema: str | None = None,
        database: str | None = None,
        on_error_stop: bool = False,
        application_name: str | None = None,
    ) -> PostgresSession:
        sess = PostgresSession(
            self.base_config(database=database),
            database=database,
            role=role,
            on_error_stop=on_error_stop,
            application_name=application_name,
        )
        if schema:
            sess.execute(f"SET search_path TO {sql_ident(schema)}, public;")
        return sess

    def query_lamina(
        self,
        sql: str,
        *,
        dialect: str = "clickhouse",
        schema: str | None = None,
        role: str | None = None,
        gucs: Mapping[str, Any] | None = None,
        database: str | None = None,
        timeout: float = 120.0,
    ) -> list[dict[str, Any]]:
        return query_lamina(
            self.base_config(database=database),
            sql,
            dialect=dialect,
            schema=schema,
            role=role,
            gucs=gucs,
            database=database,
            timeout=timeout,
        )

    def query_pg(
        self,
        sql: str,
        *,
        schema: str | None = None,
        role: str | None = None,
        gucs: Mapping[str, Any] | None = None,
        database: str | None = None,
        timeout: float = 120.0,
    ) -> list[dict[str, Any]]:
        return query_pg(
            self.base_config(database=database),
            sql,
            schema=schema,
            role=role,
            gucs=gucs,
            database=database,
            timeout=timeout,
        )

    def explain_lamina(
        self,
        sql: str,
        *,
        dialect: str = "clickhouse",
        schema: str | None = None,
        role: str | None = None,
        gucs: Mapping[str, Any] | None = None,
        database: str | None = None,
        timeout: float = 120.0,
    ) -> list[str]:
        return explain_lamina(
            self.base_config(database=database),
            sql,
            dialect=dialect,
            schema=schema,
            role=role,
            gucs=gucs,
            database=database,
            timeout=timeout,
        )

    def explain_sql(
        self,
        sql: str,
        *,
        schema: str | None = None,
        role: str | None = None,
        gucs: Mapping[str, Any] | None = None,
        analyze: bool = False,
        database: str | None = None,
        timeout: float = 120.0,
    ) -> list[str]:
        return explain_sql(
            self.base_config(database=database),
            sql,
            schema=schema,
            role=role,
            gucs=gucs,
            analyze=analyze,
            database=database,
            timeout=timeout,
        )

    def profile_lamina(
        self,
        sql: str,
        *,
        dialect: str = "clickhouse",
        schema: str | None = None,
        role: str | None = None,
        gucs: Mapping[str, Any] | None = None,
        database: str | None = None,
        timeout: float = 120.0,
    ) -> dict[str, Any]:
        return profile_lamina(
            self.base_config(database=database),
            sql,
            dialect=dialect,
            schema=schema,
            role=role,
            gucs=gucs,
            database=database,
            timeout=timeout,
        )

    def create_role(self, name: str, *, superuser: bool = False, database: str | None = None) -> str:
        priv = "SUPERUSER" if superuser else "NOSUPERUSER NOCREATEDB NOCREATEROLE"
        self.exec_sql(
            f"CREATE ROLE {sql_ident(name)} LOGIN {priv};",
            database=database,
        )
        return name

    def drop_role(self, name: str, *, database: str | None = None) -> None:
        self.exec_sql(
            f"DROP ROLE IF EXISTS {sql_ident(name)};",
            database=database,
            check=False,
        )

    def stop(self) -> None:
        if not self._started:
            return
        self._started = False
        pid_file = self.paths.pgdata / "postmaster.pid"
        if not pid_file.exists():
            return
        try:
            self._run_pg_bin(
                "pg_ctl",
                ["-D", str(self.paths.pgdata), "-m", "immediate", "-w", "-t", "15", "stop"],
                timeout=20.0,
            )
        except Exception:
            if pid_file.exists():
                try:
                    pid = int(pid_file.read_text(encoding="utf-8").splitlines()[0].strip())
                    os.kill(pid, signal.SIGKILL)
                except Exception:
                    pass

    def cleanup(self) -> None:
        if self._cleaned:
            return
        self._cleaned = True
        try:
            self.stop()
        finally:
            if not self.keep_tmp and self.paths.root.exists():
                shutil.rmtree(self.paths.root, ignore_errors=True)
            with _ACTIVE_LOCK:
                if self in _ACTIVE_CLUSTERS:
                    _ACTIVE_CLUSTERS.remove(self)

    def __enter__(self) -> "EphemeralCluster":
        return self.start()

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.cleanup()


def db_oid(cfg: PgConfig, database: str | None = None) -> int:
    """Return pg_database.oid for the target database."""
    db = database or cfg.database
    res = run_sql(
        cfg,
        f"SELECT oid FROM pg_database WHERE datname = {sql_literal(db)};",
        database=db,
    )
    return int(res.stdout.strip().splitlines()[-1])


def lamina_db_dir(pgdata: Path, cfg: PgConfig, database: str | None = None) -> Path:
    """Return $PGDATA/pg_lamina/<db_oid>."""
    return pgdata / "pg_lamina" / str(db_oid(cfg, database=database))


# ---------------------------------------------------------------------------
# Query Helpers (lamina.query, PG/FDW Oracle, explain, profile)
# ---------------------------------------------------------------------------

def _exec_conn(
    conn: EphemeralCluster | PgConfig | PostgresSession,
    sql: str,
    *,
    schema: str | None = None,
    role: str | None = None,
    gucs: Mapping[str, Any] | None = None,
    database: str | None = None,
    timeout: float = 120.0,
    check: bool = True,
) -> PsqlResult:
    if isinstance(conn, EphemeralCluster):
        return conn.exec_sql(
            sql,
            role=role,
            schema=schema,
            database=database,
            gucs=gucs,
            check=check,
            timeout=timeout,
        )
    if isinstance(conn, PostgresSession):
        if role is not None:
            raise ValueError("Pass role when opening PostgresSession instead of per-call role=")
        full_sql = _build_sql_prefix(schema=schema, gucs=gucs) + sql
        return conn.execute(full_sql, check=check, timeout=timeout)
    return run_sql(
        conn,
        sql,
        database=database,
        schema=schema,
        role=role,
        gucs=gucs,
        check=check,
        timeout=timeout,
    )


def parse_json_lines(stdout: str) -> list[dict[str, Any]]:
    """Parse newline-delimited JSON objects using Decimal for floats/numerics."""
    rows: list[dict[str, Any]] = []
    for raw in stdout.splitlines():
        line = raw.strip()
        if not line:
            continue
        parsed = json.loads(line, parse_float=Decimal)
        if not isinstance(parsed, dict):
            raise ValueError(f"Expected JSON object row, got {type(parsed).__name__}: {parsed!r}")
        rows.append(parsed)
    return rows


def _strip_trailing_semicolon_and_comments(sql: str) -> str:
    """Strip leading whitespace and trailing whitespace, SQL comments, and semicolons.

    Preserves comments and semicolons inside single-quoted ('...', E'...'),
    double-quoted ("..."), and dollar-quoted ($tag$...$tag$) SQL tokens.
    """
    n = len(sql)
    i = 0
    tokens: list[tuple[str, int, int]] = []

    while i < n:
        ch = sql[i]

        if ch.isspace():
            start = i
            while i < n and sql[i].isspace():
                i += 1
            tokens.append(("WS", start, i))
            continue

        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            start = i
            i += 2
            while i < n and sql[i] != "\n":
                i += 1
            tokens.append(("COMMENT", start, i))
            continue

        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            start = i
            i += 2
            depth = 1
            while i < n and depth > 0:
                if sql[i] == "/" and i + 1 < n and sql[i + 1] == "*":
                    depth += 1
                    i += 2
                elif sql[i] == "*" and i + 1 < n and sql[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    i += 1
            tokens.append(("COMMENT" if depth == 0 else "CODE", start, i))
            continue

        if (
            ch in ("E", "e")
            and i + 1 < n
            and sql[i + 1] == "'"
            and (i == 0 or not (sql[i - 1].isalnum() or sql[i - 1] == "_"))
        ):
            start = i
            i += 2
            while i < n:
                if sql[i] == "\\":
                    i += 2 if i + 1 < n else 1
                elif sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                    else:
                        i += 1
                        break
                else:
                    i += 1
            tokens.append(("CODE", start, i))
            continue

        if ch == "'":
            start = i
            i += 1
            while i < n:
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                    else:
                        i += 1
                        break
                else:
                    i += 1
            tokens.append(("CODE", start, i))
            continue

        if ch == '"':
            start = i
            i += 1
            while i < n:
                if sql[i] == '"':
                    if i + 1 < n and sql[i + 1] == '"':
                        i += 2
                    else:
                        i += 1
                        break
                else:
                    i += 1
            tokens.append(("CODE", start, i))
            continue

        if ch == "$":
            m = _DOLLAR_TAG_RE.match(sql, i)
            if m:
                tag = m.group(0)
                start = i
                end_pos = sql.find(tag, m.end())
                i = n if end_pos == -1 else end_pos + len(tag)
                tokens.append(("CODE", start, i))
                continue

        if ch == ";":
            tokens.append(("SEMI", i, i + 1))
            i += 1
            continue

        tokens.append(("CODE", i, i + 1))
        i += 1

    start_idx = 0
    while start_idx < len(tokens) and tokens[start_idx][0] == "WS":
        start_idx += 1

    end_idx = len(tokens)
    while end_idx > start_idx and tokens[end_idx - 1][0] in ("WS", "COMMENT", "SEMI"):
        end_idx -= 1

    if start_idx >= end_idx:
        return ""
    return sql[tokens[start_idx][1] : tokens[end_idx - 1][2]]


def _merge_dialect_gucs(
    dialect: str | None,
    gucs: Mapping[str, Any] | None,
) -> dict[str, Any] | None:
    if dialect is not None and dialect not in _VALID_DIALECTS:
        raise ValueError(f"Invalid SQL dialect {dialect!r}; expected one of {_VALID_DIALECTS}")
    merged: dict[str, Any] = {}
    if dialect is not None:
        merged["lamina.sql_dialect"] = dialect
    if gucs:
        merged.update(gucs)
    return merged or None


def query_lamina(
    conn: EphemeralCluster | PgConfig | PostgresSession,
    sql: str,
    *,
    dialect: str | None = "clickhouse",
    schema: str | None = None,
    role: str | None = None,
    gucs: Mapping[str, Any] | None = None,
    database: str | None = None,
    timeout: float = 120.0,
) -> list[dict[str, Any]]:
    """Execute lamina.query(sql) with explicit lamina.sql_dialect GUC and parse JSONB rows."""
    merged_gucs = _merge_dialect_gucs(dialect, gucs)
    wrapped = f"SELECT q::text FROM lamina.query({sql_literal(sql)}) AS q;"
    res = _exec_conn(
        conn,
        wrapped,
        schema=schema,
        role=role,
        gucs=merged_gucs,
        database=database,
        timeout=timeout,
        check=True,
    )
    return parse_json_lines(res.stdout)


def query_pg(
    conn: EphemeralCluster | PgConfig | PostgresSession,
    sql: str,
    *,
    schema: str | None = None,
    role: str | None = None,
    gucs: Mapping[str, Any] | None = None,
    database: str | None = None,
    timeout: float = 120.0,
) -> list[dict[str, Any]]:
    """Execute SQL directly on PostgreSQL (heap or FDW) and preserve explicit JSON null keys."""
    clean_sql = _strip_trailing_semicolon_and_comments(sql)
    if not clean_sql:
        raise ValueError("Empty SQL query passed to query_pg")
    wrapped = (
        "SELECT to_jsonb(_oracle_row)::text "
        f"FROM ({clean_sql}\n) AS _oracle_row;"
    )
    res = _exec_conn(
        conn,
        wrapped,
        schema=schema,
        role=role,
        gucs=gucs,
        database=database,
        timeout=timeout,
        check=True,
    )
    return parse_json_lines(res.stdout)


def explain_lamina(
    conn: EphemeralCluster | PgConfig | PostgresSession,
    sql: str,
    *,
    dialect: str | None = "clickhouse",
    schema: str | None = None,
    role: str | None = None,
    gucs: Mapping[str, Any] | None = None,
    database: str | None = None,
    timeout: float = 120.0,
) -> list[str]:
    """Execute lamina.explain(sql) and return plan lines."""
    merged_gucs = _merge_dialect_gucs(dialect, gucs)
    wrapped = f"SELECT line FROM lamina.explain({sql_literal(sql)}) AS line;"
    res = _exec_conn(
        conn,
        wrapped,
        schema=schema,
        role=role,
        gucs=merged_gucs,
        database=database,
        timeout=timeout,
        check=True,
    )
    return res.stdout.splitlines()


def explain_sql(
    conn: EphemeralCluster | PgConfig | PostgresSession,
    sql: str,
    *,
    schema: str | None = None,
    role: str | None = None,
    gucs: Mapping[str, Any] | None = None,
    analyze: bool = False,
    database: str | None = None,
    timeout: float = 120.0,
) -> list[str]:
    """Execute PostgreSQL EXPLAIN [(ANALYZE)] on a direct SQL query (e.g. FDW)."""
    clean_sql = _strip_trailing_semicolon_and_comments(sql)
    if not clean_sql:
        raise ValueError("explain_sql requires a non-empty SQL query")
    prefix = "EXPLAIN (ANALYZE, COSTS OFF)" if analyze else "EXPLAIN (COSTS OFF)"
    res = _exec_conn(
        conn,
        f"{prefix} {clean_sql};",
        schema=schema,
        role=role,
        gucs=gucs,
        database=database,
        timeout=timeout,
        check=True,
    )
    return res.stdout.splitlines()


def profile_lamina(
    conn: EphemeralCluster | PgConfig | PostgresSession,
    sql: str,
    *,
    dialect: str | None = "clickhouse",
    schema: str | None = None,
    role: str | None = None,
    gucs: Mapping[str, Any] | None = None,
    database: str | None = None,
    timeout: float = 120.0,
) -> dict[str, Any]:
    """Execute lamina.profile_query(sql) and parse the returned JSONB object."""
    merged_gucs = _merge_dialect_gucs(dialect, gucs)
    wrapped = f"SELECT lamina.profile_query({sql_literal(sql)})::text;"
    res = _exec_conn(
        conn,
        wrapped,
        schema=schema,
        role=role,
        gucs=merged_gucs,
        database=database,
        timeout=timeout,
        check=True,
    )
    text = res.stdout.strip()
    if not text:
        raise ValueError(f"lamina.profile_query returned empty output for SQL: {sql}")
    parsed = json.loads(text, parse_float=Decimal)
    if not isinstance(parsed, dict):
        raise ValueError(f"Expected jsonb object from profile_query, got {type(parsed).__name__}")
    return parsed


# ---------------------------------------------------------------------------
# Per-Test Isolated TestContext
# ---------------------------------------------------------------------------

class TestContext:
    """Per-test isolated namespace managing schemas, lamina tables, FDW tables, roles, and cleanup."""

    def __init__(
        self,
        *,
        cluster: EphemeralCluster,
        test_id: str = "test",
        default_db: str | None = None,
        run_uid: str | None = None,
        keep_tmp: bool = False,
        create_schema: bool = True,
    ) -> None:
        self.cluster = cluster
        self.test_id = test_id
        self.run_uid = run_uid or uuid.uuid4().hex[:8]
        self.keep_tmp = keep_tmp
        self.default_db = default_db or cluster.work_db
        self.cfg: PgConfig = cluster.base_config(self.default_db)

        self._created_schemas: list[tuple[str, str]] = []
        self._tracked_lamina_tables: list[tuple[str, str]] = []
        self._tracked_foreign_tables: list[tuple[str, str, str]] = []
        self._created_roles: list[str] = []
        self._created_dbs: list[str] = []
        self._temp_dirs: list[Path] = []
        self._temp_clusters: list[EphemeralCluster] = []
        if create_schema:
            self.schema_name = self.new_schema(prefix="s")
        else:
            self.schema_name = make_pg_identifier(f"s_{self.run_uid}_", uuid.uuid4().hex[:8])

    def skip(self, reason: str) -> None:
        from .registry import TestSkip

        raise TestSkip(reason)

    def exec_sql(
        self,
        sql: str,
        *,
        role: str | None = None,
        schema: str | None = None,
        database: str | None = None,
        gucs: Mapping[str, Any] | None = None,
        check: bool = True,
        timeout: float = 120.0,
    ) -> PsqlResult:
        target_schema = self.schema_name if schema is None else schema
        return run_sql(
            self.cfg,
            sql,
            database=database,
            schema=target_schema or None,
            role=role,
            gucs=gucs,
            check=check,
            timeout=timeout,
        )

    def open_session(
        self,
        *,
        role: str | None = None,
        schema: str | None = None,
        database: str | None = None,
        on_error_stop: bool = False,
        application_name: str | None = None,
    ) -> PostgresSession:
        target_schema = self.schema_name if schema is None else schema
        sess = PostgresSession(
            self.cfg,
            database=database,
            role=role,
            on_error_stop=on_error_stop,
            application_name=application_name,
        )
        if target_schema:
            sess.execute(f"SET search_path TO {sql_ident(target_schema)}, public;")
        return sess

    def query_lamina(
        self,
        sql: str,
        *,
        dialect: str | None = "clickhouse",
        schema: str | None = None,
        role: str | None = None,
        gucs: Mapping[str, Any] | None = None,
        database: str | None = None,
        timeout: float = 120.0,
    ) -> list[dict[str, Any]]:
        target_schema = self.schema_name if schema is None else schema
        return query_lamina(
            self.cfg,
            sql,
            dialect=dialect,
            schema=target_schema or None,
            role=role,
            gucs=gucs,
            database=database,
            timeout=timeout,
        )

    def query_pg(
        self,
        sql: str,
        *,
        schema: str | None = None,
        role: str | None = None,
        gucs: Mapping[str, Any] | None = None,
        database: str | None = None,
        timeout: float = 120.0,
    ) -> list[dict[str, Any]]:
        target_schema = self.schema_name if schema is None else schema
        return query_pg(
            self.cfg,
            sql,
            schema=target_schema or None,
            role=role,
            gucs=gucs,
            database=database,
            timeout=timeout,
        )

    def explain_lamina(
        self,
        sql: str,
        *,
        dialect: str | None = "clickhouse",
        schema: str | None = None,
        role: str | None = None,
        gucs: Mapping[str, Any] | None = None,
        database: str | None = None,
        timeout: float = 120.0,
    ) -> list[str]:
        target_schema = self.schema_name if schema is None else schema
        return explain_lamina(
            self.cfg,
            sql,
            dialect=dialect,
            schema=target_schema or None,
            role=role,
            gucs=gucs,
            database=database,
            timeout=timeout,
        )

    def explain_sql(
        self,
        sql: str,
        *,
        schema: str | None = None,
        role: str | None = None,
        gucs: Mapping[str, Any] | None = None,
        analyze: bool = False,
        database: str | None = None,
        timeout: float = 120.0,
    ) -> list[str]:
        target_schema = self.schema_name if schema is None else schema
        return explain_sql(
            self.cfg,
            sql,
            schema=target_schema or None,
            role=role,
            gucs=gucs,
            analyze=analyze,
            database=database,
            timeout=timeout,
        )

    def profile_lamina(
        self,
        sql: str,
        *,
        dialect: str | None = "clickhouse",
        schema: str | None = None,
        role: str | None = None,
        gucs: Mapping[str, Any] | None = None,
        database: str | None = None,
        timeout: float = 120.0,
    ) -> dict[str, Any]:
        target_schema = self.schema_name if schema is None else schema
        return profile_lamina(
            self.cfg,
            sql,
            dialect=dialect,
            schema=target_schema or None,
            role=role,
            gucs=gucs,
            database=database,
            timeout=timeout,
        )

    def new_schema(self, prefix: str = "s", cfg: PgConfig | None = None) -> str:
        target = cfg or self.cfg
        schema_name = make_pg_identifier(f"{prefix}_{self.run_uid}_", uuid.uuid4().hex[:8])
        run_sql(target, f"CREATE SCHEMA {sql_ident(schema_name)};")
        self._created_schemas.append((target.database, schema_name))
        return schema_name

    def new_lamina_name(self, short: str = "tbl", cfg: PgConfig | None = None) -> str:
        name = make_pg_identifier(f"l_{self.run_uid}_{uuid.uuid4().hex[:6]}_", short)
        return self.track_lamina_table(name, cfg=cfg)

    def track_lamina_table(self, lamina_name: str, cfg: PgConfig | None = None) -> str:
        target = cfg or self.cfg
        entry = (target.database, lamina_name)
        if entry not in self._tracked_lamina_tables:
            self._tracked_lamina_tables.append(entry)
        return lamina_name

    def track_foreign_table(
        self,
        table_name: str,
        *,
        schema_name: str | None = None,
        cfg: PgConfig | None = None,
    ) -> str:
        target = cfg or self.cfg
        sch = schema_name or self.schema_name
        entry = (target.database, sch, table_name)
        if entry not in self._tracked_foreign_tables:
            self._tracked_foreign_tables.append(entry)
        return table_name

    def create_role(
        self,
        short: str = "user",
        *,
        superuser: bool = False,
        exact_name: str | None = None,
    ) -> str:
        role_name = exact_name or make_pg_identifier(f"r_{self.run_uid}_{uuid.uuid4().hex[:6]}_", short)
        priv = "SUPERUSER" if superuser else "NOSUPERUSER NOCREATEDB NOCREATEROLE"
        run_sql(self.cfg, f"CREATE ROLE {sql_ident(role_name)} LOGIN {priv};")
        if role_name not in self._created_roles:
            self._created_roles.append(role_name)
        return role_name

    def drop_role(self, role_name: str) -> None:
        run_sql(self.cfg, f"DROP OWNED BY {sql_ident(role_name)} CASCADE;", check=False)
        run_sql(self.cfg, f"DROP ROLE IF EXISTS {sql_ident(role_name)};", check=False)

    def new_db(self, prefix: str = "db", *, install_extension: bool = True) -> PgConfig:
        db_name = make_pg_identifier(f"db_{self.run_uid}_", f"{prefix}_{uuid.uuid4().hex[:6]}")
        createdb(self.cluster.base_config("postgres"), db_name)
        db_cfg = self.cluster.base_config(db_name)
        if install_extension and self.cluster.profile != "oracle_only":
            run_sql(db_cfg, "CREATE EXTENSION IF NOT EXISTS pg_lamina;")
        self._created_dbs.append(db_name)
        return db_cfg

    def make_tmp_dir(self, label: str = "work") -> Path:
        safe_label = re.sub(r"[^a-zA-Z0-9_-]+", "_", label)[:24] or "work"
        base = self.cluster.paths.root / "tmp"
        base.mkdir(parents=True, exist_ok=True)
        path = Path(tempfile.mkdtemp(prefix=f"{safe_label}_", dir=str(base)))
        self._temp_dirs.append(path)
        return path

    def new_ephemeral_cluster(self, **kwargs: Any) -> EphemeralCluster:
        kwargs.setdefault("pg_major", self.cluster.pg_major)
        kwargs.setdefault("pg_bin", self.cluster.pg_bin)
        kwargs.setdefault("keep_tmp", self.keep_tmp or self.cluster.keep_tmp)
        cl = EphemeralCluster(**kwargs).start()
        self._temp_clusters.append(cl)
        return cl

    def db_storage_dir(self, cfg: PgConfig | None = None) -> Path:
        target = cfg or self.cfg
        return lamina_db_dir(self.cluster.pgdata, target, database=target.database)

    def cleanup(self) -> None:
        """Clean tracked lamina tables BEFORE schemas, then foreign tables, schemas, roles, DBs."""
        if self.cluster.profile != "oracle_only":
            for db_name, l_name in reversed(self._tracked_lamina_tables):
                try:
                    lit = sql_literal(l_name)
                    cleanup_sql = (
                        "DO $$\n"
                        "DECLARE dt text;\n"
                        "BEGIN\n"
                        "  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='lamina' AND table_name='projections')\n"
                        "     AND EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='lamina' AND table_name='projections' AND column_name='table_name') THEN\n"
                        f"    DELETE FROM lamina.projections WHERE table_name = {lit};\n"
                        "  ELSIF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='lamina' AND table_name='projections')\n"
                        "     AND EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='lamina' AND table_name='tables')\n"
                        "     AND EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='lamina' AND table_name='projections' AND column_name='table_id') THEN\n"
                        f"    DELETE FROM lamina.projections WHERE table_id IN (SELECT id FROM lamina.tables WHERE name = {lit});\n"
                        "  END IF;\n"
                        "  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='lamina' AND table_name='tables') THEN\n"
                        "    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='lamina' AND table_name='tables' AND column_name='delta_table') THEN\n"
                        f"      SELECT delta_table INTO dt FROM lamina.tables WHERE name = {lit};\n"
                        "    END IF;\n"
                        f"    DELETE FROM lamina.tables WHERE name = {lit};\n"
                        "    IF dt IS NOT NULL THEN\n"
                        "      EXECUTE 'DROP TABLE IF EXISTS lamina.' || quote_ident(dt) || ' CASCADE';\n"
                        "    END IF;\n"
                        "  END IF;\n"
                        "END $$;"
                    )
                    run_sql(self.cfg.with_database(db_name), cleanup_sql, check=False, timeout=30.0)
                except Exception:
                    pass

        for db_name, sch_name, ft_name in reversed(self._tracked_foreign_tables):
            try:
                run_sql(
                    self.cfg.with_database(db_name),
                    f"DROP FOREIGN TABLE IF EXISTS {sql_ident(sch_name)}.{sql_ident(ft_name)} CASCADE;",
                    check=False,
                    timeout=15.0,
                )
            except Exception:
                pass

        for db_name, schema_name in reversed(self._created_schemas):
            try:
                run_sql(
                    self.cfg.with_database(db_name),
                    f"DROP SCHEMA IF EXISTS {sql_ident(schema_name)} CASCADE;",
                    check=False,
                    timeout=30.0,
                )
            except Exception:
                pass

        for role_name in reversed(self._created_roles):
            try:
                self.drop_role(role_name)
            except Exception:
                pass

        for db_name in reversed(self._created_dbs):
            try:
                dropdb(self.cluster.base_config("postgres"), db_name, if_exists=True, force=True)
            except Exception:
                pass

        for cl in reversed(self._temp_clusters):
            try:
                cl.cleanup()
            except Exception:
                pass

        if not self.keep_tmp:
            for d in reversed(self._temp_dirs):
                try:
                    shutil.rmtree(d, ignore_errors=True)
                except Exception:
                    pass


# ---------------------------------------------------------------------------
# PgOracle Normalization & Comparison Engine
# ---------------------------------------------------------------------------

def canonicalize_timestamp(value: Any) -> Any:
    """Normalize ISO-8601 timestamp strings ('T' separator, strip trailing fractional zeros)."""
    if not isinstance(value, str):
        return value
    m = _TS_RE.match(value)
    if not m:
        return value
    date_part, time_part, frac, tz = m.groups()
    frac_clean = ""
    if frac:
        stripped = frac.rstrip("0")
        if stripped:
            frac_clean = "." + stripped
    tz_part = tz or ""
    return f"{date_part}T{time_part}{frac_clean}{tz_part}"


def _special_float_tag(v: Any) -> tuple[str, str] | None:
    if (
        isinstance(v, tuple)
        and len(v) == 2
        and v[0] == "special_float"
        and v[1] in _SPECIAL_FLOATS
    ):
        return v
    if isinstance(v, str) and v in _SPECIAL_FLOATS:
        return ("special_float", v)
    if isinstance(v, float):
        if math.isnan(v):
            return ("special_float", "NaN")
        if math.isinf(v):
            return ("special_float", "Infinity" if v > 0 else "-Infinity")
    if isinstance(v, Decimal):
        if v.is_nan():
            return ("special_float", "NaN")
        if v.is_infinite():
            return ("special_float", "Infinity" if v > 0 else "-Infinity")
    return None


def _is_number_not_bool(v: Any) -> bool:
    return isinstance(v, (int, float, Decimal)) and not isinstance(v, bool)


def _is_finite_number(v: Any) -> bool:
    if not _is_number_not_bool(v):
        return False
    if isinstance(v, float):
        return math.isfinite(v)
    if isinstance(v, Decimal):
        return v.is_finite()
    return True


def _is_numeric_zero(v: Any) -> bool:
    return _is_finite_number(v) and v == 0


def _to_decimal_exact(v: Any, *, allow_float: bool = False) -> Decimal | None:
    if isinstance(v, bool):
        return None
    if type(v) is int:
        return Decimal(v)
    if isinstance(v, Decimal) and v.is_finite():
        return v
    if allow_float and isinstance(v, float) and math.isfinite(v):
        return Decimal.from_float(v)
    return None


def normalize_value(
    value: Any,
    *,
    is_bpchar: bool = False,
    is_timestamp: bool = False,
) -> Any:
    """Normalize a JSONB cell value while keeping NULL strictly distinct from NaN/Inf."""
    if value is None:
        return None
    tag = _special_float_tag(value)
    if tag is not None:
        return tag
    if is_bpchar and isinstance(value, str):
        return value.rstrip(" ")
    if is_timestamp:
        return canonicalize_timestamp(value)
    if _is_numeric_zero(value):
        return 0 if type(value) is int else Decimal("0")
    return value


def normalize_row(
    row: Mapping[str, Any],
    *,
    bpchar_cols: Iterable[str] = (),
    timestamp_cols: Iterable[str] = (),
) -> dict[str, Any]:
    """Normalize all values in a JSONB row preserving explicit None values."""
    bpchar_set = set(bpchar_cols)
    ts_set = set(timestamp_cols)
    return {
        k: normalize_value(
            v,
            is_bpchar=(k in bpchar_set),
            is_timestamp=(k in ts_set),
        )
        for k, v in row.items()
    }


def _values_equal(
    a: Any,
    b: Any,
    col: str,
    *,
    int_cols: set[str],
    numeric_cols: set[str],
    float_cols: set[str],
    rel_tol: float,
    abs_tol: float,
) -> bool:
    if a is None or b is None:
        return a is None and b is None

    if isinstance(a, bool) or isinstance(b, bool):
        return isinstance(a, bool) and isinstance(b, bool) and a is b

    tag_a = _special_float_tag(a)
    tag_b = _special_float_tag(b)
    if tag_a is not None or tag_b is not None:
        return tag_a == tag_b

    if isinstance(a, dict) or isinstance(b, dict):
        if not (isinstance(a, dict) and isinstance(b, dict)) or a.keys() != b.keys():
            return False
        return all(
            _values_equal(
                a[k],
                b[k],
                col="",
                int_cols=int_cols,
                numeric_cols=numeric_cols,
                float_cols=float_cols,
                rel_tol=rel_tol,
                abs_tol=abs_tol,
            )
            for k in a
        )

    if isinstance(a, list) or isinstance(b, list):
        if not (isinstance(a, list) and isinstance(b, list)) or len(a) != len(b):
            return False
        return all(
            _values_equal(
                xa,
                xb,
                col="",
                int_cols=int_cols,
                numeric_cols=numeric_cols,
                float_cols=float_cols,
                rel_tol=rel_tol,
                abs_tol=abs_tol,
            )
            for xa, xb in zip(a, b)
        )

    if col in int_cols:
        return type(a) is int and type(b) is int and a == b

    if col in numeric_cols:
        da = _to_decimal_exact(a)
        db = _to_decimal_exact(b)
        return da is not None and db is not None and da == db

    if col in float_cols:
        if not (_is_finite_number(a) and _is_finite_number(b)):
            return False
        if _is_numeric_zero(a) and _is_numeric_zero(b):
            return True
        fa, fb = float(a), float(b)
        return math.isfinite(fa) and math.isfinite(fb) and math.isclose(fa, fb, rel_tol=rel_tol, abs_tol=abs_tol)

    if type(a) is int and type(b) is int:
        return a == b

    if _is_number_not_bool(a) and _is_number_not_bool(b):
        if _is_numeric_zero(a) and _is_numeric_zero(b):
            return True
        if not (isinstance(a, float) and isinstance(b, float)):
            da = _to_decimal_exact(a, allow_float=True)
            db = _to_decimal_exact(b, allow_float=True)
            if da is not None and db is not None:
                if (
                    da == da.to_integral_value()
                    and db == db.to_integral_value()
                    and max(abs(da), abs(db)) > (1 << 53)
                ):
                    return da == db
        if _is_finite_number(a) and _is_finite_number(b):
            fa, fb = float(a), float(b)
            return math.isfinite(fa) and math.isfinite(fb) and math.isclose(fa, fb, rel_tol=rel_tol, abs_tol=abs_tol)
        return False

    return type(a) is type(b) and a == b


def _rows_match(
    a: Mapping[str, Any],
    b: Mapping[str, Any],
    *,
    int_cols: set[str],
    numeric_cols: set[str],
    float_cols: set[str],
    rel_tol: float,
    abs_tol: float,
) -> tuple[bool, str]:
    if a.keys() != b.keys():
        missing_in_a = sorted(set(b.keys()) - set(a.keys()))
        extra_in_a = sorted(set(a.keys()) - set(b.keys()))
        return False, f"key mismatch: missing={missing_in_a}, extra={extra_in_a}"
    for col in sorted(a.keys()):
        va, vb = a[col], b[col]
        if not _values_equal(
            va,
            vb,
            col,
            int_cols=int_cols,
            numeric_cols=numeric_cols,
            float_cols=float_cols,
            rel_tol=rel_tol,
            abs_tol=abs_tol,
        ):
            return (
                False,
                f"column {col!r} mismatch: actual={va!r} ({type(va).__name__}) != expected={vb!r} ({type(vb).__name__})",
            )
    return True, ""


def _signature_value(v: Any) -> Any:
    if v is None:
        return ("none", None)
    if isinstance(v, bool):
        return ("bool", v)
    tag = _special_float_tag(v)
    if tag is not None:
        return tag
    if type(v) is int:
        return ("int", v)
    if isinstance(v, (float, Decimal)):
        return ("float_any", None)
    if isinstance(v, tuple):
        return ("tuple", tuple(_signature_value(x) for x in v))
    if isinstance(v, dict):
        return ("dict", tuple((k, _signature_value(v[k])) for k in sorted(v.keys())))
    if isinstance(v, list):
        return ("list", tuple(_signature_value(item) for item in v))
    return (type(v).__name__, v)


def _exact_signature(
    row: Mapping[str, Any],
    float_cols: set[str],
    int_cols: set[str],
    numeric_cols: set[str],
) -> tuple[tuple[str, Any], ...]:
    items: list[tuple[str, Any]] = []
    for k in sorted(row.keys()):
        if k in float_cols:
            continue
        v = row[k]
        if k in int_cols:
            items.append((k, ("int", v) if type(v) is int else _signature_value(v)))
        elif k in numeric_cols:
            dv = _to_decimal_exact(v)
            items.append((k, ("num", dv.normalize()) if dv is not None else _signature_value(v)))
        else:
            items.append((k, _signature_value(v)))
    return tuple(items)


def _match_bucket(
    act_rows: list[dict[str, Any]],
    exp_rows: list[dict[str, Any]],
    *,
    int_cols: set[str],
    numeric_cols: set[str],
    float_cols: set[str],
    rel_tol: float,
    abs_tol: float,
    prefix: str,
) -> None:
    n = len(act_rows)
    if n == 1:
        ok, reason = _rows_match(
            act_rows[0],
            exp_rows[0],
            int_cols=int_cols,
            numeric_cols=numeric_cols,
            float_cols=float_cols,
            rel_tol=rel_tol,
            abs_tol=abs_tol,
        )
        if not ok:
            raise OracleMismatch(
                f"{prefix}Unordered mismatch: {reason}\n"
                f"  actual={act_rows[0]!r}\n"
                f"  expected={exp_rows[0]!r}"
            )
        return

    match_exp = [-1] * n
    for i in range(n):
        matched_fast = False
        last_reason = ""
        for j in range(n):
            if match_exp[j] == -1:
                ok, reason = _rows_match(
                    act_rows[i],
                    exp_rows[j],
                    int_cols=int_cols,
                    numeric_cols=numeric_cols,
                    float_cols=float_cols,
                    rel_tol=rel_tol,
                    abs_tol=abs_tol,
                )
                if ok:
                    match_exp[j] = i
                    matched_fast = True
                    break
                last_reason = reason
        if matched_fast:
            continue

        parent_exp = [-1] * n
        visited_exp = [False] * n
        prev_exp_for_act: dict[int, int] = {}
        queue_act = deque([i])
        found_j = -1

        while queue_act and found_j == -1:
            u = queue_act.popleft()
            for j in range(n):
                if visited_exp[j]:
                    continue
                ok, reason = _rows_match(
                    act_rows[u],
                    exp_rows[j],
                    int_cols=int_cols,
                    numeric_cols=numeric_cols,
                    float_cols=float_cols,
                    rel_tol=rel_tol,
                    abs_tol=abs_tol,
                )
                if not ok:
                    if u == i and not last_reason:
                        last_reason = reason
                    continue
                visited_exp[j] = True
                parent_exp[j] = u
                if match_exp[j] == -1:
                    found_j = j
                    break
                next_u = match_exp[j]
                prev_exp_for_act[next_u] = j
                queue_act.append(next_u)

        if found_j == -1:
            raise OracleMismatch(
                f"{prefix}Unordered mismatch at bucket row {i}: {last_reason or 'no valid bipartite match'}\n"
                f"  actual={act_rows[i]!r}\n"
                f"  candidates[:3]={exp_rows[:3]!r}"
            )

        cur_j = found_j
        while cur_j != -1:
            u = parent_exp[cur_j]
            prev_j = prev_exp_for_act.get(u, -1)
            match_exp[cur_j] = u
            cur_j = prev_j


def assert_rows_equal(
    actual: Sequence[Mapping[str, Any]],
    expected: Sequence[Mapping[str, Any]],
    *,
    ordered: bool = False,
    float_tol: float = 1e-9,
    abs_tol: float = 1e-9,
    int_cols: Iterable[str] = (),
    numeric_cols: Iterable[str] = (),
    float_cols: Iterable[str] = (),
    bpchar_cols: Iterable[str] = (),
    timestamp_cols: Iterable[str] = (),
    context: str = "",
) -> None:
    """Compare actual rows against expected PostgreSQL oracle rows."""
    prefix = f"[{context}] " if context else ""
    norm_actual = [
        normalize_row(r, bpchar_cols=bpchar_cols, timestamp_cols=timestamp_cols)
        for r in actual
    ]
    norm_expected = [
        normalize_row(r, bpchar_cols=bpchar_cols, timestamp_cols=timestamp_cols)
        for r in expected
    ]

    if len(norm_actual) != len(norm_expected):
        raise OracleMismatch(
            f"{prefix}Row count mismatch: actual={len(norm_actual)} != expected={len(norm_expected)}\n"
            f"  actual[:3]={norm_actual[:3]!r}\n"
            f"  expected[:3]={norm_expected[:3]!r}"
        )

    int_set = set(int_cols)
    num_set = set(numeric_cols)
    float_set = set(float_cols)

    if ordered:
        for idx, (ra, rb) in enumerate(zip(norm_actual, norm_expected)):
            ok, reason = _rows_match(
                ra,
                rb,
                int_cols=int_set,
                numeric_cols=num_set,
                float_cols=float_set,
                rel_tol=float_tol,
                abs_tol=abs_tol,
            )
            if not ok:
                raise OracleMismatch(
                    f"{prefix}Ordered mismatch at row {idx}: {reason}\n"
                    f"  actual={ra!r}\n"
                    f"  expected={rb!r}"
                )
        return

    effective_float_set = set(float_set)
    for row in (*norm_actual, *norm_expected):
        for k, v in row.items():
            if k not in int_set and k not in num_set:
                if isinstance(v, (float, Decimal)) or _special_float_tag(v) is not None:
                    effective_float_set.add(k)

    actual_buckets: dict[tuple[tuple[str, Any], ...], list[dict[str, Any]]] = {}
    for ra in norm_actual:
        sig = _exact_signature(ra, effective_float_set, int_set, num_set)
        actual_buckets.setdefault(sig, []).append(ra)

    expected_buckets: dict[tuple[tuple[str, Any], ...], list[dict[str, Any]]] = {}
    for rb in norm_expected:
        sig = _exact_signature(rb, effective_float_set, int_set, num_set)
        expected_buckets.setdefault(sig, []).append(rb)

    for sig, act_rows in actual_buckets.items():
        exp_rows = expected_buckets.get(sig)
        if not exp_rows:
            raise OracleMismatch(
                f"{prefix}Unordered mismatch: no expected row matching exact keys\n"
                f"  actual={act_rows[0]!r}\n"
                f"  sample_expected={norm_expected[:3]!r}"
            )
        if len(act_rows) != len(exp_rows):
            raise OracleMismatch(
                f"{prefix}Unordered bucket size mismatch: actual={len(act_rows)} != expected={len(exp_rows)}\n"
                f"  actual[:3]={act_rows[:3]!r}\n"
                f"  expected[:3]={exp_rows[:3]!r}"
            )
        _match_bucket(
            act_rows,
            exp_rows,
            int_cols=int_set,
            numeric_cols=num_set,
            float_cols=float_set,
            rel_tol=float_tol,
            abs_tol=abs_tol,
            prefix=prefix,
        )


compare_results = assert_rows_equal
assert_rel_eq = assert_rows_equal


def _csv_cell(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float):
        if math.isnan(value):
            return "NaN"
        if math.isinf(value):
            return "Infinity" if value > 0 else "-Infinity"
        return repr(value)
    if isinstance(value, (dt.date, dt.datetime)):
        return value.isoformat()
    return str(value)


def _format_rows_for_copy(
    columns: Sequence[str],
    rows: Iterable[Mapping[str, Any] | Sequence[Any]],
) -> list[str]:
    out: list[str] = []
    for row in rows:
        if isinstance(row, Mapping):
            vals = [row[c] for c in columns]
        else:
            vals = list(row)
        encoded: list[str] = []
        for v in vals:
            if v is None:
                encoded.append("")
            else:
                s = _csv_cell(v)
                if s == "" or any(ch in s for ch in (',', '"', '\n', '\r')):
                    encoded.append('"' + s.replace('"', '""') + '"')
                else:
                    encoded.append(s)
        out.append(",".join(encoded))
    return out


class PgOracle:
    """Dataset loading & PostgreSQL oracle parity assertion helpers."""

    assert_rows_equal = staticmethod(assert_rows_equal)
    assert_rel_eq = staticmethod(assert_rows_equal)
    compare_results = staticmethod(assert_rows_equal)

    def __init__(self, conn: TestContext | EphemeralCluster | PgConfig) -> None:
        self.conn = conn

    def _cfg(self) -> PgConfig:
        if isinstance(self.conn, TestContext):
            return self.conn.cfg
        if isinstance(self.conn, EphemeralCluster):
            return self.conn.base_config()
        return self.conn

    def _schema(self) -> str | None:
        if isinstance(self.conn, TestContext):
            return self.conn.schema_name
        return None

    def _track_lamina(self, lamina_name: str) -> None:
        if isinstance(self.conn, TestContext):
            self.conn.track_lamina_table(lamina_name)

    def _track_fdw(self, fdw_name: str, schema_name: str | None = None) -> None:
        if isinstance(self.conn, TestContext):
            self.conn.track_foreign_table(fdw_name, schema_name=schema_name)

    def load_heap_table(
        self,
        table_name: str,
        columns_sql: str,
        *,
        columns: Sequence[str] | None = None,
        rows: Iterable[Mapping[str, Any] | Sequence[Any]] | None = None,
        rows_sql: str | None = None,
        schema: str | None = None,
    ) -> str:
        """Create a PostgreSQL heap table and populate it via COPY or SQL."""
        sch = schema or self._schema() or "public"
        qual = f"{sql_ident(sch)}.{sql_ident(table_name)}"
        run_sql(self._cfg(), f"CREATE TABLE {qual} ({columns_sql});", schema=sch)
        if rows is not None:
            row_list = list(rows)
            if row_list:
                if columns is None:
                    first = row_list[0]
                    if not isinstance(first, Mapping):
                        raise ValueError("columns= is required when rows are sequences")
                    col_names = list(first.keys())
                else:
                    col_names = list(columns)
                csv_lines = _format_rows_for_copy(col_names, row_list)
                copy_csv_stdin(
                    self._cfg(),
                    qual,
                    csv_lines,
                    columns=col_names,
                    schema=sch,
                )
        if rows_sql:
            run_sql(self._cfg(), rows_sql.format(heap=qual, table=qual), schema=sch)
        return qual

    def convert_table(
        self,
        source_table: str,
        lamina_name: str,
        *,
        sort_keys: Sequence[str] | None = None,
        schema: str | None = None,
    ) -> str:
        """Convert an existing PG heap table to a Format v2 lamina table."""
        sch = schema or self._schema() or "public"
        src_ref = f"{sch}.{source_table}" if "." not in source_table else source_table
        if sort_keys:
            keys_sql = ", ".join(sql_literal(k) for k in sort_keys)
            sql = (
                f"SELECT lamina.convert_table_sorted("
                f"{sql_literal(src_ref)}::regclass, {sql_literal(lamina_name)}, ARRAY[{keys_sql}]);"
            )
        else:
            sql = f"SELECT lamina.convert_table({sql_literal(src_ref)}::regclass, {sql_literal(lamina_name)});"
        run_sql(self._cfg(), sql, schema=sch)
        self._track_lamina(lamina_name)
        return lamina_name

    def append_table(
        self,
        source_table: str,
        lamina_name: str,
        *,
        cleanup: str = "drop",
        schema: str | None = None,
    ) -> int:
        sch = schema or self._schema() or "public"
        src_ref = f"{sch}.{source_table}" if "." not in source_table else source_table
        res = run_sql(
            self._cfg(),
            f"SELECT lamina.append_table({sql_literal(src_ref)}::regclass, {sql_literal(lamina_name)}, {sql_literal(cleanup)});",
            schema=sch,
        )
        return int(res.stdout.strip().splitlines()[-1])

    def ingest_parquet(
        self,
        path: str | Path,
        lamina_name: str,
        *,
        sort_keys: Sequence[str] | None = None,
        schema_table: str | None = None,
        schema: str | None = None,
    ) -> int:
        sch = schema or self._schema() or "public"
        sort_sql = (
            f"ARRAY[{', '.join(sql_literal(k) for k in sort_keys)}]"
            if sort_keys
            else "NULL::text[]"
        )
        schema_tbl_sql = (
            f"{sql_literal(schema_table)}::regclass" if schema_table else "NULL::regclass"
        )
        res = run_sql(
            self._cfg(),
            f"SELECT lamina.ingest_parquet({sql_literal(str(path))}, {sql_literal(lamina_name)}, {sort_sql}, {schema_tbl_sql});",
            schema=sch,
        )
        self._track_lamina(lamina_name)
        return int(res.stdout.strip().splitlines()[-1])

    def create_foreign_table(
        self,
        lamina_name: str,
        foreign_table: str | None = None,
        *,
        schema: str | None = None,
    ) -> str:
        sch = schema or self._schema() or "public"
        ft = foreign_table or lamina_name
        ft_sql = sql_literal(ft)
        run_sql(
            self._cfg(),
            f"SELECT lamina.create_foreign_table({sql_literal(lamina_name)}, {ft_sql}, {sql_literal(sch)});",
            schema=sch,
        )
        self._track_fdw(ft, schema_name=sch)
        return ft

    def load_heap_and_lamina(
        self,
        *,
        table_name: str,
        columns_sql: str,
        columns: Sequence[str] | None = None,
        rows: Iterable[Mapping[str, Any] | Sequence[Any]] | None = None,
        rows_sql: str | None = None,
        lamina_name: str | None = None,
        sort_keys: Sequence[str] | None = None,
        create_fdw: bool = False,
        fdw_name: str | None = None,
        schema: str | None = None,
    ) -> dict[str, str]:
        """Create PG heap table, load rows, convert to lamina, and optionally create FDW table."""
        sch = schema or self._schema() or "public"
        l_name = lamina_name or f"l_{sch}_{table_name}"
        if len(l_name.encode("utf-8")) > 63:
            l_name = make_pg_identifier("l_", f"{sch}_{table_name}")
        qual = self.load_heap_table(
            table_name,
            columns_sql,
            columns=columns,
            rows=rows,
            rows_sql=rows_sql,
            schema=sch,
        )
        self.convert_table(table_name, l_name, sort_keys=sort_keys, schema=sch)
        out = {"schema": sch, "heap": table_name, "qualified_heap": qual, "lamina": l_name}
        if create_fdw:
            ft = self.create_foreign_table(l_name, fdw_name or f"ft_{table_name}", schema=sch)
            out["fdw"] = ft
        return out

    def assert_lamina_matches_pg(
        self,
        lamina_sql: str,
        pg_sql: str | None = None,
        *,
        dialect: str = "postgres",
        schema: str | None = None,
        role: str | None = None,
        gucs: Mapping[str, Any] | None = None,
        ordered: bool = False,
        float_tol: float = 1e-9,
        abs_tol: float = 1e-9,
        int_cols: Iterable[str] = (),
        numeric_cols: Iterable[str] = (),
        float_cols: Iterable[str] = (),
        bpchar_cols: Iterable[str] = (),
        timestamp_cols: Iterable[str] = (),
        context: str = "",
    ) -> list[dict[str, Any]]:
        sch = schema if schema is not None else self._schema()
        expected = query_pg(self._cfg(), pg_sql or lamina_sql, schema=sch, role=role)
        actual = query_lamina(
            self._cfg(),
            lamina_sql,
            dialect=dialect,
            schema=sch,
            role=role,
            gucs=gucs,
        )
        assert_rows_equal(
            actual,
            expected,
            ordered=ordered,
            float_tol=float_tol,
            abs_tol=abs_tol,
            int_cols=int_cols,
            numeric_cols=numeric_cols,
            float_cols=float_cols,
            bpchar_cols=bpchar_cols,
            timestamp_cols=timestamp_cols,
            context=context or lamina_sql[:80],
        )
        return actual

    def assert_fdw_matches_pg(
        self,
        fdw_sql: str,
        heap_sql: str,
        *,
        schema: str | None = None,
        role: str | None = None,
        gucs: Mapping[str, Any] | None = None,
        ordered: bool = False,
        float_tol: float = 1e-9,
        abs_tol: float = 1e-9,
        int_cols: Iterable[str] = (),
        numeric_cols: Iterable[str] = (),
        float_cols: Iterable[str] = (),
        bpchar_cols: Iterable[str] = (),
        timestamp_cols: Iterable[str] = (),
        context: str = "",
    ) -> list[dict[str, Any]]:
        sch = schema if schema is not None else self._schema()
        expected = query_pg(self._cfg(), heap_sql, schema=sch)
        actual = query_pg(self._cfg(), fdw_sql, schema=sch, role=role, gucs=gucs)
        assert_rows_equal(
            actual,
            expected,
            ordered=ordered,
            float_tol=float_tol,
            abs_tol=abs_tol,
            int_cols=int_cols,
            numeric_cols=numeric_cols,
            float_cols=float_cols,
            bpchar_cols=bpchar_cols,
            timestamp_cols=timestamp_cols,
            context=context or fdw_sql[:80],
        )
        return actual

    def assert_sql_error(
        self,
        sql: str,
        *,
        expected_substrings: Sequence[str] = (),
        via_lamina: bool = False,
        dialect: str = "clickhouse",
        schema: str | None = None,
        role: str | None = None,
        gucs: Mapping[str, Any] | None = None,
        context: str = "",
    ) -> str:
        sch = schema if schema is not None else self._schema()
        prefix = f"[{context}] " if context else ""
        merged_gucs = _merge_dialect_gucs(dialect, gucs) if via_lamina else gucs
        exec_sql_str = (
            f"SELECT q::text FROM lamina.query({sql_literal(sql)}) AS q;"
            if via_lamina
            else sql
        )
        try:
            res = run_sql(
                self._cfg(),
                exec_sql_str,
                schema=sch,
                role=role,
                gucs=merged_gucs,
                check=True,
            )
        except PsqlError as exc:
            err_text = (exc.stderr or str(exc)).strip()
            if expected_substrings:
                lowered = err_text.lower()
                if not any(tok.lower() in lowered for tok in expected_substrings):
                    raise OracleMismatch(
                        f"{prefix}Expected error matching one of {expected_substrings!r}, got: {err_text}"
                    ) from exc
            return err_text
        raise OracleMismatch(
            f"{prefix}Expected SQL error but query succeeded: {sql}\nstdout={res.stdout!r}"
        )


# ---------------------------------------------------------------------------
# Pure-Stdlib Parquet v1 Writer (TCompactProtocol + PLAIN + RLE Def Levels)
# ---------------------------------------------------------------------------

_CT_BOOL_TRUE = 1
_CT_BOOL_FALSE = 2
_CT_I32 = 5
_CT_I64 = 6
_CT_BINARY = 8
_CT_LIST = 9
_CT_STRUCT = 12

_PQ_TYPE_BOOLEAN = 0
_PQ_TYPE_INT32 = 1
_PQ_TYPE_INT64 = 2
_PQ_TYPE_DOUBLE = 5
_PQ_TYPE_BYTE_ARRAY = 6

_PQ_CONV_UTF8 = 0
_PQ_CONV_DATE = 6
_PQ_CONV_TIMESTAMP_MICROS = 10

_PQ_REP_OPTIONAL = 1
_PQ_ENC_PLAIN = 0
_PQ_ENC_RLE = 3
_PQ_CODEC_UNCOMPRESSED = 0
_PQ_PAGE_DATA = 0


def _uvarint(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            break
    return bytes(out)


def _zigzag32(n: int) -> int:
    return ((n << 1) ^ (n >> 31)) & 0xFFFFFFFF


def _zigzag64(n: int) -> int:
    return ((n << 1) ^ (n >> 63)) & 0xFFFFFFFFFFFFFFFF


class _CompactWriter:
    """Minimal Thrift TCompactProtocol struct serializer."""

    def __init__(self) -> None:
        self.buf = bytearray()
        self._last_id = 0

    def _field_header(self, field_id: int, ctype: int) -> None:
        delta = field_id - self._last_id
        if 1 <= delta <= 15:
            self.buf.append((delta << 4) | ctype)
        else:
            self.buf.append(ctype)
            self.buf.extend(_uvarint(_zigzag32(field_id)))
        self._last_id = field_id

    def write_bool(self, field_id: int, value: bool) -> None:
        self._field_header(field_id, _CT_BOOL_TRUE if value else _CT_BOOL_FALSE)

    def write_i32(self, field_id: int, value: int) -> None:
        self._field_header(field_id, _CT_I32)
        self.buf.extend(_uvarint(_zigzag32(value)))

    def write_i64(self, field_id: int, value: int) -> None:
        self._field_header(field_id, _CT_I64)
        self.buf.extend(_uvarint(_zigzag64(value)))

    def write_binary(self, field_id: int, value: bytes | str) -> None:
        raw = value.encode("utf-8") if isinstance(value, str) else value
        self._field_header(field_id, _CT_BINARY)
        self.buf.extend(_uvarint(len(raw)))
        self.buf.extend(raw)

    def write_struct(self, field_id: int, body: bytes) -> None:
        self._field_header(field_id, _CT_STRUCT)
        self.buf.extend(body)

    def write_list(self, field_id: int, elem_ctype: int, items: Sequence[bytes]) -> None:
        self._field_header(field_id, _CT_LIST)
        n = len(items)
        if n < 15:
            self.buf.append((n << 4) | elem_ctype)
        else:
            self.buf.append(0xF0 | elem_ctype)
            self.buf.extend(_uvarint(n))
        for item in items:
            self.buf.extend(item)

    def finish(self) -> bytes:
        self.buf.append(0x00)
        return bytes(self.buf)


def _encode_rle_bitpacked_def_levels(levels: Sequence[int]) -> bytes:
    out = bytearray()
    n = len(levels)
    idx = 0
    max_block = 8192
    while idx < n:
        chunk = levels[idx : idx + max_block]
        num_groups = (len(chunk) + 7) // 8
        out.extend(_uvarint((num_groups << 1) | 1))
        packed = bytearray(num_groups)
        for j, bit in enumerate(chunk):
            if bit:
                packed[j >> 3] |= 1 << (j & 7)
        out.extend(packed)
        idx += len(chunk)
    return bytes(out)


def _normalize_parquet_col_spec(col_type: str) -> tuple[int, int | None, bytes | None]:
    t = col_type.strip().lower()
    if t in ("bool", "boolean"):
        return _PQ_TYPE_BOOLEAN, None, None
    if t in ("i32", "int32"):
        return _PQ_TYPE_INT32, None, None
    if t in ("i64", "int64"):
        return _PQ_TYPE_INT64, None, None
    if t in ("f64", "float64", "double"):
        return _PQ_TYPE_DOUBLE, None, None
    if t in ("date", "date32"):
        lt = _CompactWriter()
        lt.write_struct(6, b"\x00")
        return _PQ_TYPE_INT32, _PQ_CONV_DATE, lt.finish()
    if t in ("timestamp", "ts_micro"):
        tu = _CompactWriter()
        tu.write_struct(2, b"\x00")
        ts = _CompactWriter()
        ts.write_bool(1, False)
        ts.write_struct(2, tu.finish())
        lt = _CompactWriter()
        lt.write_struct(8, ts.finish())
        return _PQ_TYPE_INT64, _PQ_CONV_TIMESTAMP_MICROS, lt.finish()
    if t in ("utf8", "text", "string"):
        lt = _CompactWriter()
        lt.write_struct(1, b"\x00")
        return _PQ_TYPE_BYTE_ARRAY, _PQ_CONV_UTF8, lt.finish()
    raise ValueError(f"Unsupported Parquet column type {col_type!r}")


def _to_date_days(value: Any) -> int:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, dt.datetime):
        return (value.date() - _EPOCH_DATE).days
    if isinstance(value, dt.date):
        return (value - _EPOCH_DATE).days
    if isinstance(value, str):
        return (dt.date.fromisoformat(value) - _EPOCH_DATE).days
    raise TypeError(f"Cannot convert {value!r} to Parquet DATE days")


def _to_timestamp_micros(value: Any) -> int:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, dt.datetime):
        naive = (
            value.astimezone(dt.timezone.utc).replace(tzinfo=None)
            if value.tzinfo is not None
            else value
        )
        delta = naive - _EPOCH_DT
        return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds
    if isinstance(value, str):
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
        return _to_timestamp_micros(parsed)
    raise TypeError(f"Cannot convert {value!r} to Parquet TIMESTAMP_MICROS")


def _encode_plain_values(pq_type: int, col_type: str, values: Sequence[Any]) -> bytes:
    t = col_type.strip().lower()
    if pq_type == _PQ_TYPE_BOOLEAN:
        n = len(values)
        buf = bytearray((n + 7) // 8)
        for idx, v in enumerate(values):
            if bool(v):
                buf[idx >> 3] |= 1 << (idx & 7)
        return bytes(buf)

    out = bytearray()
    if pq_type == _PQ_TYPE_INT32:
        if t in ("date", "date32"):
            for v in values:
                out.extend(struct.pack("<i", _to_date_days(v)))
        else:
            for v in values:
                out.extend(struct.pack("<i", int(v)))
        return bytes(out)

    if pq_type == _PQ_TYPE_INT64:
        if t in ("timestamp", "ts_micro"):
            for v in values:
                out.extend(struct.pack("<q", _to_timestamp_micros(v)))
        else:
            for v in values:
                out.extend(struct.pack("<q", int(v)))
        return bytes(out)

    if pq_type == _PQ_TYPE_DOUBLE:
        for v in values:
            out.extend(struct.pack("<d", float(v)))
        return bytes(out)

    if pq_type == _PQ_TYPE_BYTE_ARRAY:
        for v in values:
            raw = v.encode("utf-8") if isinstance(v, str) else bytes(v)
            out.extend(struct.pack("<I", len(raw)))
            out.extend(raw)
        return bytes(out)

    raise ValueError(f"Unsupported Parquet physical type {pq_type}")


def write_parquet_file(
    path: str | Path,
    columns: Sequence[tuple[str, str, Sequence[Any]]],
    *,
    row_group_size: int = 65536,
) -> Path:
    """Write a valid UNCOMPRESSED/PLAIN Parquet v1 file using Python stdlib only."""
    if not columns:
        raise ValueError("write_parquet_file requires at least one column")
    if row_group_size <= 0:
        raise ValueError("row_group_size must be positive")

    num_rows = len(columns[0][2])
    for col_name, _col_type, vals in columns:
        if len(vals) != num_rows:
            raise ValueError(f"Column {col_name!r} has {len(vals)} rows, expected {num_rows}")

    out_path = Path(path)
    out_path.parent.mkdir(parents=True, exist_ok=True)

    col_specs = [
        (name, ctype, vals, *_normalize_parquet_col_spec(ctype))
        for name, ctype, vals in columns
    ]

    schema_elements: list[bytes] = []
    root_elem = _CompactWriter()
    root_elem.write_binary(4, "schema")
    root_elem.write_i32(5, len(col_specs))
    schema_elements.append(root_elem.finish())

    for name, _ctype, _vals, pq_type, conv_type, logical_type in col_specs:
        se = _CompactWriter()
        se.write_i32(1, pq_type)
        se.write_i32(3, _PQ_REP_OPTIONAL)
        se.write_binary(4, name)
        if conv_type is not None:
            se.write_i32(6, conv_type)
        if logical_type is not None:
            se.write_struct(10, logical_type)
        schema_elements.append(se.finish())

    buf = bytearray(b"PAR1")
    row_groups_bytes: list[bytes] = []

    for start in range(0, num_rows, row_group_size):
        end = min(num_rows, start + row_group_size)
        rg_rows = end - start
        chunk_bytes_list: list[bytes] = []
        rg_total_byte_size = 0

        for name, ctype, vals, pq_type, _conv, _lt in col_specs:
            slice_vals = vals[start:end]
            def_levels = [0 if v is None else 1 for v in slice_vals]
            non_null_vals = [v for v in slice_vals if v is not None]

            rle_defs = _encode_rle_bitpacked_def_levels(def_levels)
            plain_data = _encode_plain_values(pq_type, ctype, non_null_vals)
            page_payload = struct.pack("<I", len(rle_defs)) + rle_defs + plain_data

            dph = _CompactWriter()
            dph.write_i32(1, rg_rows)
            dph.write_i32(2, _PQ_ENC_PLAIN)
            dph.write_i32(3, _PQ_ENC_RLE)
            dph.write_i32(4, _PQ_ENC_RLE)

            ph = _CompactWriter()
            ph.write_i32(1, _PQ_PAGE_DATA)
            ph.write_i32(2, len(page_payload))
            ph.write_i32(3, len(page_payload))
            ph.write_struct(5, dph.finish())
            page_header_bytes = ph.finish()

            data_page_offset = len(buf)
            chunk_size = len(page_header_bytes) + len(page_payload)
            buf.extend(page_header_bytes)
            buf.extend(page_payload)
            rg_total_byte_size += chunk_size

            enc_items = [
                _uvarint(_zigzag32(_PQ_ENC_PLAIN)),
                _uvarint(_zigzag32(_PQ_ENC_RLE)),
            ]
            name_bytes = name.encode("utf-8")
            path_items = [_uvarint(len(name_bytes)) + name_bytes]

            cmd = _CompactWriter()
            cmd.write_i32(1, pq_type)
            cmd.write_list(2, _CT_I32, enc_items)
            cmd.write_list(3, _CT_BINARY, path_items)
            cmd.write_i32(4, _PQ_CODEC_UNCOMPRESSED)
            cmd.write_i64(5, rg_rows)
            cmd.write_i64(6, chunk_size)
            cmd.write_i64(7, chunk_size)
            cmd.write_i64(9, data_page_offset)

            cc = _CompactWriter()
            cc.write_i64(2, data_page_offset)
            cc.write_struct(3, cmd.finish())
            chunk_bytes_list.append(cc.finish())

        rg = _CompactWriter()
        rg.write_list(1, _CT_STRUCT, chunk_bytes_list)
        rg.write_i64(2, rg_total_byte_size)
        rg.write_i64(3, rg_rows)
        row_groups_bytes.append(rg.finish())

    fmd = _CompactWriter()
    fmd.write_i32(1, 1)
    fmd.write_list(2, _CT_STRUCT, schema_elements)
    fmd.write_i64(3, num_rows)
    fmd.write_list(4, _CT_STRUCT, row_groups_bytes)
    fmd.write_binary(6, "pg_lamina e2e_milestones")
    footer_bytes = fmd.finish()

    buf.extend(footer_bytes)
    buf.extend(struct.pack("<I", len(footer_bytes)))
    buf.extend(b"PAR1")

    out_path.write_bytes(bytes(buf))
    return out_path


# ---------------------------------------------------------------------------
# Deterministic Dataset Generators
# ---------------------------------------------------------------------------

def generate_star_schema_dataset(
    num_events: int = 20000,
    *,
    num_users: int = 500,
    num_products: int = 100,
    seed: int = 42,
) -> dict[str, Any]:
    """Generate deterministic star-schema (dim_users, dim_products, events) dataset.

    Defaults to 20,000 events (crossing GRANULE_ROWS=8192 across >=3 granules),
    including NULL join keys, unmatched join keys (for LEFT JOIN), multi-match
    foreign keys, tied sort/order values (for RANK/DENSE_RANK/ROW_NUMBER),
    and NULL measures/grouping columns.
    """
    if num_events < 10:
        raise ValueError("num_events must be >= 10")
    if num_users < 5 or num_products < 5:
        raise ValueError("num_users and num_products must be >= 5")

    rng = random.Random(seed)
    countries = ("US", "DE", "JP", "BR", "GB", None)
    tiers = ("free", "pro", "enterprise")
    categories = ("compute", "storage", "analytics", "network")
    brands = ("LAM1", "LAM2", "PG17", "CH24")
    regions = ("us-east", "eu-west", "ap-south", None)

    dim_users_rows: list[dict[str, Any]] = []
    for uid in range(1, num_users + 1):
        dim_users_rows.append(
            {
                "user_id": uid,
                "country": countries[uid % len(countries)],
                "tier": tiers[uid % len(tiers)],
                "signup_date": dt.date(2023, 1, 1) + dt.timedelta(days=(uid * 3) % 365),
                "is_vip": (uid % 7 == 0),
            }
        )

    dim_products_rows: list[dict[str, Any]] = []
    for pid in range(1, num_products + 1):
        dim_products_rows.append(
            {
                "product_id": pid,
                "category": categories[pid % len(categories)],
                "unit_price": round(5.0 + (pid * 1.25), 2),
                "brand": brands[pid % len(brands)],
            }
        )

    events_rows: list[dict[str, Any]] = []
    base_date = dt.date(2024, 1, 1)
    for eid in range(1, num_events + 1):
        mod = eid % 20
        if mod == 0:
            user_id: int | None = None
        elif mod == 1:
            # Unmatched left-join key
            user_id = num_users + 100 + (eid % 17)
        else:
            # Skewed multi-match keys
            user_id = 1 + (rng.randrange(num_users) if mod > 4 else (eid % 10))

        if eid % 25 == 0:
            product_id: int | None = None
        elif eid % 25 == 1:
            product_id = num_products + 50 + (eid % 11)
        else:
            product_id = 1 + (eid % num_products)

        day_offset = (eid // 120) % 180
        edate = base_date + dt.timedelta(days=day_offset)
        etime = dt.datetime(edate.year, edate.month, edate.day, (eid * 7) % 24, (eid * 13) % 60, eid % 60)

        # Tied amounts on every 5th row for window tie-breaking tests
        amount: float | None = None if (eid % 19 == 0) else float((eid % 50) * 2.5 if eid % 5 == 0 else round(rng.uniform(1.0, 500.0), 2))
        qty: int | None = None if (eid % 23 == 0) else int(1 + (eid % 12))
        region = regions[eid % len(regions)]
        code = ("OK", "WARN", "VIP", "TEST")[eid % 4].ljust(4)
        events_rows.append(
            {
                "event_id": eid,
                "user_id": user_id,
                "product_id": product_id,
                "region": region,
                "event_date": edate,
                "event_time": etime,
                "amount": amount,
                "qty": qty,
                "is_paid": (eid % 3 != 0),
                "code": code,
            }
        )

    return {
        "dim_users": {
            "columns_sql": (
                "user_id bigint, country text, tier varchar(16), "
                "signup_date date, is_vip boolean"
            ),
            "columns": ("user_id", "country", "tier", "signup_date", "is_vip"),
            "rows": dim_users_rows,
        },
        "dim_products": {
            "columns_sql": (
                "product_id integer, category text, "
                "unit_price double precision, brand char(4)"
            ),
            "columns": ("product_id", "category", "unit_price", "brand"),
            "rows": dim_products_rows,
        },
        "events": {
            "columns_sql": (
                "event_id bigint, user_id bigint, product_id integer, "
                "region text, event_date date, event_time timestamp, "
                "amount double precision, qty smallint, is_paid boolean, code char(4)"
            ),
            "columns": (
                "event_id",
                "user_id",
                "product_id",
                "region",
                "event_date",
                "event_time",
                "amount",
                "qty",
                "is_paid",
                "code",
            ),
            "rows": events_rows,
        },
    }


def generate_edge_types_dataset() -> dict[str, Any]:
    """Generate deterministic rows covering all 10 supported PG types and edge values."""
    rows: list[dict[str, Any]] = [
        {
            "id": 1,
            "b": True,
            "s16": 32767,
            "i32": 2147483647,
            "i64": 9223372036854775807,
            "f64": 0.0,
            "d": dt.date(2024, 1, 1),
            "ts": dt.datetime(2024, 1, 1, 0, 0, 0),
            "t": "hello",
            "vc": "alpha",
            "ch": "A   ",
        },
        {
            "id": 2,
            "b": False,
            "s16": -32768,
            "i32": -2147483648,
            "i64": -9223372036854775808,
            "f64": -0.0,
            "d": dt.date(2024, 2, 29),
            "ts": dt.datetime(2024, 2, 29, 23, 59, 59, 123456),
            "t": "",
            "vc": "café",
            "ch": "BC  ",
        },
        {
            "id": 3,
            "b": True,
            "s16": 0,
            "i32": 0,
            "i64": (1 << 53) + 7,
            "f64": float("nan"),
            "d": dt.date(1970, 1, 1),
            "ts": dt.datetime(1970, 1, 1, 12, 30, 0),
            "t": "🚀日本語",
            "vc": "é",
            "ch": "    ",
        },
        {
            "id": 4,
            "b": False,
            "s16": 7,
            "i32": -42,
            "i64": -(1 << 53) - 9,
            "f64": float("inf"),
            "d": dt.date(2025, 12, 31),
            "ts": dt.datetime(2025, 12, 31, 8, 15, 30, 500000),
            "t": "trailing   ",
            "vc": "",
            "ch": "XYZW",
        },
        {
            "id": 5,
            "b": None,
            "s16": None,
            "i32": None,
            "i64": None,
            "f64": float("-inf"),
            "d": None,
            "ts": None,
            "t": None,
            "vc": None,
            "ch": None,
        },
        {
            "id": 6,
            "b": None,
            "s16": 1,
            "i32": 2,
            "i64": 3,
            "f64": None,
            "d": dt.date(2024, 6, 15),
            "ts": dt.datetime(2024, 6, 15, 6, 0, 0),
            "t": "normal",
            "vc": "norm",
            "ch": "N   ",
        },
    ]
    return {
        "columns_sql": (
            "id integer, b boolean, s16 smallint, i32 integer, i64 bigint, "
            "f64 double precision, d date, ts timestamp, t text, "
            "vc varchar(16), ch char(4)"
        ),
        "columns": ("id", "b", "s16", "i32", "i64", "f64", "d", "ts", "t", "vc", "ch"),
        "rows": rows,
    }


def generate_partitioned_timeseries_dataset(
    rows_per_month: int = 4500,
    *,
    months: Sequence[str] = ("2024-01", "2024-02", "2024-03", "2024-04", "2024-05", "2024-06"),
    seed: int = 42,
) -> dict[str, Any]:
    """Generate deterministic multi-month time-series dataset (27,000 rows default)."""
    if rows_per_month <= 0:
        raise ValueError("rows_per_month must be positive")
    rng = random.Random(seed)
    services = ("api", "ingest", "query", "worker")
    rows: list[dict[str, Any]] = []
    expected_by_month: dict[str, dict[str, Any]] = {}

    row_id = 1
    for m_idx, ym in enumerate(months):
        year_s, month_s = ym.split("-")
        year, month = int(year_s), int(month_s)
        month_count = 0
        month_sum = 0.0
        for i in range(rows_per_month):
            day = 1 + (i % 28)
            edate = dt.date(year, month, day)
            etime = dt.datetime(year, month, day, i % 24, (i * 5) % 60, (i * 11) % 60)
            svc = services[(i + m_idx) % len(services)]
            latency = round(1.0 + ((i * 17 + m_idx * 31) % 1000) / 10.0 + rng.random() * 0.01, 3)
            rows.append(
                {
                    "id": row_id,
                    "event_date": edate,
                    "event_time": etime,
                    "month_key": ym,
                    "service": svc,
                    "status_code": 200 if (i % 10 != 0) else 500,
                    "latency_ms": latency,
                }
            )
            month_count += 1
            month_sum += latency
            row_id += 1
        expected_by_month[ym] = {"row_count": month_count, "sum_latency_ms": month_sum}

    return {
        "columns_sql": (
            "id bigint, event_date date, event_time timestamp, "
            "month_key text, service text, status_code integer, latency_ms double precision"
        ),
        "columns": (
            "id",
            "event_date",
            "event_time",
            "month_key",
            "service",
            "status_code",
            "latency_ms",
        ),
        "rows": rows,
        "expected_by_month": expected_by_month,
    }
