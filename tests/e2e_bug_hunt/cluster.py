"""Ephemeral isolated PostgreSQL 17 cluster lifecycle manager for pg_lamina E2E tests."""
from __future__ import annotations

import atexit
from dataclasses import dataclass
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import tempfile
import threading
import time
from typing import Any

from .pg_client import PgConfig, PsqlError, resolve_pg_bin, run_sql


DEV_PORT = 55437
LONG_PGDATA_MIN_LEN = 115
MACOS_SUN_LEN = 104

_ACTIVE_CLUSTERS: list["EphemeralCluster"] = []
_ACTIVE_LOCK = threading.Lock()
_CLEANUP_REGISTERED = False


def allocate_free_port(
    explicit_port: int | None = None,
    *,
    allow_dev_port: bool = False,
) -> int:
    """Allocate a free ephemeral TCP port, rejecting dev port 55437 by default."""
    if explicit_port is not None:
        if explicit_port <= 0 or explicit_port > 65535:
            raise ValueError(f"Invalid port: {explicit_port}")
        if explicit_port == DEV_PORT and not allow_dev_port:
            raise ValueError(
                f"Refusing to use dev-cluster port {DEV_PORT} without --allow-dev-port"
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
    target_pgdata_len: int | None = None,
) -> ClusterPaths:
    """Create isolated /tmp/pgl_e2e_<uid> directory paths for a cluster profile."""
    if profile not in ("standard", "long_pgdata", "oracle_only"):
        raise ValueError(f"Unknown cluster profile: {profile!r}")

    tmp_base = base_dir if base_dir is not None else Path("/tmp")
    tmp_base.mkdir(parents=True, exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix="pgl_e2e_", dir=str(tmp_base)))
    sock_dir = root / "s"
    log_file = root / "postgresql.log"

    if target_pgdata_len is not None:
        base_len = len(str(root)) + len("/pgdata") + 1
        pad_len = max(1, target_pgdata_len - base_len)
        pad_dir = "p" * pad_len
        pgdata = root / pad_dir / "pgdata"
    elif profile == "long_pgdata":
        pad_dir = "long_pgdata_" + ("x" * 95)
        pgdata = root / pad_dir / "pgdata"
    else:
        pgdata = root / "pgdata"

    return ClusterPaths(
        root=root,
        pgdata=pgdata,
        sock_dir=sock_dir,
        log_file=log_file,
        profile=profile,
    )


def validate_long_pgdata(pgdata: Path, min_len: int = 106) -> None:
    """Verify $PGDATA exceeds SUN_LEN threshold while keeping socket paths valid."""
    pgdata_str = str(pgdata)
    if len(pgdata_str) < min_len:
        raise AssertionError(
            f"Expected long PGDATA length >= {min_len}, got {len(pgdata_str)}: {pgdata_str}"
        )
    naive_sock = pgdata / "pg_lamina" / "engine.sock"
    if len(str(naive_sock)) <= MACOS_SUN_LEN:
        raise AssertionError(
            f"Expected $PGDATA/pg_lamina/engine.sock > {MACOS_SUN_LEN} bytes, got {len(str(naive_sock))}"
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

            def _handler(signum, frame, _prev=prev) -> None:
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
    """Manages an ephemeral PostgreSQL 17 cluster under /tmp/pgl_e2e_<uid>."""

    def __init__(
        self,
        *,
        profile: str = "standard",
        pg_bin: str | Path | None = None,
        port: int | None = None,
        allow_dev_port: bool = False,
        keep_tmp: bool = False,
        reconcile_interval_ms: int = 0,
        target_pgdata_len: int | None = None,
        base_dir: Path | None = None,
    ) -> None:
        self.profile = profile
        self.pg_bin = resolve_pg_bin(explicit=pg_bin)
        self.port = allocate_free_port(port, allow_dev_port=allow_dev_port)
        self.keep_tmp = keep_tmp
        self.reconcile_interval_ms = reconcile_interval_ms
        self.paths = build_cluster_paths(
            profile=profile,
            base_dir=base_dir,
            target_pgdata_len=target_pgdata_len,
        )
        if profile == "long_pgdata":
            validate_long_pgdata(self.paths.pgdata, min_len=LONG_PGDATA_MIN_LEN)

        self._started = False
        self._cleaned = False
        _install_cleanup_hooks()
        with _ACTIVE_LOCK:
            _ACTIVE_CLUSTERS.append(self)

    @property
    def pgdata(self) -> Path:
        return self.paths.pgdata

    @property
    def sock_dir(self) -> Path:
        return self.paths.sock_dir

    @property
    def log_file(self) -> Path:
        return self.paths.log_file

    def base_config(self, database: str = "postgres") -> PgConfig:
        return PgConfig(
            pg_bin=self.pg_bin,
            host=str(self.paths.sock_dir),
            port=self.port,
            user="postgres",
            database=database,
        )

    def _run_pg_bin(self, tool: str, args: list[str], *, timeout: float = 60.0) -> subprocess.CompletedProcess[str]:
        cmd = [str(self.pg_bin / tool), *args]
        env = dict(os.environ)
        for key in ("PGHOST", "PGHOSTADDR", "PGPORT", "PGUSER", "PGDATABASE", "PGDATA"):
            env.pop(key, None)
        return subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            env=env,
            timeout=timeout,
        )

    def start(self, *, verify_bgworkers: bool | None = None) -> "EphemeralCluster":
        if self._started:
            return self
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
            "# --- pg_lamina E2E ephemeral test config ---",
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
                    "lamina.sql_dialect = 'postgres'",
                ]
            )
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
            log_tail = self.read_log_tail()
            raise RuntimeError(
                f"pg_ctl start failed ({start_res.returncode}): {start_res.stderr or start_res.stdout}\n"
                f"postgresql.log:\n{log_tail}"
            )
        self._started = True

        # Verify connectivity
        cfg = self.base_config("postgres")
        res = run_sql(cfg, "SELECT 1;", timeout=15.0)
        if "1" not in res.stdout:
            raise RuntimeError(f"Unexpected SELECT 1 response from ephemeral PG: {res.stdout!r}")

        should_verify_bgw = (
            verify_bgworkers if verify_bgworkers is not None else (self.profile != "oracle_only")
        )
        if should_verify_bgw and self.profile != "oracle_only":
            self.wait_for_bgworkers(timeout=6.0)

        return self

    def wait_for_bgworkers(self, timeout: float = 6.0) -> dict[str, int]:
        """Verify pg_lamina background workers stay alive without SUN_LEN crash loops."""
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
                    raise AssertionError(
                        f"SUN_LEN error detected in postgresql.log:\n{log_text}"
                    )
                return {
                    "engine": sum(1 for t in last_types if "native engine" in t),
                    "reconciler": sum(1 for t in last_types if "reconciler" in t),
                }
            time.sleep(0.15)
        log_text = self.read_log_tail(max_bytes=16384)
        raise AssertionError(
            f"pg_lamina background workers did not stay active within {timeout}s; "
            f"seen={last_types!r}\npostgresql.log:\n{log_text}"
        )

    def read_log_tail(self, max_bytes: int = 8192) -> str:
        if not self.paths.log_file.exists():
            return ""
        data = self.paths.log_file.read_bytes()
        if len(data) > max_bytes:
            data = data[-max_bytes:]
        return data.decode("utf-8", errors="replace")

    def stop(self) -> None:
        if not self._started:
            return
        self._started = False
        if not (self.paths.pgdata / "postmaster.pid").exists():
            return
        try:
            self._run_pg_bin(
                "pg_ctl",
                ["-D", str(self.paths.pgdata), "-m", "immediate", "-w", "-t", "15", "stop"],
                timeout=20.0,
            )
        except Exception:
            # Best-effort fallback kill via postmaster.pid if pg_ctl fails
            pid_file = self.paths.pgdata / "postmaster.pid"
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
        f"SELECT oid FROM pg_database WHERE datname = '{db.replace(chr(39), chr(39)*2)}';",
        database=db,
    )
    return int(res.stdout.strip().splitlines()[-1])


def lamina_db_dir(pgdata: Path, cfg: PgConfig, database: str | None = None) -> Path:
    """Return $PGDATA/pg_lamina/<db_oid>."""
    return pgdata / "pg_lamina" / str(db_oid(cfg, database=database))
