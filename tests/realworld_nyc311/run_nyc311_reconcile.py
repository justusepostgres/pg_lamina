#!/usr/bin/env python3
"""Real-world OLTP -> OLAP reconciliation test & benchmark for pg_lamina using NYC 311 Service Requests.

Data source:
    NYC Open Data — 311 Service Requests from 2020 to Present (dataset ID: erm2-nwe9)
    https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2020-to-Present/erm2-nwe9

What this harness tests:
  1. Downloads (and caches under .local/nyc311_cache/) a real multi-month slice of NYC 311
     service requests via the Socrata SODA CSV API (zero auth required).
  2. Spins up an isolated PostgreSQL cluster with `shared_preload_libraries = 'pg_lamina'`
     so the `pg_lamina reconciler` background worker and persistent query worker both run live.
  3. Seeds a realistic PostgreSQL OLTP heap table (`public.nyc311_requests`) with historical
     tickets in their exact point-in-time state as of `replay_start`.
  4. Converts the heap table to a sorted, monthly-partitioned `pg_lamina` analytical table
     with a rollup projection and a typed foreign table (`nyc311_fdw`).
  5. Replays real day-by-day OLTP workloads:
     - Daily `INSERT` / `COPY` batches (new tickets) -> incremental `_delta_<id>` auto-flush
     - Daily `UPDATE` batches (real ticket closures & resolution updates) -> atomic rebuild
     - Realistic `DELETE` batches (duplicate/scrubbed ticket purges) -> atomic rebuild
     - Rolled-back transactions (`INSERT` + `UPDATE` + `DELETE` + `ROLLBACK`) -> zero leaks
     - Compaction (`lamina.compact_table`) & projection refresh (`lamina.refresh_projection`)
     - Concurrent OLAP readers (`lamina.query` + `nyc311_fdw`) hammering the table during live
       OLTP writes and background reconciliation
     - Online DDL (`ALTER TABLE ... ADD COLUMN`) + post-DDL mutations & reconciliation
  6. Runs a strict PostgreSQL-heap vs. pg_lamina consistency oracle after every phase, plus
     a 10-query OLAP benchmark comparing PostgreSQL heap vs. pg_lamina (and storage footprint).

Also supports `--mode live-sync` to pull live daily updates directly from NYC Open Data into
a persistent local database.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
from dataclasses import dataclass, field
import datetime as dt
import gzip
import http.client
import io
import json
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Callable
import urllib.error
import urllib.parse
import urllib.request


REPO_ROOT = Path(__file__).resolve().parents[2]
SODA_CSV_URL = "https://data.cityofnewyork.us/resource/erm2-nwe9.csv"

NYC311_COLUMNS: list[str] = [
    "unique_key",
    "created_date",
    "closed_date",
    "agency",
    "agency_name",
    "complaint_type",
    "descriptor",
    "location_type",
    "incident_zip",
    "incident_address",
    "street_name",
    "city",
    "status",
    "resolution_description",
    "resolution_action_updated_date",
    "community_board",
    "council_district",
    "police_precinct",
    "borough",
    "open_data_channel_type",
    "latitude",
    "longitude",
]

DDL_SOURCE_TABLE = """
CREATE TABLE public.nyc311_requests (
    unique_key                     bigint PRIMARY KEY,
    created_date                   timestamp NOT NULL,
    closed_date                    timestamp,
    agency                         text NOT NULL,
    agency_name                    text,
    complaint_type                 text NOT NULL,
    descriptor                     text,
    location_type                  text,
    incident_zip                   text,
    incident_address               text,
    street_name                    text,
    city                           text,
    status                         text NOT NULL,
    resolution_description         text,
    resolution_action_updated_date timestamp,
    community_board                text,
    council_district               integer,
    police_precinct                text,
    borough                        text,
    open_data_channel_type         text,
    latitude                       double precision,
    longitude                      double precision
);
CREATE INDEX nyc311_created_idx ON public.nyc311_requests (created_date);
CREATE INDEX nyc311_status_idx  ON public.nyc311_requests (status);

CREATE TABLE public.nyc_agency_meta (
    agency     text PRIMARY KEY,
    domain     text NOT NULL,
    sla_hours  integer NOT NULL
);
INSERT INTO public.nyc_agency_meta (agency, domain, sla_hours) VALUES
    ('NYPD',  'Public Safety',       4),
    ('HPD',   'Housing',             48),
    ('DSNY',  'Sanitation',          24),
    ('DOT',   'Transportation',      72),
    ('DEP',   'Environment & Water', 24),
    ('DOB',   'Buildings',           96),
    ('DPR',   'Parks',               72),
    ('DOHMH', 'Health',              48),
    ('TLC',   'Taxi & Limousine',    72),
    ('DCWP',  'Consumer Protection', 120),
    ('EDC',   'Economic Dev',        96),
    ('DHS',   'Homeless Services',   12)
ON CONFLICT DO NOTHING;
"""


def log(msg: str) -> None:
    ts = dt.datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def resolve_pg_bin(pg_major: int = 17) -> Path:
    env_bin = os.environ.get("PG_BIN", "").strip()
    if env_bin:
        return Path(env_bin)
    candidates = [
        Path(f"/usr/lib/postgresql/{pg_major}/bin"),
        Path(f"/opt/homebrew/opt/postgresql@{pg_major}/bin"),
        Path(f"/usr/local/opt/postgresql@{pg_major}/bin"),
    ]
    for p in candidates:
        if (p / "psql").is_file() and (p / "initdb").is_file():
            return p
    which = shutil.which("psql")
    if which:
        return Path(which).resolve().parent
    raise RuntimeError(f"Could not find PostgreSQL {pg_major} binaries (psql/initdb)")


# ---------------------------------------------------------------------------
# PostgreSQL lightweight cluster + psql subprocess wrapper (stdlib-only)
# ---------------------------------------------------------------------------

class PgRunner:
    def __init__(self, pg_bin: Path, host: str, port: int, user: str = "postgres", database: str = "nyc311"):
        self.pg_bin = pg_bin
        self.host = host
        self.port = port
        self.user = user
        self.database = database

    def _base_cmd(self, db: str | None = None) -> list[str]:
        return [
            str(self.pg_bin / "psql"),
            "-h", self.host,
            "-p", str(self.port),
            "-U", self.user,
            "-d", db or self.database,
            "-X",
            "-v", "ON_ERROR_STOP=1",
        ]

    def exec(self, sql: str, *, db: str | None = None, stdin_text: str | None = None) -> str:
        cmd = self._base_cmd(db) + ["-q", "-t", "-A"]
        if stdin_text is None:
            proc = subprocess.run(
                cmd + ["-c", sql],
                text=True,
                capture_output=True,
                check=False,
            )
        else:
            proc = subprocess.run(
                cmd,
                input=stdin_text,
                text=True,
                capture_output=True,
                check=False,
            )
        if proc.returncode != 0:
            raise RuntimeError(
                f"psql failed (rc={proc.returncode}):\nSQL: {sql[:500]}\nSTDERR: {proc.stderr.strip()}"
            )
        return proc.stdout

    def exec_script(self, sql_script: str, *, db: str | None = None) -> str:
        return self.exec(sql_script, db=db, stdin_text=sql_script)

    def query_scalar(self, sql: str, *, db: str | None = None) -> str:
        out = self.exec(sql, db=db).strip()
        return out

    def query_json_rows(self, sql: str, *, db: str | None = None) -> list[dict[str, Any]]:
        wrapped = (
            "SELECT COALESCE(jsonb_agg(to_jsonb(t)), '[]'::jsonb)::text "
            f"FROM ({sql}) AS t"
        )
        raw = self.query_scalar(wrapped, db=db)
        return json.loads(raw) if raw else []

    def lamina_query(self, lamina_sql: str, *, dialect: str = "clickhouse") -> list[dict[str, Any]]:
        escaped = lamina_sql.replace("'", "''")
        sql = (
            f"SET lamina.sql_dialect = '{dialect}';\n"
            f"SELECT COALESCE(jsonb_agg(r), '[]'::jsonb)::text FROM lamina.query('{escaped}') AS r;\n"
        )
        out = self.exec_script(sql).strip().splitlines()
        raw = out[-1] if out else "[]"
        return json.loads(raw)

    def lamina_explain(self, lamina_sql: str, *, dialect: str = "clickhouse") -> list[str]:
        escaped = lamina_sql.replace("'", "''")
        sql = (
            f"SET lamina.sql_dialect = '{dialect}';\n"
            f"SELECT line FROM lamina.explain('{escaped}') AS line;\n"
        )
        lines = [ln for ln in self.exec_script(sql).splitlines() if ln.strip() != ""]
        return lines

    def lamina_profile(self, lamina_sql: str, *, dialect: str = "clickhouse") -> dict[str, Any]:
        escaped = lamina_sql.replace("'", "''")
        sql = (
            f"SET lamina.sql_dialect = '{dialect}';\n"
            f"SELECT lamina.profile_query('{escaped}')::text;\n"
        )
        lines = [ln for ln in self.exec_script(sql).splitlines() if ln.strip() != ""]
        return json.loads(lines[-1]) if lines else {}

    def copy_csv(self, copy_sql: str, csv_payload: str) -> None:
        cmd = self._base_cmd() + ["-c", copy_sql]
        proc = subprocess.run(cmd, input=csv_payload, text=True, capture_output=True, check=False)
        if proc.returncode != 0:
            raise RuntimeError(
                f"COPY failed (rc={proc.returncode}): {copy_sql}\nSTDERR: {proc.stderr.strip()}"
            )


class IsolatedPgCluster:
    def __init__(
        self,
        pg_bin: Path,
        data_dir: Path,
        socket_dir: Path,
        log_file: Path,
        port: int,
        reconcile_interval_ms: int = 250,
        fresh: bool = True,
    ):
        self.pg_bin = pg_bin
        self.data_dir = data_dir
        self.socket_dir = socket_dir
        self.log_file = log_file
        self.port = port
        self.reconcile_interval_ms = reconcile_interval_ms
        self.fresh = fresh
        self.started = False

    def start(self) -> PgRunner:
        self.socket_dir.mkdir(parents=True, exist_ok=True)
        os.chmod(self.socket_dir, 0o700)
        self.log_file.parent.mkdir(parents=True, exist_ok=True)

        if self.fresh and self.data_dir.exists():
            self.stop_if_running()
            shutil.rmtree(self.data_dir)

        if not (self.data_dir / "PG_VERSION").exists():
            self.data_dir.parent.mkdir(parents=True, exist_ok=True)
            subprocess.run(
                [
                    str(self.pg_bin / "initdb"),
                    "-D", str(self.data_dir),
                    "-U", "postgres",
                    "--auth-local=trust",
                    "--auth-host=reject",
                    "--encoding=UTF8",
                    "--locale=C",
                    "--data-checksums",
                ],
                check=True,
                capture_output=True,
                text=True,
            )
            conf = self.data_dir / "postgresql.conf"
            with conf.open("a", encoding="utf-8") as f:
                f.write(
                    f"\n# pg_lamina NYC 311 real-world reconciliation test config\n"
                    f"listen_addresses = ''\n"
                    f"unix_socket_directories = '{self.socket_dir}'\n"
                    f"port = {self.port}\n"
                    f"shared_preload_libraries = 'pg_lamina'\n"
                    f"lamina.reconcile_interval_ms = {self.reconcile_interval_ms}\n"
                    f"shared_buffers = '512MB'\n"
                    f"work_mem = '64MB'\n"
                    f"maintenance_work_mem = '256MB'\n"
                    f"max_parallel_workers_per_gather = 4\n"
                    f"max_worker_processes = 12\n"
                    f"max_connections = 64\n"
                    f"checkpoint_timeout = '15min'\n"
                    f"max_wal_size = '4GB'\n"
                    f"log_min_messages = warning\n"
                )

        if not self.is_running():
            subprocess.run(
                [
                    str(self.pg_bin / "pg_ctl"),
                    "-D", str(self.data_dir),
                    "-l", str(self.log_file),
                    "-w",
                    "start",
                ],
                check=True,
                capture_output=True,
                text=True,
            )
        self.started = True

        pg = PgRunner(self.pg_bin, str(self.socket_dir), self.port, database="postgres")
        exists = pg.query_scalar("SELECT 1 FROM pg_database WHERE datname = 'nyc311'")
        if exists != "1":
            pg.exec("CREATE DATABASE nyc311;")
        db = PgRunner(self.pg_bin, str(self.socket_dir), self.port, database="nyc311")
        db.exec("CREATE EXTENSION IF NOT EXISTS pg_lamina;")
        return db

    def is_running(self) -> bool:
        if not (self.data_dir / "PG_VERSION").exists():
            return False
        res = subprocess.run(
            [str(self.pg_bin / "pg_ctl"), "-D", str(self.data_dir), "status"],
            capture_output=True,
            text=True,
            check=False,
        )
        return res.returncode == 0

    def stop_if_running(self) -> None:
        if self.is_running():
            subprocess.run(
                [str(self.pg_bin / "pg_ctl"), "-D", str(self.data_dir), "-m", "fast", "-w", "stop"],
                capture_output=True,
                text=True,
                check=False,
            )


# ---------------------------------------------------------------------------
# NYC 311 Data Downloader & Normalizer (cached per-day .csv.gz)
# ---------------------------------------------------------------------------

def _parse_ts(val: str | None) -> str | None:
    if not val:
        return None
    s = val.strip()
    if not s:
        return None
    # SODA returns e.g. '2026-12-01T03:04:20.000'
    try:
        dt_val = dt.datetime.fromisoformat(s.replace("Z", ""))
        if dt_val.year < 2010 or dt_val.year > 2035:
            return None
        return dt_val.strftime("%Y-%m-%d %H:%M:%S")
    except ValueError:
        return None


def _parse_int(val: str | None) -> str | None:
    if not val:
        return None
    s = val.strip()
    if not s:
        return None
    try:
        return str(int(float(s)))
    except ValueError:
        return None


def _parse_float(val: str | None) -> str | None:
    if not val:
        return None
    s = val.strip()
    if not s:
        return None
    try:
        f = float(s)
        if not math.isfinite(f):
            return None
        return repr(f)
    except ValueError:
        return None


def _clean_text(val: str | None, *, required: bool = False, default: str = "UNKNOWN") -> str | None:
    if val is None:
        return default if required else None
    # Strip NUL bytes (PostgreSQL text rejects 0x00)
    s = val.replace("\x00", "").strip()
    if not s:
        return default if required else None
    return s


def download_day_csv(day: dt.date, cache_dir: Path, max_retries: int = 4) -> Path:
    cache_dir.mkdir(parents=True, exist_ok=True)
    out_path = cache_dir / f"{day.isoformat()}.csv.gz"
    if out_path.exists() and out_path.stat().st_size > 20:
        return out_path

    day_start = f"{day.isoformat()}T00:00:00.000"
    day_end = f"{(day + dt.timedelta(days=1)).isoformat()}T00:00:00.000"
    select_clause = ",".join(NYC311_COLUMNS)
    where_clause = f"created_date>='{day_start}' AND created_date<'{day_end}'"

    all_rows: list[list[str]] = []
    header: list[str] | None = None
    offset = 0
    page_size = 50000

    while True:
        params = urllib.parse.urlencode(
            {
                "$select": select_clause,
                "$where": where_clause,
                "$order": "created_date ASC, unique_key ASC",
                "$limit": str(page_size),
                "$offset": str(offset),
            }
        )
        url = f"{SODA_CSV_URL}?{params}"
        raw_text: str | None = None
        last_err: Exception | None = None
        for attempt in range(max_retries):
            try:
                req = urllib.request.Request(
                    url,
                    headers={
                        "User-Agent": "pg-lamina-nyc311-reconcile-test/1.0",
                        "Accept-Encoding": "gzip",
                    },
                )
                with urllib.request.urlopen(req, timeout=120) as resp:
                    payload = resp.read()
                    if resp.headers.get("Content-Encoding", "").lower() == "gzip":
                        payload = gzip.decompress(payload)
                    raw_text = payload.decode("utf-8", errors="replace")
                break
            except (urllib.error.URLError, http.client.HTTPException, TimeoutError, OSError) as exc:
                last_err = exc
                time.sleep(2.0 * (attempt + 1))
        if raw_text is None:
            raise RuntimeError(f"Failed downloading NYC 311 day {day}: {last_err}")

        reader = csv.reader(io.StringIO(raw_text))
        page_header = next(reader, None)
        if page_header is None:
            break
        if header is None:
            header = page_header
        page_rows = list(reader)
        all_rows.extend(page_rows)
        if len(page_rows) < page_size:
            break
        offset += page_size

    tmp_path = out_path.with_suffix(".tmp.gz")
    with gzip.open(tmp_path, "wt", encoding="utf-8", newline="") as gz:
        writer = csv.writer(gz)
        writer.writerow(header or NYC311_COLUMNS)
        writer.writerows(all_rows)
    tmp_path.replace(out_path)
    return out_path


def download_date_range(
    start_date: dt.date,
    total_days: int,
    cache_dir: Path,
    workers: int = 6,
) -> list[tuple[dt.date, Path]]:
    days = [start_date + dt.timedelta(days=i) for i in range(total_days)]
    missing = [d for d in days if not (cache_dir / f"{d.isoformat()}.csv.gz").exists()]
    if missing:
        log(
            f"Downloading {len(missing)}/{len(days)} days of NYC 311 data "
            f"({days[0]} .. {days[-1]}) with {workers} workers -> {cache_dir}"
        )
        t0 = time.perf_counter()
        done = 0
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futs = {pool.submit(download_day_csv, d, cache_dir): d for d in missing}
            for fut in as_completed(futs):
                d = futs[fut]
                path = fut.result()
                done += 1
                if done % 10 == 0 or done == len(missing):
                    log(
                        f"  downloaded {done}/{len(missing)} days "
                        f"(latest {d}, {path.stat().st_size / 1024:.0f} KiB gz, "
                        f"{time.perf_counter() - t0:.1f}s elapsed)"
                    )
    else:
        log(f"All {len(days)} days ({days[0]} .. {days[-1]}) already cached in {cache_dir}")
    return [(d, cache_dir / f"{d.isoformat()}.csv.gz") for d in days]


def load_normalized_day(path: Path) -> list[dict[str, str | None]]:
    rows: list[dict[str, str | None]] = []
    with gzip.open(path, "rt", encoding="utf-8", newline="") as gz:
        reader = csv.DictReader(gz)
        for raw in reader:
            uk = _parse_int(raw.get("unique_key"))
            created = _parse_ts(raw.get("created_date"))
            if uk is None or created is None:
                continue
            closed = _parse_ts(raw.get("closed_date"))
            if closed is not None and closed < created:
                # Real NYC 311 occasionally contains closed_date < created_date anomalies;
                # normalize them to NULL so chronological replay stays causally sound.
                closed = None
            res_upd = _parse_ts(raw.get("resolution_action_updated_date"))
            if res_upd is not None and res_upd < created:
                res_upd = None
            rows.append(
                {
                    "unique_key": uk,
                    "created_date": created,
                    "closed_date": closed,
                    "agency": _clean_text(raw.get("agency"), required=True),
                    "agency_name": _clean_text(raw.get("agency_name")),
                    "complaint_type": _clean_text(raw.get("complaint_type"), required=True),
                    "descriptor": _clean_text(raw.get("descriptor")),
                    "location_type": _clean_text(raw.get("location_type")),
                    "incident_zip": _clean_text(raw.get("incident_zip")),
                    "incident_address": _clean_text(raw.get("incident_address")),
                    "street_name": _clean_text(raw.get("street_name")),
                    "city": _clean_text(raw.get("city")),
                    "status": _clean_text(raw.get("status"), required=True, default="Open"),
                    "resolution_description": _clean_text(raw.get("resolution_description")),
                    "resolution_action_updated_date": res_upd,
                    "community_board": _clean_text(raw.get("community_board")),
                    "council_district": _parse_int(raw.get("council_district")),
                    "police_precinct": _clean_text(raw.get("police_precinct")),
                    "borough": _clean_text(raw.get("borough")),
                    "open_data_channel_type": _clean_text(raw.get("open_data_channel_type")),
                    "latitude": _parse_float(raw.get("latitude")),
                    "longitude": _parse_float(raw.get("longitude")),
                }
            )
    return rows


def rows_to_pg_csv(rows: list[dict[str, str | None]], columns: list[str]) -> str:
    """Format rows as PostgreSQL COPY CSV where empty unquoted is NULL and strings are quoted."""
    buf = io.StringIO()
    # We use QUOTE_NONNUMERIC-like control via custom writer: empty field = NULL,
    # non-NULL string fields quoted if needed, and we pass FORCE_NULL or explicit \N.
    # Actually PostgreSQL COPY CSV with NULL '\\N' distinguishes empty string vs NULL cleanly!
    writer = csv.writer(buf, lineterminator="\n")
    for r in rows:
        writer.writerow([r"\N" if r.get(c) is None else r[c] for c in columns])
    return buf.getvalue()


# ---------------------------------------------------------------------------
# Reconciliation helpers & Consistency Oracle
# ---------------------------------------------------------------------------

def get_sync_state(db: PgRunner, table_name: str = "nyc311") -> dict[str, Any]:
    rows = db.query_json_rows(
        f"""
        SELECT
            t.id AS table_id,
            t.row_count AS lamina_row_count,
            s.pending_inserts,
            s.needs_rebuild,
            s.next_part_id,
            s.last_error,
            s.dirty_since,
            s.last_reconciled_at,
            (SELECT count(*) FROM lamina.parts p WHERE p.table_id = t.id) AS part_count,
            (SELECT COALESCE(sum(byte_size), 0) FROM lamina.parts p WHERE p.table_id = t.id) AS lamina_bytes,
            (SELECT COALESCE(sum(granule_count), 0) FROM lamina.parts p WHERE p.table_id = t.id) AS granule_count
        FROM lamina.tables t
        JOIN lamina.sync_state s ON s.table_id = t.id
        WHERE t.name = '{table_name}'
        """
    )
    if not rows:
        raise RuntimeError(f"lamina table '{table_name}' not found in catalog")
    return rows[0]


def wait_for_bg_reconcile(
    db: PgRunner,
    table_name: str = "nyc311",
    *,
    timeout_s: float = 120.0,
    poll_s: float = 0.2,
) -> tuple[float, dict[str, Any]]:
    t0 = time.perf_counter()
    deadline = t0 + timeout_s
    last_state: dict[str, Any] = {}
    while True:
        state = get_sync_state(db, table_name)
        last_state = state
        if state.get("last_error"):
            raise RuntimeError(
                f"Background reconciler reported last_error on '{table_name}': {state['last_error']}"
            )
        if int(state["pending_inserts"]) == 0 and not bool(state["needs_rebuild"]):
            return time.perf_counter() - t0, state
        if time.perf_counter() >= deadline:
            raise TimeoutError(
                f"Timed out after {timeout_s}s waiting for bgworker reconcile on '{table_name}'. "
                f"Last state: {last_state}"
            )
        time.sleep(poll_s)


def _norm_val(v: Any) -> Any:
    if v is None:
        return None
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        return float(v)
    if isinstance(v, str):
        # Try normalizing numeric strings that PG/Lamina jsonb might format differently
        try:
            if "." in v or "e" in v.lower():
                return float(v)
            return int(v)
        except ValueError:
            return v
    return v


def compare_result_sets(
    name: str,
    pg_rows: list[dict[str, Any]],
    lam_rows: list[dict[str, Any]],
    *,
    float_tol: float = 1e-4,
) -> None:
    if len(pg_rows) != len(lam_rows):
        raise AssertionError(
            f"[ORACLE MISMATCH: {name}] row count differs: PG={len(pg_rows)} vs Lamina={len(lam_rows)}\n"
            f"  PG sample: {pg_rows[:3]}\n  Lamina sample: {lam_rows[:3]}"
        )
    for idx, (pr, lr) in enumerate(zip(pg_rows, lam_rows)):
        pkeys = sorted(pr.keys())
        lkeys = sorted(lr.keys())
        if pkeys != lkeys:
            raise AssertionError(
                f"[ORACLE MISMATCH: {name}] row {idx} columns differ: PG={pkeys} vs Lamina={lkeys}"
            )
        for k in pkeys:
            pv = _norm_val(pr[k])
            lv = _norm_val(lr[k])
            if pv is None and lv is None:
                continue
            if isinstance(pv, (int, float)) and isinstance(lv, (int, float)):
                scale = max(1.0, abs(float(pv)), abs(float(lv)))
                if abs(float(pv) - float(lv)) > float_tol * scale:
                    raise AssertionError(
                        f"[ORACLE MISMATCH: {name}] row {idx} col '{k}': PG={pr[k]!r} vs Lamina={lr[k]!r}"
                    )
            elif str(pv) != str(lv):
                raise AssertionError(
                    f"[ORACLE MISMATCH: {name}] row {idx} col '{k}': PG={pr[k]!r} vs Lamina={lr[k]!r}"
                )


def run_oracle_checks(
    db: PgRunner,
    label: str,
    *,
    month_start: str,
    month_end: str,
) -> dict[str, Any]:
    """Verify exact equivalence between PostgreSQL heap and pg_lamina across diverse OLAP queries."""
    checks: list[tuple[str, str, str, str]] = [
        (
            "global_kpis",
            """
            SELECT
                count(*) AS total_rows,
                count(closed_date) AS closed_rows,
                count(latitude) AS geo_rows,
                COALESCE(sum(council_district::bigint), 0) AS sum_district,
                min(unique_key) AS min_uk,
                max(unique_key) AS max_uk
            FROM public.nyc311_requests
            """,
            """
            SELECT
                count(*) AS total_rows,
                count(closed_date) AS closed_rows,
                count(latitude) AS geo_rows,
                COALESCE(sum(council_district), 0) AS sum_district,
                min(unique_key) AS min_uk,
                max(unique_key) AS max_uk
            FROM nyc311
            """,
            "postgres",
        ),
        (
            "borough_status_rollup",
            """
            SELECT
                COALESCE(borough, '<NULL>') AS borough,
                status,
                count(*) AS cnt,
                count(closed_date) AS closed_cnt
            FROM public.nyc311_requests
            GROUP BY COALESCE(borough, '<NULL>'), status
            ORDER BY cnt DESC, borough ASC, status ASC
            LIMIT 25
            """,
            """
            SELECT
                COALESCE(borough, '<NULL>') AS borough,
                status,
                count(*) AS cnt,
                count(closed_date) AS closed_cnt
            FROM nyc311
            GROUP BY COALESCE(borough, '<NULL>'), status
            ORDER BY cnt DESC, borough ASC, status ASC
            LIMIT 25
            """,
            "postgres",
        ),
        (
            "top_complaints",
            """
            SELECT
                complaint_type,
                count(*) AS cnt
            FROM public.nyc311_requests
            GROUP BY complaint_type
            ORDER BY cnt DESC, complaint_type ASC
            LIMIT 15
            """,
            """
            SELECT
                complaint_type,
                count(*) AS cnt
            FROM nyc311
            GROUP BY complaint_type
            ORDER BY cnt DESC, complaint_type ASC
            LIMIT 15
            """,
            "postgres",
        ),
        (
            "partition_range_agency",
            f"""
            SELECT
                agency,
                count(*) AS cnt,
                count(*) FILTER (WHERE status = 'Closed') AS closed_cnt
            FROM public.nyc311_requests
            WHERE created_date >= '{month_start}' AND created_date < '{month_end}'
            GROUP BY agency
            ORDER BY cnt DESC, agency ASC
            LIMIT 15
            """,
            f"""
            SELECT
                agency,
                count() AS cnt,
                countIf(status = 'Closed') AS closed_cnt
            FROM nyc311
            WHERE created_date >= '{month_start}' AND created_date < '{month_end}'
            GROUP BY agency
            ORDER BY cnt DESC, agency ASC
            LIMIT 15
            """,
            "clickhouse",
        ),
        (
            "trigram_substring_resolution",
            """
            SELECT
                agency,
                count(*) AS cnt
            FROM public.nyc311_requests
            WHERE resolution_description LIKE '%Police Department%'
            GROUP BY agency
            ORDER BY cnt DESC, agency ASC
            LIMIT 10
            """,
            """
            SELECT
                agency,
                count(*) AS cnt
            FROM nyc311
            WHERE resolution_description LIKE '%Police Department%'
            GROUP BY agency
            ORDER BY cnt DESC, agency ASC
            LIMIT 10
            """,
            "postgres",
        ),
        (
            "geo_bbox_float_zonemap",
            """
            SELECT
                borough,
                count(*) AS cnt,
                round(avg(latitude)::numeric, 4)::double precision AS avg_lat,
                round(avg(longitude)::numeric, 4)::double precision AS avg_lon
            FROM public.nyc311_requests
            WHERE latitude >= 40.70 AND latitude <= 40.80
              AND longitude >= -74.02 AND longitude <= -73.92
              AND borough IS NOT NULL
            GROUP BY borough
            ORDER BY cnt DESC, borough ASC
            """,
            """
            SELECT
                borough,
                count(*) AS cnt,
                avg(latitude) AS avg_lat,
                avg(longitude) AS avg_lon
            FROM nyc311
            WHERE latitude >= 40.70 AND latitude <= 40.80
              AND longitude >= -74.02 AND longitude <= -73.92
              AND borough IS NOT NULL
            GROUP BY borough
            ORDER BY cnt DESC, borough ASC
            """,
            "postgres",
        ),
    ]

    for qname, pg_sql, lam_sql, dialect in checks:
        pg_rows = db.query_json_rows(pg_sql)
        lam_rows = db.lamina_query(lam_sql, dialect=dialect)
        # Float tol 5e-4 accommodates round(..., 4) vs raw double precision in geo_bbox
        tol = 5e-4 if qname == "geo_bbox_float_zonemap" else 1e-6
        compare_result_sets(f"{label}/{qname}", pg_rows, lam_rows, float_tol=tol)

    # Also verify typed Foreign Table matches heap count exactly
    heap_cnt = int(db.query_scalar("SELECT count(*) FROM public.nyc311_requests"))
    fdw_cnt = int(db.query_scalar("SELECT count(*) FROM public.nyc311_fdw"))
    if heap_cnt != fdw_cnt:
        raise AssertionError(
            f"[ORACLE MISMATCH: {label}/fdw_count] PG heap={heap_cnt} vs nyc311_fdw={fdw_cnt}"
        )

    return {"label": label, "checks_passed": len(checks) + 1, "row_count": heap_cnt}


# ---------------------------------------------------------------------------
# Analytical Benchmark Suite (PG Heap vs pg_lamina)
# ---------------------------------------------------------------------------

def run_olap_benchmark(
    db: PgRunner,
    *,
    month_start: str,
    month_end: str,
    runs: int = 3,
) -> list[dict[str, Any]]:
    queries: list[tuple[str, str, str, str]] = [
        (
            "Q1 Global KPIs",
            """
            SELECT count(*) AS n, count(closed_date) AS closed_n,
                   sum(council_district::bigint) AS sum_dist,
                   min(created_date) AS min_ts, max(created_date) AS max_ts
            FROM public.nyc311_requests
            """,
            """
            SELECT count() AS n, count(closed_date) AS closed_n,
                   sum(council_district) AS sum_dist,
                   min(created_date) AS min_ts, max(created_date) AS max_ts
            FROM nyc311
            """,
            "clickhouse",
        ),
        (
            "Q2 Borough x Agency x Status Rollup (Projection)",
            """
            SELECT borough, agency, status, count(*) AS cnt, count(closed_date) AS closed_cnt
            FROM public.nyc311_requests
            GROUP BY borough, agency, status
            ORDER BY cnt DESC
            LIMIT 25
            """,
            """
            SELECT borough, agency, status, count(*) AS cnt, count(closed_date) AS closed_cnt
            FROM nyc311
            GROUP BY borough, agency, status
            ORDER BY cnt DESC
            LIMIT 25
            """,
            "postgres",
        ),
        (
            "Q3 Top 15 Complaint Types",
            """
            SELECT complaint_type, count(*) AS cnt
            FROM public.nyc311_requests
            GROUP BY complaint_type
            ORDER BY cnt DESC
            LIMIT 15
            """,
            """
            SELECT complaint_type, count() AS cnt
            FROM nyc311
            GROUP BY complaint_type
            ORDER BY cnt DESC
            LIMIT 15
            """,
            "clickhouse",
        ),
        (
            "Q4 Partition-Pruned Monthly Agency Breakdown",
            f"""
            SELECT agency, count(*) AS cnt,
                   count(*) FILTER (WHERE status = 'Closed') AS closed_cnt
            FROM public.nyc311_requests
            WHERE created_date >= '{month_start}' AND created_date < '{month_end}'
            GROUP BY agency
            ORDER BY cnt DESC
            """,
            f"""
            SELECT agency, count() AS cnt, countIf(status = 'Closed') AS closed_cnt
            FROM nyc311
            WHERE created_date >= '{month_start}' AND created_date < '{month_end}'
            GROUP BY agency
            ORDER BY cnt DESC
            """,
            "clickhouse",
        ),
        (
            "Q5 Daily Trend + Closure Rate (ClickHouse)",
            """
            SELECT date_trunc('day', created_date) AS day,
                   count(*) AS total,
                   count(*) FILTER (WHERE status = 'Closed') AS closed
            FROM public.nyc311_requests
            GROUP BY 1
            ORDER BY 1 ASC
            """,
            """
            SELECT toStartOfDay(created_date) AS day,
                   count() AS total,
                   countIf(status = 'Closed') AS closed
            FROM nyc311
            GROUP BY day
            ORDER BY day ASC
            """,
            "clickhouse",
        ),
        (
            "Q6 Substring Search (Trigram Bloom Filter)",
            """
            SELECT agency, complaint_type, count(*) AS cnt
            FROM public.nyc311_requests
            WHERE resolution_description LIKE '%Police Department%'
            GROUP BY agency, complaint_type
            ORDER BY cnt DESC
            LIMIT 15
            """,
            """
            SELECT agency, complaint_type, count() AS cnt
            FROM nyc311
            WHERE resolution_description LIKE '%Police Department%'
            GROUP BY agency, complaint_type
            ORDER BY cnt DESC
            LIMIT 15
            """,
            "clickhouse",
        ),
        (
            "Q7 Geo Bounding Box (Float64 Zone Map)",
            """
            SELECT borough, complaint_type, count(*) AS cnt,
                   avg(latitude) AS avg_lat, avg(longitude) AS avg_lon
            FROM public.nyc311_requests
            WHERE latitude >= 40.70 AND latitude <= 40.80
              AND longitude >= -74.02 AND longitude <= -73.92
            GROUP BY borough, complaint_type
            ORDER BY cnt DESC
            LIMIT 15
            """,
            """
            SELECT borough, complaint_type, count() AS cnt,
                   avg(latitude) AS avg_lat, avg(longitude) AS avg_lon
            FROM nyc311
            WHERE latitude >= 40.70 AND latitude <= 40.80
              AND longitude >= -74.02 AND longitude <= -73.92
            GROUP BY borough, complaint_type
            ORDER BY cnt DESC
            LIMIT 15
            """,
            "clickhouse",
        ),
        (
            "Q8 High-Cardinality Zip x Complaint Top-20",
            """
            SELECT incident_zip, complaint_type, count(*) AS cnt
            FROM public.nyc311_requests
            WHERE incident_zip IS NOT NULL
            GROUP BY incident_zip, complaint_type
            ORDER BY cnt DESC
            LIMIT 20
            """,
            """
            SELECT incident_zip, complaint_type, count() AS cnt
            FROM nyc311
            WHERE incident_zip IS NOT NULL
            GROUP BY incident_zip, complaint_type
            ORDER BY cnt DESC
            LIMIT 20
            """,
            "clickhouse",
        ),
        (
            "Q9 Window Function: Top-3 Complaints per Borough",
            """
            WITH agg AS (
                SELECT borough, complaint_type, count(*) AS cnt
                FROM public.nyc311_requests
                WHERE borough IS NOT NULL
                GROUP BY borough, complaint_type
            ), ranked AS (
                SELECT borough, complaint_type, cnt,
                       row_number() OVER (PARTITION BY borough ORDER BY cnt DESC, complaint_type ASC) AS rn
                FROM agg
            )
            SELECT borough, complaint_type, cnt, rn
            FROM ranked
            WHERE rn <= 3
            ORDER BY borough ASC, rn ASC
            """,
            """
            WITH agg AS (
                SELECT borough, complaint_type, count() AS cnt
                FROM nyc311
                WHERE borough IS NOT NULL
                GROUP BY borough, complaint_type
            ), ranked AS (
                SELECT borough, complaint_type, cnt,
                       row_number() OVER (PARTITION BY borough ORDER BY cnt DESC, complaint_type ASC) AS rn
                FROM agg
            )
            SELECT borough, complaint_type, cnt, rn
            FROM ranked
            WHERE rn <= 3
            ORDER BY borough ASC, rn ASC
            """,
            "clickhouse",
        ),
        (
            "Q10 Hybrid FDW Join (nyc311_fdw JOIN pg heap dim)",
            """
            SELECT m.domain, count(*) AS cnt
            FROM public.nyc311_requests r
            JOIN public.nyc_agency_meta m ON m.agency = r.agency
            GROUP BY m.domain
            ORDER BY cnt DESC
            """,
            # Special marker: executed directly via PostgreSQL FDW
            "FDW::"
            """
            SELECT m.domain, count(*) AS cnt
            FROM public.nyc311_fdw r
            JOIN public.nyc_agency_meta m ON m.agency = r.agency
            GROUP BY m.domain
            ORDER BY cnt DESC
            """,
            "fdw",
        ),
    ]

    results: list[dict[str, Any]] = []
    for qname, pg_sql, lam_sql, dialect in queries:
        pg_times: list[float] = []
        lam_times: list[float] = []
        prof: dict[str, Any] = {}
        explain_summary = ""

        for _ in range(runs):
            t0 = time.perf_counter()
            db.query_json_rows(pg_sql)
            pg_times.append((time.perf_counter() - t0) * 1000.0)

        if dialect == "fdw":
            fdw_sql = lam_sql.removeprefix("FDW::")
            for _ in range(runs):
                t0 = time.perf_counter()
                db.query_json_rows(fdw_sql)
                lam_times.append((time.perf_counter() - t0) * 1000.0)
            explain_summary = "FDW scan"
        else:
            for _ in range(runs):
                t0 = time.perf_counter()
                db.lamina_query(lam_sql, dialect=dialect)
                lam_times.append((time.perf_counter() - t0) * 1000.0)
            prof = db.lamina_profile(lam_sql, dialect=dialect)
            exp = db.lamina_explain(lam_sql, dialect=dialect)
            interesting = [
                ln.strip()
                for ln in exp
                if any(
                    k in ln
                    for k in (
                        "Execution Path:",
                        "Projection Used:",
                        "Partitions:",
                        "Granules:",
                    )
                )
            ]
            explain_summary = " | ".join(interesting[:3])

        pg_med = sorted(pg_times)[len(pg_times) // 2]
        lam_med = sorted(lam_times)[len(lam_times) // 2]
        speedup = pg_med / lam_med if lam_med > 0 else 0.0
        results.append(
            {
                "query": qname,
                "pg_ms": round(pg_med, 2),
                "lamina_ms": round(lam_med, 2),
                "speedup": round(speedup, 2),
                "execution_mode": prof.get("execution_mode", "fdw" if dialect == "fdw" else "unknown"),
                "projection_used": prof.get("projection_used"),
                "explain": explain_summary,
            }
        )
    return results


# ---------------------------------------------------------------------------
# Concurrent OLAP Reader Thread (runs during OLTP writes + bg reconciliation)
# ---------------------------------------------------------------------------

@dataclass
class ConcurrentReaderStats:
    queries_ok: int = 0
    fdw_queries_ok: int = 0
    errors: list[str] = field(default_factory=list)
    observed_counts: list[int] = field(default_factory=list)


def start_concurrent_readers(
    db: PgRunner,
    stop_event: threading.Event,
    n_threads: int = 3,
) -> tuple[list[threading.Thread], ConcurrentReaderStats]:
    stats = ConcurrentReaderStats()
    lock = threading.Lock()

    def worker(tid: int) -> None:
        local_db = PgRunner(db.pg_bin, db.host, db.port, db.user, db.database)
        i = 0
        while not stop_event.is_set():
            i += 1
            try:
                if (i + tid) % 4 == 0:
                    rows = local_db.query_json_rows(
                        "SELECT count(*) AS cnt FROM public.nyc311_fdw"
                    )
                    cnt = int(rows[0]["cnt"])
                    with lock:
                        stats.fdw_queries_ok += 1
                        stats.observed_counts.append(cnt)
                elif (i + tid) % 4 == 1:
                    rows = local_db.lamina_query(
                        "SELECT count() AS cnt, countIf(status = 'Closed') AS cl FROM nyc311",
                        dialect="clickhouse",
                    )
                    cnt = int(rows[0]["cnt"])
                    cl = int(rows[0]["cl"])
                    if cl < 0 or cl > cnt:
                        raise AssertionError(f"Impossible snapshot: closed={cl} > total={cnt}")
                    with lock:
                        stats.queries_ok += 1
                        stats.observed_counts.append(cnt)
                elif (i + tid) % 4 == 2:
                    local_db.lamina_query(
                        "SELECT borough, count() AS cnt FROM nyc311 GROUP BY borough ORDER BY cnt DESC LIMIT 10",
                        dialect="clickhouse",
                    )
                    with lock:
                        stats.queries_ok += 1
                else:
                    local_db.lamina_query(
                        "SELECT agency, count() AS cnt FROM nyc311 "
                        "WHERE resolution_description LIKE '%Department%' GROUP BY agency ORDER BY cnt DESC LIMIT 5",
                        dialect="clickhouse",
                    )
                    with lock:
                        stats.queries_ok += 1
            except Exception as exc:  # noqa: BLE001
                with lock:
                    stats.errors.append(f"thread-{tid} iter-{i}: {exc}")
            time.sleep(0.05)

    threads = [threading.Thread(target=worker, args=(t,), daemon=True) for t in range(n_threads)]
    for t in threads:
        t.start()
    return threads, stats


# ---------------------------------------------------------------------------
# Main Replay Orchestrator
# ---------------------------------------------------------------------------

def run_replay_suite(args: argparse.Namespace) -> dict[str, Any]:
    pg_bin = resolve_pg_bin(args.pg_major)
    start_date = dt.date.fromisoformat(args.start_date)
    total_days = args.seed_days + args.replay_days
    replay_start = start_date + dt.timedelta(days=args.seed_days)
    replay_end = replay_start + dt.timedelta(days=args.replay_days)

    cache_dir = Path(args.cache_dir)
    day_files = download_date_range(start_date, total_days, cache_dir, workers=args.download_workers)

    # Load and partition all rows chronologically into:
    #  - seed_rows: created before replay_start (with point-in-time state as of replay_start)
    #  - inserts_by_day[D]: created on replay day D (with point-in-time state as of end-of-day D)
    #  - updates_by_day[D]: existing rows whose real closed_date or resolution_action_updated_date
    #                       falls on replay day D (after their creation day)
    log(
        f"Building authentic chronological OLTP timeline: "
        f"seed={start_date}..{replay_start - dt.timedelta(days=1)} ({args.seed_days}d), "
        f"replay={replay_start}..{replay_end - dt.timedelta(days=1)} ({args.replay_days}d)"
    )
    t_prep = time.perf_counter()

    seed_rows: list[dict[str, str | None]] = []
    inserts_by_day: dict[dt.date, list[dict[str, str | None]]] = {
        replay_start + dt.timedelta(days=i): [] for i in range(args.replay_days)
    }
    updates_by_day: dict[dt.date, list[dict[str, str | None]]] = {
        replay_start + dt.timedelta(days=i): [] for i in range(args.replay_days)
    }
    seen_keys: set[str] = set()
    replay_start_str = f"{replay_start.isoformat()} 00:00:00"

    for day, path in day_files:
        day_rows = load_normalized_day(path)
        for r in day_rows:
            uk = r["unique_key"]
            assert uk is not None
            if uk in seen_keys:
                continue
            seen_keys.add(uk)

            closed = r["closed_date"]
            res_upd = r["resolution_action_updated_date"]
            closed_day = dt.date.fromisoformat(closed[:10]) if closed else None
            upd_day = dt.date.fromisoformat(res_upd[:10]) if res_upd else None

            if day < replay_start:
                # Point-in-time snapshot as of replay_start 00:00:00
                if closed is not None and closed >= replay_start_str:
                    seed_row = dict(r)
                    seed_row["status"] = "Open"
                    seed_row["closed_date"] = None
                    seed_row["resolution_description"] = None
                    seed_row["resolution_action_updated_date"] = None
                    seed_rows.append(seed_row)
                    if closed_day is not None and closed_day in updates_by_day:
                        updates_by_day[closed_day].append(
                            {
                                "unique_key": uk,
                                "status": r["status"],
                                "closed_date": closed,
                                "resolution_action_updated_date": res_upd or closed,
                                "resolution_description": r["resolution_description"],
                            }
                        )
                elif (
                    closed is None
                    and upd_day is not None
                    and upd_day in updates_by_day
                ):
                    seed_row = dict(r)
                    seed_row["status"] = "Open"
                    seed_row["resolution_description"] = None
                    seed_row["resolution_action_updated_date"] = None
                    seed_rows.append(seed_row)
                    updates_by_day[upd_day].append(
                        {
                            "unique_key": uk,
                            "status": r["status"],
                            "closed_date": None,
                            "resolution_action_updated_date": res_upd,
                            "resolution_description": r["resolution_description"],
                        }
                    )
                else:
                    seed_rows.append(r)
            else:
                # Replay day D: insert as of end-of-day D
                eod_str = f"{(day + dt.timedelta(days=1)).isoformat()} 00:00:00"
                if closed is not None and closed >= eod_str:
                    ins_row = dict(r)
                    ins_row["status"] = "Open"
                    ins_row["closed_date"] = None
                    ins_row["resolution_description"] = None
                    ins_row["resolution_action_updated_date"] = None
                    inserts_by_day[day].append(ins_row)
                    if closed_day is not None and closed_day in updates_by_day:
                        updates_by_day[closed_day].append(
                            {
                                "unique_key": uk,
                                "status": r["status"],
                                "closed_date": closed,
                                "resolution_action_updated_date": res_upd or closed,
                                "resolution_description": r["resolution_description"],
                            }
                        )
                elif closed is None and upd_day is not None and upd_day > day and upd_day in updates_by_day:
                    ins_row = dict(r)
                    ins_row["status"] = "Open"
                    ins_row["resolution_description"] = None
                    ins_row["resolution_action_updated_date"] = None
                    inserts_by_day[day].append(ins_row)
                    updates_by_day[upd_day].append(
                        {
                            "unique_key": uk,
                            "status": r["status"],
                            "closed_date": None,
                            "resolution_action_updated_date": res_upd,
                            "resolution_description": r["resolution_description"],
                        }
                    )
                else:
                    inserts_by_day[day].append(r)

    total_replay_inserts = sum(len(v) for v in inserts_by_day.values())
    total_replay_updates = sum(len(v) for v in updates_by_day.values())
    log(
        f"Prepared timeline in {time.perf_counter() - t_prep:.1f}s: "
        f"seed={len(seed_rows):,} rows, "
        f"replay_inserts={total_replay_inserts:,}, "
        f"replay_updates={total_replay_updates:,}"
    )

    # Start isolated PostgreSQL cluster with pg_lamina preloaded
    data_dir = Path(args.pgdata)
    socket_dir = Path(f"/tmp/pgl_nyc311_{os.getpid()}")
    log_file = REPO_ROOT / ".local" / "nyc311_postgres.log"
    cluster = IsolatedPgCluster(
        pg_bin=pg_bin,
        data_dir=data_dir,
        socket_dir=socket_dir,
        log_file=log_file,
        port=args.port,
        reconcile_interval_ms=args.reconcile_interval_ms,
        fresh=True,
    )

    report: dict[str, Any] = {
        "config": {
            "start_date": args.start_date,
            "seed_days": args.seed_days,
            "replay_days": args.replay_days,
            "reconcile_interval_ms": args.reconcile_interval_ms,
        },
        "seed_rows": len(seed_rows),
        "total_replay_inserts": total_replay_inserts,
        "total_replay_updates": total_replay_updates,
        "days": [],
        "special_events": [],
    }

    try:
        db = cluster.start()
        ext_ver = db.query_scalar(
            "SELECT extversion FROM pg_extension WHERE extname = 'pg_lamina'"
        )
        pg_ver = db.query_scalar("SELECT version()")
        log(f"Started isolated PG cluster: {pg_ver.split(',')[0]} | pg_lamina {ext_ver}")
        report["pg_version"] = pg_ver
        report["pg_lamina_version"] = ext_ver

        # Verify background reconciler worker is alive
        bg_workers = db.query_json_rows(
            "SELECT backend_type, pid FROM pg_stat_activity WHERE backend_type LIKE '%lamina%'"
        )
        log(f"Active pg_lamina background workers: {bg_workers}")
        report["bg_workers"] = bg_workers

        # 1. Create OLTP schema and seed historical data via COPY
        db.exec_script(DDL_SOURCE_TABLE)
        t0 = time.perf_counter()
        # Load in chunks of 50k rows to keep memory modest
        chunk_size = 50000
        copy_sql = (
            f"COPY public.nyc311_requests ({', '.join(NYC311_COLUMNS)}) "
            "FROM STDIN WITH (FORMAT csv, NULL '\\N')"
        )
        for i in range(0, len(seed_rows), chunk_size):
            db.copy_csv(copy_sql, rows_to_pg_csv(seed_rows[i : i + chunk_size], NYC311_COLUMNS))
        db.exec("ANALYZE public.nyc311_requests;")
        seed_load_s = time.perf_counter() - t0
        log(f"Seeded {len(seed_rows):,} rows into public.nyc311_requests in {seed_load_s:.2f}s")
        report["seed_load_s"] = round(seed_load_s, 3)

        # 2. Convert to pg_lamina (sorted + monthly partitioned + FDW + rollup projection)
        t0 = time.perf_counter()
        conv_rows = int(
            db.query_scalar(
                "SELECT lamina.convert_table_sorted("
                "'public.nyc311_requests', 'nyc311', ARRAY['created_date', 'unique_key'])"
            )
        )
        conv_s = time.perf_counter() - t0
        log(f"Converted to lamina 'nyc311' ({conv_rows:,} rows, sorted) in {conv_s:.2f}s")

        t0 = time.perf_counter()
        db.exec("SELECT lamina.set_partition_by('nyc311', 'toYYYYMM(created_date)');")
        part_s = time.perf_counter() - t0
        partitions = db.query_json_rows("SELECT * FROM lamina.list_partitions('nyc311') ORDER BY partition_key")
        log(f"Partitioned 'nyc311' by toYYYYMM(created_date) in {part_s:.2f}s -> {len(partitions)} partitions: {partitions}")

        db.exec("SELECT lamina.create_foreign_table('nyc311', 'nyc311_fdw');")
        t0 = time.perf_counter()
        db.exec(
            """
            SELECT lamina.create_projection(
                'nyc311',
                'rollup_borough_agency_status',
                'SELECT borough, agency, status, count(*) AS cnt, count(closed_date) AS closed_cnt FROM nyc311 GROUP BY borough, agency, status'
            );
            """
        )
        proj_s = time.perf_counter() - t0
        log(f"Created FDW 'public.nyc311_fdw' and rollup projection in {proj_s:.2f}s")

        report["convert_s"] = round(conv_s, 3)
        report["partition_s"] = round(part_s, 3)
        report["projection_create_s"] = round(proj_s, 3)
        report["initial_partitions"] = partitions

        # Month window for partition-pruning oracle/benchmark (use second month of seed)
        probe_month_start = (start_date.replace(day=1) + dt.timedelta(days=32)).replace(day=1)
        probe_month_end = (probe_month_start + dt.timedelta(days=32)).replace(day=1)
        m_start_str = f"{probe_month_start.isoformat()} 00:00:00"
        m_end_str = f"{probe_month_end.isoformat()} 00:00:00"

        # Verify initial seed oracle
        run_oracle_checks(db, "post_seed", month_start=m_start_str, month_end=m_end_str)
        log("Post-seed Heap vs. Lamina consistency oracle PASSED (7/7 checks)")

        # 3. Day-by-Day Real-World OLTP Reconciliation Replay
        for day_idx in range(args.replay_days):
            day = replay_start + dt.timedelta(days=day_idx)
            day_num = day_idx + 1
            day_ins = inserts_by_day[day]
            day_upd = updates_by_day[day]
            day_stat: dict[str, Any] = {
                "day_num": day_num,
                "date": day.isoformat(),
                "inserts": len(day_ins),
                "updates": len(day_upd),
                "deletes": 0,
            }

            # Optional concurrent OLAP readers on Day 11 (or penultimate day if shorter run)
            concurrent_day = min(11, max(3, args.replay_days - 2))
            stop_readers = threading.Event()
            reader_threads: list[threading.Thread] = []
            reader_stats: ConcurrentReaderStats | None = None
            if day_num == concurrent_day:
                log(f"Day {day_num} ({day}): Starting 3 concurrent OLAP reader threads during live OLTP writes + bg reconciliation...")
                reader_threads, reader_stats = start_concurrent_readers(db, stop_readers, n_threads=3)

            try:
                # Phase A: Daily INSERT batch (mix of COPY + individual point INSERTs)
                state_before = get_sync_state(db)
                t0 = time.perf_counter()
                if day_ins:
                    # Insert first 5 rows via individual point INSERT statements (classic OLTP)
                    point_rows = day_ins[:5]
                    bulk_rows = day_ins[5:]
                    for pr in point_rows:
                        vals = []
                        for c in NYC311_COLUMNS:
                            v = pr[c]
                            if v is None:
                                vals.append("NULL")
                            elif c in ("unique_key", "council_district", "latitude", "longitude"):
                                vals.append(v)
                            else:
                                escaped = v.replace("'", "''")
                                vals.append(f"'{escaped}'")
                        db.exec(
                            f"INSERT INTO public.nyc311_requests ({', '.join(NYC311_COLUMNS)}) "
                            f"VALUES ({', '.join(vals)}) ON CONFLICT (unique_key) DO NOTHING;"
                        )
                    if bulk_rows:
                        db.copy_csv(copy_sql, rows_to_pg_csv(bulk_rows, NYC311_COLUMNS))
                ins_write_s = time.perf_counter() - t0

                # Wait for background worker auto-flush (incremental delta path)
                ins_rec_s, state_after_ins = wait_for_bg_reconcile(db)
                day_stat["insert_write_s"] = round(ins_write_s, 3)
                day_stat["insert_bg_reconcile_s"] = round(ins_rec_s, 3)
                day_stat["parts_after_insert"] = int(state_after_ins["part_count"])
                day_stat["next_part_id_after_insert"] = int(state_after_ins["next_part_id"])

                # Run oracle after incremental INSERT flush!
                run_oracle_checks(
                    db,
                    f"day{day_num}_{day}_after_insert",
                    month_start=m_start_str,
                    month_end=m_end_str,
                )

                # Phase B: Daily UPDATE batch (real ticket closures & status changes -> atomic rebuild)
                if day_upd:
                    t0 = time.perf_counter()
                    upd_cols = [
                        "unique_key",
                        "status",
                        "closed_date",
                        "resolution_action_updated_date",
                        "resolution_description",
                    ]
                    upd_csv = rows_to_pg_csv(day_upd, upd_cols)
                    with tempfile.NamedTemporaryFile(
                        mode="w", suffix=".csv", encoding="utf-8", delete=False
                    ) as tf:
                        tf.write(upd_csv)
                        upd_csv_path = tf.name
                    try:
                        escaped_path = upd_csv_path.replace("'", "''")
                        upd_script = (
                            "CREATE TEMP TABLE _day_upd (\n"
                            "    unique_key bigint,\n"
                            "    status text,\n"
                            "    closed_date timestamp,\n"
                            "    resolution_action_updated_date timestamp,\n"
                            "    resolution_description text\n"
                            ");\n"
                            f"\\copy _day_upd FROM '{escaped_path}' WITH (FORMAT csv, NULL '\\N')\n"
                            "UPDATE public.nyc311_requests r\n"
                            "SET status = u.status,\n"
                            "    closed_date = u.closed_date,\n"
                            "    resolution_action_updated_date = u.resolution_action_updated_date,\n"
                            "    resolution_description = u.resolution_description\n"
                            "FROM _day_upd u\n"
                            "WHERE r.unique_key = u.unique_key;\n"
                        )
                        db.exec_script(upd_script)
                    finally:
                        Path(upd_csv_path).unlink(missing_ok=True)
                    upd_write_s = time.perf_counter() - t0
                    upd_rec_s, state_after_upd = wait_for_bg_reconcile(db)
                    day_stat["update_write_s"] = round(upd_write_s, 3)
                    day_stat["update_bg_reconcile_s"] = round(upd_rec_s, 3)
                    day_stat["parts_after_update"] = int(state_after_upd["part_count"])
                    day_stat["next_part_id_after_update"] = int(state_after_upd["next_part_id"])

                    run_oracle_checks(
                        db,
                        f"day{day_num}_{day}_after_update",
                        month_start=m_start_str,
                        month_end=m_end_str,
                    )
                else:
                    state_after_upd = state_after_ins

                # Phase C: Special real-world operational events on selected days
                # 1) DELETE batch (scrubbing unspecified/duplicate tickets) on day 3 and day 9
                if day_num in (3, 9) or (args.replay_days < 4 and day_num == 2):
                    t0 = time.perf_counter()
                    deleted = int(
                        db.query_scalar(
                            """
                            WITH victim AS (
                                SELECT unique_key
                                FROM public.nyc311_requests
                                WHERE status = 'Unspecified'
                                   OR (descriptor IS NULL AND closed_date IS NULL)
                                ORDER BY unique_key ASC
                                LIMIT 250
                            ),
                            del AS (
                                DELETE FROM public.nyc311_requests r
                                USING victim v
                                WHERE r.unique_key = v.unique_key
                                RETURNING 1
                            )
                            SELECT count(*) FROM del
                            """
                        )
                    )
                    del_write_s = time.perf_counter() - t0
                    del_rec_s, st_del = wait_for_bg_reconcile(db)
                    day_stat["deletes"] = deleted
                    day_stat["delete_bg_reconcile_s"] = round(del_rec_s, 3)
                    run_oracle_checks(
                        db,
                        f"day{day_num}_{day}_after_delete",
                        month_start=m_start_str,
                        month_end=m_end_str,
                    )
                    evt = f"Day {day_num}: DELETE {deleted} rows -> bg rebuild in {del_rec_s:.2f}s (oracle OK)"
                    log(f"  [SPECIAL] {evt}")
                    report["special_events"].append(evt)

                # 2) Rolled-back OLTP transaction (atomicity test) on day 5 (or day 2 for short runs)
                rollback_day = 5 if args.replay_days >= 5 else min(2, args.replay_days)
                if day_num == rollback_day:
                    cnt_before_rb = int(db.query_scalar("SELECT count(*) FROM public.nyc311_requests"))
                    db.exec_script(
                        """
                        BEGIN;
                        INSERT INTO public.nyc311_requests (
                            unique_key, created_date, agency, complaint_type, status, borough
                        ) VALUES
                            (9999999991, '2026-12-20 12:00:00', 'NYPD', 'ROLLBACK_TEST', 'Open', 'MANHATTAN'),
                            (9999999992, '2026-12-20 12:01:00', 'NYPD', 'ROLLBACK_TEST', 'Open', 'BROOKLYN');
                        UPDATE public.nyc311_requests
                           SET status = 'CORRUPTED_ROLLBACK'
                         WHERE unique_key IN (SELECT unique_key FROM public.nyc311_requests LIMIT 50);
                        DELETE FROM public.nyc311_requests
                         WHERE unique_key IN (SELECT unique_key FROM public.nyc311_requests ORDER BY unique_key DESC LIMIT 20);
                        ROLLBACK;
                        """
                    )
                    time.sleep(max(0.6, args.reconcile_interval_ms / 1000.0 * 2.5))
                    wait_for_bg_reconcile(db)
                    leaked = db.lamina_query(
                        "SELECT count() AS n FROM nyc311 WHERE complaint_type = 'ROLLBACK_TEST' OR status = 'CORRUPTED_ROLLBACK'",
                        dialect="clickhouse",
                    )
                    assert int(leaked[0]["n"]) == 0, f"Rolled-back rows leaked into lamina: {leaked}"
                    run_oracle_checks(
                        db,
                        f"day{day_num}_{day}_after_rollback",
                        month_start=m_start_str,
                        month_end=m_end_str,
                    )
                    cnt_after_rb = int(db.query_scalar("SELECT count(*) FROM public.nyc311_requests"))
                    assert cnt_before_rb == cnt_after_rb
                    evt = f"Day {day_num}: Mixed INSERT/UPDATE/DELETE ROLLBACK -> 0 leaked rows (oracle OK)"
                    log(f"  [SPECIAL] {evt}")
                    report["special_events"].append(evt)

                # 3) Compaction + Projection staleness check & refresh on day 7 (or day 3 for short runs)
                compact_day = 7 if args.replay_days >= 7 else min(3, args.replay_days)
                if day_num == compact_day:
                    proj_before = db.query_json_rows("SELECT name, status, row_count FROM lamina.list_projections('nyc311')")
                    st_pre_compact = get_sync_state(db)
                    t0 = time.perf_counter()
                    db.exec("SELECT lamina.compact_table('nyc311');")
                    compact_s = time.perf_counter() - t0
                    st_post_compact = get_sync_state(db)

                    t0 = time.perf_counter()
                    db.exec("SELECT lamina.refresh_projection('nyc311', 'rollup_borough_agency_status');")
                    proj_refresh_s = time.perf_counter() - t0
                    proj_after = db.query_json_rows("SELECT name, status, row_count FROM lamina.list_projections('nyc311')")
                    assert proj_after[0]["status"] == "ready", f"Projection did not become ready: {proj_after}"

                    # Verify EXPLAIN uses the refreshed projection
                    exp_lines = db.lamina_explain(
                        "SELECT borough, agency, status, count(*) AS cnt FROM nyc311 GROUP BY borough, agency, status",
                        dialect="postgres",
                    )
                    assert any("rollup_borough_agency_status" in ln for ln in exp_lines), (
                        f"Expected rollup projection to be used after refresh, got: {exp_lines}"
                    )
                    run_oracle_checks(
                        db,
                        f"day{day_num}_{day}_after_compact_and_proj_refresh",
                        month_start=m_start_str,
                        month_end=m_end_str,
                    )
                    evt = (
                        f"Day {day_num}: compact_table ({st_pre_compact['part_count']}->{st_post_compact['part_count']} parts "
                        f"in {compact_s:.2f}s) + projection refresh ({proj_before[0]['status']}->{proj_after[0]['status']} "
                        f"in {proj_refresh_s:.2f}s, EXPLAIN hit verified)"
                    )
                    log(f"  [SPECIAL] {evt}")
                    report["special_events"].append(evt)

                # 4) Online DDL schema evolution on final day (ALTER TABLE ADD COLUMN)
                if day_num == args.replay_days and args.test_ddl:
                    t0 = time.perf_counter()
                    db.exec(
                        "ALTER TABLE public.nyc311_requests ADD COLUMN priority_tier text DEFAULT 'standard';"
                    )
                    ddl_rec_s, _ = wait_for_bg_reconcile(db)
                    # Update a slice of emergency NYPD tickets to 'urgent'
                    db.exec(
                        "UPDATE public.nyc311_requests SET priority_tier = 'urgent' "
                        "WHERE agency = 'NYPD' AND status = 'Open';"
                    )
                    upd_ddl_rec_s, _ = wait_for_bg_reconcile(db)
                    pg_tier = db.query_json_rows(
                        "SELECT priority_tier, count(*) AS cnt FROM public.nyc311_requests "
                        "GROUP BY priority_tier ORDER BY priority_tier"
                    )
                    lam_tier = db.lamina_query(
                        "SELECT priority_tier, count(*) AS cnt FROM nyc311 "
                        "GROUP BY priority_tier ORDER BY priority_tier",
                        dialect="postgres",
                    )
                    compare_result_sets("post_ddl_priority_tier", pg_tier, lam_tier)
                    evt = (
                        f"Day {day_num}: ALTER TABLE ADD COLUMN priority_tier + UPDATE -> "
                        f"reconciled in {ddl_rec_s:.2f}s + {upd_ddl_rec_s:.2f}s, counts={pg_tier}"
                    )
                    log(f"  [SPECIAL] {evt}")
                    report["special_events"].append(evt)
            finally:
                if reader_threads:
                    stop_readers.set()
                    for t in reader_threads:
                        t.join(timeout=15)
                    assert reader_stats is not None
                    if reader_stats.errors:
                        raise AssertionError(
                            f"Concurrent OLAP reader saw {len(reader_stats.errors)} error(s): "
                            f"{reader_stats.errors[:5]}"
                        )
                    evt = (
                        f"Day {day_num}: Concurrent OLAP readers passed: "
                        f"{reader_stats.queries_ok} lamina.query + {reader_stats.fdw_queries_ok} FDW queries, "
                        f"0 errors (observed row counts min={min(reader_stats.observed_counts):,}..max={max(reader_stats.observed_counts):,})"
                    )
                    log(f"  [CONCURRENT] {evt}")
                    report["special_events"].append(evt)
                    report["concurrent_stress"] = {
                        "lamina_queries_ok": reader_stats.queries_ok,
                        "fdw_queries_ok": reader_stats.fdw_queries_ok,
                        "errors": len(reader_stats.errors),
                        "min_observed_rows": min(reader_stats.observed_counts) if reader_stats.observed_counts else 0,
                        "max_observed_rows": max(reader_stats.observed_counts) if reader_stats.observed_counts else 0,
                    }

            st_end = get_sync_state(db)
            day_stat["end_rows"] = int(st_end["lamina_row_count"])
            day_stat["end_parts"] = int(st_end["part_count"])
            day_stat["end_lamina_mb"] = round(int(st_end["lamina_bytes"]) / (1024 * 1024), 2)
            report["days"].append(day_stat)
            log(
                f"Day {day_num:2d}/{args.replay_days} ({day}): "
                f"+{len(day_ins):5d} ins (bg {day_stat['insert_bg_reconcile_s']:.2f}s), "
                f"~{len(day_upd):5d} upd (bg {day_stat.get('update_bg_reconcile_s', 0.0):.2f}s) | "
                f"total={day_stat['end_rows']:,} rows, parts={day_stat['end_parts']}, "
                f"lamina={day_stat['end_lamina_mb']:.1f} MiB | oracle OK"
            )

        # Final compaction + projection refresh before OLAP benchmark so we measure steady-state
        t0 = time.perf_counter()
        db.exec("SELECT lamina.compact_table('nyc311');")
        final_compact_s = time.perf_counter() - t0
        db.exec("SELECT lamina.refresh_projection('nyc311', 'rollup_borough_agency_status');")
        db.exec("VACUUM ANALYZE public.nyc311_requests;")

        # Final consistency oracle
        run_oracle_checks(db, "final_steady_state", month_start=m_start_str, month_end=m_end_str)

        # Storage footprint comparison (PG Heap + Indexes vs Lamina columnar parts)
        storage = db.query_json_rows(
            """
            SELECT
                pg_table_size('public.nyc311_requests') AS pg_heap_bytes,
                pg_indexes_size('public.nyc311_requests') AS pg_indexes_bytes,
                pg_total_relation_size('public.nyc311_requests') AS pg_total_bytes,
                (SELECT sum(byte_size) FROM lamina.parts p
                 JOIN lamina.tables t ON t.id = p.table_id WHERE t.name = 'nyc311') AS lamina_parts_bytes,
                (SELECT count(*) FROM lamina.parts p
                 JOIN lamina.tables t ON t.id = p.table_id WHERE t.name = 'nyc311') AS lamina_parts_count,
                (SELECT count(*) FROM public.nyc311_requests) AS final_rows
            """
        )[0]
        final_partitions = db.query_json_rows(
            "SELECT * FROM lamina.list_partitions('nyc311') ORDER BY partition_key"
        )
        pg_heap_mb = int(storage["pg_heap_bytes"]) / (1024 * 1024)
        pg_total_mb = int(storage["pg_total_bytes"]) / (1024 * 1024)
        lam_mb = int(storage["lamina_parts_bytes"]) / (1024 * 1024)
        report["storage"] = {
            "final_rows": int(storage["final_rows"]),
            "pg_heap_mb": round(pg_heap_mb, 2),
            "pg_indexes_mb": round(int(storage["pg_indexes_bytes"]) / (1024 * 1024), 2),
            "pg_total_mb": round(pg_total_mb, 2),
            "lamina_parts_mb": round(lam_mb, 2),
            "lamina_parts_count": int(storage["lamina_parts_count"]),
            "compression_vs_heap": round(pg_heap_mb / lam_mb, 2) if lam_mb > 0 else 0.0,
            "compression_vs_total": round(pg_total_mb / lam_mb, 2) if lam_mb > 0 else 0.0,
            "final_compact_s": round(final_compact_s, 3),
            "final_partitions": final_partitions,
        }
        log(
            f"Storage footprint ({int(storage['final_rows']):,} rows): "
            f"PG heap={pg_heap_mb:.1f} MiB (total w/ idx={pg_total_mb:.1f} MiB) vs "
            f"pg_lamina={lam_mb:.1f} MiB ({report['storage']['compression_vs_heap']:.2f}x vs heap, "
            f"{report['storage']['compression_vs_total']:.2f}x vs heap+idx)"
        )

        # 4. Run 10-query OLAP benchmark comparing PG Heap vs pg_lamina
        log("Running 10-query analytical benchmark (PostgreSQL Heap vs. pg_lamina)...")
        bench = run_olap_benchmark(db, month_start=m_start_str, month_end=m_end_str, runs=args.bench_runs)
        report["benchmark"] = bench

        # Print clean summary table
        print("\n=== OLAP Benchmark (Median of {} runs, {} rows) ===".format(args.bench_runs, f"{int(storage['final_rows']):,}"))
        print(f"{'Query':<48} {'PG (ms)':>9} {'Lamina (ms)':>12} {'Speedup':>9}  {'Mode / Plan'}")
        print("-" * 115)
        for b in bench:
            print(
                f"{b['query']:<48} {b['pg_ms']:>9.2f} {b['lamina_ms']:>12.2f} "
                f"{b['speedup']:>8.2f}x  {b['execution_mode']} | {b['explain']}"
            )

        # Save JSON report
        if args.report_json:
            out = Path(args.report_json)
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(json.dumps(report, indent=2), encoding="utf-8")
            log(f"Saved detailed JSON report -> {out}")

        return report
    finally:
        if not args.keep_cluster:
            cluster.stop_if_running()
            shutil.rmtree(socket_dir, ignore_errors=True)
        else:
            log(f"Keeping PG cluster running at socket={socket_dir} port={args.port} data={data_dir}")


# ---------------------------------------------------------------------------
# Live Daily Sync Mode (pull latest real NYC 311 updates into persistent DB)
# ---------------------------------------------------------------------------

def run_live_sync(args: argparse.Namespace) -> None:
    pg_bin = resolve_pg_bin(args.pg_major)
    data_dir = Path(args.pgdata)
    socket_dir = REPO_ROOT / ".local" / "nyc311_live_sock"
    if len(str(socket_dir)) >= 85:
        socket_dir = Path("/tmp/pgl_nyc311_live")
    log_file = REPO_ROOT / ".local" / "nyc311_live_postgres.log"
    cluster = IsolatedPgCluster(
        pg_bin=pg_bin,
        data_dir=data_dir,
        socket_dir=socket_dir,
        log_file=log_file,
        port=args.port,
        reconcile_interval_ms=args.reconcile_interval_ms,
        fresh=False,
    )
    db = cluster.start()

    has_table = db.query_scalar(
        "SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = 'public' AND c.relname = 'nyc311_requests'"
    )
    if has_table != "1":
        log("Initializing persistent live-sync database with initial seed...")
        db.exec_script(DDL_SOURCE_TABLE)
        today = dt.date.today()
        seed_start = today - dt.timedelta(days=args.seed_days)
        files = download_date_range(seed_start, args.seed_days, Path(args.cache_dir), workers=args.download_workers)
        copy_sql = (
            f"COPY public.nyc311_requests ({', '.join(NYC311_COLUMNS)}) "
            "FROM STDIN WITH (FORMAT csv, NULL '\\N')"
        )
        seen: set[str] = set()
        batch: list[dict[str, str | None]] = []
        for _, p in files:
            for r in load_normalized_day(p):
                uk = r["unique_key"]
                if uk and uk not in seen:
                    seen.add(uk)
                    batch.append(r)
        for i in range(0, len(batch), 50000):
            db.copy_csv(copy_sql, rows_to_pg_csv(batch[i : i + 50000], NYC311_COLUMNS))
        db.exec(
            "SELECT lamina.convert_table_sorted('public.nyc311_requests', 'nyc311', ARRAY['created_date', 'unique_key']);"
        )
        db.exec("SELECT lamina.set_partition_by('nyc311', 'toYYYYMM(created_date)');")
        db.exec("SELECT lamina.create_foreign_table('nyc311', 'nyc311_fdw');")
        log(f"Initialized live-sync table with {len(batch):,} rows.")

    # Determine watermark from existing heap table
    watermark = db.query_scalar(
        "SELECT to_char(GREATEST(max(created_date), COALESCE(max(resolution_action_updated_date), max(created_date))) "
        "- interval '1 day', 'YYYY-MM-DD\"T\"HH24:MI:SS') FROM public.nyc311_requests"
    )
    log(f"Fetching live NYC 311 delta since {watermark} ...")
    select_clause = ",".join(NYC311_COLUMNS)
    where_clause = (
        f"created_date >= '{watermark}' OR resolution_action_updated_date >= '{watermark}' "
        f"OR closed_date >= '{watermark}'"
    )
    delta_rows: list[dict[str, str | None]] = []
    offset = 0
    while True:
        params = urllib.parse.urlencode(
            {
                "$select": select_clause,
                "$where": where_clause,
                "$order": "unique_key ASC",
                "$limit": "50000",
                "$offset": str(offset),
            }
        )
        req = urllib.request.Request(
            f"{SODA_CSV_URL}?{params}",
            headers={"User-Agent": "pg-lamina-nyc311-live-sync/1.0"},
        )
        with urllib.request.urlopen(req, timeout=90) as resp:
            text = resp.read().decode("utf-8", errors="replace")
        reader = csv.DictReader(io.StringIO(text))
        page = list(reader)
        for raw in page:
            uk = _parse_int(raw.get("unique_key"))
            created = _parse_ts(raw.get("created_date"))
            if uk and created:
                delta_rows.append(
                    {
                        "unique_key": uk,
                        "created_date": created,
                        "closed_date": _parse_ts(raw.get("closed_date")),
                        "agency": _clean_text(raw.get("agency"), required=True),
                        "agency_name": _clean_text(raw.get("agency_name")),
                        "complaint_type": _clean_text(raw.get("complaint_type"), required=True),
                        "descriptor": _clean_text(raw.get("descriptor")),
                        "location_type": _clean_text(raw.get("location_type")),
                        "incident_zip": _clean_text(raw.get("incident_zip")),
                        "incident_address": _clean_text(raw.get("incident_address")),
                        "street_name": _clean_text(raw.get("street_name")),
                        "city": _clean_text(raw.get("city")),
                        "status": _clean_text(raw.get("status"), required=True, default="Open"),
                        "resolution_description": _clean_text(raw.get("resolution_description")),
                        "resolution_action_updated_date": _parse_ts(raw.get("resolution_action_updated_date")),
                        "community_board": _clean_text(raw.get("community_board")),
                        "council_district": _parse_int(raw.get("council_district")),
                        "police_precinct": _clean_text(raw.get("police_precinct")),
                        "borough": _clean_text(raw.get("borough")),
                        "open_data_channel_type": _clean_text(raw.get("open_data_channel_type")),
                        "latitude": _parse_float(raw.get("latitude")),
                        "longitude": _parse_float(raw.get("longitude")),
                    }
                )
        if len(page) < 50000:
            break
        offset += 50000

    log(f"Fetched {len(delta_rows):,} live changed/new rows from NYC Open Data; applying split INSERT/UPDATE...")
    if delta_rows:
        csv_data = rows_to_pg_csv(delta_rows, NYC311_COLUMNS)
        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".csv", encoding="utf-8", delete=False
        ) as tf:
            tf.write(csv_data)
            live_csv_path = tf.name
        try:
            escaped_path = live_csv_path.replace("'", "''")
            sync_script = (
                "CREATE TEMP TABLE _live_stage (LIKE public.nyc311_requests);\n"
                f"\\copy _live_stage ({', '.join(NYC311_COLUMNS)}) FROM '{escaped_path}' WITH (FORMAT csv, NULL '\\N')\n"
                "WITH ins AS (\n"
                f"    INSERT INTO public.nyc311_requests ({', '.join(NYC311_COLUMNS)})\n"
                f"    SELECT DISTINCT ON (s.unique_key) {', '.join('s.' + c for c in NYC311_COLUMNS)}\n"
                "    FROM _live_stage s\n"
                "    LEFT JOIN public.nyc311_requests r ON r.unique_key = s.unique_key\n"
                "    WHERE r.unique_key IS NULL\n"
                "    RETURNING 1\n"
                "), upd AS (\n"
                "    UPDATE public.nyc311_requests r\n"
                "    SET status = s.status,\n"
                "        closed_date = s.closed_date,\n"
                "        resolution_action_updated_date = s.resolution_action_updated_date,\n"
                "        resolution_description = s.resolution_description\n"
                "    FROM (SELECT DISTINCT ON (unique_key) * FROM _live_stage) s\n"
                "    WHERE r.unique_key = s.unique_key\n"
                "      AND (r.status IS DISTINCT FROM s.status\n"
                "        OR r.closed_date IS DISTINCT FROM s.closed_date\n"
                "        OR r.resolution_action_updated_date IS DISTINCT FROM s.resolution_action_updated_date\n"
                "        OR r.resolution_description IS DISTINCT FROM s.resolution_description)\n"
                "    RETURNING 1\n"
                ")\n"
                "SELECT (SELECT count(*) FROM ins) AS inserted, (SELECT count(*) FROM upd) AS updated;\n"
            )
            counts = db.exec_script(sync_script).strip().splitlines()[-1]
        finally:
            Path(live_csv_path).unlink(missing_ok=True)
        log(f"Applied live delta (inserted|updated) = {counts}")
    rec_s, st = wait_for_bg_reconcile(db)
    log(
        f"Background reconciliation complete in {rec_s:.2f}s: "
        f"rows={st['lamina_row_count']:,}, parts={st['part_count']}, last_error={st['last_error']}"
    )


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Real-world NYC 311 OLTP reconciliation test for pg_lamina")
    p.add_argument("--mode", choices=["replay", "live-sync", "download-only"], default="replay")
    p.add_argument("--pg-major", type=int, default=17)
    p.add_argument("--port", type=int, default=55439)
    p.add_argument("--start-date", default="2026-09-01", help="Start date (YYYY-MM-DD) for seed window")
    p.add_argument("--seed-days", type=int, default=60, help="Number of historical seed days")
    p.add_argument("--replay-days", type=int, default=14, help="Number of daily OLTP replay days")
    p.add_argument("--download-workers", type=int, default=6)
    p.add_argument("--reconcile-interval-ms", type=int, default=250)
    p.add_argument("--bench-runs", type=int, default=3)
    p.add_argument("--test-ddl", action="store_true", default=True)
    p.add_argument("--no-test-ddl", dest="test_ddl", action="store_false")
    p.add_argument("--keep-cluster", action="store_true", default=False)
    p.add_argument("--cache-dir", default=str(REPO_ROOT / ".local" / "nyc311_cache"))
    p.add_argument("--pgdata", default=str(REPO_ROOT / ".local" / "nyc311_pgdata"))
    p.add_argument("--report-json", default=str(REPO_ROOT / ".local" / "nyc311_reconcile_report.json"))
    return p.parse_args()


def main() -> int:
    args = parse_args()
    if args.mode == "download-only":
        start_date = dt.date.fromisoformat(args.start_date)
        download_date_range(
            start_date,
            args.seed_days + args.replay_days,
            Path(args.cache_dir),
            workers=args.download_workers,
        )
    elif args.mode == "replay":
        run_replay_suite(args)
    else:
        run_live_sync(args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
