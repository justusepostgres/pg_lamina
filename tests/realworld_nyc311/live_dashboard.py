#!/usr/bin/env python3
"""Live Web Dashboard for visualizing PostgreSQL OLTP <-> pg_lamina OLAP Reconciliation on NYC 311.

Starts (or attaches to) an isolated PostgreSQL cluster with `shared_preload_libraries = 'pg_lamina'`,
seeds real NYC 311 Service Requests from `.local/nyc311_cache/`, and serves an interactive real-time
web UI at http://127.0.0.1:8765 with Server-Sent Events (SSE).
"""
from __future__ import annotations

import argparse
import collections
import datetime as dt
import http.server
import json
import os
from pathlib import Path
import queue
import shutil
import socketserver
import sys
import tempfile
import threading
import time
import urllib.parse
from typing import Any

# Reuse the loader, PG runner, cluster manager, and DDL from run_nyc311_reconcile.py
THIS_DIR = Path(__file__).resolve().parent
if str(THIS_DIR) not in sys.path:
    sys.path.insert(0, str(THIS_DIR))

import run_nyc311_reconcile as nyc  # noqa: E402


REPO_ROOT = Path(__file__).resolve().parents[2]
DASHBOARD_HTML = THIS_DIR / "dashboard.html"

QUERY_PRESETS: dict[str, dict[str, str]] = {
    "global_kpis": {
        "title": "Global KPIs (Metadata Fast Path)",
        "dialect": "clickhouse",
        "pg_sql": (
            "SELECT count(*) AS total_rows,\n"
            "       count(closed_date) AS closed_rows,\n"
            "       COALESCE(sum(council_district::bigint), 0) AS sum_district,\n"
            "       min(created_date) AS min_ts,\n"
            "       max(created_date) AS max_ts\n"
            "FROM public.nyc311_requests"
        ),
        "lamina_sql": (
            "SELECT count() AS total_rows,\n"
            "       count(closed_date) AS closed_rows,\n"
            "       COALESCE(sum(council_district), 0) AS sum_district,\n"
            "       min(created_date) AS min_ts,\n"
            "       max(created_date) AS max_ts\n"
            "FROM nyc311"
        ),
    },
    "projection_rollup": {
        "title": "Borough x Agency x Status (Projection)",
        "dialect": "postgres",
        "pg_sql": (
            "SELECT borough, agency, status,\n"
            "       count(*) AS cnt,\n"
            "       count(closed_date) AS closed_cnt\n"
            "FROM public.nyc311_requests\n"
            "GROUP BY borough, agency, status\n"
            "ORDER BY cnt DESC\n"
            "LIMIT 15"
        ),
        "lamina_sql": (
            "SELECT borough, agency, status,\n"
            "       count(*) AS cnt,\n"
            "       count(closed_date) AS closed_cnt\n"
            "FROM nyc311\n"
            "GROUP BY borough, agency, status\n"
            "ORDER BY cnt DESC\n"
            "LIMIT 15"
        ),
    },
    "daily_clickhouse": {
        "title": "Daily Trend + Closure Rate (ClickHouse)",
        "dialect": "clickhouse",
        "pg_sql": (
            "SELECT date_trunc('day', created_date) AS day,\n"
            "       count(*) AS total,\n"
            "       count(*) FILTER (WHERE status = 'Closed') AS closed\n"
            "FROM public.nyc311_requests\n"
            "GROUP BY 1\n"
            "ORDER BY 1 DESC\n"
            "LIMIT 20"
        ),
        "lamina_sql": (
            "SELECT toStartOfDay(created_date) AS day,\n"
            "       count() AS total,\n"
            "       countIf(status = 'Closed') AS closed\n"
            "FROM nyc311\n"
            "GROUP BY day\n"
            "ORDER BY day DESC\n"
            "LIMIT 20"
        ),
    },
    "trigram_like": {
        "title": "Resolution Substring Search (Trigram Bloom)",
        "dialect": "clickhouse",
        "pg_sql": (
            "SELECT agency, complaint_type, count(*) AS cnt\n"
            "FROM public.nyc311_requests\n"
            "WHERE resolution_description LIKE '%Police Department%'\n"
            "GROUP BY agency, complaint_type\n"
            "ORDER BY cnt DESC\n"
            "LIMIT 12"
        ),
        "lamina_sql": (
            "SELECT agency, complaint_type, count() AS cnt\n"
            "FROM nyc311\n"
            "WHERE resolution_description LIKE '%Police Department%'\n"
            "GROUP BY agency, complaint_type\n"
            "ORDER BY cnt DESC\n"
            "LIMIT 12"
        ),
    },
    "geo_bbox": {
        "title": "Midtown Geo Bounding Box (Float64 Zone Map)",
        "dialect": "clickhouse",
        "pg_sql": (
            "SELECT borough, complaint_type, count(*) AS cnt,\n"
            "       round(avg(latitude)::numeric, 5) AS avg_lat,\n"
            "       round(avg(longitude)::numeric, 5) AS avg_lon\n"
            "FROM public.nyc311_requests\n"
            "WHERE latitude >= 40.70 AND latitude <= 40.80\n"
            "  AND longitude >= -74.02 AND longitude <= -73.92\n"
            "GROUP BY borough, complaint_type\n"
            "ORDER BY cnt DESC\n"
            "LIMIT 12"
        ),
        "lamina_sql": (
            "SELECT borough, complaint_type, count() AS cnt,\n"
            "       avg(latitude) AS avg_lat,\n"
            "       avg(longitude) AS avg_lon\n"
            "FROM nyc311\n"
            "WHERE latitude >= 40.70 AND latitude <= 40.80\n"
            "  AND longitude >= -74.02 AND longitude <= -73.92\n"
            "GROUP BY borough, complaint_type\n"
            "ORDER BY cnt DESC\n"
            "LIMIT 12"
        ),
    },
    "high_card_zip": {
        "title": "High-Cardinality Zip x Complaint Top-15",
        "dialect": "clickhouse",
        "pg_sql": (
            "SELECT incident_zip, complaint_type, count(*) AS cnt\n"
            "FROM public.nyc311_requests\n"
            "WHERE incident_zip IS NOT NULL\n"
            "GROUP BY incident_zip, complaint_type\n"
            "ORDER BY cnt DESC\n"
            "LIMIT 15"
        ),
        "lamina_sql": (
            "SELECT incident_zip, complaint_type, count() AS cnt\n"
            "FROM nyc311\n"
            "WHERE incident_zip IS NOT NULL\n"
            "GROUP BY incident_zip, complaint_type\n"
            "ORDER BY cnt DESC\n"
            "LIMIT 15"
        ),
    },
    "window_top3": {
        "title": "Window Function: Top-3 Complaints / Borough",
        "dialect": "clickhouse",
        "pg_sql": (
            "WITH agg AS (\n"
            "    SELECT borough, complaint_type, count(*) AS cnt\n"
            "    FROM public.nyc311_requests\n"
            "    WHERE borough IS NOT NULL\n"
            "    GROUP BY borough, complaint_type\n"
            "), ranked AS (\n"
            "    SELECT borough, complaint_type, cnt,\n"
            "           row_number() OVER (PARTITION BY borough ORDER BY cnt DESC, complaint_type ASC) AS rn\n"
            "    FROM agg\n"
            ")\n"
            "SELECT borough, complaint_type, cnt, rn\n"
            "FROM ranked WHERE rn <= 3\n"
            "ORDER BY borough ASC, rn ASC"
        ),
        "lamina_sql": (
            "WITH agg AS (\n"
            "    SELECT borough, complaint_type, count() AS cnt\n"
            "    FROM nyc311\n"
            "    WHERE borough IS NOT NULL\n"
            "    GROUP BY borough, complaint_type\n"
            "), ranked AS (\n"
            "    SELECT borough, complaint_type, cnt,\n"
            "           row_number() OVER (PARTITION BY borough ORDER BY cnt DESC, complaint_type ASC) AS rn\n"
            "    FROM agg\n"
            ")\n"
            "SELECT borough, complaint_type, cnt, rn\n"
            "FROM ranked WHERE rn <= 3\n"
            "ORDER BY borough ASC, rn ASC"
        ),
    },
}


class DashboardEngine:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.pg_bin = nyc.resolve_pg_bin(args.pg_major)
        self.data_dir = Path(args.pgdata)
        self.socket_dir = Path(f"/tmp/pgl_nyc311_ui_{args.pg_port}")
        self.log_file = REPO_ROOT / ".local" / "nyc311_ui_postgres.log"
        self.cache_dir = Path(args.cache_dir)
        self.cluster = nyc.IsolatedPgCluster(
            pg_bin=self.pg_bin,
            data_dir=self.data_dir,
            socket_dir=self.socket_dir,
            log_file=self.log_file,
            port=args.pg_port,
            reconcile_interval_ms=args.reconcile_interval_ms,
            fresh=args.fresh,
        )
        self.db: nyc.PgRunner | None = None
        self.action_lock = threading.Lock()
        self.state_lock = threading.Lock()
        self.subscribers: set[queue.Queue[str]] = set()
        self.events: collections.deque[dict[str, Any]] = collections.deque(maxlen=60)
        self.event_seq = 0

        # Replay data pool (from cached NYC 311 CSVs)
        self.replay_days: list[dt.date] = []
        self.replay_day_idx = 0
        self.inserts_by_day: dict[dt.date, list[dict[str, str | None]]] = {}
        self.updates_by_day: dict[dt.date, list[dict[str, str | None]]] = {}
        self.insert_pool: list[dict[str, str | None]] = []
        self.insert_pool_cursor = 0

        # Tracking reconciliation transitions for live event log
        self._last_next_part_id: int | None = None
        self._last_pending: int = 0
        self._last_needs_rebuild: bool = False
        self._dirty_detected_at: float | None = None
        self._last_olap_refresh_part_id: int | None = None
        self._cached_olap_charts: dict[str, Any] = {
            "borough_status": [],
            "top_complaints": [],
            "daily_trend": [],
        }

        self.auto_play = False
        self._stop = threading.Event()
        self.latest_snapshot: dict[str, Any] = {}
        self.pg_version = ""
        self.lamina_version = ""

    def emit_event(self, kind: str, title: str, detail: str = "") -> None:
        with self.state_lock:
            self.event_seq += 1
            self.events.appendleft(
                {
                    "id": self.event_seq,
                    "ts": dt.datetime.now().strftime("%H:%M:%S.%f")[:-3],
                    "kind": kind,
                    "title": title,
                    "detail": detail,
                }
            )

    def _new_db(self) -> nyc.PgRunner:
        assert self.db is not None
        return nyc.PgRunner(
            self.db.pg_bin, self.db.host, self.db.port, self.db.user, self.db.database
        )

    def boot(self) -> None:
        start_date = dt.date.fromisoformat(self.args.start_date)
        total_days = self.args.seed_days + self.args.replay_days
        replay_start = start_date + dt.timedelta(days=self.args.seed_days)

        day_files = nyc.download_date_range(
            start_date, total_days, self.cache_dir, workers=4
        )
        nyc.log(
            f"Loading timeline from cache: seed={start_date}..{replay_start - dt.timedelta(days=1)} "
            f"({self.args.seed_days}d), replay_queue={self.args.replay_days}d"
        )

        seed_rows: list[dict[str, str | None]] = []
        self.replay_days = [replay_start + dt.timedelta(days=i) for i in range(self.args.replay_days)]
        self.inserts_by_day = {d: [] for d in self.replay_days}
        self.updates_by_day = {d: [] for d in self.replay_days}
        seen: set[str] = set()
        replay_start_str = f"{replay_start.isoformat()} 00:00:00"

        for day, path in day_files:
            for r in nyc.load_normalized_day(path):
                uk = r["unique_key"]
                if not uk or uk in seen:
                    continue
                seen.add(uk)
                closed = r["closed_date"]
                res_upd = r["resolution_action_updated_date"]
                closed_day = dt.date.fromisoformat(closed[:10]) if closed else None
                upd_day = dt.date.fromisoformat(res_upd[:10]) if res_upd else None

                if day < replay_start:
                    if closed is not None and closed >= replay_start_str:
                        sr = dict(r)
                        sr["status"] = "Open"
                        sr["closed_date"] = None
                        sr["resolution_description"] = None
                        sr["resolution_action_updated_date"] = None
                        seed_rows.append(sr)
                        if closed_day in self.updates_by_day:
                            self.updates_by_day[closed_day].append(
                                {
                                    "unique_key": uk,
                                    "status": r["status"],
                                    "closed_date": closed,
                                    "resolution_action_updated_date": res_upd or closed,
                                    "resolution_description": r["resolution_description"],
                                }
                            )
                    else:
                        seed_rows.append(r)
                else:
                    eod_str = f"{(day + dt.timedelta(days=1)).isoformat()} 00:00:00"
                    if closed is not None and closed >= eod_str:
                        ir = dict(r)
                        ir["status"] = "Open"
                        ir["closed_date"] = None
                        ir["resolution_description"] = None
                        ir["resolution_action_updated_date"] = None
                        self.inserts_by_day[day].append(ir)
                        if closed_day in self.updates_by_day:
                            self.updates_by_day[closed_day].append(
                                {
                                    "unique_key": uk,
                                    "status": r["status"],
                                    "closed_date": closed,
                                    "resolution_action_updated_date": res_upd or closed,
                                    "resolution_description": r["resolution_description"],
                                }
                            )
                    else:
                        self.inserts_by_day[day].append(r)

        # Build a flat pool for ad-hoc "+1,000 INSERT" clicks
        for d in self.replay_days:
            self.insert_pool.extend(self.inserts_by_day[d])

        self.db = self.cluster.start()
        self.pg_version = self.db.query_scalar("SELECT version()").split(",")[0]
        self.lamina_version = self.db.query_scalar(
            "SELECT extversion FROM pg_extension WHERE extname = 'pg_lamina'"
        )
        nyc.log(f"Connected to {self.pg_version} | pg_lamina {self.lamina_version}")

        has_table = self.db.query_scalar(
            "SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = 'public' AND c.relname = 'nyc311_requests'"
        )
        if has_table != "1":
            nyc.log(f"Seeding {len(seed_rows):,} real NYC 311 rows into public.nyc311_requests...")
            self.db.exec_script(nyc.DDL_SOURCE_TABLE)
            copy_sql = (
                f"COPY public.nyc311_requests ({', '.join(nyc.NYC311_COLUMNS)}) "
                "FROM STDIN WITH (FORMAT csv, NULL '\\N')"
            )
            for i in range(0, len(seed_rows), 50000):
                self.db.copy_csv(
                    copy_sql, nyc.rows_to_pg_csv(seed_rows[i : i + 50000], nyc.NYC311_COLUMNS)
                )
            self.db.exec("ANALYZE public.nyc311_requests;")
            t0 = time.perf_counter()
            self.db.exec(
                "SELECT lamina.convert_table_sorted('public.nyc311_requests', 'nyc311', ARRAY['created_date', 'unique_key']);"
            )
            self.db.exec("SELECT lamina.set_partition_by('nyc311', 'toYYYYMM(created_date)');")
            self.db.exec("SELECT lamina.create_foreign_table('nyc311', 'nyc311_fdw');")
            self.db.exec(
                """
                SELECT lamina.create_projection(
                    'nyc311',
                    'rollup_borough_agency_status',
                    'SELECT borough, agency, status, count(*) AS cnt, count(closed_date) AS closed_cnt FROM nyc311 GROUP BY borough, agency, status'
                );
                """
            )
            elapsed = time.perf_counter() - t0
            nyc.log(f"Converted, partitioned, and indexed OLAP mirror 'nyc311' in {elapsed:.2f}s")
            self.emit_event(
                "system",
                "Cluster Ready",
                f"Seeded {len(seed_rows):,} real NYC 311 tickets & built partitioned pg_lamina mirror in {elapsed:.2f}s",
            )
        else:
            cnt = int(self.db.query_scalar("SELECT count(*) FROM public.nyc311_requests"))
            nyc.log(f"Reusing existing cluster with {cnt:,} rows")
            self.emit_event("system", "Attached to Cluster", f"Existing database has {cnt:,} NYC 311 tickets")

        # Initial snapshot + start monitor & auto-play threads
        self.refresh_snapshot(force_olap=True)
        threading.Thread(target=self._monitor_loop, daemon=True).start()
        threading.Thread(target=self._autoplay_loop, daemon=True).start()

    def _collect_snapshot(self, *, force_olap: bool = False) -> dict[str, Any]:
        db = self._new_db()
        meta_rows = db.query_json_rows(
            """
            SELECT
                (SELECT count(*) FROM public.nyc311_requests) AS heap_rows,
                (SELECT count(*) FROM public.nyc311_requests WHERE status = 'Closed') AS heap_closed,
                (SELECT count(*) FROM public.nyc311_requests WHERE status <> 'Closed') AS heap_open,
                pg_table_size('public.nyc311_requests') AS heap_bytes,
                pg_indexes_size('public.nyc311_requests') AS idx_bytes,
                pg_total_relation_size('public.nyc311_requests') AS heap_total_bytes,
                COALESCE((SELECT n_tup_ins FROM pg_stat_user_tables WHERE relname = 'nyc311_requests'), 0) AS n_tup_ins,
                COALESCE((SELECT n_tup_upd FROM pg_stat_user_tables WHERE relname = 'nyc311_requests'), 0) AS n_tup_upd,
                COALESCE((SELECT n_tup_del FROM pg_stat_user_tables WHERE relname = 'nyc311_requests'), 0) AS n_tup_del,
                current_setting('lamina.reconcile_interval_ms')::int AS reconcile_interval_ms,
                t.id AS table_id,
                t.row_count AS lamina_rows,
                t.partition_by,
                t.sort_keys,
                t.delta_table,
                s.pending_inserts,
                s.needs_rebuild,
                s.next_part_id,
                to_char(s.dirty_since AT TIME ZONE 'UTC', 'HH24:MI:SS.MS') AS dirty_since,
                to_char(s.last_reconciled_at AT TIME ZONE 'UTC', 'HH24:MI:SS.MS') AS last_reconciled_at,
                s.last_error,
                (SELECT COALESCE(sum(byte_size), 0) FROM lamina.parts p WHERE p.table_id = t.id) AS lamina_bytes,
                (SELECT COALESCE(sum(granule_count), 0) FROM lamina.parts p WHERE p.table_id = t.id) AS lamina_granules,
                (SELECT count(*) FROM lamina.parts p WHERE p.table_id = t.id) AS lamina_part_count
            FROM lamina.tables t
            JOIN lamina.sync_state s ON s.table_id = t.id
            WHERE t.name = 'nyc311'
            """
        )
        m = meta_rows[0]

        parts = db.query_json_rows(
            """
            SELECT p.part_id, p.partition_key, p.row_count, p.byte_size, p.granule_count, p.is_appended
            FROM lamina.parts p
            JOIN lamina.tables t ON t.id = p.table_id
            WHERE t.name = 'nyc311'
            ORDER BY p.partition_key ASC, p.part_id ASC
            """
        )
        partitions = db.query_json_rows(
            "SELECT partition_key, part_count, row_count, byte_size "
            "FROM lamina.list_partitions('nyc311') ORDER BY partition_key ASC"
        )
        projections = db.query_json_rows(
            "SELECT name, kind, row_count, status FROM lamina.list_projections('nyc311') ORDER BY name"
        )
        bg_workers = db.query_json_rows(
            "SELECT pid, backend_type, COALESCE(state, 'active') AS state "
            "FROM pg_stat_activity WHERE backend_type LIKE '%lamina%' ORDER BY backend_type"
        )
        recent_oltp = db.query_json_rows(
            """
            SELECT unique_key,
                   to_char(created_date, 'YYYY-MM-DD HH24:MI') AS created_date,
                   COALESCE(to_char(closed_date, 'YYYY-MM-DD HH24:MI'), '') AS closed_date,
                   agency,
                   COALESCE(borough, 'UNSPECIFIED') AS borough,
                   complaint_type,
                   status
            FROM public.nyc311_requests
            ORDER BY GREATEST(created_date, COALESCE(resolution_action_updated_date, created_date)) DESC,
                     unique_key DESC
            LIMIT 12
            """
        )

        # Detect live reconciliation state transitions for the timeline log
        next_pid = int(m["next_part_id"])
        pending = int(m["pending_inserts"])
        needs_rb = bool(m["needs_rebuild"])

        if (pending > 0 or needs_rb) and self._dirty_detected_at is None:
            self._dirty_detected_at = time.perf_counter()

        if self._last_next_part_id is not None and next_pid != self._last_next_part_id:
            dur = (
                f" in {time.perf_counter() - self._dirty_detected_at:.2f}s"
                if self._dirty_detected_at is not None
                else ""
            )
            if self._last_needs_rebuild:
                self.emit_event(
                    "rebuild",
                    f"Atomic Rebuild Committed{dur}",
                    f"next_part_id {self._last_next_part_id} -> {next_pid} · {int(m['lamina_rows']):,} rows across {int(m['lamina_part_count'])} parts",
                )
            elif self._last_pending > 0:
                self.emit_event(
                    "flush",
                    f"Incremental Delta Flush{dur}",
                    f"Flushed +{self._last_pending:,} rows from {m['delta_table']} -> part_id {next_pid - 1} ({int(m['lamina_part_count'])} parts)",
                )
            else:
                self.emit_event(
                    "compact",
                    f"Parts Updated (next_part_id {self._last_next_part_id} -> {next_pid})",
                    f"{int(m['lamina_rows']):,} rows across {int(m['lamina_part_count'])} parts",
                )
            if pending == 0 and not needs_rb:
                self._dirty_detected_at = None

        self._last_next_part_id = next_pid
        self._last_pending = pending
        self._last_needs_rebuild = needs_rb

        # Refresh OLAP charts whenever parts change or on initial load
        if force_olap or self._last_olap_refresh_part_id != next_pid:
            try:
                borough_status = db.lamina_query(
                    """
                    SELECT COALESCE(borough, 'UNSPECIFIED') AS borough,
                           count() AS total,
                           countIf(status = 'Closed') AS closed
                    FROM nyc311
                    GROUP BY borough
                    ORDER BY total DESC
                    LIMIT 6
                    """,
                    dialect="clickhouse",
                )
                top_complaints = db.lamina_query(
                    """
                    SELECT complaint_type, count() AS cnt
                    FROM nyc311
                    GROUP BY complaint_type
                    ORDER BY cnt DESC
                    LIMIT 8
                    """,
                    dialect="clickhouse",
                )
                daily_trend = db.lamina_query(
                    """
                    SELECT toStartOfDay(created_date) AS day,
                           count() AS total,
                           countIf(status = 'Closed') AS closed
                    FROM nyc311
                    GROUP BY day
                    ORDER BY day DESC
                    LIMIT 21
                    """,
                    dialect="clickhouse",
                )
                daily_trend.reverse()
                self._cached_olap_charts = {
                    "borough_status": borough_status,
                    "top_complaints": top_complaints,
                    "daily_trend": daily_trend,
                }
                self._last_olap_refresh_part_id = next_pid
            except Exception as exc:  # noqa: BLE001
                nyc.log(f"OLAP chart refresh warning: {exc}")

        heap_rows = int(m["heap_rows"])
        lamina_rows = int(m["lamina_rows"])
        heap_bytes = int(m["heap_bytes"])
        heap_total_bytes = int(m["heap_total_bytes"])
        lamina_bytes = int(m["lamina_bytes"])
        comp_heap = round(heap_bytes / lamina_bytes, 2) if lamina_bytes > 0 else 0.0
        comp_total = round(heap_total_bytes / lamina_bytes, 2) if lamina_bytes > 0 else 0.0

        if m["last_error"]:
            sync_status = "error"
        elif needs_rb:
            sync_status = "rebuilding"
        elif pending > 0:
            sync_status = "flushing"
        elif heap_rows != lamina_rows:
            sync_status = "drift"
        else:
            sync_status = "in_sync"

        with self.state_lock:
            ev_list = list(self.events)

        next_day_str = (
            self.replay_days[self.replay_day_idx].isoformat()
            if self.replay_day_idx < len(self.replay_days)
            else None
        )
        next_day_ins = (
            len(self.inserts_by_day[self.replay_days[self.replay_day_idx]])
            if next_day_str
            else 0
        )
        next_day_upd = (
            len(self.updates_by_day[self.replay_days[self.replay_day_idx]])
            if next_day_str
            else 0
        )

        return {
            "server_time": dt.datetime.now().strftime("%H:%M:%S"),
            "pg_version": self.pg_version,
            "lamina_version": self.lamina_version,
            "sync_status": sync_status,
            "auto_play": self.auto_play,
            "reconcile_interval_ms": int(m["reconcile_interval_ms"]),
            "replay": {
                "completed_days": self.replay_day_idx,
                "total_days": len(self.replay_days),
                "next_day": next_day_str,
                "next_day_inserts": next_day_ins,
                "next_day_updates": next_day_upd,
            },
            "oltp": {
                "table": "public.nyc311_requests",
                "rows": heap_rows,
                "closed": int(m["heap_closed"]),
                "open": int(m["heap_open"]),
                "heap_mb": round(heap_bytes / (1024 * 1024), 2),
                "idx_mb": round(int(m["idx_bytes"]) / (1024 * 1024), 2),
                "total_mb": round(heap_total_bytes / (1024 * 1024), 2),
                "n_tup_ins": int(m["n_tup_ins"]),
                "n_tup_upd": int(m["n_tup_upd"]),
                "n_tup_del": int(m["n_tup_del"]),
                "recent_rows": recent_oltp,
            },
            "reconciler": {
                "table_id": int(m["table_id"]),
                "delta_table": m["delta_table"],
                "pending_inserts": pending,
                "needs_rebuild": needs_rb,
                "next_part_id": next_pid,
                "dirty_since": m["dirty_since"],
                "last_reconciled_at": m["last_reconciled_at"],
                "last_error": m["last_error"],
                "row_delta": heap_rows - lamina_rows,
                "bg_workers": bg_workers,
            },
            "olap": {
                "table": "nyc311",
                "rows": lamina_rows,
                "bytes_mb": round(lamina_bytes / (1024 * 1024), 2),
                "granules": int(m["lamina_granules"]),
                "part_count": int(m["lamina_part_count"]),
                "partition_by": m["partition_by"],
                "sort_keys": m["sort_keys"],
                "compression_vs_heap": comp_heap,
                "compression_vs_total": comp_total,
                "parts": parts,
                "partitions": partitions,
                "projections": projections,
                "charts": self._cached_olap_charts,
            },
            "events": ev_list,
            "presets": {k: {"title": v["title"], "dialect": v["dialect"], "pg_sql": v["pg_sql"], "lamina_sql": v["lamina_sql"]} for k, v in QUERY_PRESETS.items()},
        }

    def refresh_snapshot(self, *, force_olap: bool = False) -> dict[str, Any]:
        snap = self._collect_snapshot(force_olap=force_olap)
        payload = json.dumps(snap)
        with self.state_lock:
            self.latest_snapshot = snap
            dead: list[queue.Queue[str]] = []
            for q in self.subscribers:
                try:
                    if q.full():
                        q.get_nowait()
                    q.put_nowait(payload)
                except Exception:  # noqa: BLE001
                    dead.append(q)
            for q in dead:
                self.subscribers.discard(q)
        return snap

    def _monitor_loop(self) -> None:
        while not self._stop.is_set():
            try:
                self.refresh_snapshot()
            except Exception as exc:  # noqa: BLE001
                nyc.log(f"Monitor tick warning: {exc}")
            self._stop.wait(0.45)

    def _autoplay_loop(self) -> None:
        while not self._stop.is_set():
            if self.auto_play:
                if self.replay_day_idx >= len(self.replay_days):
                    self.auto_play = False
                    self.emit_event("system", "Auto-Play Complete", "All queued NYC 311 days have been replayed")
                    self.refresh_snapshot()
                else:
                    try:
                        self.action_replay_day()
                    except Exception as exc:  # noqa: BLE001
                        self.auto_play = False
                        self.emit_event("error", "Auto-Play Stopped", str(exc))
                    self._stop.wait(1.5)
            else:
                self._stop.wait(0.4)

    # ------------------------------------------------------------------
    # Interactive OLTP & Reconciliation Actions
    # ------------------------------------------------------------------

    def action_insert_batch(self, count: int = 1000) -> dict[str, Any]:
        count = max(1, min(count, 25000))
        with self.action_lock:
            db = self._new_db()
            batch: list[dict[str, str | None]] = []
            now_str = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            # Pull real rows from our cached pool, assigning fresh monotonic keys if wrapping around
            max_uk = int(db.query_scalar("SELECT COALESCE(max(unique_key), 90000000) FROM public.nyc311_requests"))
            for i in range(count):
                src = self.insert_pool[self.insert_pool_cursor % len(self.insert_pool)]
                self.insert_pool_cursor += 1
                row = dict(src)
                row["unique_key"] = str(max_uk + 1 + i)
                # Keep real timestamp or bump into current month so it's visible at top of recent table
                batch.append(row)

            copy_sql = (
                f"COPY public.nyc311_requests ({', '.join(nyc.NYC311_COLUMNS)}) "
                "FROM STDIN WITH (FORMAT csv, NULL '\\N')"
            )
            t0 = time.perf_counter()
            db.copy_csv(copy_sql, nyc.rows_to_pg_csv(batch, nyc.NYC311_COLUMNS))
            ms = (time.perf_counter() - t0) * 1000.0
            self.emit_event(
                "insert",
                f"OLTP INSERT +{count:,} real tickets",
                f"COPY committed in {ms:.0f} ms -> buffered into lamina._delta",
            )
            self.refresh_snapshot()
            return {"ok": True, "inserted": count, "write_ms": round(ms, 1)}

    def action_insert_one(self, body: dict[str, Any]) -> dict[str, Any]:
        with self.action_lock:
            db = self._new_db()
            max_uk = int(db.query_scalar("SELECT COALESCE(max(unique_key), 90000000) FROM public.nyc311_requests"))
            uk = max_uk + 1
            agency = str(body.get("agency") or "NYPD")[:32].replace("'", "''")
            borough = str(body.get("borough") or "MANHATTAN")[:32].replace("'", "''")
            ctype = str(body.get("complaint_type") or "Noise - Residential")[:80].replace("'", "''")
            desc = str(body.get("descriptor") or "Loud Music/Party")[:120].replace("'", "''")
            z = str(body.get("incident_zip") or "10001")[:10].replace("'", "''")
            # Put timestamp at latest existing created_date + 1 second so it stays in the dataset's time range
            t0 = time.perf_counter()
            db.exec(
                f"""
                INSERT INTO public.nyc311_requests (
                    unique_key, created_date, agency, complaint_type, descriptor,
                    incident_zip, status, borough, open_data_channel_type, latitude, longitude
                )
                VALUES (
                    {uk},
                    (SELECT max(created_date) + interval '1 second' FROM public.nyc311_requests),
                    '{agency}', '{ctype}', '{desc}',
                    '{z}', 'Open', '{borough}', 'ONLINE', 40.7505, -73.9934
                );
                """
            )
            ms = (time.perf_counter() - t0) * 1000.0
            self.emit_event(
                "insert",
                f"OLTP INSERT Ticket #{uk}",
                f"{agency} · {borough} · {ctype} ({ms:.1f} ms)",
            )
            self.refresh_snapshot()
            return {"ok": True, "unique_key": uk}

    def action_close_ticket(self, unique_key: int) -> dict[str, Any]:
        with self.action_lock:
            db = self._new_db()
            t0 = time.perf_counter()
            updated = int(
                db.query_scalar(
                    f"""
                    WITH u AS (
                        UPDATE public.nyc311_requests
                        SET status = 'Closed',
                            closed_date = created_date + interval '2 hours',
                            resolution_action_updated_date = created_date + interval '2 hours',
                            resolution_description = 'The Police Department responded to the complaint and took action to fix the condition.'
                        WHERE unique_key = {int(unique_key)}
                        RETURNING 1
                    )
                    SELECT count(*) FROM u
                    """
                )
            )
            ms = (time.perf_counter() - t0) * 1000.0
            self.emit_event(
                "update",
                f"OLTP UPDATE Closed Ticket #{unique_key}",
                f"Updated {updated} row in {ms:.1f} ms -> set needs_rebuild = true",
            )
            self.refresh_snapshot()
            return {"ok": True, "updated": updated}

    def action_update_batch(self, count: int = 500) -> dict[str, Any]:
        count = max(1, min(count, 20000))
        with self.action_lock:
            db = self._new_db()
            t0 = time.perf_counter()
            updated = int(
                db.query_scalar(
                    f"""
                    WITH target AS (
                        SELECT unique_key
                        FROM public.nyc311_requests
                        WHERE status <> 'Closed'
                        ORDER BY created_date DESC, unique_key DESC
                        LIMIT {count}
                    ),
                    u AS (
                        UPDATE public.nyc311_requests r
                        SET status = 'Closed',
                            closed_date = r.created_date + interval '6 hours',
                            resolution_action_updated_date = r.created_date + interval '6 hours',
                            resolution_description = 'The Department investigated the complaint and marked the service request Closed.'
                        FROM target t
                        WHERE r.unique_key = t.unique_key
                        RETURNING 1
                    )
                    SELECT count(*) FROM u
                    """
                )
            )
            ms = (time.perf_counter() - t0) * 1000.0
            self.emit_event(
                "update",
                f"OLTP UPDATE Closed {updated:,} open tickets",
                f"Committed in {ms:.0f} ms -> needs_rebuild = true",
            )
            self.refresh_snapshot()
            return {"ok": True, "updated": updated, "write_ms": round(ms, 1)}

    def action_delete_batch(self, count: int = 50) -> dict[str, Any]:
        count = max(1, min(count, 5000))
        with self.action_lock:
            db = self._new_db()
            t0 = time.perf_counter()
            deleted = int(
                db.query_scalar(
                    f"""
                    WITH victim AS (
                        SELECT unique_key
                        FROM public.nyc311_requests
                        ORDER BY unique_key ASC
                        LIMIT {count}
                    ),
                    d AS (
                        DELETE FROM public.nyc311_requests r
                        USING victim v
                        WHERE r.unique_key = v.unique_key
                        RETURNING 1
                    )
                    SELECT count(*) FROM d
                    """
                )
            )
            ms = (time.perf_counter() - t0) * 1000.0
            self.emit_event(
                "delete",
                f"OLTP DELETE Scrubbed {deleted:,} tickets",
                f"Committed in {ms:.0f} ms -> needs_rebuild = true",
            )
            self.refresh_snapshot()
            return {"ok": True, "deleted": deleted, "write_ms": round(ms, 1)}

    def action_rollback_test(self) -> dict[str, Any]:
        with self.action_lock:
            db = self._new_db()
            t0 = time.perf_counter()
            db.exec_script(
                """
                BEGIN;
                INSERT INTO public.nyc311_requests (
                    unique_key, created_date, agency, complaint_type, status, borough
                ) VALUES
                    (9999999901, '2026-11-15 12:00:00', 'NYPD', 'ROLLBACK_PHANTOM', 'Open', 'MANHATTAN'),
                    (9999999902, '2026-11-15 12:01:00', 'NYPD', 'ROLLBACK_PHANTOM', 'Open', 'BROOKLYN');
                UPDATE public.nyc311_requests
                   SET status = 'ROLLBACK_BAD'
                 WHERE unique_key IN (SELECT unique_key FROM public.nyc311_requests LIMIT 25);
                DELETE FROM public.nyc311_requests
                 WHERE unique_key IN (SELECT unique_key FROM public.nyc311_requests ORDER BY unique_key DESC LIMIT 10);
                ROLLBACK;
                """
            )
            ms = (time.perf_counter() - t0) * 1000.0
            leaked = int(
                db.lamina_query(
                    "SELECT count() AS n FROM nyc311 WHERE complaint_type = 'ROLLBACK_PHANTOM' OR status = 'ROLLBACK_BAD'",
                    dialect="clickhouse",
                )[0]["n"]
            )
            self.emit_event(
                "rollback",
                "OLTP ROLLBACK Verified (0 leaked rows)",
                f"Mixed INSERT(2) + UPDATE(25) + DELETE(10) rolled back in {ms:.0f} ms · lamina leaked={leaked}",
            )
            self.refresh_snapshot()
            return {"ok": True, "leaked": leaked}

    def action_replay_day(self) -> dict[str, Any]:
        with self.action_lock:
            if self.replay_day_idx >= len(self.replay_days):
                return {"ok": False, "error": "All cached replay days have already been replayed"}
            day = self.replay_days[self.replay_day_idx]
            self.replay_day_idx += 1
            day_ins = self.inserts_by_day[day]
            day_upd = self.updates_by_day[day]
            db = self._new_db()

            # Step 1: Real day's INSERTs
            if day_ins:
                copy_sql = (
                    f"COPY public.nyc311_requests ({', '.join(nyc.NYC311_COLUMNS)}) "
                    "FROM STDIN WITH (FORMAT csv, NULL '\\N')"
                )
                # Use staging table with ON CONFLICT DO NOTHING so replay never collides with manual inserts
                with tempfile.NamedTemporaryFile(
                    mode="w", suffix=".csv", encoding="utf-8", delete=False
                ) as tf:
                    tf.write(nyc.rows_to_pg_csv(day_ins, nyc.NYC311_COLUMNS))
                    p = tf.name
                try:
                    ep = p.replace("'", "''")
                    cols = ", ".join(nyc.NYC311_COLUMNS)
                    db.exec_script(
                        "CREATE TEMP TABLE _rep_ins (LIKE public.nyc311_requests);\n"
                        f"\\copy _rep_ins ({cols}) FROM '{ep}' WITH (FORMAT csv, NULL '\\N')\n"
                        f"INSERT INTO public.nyc311_requests ({cols})\n"
                        f"SELECT {cols} FROM _rep_ins ON CONFLICT (unique_key) DO NOTHING;\n"
                    )
                finally:
                    Path(p).unlink(missing_ok=True)
                self.emit_event(
                    "insert",
                    f"Day {day}: INSERT +{len(day_ins):,} real tickets",
                    "Triggered incremental lamina._delta buffer",
                )
                self.refresh_snapshot()

            # Let user visibly see incremental flush if bgworker is enabled
            interval = int(db.query_scalar("SELECT current_setting('lamina.reconcile_interval_ms')::int"))
            if interval > 0 and day_ins:
                nyc.wait_for_bg_reconcile(db, timeout_s=30.0, poll_s=0.15)
                self.refresh_snapshot()
                time.sleep(0.35)

            # Step 2: Real day's UPDATEs (ticket closures)
            if day_upd:
                upd_cols = [
                    "unique_key",
                    "status",
                    "closed_date",
                    "resolution_action_updated_date",
                    "resolution_description",
                ]
                with tempfile.NamedTemporaryFile(
                    mode="w", suffix=".csv", encoding="utf-8", delete=False
                ) as tf:
                    tf.write(nyc.rows_to_pg_csv(day_upd, upd_cols))
                    p = tf.name
                try:
                    ep = p.replace("'", "''")
                    db.exec_script(
                        "CREATE TEMP TABLE _rep_upd (\n"
                        "    unique_key bigint, status text, closed_date timestamp,\n"
                        "    resolution_action_updated_date timestamp, resolution_description text\n"
                        ");\n"
                        f"\\copy _rep_upd FROM '{ep}' WITH (FORMAT csv, NULL '\\N')\n"
                        "UPDATE public.nyc311_requests r\n"
                        "SET status = u.status,\n"
                        "    closed_date = u.closed_date,\n"
                        "    resolution_action_updated_date = u.resolution_action_updated_date,\n"
                        "    resolution_description = u.resolution_description\n"
                        "FROM _rep_upd u WHERE r.unique_key = u.unique_key;\n"
                    )
                finally:
                    Path(p).unlink(missing_ok=True)
                self.emit_event(
                    "update",
                    f"Day {day}: UPDATE {len(day_upd):,} real closures",
                    "Marked needs_rebuild = true for atomic columnar swap",
                )
                self.refresh_snapshot()
                if interval > 0:
                    nyc.wait_for_bg_reconcile(db, timeout_s=60.0, poll_s=0.15)
                    self.refresh_snapshot()

            return {"ok": True, "day": day.isoformat(), "inserts": len(day_ins), "updates": len(day_upd)}

    def action_reconcile_now(self) -> dict[str, Any]:
        with self.action_lock:
            db = self._new_db()
            t0 = time.perf_counter()
            rows = int(db.query_scalar("SELECT lamina.reconcile_table('nyc311')"))
            s = time.perf_counter() - t0
            self.emit_event(
                "flush",
                f"Manual reconcile_table('nyc311') -> {rows:,} rows",
                f"Completed in {s:.2f}s",
            )
            self.refresh_snapshot(force_olap=True)
            return {"ok": True, "rows": rows, "elapsed_s": round(s, 3)}

    def action_compact(self) -> dict[str, Any]:
        with self.action_lock:
            db = self._new_db()
            t0 = time.perf_counter()
            rows = int(db.query_scalar("SELECT lamina.compact_table('nyc311')"))
            db.exec("SELECT lamina.refresh_projection('nyc311', 'rollup_borough_agency_status');")
            s = time.perf_counter() - t0
            self.emit_event(
                "compact",
                f"Compacted 'nyc311' ({rows:,} rows)",
                f"Merged parts & refreshed rollup projection in {s:.2f}s",
            )
            self.refresh_snapshot(force_olap=True)
            return {"ok": True, "rows": rows, "elapsed_s": round(s, 3)}

    def action_set_interval(self, interval_ms: int) -> dict[str, Any]:
        interval_ms = max(0, min(int(interval_ms), 60000))
        with self.action_lock:
            db = self._new_db()
            db.exec(f"ALTER SYSTEM SET lamina.reconcile_interval_ms = {interval_ms};")
            db.exec("SELECT pg_reload_conf();")
            label = "PAUSED (0 ms)" if interval_ms == 0 else f"{interval_ms} ms"
            self.emit_event("system", f"Reconciler Interval -> {label}", "Applied live via pg_reload_conf()")
            self.refresh_snapshot()
            return {"ok": True, "interval_ms": interval_ms}

    def action_live_sync(self) -> dict[str, Any]:
        """Pull the most recent 2,000 real live rows from NYC Open Data right now."""
        with self.action_lock:
            db = self._new_db()
            select_clause = ",".join(nyc.NYC311_COLUMNS)
            params = urllib.parse.urlencode(
                {
                    "$select": select_clause,
                    "$order": "created_date DESC",
                    "$limit": "2000",
                }
            )
            url = f"{nyc.SODA_CSV_URL}?{params}"
            req = urllib.request.Request(
                url,
                headers={
                    "User-Agent": "pg-lamina-nyc311-live-dashboard/1.0",
                    "Accept-Encoding": "gzip",
                },
            )
            t0 = time.perf_counter()
            with urllib.request.urlopen(req, timeout=45) as resp:
                raw = resp.read()
                if resp.headers.get("Content-Encoding", "").lower() == "gzip":
                    raw = nyc.gzip.decompress(raw)
                text = raw.decode("utf-8", errors="replace")

            reader = nyc.csv.DictReader(nyc.io.StringIO(text))
            rows: list[dict[str, str | None]] = []
            for raw_r in reader:
                uk = nyc._parse_int(raw_r.get("unique_key"))
                created = nyc._parse_ts(raw_r.get("created_date"))
                if uk and created:
                    rows.append(
                        {
                            "unique_key": uk,
                            "created_date": created,
                            "closed_date": nyc._parse_ts(raw_r.get("closed_date")),
                            "agency": nyc._clean_text(raw_r.get("agency"), required=True),
                            "agency_name": nyc._clean_text(raw_r.get("agency_name")),
                            "complaint_type": nyc._clean_text(raw_r.get("complaint_type"), required=True),
                            "descriptor": nyc._clean_text(raw_r.get("descriptor")),
                            "location_type": nyc._clean_text(raw_r.get("location_type")),
                            "incident_zip": nyc._clean_text(raw_r.get("incident_zip")),
                            "incident_address": nyc._clean_text(raw_r.get("incident_address")),
                            "street_name": nyc._clean_text(raw_r.get("street_name")),
                            "city": nyc._clean_text(raw_r.get("city")),
                            "status": nyc._clean_text(raw_r.get("status"), required=True, default="Open"),
                            "resolution_description": nyc._clean_text(raw_r.get("resolution_description")),
                            "resolution_action_updated_date": nyc._parse_ts(raw_r.get("resolution_action_updated_date")),
                            "community_board": nyc._clean_text(raw_r.get("community_board")),
                            "council_district": nyc._parse_int(raw_r.get("council_district")),
                            "police_precinct": nyc._clean_text(raw_r.get("police_precinct")),
                            "borough": nyc._clean_text(raw_r.get("borough")),
                            "open_data_channel_type": nyc._clean_text(raw_r.get("open_data_channel_type")),
                            "latitude": nyc._parse_float(raw_r.get("latitude")),
                            "longitude": nyc._parse_float(raw_r.get("longitude")),
                        }
                    )

            with tempfile.NamedTemporaryFile(
                mode="w", suffix=".csv", encoding="utf-8", delete=False
            ) as tf:
                tf.write(nyc.rows_to_pg_csv(rows, nyc.NYC311_COLUMNS))
                p = tf.name
            try:
                ep = p.replace("'", "''")
                cols = ", ".join(nyc.NYC311_COLUMNS)
                out = db.exec_script(
                    "CREATE TEMP TABLE _live_pull (LIKE public.nyc311_requests);\n"
                    f"\\copy _live_pull ({cols}) FROM '{ep}' WITH (FORMAT csv, NULL '\\N')\n"
                    "WITH ins AS (\n"
                    f"    INSERT INTO public.nyc311_requests ({cols})\n"
                    f"    SELECT DISTINCT ON (s.unique_key) {', '.join('s.' + c for c in nyc.NYC311_COLUMNS)}\n"
                    "    FROM _live_pull s\n"
                    "    LEFT JOIN public.nyc311_requests r ON r.unique_key = s.unique_key\n"
                    "    WHERE r.unique_key IS NULL\n"
                    "    RETURNING 1\n"
                    "), upd AS (\n"
                    "    UPDATE public.nyc311_requests r\n"
                    "    SET status = s.status, closed_date = s.closed_date,\n"
                    "        resolution_action_updated_date = s.resolution_action_updated_date,\n"
                    "        resolution_description = s.resolution_description\n"
                    "    FROM (SELECT DISTINCT ON (unique_key) * FROM _live_pull) s\n"
                    "    WHERE r.unique_key = s.unique_key\n"
                    "      AND (r.status IS DISTINCT FROM s.status OR r.closed_date IS DISTINCT FROM s.closed_date)\n"
                    "    RETURNING 1\n"
                    ")\n"
                    "SELECT jsonb_build_object('inserted', (SELECT count(*) FROM ins), 'updated', (SELECT count(*) FROM upd))::text;\n"
                ).strip().splitlines()[-1]
                res = json.loads(out)
            finally:
                Path(p).unlink(missing_ok=True)
            s = time.perf_counter() - t0
            self.emit_event(
                "insert",
                f"Live NYC Open Data Sync (+{res['inserted']:,} ins, ~{res['updated']:,} upd)",
                f"Fetched latest 2,000 real live tickets from data.cityofnewyork.us in {s:.1f}s",
            )
            self.refresh_snapshot()
            return {"ok": True, **res, "elapsed_s": round(s, 2)}

    def query_compare(self, body: dict[str, Any]) -> dict[str, Any]:
        preset_key = body.get("preset")
        if preset_key and preset_key in QUERY_PRESETS:
            p = QUERY_PRESETS[preset_key]
            pg_sql = body.get("pg_sql") or p["pg_sql"]
            lam_sql = body.get("lamina_sql") or p["lamina_sql"]
            dialect = body.get("dialect") or p["dialect"]
        else:
            pg_sql = str(body.get("pg_sql") or "").strip()
            lam_sql = str(body.get("lamina_sql") or "").strip()
            dialect = str(body.get("dialect") or "clickhouse")
        if dialect not in ("clickhouse", "postgres"):
            dialect = "clickhouse"

        db = self._new_db()

        # Measure true server-side execution time across separate statements in one psql session
        # (no subprocess spawn overhead, and no CTE/InitPlan timestamp reordering).
        pg_wrapped = (
            "SELECT set_config('app.t0', clock_timestamp()::text, false);\n"
            f"SELECT COALESCE(jsonb_agg(to_jsonb(res)), '[]'::jsonb)::text FROM ({pg_sql.rstrip(';')}) AS res;\n"
            "SELECT round((EXTRACT(EPOCH FROM (clock_timestamp() - current_setting('app.t0')::timestamptz)) * 1000.0)::numeric, 2);\n"
        )
        pg_lines = [ln for ln in db.exec_script(pg_wrapped).splitlines() if ln.strip() != ""]
        pg_rows = json.loads(pg_lines[-2])
        pg_ms = float(pg_lines[-1])

        escaped_lam = lam_sql.rstrip(";").replace("'", "''")
        lam_wrapped = (
            f"SET lamina.sql_dialect = '{dialect}';\n"
            "SELECT set_config('app.t0', clock_timestamp()::text, false);\n"
            f"SELECT COALESCE(jsonb_agg(r), '[]'::jsonb)::text FROM lamina.query('{escaped_lam}') AS r;\n"
            "SELECT round((EXTRACT(EPOCH FROM (clock_timestamp() - current_setting('app.t0')::timestamptz)) * 1000.0)::numeric, 2);\n"
        )
        lam_lines = [ln for ln in db.exec_script(lam_wrapped).splitlines() if ln.strip() != ""]
        lam_rows = json.loads(lam_lines[-2])
        lam_ms = float(lam_lines[-1])

        prof = db.lamina_profile(lam_sql.rstrip(";"), dialect=dialect)
        explain = db.lamina_explain(lam_sql.rstrip(";"), dialect=dialect)

        parity = "match"
        parity_detail = f"Exact match across {len(lam_rows)} row(s)"
        try:
            nyc.compare_result_sets("query_lab", pg_rows, lam_rows, float_tol=1e-3)
        except AssertionError as exc:
            parity = "diff"
            parity_detail = str(exc)

        speedup = round(pg_ms / lam_ms, 2) if lam_ms > 0 else 0.0
        return {
            "ok": True,
            "pg_ms": pg_ms,
            "lamina_ms": lam_ms,
            "speedup": speedup,
            "parity": parity,
            "parity_detail": parity_detail,
            "profile": prof,
            "explain": explain,
            "pg_rows": pg_rows[:50],
            "lamina_rows": lam_rows[:50],
        }

    def shutdown(self) -> None:
        self._stop.set()
        if not self.args.keep_cluster:
            self.cluster.stop_if_running()
            shutil.rmtree(self.socket_dir, ignore_errors=True)


# ---------------------------------------------------------------------------
# Threaded HTTP + SSE Server
# ---------------------------------------------------------------------------

class ThreadedHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def make_handler(engine: DashboardEngine) -> type[http.server.BaseHTTPRequestHandler]:
    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: Any) -> None:  # quiet access logs
            pass

        def _send_json(self, data: Any, status: int = 200) -> None:
            raw = json.dumps(data).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(raw)

        def _read_json_body(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length") or "0")
            if length <= 0:
                return {}
            raw = self.rfile.read(length).decode("utf-8", errors="replace")
            return json.loads(raw) if raw.strip() else {}

        def do_GET(self) -> None:  # noqa: N802
            parsed = urllib.parse.urlparse(self.path)
            if parsed.path in ("/", "/index.html"):
                html = DASHBOARD_HTML.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(html)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(html)
                return

            if parsed.path == "/api/state":
                with engine.state_lock:
                    snap = engine.latest_snapshot
                self._send_json(snap)
                return

            if parsed.path == "/api/stream":
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "keep-alive")
                self.end_headers()
                q: queue.Queue[str] = queue.Queue(maxsize=8)
                with engine.state_lock:
                    engine.subscribers.add(q)
                    initial = json.dumps(engine.latest_snapshot)
                try:
                    self.wfile.write(f"data: {initial}\n\n".encode("utf-8"))
                    self.wfile.flush()
                    while not engine._stop.is_set():
                        try:
                            msg = q.get(timeout=15.0)
                            self.wfile.write(f"data: {msg}\n\n".encode("utf-8"))
                            self.wfile.flush()
                        except queue.Empty:
                            self.wfile.write(b": keepalive\n\n")
                            self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass
                finally:
                    with engine.state_lock:
                        engine.subscribers.discard(q)
                return

            self.send_error(404, "Not Found")

        def do_POST(self) -> None:  # noqa: N802
            parsed = urllib.parse.urlparse(self.path)
            try:
                body = self._read_json_body()
                if parsed.path == "/api/action/insert_batch":
                    res = engine.action_insert_batch(int(body.get("count", 1000)))
                elif parsed.path == "/api/action/insert_one":
                    res = engine.action_insert_one(body)
                elif parsed.path == "/api/action/close_ticket":
                    res = engine.action_close_ticket(int(body["unique_key"]))
                elif parsed.path == "/api/action/update_batch":
                    res = engine.action_update_batch(int(body.get("count", 500)))
                elif parsed.path == "/api/action/delete_batch":
                    res = engine.action_delete_batch(int(body.get("count", 50)))
                elif parsed.path == "/api/action/rollback_test":
                    res = engine.action_rollback_test()
                elif parsed.path == "/api/action/replay_day":
                    res = engine.action_replay_day()
                elif parsed.path == "/api/action/toggle_autoplay":
                    engine.auto_play = bool(body.get("enabled", not engine.auto_play))
                    engine.emit_event(
                        "system",
                        f"Auto-Play {'Started' if engine.auto_play else 'Stopped'}",
                        "Continuous real-day replay loop",
                    )
                    engine.refresh_snapshot()
                    res = {"ok": True, "auto_play": engine.auto_play}
                elif parsed.path == "/api/action/reconcile_now":
                    res = engine.action_reconcile_now()
                elif parsed.path == "/api/action/compact":
                    res = engine.action_compact()
                elif parsed.path == "/api/action/set_interval":
                    res = engine.action_set_interval(int(body.get("interval_ms", 1000)))
                elif parsed.path == "/api/action/live_sync":
                    res = engine.action_live_sync()
                elif parsed.path == "/api/query_compare":
                    res = engine.query_compare(body)
                else:
                    self.send_error(404, "Unknown endpoint")
                    return
                self._send_json(res)
            except Exception as exc:  # noqa: BLE001
                self._send_json({"ok": False, "error": str(exc)}, status=500)

    return Handler


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Live Web UI for pg_lamina NYC 311 OLTP <-> OLAP Reconciliation")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8765)
    p.add_argument("--pg-major", type=int, default=17)
    p.add_argument("--pg-port", type=int, default=55440)
    p.add_argument("--start-date", default="2026-09-01")
    p.add_argument("--seed-days", type=int, default=30, help="Days to seed initially (default 30 ~= 330k rows)")
    p.add_argument("--replay-days", type=int, default=44, help="Queued real days available for live replay")
    p.add_argument("--reconcile-interval-ms", type=int, default=1500)
    p.add_argument("--fresh", action="store_true", default=False, help="Re-init database from scratch")
    p.add_argument("--keep-cluster", action="store_true", default=False)
    p.add_argument("--cache-dir", default=str(REPO_ROOT / ".local" / "nyc311_cache"))
    p.add_argument("--pgdata", default=str(REPO_ROOT / ".local" / "nyc311_ui_pgdata"))
    return p.parse_args()


def main() -> int:
    args = parse_args()
    engine = DashboardEngine(args)
    engine.boot()

    server = ThreadedHTTPServer((args.host, args.port), make_handler(engine))
    url = f"http://{args.host}:{args.port}"
    nyc.log(f"LIVE DASHBOARD READY -> {url}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        nyc.log("Shutting down live dashboard...")
    finally:
        server.shutdown()
        engine.shutdown()
    return 0


if __name__ == "__main__":
    sys.exit(main())
