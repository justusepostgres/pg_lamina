"""Multi-session threading, barrier synchronization, and pg_stat_activity polling helpers."""
from __future__ import annotations

from dataclasses import dataclass
import json
import threading
import time
from typing import Any, Callable, Sequence, TypeVar
import uuid

from .pg_client import PgConfig, PostgresSession, query_jsonb, sql_literal

T = TypeVar("T")


@dataclass(frozen=True)
class WorkerTask:
    name: str
    fn: Callable[[], Any]


@dataclass(frozen=True)
class TaskOutcome:
    name: str
    ok: bool
    result: Any = None
    error: BaseException | None = None
    elapsed_s: float = 0.0


def run_concurrent(
    tasks: Sequence[WorkerTask],
    *,
    use_barrier: bool = True,
    timeout: float = 60.0,
) -> list[TaskOutcome]:
    """Execute worker callables concurrently using threading.Thread and optional Barrier."""
    if not tasks:
        return []
    barrier = threading.Barrier(len(tasks), timeout=timeout) if use_barrier else None
    outcomes: list[TaskOutcome | None] = [None] * len(tasks)

    def _runner(idx: int, task: WorkerTask) -> None:
        t0 = time.monotonic()
        try:
            if barrier is not None:
                barrier.wait()
            res = task.fn()
            outcomes[idx] = TaskOutcome(
                name=task.name,
                ok=True,
                result=res,
                elapsed_s=time.monotonic() - t0,
            )
        except BaseException as exc:
            outcomes[idx] = TaskOutcome(
                name=task.name,
                ok=False,
                error=exc,
                elapsed_s=time.monotonic() - t0,
            )

    threads = [
        threading.Thread(target=_runner, args=(i, t), name=f"e2e-{t.name}", daemon=True)
        for i, t in enumerate(tasks)
    ]
    for th in threads:
        th.start()
    deadline = time.monotonic() + timeout
    for th in threads:
        remaining = max(0.05, deadline - time.monotonic())
        th.join(timeout=remaining)

    final: list[TaskOutcome] = []
    for i, task in enumerate(tasks):
        out = outcomes[i]
        if out is None:
            final.append(
                TaskOutcome(
                    name=task.name,
                    ok=False,
                    error=TimeoutError(f"Concurrent task {task.name!r} did not finish within {timeout}s"),
                    elapsed_s=timeout,
                )
            )
        else:
            final.append(out)
    return final


def wait_until(
    predicate: Callable[[], T | None],
    *,
    timeout: float = 10.0,
    poll_interval: float = 0.08,
    desc: str = "condition",
) -> T:
    """Poll predicate until it returns a non-None truthy value or raise TimeoutError."""
    deadline = time.monotonic() + timeout
    last_err: BaseException | None = None
    while time.monotonic() < deadline:
        try:
            val = predicate()
            if val:
                return val
        except BaseException as exc:
            last_err = exc
        time.sleep(poll_interval)
    if last_err is not None:
        raise TimeoutError(f"Timed out waiting for {desc} after {timeout}s (last error: {last_err})") from last_err
    raise TimeoutError(f"Timed out waiting for {desc} after {timeout}s")


def wait_for_session_state(
    cfg: PgConfig,
    app_name: str,
    *,
    state: str | None = None,
    wait_event_type: str | None = None,
    query_substr: str | None = None,
    timeout: float = 10.0,
    poll_interval: float = 0.05,
) -> dict[str, Any]:
    """Poll pg_stat_activity until a backend with application_name reaches the desired state."""
    clauses = [f"application_name = {sql_literal(app_name)}", "pid <> pg_backend_pid()"]
    if state is not None:
        clauses.append(f"state = {sql_literal(state)}")
    if wait_event_type is not None:
        clauses.append(f"wait_event_type = {sql_literal(wait_event_type)}")
    if query_substr is not None:
        clauses.append(f"strpos(query, {sql_literal(query_substr)}) > 0")
    sql = (
        "SELECT row_to_json(r)::text FROM ("
        "SELECT pid, state, wait_event_type, wait_event, query "
        f"FROM pg_stat_activity WHERE {' AND '.join(clauses)} LIMIT 1"
        ") r;"
    )

    def _probe() -> dict[str, Any] | None:
        rows = query_jsonb(cfg, sql, timeout=10.0)
        return rows[0] if rows else None

    return wait_until(
        _probe,
        timeout=timeout,
        poll_interval=poll_interval,
        desc=f"pg_stat_activity({app_name}, state={state}, wait={wait_event_type})",
    )


def run_concurrent_insert_during_rebuild(
    cfg: PgConfig,
    *,
    schema: str,
    table_name: str,
    lamina_name: str,
    sleep_seconds: float = 1.5,
    insert_sql: str,
    database: str | None = None,
) -> tuple[TaskOutcome, TaskOutcome]:
    """Deterministically race a concurrent INSERT against a slow rebuild reconcile_table (Bug #2)."""
    db = database or cfg.database
    db_cfg = cfg.with_database(db)
    run_tag = uuid.uuid4().hex[:8]
    app_reconciler = f"pgl_reconcile_{run_tag}"
    app_writer = f"pgl_writer_{run_tag}"

    reconcile_entered = threading.Event()

    def _session1_reconcile() -> str:
        with PostgresSession(db_cfg, application_name=app_reconciler) as s1:
            try:
                s1.execute(f'SET search_path TO "{schema}", public;')
                s1.execute("BEGIN;")
            finally:
                reconcile_entered.set()
            s1.execute(
                "DO $pgl_conc$ BEGIN "
                f"PERFORM lamina.reconcile_table({sql_literal(lamina_name)}); "
                f"PERFORM pg_sleep({sleep_seconds}); "
                "END $pgl_conc$;"
            )
            s1.execute("COMMIT;")
        return "committed"

    def _session2_insert() -> str:
        with PostgresSession(db_cfg, application_name=app_writer) as s2:
            s2.execute(f'SET search_path TO "{schema}", public;')
            if not reconcile_entered.wait(timeout=10.0):
                raise TimeoutError("Session 1 did not begin transaction")
            # Wait until Session 1 is actively executing inside the DO block (reconcile_table + pg_sleep)
            wait_for_session_state(
                db_cfg,
                app_reconciler,
                state="active",
                query_substr="reconcile_table",
                timeout=10.0,
                poll_interval=0.04,
            )
            # Small stagger so reconcile_table acquires FOR UPDATE on sync_state before INSERT arrives
            time.sleep(0.25)
            s2.execute(insert_sql)
        return "inserted"

    outcomes = run_concurrent(
        [
            WorkerTask("session1_reconcile", _session1_reconcile),
            WorkerTask("session2_insert", _session2_insert),
        ],
        use_barrier=True,
        timeout=max(30.0, sleep_seconds + 20.0),
    )
    return outcomes[0], outcomes[1]
