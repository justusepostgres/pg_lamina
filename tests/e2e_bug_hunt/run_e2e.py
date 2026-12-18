"""CLI runner for pg_lamina v0.4 E2E Bug Hunt test suite (stdlib-only)."""
from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
import fnmatch
import json
from pathlib import Path
import sys
import time
import unittest
from typing import Sequence

from .cluster import EphemeralCluster
from .pg_client import REPO_ROOT, createdb
from .registry import ALL_BUG_IDS, REGISTRY, TestCase, TestContext, TestSkip


FIXTURES_DIR = REPO_ROOT / "tests" / "fixtures"


def load_all_cases() -> None:
    """Import all Tier 1–5 modules so tests register in REGISTRY."""
    from . import cases_tier1, cases_tier2, cases_tier3, cases_tier4, cases_tier5  # noqa: F401


@dataclass
class CaseResult:
    test_id: str
    tier: int
    bug_ids: list[str]
    name: str
    status: str  # PASS | ORACLE_PASS | SKIP | FAIL
    elapsed_s: float
    message: str = ""


def _parse_bugs(raw_bugs: Sequence[str] | None) -> list[str] | None:
    if not raw_bugs:
        return None
    out: list[str] = []
    for item in raw_bugs:
        for tok in item.split(","):
            tok = tok.strip().upper()
            if not tok:
                continue
            if tok not in ALL_BUG_IDS:
                raise SystemExit(f"Invalid bug ID {tok!r}; expected one of {', '.join(ALL_BUG_IDS)}")
            out.append(tok)
    return out or None


def _matches_pattern(case: TestCase, pattern: str | None) -> bool:
    if not pattern:
        return True
    p = pattern.lower()
    return (
        p in case.test_id.lower()
        or p in case.name.lower()
        or fnmatch.fnmatch(case.test_id.lower(), p)
        or fnmatch.fnmatch(case.name.lower(), p)
    )


def _select_cases(
    *,
    tier_arg: str,
    bugs: Sequence[str] | None,
    pattern: str | None,
) -> list[TestCase]:
    tiers = None if tier_arg == "all" else [int(tier_arg)]
    candidates = REGISTRY.filter_cases(tiers=tiers, bugs=bugs)
    return [c for c in candidates if _matches_pattern(c, pattern)]


def _print_list(cases: Sequence[TestCase]) -> None:
    by_tier: dict[int, int] = {1: 0, 2: 0, 3: 0, 4: 0, 5: 0}
    by_bug: dict[str, int] = {b: 0 for b in ALL_BUG_IDS}
    for c in cases:
        by_tier[c.tier] = by_tier.get(c.tier, 0) + 1
        for b in c.bug_ids:
            by_bug[b] = by_bug.get(b, 0) + 1
        bugs_str = ",".join(c.bug_ids)
        flags = []
        if c.requires_extension:
            flags.append("ext")
        if c.requires_bgworker:
            flags.append("bgw")
        if c.requires_long_pgdata:
            flags.append("long_pgdata")
        flag_s = f" [{','.join(flags)}]" if flags else ""
        print(f"{c.test_id:<10} T{c.tier} [{bugs_str:<16}] {c.name}{flag_s}")

    print("-" * 72)
    print(
        f"Total: {len(cases)} tests "
        f"(Tier 1={by_tier[1]}, Tier 2={by_tier[2]}, Tier 3={by_tier[3]}, Tier 4={by_tier[4]}, Tier 5={by_tier[5]})"
    )
    print("Bug coverage: " + ", ".join(f"{b}:{by_bug[b]}" for b in ALL_BUG_IDS))


def _run_self_test() -> int:
    suite = unittest.defaultTestLoader.loadTestsFromName("tests.e2e_bug_hunt.test_harness_unit")
    runner = unittest.TextTestRunner(verbosity=2)
    res = runner.run(suite)
    return 0 if res.wasSuccessful() else 1


def _run_smoke_concurrent(args: argparse.Namespace) -> int:
    """Ephemeral PG17 concurrency smoke test for DO $pgl_conc$ + wait_for_session_state."""
    import threading
    import uuid
    from .concurrent import WorkerTask, run_concurrent, wait_for_session_state
    from .pg_client import PostgresSession, query_scalar, run_sql

    cluster = EphemeralCluster(
        profile="oracle_only",
        pg_bin=args.pg_bin,
        port=args.port,
        allow_dev_port=args.allow_dev_port,
        keep_tmp=args.keep_tmp,
        reconcile_interval_ms=0,
    )
    try:
        cluster.start(verify_bgworkers=False)
        db_cfg = cluster.base_config("postgres")
        run_sql(db_cfg, "CREATE TABLE smoke_lock (id int PRIMARY KEY, val int); INSERT INTO smoke_lock VALUES (1, 1);")
        tag = uuid.uuid4().hex[:8]
        app_s1 = f"pgl_smoke_s1_{tag}"
        app_s2 = f"pgl_smoke_s2_{tag}"
        entered = threading.Event()

        def _s1() -> str:
            with PostgresSession(db_cfg, application_name=app_s1) as s1:
                try:
                    s1.execute("BEGIN;")
                    s1.execute("SELECT id FROM smoke_lock WHERE id = 1 FOR UPDATE;")
                finally:
                    entered.set()
                s1.execute(
                    "DO $pgl_conc$ BEGIN "
                    "PERFORM pg_catalog.abs(1) /* lamina.reconcile_table('smoke') */; "
                    "PERFORM pg_sleep(0.8); "
                    "END $pgl_conc$;"
                )
                s1.execute("COMMIT;")
            return "committed"

        def _s2() -> dict[str, object]:
            with PostgresSession(db_cfg, application_name=app_s2) as s2:
                if not entered.wait(timeout=10.0):
                    raise TimeoutError("Smoke Session 1 did not begin transaction")
                row = wait_for_session_state(
                    db_cfg,
                    app_s1,
                    state="active",
                    query_substr="reconcile_table",
                    timeout=3.0,
                    poll_interval=0.04,
                )
                s2.execute("UPDATE smoke_lock SET val = val + 1 WHERE id = 1;")
            return row

        outcomes = run_concurrent(
            [WorkerTask("smoke_s1", _s1), WorkerTask("smoke_s2", _s2)],
            use_barrier=True,
            timeout=15.0,
        )
        for o in outcomes:
            if not o.ok:
                print(f"[FAIL] --smoke-concurrent {o.name}: {o.error}", file=sys.stderr)
                return 1
        final_val = query_scalar(db_cfg, "SELECT val FROM smoke_lock WHERE id = 1;")
        if final_val != "2":
            print(f"[FAIL] --smoke-concurrent expected val=2, got {final_val!r}", file=sys.stderr)
            return 1
        print(
            f"[PASS] --smoke-concurrent: s1={outcomes[0].result} ({outcomes[0].elapsed_s:.3f}s), "
            f"s2 detected active query in {outcomes[1].elapsed_s:.3f}s, val={final_val}"
        )
        return 0
    finally:
        cluster.cleanup()


def _create_standard_cluster(args: argparse.Namespace, *, profile: str) -> EphemeralCluster:
    return EphemeralCluster(
        profile=profile,
        pg_bin=args.pg_bin,
        port=args.port,
        allow_dev_port=args.allow_dev_port,
        keep_tmp=args.keep_tmp,
        reconcile_interval_ms=0,
    )


def _create_long_cluster(args: argparse.Namespace) -> EphemeralCluster:
    return EphemeralCluster(
        profile="long_pgdata",
        pg_bin=args.pg_bin,
        allow_dev_port=args.allow_dev_port,
        keep_tmp=args.keep_tmp,
        reconcile_interval_ms=200,
    )


def _run_suite(args: argparse.Namespace) -> int:
    load_all_cases()
    bugs = _parse_bugs(args.bug)
    cases = _select_cases(tier_arg=args.tier, bugs=bugs, pattern=args.test)

    if args.list:
        _print_list(cases)
        return 0

    if not cases:
        print("No tests matched selection filters.", file=sys.stderr)
        return 1

    profile = "oracle_only" if args.oracle_only else "standard"
    cluster = _create_standard_cluster(args, profile=profile)
    long_cluster_holder: list[EphemeralCluster] = []

    def _get_long_cluster() -> EphemeralCluster:
        if not long_cluster_holder:
            lcl = _create_long_cluster(args)
            lcl.start(verify_bgworkers=True)
            long_cluster_holder.append(lcl)
        return long_cluster_holder[0]

    results: list[CaseResult] = []
    try:
        cluster.start(verify_bgworkers=(not args.oracle_only))
        work_db = "e2e_work"
        createdb(cluster.base_config("postgres"), work_db)
        if not args.oracle_only:
            from .pg_client import run_sql

            run_sql(cluster.base_config(work_db), "CREATE EXTENSION IF NOT EXISTS pg_lamina;")

        for case in cases:
            t0 = time.monotonic()
            if args.oracle_only and (case.requires_extension or case.requires_bgworker or case.requires_long_pgdata):
                elapsed = time.monotonic() - t0
                results.append(
                    CaseResult(
                        test_id=case.test_id,
                        tier=case.tier,
                        bug_ids=list(case.bug_ids),
                        name=case.name,
                        status="SKIP",
                        elapsed_s=elapsed,
                        message="oracle-only: requires pg_lamina extension/bgworker",
                    )
                )
                print(f"[SKIP] {case.test_id} {case.name} (oracle-only)")
                continue

            ctx = TestContext(
                cluster=cluster,
                oracle_only=args.oracle_only,
                fixtures_dir=FIXTURES_DIR,
                long_cluster_factory=_get_long_cluster,
                default_db=work_db,
            )
            try:
                case.fn(ctx)
                elapsed = time.monotonic() - t0
                status = "ORACLE_PASS" if args.oracle_only else "PASS"
                results.append(
                    CaseResult(
                        test_id=case.test_id,
                        tier=case.tier,
                        bug_ids=list(case.bug_ids),
                        name=case.name,
                        status=status,
                        elapsed_s=elapsed,
                    )
                )
                print(f"[{status}] {case.test_id} {case.name} ({elapsed:.2f}s)")
            except TestSkip as exc:
                elapsed = time.monotonic() - t0
                results.append(
                    CaseResult(
                        test_id=case.test_id,
                        tier=case.tier,
                        bug_ids=list(case.bug_ids),
                        name=case.name,
                        status="SKIP",
                        elapsed_s=elapsed,
                        message=str(exc),
                    )
                )
                print(f"[SKIP] {case.test_id} {case.name} ({exc})")
            except BaseException as exc:
                elapsed = time.monotonic() - t0
                results.append(
                    CaseResult(
                        test_id=case.test_id,
                        tier=case.tier,
                        bug_ids=list(case.bug_ids),
                        name=case.name,
                        status="FAIL",
                        elapsed_s=elapsed,
                        message=str(exc),
                    )
                )
                print(f"[FAIL] {case.test_id} {case.name} ({elapsed:.2f}s): {exc}", file=sys.stderr)
            finally:
                ctx.cleanup()
    finally:
        for lcl in long_cluster_holder:
            if args.keep_tmp:
                print(
                    f"[KEEP_TMP] long_cluster pgdata={lcl.pgdata} sock={lcl.sock_dir} log={lcl.log_file}"
                )
            lcl.cleanup()
        if args.keep_tmp:
            print(
                f"[KEEP_TMP] cluster pgdata={cluster.pgdata} sock={cluster.sock_dir} log={cluster.log_file}"
            )
        cluster.cleanup()

    passed = sum(1 for r in results if r.status in ("PASS", "ORACLE_PASS"))
    skipped = sum(1 for r in results if r.status == "SKIP")
    failed = sum(1 for r in results if r.status == "FAIL")
    print("=" * 72)
    print(f"Summary: total={len(results)} passed={passed} skipped={skipped} failed={failed}")

    if args.json_report:
        report_path = Path(args.json_report)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "mode": "oracle_only" if args.oracle_only else "full",
            "summary": {
                "total": len(results),
                "passed": passed,
                "skipped": skipped,
                "failed": failed,
            },
            "results": [asdict(r) for r in results],
        }
        report_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    return 0 if failed == 0 else 1


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="python3 -m tests.e2e_bug_hunt.run_e2e",
        description="pg_lamina v0.4 E2E Bug Hunt test runner (stdlib-only)",
    )
    p.add_argument("--tier", choices=("1", "2", "3", "4", "5", "all"), default="all")
    p.add_argument("--bug", action="append", help="Bug ID filter (B01..B18), repeatable or comma-separated")
    p.add_argument("--test", help="Test ID / name substring or glob pattern")
    p.add_argument("--oracle-only", action="store_true", help="Run PG17 oracle SQL queries without pg_lamina loaded")
    p.add_argument("--port", type=int, help="Explicit cluster port (55437 rejected unless --allow-dev-port)")
    p.add_argument("--allow-dev-port", action="store_true", help="Allow dev-cluster port 55437")
    p.add_argument("--keep-tmp", action="store_true", help="Preserve ephemeral /tmp/pgl_e2e_* directories on exit")
    p.add_argument("--pg-bin", help="Override PostgreSQL 17 bin directory")
    p.add_argument("--self-test", action="store_true", help="Run offline unit tests for oracle, cluster, and registry")
    p.add_argument(
        "--smoke-concurrent",
        action="store_true",
        help="Run ephemeral PG17 concurrency smoke test for DO $pgl_conc$ + wait_for_session_state",
    )
    p.add_argument("--list", action="store_true", help="List matching tests and bug coverage matrix")
    p.add_argument("--json-report", help="Write structured JSON test report to path")
    return p


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.self_test:
        return _run_self_test()
    if args.smoke_concurrent:
        return _run_smoke_concurrent(args)
    return _run_suite(args)


if __name__ == "__main__":
    raise SystemExit(main())
