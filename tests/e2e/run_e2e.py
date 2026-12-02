#!/usr/bin/env python3
"""Opaque-box 4-tier E2E test runner for pg_lamina."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
import time
import traceback
import unittest
import uuid


if __package__ in (None, ""):
    _REPO_ROOT = Path(__file__).resolve().parents[2]
    if str(_REPO_ROOT) not in sys.path:
        sys.path.insert(0, str(_REPO_ROOT))
    __package__ = "tests.e2e"

from . import cases_tier1, cases_tier2, cases_tier3, cases_tier4  # noqa: F401
from .isolation import TestContext
from .pg_client import PgConfig, createdb, dropdb, run_psql
from .registry import FEATURES, REGISTRY, SkipTest, TestCase, TestResult


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Opaque-box 4-tier E2E test runner for pg_lamina",
    )
    parser.add_argument(
        "--tier",
        choices=["1", "2", "3", "4", "all"],
        default="all",
        help="Test tier to execute (default: all)",
    )
    parser.add_argument(
        "--feature",
        help="Filter by feature ID (e.g. F01..F11)",
    )
    parser.add_argument(
        "--test",
        dest="test_pattern",
        help="Filter by test ID glob or substring",
    )
    parser.add_argument(
        "--list",
        action="store_true",
        help="List matching tests and coverage counts without connecting to PostgreSQL",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="Run offline unit tests for oracle, isolation, pg_client, and runner",
    )
    parser.add_argument(
        "--json-report",
        type=Path,
        help="Write structured JSON test results to this path",
    )
    parser.add_argument(
        "--keep-schemas",
        action="store_true",
        help="Preserve per-test schemas and scratch DBs after test completion",
    )
    parser.add_argument(
        "--keep-db",
        action="store_true",
        help="Reuse existing PGDATABASE instead of dropping/recreating it before running",
    )
    parser.add_argument("--pg-bin", help="Path to PostgreSQL bin directory")
    parser.add_argument("--host", help="PostgreSQL host / socket dir (PGHOST)")
    parser.add_argument("--port", help="PostgreSQL port (PGPORT)")
    parser.add_argument("--user", help="PostgreSQL user (PGUSER)")
    parser.add_argument("--database", help="Target E2E database (PGDATABASE)")
    return parser


def select_cases(args: argparse.Namespace) -> list[TestCase]:
    tier_int = None if args.tier == "all" else int(args.tier)
    if args.feature and args.feature.upper() not in FEATURES:
        raise SystemExit(f"Unknown feature {args.feature!r}. Valid: {', '.join(sorted(FEATURES))}")
    return REGISTRY.filter(
        tier=tier_int,
        feature=args.feature,
        pattern=args.test_pattern,
    )


def format_list_output(selected: list[TestCase]) -> str:
    counts = REGISTRY.summary_counts()
    lines: list[str] = []
    lines.append(f"pg_lamina E2E Suite — {len(selected)} selected / {counts['total']} total")
    lines.append("")
    for tc in selected:
        rel = f" (also: {', '.join(tc.related_features)})" if tc.related_features else ""
        lines.append(f"  [T{tc.tier}] [{tc.feature}] {tc.id}{rel} — {tc.description}")
    lines.append("")
    lines.append("Coverage Matrix (primary + cross-feature Tier 3/4 participation):")
    lines.append("  Feature  T1  T2  T3  T4")
    by_ft = counts["by_feature_tier"]
    assert isinstance(by_ft, dict)
    for feat in sorted(FEATURES):
        row = by_ft[feat]
        lines.append(f"  {feat}      {row[1]:>2}  {row[2]:>2}  {row[3]:>2}  {row[4]:>2}")
    by_tier = counts["by_tier"]
    assert isinstance(by_tier, dict)
    lines.append(
        f"  Totals:  T1={by_tier[1]}  T2={by_tier[2]}  T3={by_tier[3]}  T4={by_tier[4]}  Total={counts['total']}"
    )
    return "\n".join(lines)


def run_self_test() -> int:
    suite_dir = Path(__file__).resolve().parent
    loader = unittest.TestLoader()
    suite = loader.discover(start_dir=str(suite_dir), pattern="test_*.py")
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    return 0 if result.wasSuccessful() else 1


def prepare_e2e_database(cfg: PgConfig, *, keep_db: bool) -> None:
    if not keep_db:
        dropdb(cfg, cfg.database, if_exists=True, force=True)
        createdb(cfg, cfg.database)
    run_psql(cfg, "CREATE EXTENSION IF NOT EXISTS pg_lamina;")


def execute_suite(
    cfg: PgConfig,
    cases: list[TestCase],
    *,
    keep_schemas: bool = False,
    keep_db: bool = False,
) -> list[TestResult]:
    prepare_e2e_database(cfg, keep_db=keep_db)
    run_uid = uuid.uuid4().hex[:8]
    results: list[TestResult] = []

    for idx, tc in enumerate(cases, start=1):
        ctx = TestContext(
            cfg=cfg,
            test_id=tc.id,
            run_uid=run_uid,
            keep_schemas=keep_schemas,
        )
        t0 = time.monotonic()
        status = "PASS"
        msg = ""
        try:
            ctx.setup()
            tc.fn(ctx)
        except SkipTest as exc:
            status = "SKIP"
            msg = str(exc)
        except Exception as exc:
            status = "FAIL"
            msg = f"{type(exc).__name__}: {exc}\n{traceback.format_exc()}"
        finally:
            ctx.cleanup()
        dt = time.monotonic() - t0
        results.append(
            TestResult(
                id=tc.id,
                tier=tc.tier,
                feature=tc.feature,
                status=status,
                duration_s=dt,
                message=msg,
            )
        )
        short_msg = f" — {msg.splitlines()[0]}" if msg and status != "PASS" else ""
        print(f"[{idx:>3}/{len(cases)}] {status:<4} [T{tc.tier}] {tc.id} ({dt:.2f}s){short_msg}", flush=True)
        if status == "FAIL":
            for line in msg.rstrip().splitlines():
                print(f"    {line}", flush=True)

    return results


def print_summary(results: list[TestResult]) -> None:
    passed = sum(1 for r in results if r.status == "PASS")
    failed = sum(1 for r in results if r.status == "FAIL")
    skipped = sum(1 for r in results if r.status == "SKIP")
    total_s = sum(r.duration_s for r in results)

    print("\n=== Tier Summary ===")
    for tier in (1, 2, 3, 4):
        tr = [r for r in results if r.tier == tier]
        if not tr:
            continue
        tp = sum(1 for r in tr if r.status == "PASS")
        tf = sum(1 for r in tr if r.status == "FAIL")
        ts = sum(1 for r in tr if r.status == "SKIP")
        print(f"  Tier {tier}: total={len(tr)} pass={tp} fail={tf} skip={ts}")

    print(f"\nOverall: total={len(results)} pass={passed} fail={failed} skip={skipped} duration={total_s:.2f}s")


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    if args.self_test:
        return run_self_test()

    selected = select_cases(args)
    if args.list:
        print(format_list_output(selected))
        return 0

    if not selected:
        print("No tests matched the given filters.")
        return 1

    cfg = PgConfig.from_env(
        pg_bin=args.pg_bin,
        host=args.host,
        port=args.port,
        user=args.user,
        database=args.database,
    )
    results = execute_suite(
        cfg,
        selected,
        keep_schemas=args.keep_schemas,
        keep_db=args.keep_db,
    )
    print_summary(results)

    if args.json_report:
        args.json_report.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "summary": {
                "total": len(results),
                "pass": sum(1 for r in results if r.status == "PASS"),
                "fail": sum(1 for r in results if r.status == "FAIL"),
                "skip": sum(1 for r in results if r.status == "SKIP"),
            },
            "results": [
                {
                    "id": r.id,
                    "tier": r.tier,
                    "feature": r.feature,
                    "status": r.status,
                    "duration_s": round(r.duration_s, 4),
                    "message": r.message,
                }
                for r in results
            ],
        }
        args.json_report.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")

    return 0 if all(r.status != "FAIL" for r in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
