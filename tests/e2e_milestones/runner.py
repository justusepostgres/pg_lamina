#!/usr/bin/env python3
"""CLI runner for pg_lamina 4-tier milestone E2E test suite (stdlib-only)."""
from __future__ import annotations

import argparse
from dataclasses import asdict
import json
from pathlib import Path
import sys
import time
import traceback
from typing import Sequence
import unittest
import uuid


if __package__ in (None, ""):
    _REPO_ROOT = Path(__file__).resolve().parents[2]
    if str(_REPO_ROOT) not in sys.path:
        sys.path.insert(0, str(_REPO_ROOT))
    __package__ = "tests.e2e_milestones"

from .harness import EphemeralCluster, TestContext
from .registry import (
    FEATURES,
    REGISTRY,
    TestCaseEntry,
    TestResult,
    TestSkip,
    discover_tests,
    normalize_feature,
    sorted_features,
    validate_coverage,
)


def _parse_features(raw_features: Sequence[str] | None) -> list[str] | None:
    if not raw_features:
        return None
    out: list[str] = []
    for item in raw_features:
        for tok in item.split(","):
            tok = tok.strip()
            if not tok:
                raise ValueError(f"Empty feature token in --feature {item!r}: expected F1..F11")
            norm = normalize_feature(tok)
            if norm not in out:
                out.append(norm)
    return out


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python3 -m tests.e2e_milestones",
        description="pg_lamina 4-tier milestone E2E test runner (stdlib-only)",
    )
    parser.add_argument(
        "--tier",
        choices=("1", "2", "3", "4", "all"),
        default="all",
        help="Test tier to execute (default: all)",
    )
    parser.add_argument(
        "--feature",
        action="append",
        help="Filter by feature ID (F1..F11), repeatable or comma-separated",
    )
    parser.add_argument(
        "--pg-major",
        type=int,
        choices=(17, 18, 19),
        default=17,
        help="PostgreSQL major version (default: 17)",
    )
    parser.add_argument(
        "--pg-bin",
        help="Explicit PostgreSQL server bin directory override",
    )
    parser.add_argument(
        "--test",
        dest="test_pattern",
        help="Filter by test ID / name / description substring or glob",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="Run offline self-test suite (no PostgreSQL server required)",
    )
    parser.add_argument(
        "--check-thresholds",
        action="store_true",
        help="Verify discovered tests satisfy Tier 1-4 coverage thresholds",
    )
    parser.add_argument(
        "--list",
        action="store_true",
        help="List matching tests and coverage matrix without starting PostgreSQL",
    )
    parser.add_argument(
        "--verbose",
        "-v",
        action="store_true",
        help="Enable verbose output",
    )
    parser.add_argument(
        "--fail-fast",
        "-x",
        action="store_true",
        help="Stop immediately on the first test failure",
    )
    parser.add_argument(
        "--keep-tmp",
        action="store_true",
        help="Preserve ephemeral /tmp/pgl_m_* directories on exit",
    )
    parser.add_argument(
        "--json-report",
        type=Path,
        help="Write structured JSON test results to path",
    )
    return parser


def format_list_output(selected: Sequence[TestCaseEntry], *, verbose: bool = False) -> str:
    counts = REGISTRY.summary_counts(REGISTRY.cases)
    lines: list[str] = [
        f"pg_lamina Milestone E2E Suite — {len(selected)} selected / {counts['total']} total",
        "",
    ]
    for tc in selected:
        rel = f" (+{','.join(tc.related_features)})" if tc.related_features else ""
        desc = f" — {tc.description}" if (verbose or tc.description != tc.name) else ""
        lines.append(f"  [T{tc.tier}] [{tc.feature}{rel}] {tc.test_id}{desc}")

    lines.append("")
    lines.append("Coverage Matrix (primary T1/T2 + Tier 3/4 participation):")
    lines.append("  Feature  T1  T2  T3  T4  Description")
    by_ft = counts["by_feature_tier"]
    assert isinstance(by_ft, dict)
    for feat in sorted_features():
        row = by_ft[feat]
        lines.append(
            f"  {feat:<7}  {row[1]:>2}  {row[2]:>2}  {row[3]:>2}  {row[4]:>2}  {FEATURES[feat]}"
        )
    by_tier = counts["by_tier"]
    assert isinstance(by_tier, dict)
    lines.append(
        f"  Totals:  T1={by_tier[1]}  T2={by_tier[2]}  T3={by_tier[3]}  T4={by_tier[4]}  Total={counts['total']}"
    )
    return "\n".join(lines)


def run_self_test(*, verbose: bool = False) -> int:
    suite = unittest.defaultTestLoader.loadTestsFromName("tests.e2e_milestones.test_self_test")
    runner = unittest.TextTestRunner(verbosity=2 if verbose else 1)
    res = runner.run(suite)
    return 0 if (res.testsRun > 0 and res.wasSuccessful()) else 1


def _run_suite(args: argparse.Namespace) -> int:
    try:
        features = _parse_features(args.feature)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc
    tier_val = None if args.tier == "all" else int(args.tier)

    selected = discover_tests(
        tier=tier_val,
        feature=features,
        pattern=args.test_pattern,
    )

    if args.check_thresholds:
        violations = validate_coverage(REGISTRY.cases)
        if violations:
            print("Coverage threshold check FAILED:", file=sys.stderr)
            for v in violations:
                print(f"  - {v}", file=sys.stderr)
            return 1

    if args.list:
        print(format_list_output(selected, verbose=args.verbose))
        return 0

    if not selected:
        print("No tests matched the given filters (or no test_*.py modules registered).", file=sys.stderr)
        return 1

    cluster = EphemeralCluster(
        pg_major=args.pg_major,
        pg_bin=args.pg_bin,
        keep_tmp=args.keep_tmp,
        sql_dialect="clickhouse",
        reconcile_interval_ms=0,
    )
    run_uid = uuid.uuid4().hex[:8]
    results: list[TestResult] = []
    try:
        cluster.start(verify_bgworkers=True)
        for idx, tc in enumerate(selected, start=1):
            ctx = TestContext(
                cluster=cluster,
                test_id=tc.test_id,
                run_uid=run_uid,
                keep_tmp=args.keep_tmp,
            )
            t0 = time.monotonic()
            status = "PASS"
            msg = ""
            try:
                tc.fn(ctx)
            except TestSkip as exc:
                status = "SKIP"
                msg = str(exc)
            except BaseException as exc:
                status = "FAIL"
                msg = (
                    f"{type(exc).__name__}: {exc}\n{traceback.format_exc()}"
                    if args.verbose
                    else f"{type(exc).__name__}: {exc}"
                )
            finally:
                ctx.cleanup()

            elapsed = time.monotonic() - t0
            results.append(
                TestResult(
                    test_id=tc.test_id,
                    tier=tc.tier,
                    feature=tc.feature,
                    related_features=list(tc.related_features),
                    name=tc.name,
                    status=status,
                    elapsed_s=elapsed,
                    message=msg,
                )
            )
            short_msg = f" — {msg.splitlines()[0]}" if msg and status != "PASS" else ""
            print(
                f"[{idx:>3}/{len(selected)}] {status:<4} [T{tc.tier}] [{tc.feature}] {tc.test_id} ({elapsed:.2f}s){short_msg}",
                flush=True,
            )
            if status == "FAIL" and args.verbose:
                for ln in msg.rstrip().splitlines():
                    print(f"    {ln}", file=sys.stderr, flush=True)
            if status == "FAIL" and args.fail_fast:
                break
    finally:
        if args.keep_tmp:
            print(
                f"[KEEP_TMP] pgdata={cluster.pgdata} sock={cluster.sock_dir} log={cluster.log_file}",
                flush=True,
            )
        cluster.cleanup()

    passed = sum(1 for r in results if r.status == "PASS")
    skipped = sum(1 for r in results if r.status == "SKIP")
    failed = sum(1 for r in results if r.status == "FAIL")
    total_s = sum(r.elapsed_s for r in results)

    print("=" * 72)
    print(f"Summary: total={len(results)} passed={passed} skipped={skipped} failed={failed} duration={total_s:.2f}s")

    if args.json_report:
        report_path = Path(args.json_report)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "pg_major": args.pg_major,
            "summary": {
                "total": len(results),
                "passed": passed,
                "skipped": skipped,
                "failed": failed,
                "duration_s": round(total_s, 3),
            },
            "results": [asdict(r) for r in results],
        }
        report_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    return 0 if (failed == 0 and len(results) > 0) else 1


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    if args.feature is not None:
        try:
            _parse_features(args.feature)
        except ValueError as exc:
            raise SystemExit(str(exc)) from exc
    if args.self_test:
        rc = run_self_test(verbose=args.verbose)
        if rc != 0:
            return rc
        if args.check_thresholds:
            discover_tests()
            violations = validate_coverage(REGISTRY.cases)
            if violations:
                print("Coverage threshold check FAILED:", file=sys.stderr)
                for v in violations:
                    print(f"  - {v}", file=sys.stderr)
                return 1
        return 0
    return _run_suite(args)


if __name__ == "__main__":
    raise SystemExit(main())
