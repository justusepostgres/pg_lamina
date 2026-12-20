#!/usr/bin/env python3
"""Opaque-box 4-tier E2E test runner for pg_lamina -> lamina_core & Verus verification."""
from __future__ import annotations

import argparse
import importlib
import importlib.util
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
    __package__ = "tests.e2e_verus"

from .isolation import VerusTestContext
from .pg_client import PgConfig, createdb, dropdb, run_psql
from .registry import (
    FEATURES,
    REGISTRY,
    SkipTest,
    TestCase,
    TestResult,
    normalize_feature,
    sorted_features,
)


TIER_MODULES: tuple[str, ...] = (
    "tier1_baseline",
    "tier2_adversarial",
    "tier3_integration",
    "tier4_resilience",
)


def load_tier_modules(package: str = __package__ or "tests.e2e_verus") -> list[str]:
    """Dynamically import tier modules that exist; skip absent ones cleanly."""
    loaded: list[str] = []
    for mod_name in TIER_MODULES:
        full_name = f"{package}.{mod_name}"
        if importlib.util.find_spec(full_name) is not None:
            importlib.import_module(full_name)
            loaded.append(mod_name)
    return loaded


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Opaque-box 4-tier E2E test runner for lamina_core & pg_lamina Verus verification",
    )
    parser.add_argument(
        "--tier",
        choices=["1", "2", "3", "4", "all"],
        default="all",
        help="Test tier to execute (default: all)",
    )
    parser.add_argument(
        "--all",
        action="store_const",
        const="all",
        dest="tier",
        help="Execute all tiers (equivalent to --tier all)",
    )
    parser.add_argument(
        "--feature",
        help="Filter by feature ID (e.g. F1..F13 or F01..F13)",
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
        help="Run offline unit tests for registry, pg_client, isolation, oracle, helpers, and runner",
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
    norm_feature: str | None = None
    if args.feature:
        try:
            norm_feature = normalize_feature(args.feature)
        except ValueError as exc:
            raise SystemExit(str(exc)) from exc
    return REGISTRY.filter(
        tier=tier_int,
        feature=norm_feature,
        pattern=args.test_pattern,
    )


def format_list_output(selected: list[TestCase]) -> str:
    counts = REGISTRY.summary_counts()
    lines: list[str] = []
    lines.append(
        f"pg_lamina Verus E2E Suite — {len(selected)} selected / {counts['total']} total"
    )
    lines.append("")
    for tc in selected:
        rel = f" (also: {', '.join(tc.related_features)})" if tc.related_features else ""
        lines.append(f"  [T{tc.tier}] [{tc.feature}] {tc.id}{rel} — {tc.description}")
    lines.append("")
    lines.append("Coverage Matrix (primary + cross-feature Tier 3/4 participation):")
    lines.append("  Feature  T1  T2  T3  T4")
    by_ft = counts["by_feature_tier"]
    assert isinstance(by_ft, dict)
    for feat in sorted_features():
        row = by_ft[feat]
        lines.append(f"  {feat:<7}  {row[1]:>2}  {row[2]:>2}  {row[3]:>2}  {row[4]:>2}")
    by_tier = counts["by_tier"]
    assert isinstance(by_tier, dict)
    lines.append(
        f"  Totals:  T1={by_tier[1]}  T2={by_tier[2]}  T3={by_tier[3]}  T4={by_tier[4]}  Total={counts['total']}"
    )
    return "\n".join(lines)


def _build_embedded_self_test_suite() -> unittest.TestSuite:
    """Offline unit tests verifying all E2E-M1 harness modules without PostgreSQL."""
    import datetime as dt
    import os
    import re
    import shutil
    import struct
    from unittest import mock
    from . import helpers, isolation, oracle, pg_client, registry

    class TestRegistryUnit(unittest.TestCase):
        def test_features_and_normalization(self) -> None:
            self.assertEqual(len(registry.FEATURES), 13)
            self.assertEqual(
                registry.sorted_features(),
                [f"F{i}" for i in range(1, 14)],
            )
            self.assertEqual(registry.normalize_feature("F01"), "F1")
            self.assertEqual(registry.normalize_feature("f09"), "F9")
            self.assertEqual(registry.normalize_feature("F10"), "F10")
            self.assertEqual(registry.normalize_feature("f013"), "F13")
            with self.assertRaises(ValueError):
                registry.normalize_feature("F0")
            with self.assertRaises(ValueError):
                registry.normalize_feature("F14")
            with self.assertRaises(ValueError):
                registry.normalize_feature("bad")

        def test_registry_register_and_filter(self) -> None:
            reg = registry.TestRegistry()

            @reg.register(
                id="t1_f1_sample",
                tier=1,
                feature="F01",
                description="sample",
                related_features=("F02",),
            )
            def _fn(ctx: VerusTestContext) -> None:
                pass

            self.assertEqual(len(reg.cases), 1)
            self.assertEqual(reg.cases[0].feature, "F1")
            self.assertEqual(reg.cases[0].related_features, ("F2",))
            self.assertEqual(len(reg.filter(tier=1, feature="F1")), 1)
            self.assertEqual(len(reg.filter(tier=1, feature="F02")), 1)
            self.assertEqual(len(reg.filter(pattern="*sample*")), 1)
            with self.assertRaises(ValueError):
                reg.register(id="t1_f1_sample", tier=1, feature="F1", description="dup")(_fn)
            with self.assertRaises(ValueError):
                reg.register(id="bad_tier", tier=5, feature="F1", description="bad")(_fn)

    class TestPgClientAndIsolationUnit(unittest.TestCase):
        def setUp(self) -> None:
            self.tmp = helpers.e2e_tmp_root() / f"selftest_pg_{uuid.uuid4().hex[:8]}"
            self.tmp.mkdir(parents=True, exist_ok=True)

        def tearDown(self) -> None:
            shutil.rmtree(self.tmp, ignore_errors=True)

        def test_pg_config_defaults_and_identifiers(self) -> None:
            cfg = pg_client.PgConfig.from_env(env={})
            self.assertEqual(cfg.database, "pg_lamina_e2e_verus")
            self.assertEqual(cfg.port, "55437")
            self.assertEqual(cfg.user, "postgres")
            self.assertEqual(pg_client.sql_ident('a"b'), '"a""b"')

            long_tid = "very_long_test_identifier_" + "x" * 80
            schema = isolation.make_pg_schema_name("abcd1234", long_tid)
            lname = isolation.make_lamina_name("abcd1234", long_tid, "table_suffix_long")
            self.assertTrue(schema.startswith("e2e_v_"))
            self.assertTrue(lname.startswith("e2e_v_"))
            self.assertLessEqual(len(schema.encode("utf-8")), 63)
            self.assertLessEqual(len(lname.encode("utf-8")), 63)

        def test_context_cleanup_order_and_tmp_dir(self) -> None:
            cfg = pg_client.PgConfig.from_env(env={})
            ctx = isolation.VerusTestContext(cfg, "sample_case", run_uid="deadbeef")
            self.assertIs(ctx.cfg, cfg)
            sql = ctx.build_cleanup_sql()
            self.assertLess(
                sql.index("DELETE FROM lamina.tables"),
                sql.index(f"DROP SCHEMA IF EXISTS {pg_client.sql_ident(ctx.schema_name)} CASCADE;"),
            )
            tmp_dir = ctx.make_tmp_dir("unit")
            self.assertTrue(tmp_dir.is_dir())
            self.assertIn(".local/e2e_verus_tmp", tmp_dir.as_posix())
            ctx.cleanup()
            self.assertFalse(tmp_dir.exists())

        def test_identifier_collision_and_long_prefix(self) -> None:
            ident_re = r"^[a-z_][a-z0-9_]*$"
            cfg = pg_client.PgConfig.from_env(env={})

            # Pure-Unicode and run_uid collisions must be avoided
            s1 = isolation.make_pg_schema_name("r1", "🔥🔥🔥")
            s2 = isolation.make_pg_schema_name("r1", "💧💧💧")
            self.assertNotEqual(s1, s2)
            self.assertRegex(s1, ident_re)
            self.assertRegex(s2, ident_re)

            l1 = isolation.make_lamina_name("r1", "🔥🔥🔥", "tbl")
            l2 = isolation.make_lamina_name("r1", "💧💧💧", "tbl")
            self.assertNotEqual(l1, l2)
            self.assertRegex(l1, ident_re)
            self.assertRegex(l2, ident_re)

            self.assertNotEqual(
                isolation.make_pg_schema_name("🔥", "t1"),
                isolation.make_pg_schema_name("💧", "t1"),
            )
            ctx_u1 = isolation.VerusTestContext(cfg, "t1", run_uid="🔥")
            ctx_u2 = isolation.VerusTestContext(cfg, "t1", run_uid="💧")
            self.assertNotEqual(ctx_u1.schema_name, ctx_u2.schema_name)

            # Punctuation, case-folding, and empty-to-fallback collisions
            self.assertNotEqual(
                isolation.make_pg_identifier("e2e_v_r1_", "test-1"),
                isolation.make_pg_identifier("e2e_v_r1_", "test_1"),
            )
            self.assertNotEqual(
                isolation.make_pg_identifier("e2e_v_r1_", "Test_1"),
                isolation.make_pg_identifier("e2e_v_r1_", "test_1"),
            )
            self.assertNotEqual(
                isolation.make_pg_identifier("e2e_v_r1_", ""),
                isolation.make_pg_identifier("e2e_v_r1_", "id"),
            )
            self.assertNotEqual(
                isolation.make_pg_schema_name("r1", "test-1"),
                isolation.make_pg_schema_name("r1", "test_1"),
            )
            self.assertNotEqual(
                isolation.make_pg_schema_name("r1", ""),
                isolation.make_pg_schema_name("r1", "test"),
            )
            self.assertNotEqual(
                isolation.make_lamina_name("r1", "test-1", "tbl"),
                isolation.make_lamina_name("r1", "test_1", "tbl"),
            )
            self.assertNotEqual(
                isolation.make_lamina_name("r1", "", "tbl"),
                isolation.make_lamina_name("r1", "test", "tbl"),
            )
            self.assertNotEqual(
                isolation.make_lamina_name("r1", "test", ""),
                isolation.make_lamina_name("r1", "test", "tbl"),
            )

            # Long prefixes >= 57 bytes must never negative-slice or exceed 63 UTF-8 bytes
            for total_len in (56, 57, 59, 70, 100):
                pfx = "e2e_v_" + "a" * (total_len - 7) + "_"
                self.assertEqual(len(pfx.encode("utf-8")), total_len)
                id_a = isolation.make_pg_identifier(pfx, "some_long_test_id_here")
                id_b = isolation.make_pg_identifier(pfx, "other_long_test_id_here")
                self.assertLessEqual(len(id_a.encode("utf-8")), 63)
                self.assertLessEqual(len(id_b.encode("utf-8")), 63)
                self.assertRegex(id_a, ident_re)
                self.assertRegex(id_b, ident_re)
                self.assertNotEqual(id_a, id_b)

            for uid in ("X" * 60, "x" * 60):
                sc = isolation.make_pg_schema_name(uid, "test")
                ln = isolation.make_lamina_name(uid, "test", "tbl")
                self.assertLessEqual(len(sc.encode("utf-8")), 63)
                self.assertLessEqual(len(ln.encode("utf-8")), 63)
                self.assertRegex(sc, ident_re)
                self.assertRegex(ln, ident_re)

            # Direct make_pg_identifier calls with dirty/digit/uppercase/unicode prefixes
            direct_cases = [
                isolation.make_pg_identifier("", "123"),
                isolation.make_pg_identifier("1_", "abc"),
                isolation.make_pg_identifier("A_", "abc"),
                isolation.make_pg_identifier("e2e_v_" + "🔥" * 20 + "_", "test"),
            ]
            for ident in direct_cases:
                self.assertLessEqual(len(ident.encode("utf-8")), 63)
                self.assertRegex(ident, ident_re)
            self.assertNotEqual(
                isolation.make_pg_identifier("", "123"),
                isolation.make_pg_identifier("", "_123"),
            )
            self.assertNotEqual(
                isolation.make_pg_identifier("1_", "abc"),
                isolation.make_pg_identifier("_1_", "abc"),
            )
            self.assertNotEqual(
                isolation.make_pg_identifier("A_", "abc"),
                isolation.make_pg_identifier("a_", "abc"),
            )
            self.assertNotEqual(
                isolation.make_pg_identifier("e2e_v_" + "🔥" * 20 + "_", "test"),
                isolation.make_pg_identifier("e2e_v_" + "💧" * 20 + "_", "test"),
            )

        def test_make_tmp_dir_long_and_unicode_ids(self) -> None:
            cfg = pg_client.PgConfig.from_env(env={})
            ctx_long = isolation.VerusTestContext(cfg, "t_" + "a" * 300, run_uid="deadbeef")
            d_long = ctx_long.make_tmp_dir("work_" + "b" * 100)
            self.assertTrue(d_long.is_dir())
            self.assertLessEqual(len(d_long.name.encode("utf-8")), 80)
            ctx_long.cleanup()
            self.assertFalse(d_long.exists())

            ctx_u1 = isolation.VerusTestContext(cfg, "🔥🔥🔥", run_uid="🔥/1")
            ctx_u2 = isolation.VerusTestContext(cfg, "💧💧💧", run_uid="🔥/1")
            d1 = ctx_u1.make_tmp_dir("..")
            d2 = ctx_u2.make_tmp_dir("..")
            try:
                self.assertTrue(d1.is_dir())
                self.assertTrue(d2.is_dir())
                self.assertNotEqual(d1, d2)
                self.assertLessEqual(len(d1.name.encode("utf-8")), 80)
                self.assertLessEqual(len(d2.name.encode("utf-8")), 80)
                self.assertNotIn(d1.name, (".", ".."))
                self.assertNotIn(d2.name, (".", ".."))
                self.assertIsNone(re.search(r"[^a-zA-Z0-9_.-]", d1.name))
            finally:
                ctx_u1.cleanup()
                ctx_u2.cleanup()
            self.assertFalse(d1.exists())
            self.assertFalse(d2.exists())

        def test_postgres_session_sentinel_framing(self) -> None:
            fake_bin = self.tmp / "bin"
            fake_bin.mkdir(parents=True, exist_ok=True)
            fake_psql = fake_bin / "psql"
            fake_psql.write_text(
                "\n".join(
                    [
                        f"#!{sys.executable}",
                        "import sys",
                        "buf = []",
                        "for line in sys.stdin:",
                        "    s = line.rstrip('\\r\\n')",
                        "    if s.startswith('\\\\echo '):",
                        "        print(s[6:], flush=True)",
                        "    elif s.startswith('\\\\warn '):",
                        "        print(s[6:], file=sys.stderr, flush=True)",
                        "    else:",
                        "        code = s.split('--', 1)[0].strip()",
                        "        if code:",
                        "            buf.append(code)",
                        "        joined = ' '.join(buf)",
                        "        if joined.endswith(';'):",
                        "            stmt = joined[:-1].strip()",
                        "            buf.clear()",
                        "            if stmt == 'SELECT 1':",
                        "                print('1', flush=True)",
                        "            elif stmt == 'RAISE_ERR':",
                        "                print('ERROR:  synthetic boom', file=sys.stderr, flush=True)",
                        "",
                    ]
                ),
                encoding="utf-8",
            )
            os.chmod(fake_psql, 0o755)
            cfg = pg_client.PgConfig.from_env(pg_bin=fake_bin)
            with pg_client.PostgresSession(cfg) as sess:
                ok_res = sess.execute("SELECT 1 -- trailing comment")
                self.assertEqual(ok_res.stdout.strip(), "1")
                err_res = sess.execute("RAISE_ERR;", check=False)
                self.assertEqual(err_res.returncode, 1)
                with self.assertRaises(pg_client.PsqlError):
                    sess.execute("RAISE_ERR;", check=True)

    class TestOracleUnit(unittest.TestCase):
        def test_nan_and_nonfinite_parity(self) -> None:
            # arrow_json null vs PG "NaN" / "Infinity" / "-Infinity"
            for pg_tok in ("NaN", "Infinity", "-Infinity"):
                oracle.compare_results([{"f": None}], [{"f": pg_tok}], ordered=True)
                oracle.compare_results([{"f": None}], [{"f": pg_tok}], ordered=False)

            # Unordered multiset mixing finite + NaN
            oracle.compare_results(
                [{"id": 1, "f": None}, {"id": 2, "f": 1.5}],
                [{"id": 2, "f": 1.5}, {"id": 1, "f": "NaN"}],
                ordered=False,
                float_cols=("f",),
            )

            # 0.0 vs "NaN" MUST fail
            with self.assertRaises(oracle.OracleMismatch):
                oracle.compare_results([{"f": 0.0}], [{"f": "NaN"}], ordered=True)
            # SQL NULL ({}) vs "NaN" MUST fail
            with self.assertRaises(oracle.OracleMismatch):
                oracle.compare_results([{}], [{"f": "NaN"}], ordered=True)
            # NaN ({"f": None}) vs SQL NULL ({}) MUST fail
            with self.assertRaises(oracle.OracleMismatch):
                oracle.compare_results([{"f": None}], [{}], ordered=True)
            # Unordered: NaN vs SQL NULL MUST fail
            with self.assertRaises(oracle.OracleMismatch):
                oracle.compare_results([{"f": None}], [{}], ordered=False)

        def test_types_timestamps_bpchar_and_tolerances(self) -> None:
            with self.assertRaises(oracle.OracleMismatch):
                oracle.compare_results([{"b": True}], [{"b": 1}], ordered=True)

            oracle.compare_results(
                [{"ts": "2026-01-02 03:04:05.120000", "c": "abc  ", "v": 1.0000000001}],
                [{"ts": "2026-01-02T03:04:05.12", "c": "abc", "v": 1.0}],
                ordered=True,
                bpchar_cols=("c",),
                timestamp_cols=("ts",),
                float_cols=("v",),
            )

        def test_none_parity_with_typed_cols(self) -> None:
            for ordered in (True, False):
                oracle.compare_results(
                    [{"f": None}],
                    [{"f": None}],
                    ordered=ordered,
                    float_cols=("f",),
                )
                oracle.compare_results(
                    [{"i": None}],
                    [{"i": None}],
                    ordered=ordered,
                    int_cols=("i",),
                )

            oracle.compare_results(
                [{"id": 1, "f": None}, {"id": 2, "f": 1.5}],
                [{"id": 2, "f": 1.5}, {"id": 1, "f": None}],
                ordered=False,
                float_cols=("f",),
            )
            oracle.compare_results(
                [{"id": 1, "i": None}, {"id": 2, "i": 42}],
                [{"id": 2, "i": 42}, {"id": 1, "i": None}],
                ordered=False,
                int_cols=("i",),
            )

            # Preserved rejections
            for ordered in (True, False):
                with self.assertRaises(oracle.OracleMismatch):
                    oracle.compare_results([{"f": None}], [{}], ordered=ordered, float_cols=("f",))
                with self.assertRaises(oracle.OracleMismatch):
                    oracle.compare_results([{"i": None}], [{}], ordered=ordered, int_cols=("i",))
                with self.assertRaises(oracle.OracleMismatch):
                    oracle.compare_results([{"f": None}], [{"f": 0.0}], ordered=ordered, float_cols=("f",))
                with self.assertRaises(oracle.OracleMismatch):
                    oracle.compare_results([{"i": None}], [{"i": 0}], ordered=ordered, int_cols=("i",))
                with self.assertRaises(oracle.OracleMismatch):
                    oracle.compare_results([{"i": None}], [{"i": "NaN"}], ordered=ordered, int_cols=("i",))
                with self.assertRaises(oracle.OracleMismatch):
                    oracle.compare_results(
                        [{"f": None}],
                        [{"f": "NaN"}],
                        ordered=ordered,
                        float_cols=("f",),
                        nonfinite_json_null=False,
                    )

            # Nested list/dict None vs NaN in unordered mode
            oracle.compare_results(
                [{"arr": [None, 1.0]}],
                [{"arr": ["NaN", 1.0]}],
                ordered=False,
            )
            oracle.compare_results(
                [{"d": {"x": None, "y": 1.0}}],
                [{"d": {"x": "NaN", "y": 1.0}}],
                ordered=False,
            )
            with self.assertRaises(oracle.OracleMismatch):
                oracle.compare_results(
                    [{"arr": [None, 1.0]}],
                    [{"arr": ["NaN", 1.0]}],
                    ordered=False,
                    nonfinite_json_null=False,
                )
            with self.assertRaises(oracle.OracleMismatch):
                oracle.compare_results(
                    [{"arr": [None, 1.0]}],
                    [{"arr": [0.0, 1.0]}],
                    ordered=False,
                )

        def test_query_pg_oracle_trailing_line_comment(self) -> None:
            cfg = pg_client.PgConfig.from_env(env={})
            seen_sql: list[str] = []

            def fake_run_psql(
                conn: pg_client.PgConfig,
                sql: str,
                *,
                check: bool = True,
                timeout: float = 120.0,
            ) -> pg_client.PsqlResult:
                seen_sql.append(sql)
                return pg_client.PsqlResult(returncode=0, stdout='{"x": 1}\n', stderr="")

            for raw_sql in (
                "SELECT 1 AS x -- comment",
                "SELECT 1 AS x; -- trailing comment\n",
                "SELECT 1 AS x; /* blk */",
                "SELECT 1 AS x; /* outer /* inner */ */ -- tail\n",
            ):
                seen_sql.clear()
                with mock.patch.object(oracle, "run_psql", side_effect=fake_run_psql):
                    rows = oracle.query_pg_oracle(cfg, raw_sql)
                self.assertEqual(rows, [{"x": 1}])
                self.assertEqual(len(seen_sql), 1)
                self.assertIn("FROM (SELECT 1 AS x\n) AS _oracle_row;", seen_sql[0])

            literal_cases = [
                ("SELECT '--keep;' AS s; -- comment", "SELECT '--keep;' AS s"),
                ("SELECT 'it''s; -- ok' AS s; /* c */", "SELECT 'it''s; -- ok' AS s"),
                ("SELECT $q$a; -- b$q$ AS s; /* blk */", "SELECT $q$a; -- b$q$ AS s"),
                ("SELECT E'a\\'; -- ' AS s; -- c", "SELECT E'a\\'; -- ' AS s"),
            ]
            for raw_sql, expected_inner in literal_cases:
                seen_sql.clear()
                with mock.patch.object(oracle, "run_psql", side_effect=fake_run_psql):
                    oracle.query_pg_oracle(cfg, raw_sql)
                self.assertEqual(len(seen_sql), 1)
                self.assertIn(f"FROM ({expected_inner}\n) AS _oracle_row;", seen_sql[0])

    class TestHelpersUnit(unittest.TestCase):
        def setUp(self) -> None:
            self.tmp = helpers.e2e_tmp_root() / f"selftest_helpers_{uuid.uuid4().hex[:8]}"
            self.tmp.mkdir(parents=True, exist_ok=True)

        def tearDown(self) -> None:
            shutil.rmtree(self.tmp, ignore_errors=True)

        def test_parquet_writer_types_nulls_and_empty(self) -> None:
            pq_path = self.tmp / "sample.parquet"
            helpers.write_parquet_file(
                pq_path,
                [
                    ("b", "bool", [True, None, False]),
                    ("i32", "i32", [10, None, -5]),
                    ("i64", "i64", [100, 200, None]),
                    ("f64", "f64", [float("nan"), float("inf"), None]),
                    ("d", "date", [dt.date(2026, 1, 1), None, 0]),
                    ("ts", "timestamp", [dt.datetime(2026, 1, 1, 12, 0, 0), None, 0]),
                    ("s", "utf8", ["alpha", None, ""]),
                ],
                row_group_size=2,
            )
            raw = pq_path.read_bytes()
            self.assertEqual(raw[:4], b"PAR1")
            self.assertEqual(raw[-4:], b"PAR1")
            footer_len = struct.unpack("<I", raw[-8:-4])[0]
            self.assertGreater(footer_len, 20)
            self.assertEqual(len(raw) - 8 - footer_len > 4, True)

            empty_path = self.tmp / "empty.parquet"
            helpers.write_parquet_file(
                empty_path,
                [("id", "i64", []), ("name", "utf8", [])],
            )
            eraw = empty_path.read_bytes()
            self.assertEqual(eraw[:4], b"PAR1")
            self.assertEqual(eraw[-4:], b"PAR1")

        def test_zone_map_readers_and_paths(self) -> None:
            self.assertTrue((helpers.repo_root() / "Cargo.toml").is_file())
            self.assertTrue(helpers.fixture_parquet_path("events.parquet").is_file())

            fixed_mm = self.tmp / "col_0.mm"
            fixed_mm.write_bytes(
                struct.pack("<I", 1)
                + struct.pack("<d", -1.5)
                + struct.pack("<d", 9.5)
                + struct.pack("<d", 8.0)
                + b"\x00" * 8
            )
            f_entries = helpers.read_zone_map_entries(fixed_mm, "f64")
            self.assertEqual(len(f_entries), 1)
            self.assertEqual(f_entries[0]["null_count"], 1)
            self.assertEqual(f_entries[0]["min"], -1.5)

            str_mm = self.tmp / "col_1.mm"
            str_mm.write_bytes(
                struct.pack(
                    "<IHH16s16s",
                    2,
                    0x8000 | 3,
                    3,
                    b"abc".ljust(16, b"\x00"),
                    b"xyz".ljust(16, b"\x00"),
                )
            )
            s_entries = helpers.read_zone_map_entries(str_mm, "utf8")
            self.assertEqual(len(s_entries), 1)
            self.assertTrue(s_entries[0]["has_empty"])
            self.assertEqual(s_entries[0]["min_prefix"], b"abc")
            self.assertEqual(s_entries[0]["max_prefix"], b"xyz")

    class TestRunnerCliUnit(unittest.TestCase):
        def test_cli_flags_and_zero_test_exit_codes(self) -> None:
            import contextlib
            import io

            parser = build_arg_parser()
            ns = parser.parse_args(["--all", "--feature", "F01"])
            self.assertEqual(ns.tier, "all")
            self.assertEqual(ns.feature, "F01")
            sink = io.StringIO()
            with contextlib.redirect_stdout(sink):
                self.assertEqual(main(["--list"]), 0)
                self.assertEqual(main(["--feature", "F01", "--list"]), 0)
                if not REGISTRY.cases:
                    self.assertEqual(main(["--tier", "1"]), 1)
                    self.assertEqual(main(["--all"]), 1)
            with self.assertRaises(SystemExit):
                main(["--feature", "F99", "--list"])

    suite = unittest.TestSuite()
    loader = unittest.TestLoader()
    for tc_cls in (
        TestRegistryUnit,
        TestPgClientAndIsolationUnit,
        TestOracleUnit,
        TestHelpersUnit,
        TestRunnerCliUnit,
    ):
        suite.addTests(loader.loadTestsFromTestCase(tc_cls))
    return suite


def run_self_test() -> int:
    suite_dir = Path(__file__).resolve().parent
    loader = unittest.TestLoader()
    suite = _build_embedded_self_test_suite()
    discovered = loader.discover(start_dir=str(suite_dir), pattern="test_*.py")
    if discovered.countTestCases() > 0:
        suite.addTests(discovered)
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    return 0 if (result.testsRun > 0 and result.wasSuccessful()) else 1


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
        ctx = VerusTestContext(
            pg_cfg=cfg,
            test_id=tc.id,
            run_uid=run_uid,
            keep_schemas=keep_schemas,
            keep_db=keep_db,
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
        print(
            f"[{idx:>3}/{len(cases)}] {status:<4} [T{tc.tier}] [{tc.feature}] {tc.id} ({dt:.2f}s){short_msg}",
            flush=True,
        )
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

    print(
        f"\nOverall: total={len(results)} pass={passed} fail={failed} skip={skipped} duration={total_s:.2f}s"
    )


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    if args.self_test:
        return run_self_test()

    load_tier_modules()
    selected = select_cases(args)
    if args.list:
        print(format_list_output(selected))
        return 0

    if not selected:
        print("No tests matched the given filters (or no tier test modules are registered yet).")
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

    return 0 if (len(results) > 0 and all(r.status == "PASS" for r in results)) else 1


if __name__ == "__main__":
    raise SystemExit(main())
