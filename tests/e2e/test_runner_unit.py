"""Offline unit tests for pg_lamina E2E oracle, isolation, pg_client, and runner."""
from __future__ import annotations

import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import MagicMock, patch


if __package__ in (None, ""):
    _REPO_ROOT = Path(__file__).resolve().parents[2]
    if str(_REPO_ROOT) not in sys.path:
        sys.path.insert(0, str(_REPO_ROOT))
    __package__ = "tests.e2e"

from . import helpers as e2e_helpers
from .helpers import scalar, scalar_int
from .isolation import (
    TestContext,
    escape_like,
    make_lamina_name,
    make_pg_identifier,
    make_pg_schema_name,
    sql_ident,
    sql_literal,
)
from .oracle import (
    OracleMismatch,
    canonicalize_timestamp,
    compare_results,
    normalize_row,
)
from .pg_client import PgConfig, PostgresSession, PsqlResult, copy_csv_stdin, resolve_pg_bin
from .registry import FEATURES, REGISTRY
from . import run_e2e


class OracleUnitTests(unittest.TestCase):
    def test_normalize_row_null_omission_bpchar_and_timestamps(self) -> None:
        row = {
            "id": 1,
            "missing": None,
            "ch": "abc  ",
            "ts_whole": "2024-01-01 00:00:00.000000",
            "ts_frac": "1969-12-31T23:59:59.123400",
        }
        norm = normalize_row(
            row,
            bpchar_cols=("ch",),
            timestamp_cols=("ts_whole", "ts_frac"),
        )
        self.assertEqual(
            norm,
            {
                "id": 1,
                "ch": "abc",
                "ts_whole": "2024-01-01T00:00:00",
                "ts_frac": "1969-12-31T23:59:59.1234",
            },
        )
        self.assertEqual(
            canonicalize_timestamp("2024-05-01T12:00:00"),
            "2024-05-01T12:00:00",
        )

    def test_strict_bool_vs_int_separation(self) -> None:
        with self.assertRaises(OracleMismatch):
            compare_results([{"v": True}], [{"v": 1}], ordered=True)
        with self.assertRaises(OracleMismatch):
            compare_results([{"v": 0}], [{"v": False}], ordered=True)
        with self.assertRaises(OracleMismatch):
            compare_results([{"v": True}], [{"v": 1}], ordered=True, int_cols=("v",))
        compare_results([{"v": True}], [{"v": True}], ordered=True)

    def test_exact_int64_precision_vs_float_tolerance(self) -> None:
        big = 9223372036854775807
        compare_results([{"id": big}], [{"id": big}], ordered=True, int_cols=("id",))
        with self.assertRaises(OracleMismatch):
            compare_results([{"id": big}], [{"id": big - 1}], ordered=True, int_cols=("id",))
        with self.assertRaises(OracleMismatch):
            compare_results([{"id": 10.0}], [{"id": 10}], ordered=True, int_cols=("id",))

        # Float column accepts whole JSON int 20 vs 20.0 and 1e-9 tolerance
        compare_results([{"d": 20}], [{"d": 20.0}], ordered=True, float_cols=("d",))
        compare_results(
            [{"d": 1.0000000001}],
            [{"d": 1.0}],
            ordered=True,
            float_cols=("d",),
        )
        with self.assertRaises(OracleMismatch):
            compare_results(
                [{"d": 1.0001}],
                [{"d": 1.0}],
                ordered=True,
                float_cols=("d",),
            )

    def test_nan_and_infinity_string_equality(self) -> None:
        compare_results(
            [{"f": "NaN"}, {"f": "Infinity"}, {"f": "-Infinity"}],
            [{"f": "NaN"}, {"f": "Infinity"}, {"f": "-Infinity"}],
            ordered=True,
            float_cols=("f",),
        )
        with self.assertRaises(OracleMismatch):
            compare_results([{"f": "NaN"}], [{"f": "Infinity"}], ordered=True, float_cols=("f",))

    def test_ordered_vs_unordered_bucketed_multiset(self) -> None:
        a = [{"k": "a", "avg": 1.5000000001}, {"k": "b", "avg": 2}, {"k": "a", "avg": 1.5}]
        b = [{"k": "b", "avg": 2.0}, {"k": "a", "avg": 1.5}, {"k": "a", "avg": 1.5}]
        compare_results(a, b, ordered=False, float_cols=("avg",))
        with self.assertRaises(OracleMismatch):
            compare_results(a, b, ordered=True, float_cols=("avg",))
        # Different multiplicities must fail
        with self.assertRaises(OracleMismatch):
            compare_results(
                [{"k": "a"}, {"k": "a"}],
                [{"k": "a"}, {"k": "b"}],
                ordered=False,
            )

    def test_unordered_int_vs_whole_float_parity(self) -> None:
        compare_results([{"k": "a", "x": 2}], [{"k": "a", "x": 2.0}], ordered=True)
        compare_results([{"k": "a", "x": 2}], [{"k": "a", "x": 2.0}], ordered=False)
        with self.assertRaises(OracleMismatch):
            compare_results(
                [{"k": "a", "x": 2}],
                [{"k": "a", "x": 2.0}],
                ordered=True,
                int_cols=("x",),
            )
        with self.assertRaises(OracleMismatch):
            compare_results(
                [{"k": "a", "x": 2}],
                [{"k": "a", "x": 2.0}],
                ordered=False,
                int_cols=("x",),
            )

    def test_unordered_bipartite_float_matching(self) -> None:
        compare_results(
            [{"k": "a", "v": 0.9e-9}, {"k": "a", "v": 0.0}],
            [{"k": "a", "v": 0.0}, {"k": "a", "v": 1.5e-9}],
            ordered=False,
            float_cols=("v",),
        )
        with self.assertRaises(OracleMismatch):
            compare_results(
                [{"k": "a", "v": 0.9e-9}, {"k": "a", "v": 0.0}],
                [{"k": "a", "v": 0.0}, {"k": "a", "v": 2.5e-9}],
                ordered=False,
                float_cols=("v",),
            )

    def test_nested_dict_list_bool_vs_int_rejection(self) -> None:
        for ordered in (True, False):
            with self.assertRaises(OracleMismatch):
                compare_results(
                    [{"m": {"flag": True}}],
                    [{"m": {"flag": 1}}],
                    ordered=ordered,
                )
            with self.assertRaises(OracleMismatch):
                compare_results(
                    [{"arr": [True, 2]}],
                    [{"arr": [1, 2]}],
                    ordered=ordered,
                )
        compare_results(
            [{"m": {"flag": True, "n": 1}}],
            [{"m": {"n": 1, "flag": True}}],
            ordered=False,
        )

    def test_canonicalize_timestamp_two_digit_tz_offset(self) -> None:
        self.assertEqual(
            canonicalize_timestamp("2024-01-01 12:00:00+00"),
            "2024-01-01T12:00:00+00",
        )
        self.assertEqual(
            canonicalize_timestamp("2024-01-01 12:00:00.500000+02"),
            "2024-01-01T12:00:00.5+02",
        )
        self.assertEqual(
            canonicalize_timestamp("2024-01-01 12:00:00+05:30"),
            "2024-01-01T12:00:00+05:30",
        )


class IsolationUnitTests(unittest.TestCase):
    def test_sql_quoting_and_like_escape(self) -> None:
        self.assertEqual(sql_literal("a'b"), "'a''b'")
        self.assertEqual(sql_ident('x"y'), '"x""y"')
        self.assertEqual(escape_like("e2e_100%_a\\b"), r"e2e\_100\%\_a\\b")

    def test_schema_name_respects_pg_63_byte_limit(self) -> None:
        long_id = "T2_F08_05_plan_and_condition_cache_invalidation_post_append_compact_extra_long"
        s1 = make_pg_schema_name("abcd1234", long_id)
        s2 = make_pg_schema_name("abcd1234", long_id + "_2")
        self.assertLessEqual(len(s1.encode("utf-8")), 63)
        self.assertLessEqual(len(s2.encode("utf-8")), 63)
        self.assertNotEqual(s1, s2)

    def test_context_lamina_names_and_cleanup_sql(self) -> None:
        ident_re = re.compile(r"^[a-z_][a-z0-9_]*$")
        cfg = PgConfig.from_env(env={})
        ctx1 = TestContext(cfg=cfg, test_id="T1_F01_01", run_uid="run11111")
        ctx2 = TestContext(cfg=cfg, test_id="T1_F01_01", run_uid="run22222")
        self.assertNotEqual(ctx1.schema_name, ctx2.schema_name)
        n1 = ctx1.lamina_name("events")
        n2 = ctx2.lamina_name("events")
        self.assertNotEqual(n1, n2)
        self.assertLessEqual(len(n1.encode("utf-8")), 63)
        self.assertRegex(n1, ident_re)

        long_id = "T2_F08_05_plan_and_condition_cache_invalidation_post_append_compact_extra_long"
        ctx_long = TestContext(cfg=cfg, test_id=long_id, run_uid="abcd1234")
        shorts = [
            "alpha",
            "beta",
            "gamma_very_long_short_suffix_1",
            "gamma-very-long-short-suffix-1",
            "a_b",
            "a-b",
        ]
        generated = [ctx_long.lamina_name(s) for s in shorts]
        for name in generated:
            self.assertLessEqual(len(name.encode("utf-8")), 63)
            self.assertRegex(name, ident_re)
        self.assertEqual(len(generated), len(set(generated)))

        # Punctuation-only differences in make_pg_identifier raw_name must not collide
        id_a = make_pg_identifier("e2e_abcd1234_", long_id + "_a-b")
        id_b = make_pg_identifier("e2e_abcd1234_", long_id + "_a_b")
        self.assertLessEqual(len(id_a.encode("utf-8")), 63)
        self.assertLessEqual(len(id_b.encode("utf-8")), 63)
        self.assertNotEqual(id_a, id_b)
        self.assertEqual(make_lamina_name("abcd1234", long_id, "alpha"), generated[0])

        sql = ctx_long.build_cleanup_sql()
        self.assertIn(sql_ident(ctx_long.schema_name), sql)
        self.assertIn("DELETE FROM lamina.tables", sql)
        self.assertIn("delta_table", sql)
        for name in generated:
            self.assertIn(sql_literal(name), sql)

    def test_register_scratch_db_and_role_long_names_unique(self) -> None:
        cfg = PgConfig.from_env(env={})
        ctx = TestContext(cfg=cfg, test_id="T2_F10_01", run_uid="run11111")
        long_prefix = "tenant_analytics_scratch_identifier_exceeding_sixty_three_bytes"
        db1 = ctx.register_scratch_db(long_prefix + "_1")
        db2 = ctx.register_scratch_db(long_prefix + "_2")
        self.assertLessEqual(len(db1.encode("utf-8")), 63)
        self.assertLessEqual(len(db2.encode("utf-8")), 63)
        self.assertNotEqual(db1, db2)

        r1 = ctx.register_role(long_prefix + "_1")
        r2 = ctx.register_role(long_prefix + "_2")
        self.assertLessEqual(len(r1.encode("utf-8")), 63)
        self.assertLessEqual(len(r2.encode("utf-8")), 63)
        self.assertNotEqual(r1, r2)


class PgClientUnitTests(unittest.TestCase):
    def test_pg_bin_resolution_precedence(self) -> None:
        p = resolve_pg_bin(explicit="/custom/pg/bin", env={"PG_BIN": "/env/pg/bin"})
        self.assertEqual(p, Path("/custom/pg/bin"))

        p_env = resolve_pg_bin(env={"PG_BIN": "/env/pg/bin"})
        self.assertEqual(p_env, Path("/env/pg/bin"))

    def test_pg_config_from_env_and_args(self) -> None:
        cfg = PgConfig.from_env(
            pg_bin="/opt/pg/bin",
            host="/tmp/sock",
            port=5439,
            user="alice",
            database="db_e2e",
            env={"PGHOST": "/ignored", "PGPORT": "5432"},
        )
        self.assertEqual(cfg.pg_bin, Path("/opt/pg/bin"))
        self.assertEqual(cfg.host, "/tmp/sock")
        self.assertEqual(cfg.port, "5439")
        self.assertEqual(cfg.user, "alice")
        self.assertEqual(cfg.database, "db_e2e")
        cmd = cfg.psql_args()
        self.assertEqual(
            cmd,
            ["/opt/pg/bin/psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-d", "db_e2e"],
        )

    def test_postgres_session_timeout_and_trailing_comment(self) -> None:
        dummy_psql = "\n".join(
            [
                f"#!{sys.executable}",
                "import sys, time",
                "buf = []",
                "for line in sys.stdin:",
                "    s = line.rstrip('\\r\\n')",
                "    if s.startswith('\\\\echo '):",
                "        raw = '\\n'.join(buf)",
                "        if '--HANG' in raw:",
                "            time.sleep(10)",
                "        active = '\\n'.join(ln.split('--', 1)[0] for ln in buf).strip()",
                "        sys.stdout.write(('COMMENT_OK\\n' if active.endswith(';') else 'UNTERMINATED\\n'))",
                "        sys.stdout.write(s[6:] + '\\n')",
                "        sys.stdout.flush()",
                "        buf.clear()",
                "    elif s.startswith('\\\\warn '):",
                "        sys.stderr.write(s[6:] + '\\n')",
                "        sys.stderr.flush()",
                "    else:",
                "        buf.append(s)",
            ]
        ) + "\n"

        with tempfile.TemporaryDirectory() as tmp_dir:
            psql_path = Path(tmp_dir) / "psql"
            psql_path.write_text(dummy_psql, encoding="utf-8")
            os.chmod(psql_path, 0o755)
            cfg = PgConfig.from_env(pg_bin=tmp_dir, env={})

            with PostgresSession(cfg) as sess:
                res = sess.execute("SELECT 1 -- trailing comment")
                self.assertEqual(res.stdout.strip(), "COMMENT_OK")

                t0 = time.monotonic()
                with self.assertRaises(TimeoutError):
                    sess.execute("--HANG\nSELECT 1;", timeout=0.2)
                elapsed = time.monotonic() - t0
                self.assertLess(elapsed, 1.0)

    def test_copy_csv_stdin_quotes_schema(self) -> None:
        dummy_psql = "\n".join(
            [
                f"#!{sys.executable}",
                "import sys",
                "for line in sys.stdin:",
                "    if line.startswith('SET '):",
                "        sys.stdout.write(line)",
            ]
        ) + "\n"

        with tempfile.TemporaryDirectory() as tmp_dir:
            psql_path = Path(tmp_dir) / "psql"
            psql_path.write_text(dummy_psql, encoding="utf-8")
            os.chmod(psql_path, 0o755)
            cfg = PgConfig.from_env(pg_bin=tmp_dir, env={})
            res = copy_csv_stdin(cfg, "tbl", ["1,a"], schema='weird"schema')
            self.assertIn('SET search_path TO "weird""schema", public;', res.stdout)


class RunnerAndCoverageTests(unittest.TestCase):
    def test_coverage_thresholds_and_unique_ids(self) -> None:
        cases = REGISTRY.cases
        ids = [c.id for c in cases]
        self.assertEqual(len(ids), len(set(ids)), "Duplicate test IDs found")

        counts = REGISTRY.summary_counts()
        n_features = counts["feature_count"]
        by_tier = counts["by_tier"]
        by_ft = counts["by_feature_tier"]

        self.assertEqual(n_features, 11)
        self.assertGreaterEqual(by_tier[1], 5 * n_features)
        self.assertGreaterEqual(by_tier[2], 5 * n_features)
        self.assertGreaterEqual(by_tier[3], n_features)
        self.assertGreaterEqual(by_tier[4], max(5, n_features // 2))
        self.assertGreaterEqual(counts["total"], 11 * n_features + max(5, n_features // 2))

        # Exact matrix counts (60 + 61 + 18 + 7 = 146)
        self.assertEqual(by_tier[1], 60)
        self.assertEqual(by_tier[2], 61)
        self.assertEqual(by_tier[3], 18)
        self.assertEqual(by_tier[4], 7)
        self.assertEqual(counts["total"], 146)

        for feat in FEATURES:
            self.assertGreaterEqual(by_ft[feat][1], 5, f"{feat} Tier 1 < 5")
            self.assertGreaterEqual(by_ft[feat][2], 5, f"{feat} Tier 2 < 5")

    def test_cli_filtering_and_list_output(self) -> None:
        parser = run_e2e.build_arg_parser()
        args_t1 = parser.parse_args(["--tier", "1", "--feature", "F03", "--list"])
        sel_t1 = run_e2e.select_cases(args_t1)
        self.assertEqual(len(sel_t1), 6)
        self.assertTrue(all(c.tier == 1 and c.feature == "F03" for c in sel_t1))

        args_glob = parser.parse_args(["--test", "*nan*", "--list"])
        sel_glob = run_e2e.select_cases(args_glob)
        self.assertGreaterEqual(len(sel_glob), 3)
        self.assertTrue(any(c.id == "T1_F11_02_nan_and_infinities" for c in sel_glob))

        listing = run_e2e.format_list_output(REGISTRY.cases)
        self.assertIn("Total=146", listing)
        self.assertIn("T4_07_detach_reattach_lifecycle", listing)


class HelpersUnitTests(unittest.TestCase):
    def test_scalar_and_scalar_int_forward_timeout_pg_config(self) -> None:
        cfg = PgConfig.from_env(pg_bin="/opt/pg/bin", database="db_e2e", env={})
        with patch.object(
            e2e_helpers,
            "run_psql",
            return_value=PsqlResult(0, "42\n", ""),
        ) as mock_run_psql:
            self.assertEqual(
                scalar(cfg, "SELECT 42;", schema="s1", database="db1"),
                "42",
            )
            mock_run_psql.assert_called_with(
                cfg,
                'SET search_path TO "s1", public;\nSELECT 42;',
                database="db1",
                check=True,
                timeout=120.0,
            )

            self.assertEqual(
                scalar_int(cfg, "SELECT 42;", schema="s1", database="db1"),
                42,
            )
            mock_run_psql.assert_called_with(
                cfg,
                'SET search_path TO "s1", public;\nSELECT 42;',
                database="db1",
                check=True,
                timeout=120.0,
            )

            self.assertEqual(
                scalar(cfg, "SELECT 42;", schema="s1", database="db1", timeout=180.0),
                "42",
            )
            mock_run_psql.assert_called_with(
                cfg,
                'SET search_path TO "s1", public;\nSELECT 42;',
                database="db1",
                check=True,
                timeout=180.0,
            )

            self.assertEqual(
                scalar_int(cfg, "SELECT 42;", schema="s1", database="db1", timeout=180.0),
                42,
            )
            mock_run_psql.assert_called_with(
                cfg,
                'SET search_path TO "s1", public;\nSELECT 42;',
                database="db1",
                check=True,
                timeout=180.0,
            )

    def test_scalar_and_scalar_int_forward_timeout_postgres_session(self) -> None:
        sess = MagicMock(spec=PostgresSession)
        sess.execute.return_value = PsqlResult(0, "42\n", "")

        self.assertEqual(scalar(sess, "SELECT 42;"), "42")
        sess.execute.assert_called_with("SELECT 42;", check=True, timeout=120.0)

        self.assertEqual(scalar_int(sess, "SELECT 42;"), 42)
        sess.execute.assert_called_with("SELECT 42;", check=True, timeout=120.0)

        self.assertEqual(scalar(sess, "SELECT 42;", timeout=180.0), "42")
        sess.execute.assert_called_with("SELECT 42;", check=True, timeout=180.0)

        self.assertEqual(
            scalar_int(sess, "SELECT 42;", schema="s1", timeout=180.0),
            42,
        )
        sess.execute.assert_called_with(
            'SET search_path TO "s1", public;\nSELECT 42;',
            check=True,
            timeout=180.0,
        )

    def test_scalar_and_scalar_int_enforce_timeout_with_dummy_psql(self) -> None:
        dummy_psql = "\n".join(
            [
                f"#!{sys.executable}",
                "import sys, time",
                "buf = []",
                "for line in sys.stdin:",
                "    s = line.rstrip('\\r\\n')",
                "    if s.startswith('\\\\echo '):",
                "        raw = '\\n'.join(buf)",
                "        if '--HANG' in raw:",
                "            time.sleep(10)",
                "        sys.stdout.write('42\\n')",
                "        sys.stdout.write(s[6:] + '\\n')",
                "        sys.stdout.flush()",
                "        buf.clear()",
                "    elif s.startswith('\\\\warn '):",
                "        sys.stderr.write(s[6:] + '\\n')",
                "        sys.stderr.flush()",
                "    else:",
                "        buf.append(s)",
                "if buf:",
                "    raw = '\\n'.join(buf)",
                "    if '--HANG' in raw:",
                "        time.sleep(10)",
                "    sys.stdout.write('42\\n')",
                "    sys.stdout.flush()",
            ]
        ) + "\n"

        with tempfile.TemporaryDirectory() as tmp_dir:
            psql_path = Path(tmp_dir) / "psql"
            psql_path.write_text(dummy_psql, encoding="utf-8")
            os.chmod(psql_path, 0o755)
            cfg = PgConfig.from_env(pg_bin=tmp_dir, env={})

            self.assertEqual(scalar(cfg, "SELECT 42;", timeout=5.0), "42")
            self.assertEqual(scalar_int(cfg, "SELECT 42;", timeout=5.0), 42)

            t0 = time.monotonic()
            with self.assertRaises(subprocess.TimeoutExpired):
                scalar(cfg, "--HANG\nSELECT 1;", timeout=0.2)
            self.assertLess(time.monotonic() - t0, 1.0)

            t0 = time.monotonic()
            with self.assertRaises(subprocess.TimeoutExpired):
                scalar_int(cfg, "--HANG\nSELECT 1;", timeout=0.2)
            self.assertLess(time.monotonic() - t0, 1.0)

            with PostgresSession(cfg) as sess:
                self.assertEqual(scalar(sess, "SELECT 42;", timeout=5.0), "42")
                self.assertEqual(scalar_int(sess, "SELECT 42;", timeout=5.0), 42)

            with PostgresSession(cfg) as sess:
                t0 = time.monotonic()
                with self.assertRaises(TimeoutError):
                    scalar(sess, "--HANG\nSELECT 1;", timeout=0.2)
                self.assertLess(time.monotonic() - t0, 1.0)

            with PostgresSession(cfg) as sess:
                t0 = time.monotonic()
                with self.assertRaises(TimeoutError):
                    scalar_int(sess, "--HANG\nSELECT 1;", timeout=0.2)
                self.assertLess(time.monotonic() - t0, 1.0)


if __name__ == "__main__":
    unittest.main()
