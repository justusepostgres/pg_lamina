"""Offline unit tests for oracle.py, cluster.py, and registry.py (no PG required)."""
from __future__ import annotations

from decimal import Decimal
from pathlib import Path
import shutil
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from . import cases_tier1, cluster, concurrent, oracle, registry, run_e2e
from .pg_client import PgConfig, PsqlError, PsqlResult
from .registry import ALL_BUG_IDS, REGISTRY, TestContext


class OracleUnitTests(unittest.TestCase):
    def test_parse_json_lines_preserves_decimal_precision(self) -> None:
        raw = '{"s": 55340232221128654842, "f": 0.1234567890123456789, "neg": -0.0, "nan": "NaN"}\n'
        rows = oracle.parse_json_lines(raw)
        self.assertEqual(len(rows), 1)
        self.assertIs(type(rows[0]["s"]), int)
        self.assertEqual(rows[0]["s"], 55340232221128654842)
        self.assertIsInstance(rows[0]["f"], Decimal)
        self.assertEqual(rows[0]["f"], Decimal("0.1234567890123456789"))
        self.assertIsInstance(rows[0]["neg"], Decimal)
        self.assertEqual(rows[0]["nan"], "NaN")

    def test_special_floats_equality_and_mismatch(self) -> None:
        oracle.compare_results(
            [{"mn": 1.0, "mx": "NaN", "pos": "Infinity", "neg": "-Infinity"}],
            [{"mn": Decimal("1.0"), "mx": float("nan"), "pos": float("inf"), "neg": float("-inf")}],
            float_cols=("mn", "mx", "pos", "neg"),
        )
        with self.assertRaises(oracle.OracleMismatch):
            oracle.compare_results(
                [{"mx": 0.0}],
                [{"mx": "NaN"}],
                float_cols=("mx",),
            )
        with self.assertRaises(oracle.OracleMismatch):
            oracle.compare_results(
                [{"pos": "-Infinity"}],
                [{"pos": "Infinity"}],
                float_cols=("pos",),
            )

    def test_neg_zero_equivalence_ordered_and_unordered(self) -> None:
        actual = [{"f": Decimal("-0.0"), "c": 2}, {"f": Decimal("1.5"), "c": 1}]
        expected = [{"f": 0, "c": 2}, {"f": Decimal("1.5"), "c": 1}]
        oracle.compare_results(actual, expected, ordered=False, int_cols=("c",), float_cols=("f",))
        oracle.compare_results(actual, expected, ordered=True, int_cols=("c",), float_cols=("f",))

    def test_bool_strictly_separate_from_int_and_float(self) -> None:
        with self.assertRaises(oracle.OracleMismatch):
            oracle.compare_results([{"b": False}], [{"b": 0}])
        with self.assertRaises(oracle.OracleMismatch):
            oracle.compare_results([{"b": True}], [{"b": 1}])
        with self.assertRaises(oracle.OracleMismatch):
            oracle.compare_results([{"b": False}], [{"b": Decimal("0.0")}])
        oracle.compare_results([{"b": False, "n": 0}], [{"b": False, "n": Decimal("-0.0")}])

    def test_numeric_and_int_cols_strictness(self) -> None:
        oracle.compare_results(
            [{"s": 55340232221128654842}],
            [{"s": Decimal("55340232221128654842")}],
            numeric_cols=("s",),
        )
        with self.assertRaises(oracle.OracleMismatch):
            oracle.compare_results(
                [{"s": 55340232221128654843}],
                [{"s": Decimal("55340232221128654842")}],
                numeric_cols=("s",),
            )
        with self.assertRaises(oracle.OracleMismatch):
            oracle.compare_results([{"c": Decimal("1.0")}], [{"c": 1}], int_cols=("c",))

    def test_bpchar_timestamp_and_explicit_null_keys(self) -> None:
        actual = [{"code": "AB   ", "ts": "2026-01-01 10:00:00.000000", "opt": None}]
        expected = [{"code": "AB", "ts": "2026-01-01T10:00:00", "opt": None}]
        oracle.compare_results(actual, expected, bpchar_cols=("code",), timestamp_cols=("ts",), int_cols=("opt",))
        with self.assertRaises(oracle.OracleMismatch):
            oracle.compare_results(actual, [{"code": "AB", "ts": "2026-01-01T10:00:00"}])

    def test_unordered_bipartite_bucket_match(self) -> None:
        actual = [
            {"k": "a", "v": Decimal("1.0000000001")},
            {"k": "a", "v": Decimal("2.0000000001")},
        ]
        expected = [
            {"k": "a", "v": Decimal("2.0")},
            {"k": "a", "v": Decimal("1.0")},
        ]
        oracle.compare_results(actual, expected, ordered=False, float_cols=("v",))

    def test_assert_overflow_safe_behavior(self) -> None:
        cfg = PgConfig(pg_bin=Path("/usr/bin"), host="/tmp", port=59999)
        oracle_out = PsqlResult(0, '{"k": 1, "s": 55340232221128654842}\n', "")
        # Case 1: lamina returns explicit overflow error -> PASS
        with patch.object(oracle, "_exec_conn", side_effect=[oracle_out, PsqlError("ERROR: bigint out of range", stderr="ERROR: bigint out of range")]):
            oracle.assert_overflow_safe(cfg, "SELECT k, sum(bi) AS s FROM t GROUP BY k", "SELECT k, sum(bi::numeric) AS s FROM h GROUP BY k", int_cols=("k",), numeric_cols=("s",))
        # Case 2: lamina returns widened exact value -> PASS
        lam_ok = PsqlResult(0, '{"k": 1, "s": 55340232221128654842}\n', "")
        with patch.object(oracle, "_exec_conn", side_effect=[oracle_out, lam_ok]):
            oracle.assert_overflow_safe(cfg, "SELECT k, sum(bi) AS s FROM t GROUP BY k", "SELECT k, sum(bi::numeric) AS s FROM h GROUP BY k", int_cols=("k",), numeric_cols=("s",))
        # Case 3: lamina silently wraps to -6 -> FAIL
        lam_wrap = PsqlResult(0, '{"k": 1, "s": -6}\n', "")
        with patch.object(oracle, "_exec_conn", side_effect=[oracle_out, lam_wrap]):
            with self.assertRaises(oracle.OracleMismatch):
                oracle.assert_overflow_safe(cfg, "SELECT k, sum(bi) AS s FROM t GROUP BY k", "SELECT k, sum(bi::numeric) AS s FROM h GROUP BY k", int_cols=("k",), numeric_cols=("s",))

    def test_assert_oracle_error(self) -> None:
        cfg = PgConfig(pg_bin=Path("/usr/bin"), host="/tmp", port=59999)
        err = PsqlError("ERROR: date/time field value out of range", stderr="ERROR: date/time field value out of range")
        with patch.object(oracle, "_exec_conn", side_effect=[err, err]):
            oracle.assert_oracle_error(cfg, "SELECT 1", "SELECT 1", expected_substrings=("out of range",))
        with patch.object(oracle, "_exec_conn", side_effect=[PsqlResult(0, "1\n", "")]):
            with self.assertRaises(oracle.OracleMismatch):
                oracle.assert_oracle_error(cfg, "SELECT 1", "SELECT 1", oracle_only=True)

    def test_subnormal_abs_tol_zero_separates_from_zero(self) -> None:
        with self.assertRaises(oracle.OracleMismatch):
            oracle.compare_results(
                [{"f": Decimal("-1E-308")}],
                [{"f": Decimal("0")}],
                float_cols=("f",),
                abs_tol=0.0,
            )
        with self.assertRaises(oracle.OracleMismatch):
            oracle.compare_results(
                [{"f": Decimal("-1E-308")}],
                [{"f": Decimal("1E-308")}],
                float_cols=("f",),
                abs_tol=0.0,
            )
        oracle.compare_results(
            [{"f": Decimal("-0.0"), "c": 2}],
            [{"f": 0, "c": 2}],
            int_cols=("c",),
            float_cols=("f",),
            abs_tol=0.0,
        )

    def test_t1_18_01_and_02_fail_on_broken_stubs_and_pass_when_removed(self) -> None:
        cfg = PgConfig(pg_bin=Path("/usr/bin"), host="/tmp", port=59999, database="e2e_work")
        dummy_cluster = SimpleNamespace(
            pg_bin=Path("/usr/bin"),
            port=59999,
            keep_tmp=False,
            base_config=lambda db="postgres": cfg.with_database(db),
            paths=SimpleNamespace(root=Path("/nonexistent")),
        )
        expected_csv = [
            {"id": 10, "dt": "2026-01-01", "ok": True, "amount": Decimal("12.5"), "note": "hello"},
            {"id": 20, "dt": "2026-02-28", "ok": False},
        ]
        expected_tsv = [
            {"id": 1, "dt": "2026-01-01", "score": Decimal("3.5"), "note": "alpha"},
            {"id": 2, "dt": "2026-02-02"},
        ]

        # Broken stub present in pg_proc (cnt=1) -> raises PsqlError -> MUST FAIL
        for fn, expected_rows in (
            (cases_tier1.test_t1_18_01, expected_csv),
            (cases_tier1.test_t1_18_02, expected_tsv),
        ):
            ctx = TestContext(cluster=dummy_cluster, oracle_only=False, fixtures_dir=Path("/nonexistent"))
            with (
                patch.object(registry, "run_sql"),
                patch.object(cases_tier1, "run_sql"),
                patch.object(cases_tier1, "_write_temp_fixture", return_value=Path("/nonexistent/fix")),
                patch.object(Path, "read_text", return_value="h1,h2\n1,2\n"),
                patch.object(oracle, "copy_csv_stdin"),
                patch.object(oracle, "query_pg_oracle", return_value=expected_rows),
                patch.object(oracle, "query_scalar", return_value="1"),
                patch.object(
                    oracle,
                    "_exec_conn",
                    side_effect=PsqlError("ERROR: ingest stub broken", stderr="ERROR: ingest stub broken"),
                ),
            ):
                with self.assertRaises(PsqlError):
                    fn(ctx)

        # Function removed from pg_proc (cnt=0) and calling it raises does not exist -> PASS
        for fn, expected_rows in (
            (cases_tier1.test_t1_18_01, expected_csv),
            (cases_tier1.test_t1_18_02, expected_tsv),
        ):
            ctx = TestContext(cluster=dummy_cluster, oracle_only=False, fixtures_dir=Path("/nonexistent"))
            with (
                patch.object(registry, "run_sql"),
                patch.object(cases_tier1, "run_sql"),
                patch.object(cases_tier1, "_write_temp_fixture", return_value=Path("/nonexistent/fix")),
                patch.object(Path, "read_text", return_value="h1,h2\n1,2\n"),
                patch.object(oracle, "copy_csv_stdin"),
                patch.object(oracle, "query_pg_oracle", return_value=expected_rows),
                patch.object(oracle, "query_scalar", return_value="0"),
                patch.object(cases_tier1, "query_scalar", return_value="0"),
                patch.object(
                    oracle,
                    "_exec_conn",
                    side_effect=PsqlError(
                        "ERROR: function lamina.ingest() does not exist",
                        stderr="ERROR: function lamina.ingest() does not exist",
                    ),
                ),
            ):
                fn(ctx)


class ClusterUnitTests(unittest.TestCase):
    def test_port_allocation_rejects_dev_port_55437(self) -> None:
        with self.assertRaises(ValueError):
            cluster.allocate_free_port(55437, allow_dev_port=False)
        self.assertEqual(cluster.allocate_free_port(55437, allow_dev_port=True), 55437)
        free_port = cluster.allocate_free_port()
        self.assertNotEqual(free_port, 55437)
        self.assertGreater(free_port, 0)

    def test_cluster_paths_and_long_pgdata_length(self) -> None:
        scratch = Path(tempfile.mkdtemp(prefix="unit_pgl_"))
        try:
            p_std = cluster.build_cluster_paths("standard", base_dir=scratch)
            self.assertTrue(p_std.sock_dir.name == "s")
            self.assertLess(len(str(p_std.sock_dir)), 90)

            p_long = cluster.build_cluster_paths("long_pgdata", base_dir=scratch)
            cluster.validate_long_pgdata(p_long.pgdata, min_len=115)
            self.assertGreater(len(str(p_long.pgdata)), 115)
            self.assertLess(len(str(p_long.sock_dir)), 90)

            for target_len in (95, 96, 108, 120):
                p_custom = cluster.build_cluster_paths("standard", base_dir=scratch, target_pgdata_len=target_len)
                self.assertEqual(len(str(p_custom.pgdata)), target_len)
        finally:
            shutil.rmtree(scratch, ignore_errors=True)

    def test_run_e2e_cluster_reconcile_intervals(self) -> None:
        args = run_e2e.build_parser().parse_args([])
        with patch.object(cluster, "resolve_pg_bin", return_value=Path("/usr/bin")):
            std_cl = run_e2e._create_standard_cluster(args, profile="standard")
            long_cl = run_e2e._create_long_cluster(args)
            try:
                self.assertEqual(std_cl.reconcile_interval_ms, 0)
                self.assertEqual(long_cl.reconcile_interval_ms, 200)
            finally:
                std_cl.cleanup()
                long_cl.cleanup()


class ConcurrentUnitTests(unittest.TestCase):
    def test_rebuild_race_uses_single_do_statement(self) -> None:
        cfg = PgConfig(pg_bin=Path("/usr/bin"), host="/tmp", port=59999, database="db")
        events: list[tuple[str, str]] = []
        s1_sqls: list[str] = []

        class _FakeSession:
            def __init__(self, _cfg, *, application_name=None, **_kwargs):
                self.app = application_name or ""
                events.append(("open", self.app))

            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc, tb):
                events.append(("close", self.app))

            def execute(self, sql: str, **_kwargs):
                events.append(("exec", f"{self.app}:{sql}"))
                if self.app.startswith("pgl_reconcile_"):
                    s1_sqls.append(sql)
                return PsqlResult(0, "", "")

        def _fake_wait(*_args, **_kwargs):
            events.append(("wait_for_session_state", ""))
            return {"pid": 1, "state": "active", "query": "DO $pgl_conc$ ..."}

        with (
            patch.object(concurrent, "PostgresSession", _FakeSession),
            patch.object(concurrent, "wait_for_session_state", side_effect=_fake_wait),
            patch.object(concurrent.time, "sleep"),
        ):
            o1, o2 = concurrent.run_concurrent_insert_during_rebuild(
                cfg,
                schema="s1",
                table_name="h",
                lamina_name="l_t",
                sleep_seconds=1.2,
                insert_sql="INSERT INTO h VALUES (2, 'b');",
            )

        self.assertTrue(o1.ok, o1.error)
        self.assertTrue(o2.ok, o2.error)
        do_stmts = [q for q in s1_sqls if q.startswith("DO $pgl_conc$ BEGIN")]
        self.assertEqual(len(do_stmts), 1, f"Expected single DO $pgl_conc$ block, got: {s1_sqls!r}")
        self.assertIn("PERFORM lamina.reconcile_table('l_t');", do_stmts[0])
        self.assertIn("PERFORM pg_sleep(1.2);", do_stmts[0])
        self.assertTrue(do_stmts[0].endswith("END $pgl_conc$;"))
        self.assertFalse(any("SELECT lamina.reconcile_table" in q for q in s1_sqls))

        # Verify Session 2 opens and runs SET search_path BEFORE wait_for_session_state
        wait_idx = next(i for i, (ev, _) in enumerate(events) if ev == "wait_for_session_state")
        s2_open_idx = next(i for i, (ev, val) in enumerate(events) if ev == "open" and val.startswith("pgl_writer_"))
        s2_sp_idx = next(
            i for i, (ev, val) in enumerate(events)
            if ev == "exec" and val.startswith("pgl_writer_") and "SET search_path" in val
        )
        self.assertLess(s2_open_idx, wait_idx)
        self.assertLess(s2_sp_idx, wait_idx)


class RegistryCompletenessTests(unittest.TestCase):
    def test_all_five_tiers_and_18_bugs_covered(self) -> None:
        run_e2e.load_all_cases()
        cases = REGISTRY.all_cases()
        tier1 = [c for c in cases if c.tier == 1]
        tier2 = [c for c in cases if c.tier == 2]
        tier3 = [c for c in cases if c.tier == 3]
        tier4 = [c for c in cases if c.tier == 4]
        tier5 = [c for c in cases if c.tier == 5]

        self.assertGreaterEqual(len(tier1), 90)
        self.assertEqual(len(tier1), 108)
        self.assertGreaterEqual(len(tier2), 90)
        self.assertEqual(len(tier2), 96)
        self.assertGreaterEqual(len(tier3), 18)
        self.assertEqual(len(tier3), 24)
        self.assertGreaterEqual(len(tier4), 9)
        self.assertEqual(len(tier4), 10)
        self.assertEqual(len(tier5), 15)
        self.assertEqual(len(cases), 253)

        # Tier 1 must have >= 5 tests per bug B01..B18
        for bug_id in ALL_BUG_IDS:
            t1_for_bug = [c for c in tier1 if bug_id in c.bug_ids]
            self.assertGreaterEqual(len(t1_for_bug), 5, f"Tier 1 under-covered for {bug_id}")
            all_for_bug = [c for c in cases if bug_id in c.bug_ids]
            self.assertGreaterEqual(len(all_for_bug), 6, f"Total under-covered for {bug_id}")


if __name__ == "__main__":
    unittest.main()
