"""Offline self-test suite for tests/e2e_milestones (100% Python stdlib, no PG required)."""
from __future__ import annotations

import contextlib
import datetime as dt
from decimal import Decimal
import io
import os
from pathlib import Path
import shutil
import struct
import sys
import tempfile
import unittest
from unittest import mock

from . import harness, registry, runner


class TestOracleUnit(unittest.TestCase):
    """Verify PgOracle normalization, NULL vs NaN separation, tolerances, and SQL stripping."""

    def test_null_strictly_distinct_from_nonfinite_floats(self) -> None:
        for tok in ("NaN", "Infinity", "-Infinity"):
            for ordered in (True, False):
                with self.assertRaises(harness.OracleMismatch):
                    harness.assert_rows_equal([{"f": None}], [{"f": tok}], ordered=ordered)
                with self.assertRaises(harness.OracleMismatch):
                    harness.assert_rows_equal([{"f": tok}], [{"f": None}], ordered=ordered)

        # Matching special floats across str / float / Decimal
        harness.assert_rows_equal(
            [{"a": "NaN", "b": "Infinity", "c": "-Infinity"}],
            [{"a": float("nan"), "b": Decimal("Infinity"), "c": float("-inf")}],
            ordered=True,
        )
        harness.assert_rows_equal(
            [{"id": 1, "f": "NaN"}, {"id": 2, "f": 1.5}],
            [{"id": 2, "f": 1.5}, {"id": 1, "f": float("nan")}],
            ordered=False,
            float_cols=("f",),
        )

    def test_signed_zero_bool_and_decimal_precision(self) -> None:
        # -0.0 == 0.0 == 0 == Decimal("-0.0")
        harness.assert_rows_equal(
            [{"z": -0.0, "d": Decimal("-0.0")}],
            [{"z": 0.0, "d": 0}],
            ordered=True,
            float_cols=("z",),
        )
        harness.assert_rows_equal(
            [{"z": -0.0}],
            [{"z": Decimal("0.0")}],
            ordered=False,
            float_cols=("z",),
        )

        # bool strictly distinct from int / float / Decimal
        for num in (0, 1, 0.0, 1.0, Decimal("0"), Decimal("1")):
            with self.assertRaises(harness.OracleMismatch):
                harness.assert_rows_equal([{"b": False}], [{"b": num}], ordered=True)
            with self.assertRaises(harness.OracleMismatch):
                harness.assert_rows_equal([{"b": True}], [{"b": num}], ordered=True)

        # >2^53 integer & Decimal precision preserved
        big1 = (1 << 53) + 1
        big2 = (1 << 53) + 2
        with self.assertRaises(harness.OracleMismatch):
            harness.assert_rows_equal([{"x": big1}], [{"x": big2}], ordered=True)
        with self.assertRaises(harness.OracleMismatch):
            harness.assert_rows_equal(
                [{"x": Decimal(big1)}],
                [{"x": Decimal(big2)}],
                ordered=True,
                numeric_cols=("x",),
            )
        harness.assert_rows_equal(
            [{"x": Decimal("12345678901234567890.125")}],
            [{"x": Decimal("12345678901234567890.1250")}],
            ordered=True,
            numeric_cols=("x",),
        )

        # >2^53 int/Decimal vs float preserves exact precision in untyped mode
        for ordered in (True, False):
            with self.assertRaises(harness.OracleMismatch):
                harness.assert_rows_equal(
                    [{"x": big1}],
                    [{"x": float(1 << 53)}],
                    ordered=ordered,
                )
            with self.assertRaises(harness.OracleMismatch):
                harness.assert_rows_equal(
                    [{"x": Decimal(big1)}],
                    [{"x": float(1 << 53)}],
                    ordered=ordered,
                )

        # Exact float representation of (1<<53)+2 matches; explicit float_cols or float-vs-float keep tolerance
        harness.assert_rows_equal(
            [{"x": big2}],
            [{"x": float(big2)}],
            ordered=True,
        )
        harness.assert_rows_equal(
            [{"x": big1}],
            [{"x": float(1 << 53)}],
            ordered=True,
            float_cols=("x",),
        )
        harness.assert_rows_equal(
            [{"x": 1e20, "y": 100}],
            [{"x": 1e20 * (1.0 + 1e-12), "y": 100.0 + 1e-11}],
            ordered=True,
        )

    def test_bpchar_timestamps_and_bipartite_matching(self) -> None:
        harness.assert_rows_equal(
            [{"ts": "2024-02-29 03:04:05.120000", "c": "AB  ", "v": 1.0000000002}],
            [{"ts": "2024-02-29T03:04:05.12", "c": "AB", "v": 1.0}],
            ordered=True,
            bpchar_cols=("c",),
            timestamp_cols=("ts",),
            float_cols=("v",),
        )

        # Ordered fails on swapped rows; unordered passes via bipartite matching
        act = [{"k": "a", "v": 1.0000000004}, {"k": "a", "v": 2.0}]
        exp = [{"k": "a", "v": 2.0000000004}, {"k": "a", "v": 1.0}]
        with self.assertRaises(harness.OracleMismatch):
            harness.assert_rows_equal(act, exp, ordered=True, float_cols=("v",))
        harness.assert_rows_equal(act, exp, ordered=False, float_cols=("v",))

    def test_strip_comments_and_query_wrappers(self) -> None:
        cases = [
            ("SELECT 1 AS x -- trailing comment\n", "SELECT 1 AS x"),
            ("SELECT 1 AS x; /* blk */", "SELECT 1 AS x"),
            ("SELECT 1 AS x; /* outer /* inner */ */ -- end\n", "SELECT 1 AS x"),
            ("SELECT '--keep;' AS s; -- tail", "SELECT '--keep;' AS s"),
            ("SELECT 'it''s; -- ok' AS s; /* c */", "SELECT 'it''s; -- ok' AS s"),
            ("SELECT $q$a; -- b$q$ AS s; /* c */", "SELECT $q$a; -- b$q$ AS s"),
            ("SELECT E'a\\'; -- ' AS s; -- c", "SELECT E'a\\'; -- ' AS s"),
        ]
        for raw, expected in cases:
            self.assertEqual(harness._strip_trailing_semicolon_and_comments(raw), expected)

        cfg = harness.PgConfig(pg_bin=Path("/usr/bin"), host="/tmp/s", port=54321)
        seen: list[str] = []

        def fake_run_sql(c, sql, **kwargs):
            seen.append((sql, kwargs.get("gucs")))
            return harness.PsqlResult(returncode=0, stdout='{"x": 1.5}\n', stderr="")

        with mock.patch.object(harness, "run_sql", side_effect=fake_run_sql):
            rows = harness.query_lamina(cfg, "SELECT 3 / 2 AS x", dialect="clickhouse")
            self.assertEqual(rows, [{"x": Decimal("1.5")}])
            self.assertEqual(seen[0][1], {"lamina.sql_dialect": "clickhouse"})
            self.assertIn("FROM lamina.query('SELECT 3 / 2 AS x') AS q;", seen[0][0])

            rows_pg = harness.query_pg(cfg, "SELECT 1 AS x; -- comment")
            self.assertEqual(rows_pg, [{"x": Decimal("1.5")}])
            self.assertIn("FROM (SELECT 1 AS x\n) AS _oracle_row;", seen[1][0])

        with self.assertRaises(ValueError):
            harness.query_lamina(cfg, "SELECT 1", dialect="mysql")
        with self.assertRaises(ValueError):
            harness.query_pg(cfg, "-- comment only\n;")
        with self.assertRaises(ValueError):
            harness.explain_sql(cfg, "-- only comment\n/* block */ ;")


class TestClusterAndConfigIsolationUnit(unittest.TestCase):
    """Verify port allocation, SUN_LEN paths, binary resolution, and PgConfig."""

    def test_allocate_free_port_rejects_dev_port(self) -> None:
        port = harness.allocate_free_port()
        self.assertGreater(port, 0)
        self.assertNotEqual(port, harness.DEV_PORT)
        with self.assertRaises(ValueError):
            harness.allocate_free_port(harness.DEV_PORT)

    def test_cluster_paths_and_sun_len_safety(self) -> None:
        paths = harness.build_cluster_paths()
        try:
            self.assertTrue(str(paths.root).startswith("/tmp/pgl_m_"))
            self.assertEqual(paths.sock_dir, paths.root / "s")
            self.assertLess(len(str(paths.sock_dir).encode("utf-8")), harness.MACOS_SUN_LEN)
            engine_sock = paths.pgdata / "pg_lamina" / "engine.sock"
            self.assertLess(len(str(engine_sock).encode("utf-8")), harness.MACOS_SUN_LEN)
        finally:
            shutil.rmtree(paths.root, ignore_errors=True)

    def test_resolve_pg_bin_skips_client_only_libpq_and_pg_config_env(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pgl_st_bin_") as td:
            root = Path(td)
            libpq_bin = root / "libpq" / "bin"
            srv_bin = root / "pg17" / "bin"
            libpq_bin.mkdir(parents=True)
            srv_bin.mkdir(parents=True)

            # Client-only libpq/bin has only psql
            (libpq_bin / "psql").write_text("#!/bin/sh\n", encoding="utf-8")
            os.chmod(libpq_bin / "psql", 0o755)

            # Server bin has initdb, pg_ctl, psql
            for tool in ("initdb", "pg_ctl", "psql"):
                p = srv_bin / tool
                p.write_text("#!/bin/sh\n", encoding="utf-8")
                os.chmod(p, 0o755)

            # Explicit server bin passes; client-only explicit dir fails
            self.assertEqual(harness.resolve_pg_bin(explicit=srv_bin), srv_bin)
            with self.assertRaises(FileNotFoundError):
                harness.resolve_pg_bin(explicit=libpq_bin)

            # When standard OS paths don't match an unused major (e.g. 99),
            # PATH pointing to libpq/bin is skipped and PG_BIN server dir wins
            fake_env = {
                "PATH": f"{libpq_bin}:{srv_bin}",
                "PG_BIN": str(srv_bin),
            }
            self.assertEqual(
                harness.resolve_pg_bin(pg_major=99, env=fake_env),
                srv_bin,
            )

            # Without PG_BIN, PATH scanning still skips client-only libpq/bin and finds srv_bin
            self.assertEqual(
                harness.resolve_pg_bin(pg_major=99, env={"PATH": f"{libpq_bin}:{srv_bin}"}),
                srv_bin,
            )
            with self.assertRaises(FileNotFoundError):
                harness.resolve_pg_bin(pg_major=99, env={"PATH": str(libpq_bin)})

            # Verify child_env strips ambient PG* vars and with_user switches role
            cfg = harness.PgConfig(pg_bin=srv_bin, host="/tmp/s", port=54321)
            role_cfg = cfg.with_user("bi_reader").with_database("analytics")
            with mock.patch.dict(
                os.environ,
                {"PGPORT": "55437", "PGHOST": ".local", "PGDATA": "/bad", "PGUSER": "evil"},
            ):
                env = role_cfg.child_env(application_name="bi_test")
            self.assertEqual(env["PGHOST"], "/tmp/s")
            self.assertEqual(env["PGPORT"], "54321")
            self.assertEqual(env["PGUSER"], "bi_reader")
            self.assertEqual(env["PGDATABASE"], "analytics")
            self.assertEqual(env["PGAPPNAME"], "bi_test")
            self.assertNotIn("PGDATA", env)

    def test_ephemeral_cluster_default_dialect_and_context_cleanup(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pgl_st_cl_") as td:
            srv_bin = Path(td) / "bin"
            srv_bin.mkdir(parents=True)
            for tool in ("initdb", "pg_ctl", "psql"):
                p = srv_bin / tool
                p.write_text("#!/bin/sh\n", encoding="utf-8")
                os.chmod(p, 0o755)

            cl = harness.EphemeralCluster(pg_bin=srv_bin, base_dir=Path(td))
            try:
                self.assertEqual(cl.sql_dialect, "clickhouse")
                self.assertNotEqual(cl.port, harness.DEV_PORT)
                ctx = harness.TestContext(cluster=cl, test_id="unit_ctx", create_schema=False)
                ctx.track_lamina_table("l_tbl")
                ctx.track_foreign_table("ft_tbl")
                ctx._created_roles.append("r_non_su")
                ctx._created_schemas.append((cl.work_db, ctx.schema_name))
                tmp_d = ctx.make_tmp_dir("unit")
                self.assertTrue(tmp_d.is_dir())

                executed: list[str] = []

                def fake_run_sql(c, sql, **kwargs):
                    executed.append(sql)
                    return harness.PsqlResult(returncode=0, stdout="", stderr="")

                with mock.patch.object(harness, "run_sql", side_effect=fake_run_sql):
                    ctx.cleanup()

                self.assertFalse(tmp_d.exists())
                joined = "\n".join(executed)
                self.assertIn(
                    "table_name='projections' AND column_name='table_name'",
                    joined,
                )
                self.assertLess(
                    joined.index("DELETE FROM lamina.tables WHERE name = 'l_tbl'"),
                    joined.index("DROP FOREIGN TABLE IF EXISTS"),
                )
                self.assertLess(
                    joined.index("DROP FOREIGN TABLE IF EXISTS"),
                    joined.index(f"DROP SCHEMA IF EXISTS {harness.sql_ident(ctx.schema_name)} CASCADE"),
                )
                self.assertLess(
                    joined.index(f"DROP SCHEMA IF EXISTS {harness.sql_ident(ctx.schema_name)} CASCADE"),
                    joined.index("DROP ROLE IF EXISTS"),
                )
            finally:
                cl.cleanup()


class TestRegistryAndCoverageUnit(unittest.TestCase):
    """Verify @tier/@feature stacking orders, duplicate checks, discovery, and thresholds."""

    def test_feature_normalization_and_decorator_stacking(self) -> None:
        self.assertEqual(len(registry.FEATURES), 11)
        self.assertEqual(registry.sorted_features(), [f"F{i}" for i in range(1, 12)])
        self.assertEqual(registry.normalize_feature("F01"), "F1")
        self.assertEqual(registry.normalize_feature("f11"), "F11")
        for bad in ("F0", "F12", "X1", ""):
            with self.assertRaises(ValueError):
                registry.normalize_feature(bad)

        reg = registry.TestRegistry()

        @registry.tier(1, registry=reg)
        @registry.feature("F3", "F1", description="tier above feature")
        def t_order_a(ctx) -> None:
            pass

        @registry.feature("F4", description="feature above tier")
        @registry.tier(2, registry=reg)
        def t_order_b(ctx) -> None:
            pass

        @registry.register_test(tier=3, feature="F5", related_features=("F3",), registry=reg)
        def t_order_c(ctx) -> None:
            pass

        cases = reg.cases
        self.assertEqual(len(cases), 3)
        self.assertEqual(cases[0].test_id, "t_order_a")
        self.assertEqual(cases[0].tier, 1)
        self.assertEqual(cases[0].feature, "F3")
        self.assertEqual(cases[0].related_features, ("F1",))
        self.assertEqual(cases[1].test_id, "t_order_b")
        self.assertEqual(cases[1].tier, 2)
        self.assertEqual(cases[2].tier, 3)

        # Duplicate test_id rejection
        with self.assertRaises(ValueError):
            @registry.tier(1, registry=reg)
            @registry.feature("F1", test_id="t_order_a")
            def t_dup(ctx) -> None:
                pass

    def test_validate_coverage_pass_and_fail(self) -> None:
        reg = registry.TestRegistry()
        for feat in registry.sorted_features():
            for i in range(5):
                @registry.tier(1, registry=reg)
                @registry.feature(feat, test_id=f"t1_{feat}_{i}")
                def _t1(ctx) -> None:
                    pass

                @registry.tier(2, registry=reg)
                @registry.feature(feat, test_id=f"t2_{feat}_{i}")
                def _t2(ctx) -> None:
                    pass

        for i in range(11):
            @registry.tier(3, registry=reg)
            @registry.feature(f"F{(i % 11) + 1}", test_id=f"t3_{i}")
            def _t3(ctx) -> None:
                pass

        for i in range(6):
            @registry.tier(4, registry=reg)
            @registry.feature(f"F{(i % 11) + 1}", test_id=f"t4_{i}")
            def _t4(ctx) -> None:
                pass

        self.assertEqual(registry.validate_coverage(reg.cases), [])
        registry.assert_coverage_thresholds(reg.cases)

        # Remove one Tier 1 test for F7 and verify failure
        reduced = [c for c in reg.cases if c.test_id != "t1_F7_0"]
        violations = registry.validate_coverage(reduced)
        self.assertTrue(any("F7 Tier 1 count 4 < required 5" in v for v in violations))
        with self.assertRaises(AssertionError):
            registry.assert_coverage_thresholds(reduced)

    def test_discover_tests_ignores_self_test_and_imports_modules(self) -> None:
        # Verify live discovery ignores test_self_test.py cleanly
        reg_temp = registry.TestRegistry()
        cases = registry.discover_tests(registry=reg_temp)
        self.assertTrue(all(c.module != "tests.e2e_milestones.test_self_test" for c in cases))


class TestDatasetsAndParquetUnit(unittest.TestCase):
    """Verify deterministic datasets and pure-stdlib Parquet v1 writer."""

    def test_star_schema_edge_and_timeseries_datasets(self) -> None:
        ds1 = harness.generate_star_schema_dataset(num_events=20000, seed=42)
        ds2 = harness.generate_star_schema_dataset(num_events=20000, seed=42)
        self.assertGreater(len(ds1["events"]["rows"]), 2 * harness.GRANULE_ROWS)
        self.assertEqual(ds1["events"]["rows"][:50], ds2["events"]["rows"][:50])

        events = ds1["events"]["rows"]
        user_ids = {u["user_id"] for u in ds1["dim_users"]["rows"]}
        self.assertTrue(any(r["user_id"] is None for r in events))
        self.assertTrue(any(r["user_id"] is not None and r["user_id"] not in user_ids for r in events))
        self.assertTrue(any(r["amount"] is None for r in events))

        edge = harness.generate_edge_types_dataset()
        self.assertEqual(len(edge["columns"]), 11)
        self.assertTrue(any(isinstance(r["f64"], float) and r["f64"] != r["f64"] for r in edge["rows"]))

        ts = harness.generate_partitioned_timeseries_dataset(rows_per_month=4500)
        self.assertEqual(len(ts["rows"]), 27000)
        self.assertEqual(len(ts["expected_by_month"]), 6)

    def test_pure_stdlib_parquet_writer(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pgl_st_pq_") as td:
            pq_path = Path(td) / "multi_rg.parquet"
            harness.write_parquet_file(
                pq_path,
                [
                    ("b", "bool", [True, None, False, True]),
                    ("i32", "i32", [10, None, -5, 42]),
                    ("i64", "i64", [100, 200, None, (1 << 53) + 5]),
                    ("f64", "f64", [float("nan"), float("inf"), None, -0.0]),
                    ("d", "date", [dt.date(2024, 1, 1), None, 0, dt.date(2024, 6, 15)]),
                    ("ts", "timestamp", [dt.datetime(2024, 1, 1, 12, 0, 0), None, 0, dt.datetime(2024, 6, 15, 8, 30, 0)]),
                    ("s", "utf8", ["alpha", None, "", "🚀"]),
                ],
                row_group_size=2,
            )
            raw = pq_path.read_bytes()
            self.assertEqual(raw[:4], b"PAR1")
            self.assertEqual(raw[-4:], b"PAR1")
            footer_len = struct.unpack("<I", raw[-8:-4])[0]
            self.assertGreater(footer_len, 20)
            self.assertGreater(len(raw) - 8 - footer_len, 4)


class TestRunnerCliUnit(unittest.TestCase):
    """Verify runner CLI arguments, --list, --check-thresholds, and direct execution."""

    def test_cli_parsing_and_flags(self) -> None:
        parser = runner.build_arg_parser()
        ns = parser.parse_args(["--tier", "2", "--feature", "F01,F3", "--pg-major", "18", "--list"])
        self.assertEqual(ns.tier, "2")
        self.assertEqual(ns.feature, ["F01,F3"])
        self.assertEqual(ns.pg_major, 18)
        self.assertTrue(ns.list)

        sink = io.StringIO()
        with contextlib.redirect_stdout(sink):
            self.assertEqual(runner.main(["--list"]), 0)
            self.assertEqual(runner.main(["--feature", "F01", "--list"]), 0)
        self.assertIn("Coverage Matrix", sink.getvalue())

        with self.assertRaises(SystemExit):
            runner.main(["--feature", "F99", "--list"])
        for bad_feat in ("", "F1,", " , "):
            with self.assertRaises(ValueError):
                runner._parse_features([bad_feat])
            with self.assertRaises(SystemExit):
                runner.main(["--feature", bad_feat, "--list"])
        with self.assertRaises(SystemExit):
            runner.main(["--self-test", "--feature", "F99"])
        with self.assertRaises(SystemExit):
            runner.main(["--self-test", "--feature", ""])

        # Empty/insufficient registry fails --check-thresholds
        err_sink = io.StringIO()
        with contextlib.redirect_stderr(err_sink):
            if len(registry.REGISTRY.cases) < 127:
                self.assertEqual(runner.main(["--check-thresholds", "--list"]), 1)


if __name__ == "__main__":
    unittest.main()
