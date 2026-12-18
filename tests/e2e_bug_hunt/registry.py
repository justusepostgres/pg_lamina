"""Test registry, bug tags (B01..B18), and isolated TestContext for pg_lamina E2E tests."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Iterable
import uuid

from .cluster import EphemeralCluster, lamina_db_dir
from .pg_client import PgConfig, createdb, dropdb, run_sql, sql_ident


ALL_BUG_IDS: tuple[str, ...] = tuple(f"B{i:02d}" for i in range(1, 19))


class TestSkip(Exception):
    """Raised cleanly when a test cannot run in the current mode (e.g., --oracle-only)."""


@dataclass(frozen=True)
class TestCase:
    test_id: str
    tier: int
    bug_ids: tuple[str, ...]
    name: str
    description: str
    fn: Callable[["TestContext"], None]
    requires_extension: bool = True
    requires_bgworker: bool = False
    requires_long_pgdata: bool = False

    def __post_init__(self) -> None:
        if self.tier not in (1, 2, 3, 4, 5):
            raise ValueError(f"Invalid tier {self.tier} for {self.test_id}")
        if not self.bug_ids:
            raise ValueError(f"Test {self.test_id} must tag at least one bug ID")
        for b in self.bug_ids:
            if b not in ALL_BUG_IDS:
                raise ValueError(f"Invalid bug ID {b!r} on {self.test_id}")


class TestRegistry:
    """Global registry holding Tier 1–5 test cases."""

    def __init__(self) -> None:
        self._cases: dict[str, TestCase] = {}

    def register(self, case: TestCase) -> TestCase:
        if case.test_id in self._cases:
            raise ValueError(f"Duplicate test_id: {case.test_id}")
        self._cases[case.test_id] = case
        return case

    def all_cases(self) -> list[TestCase]:
        return list(self._cases.values())

    def filter_cases(
        self,
        *,
        tiers: Iterable[int] | None = None,
        bugs: Iterable[str] | None = None,
        pattern: str | None = None,
    ) -> list[TestCase]:
        tier_set = set(tiers) if tiers else None
        bug_set = {b.upper() for b in bugs} if bugs else None
        pat = pattern.lower() if pattern else None
        out: list[TestCase] = []
        for c in self._cases.values():
            if tier_set is not None and c.tier not in tier_set:
                continue
            if bug_set is not None and not (bug_set & set(c.bug_ids)):
                continue
            if pat is not None and pat not in c.test_id.lower() and pat not in c.name.lower():
                continue
            out.append(c)
        return out


REGISTRY = TestRegistry()


def register_test(
    *,
    test_id: str,
    tier: int,
    bug_ids: tuple[str, ...],
    name: str,
    description: str,
    requires_extension: bool = True,
    requires_bgworker: bool = False,
    requires_long_pgdata: bool = False,
) -> Callable[[Callable[["TestContext"], None]], Callable[["TestContext"], None]]:
    """Decorator registering a test case in REGISTRY."""

    def _decorator(fn: Callable[["TestContext"], None]) -> Callable[["TestContext"], None]:
        REGISTRY.register(
            TestCase(
                test_id=test_id,
                tier=tier,
                bug_ids=bug_ids,
                name=name,
                description=description,
                fn=fn,
                requires_extension=requires_extension,
                requires_bgworker=requires_bgworker,
                requires_long_pgdata=requires_long_pgdata,
            )
        )
        return fn

    return _decorator


class TestContext:
    """Per-test execution context providing isolated schemas, databases, and cluster access."""

    def __init__(
        self,
        *,
        cluster: EphemeralCluster,
        oracle_only: bool,
        fixtures_dir: Path,
        long_cluster_factory: Callable[[], EphemeralCluster] | None = None,
        default_db: str = "e2e_work",
    ) -> None:
        self.cluster = cluster
        self.oracle_only = oracle_only
        self.fixtures_dir = fixtures_dir
        self._long_cluster_factory = long_cluster_factory
        self.default_db = default_db
        self.cfg: PgConfig = cluster.base_config(default_db)
        self._created_dbs: list[str] = []
        self._created_schemas: list[tuple[str, str]] = []
        self._tracked_lamina_tables: list[tuple[str, str]] = []
        self._temp_dirs: list[Path] = []
        self._temp_clusters: list[EphemeralCluster] = []

    def skip(self, reason: str) -> None:
        raise TestSkip(reason)

    def require_extension(self, reason: str = "requires pg_lamina extension") -> None:
        if self.oracle_only:
            raise TestSkip(f"oracle-only: {reason}")

    def ensure_extension(self, cfg: PgConfig | None = None) -> None:
        if self.oracle_only:
            return
        target = cfg or self.cfg
        run_sql(target, "CREATE EXTENSION IF NOT EXISTS pg_lamina;")

    def get_long_cluster(self) -> EphemeralCluster:
        if self.oracle_only:
            raise TestSkip("oracle-only: requires pg_lamina bgworker on long $PGDATA")
        if self._long_cluster_factory is None:
            raise RuntimeError("Long cluster factory not configured")
        return self._long_cluster_factory()

    def new_ephemeral_cluster(
        self,
        *,
        profile: str = "standard",
        target_pgdata_len: int | None = None,
        reconcile_interval_ms: int = 0,
    ) -> EphemeralCluster:
        cl = EphemeralCluster(
            profile="oracle_only" if self.oracle_only else profile,
            pg_bin=self.cluster.pg_bin,
            keep_tmp=self.cluster.keep_tmp,
            reconcile_interval_ms=reconcile_interval_ms,
            target_pgdata_len=target_pgdata_len,
        )
        cl.start(verify_bgworkers=(not self.oracle_only))
        self._temp_clusters.append(cl)
        return cl

    def new_schema(self, prefix: str = "s", cfg: PgConfig | None = None) -> str:
        target = cfg or self.cfg
        safe = "".join(ch if ch.isalnum() or ch == "_" else "_" for ch in prefix.lower())[:24]
        schema_name = f"{safe}_{uuid.uuid4().hex[:8]}"
        run_sql(target, f"CREATE SCHEMA {sql_ident(schema_name)};")
        self._created_schemas.append((target.database, schema_name))
        return schema_name

    def new_db(self, prefix: str = "db", *, install_extension: bool = True, cluster: EphemeralCluster | None = None) -> PgConfig:
        cl = cluster or self.cluster
        safe = "".join(ch if ch.isalnum() or ch == "_" else "_" for ch in prefix.lower())[:20]
        db_name = f"e2e_{safe}_{uuid.uuid4().hex[:8]}"
        admin_cfg = cl.base_config("postgres")
        createdb(admin_cfg, db_name)
        db_cfg = cl.base_config(db_name)
        if install_extension and not self.oracle_only:
            run_sql(db_cfg, "CREATE EXTENSION pg_lamina;")
        self._created_dbs.append(f"{cl.port}:{db_name}")
        return db_cfg

    def track_lamina_table(self, lamina_name: str, cfg: PgConfig | None = None) -> str:
        target = cfg or self.cfg
        if not self.oracle_only:
            self._tracked_lamina_tables.append((target.database, lamina_name))
        return lamina_name

    def setup_converted_table(
        self,
        *,
        columns_sql: str,
        rows_sql: str = "",
        heap_name: str = "h",
        lamina_name: str | None = None,
        sort_keys: tuple[str, ...] | list[str] | None = None,
        cfg: PgConfig | None = None,
        schema: str | None = None,
        prefix: str = "t",
    ) -> tuple[PgConfig, str, str, str]:
        """Create isolated schema + heap table + rows, and convert to lamina unless oracle_only.

        Returns (cfg, schema, heap_name, lamina_name).
        """
        target = cfg or self.cfg
        sch = schema or self.new_schema(prefix=prefix, cfg=target)
        l_name = lamina_name or f"l_{sch}"
        ddl = f"CREATE TABLE {sql_ident(sch)}.{sql_ident(heap_name)} ({columns_sql});"
        if rows_sql:
            ddl += "\n" + rows_sql.format(heap=f"{sql_ident(sch)}.{sql_ident(heap_name)}")
        run_sql(target, ddl, schema=sch)
        if not self.oracle_only:
            self.ensure_extension(target)
            src_ref = f"{sch}.{heap_name}"
            lit_src = "'" + src_ref.replace("'", "''") + "'"
            lit_dst = "'" + l_name.replace("'", "''") + "'"
            if sort_keys:
                keys_sql = ", ".join("'" + k.replace("'", "''") + "'" for k in sort_keys)
                conv_sql = f"SELECT lamina.convert_table_sorted({lit_src}::regclass, {lit_dst}, ARRAY[{keys_sql}]);"
            else:
                conv_sql = f"SELECT lamina.convert_table({lit_src}::regclass, {lit_dst});"
            run_sql(target, conv_sql, schema=sch)
            self.track_lamina_table(l_name, target)
        return target, sch, heap_name, l_name

    def db_storage_dir(self, cfg: PgConfig | None = None, cluster: EphemeralCluster | None = None) -> Path:
        cl = cluster or self.cluster
        target = cfg or self.cfg
        return lamina_db_dir(cl.pgdata, target, database=target.database)

    def cleanup(self) -> None:
        if not self.oracle_only:
            for db_name, l_name in reversed(self._tracked_lamina_tables):
                try:
                    lit = "'" + l_name.replace("'", "''") + "'"
                    run_sql(
                        self.cfg.with_database(db_name),
                        f"DELETE FROM lamina.tables WHERE name = {lit};",
                        check=False,
                    )
                except Exception:
                    pass
        for db_name, schema_name in reversed(self._created_schemas):
            try:
                run_sql(
                    self.cfg.with_database(db_name),
                    f"DROP SCHEMA IF EXISTS {sql_ident(schema_name)} CASCADE;",
                    check=False,
                )
            except Exception:
                pass
        for entry in reversed(self._created_dbs):
            port_s, db_name = entry.split(":", 1)
            if int(port_s) == self.cluster.port:
                try:
                    dropdb(self.cluster.base_config("postgres"), db_name, if_exists=True, force=True)
                except Exception:
                    pass
        for cl in reversed(self._temp_clusters):
            try:
                cl.cleanup()
            except Exception:
                pass
