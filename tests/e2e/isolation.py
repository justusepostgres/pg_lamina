"""Two-layer test isolation (PostgreSQL schema + globally unique lamina names)."""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
from pathlib import Path
import re
import shutil
import uuid

from .pg_client import PgConfig, PostgresSession, REPO_ROOT, dropdb, run_psql, sql_ident


def sql_literal(value: str) -> str:
    """Quote a string as a PostgreSQL SQL literal."""
    return "'" + value.replace("'", "''") + "'"


def escape_like(value: str) -> str:
    """Escape LIKE meta-characters (\\, %, _) using backslash escape."""
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def make_pg_identifier(prefix: str, raw_name: str, *, fallback: str = "id") -> str:
    """Build a valid PostgreSQL identifier strictly <= 63 bytes with hash suffix on truncation."""
    clean = re.sub(r"[^a-z0-9_]+", "_", raw_name.lower()).strip("_") or fallback
    candidate = f"{prefix}{clean}"
    if len(candidate.encode("utf-8")) <= 63:
        return candidate
    digest = hashlib.sha1(f"{prefix}{raw_name}".encode("utf-8")).hexdigest()[:6]
    max_clean = 63 - len(prefix) - 1 - len(digest)
    trimmed = clean[:max_clean].rstrip("_") or fallback[:max_clean]
    return f"{prefix}{trimmed}_{digest}"


def make_pg_schema_name(run_uid: str, test_id: str) -> str:
    """Build a valid PostgreSQL schema identifier strictly <= 63 bytes."""
    return make_pg_identifier(f"e2e_{run_uid}_", test_id, fallback="test")


def make_lamina_name(run_uid: str, test_id: str, short: str) -> str:
    """Build a valid lamina table name strictly <= 63 UTF-8 bytes matching ^[a-z_][a-z0-9_]*$."""
    clean_uid = re.sub(r"[^a-z0-9_]+", "_", run_uid.lower()).strip("_") or "run"
    clean_tid = re.sub(r"[^a-z0-9_]+", "_", test_id.lower()).strip("_") or "test"
    clean_short = re.sub(r"[^a-z0-9_]+", "_", short.lower()).strip("_") or "tbl"
    candidate = f"e2e_{clean_uid}_{clean_tid}_{clean_short}"
    if len(candidate.encode("utf-8")) <= 63:
        return candidate

    digest = hashlib.sha1(f"{run_uid}:{test_id}:{short}".encode("utf-8")).hexdigest()[:8]
    head = f"e2e_{clean_uid}_"
    tail = f"_{digest}"
    avail = 63 - len(head) - len(tail) - 1
    if avail >= 2:
        short_budget = max(1, min(len(clean_short), avail // 2))
        short_part = clean_short[:short_budget].rstrip("_") or "t"
        tid_budget = max(1, avail - len(short_part))
        tid_part = clean_tid[:tid_budget].rstrip("_") or "t"
        name = f"{head}{tid_part}_{short_part}{tail}"
        if len(name.encode("utf-8")) <= 63:
            return name
    return f"e2e_{digest}"


@dataclass
class TestContext:
    """Per-test isolated namespace and cleanup tracker."""

    cfg: PgConfig
    test_id: str
    run_uid: str = field(default_factory=lambda: uuid.uuid4().hex[:8])
    keep_schemas: bool = False
    schema_name: str = field(init=False)
    lamina_prefix: str = field(init=False)
    _lamina_names: list[str] = field(default_factory=list)
    _scratch_dbs: list[str] = field(default_factory=list)
    _roles: list[str] = field(default_factory=list)
    _tmp_dirs: list[Path] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.schema_name = make_pg_schema_name(self.run_uid, self.test_id)
        clean = re.sub(r"[^a-z0-9_]+", "_", self.test_id.lower()).strip("_") or "test"
        self.lamina_prefix = f"e2e_{self.run_uid}_{clean}"

    def lamina_name(self, short: str) -> str:
        name = make_lamina_name(self.run_uid, self.test_id, short)
        if name not in self._lamina_names:
            self._lamina_names.append(name)
        return name

    def register_lamina_name(self, name: str) -> str:
        if name not in self._lamina_names:
            self._lamina_names.append(name)
        return name

    def register_scratch_db(self, short: str) -> str:
        db_name = make_pg_identifier(f"e2e_{self.run_uid}_", short, fallback="db")
        if db_name not in self._scratch_dbs:
            self._scratch_dbs.append(db_name)
        return db_name

    def register_role(self, short: str) -> str:
        role_name = make_pg_identifier(f"e2e_{self.run_uid}_", short, fallback="role")
        if role_name not in self._roles:
            self._roles.append(role_name)
        return role_name

    def make_tmp_dir(self, label: str = "work") -> Path:
        base = REPO_ROOT / ".local" / "e2e_tmp"
        path = base / f"{self.run_uid}_{self.test_id}_{label}"
        path.mkdir(parents=True, exist_ok=True)
        self._tmp_dirs.append(path)
        return path

    def qname(self, table_name: str) -> str:
        return f"{sql_ident(self.schema_name)}.{sql_ident(table_name)}"

    def search_path_sql(self) -> str:
        return f"SET search_path TO {sql_ident(self.schema_name)}, public;"

    def setup(self) -> None:
        """Create the test's isolated PostgreSQL schema."""
        run_psql(
            self.cfg,
            f"CREATE SCHEMA IF NOT EXISTS {sql_ident(self.schema_name)};",
        )

    def exec_sql(self, sql: str, *, check: bool = True, timeout: float = 120.0):
        """Execute SQL with search_path prefixed to this test's isolated schema."""
        full_sql = f"{self.search_path_sql()}\n{sql}"
        return run_psql(self.cfg, full_sql, check=check, timeout=timeout)

    def open_session(
        self,
        *,
        database: str | None = None,
        on_error_stop: bool = False,
        application_name: str | None = None,
    ) -> PostgresSession:
        session = PostgresSession(
            self.cfg,
            database=database,
            on_error_stop=on_error_stop,
            application_name=application_name,
        )
        session.execute(self.search_path_sql())
        return session

    def build_cleanup_sql(self) -> str:
        """Build idempotent SQL cleaning lamina catalog, delta tables, schema, and roles."""
        like_pat = escape_like(self.lamina_prefix + "_") + "%"
        explicit_array = (
            "ARRAY[" + ", ".join(sql_literal(n) for n in self._lamina_names) + "]::text[]"
            if self._lamina_names
            else "ARRAY[]::text[]"
        )
        lines = [
            f"DROP SCHEMA IF EXISTS {sql_ident(self.schema_name)} CASCADE;",
            "DO $$",
            "DECLARE",
            "  has_lamina boolean;",
            "  has_delta_col boolean;",
            "  rec record;",
            "  targets text[] := " + explicit_array + ";",
            "BEGIN",
            "  SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = 'lamina' AND table_name = 'tables') INTO has_lamina;",
            "  IF has_lamina THEN",
            "    SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = 'lamina' AND table_name = 'tables' AND column_name = 'delta_table') INTO has_delta_col;",
            "    IF has_delta_col THEN",
            "      FOR rec IN EXECUTE format(",
            "        'SELECT delta_table FROM lamina.tables WHERE (name LIKE %L ESCAPE ''\\'' OR name = ANY(%L)) AND delta_table IS NOT NULL',",
            f"        {sql_literal(like_pat)}, targets",
            "      ) LOOP",
            "        EXECUTE 'DROP TABLE IF EXISTS ' || rec.delta_table || ' CASCADE';",
            "      END LOOP;",
            "    END IF;",
            "    EXECUTE format(",
            "      'DELETE FROM lamina.tables WHERE name LIKE %L ESCAPE ''\\'' OR name = ANY(%L)',",
            f"      {sql_literal(like_pat)}, targets",
            "    );",
            "  END IF;",
            "END $$;",
        ]
        for role_name in self._roles:
            lines.append(f"DROP ROLE IF EXISTS {sql_ident(role_name)};")
        return "\n".join(lines)

    def cleanup(self) -> None:
        """Best-effort cleanup in finally; never masks earlier test errors."""
        errors: list[str] = []
        if not self.keep_schemas:
            try:
                run_psql(self.cfg, self.build_cleanup_sql(), check=False, timeout=60.0)
            except Exception as exc:
                errors.append(f"SQL cleanup error: {exc}")
            for db_name in reversed(self._scratch_dbs):
                try:
                    dropdb(self.cfg, db_name, if_exists=True, force=True, timeout=30.0)
                except Exception as exc:
                    errors.append(f"dropdb {db_name} error: {exc}")
        for tmp_dir in reversed(self._tmp_dirs):
            try:
                shutil.rmtree(tmp_dir, ignore_errors=True)
            except Exception as exc:
                errors.append(f"rmtree {tmp_dir} error: {exc}")
        if errors:
            # Surface only as stderr/warning if desired, without crashing test teardown
            pass
