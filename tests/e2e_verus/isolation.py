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
    """Build a valid PostgreSQL identifier strictly <= 63 bytes matching ^[a-z_][a-z0-9_]*$."""
    clean_fallback = re.sub(r"[^a-z0-9_]+", "_", fallback.lower()).strip("_") or "id"
    if clean_fallback[0].isdigit():
        clean_fallback = f"_{clean_fallback}"

    clean_prefix = re.sub(r"[^a-z0-9_]+", "_", prefix.lower())
    clean_prefix = re.sub(r"_+", "_", clean_prefix)
    if clean_prefix and clean_prefix[0].isdigit():
        clean_prefix = f"_{clean_prefix}"

    sanitized = re.sub(r"[^a-z0-9_]+", "_", raw_name.lower()).strip("_")
    clean = sanitized or clean_fallback
    if not clean_prefix and clean[0].isdigit():
        clean = f"_{clean}"

    altered = clean_prefix != prefix or clean != raw_name
    candidate = f"{clean_prefix}{clean}"
    if not altered and len(candidate.encode("utf-8")) <= 63:
        return candidate

    digest = hashlib.sha1(f"{prefix}\x00{raw_name}".encode("utf-8")).hexdigest()[:6]
    if altered:
        hashed_candidate = f"{candidate}_{digest}"
        if len(hashed_candidate.encode("utf-8")) <= 63:
            return hashed_candidate

    prefix_bytes = clean_prefix.encode("utf-8")
    max_clean = 63 - len(prefix_bytes) - 1 - len(digest)
    if max_clean >= 1:
        trimmed = clean[:max_clean].rstrip("_") or clean_fallback[:max_clean]
        if trimmed:
            if not clean_prefix and trimmed[0].isdigit():
                trimmed = f"_{trimmed[:max(0, max_clean - 1)]}"
            res = f"{clean_prefix}{trimmed}_{digest}"
            if len(res.encode("utf-8")) <= 63:
                return res
    if max_clean == 0:
        p_head = clean_prefix.rstrip("_")
        res = f"{p_head}_{digest}" if p_head else f"_{digest}"
        if len(res.encode("utf-8")) <= 63:
            return res

    prefix_budget = 63 - 1 - len(digest)
    p_trimmed = clean_prefix[:prefix_budget].rstrip("_")
    if p_trimmed:
        return f"{p_trimmed}_{digest}"
    return f"{clean_fallback[:prefix_budget] or 'id'}_{digest}"


def make_pg_schema_name(run_uid: str, test_id: str) -> str:
    """Build a valid PostgreSQL schema identifier strictly <= 63 bytes."""
    clean_uid = re.sub(r"[^a-z0-9_]+", "_", run_uid.lower()).strip("_") or "run"
    if clean_uid != run_uid:
        uid_hash = hashlib.sha1(run_uid.encode("utf-8")).hexdigest()[:4]
        uid_part = f"{clean_uid[:16].rstrip('_') or 'run'}_{uid_hash}"
    else:
        uid_part = clean_uid
    return make_pg_identifier(f"e2e_v_{uid_part}_", test_id, fallback="test")


def make_lamina_name(run_uid: str, test_id: str, short: str) -> str:
    """Build a valid lamina table name strictly <= 63 UTF-8 bytes matching ^[a-z_][a-z0-9_]*$."""
    clean_uid = re.sub(r"[^a-z0-9_]+", "_", run_uid.lower()).strip("_") or "run"
    clean_tid = re.sub(r"[^a-z0-9_]+", "_", test_id.lower()).strip("_") or "test"
    clean_short = re.sub(r"[^a-z0-9_]+", "_", short.lower()).strip("_") or "tbl"
    altered = (
        clean_uid != run_uid
        or clean_tid != test_id
        or clean_short != short
    )
    candidate = f"e2e_v_{clean_uid}_{clean_tid}_{clean_short}"
    if not altered and len(candidate.encode("utf-8")) <= 63:
        return candidate

    digest = hashlib.sha1(
        f"{run_uid}\x00{test_id}\x00{short}".encode("utf-8")
    ).hexdigest()[:8]
    if altered:
        hashed_candidate = f"{candidate}_{digest}"
        if len(hashed_candidate.encode("utf-8")) <= 63:
            return hashed_candidate

    head = f"e2e_v_{clean_uid}_"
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
    return f"e2e_v_{digest}"


@dataclass
class VerusTestContext:
    """Per-test isolated namespace, tmp directory, and cleanup tracker."""

    pg_cfg: PgConfig
    test_id: str
    run_uid: str = field(default_factory=lambda: uuid.uuid4().hex[:8])
    keep_schemas: bool = False
    keep_db: bool = False
    schema_name: str = field(init=False)
    lamina_prefix: str = field(init=False)
    _lamina_names: list[str] = field(default_factory=list)
    _scratch_dbs: list[str] = field(default_factory=list)
    _roles: list[str] = field(default_factory=list)
    _tmp_dirs: list[Path] = field(default_factory=list)
    _pg_touched: bool = field(default=False, init=False)

    def __post_init__(self) -> None:
        clean_uid = re.sub(r"[^a-z0-9_]+", "_", self.run_uid.lower()).strip("_") or "run"
        clean_tid = re.sub(r"[^a-z0-9_]+", "_", self.test_id.lower()).strip("_") or "test"
        self.schema_name = make_pg_schema_name(self.run_uid, self.test_id)
        self.lamina_prefix = f"e2e_v_{clean_uid}_{clean_tid}"

    @property
    def cfg(self) -> PgConfig:
        return self.pg_cfg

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
        clean_uid = re.sub(r"[^a-z0-9_]+", "_", self.run_uid.lower()).strip("_") or "run"
        db_name = make_pg_identifier(f"e2e_v_{clean_uid}_", short, fallback="db")
        if db_name not in self._scratch_dbs:
            self._scratch_dbs.append(db_name)
        return db_name

    def register_role(self, short: str) -> str:
        clean_uid = re.sub(r"[^a-z0-9_]+", "_", self.run_uid.lower()).strip("_") or "run"
        role_name = make_pg_identifier(f"e2e_v_{clean_uid}_", short, fallback="role")
        if role_name not in self._roles:
            self._roles.append(role_name)
        return role_name

    def make_tmp_dir(self, label: str = "work") -> Path:
        base = REPO_ROOT / ".local" / "e2e_verus_tmp"
        clean_uid = re.sub(r"[^a-zA-Z0-9_-]+", "_", self.run_uid).strip("_-") or "run"
        clean_tid = re.sub(r"[^a-zA-Z0-9_.-]+", "_", self.test_id).strip("_.") or "test"
        clean_lbl = re.sub(r"[^a-zA-Z0-9_.-]+", "_", label).strip("_.") or "work"
        raw_folder = f"{clean_uid}_{clean_tid}_{clean_lbl}"
        altered = (
            clean_uid != self.run_uid
            or clean_tid != self.test_id
            or clean_lbl != label
        )
        max_len = 80
        if not altered and len(raw_folder.encode("utf-8")) <= max_len:
            folder = raw_folder
        else:
            digest = hashlib.sha1(
                f"{self.run_uid}\x00{self.test_id}\x00{label}".encode("utf-8")
            ).hexdigest()[:8]
            tail = f"_{digest}"
            budget = max_len - len(tail)
            if len(raw_folder.encode("utf-8")) <= budget:
                folder = f"{raw_folder}{tail}"
            else:
                uid_part = clean_uid[:16].rstrip("_-") or "run"
                rem = budget - len(uid_part) - 1
                lbl_budget = max(4, min(len(clean_lbl), 16))
                if lbl_budget > rem - 2:
                    lbl_budget = max(1, rem // 3)
                lbl_part = clean_lbl[:lbl_budget].rstrip("_.") or "w"
                tid_budget = max(1, rem - len(lbl_part) - 1)
                tid_part = clean_tid[:tid_budget].rstrip("_.") or "t"
                folder = f"{uid_part}_{tid_part}_{lbl_part}{tail}"[:max_len]
        path = base / folder
        path.mkdir(parents=True, exist_ok=True)
        if path not in self._tmp_dirs:
            self._tmp_dirs.append(path)
        return path

    def qname(self, table_name: str) -> str:
        return f"{sql_ident(self.schema_name)}.{sql_ident(table_name)}"

    def search_path_sql(self) -> str:
        return f"SET search_path TO {sql_ident(self.schema_name)}, public;"

    def setup(self) -> None:
        """Create the test's isolated PostgreSQL schema."""
        self._pg_touched = True
        run_psql(
            self.pg_cfg,
            f"CREATE SCHEMA IF NOT EXISTS {sql_ident(self.schema_name)};",
        )

    def exec_sql(self, sql: str, *, check: bool = True, timeout: float = 120.0):
        """Execute SQL with search_path prefixed to this test's isolated schema."""
        self._pg_touched = True
        full_sql = f"{self.search_path_sql()}\n{sql}"
        return run_psql(self.pg_cfg, full_sql, check=check, timeout=timeout)

    def open_session(
        self,
        *,
        database: str | None = None,
        on_error_stop: bool = False,
        application_name: str | None = None,
    ) -> PostgresSession:
        self._pg_touched = True
        session = PostgresSession(
            self.pg_cfg,
            database=database,
            on_error_stop=on_error_stop,
            application_name=application_name,
        )
        session.execute(self.search_path_sql())
        return session

    def build_cleanup_sql(self) -> str:
        """Build idempotent SQL cleaning Format v2 lamina tables BEFORE schema drop."""
        like_pat = escape_like(self.lamina_prefix + "_") + "%"
        explicit_array = (
            "ARRAY[" + ", ".join(sql_literal(n) for n in self._lamina_names) + "]::text[]"
            if self._lamina_names
            else "ARRAY[]::text[]"
        )
        lines = [
            "DO $$",
            "DECLARE",
            "  has_lamina boolean;",
            "  has_delta_col boolean;",
            "  delta_tables text[] := ARRAY[]::text[];",
            "  dt text;",
            "  targets text[] := " + explicit_array + ";",
            "BEGIN",
            "  SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = 'lamina' AND table_name = 'tables') INTO has_lamina;",
            "  IF has_lamina THEN",
            "    SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = 'lamina' AND table_name = 'tables' AND column_name = 'delta_table') INTO has_delta_col;",
            "    IF has_delta_col THEN",
            "      EXECUTE format(",
            "        'SELECT COALESCE(array_agg(delta_table), ARRAY[]::text[]) FROM lamina.tables WHERE (name LIKE %L ESCAPE ''\\'' OR name = ANY(%L)) AND delta_table IS NOT NULL',",
            f"        {sql_literal(like_pat)}, targets",
            "      ) INTO delta_tables;",
            "    END IF;",
            "    EXECUTE format(",
            "      'DELETE FROM lamina.tables WHERE name LIKE %L ESCAPE ''\\'' OR name = ANY(%L)',",
            f"      {sql_literal(like_pat)}, targets",
            "    );",
            "    IF array_length(delta_tables, 1) IS NOT NULL THEN",
            "      FOREACH dt IN ARRAY delta_tables LOOP",
            "        EXECUTE 'DROP TABLE IF EXISTS lamina.' || quote_ident(dt) || ' CASCADE';",
            "      END LOOP;",
            "    END IF;",
            "  END IF;",
            "END $$;",
            f"DROP SCHEMA IF EXISTS {sql_ident(self.schema_name)} CASCADE;",
        ]
        for role_name in self._roles:
            lines.append(f"DROP ROLE IF EXISTS {sql_ident(role_name)};")
        return "\n".join(lines)

    def cleanup(self) -> None:
        """Best-effort cleanup in finally; never masks earlier test errors."""
        if not self.keep_schemas and (
            self._pg_touched
            or self._lamina_names
            or self._scratch_dbs
            or self._roles
        ):
            try:
                run_psql(self.pg_cfg, self.build_cleanup_sql(), check=False, timeout=60.0)
            except Exception:
                pass
            for db_name in reversed(self._scratch_dbs):
                try:
                    dropdb(self.pg_cfg, db_name, if_exists=True, force=True, timeout=30.0)
                except Exception:
                    pass
        for tmp_dir in reversed(self._tmp_dirs):
            try:
                shutil.rmtree(tmp_dir, ignore_errors=True)
            except Exception:
                pass
