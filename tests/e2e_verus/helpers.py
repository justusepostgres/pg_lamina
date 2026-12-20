"""Workspace, Cargo/Verus runners, stdlib Parquet v1 writer, and catalog/disk helpers."""
from __future__ import annotations

from dataclasses import dataclass
import datetime as dt
import json
import os
from pathlib import Path
import re
import shutil
import struct
import subprocess
from typing import Any, Mapping, Sequence
import uuid

from .isolation import sql_ident, sql_literal
from .pg_client import PgConfig, PostgresSession, PsqlResult, run_psql


_EPOCH_DATE = dt.date(1970, 1, 1)
_EPOCH_DT = dt.datetime(1970, 1, 1, 0, 0, 0)


def repo_root() -> Path:
    """Return the repository root path."""
    return Path(__file__).resolve().parents[2]


def e2e_tmp_root() -> Path:
    """Return (and ensure) the .local/e2e_verus_tmp scratch directory."""
    path = repo_root() / ".local" / "e2e_verus_tmp"
    path.mkdir(parents=True, exist_ok=True)
    return path


@dataclass(frozen=True)
class CmdResult:
    returncode: int
    stdout: str
    stderr: str
    cmd: list[str]

    @property
    def ok(self) -> bool:
        return self.returncode == 0


def run_cargo_local(
    args: Sequence[str],
    *,
    env: Mapping[str, str] | None = None,
    cwd: Path | None = None,
    timeout: float = 600.0,
    check: bool = True,
) -> CmdResult:
    """Invoke scripts/cargo-local.sh with optional env overrides."""
    root = repo_root()
    script = root / "scripts" / "cargo-local.sh"
    if not script.is_file():
        raise FileNotFoundError(f"Missing cargo-local.sh at {script}")
    cmd = ["bash", str(script), *args]
    child_env = os.environ.copy()
    if env:
        child_env.update(env)
    proc = subprocess.run(
        cmd,
        cwd=cwd or root,
        env=child_env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    res = CmdResult(
        returncode=proc.returncode,
        stdout=proc.stdout,
        stderr=proc.stderr,
        cmd=cmd,
    )
    if check and res.returncode != 0:
        raise RuntimeError(
            f"cargo-local failed (rc={res.returncode}): {' '.join(cmd)}\n"
            f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"
        )
    return res


def run_verify_verus(
    args: Sequence[str] = (),
    *,
    env: Mapping[str, str] | None = None,
    timeout: float = 600.0,
    check: bool = True,
) -> CmdResult:
    """Invoke scripts/verify-verus.sh against the workspace."""
    root = repo_root()
    script = root / "scripts" / "verify-verus.sh"
    if not script.is_file():
        raise FileNotFoundError(f"Missing verify-verus.sh at {script}")
    cmd = ["bash", str(script), *args]
    child_env = os.environ.copy()
    if env:
        child_env.update(env)
    proc = subprocess.run(
        cmd,
        cwd=root,
        env=child_env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    res = CmdResult(
        returncode=proc.returncode,
        stdout=proc.stdout,
        stderr=proc.stderr,
        cmd=cmd,
    )
    if check and res.returncode != 0:
        raise RuntimeError(
            f"verify-verus failed (rc={res.returncode}): {' '.join(cmd)}\n"
            f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"
        )
    return res


def run_lamina_core_consumer_test(
    test_id: str,
    rust_source: str,
    *,
    extra_deps: Mapping[str, str] | None = None,
    release: bool = False,
    timeout: float = 300.0,
) -> CmdResult:
    """Stage an ephemeral [workspace] crate in .local/e2e_verus_tmp/ linking crates/lamina_core and run cargo test."""
    root = repo_root()
    lamina_core_dir = root / "crates" / "lamina_core"
    lamina_core_manifest = lamina_core_dir / "Cargo.toml"
    if not lamina_core_manifest.is_file():
        raise FileNotFoundError(f"Missing lamina_core manifest at {lamina_core_manifest}")

    slug = re.sub(r"[^a-z0-9_]+", "_", test_id.lower()).strip("_") or "smoke"
    slug = slug[:32].rstrip("_") or "smoke"
    crate_name = f"lamina_core_e2e_{slug}_{uuid.uuid4().hex[:6]}"

    tmp_root = e2e_tmp_root()
    crate_dir = tmp_root / "crates" / crate_name
    target_dir = tmp_root / "target"
    src_dir = crate_dir / "src"
    src_dir.mkdir(parents=True, exist_ok=True)
    target_dir.mkdir(parents=True, exist_ok=True)

    dep_lines = [f'lamina_core = {{ path = "{lamina_core_dir.as_posix()}" }}']
    if extra_deps:
        for dep_name, dep_spec in extra_deps.items():
            spec = dep_spec.strip()
            if spec.startswith("{") or spec.startswith('"'):
                dep_lines.append(f"{dep_name} = {spec}")
            else:
                dep_lines.append(f'{dep_name} = "{spec}"')

    cargo_toml = "\n".join(
        [
            "[workspace]",
            "",
            "[package]",
            f'name = "{crate_name}"',
            'version = "0.1.0"',
            'edition = "2021"',
            "",
            "[dependencies]",
            *dep_lines,
            "",
        ]
    )
    (crate_dir / "Cargo.toml").write_text(cargo_toml, encoding="utf-8")
    (src_dir / "lib.rs").write_text(rust_source, encoding="utf-8")

    root_lock = root / "Cargo.lock"
    if root_lock.is_file():
        shutil.copy2(root_lock, crate_dir / "Cargo.lock")

    cargo_args = ["test"]
    if release:
        cargo_args.append("--release")
    cargo_args.extend(["--manifest-path", str(crate_dir / "Cargo.toml"), "--", "--nocapture"])

    try:
        return run_cargo_local(
            cargo_args,
            env={"CARGO_TARGET_DIR": str(target_dir)},
            timeout=timeout,
            check=True,
        )
    finally:
        shutil.rmtree(crate_dir, ignore_errors=True)


def fixture_parquet_path(name: str) -> Path:
    """Resolve a Parquet fixture path under tests/fixtures/."""
    return repo_root() / "tests" / "fixtures" / name


# ---------------------------------------------------------------------------
# Pure-Python stdlib Parquet v1 writer (TCompactProtocol + PLAIN + RLE defs)
# ---------------------------------------------------------------------------

_CT_BOOL_TRUE = 1
_CT_BOOL_FALSE = 2
_CT_I32 = 5
_CT_I64 = 6
_CT_BINARY = 8
_CT_LIST = 9
_CT_STRUCT = 12

_PQ_TYPE_BOOLEAN = 0
_PQ_TYPE_INT32 = 1
_PQ_TYPE_INT64 = 2
_PQ_TYPE_DOUBLE = 5
_PQ_TYPE_BYTE_ARRAY = 6

_PQ_CONV_UTF8 = 0
_PQ_CONV_DATE = 6
_PQ_CONV_TIMESTAMP_MICROS = 10

_PQ_REP_OPTIONAL = 1
_PQ_ENC_PLAIN = 0
_PQ_ENC_RLE = 3
_PQ_CODEC_UNCOMPRESSED = 0
_PQ_PAGE_DATA = 0


def _uvarint(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            break
    return bytes(out)


def _zigzag32(n: int) -> int:
    return ((n << 1) ^ (n >> 31)) & 0xFFFFFFFF


def _zigzag64(n: int) -> int:
    return ((n << 1) ^ (n >> 63)) & 0xFFFFFFFFFFFFFFFF


class _CompactWriter:
    """Minimal Thrift TCompactProtocol struct serializer."""

    def __init__(self) -> None:
        self.buf = bytearray()
        self._last_id = 0

    def _field_header(self, field_id: int, ctype: int) -> None:
        delta = field_id - self._last_id
        if 1 <= delta <= 15:
            self.buf.append((delta << 4) | ctype)
        else:
            self.buf.append(ctype)
            self.buf.extend(_uvarint(_zigzag32(field_id)))
        self._last_id = field_id

    def write_bool(self, field_id: int, value: bool) -> None:
        self._field_header(field_id, _CT_BOOL_TRUE if value else _CT_BOOL_FALSE)

    def write_i32(self, field_id: int, value: int) -> None:
        self._field_header(field_id, _CT_I32)
        self.buf.extend(_uvarint(_zigzag32(value)))

    def write_i64(self, field_id: int, value: int) -> None:
        self._field_header(field_id, _CT_I64)
        self.buf.extend(_uvarint(_zigzag64(value)))

    def write_binary(self, field_id: int, value: bytes | str) -> None:
        raw = value.encode("utf-8") if isinstance(value, str) else value
        self._field_header(field_id, _CT_BINARY)
        self.buf.extend(_uvarint(len(raw)))
        self.buf.extend(raw)

    def write_struct(self, field_id: int, body: bytes) -> None:
        self._field_header(field_id, _CT_STRUCT)
        self.buf.extend(body)

    def write_list(self, field_id: int, elem_ctype: int, items: Sequence[bytes]) -> None:
        self._field_header(field_id, _CT_LIST)
        n = len(items)
        if n < 15:
            self.buf.append((n << 4) | elem_ctype)
        else:
            self.buf.append(0xF0 | elem_ctype)
            self.buf.extend(_uvarint(n))
        for item in items:
            self.buf.extend(item)

    def finish(self) -> bytes:
        self.buf.append(0x00)  # TType.STOP
        return bytes(self.buf)


def _encode_rle_bitpacked_def_levels(levels: Sequence[int]) -> bytes:
    """Encode 1-bit definition levels using Parquet RLE/bit-packed hybrid format."""
    out = bytearray()
    n = len(levels)
    idx = 0
    # Bit-pack in blocks of up to 8192 values (1024 8-value groups)
    max_block = 8192
    while idx < n:
        chunk = levels[idx : idx + max_block]
        num_groups = (len(chunk) + 7) // 8
        out.extend(_uvarint((num_groups << 1) | 1))
        packed = bytearray(num_groups)
        for j, bit in enumerate(chunk):
            if bit:
                packed[j >> 3] |= 1 << (j & 7)
        out.extend(packed)
        idx += len(chunk)
    return bytes(out)


def _normalize_parquet_col_spec(col_type: str) -> tuple[int, int | None, bytes | None]:
    t = col_type.strip().lower()
    if t in ("bool", "boolean"):
        return _PQ_TYPE_BOOLEAN, None, None
    if t in ("i32", "int32"):
        return _PQ_TYPE_INT32, None, None
    if t in ("i64", "int64"):
        return _PQ_TYPE_INT64, None, None
    if t in ("f64", "float64", "double"):
        return _PQ_TYPE_DOUBLE, None, None
    if t in ("date", "date32"):
        lt = _CompactWriter()
        lt.write_struct(6, b"\x00")  # LogicalType.DATE (DateType {})
        return _PQ_TYPE_INT32, _PQ_CONV_DATE, lt.finish()
    if t in ("timestamp", "ts_micro"):
        tu = _CompactWriter()
        tu.write_struct(2, b"\x00")  # TimeUnit.MICROS (MicroSeconds {})
        ts = _CompactWriter()
        ts.write_bool(1, False)  # isAdjustedToUTC = false
        ts.write_struct(2, tu.finish())
        lt = _CompactWriter()
        lt.write_struct(8, ts.finish())  # LogicalType.TIMESTAMP
        return _PQ_TYPE_INT64, _PQ_CONV_TIMESTAMP_MICROS, lt.finish()
    if t in ("utf8", "text", "string"):
        lt = _CompactWriter()
        lt.write_struct(1, b"\x00")  # LogicalType.STRING (StringType {})
        return _PQ_TYPE_BYTE_ARRAY, _PQ_CONV_UTF8, lt.finish()
    raise ValueError(f"Unsupported Parquet column type {col_type!r}")


def _to_date_days(value: Any) -> int:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, dt.datetime):
        return (value.date() - _EPOCH_DATE).days
    if isinstance(value, dt.date):
        return (value - _EPOCH_DATE).days
    if isinstance(value, str):
        return (dt.date.fromisoformat(value) - _EPOCH_DATE).days
    raise TypeError(f"Cannot convert {value!r} to Parquet DATE days")


def _to_timestamp_micros(value: Any) -> int:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, dt.datetime):
        naive = (
            value.astimezone(dt.timezone.utc).replace(tzinfo=None)
            if value.tzinfo is not None
            else value
        )
        delta = naive - _EPOCH_DT
        return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds
    if isinstance(value, str):
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
        return _to_timestamp_micros(parsed)
    raise TypeError(f"Cannot convert {value!r} to Parquet TIMESTAMP_MICROS")


def _encode_plain_values(pq_type: int, col_type: str, values: Sequence[Any]) -> bytes:
    t = col_type.strip().lower()
    if pq_type == _PQ_TYPE_BOOLEAN:
        n = len(values)
        buf = bytearray((n + 7) // 8)
        for idx, v in enumerate(values):
            if bool(v):
                buf[idx >> 3] |= 1 << (idx & 7)
        return bytes(buf)

    out = bytearray()
    if pq_type == _PQ_TYPE_INT32:
        if t in ("date", "date32"):
            for v in values:
                out.extend(struct.pack("<i", _to_date_days(v)))
        else:
            for v in values:
                out.extend(struct.pack("<i", int(v)))
        return bytes(out)

    if pq_type == _PQ_TYPE_INT64:
        if t in ("timestamp", "ts_micro"):
            for v in values:
                out.extend(struct.pack("<q", _to_timestamp_micros(v)))
        else:
            for v in values:
                out.extend(struct.pack("<q", int(v)))
        return bytes(out)

    if pq_type == _PQ_TYPE_DOUBLE:
        for v in values:
            out.extend(struct.pack("<d", float(v)))
        return bytes(out)

    if pq_type == _PQ_TYPE_BYTE_ARRAY:
        for v in values:
            raw = v.encode("utf-8") if isinstance(v, str) else bytes(v)
            out.extend(struct.pack("<I", len(raw)))
            out.extend(raw)
        return bytes(out)

    raise ValueError(f"Unsupported Parquet physical type {pq_type}")


def write_parquet_file(
    path: str | Path,
    columns: Sequence[tuple[str, str, Sequence[Any]]],
    *,
    row_group_size: int = 65536,
) -> Path:
    """Write a valid UNCOMPRESSED/PLAIN Parquet v1 file using Python stdlib only."""
    if not columns:
        raise ValueError("write_parquet_file requires at least one column")
    if row_group_size <= 0:
        raise ValueError("row_group_size must be positive")

    num_rows = len(columns[0][2])
    for col_name, _col_type, vals in columns:
        if len(vals) != num_rows:
            raise ValueError(
                f"Column {col_name!r} has {len(vals)} rows, expected {num_rows}"
            )

    out_path = Path(path)
    out_path.parent.mkdir(parents=True, exist_ok=True)

    col_specs = [
        (name, ctype, vals, *_normalize_parquet_col_spec(ctype))
        for name, ctype, vals in columns
    ]

    schema_elements: list[bytes] = []
    root_elem = _CompactWriter()
    root_elem.write_binary(4, "schema")
    root_elem.write_i32(5, len(col_specs))
    schema_elements.append(root_elem.finish())

    for name, _ctype, _vals, pq_type, conv_type, logical_type in col_specs:
        se = _CompactWriter()
        se.write_i32(1, pq_type)
        se.write_i32(3, _PQ_REP_OPTIONAL)
        se.write_binary(4, name)
        if conv_type is not None:
            se.write_i32(6, conv_type)
        if logical_type is not None:
            se.write_struct(10, logical_type)
        schema_elements.append(se.finish())

    buf = bytearray(b"PAR1")
    row_groups_bytes: list[bytes] = []

    for start in range(0, num_rows, row_group_size):
        end = min(num_rows, start + row_group_size)
        rg_rows = end - start
        chunk_bytes_list: list[bytes] = []
        rg_total_byte_size = 0

        for name, ctype, vals, pq_type, _conv, _lt in col_specs:
            slice_vals = vals[start:end]
            def_levels = [0 if v is None else 1 for v in slice_vals]
            non_null_vals = [v for v in slice_vals if v is not None]

            rle_defs = _encode_rle_bitpacked_def_levels(def_levels)
            plain_data = _encode_plain_values(pq_type, ctype, non_null_vals)
            page_payload = struct.pack("<I", len(rle_defs)) + rle_defs + plain_data

            dph = _CompactWriter()
            dph.write_i32(1, rg_rows)
            dph.write_i32(2, _PQ_ENC_PLAIN)
            dph.write_i32(3, _PQ_ENC_RLE)
            dph.write_i32(4, _PQ_ENC_RLE)

            ph = _CompactWriter()
            ph.write_i32(1, _PQ_PAGE_DATA)
            ph.write_i32(2, len(page_payload))
            ph.write_i32(3, len(page_payload))
            ph.write_struct(5, dph.finish())
            page_header_bytes = ph.finish()

            data_page_offset = len(buf)
            chunk_size = len(page_header_bytes) + len(page_payload)
            buf.extend(page_header_bytes)
            buf.extend(page_payload)
            rg_total_byte_size += chunk_size

            enc_items = [
                _uvarint(_zigzag32(_PQ_ENC_PLAIN)),
                _uvarint(_zigzag32(_PQ_ENC_RLE)),
            ]
            name_bytes = name.encode("utf-8")
            path_items = [_uvarint(len(name_bytes)) + name_bytes]

            cmd = _CompactWriter()
            cmd.write_i32(1, pq_type)
            cmd.write_list(2, _CT_I32, enc_items)
            cmd.write_list(3, _CT_BINARY, path_items)
            cmd.write_i32(4, _PQ_CODEC_UNCOMPRESSED)
            cmd.write_i64(5, rg_rows)
            cmd.write_i64(6, chunk_size)
            cmd.write_i64(7, chunk_size)
            cmd.write_i64(9, data_page_offset)

            cc = _CompactWriter()
            cc.write_i64(2, data_page_offset)
            cc.write_struct(3, cmd.finish())
            chunk_bytes_list.append(cc.finish())

        rg = _CompactWriter()
        rg.write_list(1, _CT_STRUCT, chunk_bytes_list)
        rg.write_i64(2, rg_total_byte_size)
        rg.write_i64(3, rg_rows)
        row_groups_bytes.append(rg.finish())

    fmd = _CompactWriter()
    fmd.write_i32(1, 1)  # version = 1
    fmd.write_list(2, _CT_STRUCT, schema_elements)
    fmd.write_i64(3, num_rows)
    fmd.write_list(4, _CT_STRUCT, row_groups_bytes)
    fmd.write_binary(6, "pg_lamina e2e_verus")
    footer_bytes = fmd.finish()

    buf.extend(footer_bytes)
    buf.extend(struct.pack("<I", len(footer_bytes)))
    buf.extend(b"PAR1")

    out_path.write_bytes(bytes(buf))
    return out_path


# ---------------------------------------------------------------------------
# Catalog & $PGDATA/pg_lamina Disk Inspection Helpers
# ---------------------------------------------------------------------------

def _exec_sql(
    conn: PgConfig | PostgresSession,
    sql: str,
    *,
    schema: str | None = None,
    timeout: float = 60.0,
) -> PsqlResult:
    full_sql = f"SET search_path TO {sql_ident(schema)}, public;\n{sql}" if schema else sql
    if isinstance(conn, PostgresSession):
        return conn.execute(full_sql, check=True, timeout=timeout)
    return run_psql(conn, full_sql, check=True, timeout=timeout)


def get_table_meta(
    conn: PgConfig | PostgresSession,
    table_name: str,
    *,
    schema: str | None = None,
) -> dict[str, Any] | None:
    """Return the lamina.tables row for table_name as a parsed dict, or None."""
    sql = (
        "SELECT to_jsonb(t)::text "
        "FROM lamina.tables t "
        f"WHERE t.name = {sql_literal(table_name)};"
    )
    res = _exec_sql(conn, sql, schema=schema)
    text = res.stdout.strip()
    if not text:
        return None
    return json.loads(text)


def get_parts(
    conn: PgConfig | PostgresSession,
    table_name: str,
) -> list[dict[str, Any]]:
    """Return ordered lamina.parts rows for table_name."""
    sql = (
        "SELECT jsonb_build_object("
        "'table_id', p.table_id, "
        "'part_id', p.part_id, "
        "'rel_path', p.rel_path, "
        "'row_count', p.row_count, "
        "'byte_size', p.byte_size, "
        "'granule_count', p.granule_count"
        ")::text "
        "FROM lamina.parts p "
        "JOIN lamina.tables t ON t.id = p.table_id "
        f"WHERE t.name = {sql_literal(table_name)} "
        "ORDER BY p.part_id;"
    )
    res = _exec_sql(conn, sql)
    rows: list[dict[str, Any]] = []
    for raw in res.stdout.splitlines():
        line = raw.strip()
        if line:
            rows.append(json.loads(line))
    return rows


def get_sync_state(
    conn: PgConfig | PostgresSession,
    table_name: str,
) -> dict[str, Any] | None:
    """Return the lamina.sync_state row for table_name as a parsed dict, or None."""
    sql = (
        "SELECT to_jsonb(s)::text "
        "FROM lamina.sync_state s "
        "JOIN lamina.tables t ON t.id = s.table_id "
        f"WHERE t.name = {sql_literal(table_name)};"
    )
    res = _exec_sql(conn, sql)
    text = res.stdout.strip()
    if not text:
        return None
    return json.loads(text)


def get_delta_row_count(
    conn: PgConfig | PostgresSession,
    table_name: str,
) -> int | None:
    """Return the current row count of lamina.<delta_table> for table_name, or None."""
    meta = get_table_meta(conn, table_name)
    if not meta:
        return None
    delta_table = meta.get("delta_table")
    if not delta_table:
        return None
    if not isinstance(delta_table, str):
        raise ValueError(f"Unexpected delta_table type: {delta_table!r}")
    if delta_table.startswith("lamina."):
        ident_part = delta_table[len("lamina.") :]
        qname = f"lamina.{sql_ident(ident_part)}"
    else:
        qname = f"lamina.{sql_ident(delta_table)}"
    res = _exec_sql(conn, f"SELECT count(*)::bigint FROM {qname};")
    return int(res.stdout.strip())


def list_source_triggers(
    conn: PgConfig | PostgresSession,
    qualified_source_table: str,
) -> list[str]:
    """List _lamina_% triggers currently attached to qualified_source_table."""
    sql = (
        "SELECT tgname "
        "FROM pg_trigger "
        f"WHERE tgrelid = {sql_literal(qualified_source_table)}::regclass "
        "AND tgname LIKE '_lamina_%' "
        "ORDER BY tgname;"
    )
    res = _exec_sql(conn, sql)
    return [line.strip() for line in res.stdout.splitlines() if line.strip()]


def get_pg_data_dir(conn: PgConfig | PostgresSession) -> Path:
    """Return PostgreSQL's SHOW data_directory path."""
    res = _exec_sql(conn, "SHOW data_directory;")
    return Path(res.stdout.strip())


def get_current_db_oid(conn: PgConfig | PostgresSession) -> int:
    """Return the OID of the current PostgreSQL database."""
    res = _exec_sql(
        conn,
        "SELECT oid FROM pg_database WHERE datname = current_database();",
    )
    return int(res.stdout.strip())


def resolve_part_dir(conn: PgConfig | PostgresSession, rel_path: str) -> Path:
    """Resolve a lamina.parts.rel_path against $PGDATA."""
    return get_pg_data_dir(conn) / rel_path


def table_storage_dir(conn: PgConfig | PostgresSession, table_id: int) -> Path:
    """Return $PGDATA/pg_lamina/<db_oid>/<table_id>."""
    return get_pg_data_dir(conn) / "pg_lamina" / str(get_current_db_oid(conn)) / str(table_id)


def list_on_disk_part_ids(conn: PgConfig | PostgresSession, table_id: int) -> list[int]:
    """List numeric part directory IDs present on disk under table_storage_dir."""
    tdir = table_storage_dir(conn, table_id)
    if not tdir.is_dir():
        return []
    ids: list[int] = []
    for child in tdir.iterdir():
        if child.is_dir():
            m = re.match(r"^(\d+)(?:_g[0-9A-Za-z_-]+)?$", child.name)
            if m:
                ids.append(int(m.group(1)))
    return sorted(ids)


def _read_bundle_members(part_dir: Path) -> dict[str, bytes]:
    """Parse PR #12 `part.bundle` (LPB1) into `{member_filename: raw_bytes}` if present."""
    bundle_path = part_dir / "part.bundle"
    if not bundle_path.is_file():
        return {}
    raw = bundle_path.read_bytes()
    if len(raw) < 8 or raw[:4] != b"LPB1":
        return {}
    (num_entries,) = struct.unpack("<I", raw[4:8])
    kind_fmt = {
        0: lambda _c: "primary.idx",
        1: lambda c: f"col_{c}.mm",
        2: lambda c: f"col_{c}.mrk",
        3: lambda c: f"col_{c}.lmrk",
        4: lambda c: f"col_{c}.lmm",
    }
    members: dict[str, bytes] = {}
    pos = 8
    for _ in range(num_entries):
        if pos + 21 > len(raw):
            break
        kind, col, off, length = struct.unpack("<BIQQ", raw[pos : pos + 21])
        pos += 21
        fmt = kind_fmt.get(kind)
        if fmt is not None and off + length <= len(raw):
            members[fmt(col)] = raw[off : off + length]
    return members


def read_part_member(part_dir: Path, name: str) -> bytes:
    """Read a metadata member from either a standalone file or `part.bundle`."""
    p = part_dir / name
    if p.is_file():
        return p.read_bytes()
    members = _read_bundle_members(part_dir)
    if name in members:
        return members[name]
    raise FileNotFoundError(f"Missing {p} (and not in part.bundle)")


def inspect_part_dir(part_dir: Path) -> dict[str, Any]:
    """Inspect a Format v2 part directory, parsing LMN2 part.meta and file sizes."""
    meta_path = part_dir / "part.meta"
    if not meta_path.is_file():
        raise FileNotFoundError(f"Missing part.meta in {part_dir}")
    raw = meta_path.read_bytes()
    if len(raw) < 8 or raw[:4] != b"LMN2":
        raise ValueError(f"Invalid LMN2 header in {meta_path}: {raw[:8]!r}")
    json_len = struct.unpack("<I", raw[4:8])[0]
    if len(raw) < 8 + json_len:
        raise ValueError(
            f"Truncated part.meta in {meta_path}: len={len(raw)}, expected >= {8 + json_len}"
        )
    meta = json.loads(raw[8 : 8 + json_len].decode("utf-8"))
    file_sizes = {
        p.name: p.stat().st_size
        for p in sorted(part_dir.iterdir(), key=lambda x: x.name)
        if p.is_file()
    }
    bundle_members = _read_bundle_members(part_dir)
    for k, v in bundle_members.items():
        file_sizes.setdefault(k, len(v))
    return {
        "part_dir": str(part_dir),
        "meta": meta,
        "has_primary_idx": (part_dir / "primary.idx").is_file() or "primary.idx" in bundle_members,
        "file_sizes": file_sizes,
    }


def read_zone_map_entries(mm_path: Path, col_type: str) -> list[dict[str, Any]]:
    """Decode per-granule .mm zone map entries for white-box diagnostics."""
    raw = read_part_member(mm_path.parent, mm_path.name)
    t = col_type.strip().lower()
    entries: list[dict[str, Any]] = []
    if t in ("utf8", "text", "string"):
        entry_size = 40
        if len(raw) % entry_size != 0:
            raise ValueError(
                f"Invalid string .mm size {len(raw)} (not divisible by {entry_size})"
            )
        for off in range(0, len(raw), entry_size):
            null_count, min_len_raw, max_len, min_p, max_p = struct.unpack(
                "<IHH16s16s", raw[off : off + entry_size]
            )
            has_empty = bool(min_len_raw & 0x8000)
            min_len = min_len_raw & 0x7FFF
            entries.append(
                {
                    "null_count": null_count,
                    "has_empty": has_empty,
                    "min_prefix_len": min_len,
                    "max_prefix_len": max_len,
                    "min_prefix": min_p[:min_len],
                    "max_prefix": None if max_len == 0xFFFF else max_p[:max_len],
                }
            )
        return entries

    entry_size = 36
    if len(raw) % entry_size != 0:
        raise ValueError(
            f"Invalid fixed .mm size {len(raw)} (not divisible by {entry_size})"
        )
    for off in range(0, len(raw), entry_size):
        null_count, min_raw, max_raw, sum_raw = struct.unpack(
            "<I8s8s16s", raw[off : off + entry_size]
        )
        if t in ("f64", "float64", "double"):
            entries.append(
                {
                    "null_count": null_count,
                    "min": struct.unpack("<d", min_raw)[0],
                    "max": struct.unpack("<d", max_raw)[0],
                    "sum": struct.unpack("<d", sum_raw[:8])[0],
                    "min_bits": struct.unpack("<Q", min_raw)[0],
                    "max_bits": struct.unpack("<Q", max_raw)[0],
                    "sum_raw_tail": sum_raw[8:],
                }
            )
        else:
            entries.append(
                {
                    "null_count": null_count,
                    "min": struct.unpack("<q", min_raw)[0],
                    "max": struct.unpack("<q", max_raw)[0],
                    "sum": int.from_bytes(sum_raw, "little", signed=True),
                }
            )
    return entries
