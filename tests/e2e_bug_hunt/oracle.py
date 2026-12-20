"""PostgreSQL 17 ground-truth oracle, Decimal-aware JSONB normalizer, and error/overflow assertions."""
from __future__ import annotations

from collections import deque
from decimal import Decimal
import json
import math
from pathlib import Path
import re
from typing import Any, Iterable, Mapping, Sequence

from .pg_client import (
    PgConfig,
    PostgresSession,
    PsqlError,
    PsqlResult,
    copy_csv_stdin,
    query_scalar,
    run_sql,
    sql_ident,
    sql_literal,
)


_TS_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-]\d{2}(?::?\d{2})?)?$"
)

_SPECIAL_FLOATS = {"NaN", "Infinity", "-Infinity"}

_OVERFLOW_ERROR_TOKENS = (
    "out of range",
    "overflow",
    "integer out of range",
    "bigint out of range",
    "smallint out of range",
)


class OracleMismatch(AssertionError):
    """Raised when lamina output diverges from the PostgreSQL 17 oracle."""


def _exec_conn(
    conn: PgConfig | PostgresSession,
    sql: str,
    *,
    schema: str | None = None,
    timeout: float = 120.0,
    check: bool = True,
) -> PsqlResult:
    full_sql = f"SET search_path TO {sql_ident(schema)}, public;\n{sql}" if schema else sql
    if isinstance(conn, PostgresSession):
        return conn.execute(full_sql, check=check, timeout=timeout)
    return run_sql(conn, full_sql, check=check, timeout=timeout)


def parse_json_lines(stdout: str) -> list[dict[str, Any]]:
    """Parse newline-delimited JSON objects using Decimal for floating-point/numeric tokens."""
    rows: list[dict[str, Any]] = []
    for raw in stdout.splitlines():
        line = raw.strip()
        if not line:
            continue
        parsed = json.loads(line, parse_float=Decimal)
        if not isinstance(parsed, dict):
            raise ValueError(f"Expected JSON object row, got {type(parsed).__name__}: {parsed!r}")
        rows.append(parsed)
    return rows


def query_lamina(
    conn: PgConfig | PostgresSession,
    sql: str,
    *,
    schema: str | None = None,
    timeout: float = 120.0,
) -> list[dict[str, Any]]:
    """Execute lamina.query(sql) and parse SETOF jsonb rows."""
    wrapped = f"SELECT q::text FROM lamina.query({sql_literal(sql)}) AS q;"
    res = _exec_conn(conn, wrapped, schema=schema, timeout=timeout, check=True)
    return parse_json_lines(res.stdout)


def profile_lamina(
    conn: PgConfig | PostgresSession,
    sql: str,
    *,
    schema: str | None = None,
    timeout: float = 120.0,
) -> dict[str, Any]:
    """Execute lamina.profile_query(sql) and parse the returned jsonb object."""
    wrapped = f"SELECT lamina.profile_query({sql_literal(sql)})::text;"
    res = _exec_conn(conn, wrapped, schema=schema, timeout=timeout, check=True)
    text = res.stdout.strip()
    if not text:
        raise ValueError(f"lamina.profile_query returned empty output for SQL: {sql}")
    parsed = json.loads(text, parse_float=Decimal)
    if not isinstance(parsed, dict):
        raise ValueError(f"Expected jsonb object from profile_query, got {type(parsed).__name__}")
    return parsed


def query_pg_oracle(
    conn: PgConfig | PostgresSession,
    sql: str,
    *,
    schema: str | None = None,
    timeout: float = 120.0,
) -> list[dict[str, Any]]:
    """Execute SQL directly on PG and preserve explicit JSON null keys."""
    clean_sql = sql.strip().rstrip(";")
    wrapped = (
        "SELECT to_jsonb(_oracle_row)::text "
        f"FROM ({clean_sql}) AS _oracle_row;"
    )
    res = _exec_conn(conn, wrapped, schema=schema, timeout=timeout, check=True)
    return parse_json_lines(res.stdout)


def canonicalize_timestamp(value: Any) -> Any:
    """Normalize ISO-8601 timestamp strings ('T' separator, strip trailing fractional zeros)."""
    if not isinstance(value, str):
        return value
    m = _TS_RE.match(value)
    if not m:
        return value
    date_part, time_part, frac, tz = m.groups()
    frac_clean = ""
    if frac:
        stripped = frac.rstrip("0")
        if stripped:
            frac_clean = "." + stripped
    tz_part = tz or ""
    return f"{date_part}T{time_part}{frac_clean}{tz_part}"


def _special_float_tag(v: Any) -> tuple[str, str] | None:
    if (
        isinstance(v, tuple)
        and len(v) == 2
        and v[0] == "special_float"
        and v[1] in _SPECIAL_FLOATS
    ):
        return v
    if isinstance(v, str) and v in _SPECIAL_FLOATS:
        return ("special_float", v)
    if isinstance(v, float):
        if math.isnan(v):
            return ("special_float", "NaN")
        if math.isinf(v):
            return ("special_float", "Infinity" if v > 0 else "-Infinity")
    if isinstance(v, Decimal):
        if v.is_nan():
            return ("special_float", "NaN")
        if v.is_infinite():
            return ("special_float", "Infinity" if v > 0 else "-Infinity")
    return None


def _is_number_not_bool(v: Any) -> bool:
    return isinstance(v, (int, float, Decimal)) and not isinstance(v, bool)


def _is_finite_number(v: Any) -> bool:
    if not _is_number_not_bool(v):
        return False
    if isinstance(v, float):
        return math.isfinite(v)
    if isinstance(v, Decimal):
        return v.is_finite()
    return True


def _is_numeric_zero(v: Any) -> bool:
    if not _is_finite_number(v):
        return False
    return v == 0


def normalize_value(
    value: Any,
    *,
    is_bpchar: bool = False,
    is_timestamp: bool = False,
) -> Any:
    """Normalize a JSONB cell value for canonical comparison."""
    tag = _special_float_tag(value)
    if tag is not None:
        return tag
    if is_bpchar and isinstance(value, str):
        return value.rstrip(" ")
    if is_timestamp:
        return canonicalize_timestamp(value)
    if _is_numeric_zero(value):
        # Canonicalize -0, -0.0, Decimal('-0.0'), Decimal('0.0') while keeping bool False distinct.
        return 0 if type(value) is int else Decimal("0")
    return value


def normalize_row(
    row: Mapping[str, Any],
    *,
    bpchar_cols: Iterable[str] = (),
    timestamp_cols: Iterable[str] = (),
) -> dict[str, Any]:
    """Normalize a single JSONB row (preserve None values, trim char(N), normalize timestamps & special floats)."""
    bpchar_set = set(bpchar_cols)
    ts_set = set(timestamp_cols)
    out: dict[str, Any] = {}
    for k, v in row.items():
        if v is None:
            out[k] = None
            continue
        out[k] = normalize_value(
            v,
            is_bpchar=(k in bpchar_set),
            is_timestamp=(k in ts_set),
        )
    return out


def _to_decimal_exact(v: Any) -> Decimal | None:
    if isinstance(v, bool):
        return None
    if type(v) is int:
        return Decimal(v)
    if isinstance(v, Decimal) and v.is_finite():
        return v
    return None


def _values_equal(
    a: Any,
    b: Any,
    col: str,
    *,
    int_cols: set[str],
    numeric_cols: set[str],
    float_cols: set[str],
    rel_tol: float,
    abs_tol: float,
) -> bool:
    if a is None or b is None:
        return a is None and b is None

    # Strict bool vs int/float/Decimal separation
    if isinstance(a, bool) or isinstance(b, bool):
        return isinstance(a, bool) and isinstance(b, bool) and a is b

    # Special float tags ("NaN", "Infinity", "-Infinity")
    tag_a = _special_float_tag(a)
    tag_b = _special_float_tag(b)
    if tag_a is not None or tag_b is not None:
        return tag_a == tag_b

    if isinstance(a, dict) or isinstance(b, dict):
        if not (isinstance(a, dict) and isinstance(b, dict)) or a.keys() != b.keys():
            return False
        return all(
            _values_equal(
                a[k],
                b[k],
                col="",
                int_cols=int_cols,
                numeric_cols=numeric_cols,
                float_cols=float_cols,
                rel_tol=rel_tol,
                abs_tol=abs_tol,
            )
            for k in a
        )

    if isinstance(a, list) or isinstance(b, list):
        if not (isinstance(a, list) and isinstance(b, list)) or len(a) != len(b):
            return False
        return all(
            _values_equal(
                xa,
                xb,
                col="",
                int_cols=int_cols,
                numeric_cols=numeric_cols,
                float_cols=float_cols,
                rel_tol=rel_tol,
                abs_tol=abs_tol,
            )
            for xa, xb in zip(a, b)
        )

    if col in int_cols:
        return type(a) is int and type(b) is int and a == b

    if col in numeric_cols:
        da = _to_decimal_exact(a)
        db = _to_decimal_exact(b)
        if da is None or db is None:
            return False
        return da == db

    if col in float_cols:
        if not (_is_finite_number(a) and _is_finite_number(b)):
            return False
        if _is_numeric_zero(a) and _is_numeric_zero(b):
            return True
        fa, fb = float(a), float(b)
        return math.isfinite(fa) and math.isfinite(fb) and math.isclose(fa, fb, rel_tol=rel_tol, abs_tol=abs_tol)

    # Untyped column inference
    if type(a) is int and type(b) is int:
        return a == b

    if _is_number_not_bool(a) and _is_number_not_bool(b):
        if _is_numeric_zero(a) and _is_numeric_zero(b):
            return True
        da = _to_decimal_exact(a)
        db = _to_decimal_exact(b)
        if da is not None and db is not None:
            # Preserve exact precision for large integers / Decimals beyond 2^53
            if (
                da == da.to_integral_value()
                and db == db.to_integral_value()
                and max(abs(da), abs(db)) > (1 << 53)
            ):
                return da == db
        if _is_finite_number(a) and _is_finite_number(b):
            fa, fb = float(a), float(b)
            return math.isfinite(fa) and math.isfinite(fb) and math.isclose(fa, fb, rel_tol=rel_tol, abs_tol=abs_tol)
        return False

    return type(a) is type(b) and a == b


def _rows_match(
    a: Mapping[str, Any],
    b: Mapping[str, Any],
    *,
    int_cols: set[str],
    numeric_cols: set[str],
    float_cols: set[str],
    rel_tol: float,
    abs_tol: float,
) -> tuple[bool, str]:
    if a.keys() != b.keys():
        missing_in_a = sorted(set(b.keys()) - set(a.keys()))
        extra_in_a = sorted(set(a.keys()) - set(b.keys()))
        return False, f"key mismatch: missing={missing_in_a}, extra={extra_in_a}"
    for col in sorted(a.keys()):
        va, vb = a[col], b[col]
        if not _values_equal(
            va,
            vb,
            col,
            int_cols=int_cols,
            numeric_cols=numeric_cols,
            float_cols=float_cols,
            rel_tol=rel_tol,
            abs_tol=abs_tol,
        ):
            return (
                False,
                f"column {col!r} mismatch: actual={va!r} ({type(va).__name__}) != expected={vb!r} ({type(vb).__name__})",
            )
    return True, ""


def _signature_value(v: Any) -> Any:
    """Build a hashable canonical signature preserving bool vs int separation."""
    if isinstance(v, bool):
        return ("bool", v)
    tag = _special_float_tag(v)
    if tag is not None:
        return tag
    if type(v) is int:
        return ("int", v)
    if isinstance(v, (float, Decimal)):
        return ("float_any", None)
    if isinstance(v, tuple):
        return ("tuple", tuple(_signature_value(x) for x in v))
    if isinstance(v, dict):
        return ("dict", tuple((k, _signature_value(v[k])) for k in sorted(v.keys())))
    if isinstance(v, list):
        return ("list", tuple(_signature_value(item) for item in v))
    return (type(v).__name__, v)


def _exact_signature(
    row: Mapping[str, Any],
    float_cols: set[str],
    int_cols: set[str],
    numeric_cols: set[str],
) -> tuple[tuple[str, Any], ...]:
    """Hashable signature of non-float fields for O(n) multiset bucketing."""
    items: list[tuple[str, Any]] = []
    for k in sorted(row.keys()):
        if k in float_cols:
            continue
        v = row[k]
        if k in int_cols:
            items.append((k, ("int", v) if type(v) is int else _signature_value(v)))
        elif k in numeric_cols:
            dv = _to_decimal_exact(v)
            items.append((k, ("num", dv.normalize()) if dv is not None else _signature_value(v)))
        else:
            items.append((k, _signature_value(v)))
    return tuple(items)


def _match_bucket(
    act_rows: list[dict[str, Any]],
    exp_rows: list[dict[str, Any]],
    *,
    int_cols: set[str],
    numeric_cols: set[str],
    float_cols: set[str],
    rel_tol: float,
    abs_tol: float,
    prefix: str,
) -> None:
    """Find an exact 1-to-1 matching within an unordered bucket via augmenting-path BFS."""
    n = len(act_rows)
    if n == 1:
        ok, reason = _rows_match(
            act_rows[0],
            exp_rows[0],
            int_cols=int_cols,
            numeric_cols=numeric_cols,
            float_cols=float_cols,
            rel_tol=rel_tol,
            abs_tol=abs_tol,
        )
        if not ok:
            raise OracleMismatch(
                f"{prefix}Unordered mismatch: {reason}\n"
                f"  actual={act_rows[0]!r}\n"
                f"  expected={exp_rows[0]!r}"
            )
        return

    match_exp = [-1] * n
    for i in range(n):
        matched_fast = False
        last_reason = ""
        for j in range(n):
            if match_exp[j] == -1:
                ok, reason = _rows_match(
                    act_rows[i],
                    exp_rows[j],
                    int_cols=int_cols,
                    numeric_cols=numeric_cols,
                    float_cols=float_cols,
                    rel_tol=rel_tol,
                    abs_tol=abs_tol,
                )
                if ok:
                    match_exp[j] = i
                    matched_fast = True
                    break
                last_reason = reason
        if matched_fast:
            continue

        parent_exp = [-1] * n
        visited_exp = [False] * n
        prev_exp_for_act: dict[int, int] = {}
        queue_act = deque([i])
        found_j = -1

        while queue_act and found_j == -1:
            u = queue_act.popleft()
            for j in range(n):
                if visited_exp[j]:
                    continue
                ok, reason = _rows_match(
                    act_rows[u],
                    exp_rows[j],
                    int_cols=int_cols,
                    numeric_cols=numeric_cols,
                    float_cols=float_cols,
                    rel_tol=rel_tol,
                    abs_tol=abs_tol,
                )
                if not ok:
                    if u == i and not last_reason:
                        last_reason = reason
                    continue
                visited_exp[j] = True
                parent_exp[j] = u
                if match_exp[j] == -1:
                    found_j = j
                    break
                next_u = match_exp[j]
                prev_exp_for_act[next_u] = j
                queue_act.append(next_u)

        if found_j == -1:
            raise OracleMismatch(
                f"{prefix}Unordered mismatch at bucket row {i}: {last_reason or 'no valid bipartite match'}\n"
                f"  actual={act_rows[i]!r}\n"
                f"  candidates[:3]={exp_rows[:3]!r}"
            )

        cur_j = found_j
        while cur_j != -1:
            u = parent_exp[cur_j]
            prev_j = prev_exp_for_act.get(u, -1)
            match_exp[cur_j] = u
            cur_j = prev_j


def compare_results(
    actual: Sequence[Mapping[str, Any]],
    expected: Sequence[Mapping[str, Any]],
    *,
    ordered: bool = False,
    int_cols: Iterable[str] = (),
    numeric_cols: Iterable[str] = (),
    float_cols: Iterable[str] = (),
    bpchar_cols: Iterable[str] = (),
    timestamp_cols: Iterable[str] = (),
    rel_tol: float = 1e-9,
    abs_tol: float = 1e-9,
    context: str = "",
) -> None:
    """Compare actual lamina rows against expected PostgreSQL 17 oracle rows."""
    prefix = f"[{context}] " if context else ""
    norm_actual = [
        normalize_row(r, bpchar_cols=bpchar_cols, timestamp_cols=timestamp_cols)
        for r in actual
    ]
    norm_expected = [
        normalize_row(r, bpchar_cols=bpchar_cols, timestamp_cols=timestamp_cols)
        for r in expected
    ]

    if len(norm_actual) != len(norm_expected):
        raise OracleMismatch(
            f"{prefix}Row count mismatch: actual={len(norm_actual)} != expected={len(norm_expected)}\n"
            f"  actual[:3]={norm_actual[:3]!r}\n"
            f"  expected[:3]={norm_expected[:3]!r}"
        )

    int_set = set(int_cols)
    num_set = set(numeric_cols)
    float_set = set(float_cols)

    if ordered:
        for idx, (ra, rb) in enumerate(zip(norm_actual, norm_expected)):
            ok, reason = _rows_match(
                ra,
                rb,
                int_cols=int_set,
                numeric_cols=num_set,
                float_cols=float_set,
                rel_tol=rel_tol,
                abs_tol=abs_tol,
            )
            if not ok:
                raise OracleMismatch(
                    f"{prefix}Ordered mismatch at row {idx}: {reason}\n"
                    f"  actual={ra!r}\n"
                    f"  expected={rb!r}"
                )
        return

    # Any column (not in int_set/num_set) containing float/Decimal or special float
    # must bucket uniformly so int 0 vs Decimal('0.0') or 'NaN' vs 1.0 match properly.
    effective_float_set = set(float_set)
    for row in (*norm_actual, *norm_expected):
        for k, v in row.items():
            if k not in int_set and k not in num_set:
                if isinstance(v, (float, Decimal)) or _special_float_tag(v) is not None:
                    effective_float_set.add(k)

    actual_buckets: dict[tuple[tuple[str, Any], ...], list[dict[str, Any]]] = {}
    for ra in norm_actual:
        sig = _exact_signature(ra, effective_float_set, int_set, num_set)
        actual_buckets.setdefault(sig, []).append(ra)

    expected_buckets: dict[tuple[tuple[str, Any], ...], list[dict[str, Any]]] = {}
    for rb in norm_expected:
        sig = _exact_signature(rb, effective_float_set, int_set, num_set)
        expected_buckets.setdefault(sig, []).append(rb)

    for sig, act_rows in actual_buckets.items():
        exp_rows = expected_buckets.get(sig)
        if not exp_rows:
            raise OracleMismatch(
                f"{prefix}Unordered mismatch: no expected row matching exact keys\n"
                f"  actual={act_rows[0]!r}\n"
                f"  sample_expected={norm_expected[:3]!r}"
            )
        if len(act_rows) != len(exp_rows):
            raise OracleMismatch(
                f"{prefix}Unordered bucket size mismatch: actual={len(act_rows)} != expected={len(exp_rows)}\n"
                f"  actual[:3]={act_rows[:3]!r}\n"
                f"  expected[:3]={exp_rows[:3]!r}"
            )
        _match_bucket(
            act_rows,
            exp_rows,
            int_cols=int_set,
            numeric_cols=num_set,
            float_cols=float_set,
            rel_tol=rel_tol,
            abs_tol=abs_tol,
            prefix=prefix,
        )


def assert_lamina_matches_oracle(
    conn: PgConfig | PostgresSession,
    lamina_sql: str,
    oracle_sql: str | None = None,
    *,
    oracle_only: bool = False,
    schema: str | None = None,
    ordered: bool = False,
    int_cols: Iterable[str] = (),
    numeric_cols: Iterable[str] = (),
    float_cols: Iterable[str] = (),
    bpchar_cols: Iterable[str] = (),
    timestamp_cols: Iterable[str] = (),
    rel_tol: float = 1e-9,
    abs_tol: float = 1e-9,
    context: str = "",
) -> list[dict[str, Any]]:
    """Query PostgreSQL 17 oracle and (unless oracle_only) lamina.query, asserting parity."""
    ora_sql = oracle_sql or lamina_sql
    expected = query_pg_oracle(conn, ora_sql, schema=schema)
    if oracle_only:
        compare_results(
            expected,
            expected,
            ordered=ordered,
            int_cols=int_cols,
            numeric_cols=numeric_cols,
            float_cols=float_cols,
            bpchar_cols=bpchar_cols,
            timestamp_cols=timestamp_cols,
            rel_tol=rel_tol,
            abs_tol=abs_tol,
            context=context or ora_sql[:80],
        )
        return expected

    actual = query_lamina(conn, lamina_sql, schema=schema)
    compare_results(
        actual,
        expected,
        ordered=ordered,
        int_cols=int_cols,
        numeric_cols=numeric_cols,
        float_cols=float_cols,
        bpchar_cols=bpchar_cols,
        timestamp_cols=timestamp_cols,
        rel_tol=rel_tol,
        abs_tol=abs_tol,
        context=context or lamina_sql[:80],
    )
    return actual


def assert_error(
    conn: PgConfig | PostgresSession,
    sql: str,
    *,
    expected_substrings: Sequence[str] = (),
    schema: str | None = None,
    timeout: float = 120.0,
    context: str = "",
) -> str:
    """Assert that executing SQL raises a PostgreSQL ERROR (optionally matching substrings)."""
    prefix = f"[{context}] " if context else ""
    try:
        res = _exec_conn(conn, sql, schema=schema, timeout=timeout, check=True)
    except PsqlError as exc:
        err_text = (exc.stderr or str(exc)).strip()
        if expected_substrings:
            lowered = err_text.lower()
            if not any(tok.lower() in lowered for tok in expected_substrings):
                raise OracleMismatch(
                    f"{prefix}Expected error containing one of {expected_substrings!r}, "
                    f"got: {err_text}"
                ) from exc
        return err_text
    raise OracleMismatch(
        f"{prefix}Expected SQL error but query succeeded: {sql}\nstdout={res.stdout!r}"
    )


def assert_oracle_error(
    conn: PgConfig | PostgresSession,
    lamina_sql: str,
    oracle_sql: str | None = None,
    *,
    oracle_only: bool = False,
    expected_substrings: Sequence[str] = (),
    oracle_expected_substrings: Sequence[str] = (),
    schema: str | None = None,
    context: str = "",
) -> str:
    """Assert both PG17 oracle SQL and (unless oracle_only) lamina.query raise an ERROR."""
    ora_sql = oracle_sql or lamina_sql
    ora_err = assert_error(
        conn,
        ora_sql,
        expected_substrings=oracle_expected_substrings or expected_substrings,
        schema=schema,
        context=f"{context} (PG17 oracle)" if context else "PG17 oracle",
    )
    if oracle_only:
        return ora_err
    wrapped_lamina = f"SELECT q::text FROM lamina.query({sql_literal(lamina_sql)}) AS q;"
    return assert_error(
        conn,
        wrapped_lamina,
        expected_substrings=expected_substrings,
        schema=schema,
        context=f"{context} (lamina)" if context else "lamina",
    )


def assert_overflow_safe(
    conn: PgConfig | PostgresSession,
    lamina_sql: str,
    oracle_sql: str,
    *,
    oracle_only: bool = False,
    int_cols: Iterable[str] = (),
    numeric_cols: Iterable[str] = (),
    ordered: bool = False,
    schema: str | None = None,
    context: str = "",
) -> None:
    """Flexible Oracle for Bugs #8/#9: lamina must either error on overflow OR match widened PG17 exact value."""
    expected = query_pg_oracle(conn, oracle_sql, schema=schema)
    if oracle_only:
        compare_results(
            expected,
            expected,
            ordered=ordered,
            int_cols=int_cols,
            numeric_cols=numeric_cols,
            context=context or oracle_sql[:80],
        )
        return

    wrapped_lamina = f"SELECT q::text FROM lamina.query({sql_literal(lamina_sql)}) AS q;"
    try:
        res = _exec_conn(conn, wrapped_lamina, schema=schema, check=True)
    except PsqlError as exc:
        err_text = (exc.stderr or str(exc)).lower()
        if any(tok in err_text for tok in _OVERFLOW_ERROR_TOKENS):
            return
        raise OracleMismatch(
            f"[{context}] lamina.query failed with non-overflow error: {exc.stderr or exc}"
        ) from exc

    actual = parse_json_lines(res.stdout)
    compare_results(
        actual,
        expected,
        ordered=ordered,
        int_cols=int_cols,
        numeric_cols=numeric_cols,
        context=context or lamina_sql[:80],
    )


def check_ingest_csv_tsv(
    cfg: PgConfig,
    *,
    fn_name: str,
    fixture_path: Path,
    dest_name: str,
    oracle_table: str,
    query_sql_lamina: str,
    query_sql_oracle: str,
    schema: str | None = None,
    sort_keys: Sequence[str] | None = None,
    has_header: bool = True,
    delimiter: str = ",",
    int_cols: Iterable[str] = (),
    float_cols: Iterable[str] = (),
    oracle_only: bool = False,
    context: str = "",
) -> None:
    """Flexible Oracle for Bug #18: ingest_csv/ingest_tsv must either be absent from pg_proc OR work with COPY parity."""
    lines = fixture_path.read_text(encoding="utf-8").splitlines()
    copy_csv_stdin(
        cfg,
        oracle_table,
        lines,
        schema=schema,
        delimiter=delimiter,
        header=has_header,
    )
    expected = query_pg_oracle(cfg, query_sql_oracle, schema=schema)
    if oracle_only:
        compare_results(
            expected,
            expected,
            ordered=True,
            int_cols=int_cols,
            float_cols=float_cols,
            context=context,
        )
        return

    cnt_str = query_scalar(
        cfg,
        "SELECT count(*) FROM pg_catalog.pg_proc p "
        "JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace "
        f"WHERE n.nspname = 'lamina' AND p.proname = {sql_literal(fn_name)};",
        schema=schema,
    )
    if int(cnt_str) == 0:
        return

    sort_expr = (
        f"ARRAY[{', '.join(sql_literal(k) for k in sort_keys)}]"
        if sort_keys
        else "NULL::text[]"
    )
    if fn_name == "ingest_csv":
        call_sql = (
            f"SELECT lamina.ingest_csv({sql_literal(str(fixture_path))}, "
            f"{sql_literal(dest_name)}, {sort_expr}, {sql_literal(oracle_table)}::regclass, "
            f"{'true' if has_header else 'false'}, {sql_literal(delimiter)});"
        )
    else:
        call_sql = (
            f"SELECT lamina.ingest_tsv({sql_literal(str(fixture_path))}, "
            f"{sql_literal(dest_name)}, {sort_expr}, {sql_literal(oracle_table)}::regclass, "
            f"{'true' if has_header else 'false'});"
        )
    _exec_conn(cfg, call_sql, schema=schema, check=True)
    actual = query_lamina(cfg, query_sql_lamina, schema=schema)
    compare_results(
        actual,
        expected,
        ordered=True,
        int_cols=int_cols,
        float_cols=float_cols,
        context=context,
    )
