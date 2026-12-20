"""Ground-truth SQL oracle and JSONB result comparator for pg_lamina Verus E2E tests."""
from __future__ import annotations

from collections import deque
import json
import math
import re
from typing import Any, Iterable, Mapping, Sequence

from .isolation import sql_ident, sql_literal
from .pg_client import PgConfig, PostgresSession, PsqlResult, run_psql


_TS_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-]\d{2}(?::?\d{2})?)?$"
)

_DOLLAR_TAG_RE = re.compile(r"\$([A-Za-z_][A-Za-z0-9_]*)?\$")

_NONFINITE_PG = frozenset({"NaN", "Infinity", "-Infinity"})


class OracleMismatch(AssertionError):
    """Raised when lamina.query output diverges from the PostgreSQL ground-truth oracle."""


def _exec_conn(
    conn: PgConfig | PostgresSession,
    sql: str,
    *,
    schema: str | None = None,
    timeout: float = 120.0,
) -> PsqlResult:
    full_sql = f"SET search_path TO {sql_ident(schema)}, public;\n{sql}" if schema else sql
    if isinstance(conn, PostgresSession):
        return conn.execute(full_sql, check=True, timeout=timeout)
    return run_psql(conn, full_sql, check=True, timeout=timeout)


def _parse_json_lines(stdout: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for raw in stdout.splitlines():
        line = raw.strip()
        if not line:
            continue
        parsed = json.loads(line)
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
    res = _exec_conn(conn, wrapped, schema=schema, timeout=timeout)
    return _parse_json_lines(res.stdout)


def profile_lamina(
    conn: PgConfig | PostgresSession,
    sql: str,
    *,
    schema: str | None = None,
    timeout: float = 120.0,
) -> dict[str, Any]:
    """Execute lamina.profile_query(sql) and return the parsed jsonb object."""
    wrapped = f"SELECT lamina.profile_query({sql_literal(sql)})::text;"
    res = _exec_conn(conn, wrapped, schema=schema, timeout=timeout)
    text = res.stdout.strip()
    if not text:
        raise ValueError(f"lamina.profile_query returned empty output for SQL: {sql}")
    parsed = json.loads(text)
    if not isinstance(parsed, dict):
        raise ValueError(f"Expected jsonb object from profile_query, got {type(parsed).__name__}")
    return parsed


def _strip_trailing_semicolon_and_comments(sql: str) -> str:
    """Strip leading whitespace and trailing whitespace, SQL comments, and semicolons.

    Preserves comments and semicolons inside single-quoted ('...', E'...'),
    double-quoted ("..."), and dollar-quoted ($tag$...$tag$) SQL tokens.
    """
    n = len(sql)
    i = 0
    tokens: list[tuple[str, int, int]] = []

    while i < n:
        ch = sql[i]

        if ch.isspace():
            start = i
            while i < n and sql[i].isspace():
                i += 1
            tokens.append(("WS", start, i))
            continue

        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            start = i
            i += 2
            while i < n and sql[i] != "\n":
                i += 1
            tokens.append(("COMMENT", start, i))
            continue

        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            start = i
            i += 2
            depth = 1
            while i < n and depth > 0:
                if sql[i] == "/" and i + 1 < n and sql[i + 1] == "*":
                    depth += 1
                    i += 2
                elif sql[i] == "*" and i + 1 < n and sql[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    i += 1
            tokens.append(("COMMENT" if depth == 0 else "CODE", start, i))
            continue

        if (
            ch in ("E", "e")
            and i + 1 < n
            and sql[i + 1] == "'"
            and (i == 0 or not (sql[i - 1].isalnum() or sql[i - 1] == "_"))
        ):
            start = i
            i += 2
            while i < n:
                if sql[i] == "\\":
                    i += 2 if i + 1 < n else 1
                elif sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                    else:
                        i += 1
                        break
                else:
                    i += 1
            tokens.append(("CODE", start, i))
            continue

        if ch == "'":
            start = i
            i += 1
            while i < n:
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                    else:
                        i += 1
                        break
                else:
                    i += 1
            tokens.append(("CODE", start, i))
            continue

        if ch == '"':
            start = i
            i += 1
            while i < n:
                if sql[i] == '"':
                    if i + 1 < n and sql[i + 1] == '"':
                        i += 2
                    else:
                        i += 1
                        break
                else:
                    i += 1
            tokens.append(("CODE", start, i))
            continue

        if ch == "$":
            m = _DOLLAR_TAG_RE.match(sql, i)
            if m:
                tag = m.group(0)
                start = i
                end_pos = sql.find(tag, m.end())
                i = n if end_pos == -1 else end_pos + len(tag)
                tokens.append(("CODE", start, i))
                continue

        if ch == ";":
            tokens.append(("SEMI", i, i + 1))
            i += 1
            continue

        tokens.append(("CODE", i, i + 1))
        i += 1

    start_idx = 0
    while start_idx < len(tokens) and tokens[start_idx][0] == "WS":
        start_idx += 1

    end_idx = len(tokens)
    while end_idx > start_idx and tokens[end_idx - 1][0] in ("WS", "COMMENT", "SEMI"):
        end_idx -= 1

    if start_idx >= end_idx:
        return ""
    return sql[tokens[start_idx][1] : tokens[end_idx - 1][2]]


def query_pg_oracle(
    conn: PgConfig | PostgresSession,
    sql: str,
    *,
    schema: str | None = None,
    timeout: float = 120.0,
) -> list[dict[str, Any]]:
    """Execute SQL directly on PostgreSQL and strip NULL keys to match lamina JSONB."""
    clean_sql = _strip_trailing_semicolon_and_comments(sql)
    wrapped = f"SELECT jsonb_strip_nulls(to_jsonb(_oracle_row))::text FROM ({clean_sql}\n) AS _oracle_row;"
    res = _exec_conn(conn, wrapped, schema=schema, timeout=timeout)
    return _parse_json_lines(res.stdout)


def canonicalize_timestamp(value: Any) -> Any:
    """Normalize ISO-8601 timestamp formatting ('T' separator, strip trailing .000000)."""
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


def normalize_row(
    row: Mapping[str, Any],
    *,
    bpchar_cols: Iterable[str] = (),
    timestamp_cols: Iterable[str] = (),
    strip_nulls: bool = False,
) -> dict[str, Any]:
    """Normalize a single JSONB row (trim char(N), canonicalize timestamps, optionally strip None)."""
    bpchar_set = set(bpchar_cols)
    ts_set = set(timestamp_cols)
    out: dict[str, Any] = {}
    for k, v in row.items():
        if strip_nulls and v is None:
            continue
        if k in bpchar_set and isinstance(v, str):
            v = v.rstrip(" ")
        elif k in ts_set:
            v = canonicalize_timestamp(v)
        out[k] = v
    return out


def _is_number_not_bool(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _values_equal(
    a: Any,
    b: Any,
    col: str,
    *,
    int_cols: set[str],
    float_cols: set[str],
    rel_tol: float,
    abs_tol: float,
    nonfinite_json_null: bool = True,
) -> bool:
    # Strict bool vs int separation (Python bool is a subclass of int)
    if isinstance(a, bool) or isinstance(b, bool):
        return isinstance(a, bool) and isinstance(b, bool) and a is b

    if isinstance(a, dict) or isinstance(b, dict):
        if not (isinstance(a, dict) and isinstance(b, dict)) or a.keys() != b.keys():
            return False
        return all(
            _values_equal(
                a[k],
                b[k],
                col="",
                int_cols=int_cols,
                float_cols=float_cols,
                rel_tol=rel_tol,
                abs_tol=abs_tol,
                nonfinite_json_null=nonfinite_json_null,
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
                float_cols=float_cols,
                rel_tol=rel_tol,
                abs_tol=abs_tol,
                nonfinite_json_null=nonfinite_json_null,
            )
            for xa, xb in zip(a, b)
        )

    if a is None and b is None:
        return True

    if col in int_cols:
        return type(a) is int and type(b) is int and a == b

    # Non-finite float handling: arrow_json encodes NaN/Infinity/-Infinity as JSON null (None),
    # whereas PostgreSQL to_jsonb encodes them as "NaN"/"Infinity"/"-Infinity" strings.
    a_nonfinite_str = isinstance(a, str) and a in _NONFINITE_PG
    b_nonfinite_str = isinstance(b, str) and b in _NONFINITE_PG
    if b_nonfinite_str:
        if a == b:
            return True
        if nonfinite_json_null and a is None:
            return True
        if isinstance(a, float):
            if b == "NaN":
                return math.isnan(a)
            if b == "Infinity":
                return math.isinf(a) and a > 0
            if b == "-Infinity":
                return math.isinf(a) and a < 0
        return False
    if a_nonfinite_str:
        if nonfinite_json_null and b is None:
            return True
        if isinstance(b, float):
            if a == "NaN":
                return math.isnan(b)
            if a == "Infinity":
                return math.isinf(b) and b > 0
            if a == "-Infinity":
                return math.isinf(b) and b < 0
        return False

    if isinstance(a, float) and isinstance(b, float) and (not math.isfinite(a) or not math.isfinite(b)):
        if math.isnan(a) and math.isnan(b):
            return True
        if math.isinf(a) and math.isinf(b):
            return (a > 0) == (b > 0)
        return False

    if col in float_cols:
        if not (_is_number_not_bool(a) and _is_number_not_bool(b)):
            return False
        fa, fb = float(a), float(b)
        if not (math.isfinite(fa) and math.isfinite(fb)):
            return False
        return math.isclose(fa, fb, rel_tol=rel_tol, abs_tol=abs_tol)

    # Default column-type inference: int vs int is exact; float involved uses tolerance
    if type(a) is int and type(b) is int:
        return a == b
    if _is_number_not_bool(a) and _is_number_not_bool(b) and (
        isinstance(a, float) or isinstance(b, float)
    ):
        fa, fb = float(a), float(b)
        if not (math.isfinite(fa) and math.isfinite(fb)):
            return False
        return math.isclose(fa, fb, rel_tol=rel_tol, abs_tol=abs_tol)

    return type(a) is type(b) and a == b


def _rows_match(
    a: Mapping[str, Any],
    b: Mapping[str, Any],
    *,
    int_cols: set[str],
    float_cols: set[str],
    rel_tol: float,
    abs_tol: float,
    nonfinite_json_null: bool = True,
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
            float_cols=float_cols,
            rel_tol=rel_tol,
            abs_tol=abs_tol,
            nonfinite_json_null=nonfinite_json_null,
        ):
            return (
                False,
                f"column {col!r} mismatch: actual={va!r} ({type(va).__name__}) != expected={vb!r} ({type(vb).__name__})",
            )
    return True, ""


def _signature_value(v: Any, *, nonfinite_json_null: bool = True) -> Any:
    """Build a hashable canonical signature preserving bool vs int separation."""
    if isinstance(v, bool):
        return ("bool", v)
    if isinstance(v, int):
        return ("int", v)
    if isinstance(v, float):
        if not math.isfinite(v):
            return ("nonfinite_or_null",) if nonfinite_json_null else ("nonfinite",)
        return ("float_any", None)
    if v is None and nonfinite_json_null:
        return ("nonfinite_or_null",)
    if isinstance(v, str) and v in _NONFINITE_PG:
        return ("nonfinite_or_null",) if nonfinite_json_null else ("nonfinite",)
    if isinstance(v, dict):
        return (
            "dict",
            tuple(
                (k, _signature_value(v[k], nonfinite_json_null=nonfinite_json_null))
                for k in sorted(v.keys())
            ),
        )
    if isinstance(v, list):
        return (
            "list",
            tuple(
                _signature_value(item, nonfinite_json_null=nonfinite_json_null)
                for item in v
            ),
        )
    return (type(v).__name__, v)


def _exact_signature(
    row: Mapping[str, Any],
    float_cols: set[str],
    int_cols: set[str] | None = None,
    *,
    nonfinite_json_null: bool = True,
) -> tuple[tuple[str, Any], ...]:
    """Hashable signature of non-float fields for O(n) multiset bucketing."""
    int_set = int_cols or set()
    items: list[tuple[str, Any]] = []
    for k in sorted(row.keys()):
        if k in float_cols:
            continue
        v = row[k]
        if k in int_set:
            if type(v) is int:
                items.append((k, ("int", v)))
            else:
                items.append((k, _signature_value(v, nonfinite_json_null=nonfinite_json_null)))
        else:
            items.append((k, _signature_value(v, nonfinite_json_null=nonfinite_json_null)))
    return tuple(items)


def _match_bucket(
    act_rows: list[dict[str, Any]],
    exp_rows: list[dict[str, Any]],
    *,
    int_cols: set[str],
    float_cols: set[str],
    rel_tol: float,
    abs_tol: float,
    nonfinite_json_null: bool,
    prefix: str,
) -> None:
    """Find an exact 1-to-1 matching within an unordered bucket via augmenting-path BFS."""
    n = len(act_rows)
    if n == 1:
        ok, reason = _rows_match(
            act_rows[0],
            exp_rows[0],
            int_cols=int_cols,
            float_cols=float_cols,
            rel_tol=rel_tol,
            abs_tol=abs_tol,
            nonfinite_json_null=nonfinite_json_null,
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
                    float_cols=float_cols,
                    rel_tol=rel_tol,
                    abs_tol=abs_tol,
                    nonfinite_json_null=nonfinite_json_null,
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
                    float_cols=float_cols,
                    rel_tol=rel_tol,
                    abs_tol=abs_tol,
                    nonfinite_json_null=nonfinite_json_null,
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
    float_cols: Iterable[str] = (),
    bpchar_cols: Iterable[str] = (),
    timestamp_cols: Iterable[str] = (),
    rel_tol: float = 1e-9,
    abs_tol: float = 1e-9,
    nonfinite_json_null: bool = True,
    strip_nulls: bool = False,
    context: str = "",
) -> None:
    """Compare actual lamina rows against expected PostgreSQL oracle rows."""
    prefix = f"[{context}] " if context else ""
    norm_actual = [
        normalize_row(
            r,
            bpchar_cols=bpchar_cols,
            timestamp_cols=timestamp_cols,
            strip_nulls=strip_nulls,
        )
        for r in actual
    ]
    norm_expected = [
        normalize_row(
            r,
            bpchar_cols=bpchar_cols,
            timestamp_cols=timestamp_cols,
            strip_nulls=strip_nulls,
        )
        for r in expected
    ]

    if len(norm_actual) != len(norm_expected):
        raise OracleMismatch(
            f"{prefix}Row count mismatch: actual={len(norm_actual)} != expected={len(norm_expected)}\n"
            f"  actual[:3]={norm_actual[:3]!r}\n"
            f"  expected[:3]={norm_expected[:3]!r}"
        )

    int_set = set(int_cols)
    float_set = set(float_cols)

    if ordered:
        for idx, (ra, rb) in enumerate(zip(norm_actual, norm_expected)):
            ok, reason = _rows_match(
                ra,
                rb,
                int_cols=int_set,
                float_cols=float_set,
                rel_tol=rel_tol,
                abs_tol=abs_tol,
                nonfinite_json_null=nonfinite_json_null,
            )
            if not ok:
                raise OracleMismatch(
                    f"{prefix}Ordered mismatch at row {idx}: {reason}\n"
                    f"  actual={ra!r}\n"
                    f"  expected={rb!r}"
                )
        return

    # Any column (not declared in int_cols) containing a float, non-finite string, or None
    # must bucket together so float/NaN/Infinity/int representations reach _match_bucket.
    effective_float_set = set(float_set)
    for row in norm_actual:
        for k, v in row.items():
            if k not in int_set and (
                type(v) is float
                or (isinstance(v, str) and v in _NONFINITE_PG)
                or (nonfinite_json_null and v is None)
            ):
                effective_float_set.add(k)
    for row in norm_expected:
        for k, v in row.items():
            if k not in int_set and (
                type(v) is float
                or (isinstance(v, str) and v in _NONFINITE_PG)
                or (nonfinite_json_null and v is None)
            ):
                effective_float_set.add(k)

    actual_buckets: dict[tuple[tuple[str, Any], ...], list[dict[str, Any]]] = {}
    for ra in norm_actual:
        sig = _exact_signature(
            ra,
            effective_float_set,
            int_set,
            nonfinite_json_null=nonfinite_json_null,
        )
        actual_buckets.setdefault(sig, []).append(ra)

    expected_buckets: dict[tuple[tuple[str, Any], ...], list[dict[str, Any]]] = {}
    for rb in norm_expected:
        sig = _exact_signature(
            rb,
            effective_float_set,
            int_set,
            nonfinite_json_null=nonfinite_json_null,
        )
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
            float_cols=float_set,
            rel_tol=rel_tol,
            abs_tol=abs_tol,
            nonfinite_json_null=nonfinite_json_null,
            prefix=prefix,
        )


def assert_lamina_matches_oracle(
    conn: PgConfig | PostgresSession,
    lamina_sql: str,
    oracle_sql: str,
    *,
    schema: str | None = None,
    ordered: bool = False,
    int_cols: Iterable[str] = (),
    float_cols: Iterable[str] = (),
    bpchar_cols: Iterable[str] = (),
    timestamp_cols: Iterable[str] = (),
    rel_tol: float = 1e-9,
    abs_tol: float = 1e-9,
    nonfinite_json_null: bool = True,
    context: str = "",
) -> list[dict[str, Any]]:
    """Query both lamina and PostgreSQL oracle and assert exact normalized equivalence."""
    actual = query_lamina(conn, lamina_sql, schema=schema)
    expected = query_pg_oracle(conn, oracle_sql, schema=schema)
    compare_results(
        actual,
        expected,
        ordered=ordered,
        int_cols=int_cols,
        float_cols=float_cols,
        bpchar_cols=bpchar_cols,
        timestamp_cols=timestamp_cols,
        rel_tol=rel_tol,
        abs_tol=abs_tol,
        nonfinite_json_null=nonfinite_json_null,
        context=context or lamina_sql[:80],
    )
    return actual
